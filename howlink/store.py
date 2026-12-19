"""Content-addressed artifact storage and SQLite WAL persistence for HOWLINK."""

from __future__ import annotations

import hashlib
import json
import os
import re
import sqlite3
import tempfile
import threading
import time
from pathlib import Path
from typing import Any

from .models import (
    AdapterCapabilities,
    Artifact,
    Contact,
    ContactEndpoint,
    Direction,
    Envelope,
    EnvelopeKind,
    EnvelopeStatus,
    RelayRule,
    compute_thread_key,
    new_id,
    normalize_address,
)

_SAFE_NAME_RE = re.compile(r"[^A-Za-z0-9._-]+")
_SAFE_EXT_RE = re.compile(r"^\.[a-z0-9]{1,8}$")

_MIME_DEFAULT_EXT = {
    "image/png": ".png",
    "image/jpeg": ".jpg",
    "audio/wav": ".wav",
    "text/plain": ".txt",
    "application/json": ".json",
    "text/csv": ".csv",
    "application/pdf": ".pdf",
    "image/gif": ".gif",
    "image/webp": ".webp",
    "audio/ogg": ".ogg",
    "audio/mpeg": ".mp3",
}

_ALLOWED_EXTS = frozenset(_MIME_DEFAULT_EXT.values()) | frozenset(
    {".jpeg", ".bin", ".gz", ".zip", ".tar", ".md", ".log", ".dat"}
)


def sanitize_filename(name: str, fallback: str = "artifact") -> str:
    """Strip directory components and unsafe characters from a filename."""
    if not name:
        return fallback
    raw = name.replace("\x00", "")
    raw = raw.replace("\\", "/").split("/")[-1]
    raw = _SAFE_NAME_RE.sub("_", raw).strip("._ ")
    if not raw:
        return fallback
    if len(raw) <= 128:
        return raw
    stem, dot, ext = raw.rpartition(".")
    if dot and 1 <= len(ext) <= 8:
        keep = max(1, 128 - len(ext) - 1)
        return f"{stem[:keep]}.{ext}"
    return raw[:128]


def _looks_utf8_text(data: bytes) -> bool:
    if not data:
        return False
    sample = data[:4096]
    if b"\x00" in sample:
        return False
    try:
        sample.decode("utf-8")
        return True
    except UnicodeDecodeError:
        # Handle a multi-byte character split at the 4096-byte sample boundary.
        for trim in (1, 2, 3):
            if len(sample) > trim:
                try:
                    sample[:-trim].decode("utf-8")
                    return True
                except UnicodeDecodeError:
                    continue
        return False


def sniff_mime(data: bytes, filename: str = "") -> str:
    """Sniff MIME type from magic bytes (PNG, JPEG, WAV, or UTF-8 text)."""
    if data.startswith(b"\x89PNG\r\n\x1a\n"):
        return "image/png"
    if data.startswith(b"\xff\xd8\xff"):
        return "image/jpeg"
    if len(data) >= 12 and data[:4] == b"RIFF" and data[8:12] == b"WAVE":
        return "audio/wav"
    if _looks_utf8_text(data):
        return "text/plain"
    return "application/octet-stream"


def _safe_ext_for_mime(mime_type: str, safe_filename: str) -> str:
    mime_base = (mime_type or "").split(";", 1)[0].strip().lower()
    if mime_base in ("image/png", "image/jpeg", "audio/wav"):
        return _MIME_DEFAULT_EXT[mime_base]
    ext = Path(safe_filename).suffix.lower()
    if ext and _SAFE_EXT_RE.match(ext) and ext in _ALLOWED_EXTS:
        return ext
    return _MIME_DEFAULT_EXT.get(mime_base, ".bin")


class ArtifactStore:
    """Content-addressed artifact store guarded against path traversal and quota overrun."""

    def __init__(
        self,
        root_dir: str | Path,
        *,
        max_artifact_bytes: int = 16 * 1024 * 1024,
        max_total_bytes: int = 2 * 1024 * 1024 * 1024,
    ) -> None:
        self.root_dir = Path(root_dir).resolve()
        self.root_dir.mkdir(parents=True, exist_ok=True)
        self._root_real = os.path.realpath(str(self.root_dir))
        self.max_artifact_bytes = int(max_artifact_bytes)
        self.max_total_bytes = int(max_total_bytes)
        self._lock = threading.RLock()

    def resolve_path(self, rel_path: str) -> Path:
        """Resolve a relative artifact path and reject traversal outside root_dir."""
        if not rel_path or "\x00" in rel_path:
            raise ValueError("invalid artifact path")
        if os.path.isabs(rel_path) or rel_path.startswith("\\"):
            raise ValueError("absolute artifact paths are forbidden")
        candidate = os.path.join(self._root_real, rel_path)
        resolved = os.path.realpath(candidate)
        if os.path.commonpath([self._root_real, resolved]) != self._root_real:
            raise ValueError("artifact path escapes store root")
        if resolved == self._root_real:
            raise ValueError("artifact path points to store root")
        return Path(resolved)

    def total_bytes(self) -> int:
        total = 0
        for dirpath, _dirnames, filenames in os.walk(self._root_real):
            for fname in filenames:
                if fname.startswith(".tmp-"):
                    continue
                fpath = os.path.join(dirpath, fname)
                try:
                    total += os.path.getsize(fpath)
                except OSError:
                    continue
        return total

    def put(
        self,
        data: bytes,
        *,
        orig_filename: str = "",
        mime_type: str = "",
        kind: EnvelopeKind | str = EnvelopeKind.FILE,
        meta: dict[str, Any] | None = None,
        pinned: bool = False,
    ) -> Artifact:
        payload = bytes(data)
        if len(payload) > self.max_artifact_bytes:
            raise ValueError(
                f"artifact size {len(payload)} exceeds limit {self.max_artifact_bytes}"
            )

        sha = hashlib.sha256(payload).hexdigest()
        safe_name = sanitize_filename(orig_filename, fallback="artifact")
        sniffed = sniff_mime(payload, safe_name)
        if sniffed in ("image/png", "image/jpeg", "audio/wav"):
            effective_mime = sniffed
        elif mime_type:
            effective_mime = mime_type.split(";", 1)[0].strip().lower() or sniffed
        else:
            effective_mime = sniffed

        ext = _safe_ext_for_mime(effective_mime, safe_name)
        rel_path = f"{sha[0:2]}/{sha[2:4]}/{sha}{ext}"

        with self._lock:
            dest = self.resolve_path(rel_path)
            if not dest.exists():
                if self.total_bytes() + len(payload) > self.max_total_bytes:
                    raise ValueError(
                        f"artifact store quota {self.max_total_bytes} bytes exceeded"
                    )
                dest.parent.mkdir(parents=True, exist_ok=True)
                tmp_path: str | None = None
                try:
                    fd, tmp_path = tempfile.mkstemp(
                        prefix=".tmp-", dir=str(dest.parent)
                    )
                    with os.fdopen(fd, "wb") as fh:
                        fh.write(payload)
                        fh.flush()
                        os.fsync(fh.fileno())
                    os.replace(tmp_path, dest)
                    tmp_path = None
                finally:
                    if tmp_path is not None:
                        try:
                            os.unlink(tmp_path)
                        except OSError:
                            pass
                try:
                    dir_fd = os.open(str(dest.parent), os.O_RDONLY)
                    try:
                        os.fsync(dir_fd)
                    finally:
                        os.close(dir_fd)
                except OSError:
                    pass

        return Artifact(
            id=new_id(),
            sha256=sha,
            kind=kind if isinstance(kind, EnvelopeKind) else EnvelopeKind(kind),
            mime_type=effective_mime,
            orig_filename=safe_name,
            rel_path=rel_path,
            size_bytes=len(payload),
            meta=dict(meta or {}),
            pinned=bool(pinned),
            created_ts=time.time(),
        )

    def read_bytes(self, rel_path: str) -> bytes:
        path = self.resolve_path(rel_path)
        return path.read_bytes()

    def exists(self, rel_path: str) -> bool:
        try:
            return self.resolve_path(rel_path).is_file()
        except ValueError:
            return False

    def delete(self, rel_path: str) -> bool:
        with self._lock:
            path = self.resolve_path(rel_path)
            if not path.is_file():
                return False
            path.unlink()
            return True


_SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS contacts (
    id TEXT PRIMARY KEY,
    display_name TEXT NOT NULL,
    callsign TEXT,
    notes TEXT NOT NULL DEFAULT '',
    preferred_link_id TEXT,
    tags_json TEXT NOT NULL DEFAULT '[]',
    created_ts REAL NOT NULL,
    updated_ts REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS contact_endpoints (
    id TEXT PRIMARY KEY,
    contact_id TEXT NOT NULL REFERENCES contacts(id) ON DELETE CASCADE,
    scheme TEXT NOT NULL,
    address TEXT NOT NULL,
    link_id TEXT,
    priority INTEGER NOT NULL DEFAULT 100,
    label TEXT NOT NULL DEFAULT '',
    verified INTEGER NOT NULL DEFAULT 0,
    last_seen_ts REAL
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_ep_unique_link
    ON contact_endpoints(scheme, address, link_id)
    WHERE link_id IS NOT NULL;

CREATE UNIQUE INDEX IF NOT EXISTS idx_ep_unique_global
    ON contact_endpoints(scheme, address)
    WHERE link_id IS NULL;

CREATE INDEX IF NOT EXISTS idx_ep_lookup
    ON contact_endpoints(scheme, address);

CREATE INDEX IF NOT EXISTS idx_ep_contact
    ON contact_endpoints(contact_id);

CREATE TABLE IF NOT EXISTS artifacts (
    id TEXT PRIMARY KEY,
    sha256 TEXT NOT NULL,
    kind TEXT NOT NULL,
    mime_type TEXT NOT NULL,
    orig_filename TEXT NOT NULL,
    rel_path TEXT NOT NULL,
    size_bytes INTEGER NOT NULL,
    meta_json TEXT NOT NULL DEFAULT '{}',
    pinned INTEGER NOT NULL DEFAULT 0,
    created_ts REAL NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_artifacts_sha256 ON artifacts(sha256);

CREATE TABLE IF NOT EXISTS envelopes (
    id TEXT PRIMARY KEY,
    ts REAL NOT NULL,
    direction TEXT NOT NULL,
    contact_id TEXT REFERENCES contacts(id) ON DELETE SET NULL,
    sender TEXT NOT NULL,
    recipient TEXT NOT NULL,
    link_id TEXT NOT NULL,
    link_kind TEXT NOT NULL,
    mode TEXT NOT NULL,
    kind TEXT NOT NULL,
    text TEXT NOT NULL DEFAULT '',
    artifact_id TEXT REFERENCES artifacts(id) ON DELETE SET NULL,
    status TEXT NOT NULL,
    rf_meta_json TEXT NOT NULL DEFAULT '{}',
    thread_key TEXT NOT NULL DEFAULT '',
    loop_tag TEXT NOT NULL DEFAULT '',
    raw_meta_json TEXT NOT NULL DEFAULT '{}'
);

CREATE INDEX IF NOT EXISTS idx_env_ts_id ON envelopes(ts DESC, id DESC);
CREATE INDEX IF NOT EXISTS idx_env_contact ON envelopes(contact_id, ts DESC, id DESC);
CREATE INDEX IF NOT EXISTS idx_env_link ON envelopes(link_id, ts DESC, id DESC);
CREATE INDEX IF NOT EXISTS idx_env_kind ON envelopes(kind, ts DESC, id DESC);
CREATE INDEX IF NOT EXISTS idx_env_thread ON envelopes(thread_key, ts DESC, id DESC);

CREATE VIRTUAL TABLE IF NOT EXISTS envelopes_fts USING fts5(
    text,
    sender,
    recipient,
    content='envelopes',
    content_rowid='rowid',
    tokenize='unicode61'
);

CREATE TRIGGER IF NOT EXISTS envelopes_ai AFTER INSERT ON envelopes BEGIN
    INSERT INTO envelopes_fts(rowid, text, sender, recipient)
    VALUES (new.rowid, new.text, new.sender, new.recipient);
END;

CREATE TRIGGER IF NOT EXISTS envelopes_ad AFTER DELETE ON envelopes BEGIN
    INSERT INTO envelopes_fts(envelopes_fts, rowid, text, sender, recipient)
    VALUES ('delete', old.rowid, old.text, old.sender, old.recipient);
END;

CREATE TRIGGER IF NOT EXISTS envelopes_au AFTER UPDATE OF text, sender, recipient ON envelopes BEGIN
    INSERT INTO envelopes_fts(envelopes_fts, rowid, text, sender, recipient)
    VALUES ('delete', old.rowid, old.text, old.sender, old.recipient);
    INSERT INTO envelopes_fts(rowid, text, sender, recipient)
    VALUES (new.rowid, new.text, new.sender, new.recipient);
END;

CREATE TABLE IF NOT EXISTS link_state (
    link_id TEXT PRIMARY KEY,
    link_kind TEXT NOT NULL,
    status TEXT NOT NULL,
    detail TEXT NOT NULL DEFAULT '',
    capabilities_json TEXT NOT NULL DEFAULT '{}',
    meta_json TEXT NOT NULL DEFAULT '{}',
    updated_ts REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS relay_rules (
    id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    enabled INTEGER NOT NULL DEFAULT 0,
    src_link_id TEXT,
    src_link_kind TEXT,
    dst_link_id TEXT NOT NULL,
    kinds_json TEXT NOT NULL DEFAULT '["text"]',
    sender_allowlist_json TEXT NOT NULL DEFAULT '[]',
    text_regex TEXT NOT NULL DEFAULT '',
    recipient_override TEXT NOT NULL DEFAULT '',
    allow_encrypted_to_amateur INTEGER NOT NULL DEFAULT 0,
    max_hops INTEGER NOT NULL DEFAULT 1,
    truncate_text INTEGER NOT NULL DEFAULT 0,
    rate_limit_per_min INTEGER NOT NULL DEFAULT 10,
    created_ts REAL NOT NULL,
    updated_ts REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS relay_dedup (
    dedup_key TEXT PRIMARY KEY,
    rule_id TEXT NOT NULL,
    envelope_id TEXT NOT NULL,
    created_ts REAL NOT NULL,
    expires_ts REAL NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_relay_dedup_exp ON relay_dedup(expires_ts);

CREATE TABLE IF NOT EXISTS relay_audit (
    id TEXT PRIMARY KEY,
    ts REAL NOT NULL,
    rule_id TEXT,
    src_envelope_id TEXT,
    dst_envelope_id TEXT,
    src_link_id TEXT NOT NULL DEFAULT '',
    dst_link_id TEXT NOT NULL DEFAULT '',
    action TEXT NOT NULL,
    reason TEXT NOT NULL DEFAULT '',
    meta_json TEXT NOT NULL DEFAULT '{}'
);

CREATE INDEX IF NOT EXISTS idx_relay_audit_ts ON relay_audit(ts DESC, id DESC);
"""


def _fts_query(raw: str) -> str:
    tokens = [tok for tok in raw.strip().split() if tok]
    if not tokens:
        return ""
    parts = []
    for tok in tokens:
        escaped = tok.replace('"', '""')
        parts.append(f'"{escaped}"*')
    return " ".join(parts)


class Store:
    """Thread-safe SQLite WAL store paired with an ArtifactStore."""

    def __init__(self, db_path: str | Path, artifact_store: ArtifactStore) -> None:
        self.db_path = str(db_path)
        self.artifact_store = artifact_store
        self._is_memory = self.db_path == ":memory:"
        if not self._is_memory:
            Path(self.db_path).parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.RLock()
        self._local = threading.local()
        self._conns: list[sqlite3.Connection] = []
        self._memory_conn: sqlite3.Connection | None = None
        self._closed = False
        self._init_schema()

    def _open_conn(self) -> sqlite3.Connection:
        conn = sqlite3.connect(
            self.db_path,
            timeout=5.0,
            isolation_level=None,
            check_same_thread=not self._is_memory,
        )
        conn.row_factory = sqlite3.Row
        if not self._is_memory:
            conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA synchronous=NORMAL")
        conn.execute("PRAGMA foreign_keys=ON")
        conn.execute("PRAGMA busy_timeout=5000")
        self._conns.append(conn)
        return conn

    def _conn(self) -> sqlite3.Connection:
        if self._closed:
            raise RuntimeError("Store is closed")
        if self._is_memory:
            if self._memory_conn is None:
                with self._lock:
                    if self._memory_conn is None:
                        self._memory_conn = self._open_conn()
            return self._memory_conn
        conn = getattr(self._local, "conn", None)
        if conn is None:
            with self._lock:
                conn = self._open_conn()
            self._local.conn = conn
        return conn

    def _init_schema(self) -> None:
        with self._lock:
            conn = self._conn()
            conn.executescript(_SCHEMA_SQL)

    def _write_tx(self):
        return _WriteTx(self)

    def close(self) -> None:
        with self._lock:
            self._closed = True
            for conn in self._conns:
                try:
                    conn.close()
                except sqlite3.Error:
                    pass
            self._conns.clear()
            self._memory_conn = None
            self._local = threading.local()

    # ------------------------------------------------------------------
    # Row decoders
    # ------------------------------------------------------------------
    @staticmethod
    def _row_to_endpoint(row: sqlite3.Row) -> ContactEndpoint:
        return ContactEndpoint(
            id=row["id"],
            contact_id=row["contact_id"],
            scheme=row["scheme"],
            address=row["address"],
            link_id=row["link_id"],
            priority=row["priority"],
            label=row["label"],
            verified=bool(row["verified"]),
            last_seen_ts=row["last_seen_ts"],
        )

    @staticmethod
    def _row_to_contact(row: sqlite3.Row, endpoints: list[ContactEndpoint]) -> Contact:
        return Contact(
            id=row["id"],
            display_name=row["display_name"],
            callsign=row["callsign"],
            notes=row["notes"],
            preferred_link_id=row["preferred_link_id"],
            tags=list(json.loads(row["tags_json"] or "[]")),
            created_ts=row["created_ts"],
            updated_ts=row["updated_ts"],
            endpoints=endpoints,
        )

    @staticmethod
    def _row_to_artifact(row: sqlite3.Row) -> Artifact:
        return Artifact(
            id=row["id"],
            sha256=row["sha256"],
            kind=EnvelopeKind(row["kind"]),
            mime_type=row["mime_type"],
            orig_filename=row["orig_filename"],
            rel_path=row["rel_path"],
            size_bytes=row["size_bytes"],
            meta=dict(json.loads(row["meta_json"] or "{}")),
            pinned=bool(row["pinned"]),
            created_ts=row["created_ts"],
        )

    @staticmethod
    def _row_to_envelope(row: sqlite3.Row) -> Envelope:
        return Envelope(
            id=row["id"],
            ts=row["ts"],
            direction=Direction(row["direction"]),
            contact_id=row["contact_id"],
            sender=row["sender"],
            recipient=row["recipient"],
            link_id=row["link_id"],
            link_kind=row["link_kind"],
            mode=row["mode"],
            kind=EnvelopeKind(row["kind"]),
            text=row["text"],
            artifact_id=row["artifact_id"],
            status=EnvelopeStatus(row["status"]),
            rf_meta=dict(json.loads(row["rf_meta_json"] or "{}")),
            thread_key=row["thread_key"],
            loop_tag=row["loop_tag"],
            raw_meta=dict(json.loads(row["raw_meta_json"] or "{}")),
        )

    @staticmethod
    def _row_to_relay_rule(row: sqlite3.Row) -> RelayRule:
        return RelayRule(
            id=row["id"],
            name=row["name"],
            enabled=bool(row["enabled"]),
            src_link_id=row["src_link_id"],
            src_link_kind=row["src_link_kind"],
            dst_link_id=row["dst_link_id"],
            kinds=tuple(json.loads(row["kinds_json"] or '["text"]')),
            sender_allowlist=tuple(json.loads(row["sender_allowlist_json"] or "[]")),
            text_regex=row["text_regex"],
            recipient_override=row["recipient_override"],
            allow_encrypted_to_amateur=bool(row["allow_encrypted_to_amateur"]),
            max_hops=row["max_hops"],
            truncate_text=bool(row["truncate_text"]),
            rate_limit_per_min=row["rate_limit_per_min"],
            created_ts=row["created_ts"],
            updated_ts=row["updated_ts"],
        )

    # ------------------------------------------------------------------
    # Contacts & endpoints
    # ------------------------------------------------------------------
    def _upsert_endpoint_conn(
        self, conn: sqlite3.Connection, ep: ContactEndpoint
    ) -> ContactEndpoint:
        scheme = ep.scheme.strip().lower()
        address = normalize_address(scheme, ep.address)
        ep_id = ep.id or new_id()
        if ep.link_id is None:
            existing = conn.execute(
                "SELECT id FROM contact_endpoints WHERE scheme = ? AND address = ? AND link_id IS NULL",
                (scheme, address),
            ).fetchone()
        else:
            existing = conn.execute(
                "SELECT id FROM contact_endpoints WHERE scheme = ? AND address = ? AND link_id = ?",
                (scheme, address, ep.link_id),
            ).fetchone()

        if existing is not None:
            ep_id = existing["id"]
            conn.execute(
                """
                UPDATE contact_endpoints
                   SET contact_id = ?, priority = ?, label = ?, verified = ?, last_seen_ts = ?
                 WHERE id = ?
                """,
                (
                    ep.contact_id,
                    ep.priority,
                    ep.label,
                    int(ep.verified),
                    ep.last_seen_ts,
                    ep_id,
                ),
            )
        else:
            conn.execute(
                """
                INSERT INTO contact_endpoints
                    (id, contact_id, scheme, address, link_id, priority, label, verified, last_seen_ts)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(id) DO UPDATE SET
                    contact_id = excluded.contact_id,
                    scheme = excluded.scheme,
                    address = excluded.address,
                    link_id = excluded.link_id,
                    priority = excluded.priority,
                    label = excluded.label,
                    verified = excluded.verified,
                    last_seen_ts = excluded.last_seen_ts
                """,
                (
                    ep_id,
                    ep.contact_id,
                    scheme,
                    address,
                    ep.link_id,
                    ep.priority,
                    ep.label,
                    int(ep.verified),
                    ep.last_seen_ts,
                ),
            )

        return ContactEndpoint(
            id=ep_id,
            contact_id=ep.contact_id,
            scheme=scheme,
            address=address,
            link_id=ep.link_id,
            priority=ep.priority,
            label=ep.label,
            verified=ep.verified,
            last_seen_ts=ep.last_seen_ts,
        )

    def _fetch_endpoints_map(
        self, conn: sqlite3.Connection, contact_ids: list[str]
    ) -> dict[str, list[ContactEndpoint]]:
        result: dict[str, list[ContactEndpoint]] = {cid: [] for cid in contact_ids}
        if not contact_ids:
            return result
        placeholders = ",".join("?" for _ in contact_ids)
        rows = conn.execute(
            f"""
            SELECT * FROM contact_endpoints
             WHERE contact_id IN ({placeholders})
             ORDER BY priority ASC, scheme ASC, address ASC
            """,
            contact_ids,
        ).fetchall()
        for row in rows:
            ep = self._row_to_endpoint(row)
            result.setdefault(ep.contact_id, []).append(ep)
        return result

    def upsert_contact(self, contact: Contact) -> Contact:
        now = time.time()
        cid = contact.id or new_id()
        created = contact.created_ts or now
        updated = now
        with self._write_tx() as conn:
            conn.execute(
                """
                INSERT INTO contacts
                    (id, display_name, callsign, notes, preferred_link_id, tags_json, created_ts, updated_ts)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(id) DO UPDATE SET
                    display_name = excluded.display_name,
                    callsign = excluded.callsign,
                    notes = excluded.notes,
                    preferred_link_id = excluded.preferred_link_id,
                    tags_json = excluded.tags_json,
                    updated_ts = excluded.updated_ts
                """,
                (
                    cid,
                    contact.display_name,
                    contact.callsign,
                    contact.notes,
                    contact.preferred_link_id,
                    json.dumps(list(contact.tags)),
                    created,
                    updated,
                ),
            )
            for ep in contact.endpoints:
                ep_copy = ContactEndpoint(
                    id=ep.id,
                    contact_id=cid,
                    scheme=ep.scheme,
                    address=ep.address,
                    link_id=ep.link_id,
                    priority=ep.priority,
                    label=ep.label,
                    verified=ep.verified,
                    last_seen_ts=ep.last_seen_ts,
                )
                self._upsert_endpoint_conn(conn, ep_copy)
            row = conn.execute("SELECT * FROM contacts WHERE id = ?", (cid,)).fetchone()
            ep_map = self._fetch_endpoints_map(conn, [cid])
            assert row is not None
            return self._row_to_contact(row, ep_map[cid])

    def get_contact(self, contact_id: str) -> Contact | None:
        conn = self._conn()
        row = conn.execute("SELECT * FROM contacts WHERE id = ?", (contact_id,)).fetchone()
        if row is None:
            return None
        ep_map = self._fetch_endpoints_map(conn, [contact_id])
        return self._row_to_contact(row, ep_map[contact_id])

    def list_contacts(self, search: str | None = None) -> list[Contact]:
        conn = self._conn()
        rows = conn.execute(
            "SELECT * FROM contacts ORDER BY display_name COLLATE NOCASE ASC, id ASC"
        ).fetchall()
        if not rows:
            return []
        ids = [r["id"] for r in rows]
        ep_map = self._fetch_endpoints_map(conn, ids)
        contacts = [self._row_to_contact(r, ep_map[r["id"]]) for r in rows]
        if search and search.strip():
            q = search.strip().lower()
            filtered = []
            for c in contacts:
                haystack = " ".join(
                    [
                        c.display_name,
                        c.callsign or "",
                        c.notes,
                        " ".join(c.tags),
                        " ".join(ep.uri for ep in c.endpoints),
                    ]
                ).lower()
                if q in haystack:
                    filtered.append(c)
            return filtered
        return contacts

    def delete_contact(self, contact_id: str) -> bool:
        with self._write_tx() as conn:
            cur = conn.execute("DELETE FROM contacts WHERE id = ?", (contact_id,))
            return cur.rowcount > 0

    def add_endpoint(self, endpoint: ContactEndpoint) -> ContactEndpoint:
        with self._write_tx() as conn:
            return self._upsert_endpoint_conn(conn, endpoint)

    def delete_endpoint(self, endpoint_id: str) -> bool:
        with self._write_tx() as conn:
            cur = conn.execute(
                "DELETE FROM contact_endpoints WHERE id = ?", (endpoint_id,)
            )
            return cur.rowcount > 0

    def resolve_contact_for_address(
        self, scheme: str, address: str, link_id: str | None = None
    ) -> Contact | None:
        scheme_l = (scheme or "").strip().lower()
        norm_addr = normalize_address(scheme_l, address)
        if not scheme_l or not norm_addr:
            return None
        conn = self._conn()
        row = None
        if link_id is not None:
            row = conn.execute(
                """
                SELECT contact_id FROM contact_endpoints
                 WHERE scheme = ? AND address = ? AND link_id = ?
                 ORDER BY priority ASC LIMIT 1
                """,
                (scheme_l, norm_addr, link_id),
            ).fetchone()
        if row is None:
            row = conn.execute(
                """
                SELECT contact_id FROM contact_endpoints
                 WHERE scheme = ? AND address = ? AND link_id IS NULL
                 ORDER BY priority ASC LIMIT 1
                """,
                (scheme_l, norm_addr),
            ).fetchone()
        if row is None:
            return None
        return self.get_contact(row["contact_id"])

    def assign_contact_to_endpoint(
        self,
        contact_id: str,
        scheme: str,
        address: str,
        link_id: str | None = None,
        *,
        label: str = "",
        verified: bool = False,
        priority: int = 100,
    ) -> tuple[ContactEndpoint, int]:
        """Bind an endpoint to a contact and retroactively attach matching envelopes."""
        scheme_l = (scheme or "").strip().lower()
        norm_addr = normalize_address(scheme_l, address)
        with self._write_tx() as conn:
            ep = self._upsert_endpoint_conn(
                conn,
                ContactEndpoint(
                    id="",
                    contact_id=contact_id,
                    scheme=scheme_l,
                    address=norm_addr,
                    link_id=link_id,
                    priority=priority,
                    label=label,
                    verified=verified,
                ),
            )
            if link_id is not None:
                candidates = conn.execute(
                    """
                    SELECT id, sender, recipient FROM envelopes
                     WHERE contact_id IS NULL
                       AND lower(link_kind) = ?
                       AND link_id = ?
                    """,
                    (scheme_l, link_id),
                ).fetchall()
            else:
                candidates = conn.execute(
                    """
                    SELECT id, sender, recipient FROM envelopes
                     WHERE contact_id IS NULL
                       AND lower(link_kind) = ?
                    """,
                    (scheme_l,),
                ).fetchall()

            match_ids = [
                row["id"]
                for row in candidates
                if normalize_address(scheme_l, row["sender"]) == norm_addr
                or normalize_address(scheme_l, row["recipient"]) == norm_addr
            ]
            if match_ids:
                new_thread_key = f"contact:{contact_id}"
                for idx in range(0, len(match_ids), 500):
                    chunk = match_ids[idx : idx + 500]
                    ph = ",".join("?" for _ in chunk)
                    conn.execute(
                        f"UPDATE envelopes SET contact_id = ?, thread_key = ? WHERE id IN ({ph})",
                        [contact_id, new_thread_key, *chunk],
                    )
            return ep, len(match_ids)

    # ------------------------------------------------------------------
    # Envelopes
    # ------------------------------------------------------------------
    def save_envelope(self, envelope: Envelope) -> Envelope:
        env_id = envelope.id or new_id()
        ts = envelope.ts if envelope.ts else time.time()
        thread_key = envelope.thread_key or compute_thread_key(
            envelope.direction,
            envelope.contact_id,
            envelope.sender,
            envelope.recipient,
            envelope.link_id,
            envelope.link_kind,
        )
        saved = Envelope(
            id=env_id,
            ts=ts,
            direction=envelope.direction,
            contact_id=envelope.contact_id,
            sender=envelope.sender,
            recipient=envelope.recipient,
            link_id=envelope.link_id,
            link_kind=envelope.link_kind,
            mode=envelope.mode,
            kind=envelope.kind,
            text=envelope.text,
            artifact_id=envelope.artifact_id,
            status=envelope.status,
            rf_meta=dict(envelope.rf_meta),
            thread_key=thread_key,
            loop_tag=envelope.loop_tag,
            raw_meta=dict(envelope.raw_meta),
        )
        with self._write_tx() as conn:
            conn.execute(
                """
                INSERT INTO envelopes (
                    id, ts, direction, contact_id, sender, recipient,
                    link_id, link_kind, mode, kind, text, artifact_id,
                    status, rf_meta_json, thread_key, loop_tag, raw_meta_json
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(id) DO UPDATE SET
                    ts = excluded.ts,
                    direction = excluded.direction,
                    contact_id = excluded.contact_id,
                    sender = excluded.sender,
                    recipient = excluded.recipient,
                    link_id = excluded.link_id,
                    link_kind = excluded.link_kind,
                    mode = excluded.mode,
                    kind = excluded.kind,
                    text = excluded.text,
                    artifact_id = excluded.artifact_id,
                    status = excluded.status,
                    rf_meta_json = excluded.rf_meta_json,
                    thread_key = excluded.thread_key,
                    loop_tag = excluded.loop_tag,
                    raw_meta_json = excluded.raw_meta_json
                """,
                (
                    saved.id,
                    saved.ts,
                    saved.direction.value,
                    saved.contact_id,
                    saved.sender,
                    saved.recipient,
                    saved.link_id,
                    saved.link_kind,
                    saved.mode,
                    saved.kind.value,
                    saved.text,
                    saved.artifact_id,
                    saved.status.value,
                    json.dumps(saved.rf_meta),
                    saved.thread_key,
                    saved.loop_tag,
                    json.dumps(saved.raw_meta),
                ),
            )
        return saved

    def update_envelope_status(
        self,
        envelope_id: str,
        status: EnvelopeStatus | str,
        *,
        rf_meta: dict[str, Any] | None = None,
        raw_meta: dict[str, Any] | None = None,
    ) -> bool:
        status_val = (
            status.value if isinstance(status, EnvelopeStatus) else EnvelopeStatus(status).value
        )
        with self._write_tx() as conn:
            row = conn.execute(
                "SELECT rf_meta_json, raw_meta_json FROM envelopes WHERE id = ?",
                (envelope_id,),
            ).fetchone()
            if row is None:
                return False
            merged_rf = dict(json.loads(row["rf_meta_json"] or "{}"))
            merged_raw = dict(json.loads(row["raw_meta_json"] or "{}"))
            if rf_meta:
                merged_rf.update(rf_meta)
            if raw_meta:
                merged_raw.update(raw_meta)
            cur = conn.execute(
                """
                UPDATE envelopes
                   SET status = ?, rf_meta_json = ?, raw_meta_json = ?
                 WHERE id = ?
                """,
                (status_val, json.dumps(merged_rf), json.dumps(merged_raw), envelope_id),
            )
            return cur.rowcount > 0

    def get_envelope(self, envelope_id: str) -> Envelope | None:
        conn = self._conn()
        row = conn.execute(
            "SELECT * FROM envelopes WHERE id = ?", (envelope_id,)
        ).fetchone()
        if row is None:
            return None
        return self._row_to_envelope(row)

    def list_envelopes(
        self,
        contact_id: str | None = None,
        link_id: str | None = None,
        kind: EnvelopeKind | str | None = None,
        before_id: str | None = None,
        limit: int = 50,
        search: str | None = None,
    ) -> list[Envelope]:
        lim = max(1, min(int(limit), 1000))
        conn = self._conn()
        where: list[str] = []
        params: list[Any] = []
        from_clause = "envelopes e"

        if search and search.strip():
            fts = _fts_query(search)
            if not fts:
                return []
            from_clause = "envelopes_fts f JOIN envelopes e ON e.rowid = f.rowid"
            where.append("envelopes_fts MATCH ?")
            params.append(fts)

        if contact_id is not None:
            where.append("e.contact_id = ?")
            params.append(contact_id)
        if link_id is not None:
            where.append("e.link_id = ?")
            params.append(link_id)
        if kind is not None:
            kind_val = kind.value if isinstance(kind, EnvelopeKind) else str(kind)
            where.append("e.kind = ?")
            params.append(kind_val)
        if before_id is not None:
            cursor = conn.execute(
                "SELECT ts, id FROM envelopes WHERE id = ?", (before_id,)
            ).fetchone()
            if cursor is not None:
                where.append("(e.ts < ? OR (e.ts = ? AND e.id < ?))")
                params.extend([cursor["ts"], cursor["ts"], cursor["id"]])
            else:
                where.append("e.id < ?")
                params.append(before_id)

        sql = f"SELECT e.* FROM {from_clause}"
        if where:
            sql += " WHERE " + " AND ".join(where)
        sql += " ORDER BY e.ts DESC, e.id DESC LIMIT ?"
        params.append(lim)

        rows = conn.execute(sql, params).fetchall()
        return [self._row_to_envelope(r) for r in rows]

    # ------------------------------------------------------------------
    # Artifacts
    # ------------------------------------------------------------------
    def save_artifact(
        self,
        data: bytes,
        *,
        orig_filename: str = "",
        mime_type: str = "",
        kind: EnvelopeKind | str = EnvelopeKind.FILE,
        meta: dict[str, Any] | None = None,
        pinned: bool = False,
    ) -> Artifact:
        art = self.artifact_store.put(
            data,
            orig_filename=orig_filename,
            mime_type=mime_type,
            kind=kind,
            meta=meta,
            pinned=pinned,
        )
        with self._write_tx() as conn:
            conn.execute(
                """
                INSERT INTO artifacts (
                    id, sha256, kind, mime_type, orig_filename,
                    rel_path, size_bytes, meta_json, pinned, created_ts
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    art.id,
                    art.sha256,
                    art.kind.value,
                    art.mime_type,
                    art.orig_filename,
                    art.rel_path,
                    art.size_bytes,
                    json.dumps(art.meta),
                    int(art.pinned),
                    art.created_ts,
                ),
            )
        return art

    def get_artifact(self, artifact_id: str) -> Artifact | None:
        conn = self._conn()
        row = conn.execute(
            "SELECT * FROM artifacts WHERE id = ?", (artifact_id,)
        ).fetchone()
        if row is None:
            return None
        return self._row_to_artifact(row)

    def read_artifact_bytes(self, artifact_id: str) -> bytes | None:
        art = self.get_artifact(artifact_id)
        if art is None:
            return None
        if not self.artifact_store.exists(art.rel_path):
            return None
        return self.artifact_store.read_bytes(art.rel_path)

    # ------------------------------------------------------------------
    # Link state
    # ------------------------------------------------------------------
    def upsert_link_state(
        self,
        link_id: str,
        link_kind: str,
        status: str,
        *,
        detail: str = "",
        capabilities: AdapterCapabilities | dict[str, Any] | None = None,
        meta: dict[str, Any] | None = None,
        updated_ts: float | None = None,
    ) -> dict[str, Any]:
        ts = updated_ts if updated_ts is not None else time.time()
        if isinstance(capabilities, AdapterCapabilities):
            caps_dict = capabilities.to_dict()
        elif isinstance(capabilities, dict):
            caps_dict = dict(capabilities)
        else:
            caps_dict = {}
        meta_dict = dict(meta or {})
        with self._write_tx() as conn:
            conn.execute(
                """
                INSERT INTO link_state
                    (link_id, link_kind, status, detail, capabilities_json, meta_json, updated_ts)
                VALUES (?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(link_id) DO UPDATE SET
                    link_kind = excluded.link_kind,
                    status = excluded.status,
                    detail = excluded.detail,
                    capabilities_json = excluded.capabilities_json,
                    meta_json = excluded.meta_json,
                    updated_ts = excluded.updated_ts
                """,
                (
                    link_id,
                    link_kind,
                    status,
                    detail,
                    json.dumps(caps_dict),
                    json.dumps(meta_dict),
                    ts,
                ),
            )
        return {
            "link_id": link_id,
            "link_kind": link_kind,
            "status": status,
            "detail": detail,
            "capabilities": caps_dict,
            "meta": meta_dict,
            "updated_ts": ts,
        }

    def list_link_states(self) -> list[dict[str, Any]]:
        conn = self._conn()
        rows = conn.execute("SELECT * FROM link_state ORDER BY link_id ASC").fetchall()
        return [
            {
                "link_id": r["link_id"],
                "link_kind": r["link_kind"],
                "status": r["status"],
                "detail": r["detail"],
                "capabilities": json.loads(r["capabilities_json"] or "{}"),
                "meta": json.loads(r["meta_json"] or "{}"),
                "updated_ts": r["updated_ts"],
            }
            for r in rows
        ]

    # ------------------------------------------------------------------
    # Relay rules, dedup, audit
    # ------------------------------------------------------------------
    def upsert_relay_rule(self, rule: RelayRule) -> RelayRule:
        now = time.time()
        rid = rule.id or new_id()
        created = rule.created_ts or now
        updated = now
        saved = RelayRule(
            id=rid,
            name=rule.name,
            enabled=bool(rule.enabled),
            src_link_id=rule.src_link_id,
            src_link_kind=rule.src_link_kind,
            dst_link_id=rule.dst_link_id,
            kinds=tuple(rule.kinds),
            sender_allowlist=tuple(rule.sender_allowlist),
            text_regex=rule.text_regex,
            recipient_override=rule.recipient_override,
            allow_encrypted_to_amateur=bool(rule.allow_encrypted_to_amateur),
            max_hops=int(rule.max_hops),
            truncate_text=bool(rule.truncate_text),
            rate_limit_per_min=int(rule.rate_limit_per_min),
            created_ts=created,
            updated_ts=updated,
        )
        with self._write_tx() as conn:
            conn.execute(
                """
                INSERT INTO relay_rules (
                    id, name, enabled, src_link_id, src_link_kind, dst_link_id,
                    kinds_json, sender_allowlist_json, text_regex, recipient_override,
                    allow_encrypted_to_amateur, max_hops, truncate_text,
                    rate_limit_per_min, created_ts, updated_ts
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(id) DO UPDATE SET
                    name = excluded.name,
                    enabled = excluded.enabled,
                    src_link_id = excluded.src_link_id,
                    src_link_kind = excluded.src_link_kind,
                    dst_link_id = excluded.dst_link_id,
                    kinds_json = excluded.kinds_json,
                    sender_allowlist_json = excluded.sender_allowlist_json,
                    text_regex = excluded.text_regex,
                    recipient_override = excluded.recipient_override,
                    allow_encrypted_to_amateur = excluded.allow_encrypted_to_amateur,
                    max_hops = excluded.max_hops,
                    truncate_text = excluded.truncate_text,
                    rate_limit_per_min = excluded.rate_limit_per_min,
                    updated_ts = excluded.updated_ts
                """,
                (
                    saved.id,
                    saved.name,
                    int(saved.enabled),
                    saved.src_link_id,
                    saved.src_link_kind,
                    saved.dst_link_id,
                    json.dumps(list(saved.kinds)),
                    json.dumps(list(saved.sender_allowlist)),
                    saved.text_regex,
                    saved.recipient_override,
                    int(saved.allow_encrypted_to_amateur),
                    saved.max_hops,
                    int(saved.truncate_text),
                    saved.rate_limit_per_min,
                    saved.created_ts,
                    saved.updated_ts,
                ),
            )
        return saved

    def get_relay_rule(self, rule_id: str) -> RelayRule | None:
        conn = self._conn()
        row = conn.execute(
            "SELECT * FROM relay_rules WHERE id = ?", (rule_id,)
        ).fetchone()
        if row is None:
            return None
        return self._row_to_relay_rule(row)

    def list_relay_rules(self, *, enabled_only: bool = False) -> list[RelayRule]:
        conn = self._conn()
        if enabled_only:
            rows = conn.execute(
                "SELECT * FROM relay_rules WHERE enabled = 1 ORDER BY name ASC, id ASC"
            ).fetchall()
        else:
            rows = conn.execute(
                "SELECT * FROM relay_rules ORDER BY name ASC, id ASC"
            ).fetchall()
        return [self._row_to_relay_rule(r) for r in rows]

    def delete_relay_rule(self, rule_id: str) -> bool:
        with self._write_tx() as conn:
            cur = conn.execute("DELETE FROM relay_rules WHERE id = ?", (rule_id,))
            return cur.rowcount > 0

    def is_deduped(self, dedup_key: str, *, now: float | None = None) -> bool:
        """Return True if an unexpired row exists in relay_dedup without inserting."""
        ts = now if now is not None else time.time()
        conn = self._conn()
        row = conn.execute(
            "SELECT 1 FROM relay_dedup WHERE dedup_key = ? AND expires_ts > ? LIMIT 1",
            (dedup_key, ts),
        ).fetchone()
        return row is not None

    def check_and_mark_dedup(
        self,
        dedup_key: str,
        rule_id: str,
        envelope_id: str,
        *,
        ttl_s: float = 3600.0,
        now: float | None = None,
    ) -> bool:
        """Atomically record a dedup key; return True if fresh, False if duplicate."""
        ts = now if now is not None else time.time()
        expires = ts + max(0.0, float(ttl_s))
        with self._write_tx() as conn:
            conn.execute("DELETE FROM relay_dedup WHERE expires_ts <= ?", (ts,))
            cur = conn.execute(
                """
                INSERT OR IGNORE INTO relay_dedup
                    (dedup_key, rule_id, envelope_id, created_ts, expires_ts)
                VALUES (?, ?, ?, ?, ?)
                """,
                (dedup_key, rule_id, envelope_id, ts, expires),
            )
            return cur.rowcount == 1

    def log_relay_audit(
        self,
        *,
        rule_id: str | None = None,
        src_envelope_id: str | None = None,
        dst_envelope_id: str | None = None,
        src_link_id: str = "",
        dst_link_id: str = "",
        action: str = "",
        reason: str = "",
        meta: dict[str, Any] | None = None,
        ts: float | None = None,
    ) -> dict[str, Any]:
        audit_id = new_id()
        event_ts = ts if ts is not None else time.time()
        meta_dict = dict(meta or {})
        with self._write_tx() as conn:
            conn.execute(
                """
                INSERT INTO relay_audit (
                    id, ts, rule_id, src_envelope_id, dst_envelope_id,
                    src_link_id, dst_link_id, action, reason, meta_json
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    audit_id,
                    event_ts,
                    rule_id,
                    src_envelope_id,
                    dst_envelope_id,
                    src_link_id,
                    dst_link_id,
                    action,
                    reason,
                    json.dumps(meta_dict),
                ),
            )
        return {
            "id": audit_id,
            "ts": event_ts,
            "rule_id": rule_id,
            "src_envelope_id": src_envelope_id,
            "dst_envelope_id": dst_envelope_id,
            "src_link_id": src_link_id,
            "dst_link_id": dst_link_id,
            "action": action,
            "reason": reason,
            "meta": meta_dict,
        }

    def list_relay_audit(
        self,
        *,
        limit: int = 100,
        rule_id: str | None = None,
        action: str | None = None,
    ) -> list[dict[str, Any]]:
        lim = max(1, min(int(limit), 1000))
        conn = self._conn()
        where: list[str] = []
        params: list[Any] = []
        if rule_id is not None:
            where.append("rule_id = ?")
            params.append(rule_id)
        if action is not None:
            where.append("action = ?")
            params.append(action)
        sql = "SELECT * FROM relay_audit"
        if where:
            sql += " WHERE " + " AND ".join(where)
        sql += " ORDER BY ts DESC, id DESC LIMIT ?"
        params.append(lim)
        rows = conn.execute(sql, params).fetchall()
        return [
            {
                "id": r["id"],
                "ts": r["ts"],
                "rule_id": r["rule_id"],
                "src_envelope_id": r["src_envelope_id"],
                "dst_envelope_id": r["dst_envelope_id"],
                "src_link_id": r["src_link_id"],
                "dst_link_id": r["dst_link_id"],
                "action": r["action"],
                "reason": r["reason"],
                "meta": json.loads(r["meta_json"] or "{}"),
            }
            for r in rows
        ]


class _WriteTx:
    """Context manager executing BEGIN IMMEDIATE / COMMIT / ROLLBACK under Store._lock."""

    def __init__(self, store: Store) -> None:
        self._store = store
        self._conn: sqlite3.Connection | None = None

    def __enter__(self) -> sqlite3.Connection:
        self._store._lock.acquire()
        try:
            conn = self._store._conn()
            conn.execute("BEGIN IMMEDIATE")
            self._conn = conn
            return conn
        except Exception:
            self._store._lock.release()
            raise

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        assert self._conn is not None
        try:
            if exc_type is None:
                self._conn.execute("COMMIT")
            else:
                self._conn.execute("ROLLBACK")
        finally:
            self._store._lock.release()
