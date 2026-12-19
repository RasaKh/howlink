"""Pure-Python dataclasses, enums, ID generation, and address helpers for HOWLINK."""

from __future__ import annotations

import os
import re
import threading
import time
import uuid
from dataclasses import dataclass, field, fields
from enum import Enum, StrEnum
from typing import Any

_UUID7_LOCK = threading.Lock()
_UUID7_LAST_MS = 0
_UUID7_SEQ = 0


def _uuid7_fallback() -> str:
    """Monotonic RFC 9562 UUIDv7 generator for Python < 3.14."""
    global _UUID7_LAST_MS, _UUID7_SEQ
    with _UUID7_LOCK:
        now_ms = time.time_ns() // 1_000_000
        if now_ms > _UUID7_LAST_MS:
            _UUID7_LAST_MS = now_ms
            _UUID7_SEQ = int.from_bytes(os.urandom(2), "big") & 0x0FFF
        else:
            _UUID7_SEQ = (_UUID7_SEQ + 1) & 0x0FFF
            if _UUID7_SEQ == 0:
                _UUID7_LAST_MS += 1
        ts_ms = _UUID7_LAST_MS & ((1 << 48) - 1)
        rand_a = _UUID7_SEQ & 0x0FFF
        rand_b = int.from_bytes(os.urandom(8), "big") & ((1 << 62) - 1)

    value = (
        (ts_ms << 80)
        | (0x7 << 76)
        | (rand_a << 64)
        | (0x2 << 62)
        | rand_b
    )
    return str(uuid.UUID(int=value))


def new_id() -> str:
    """Return a monotonic lowercase UUIDv7 string."""
    fn = getattr(uuid, "uuid7", None)
    if callable(fn):
        return str(fn())
    return _uuid7_fallback()


class Direction(StrEnum):
    RX = "rx"
    TX = "tx"
    LOCAL = "local"


class EnvelopeKind(StrEnum):
    VOICE = "voice"
    TEXT = "text"
    FILE = "file"
    IMAGE = "image"
    POSITION = "position"
    TELEMETRY = "telemetry"
    SYSTEM = "system"


class EnvelopeStatus(StrEnum):
    QUEUED = "queued"
    TX = "tx"
    SENT = "sent"
    ACKED = "acked"
    RX = "rx"
    DEGRADED = "degraded"
    FAILED = "failed"
    ABORTED = "aborted"


class RegulatoryDomain(StrEnum):
    AMATEUR_PART97 = "amateur_part97"
    ISM_UNLICENSED = "ism_unlicensed"
    IP_PRIVATE = "ip_private"
    UNKNOWN = "unknown"


def _to_jsonable(value: Any) -> Any:
    if isinstance(value, Enum):
        return value.value
    if isinstance(value, bytes):
        return {"bytes_len": len(value)}
    if isinstance(value, dict):
        return {str(k): _to_jsonable(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [_to_jsonable(v) for v in value]
    if isinstance(value, (set, frozenset)):
        items = [_to_jsonable(v) for v in value]
        return sorted(items, key=lambda x: str(x))
    if hasattr(value, "to_dict") and callable(value.to_dict):
        return value.to_dict()
    return value


def _dc_to_dict(obj: Any) -> dict[str, Any]:
    return {f.name: _to_jsonable(getattr(obj, f.name)) for f in fields(obj)}


@dataclass(slots=True)
class Envelope:
    id: str
    ts: float
    direction: Direction
    contact_id: str | None
    sender: str
    recipient: str
    link_id: str
    link_kind: str
    mode: str
    kind: EnvelopeKind
    text: str = ""
    artifact_id: str | None = None
    status: EnvelopeStatus = EnvelopeStatus.RX
    rf_meta: dict[str, Any] = field(default_factory=dict)
    thread_key: str = ""
    loop_tag: str = ""
    raw_meta: dict[str, Any] = field(default_factory=dict)

    def __post_init__(self) -> None:
        if not isinstance(self.direction, Direction):
            self.direction = Direction(self.direction)
        if not isinstance(self.kind, EnvelopeKind):
            self.kind = EnvelopeKind(self.kind)
        if not isinstance(self.status, EnvelopeStatus):
            self.status = EnvelopeStatus(self.status)

    def to_dict(self) -> dict[str, Any]:
        return _dc_to_dict(self)


@dataclass(slots=True)
class ContactEndpoint:
    id: str
    contact_id: str
    scheme: str
    address: str
    link_id: str | None = None
    priority: int = 100
    label: str = ""
    verified: bool = False
    last_seen_ts: float | None = None

    @property
    def uri(self) -> str:
        return f"{self.scheme}:{self.address}"

    def to_dict(self) -> dict[str, Any]:
        data = _dc_to_dict(self)
        data["uri"] = self.uri
        return data


@dataclass(slots=True)
class Contact:
    id: str
    display_name: str
    callsign: str | None = None
    notes: str = ""
    preferred_link_id: str | None = None
    tags: list[str] = field(default_factory=list)
    created_ts: float = 0.0
    updated_ts: float = 0.0
    endpoints: list[ContactEndpoint] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return _dc_to_dict(self)


@dataclass(slots=True)
class Artifact:
    id: str
    sha256: str
    kind: EnvelopeKind
    mime_type: str
    orig_filename: str
    rel_path: str
    size_bytes: int
    meta: dict[str, Any] = field(default_factory=dict)
    pinned: bool = False
    created_ts: float = 0.0

    def __post_init__(self) -> None:
        if not isinstance(self.kind, EnvelopeKind):
            self.kind = EnvelopeKind(self.kind)

    def to_dict(self) -> dict[str, Any]:
        return _dc_to_dict(self)


@dataclass(slots=True)
class PeerInfo:
    link_id: str
    link_kind: str
    address: str
    display_name: str = ""
    snr_db: float | None = None
    rssi_dbm: float | None = None
    hops: int | None = None
    battery_pct: float | None = None
    lat: float | None = None
    lon: float | None = None
    alt_m: float | None = None
    last_seen: float = 0.0
    meta: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return _dc_to_dict(self)


@dataclass(slots=True)
class AdapterCapabilities:
    kinds: frozenset[EnvelopeKind]
    max_text_bytes: int | None = None
    max_file_bytes: int | None = 0
    max_audio_s: float | None = None
    max_image_dims: tuple[int, int] | None = None
    supports_ack: bool = False
    supports_store_forward: bool = False
    supports_broadcast: bool = True
    supports_direct: bool = True
    supports_encryption: bool = False
    encryption_active: bool = False
    regulatory_domain: RegulatoryDomain = RegulatoryDomain.UNKNOWN
    half_duplex_rf: bool = True
    radio_group: str = "independent"
    modes: tuple[str, ...] = ()
    estimated_bps: float | None = None

    def __post_init__(self) -> None:
        if not isinstance(self.kinds, frozenset):
            self.kinds = frozenset(EnvelopeKind(k) for k in self.kinds)
        else:
            self.kinds = frozenset(
                k if isinstance(k, EnvelopeKind) else EnvelopeKind(k)
                for k in self.kinds
            )
        if not isinstance(self.regulatory_domain, RegulatoryDomain):
            self.regulatory_domain = RegulatoryDomain(self.regulatory_domain)

    def to_dict(self) -> dict[str, Any]:
        return _dc_to_dict(self)


@dataclass(slots=True)
class SendRequest:
    envelope_id: str
    recipient: str
    kind: EnvelopeKind
    text: str = ""
    payload: bytes = b""
    filename: str = ""
    mime_type: str = ""
    mode: str = ""
    lat: float | None = None
    lon: float | None = None
    alt_m: float | None = None
    channel: int | str | None = None
    meta: dict[str, Any] = field(default_factory=dict)

    def __post_init__(self) -> None:
        if not isinstance(self.kind, EnvelopeKind):
            self.kind = EnvelopeKind(self.kind)

    def to_dict(self) -> dict[str, Any]:
        data = _dc_to_dict(self)
        data.pop("payload", None)
        data["payload_len"] = len(self.payload)
        return data


@dataclass(slots=True)
class SendResult:
    ok: bool
    transport_id: str = ""
    status: EnvelopeStatus = EnvelopeStatus.SENT
    error: str = ""
    rf_meta: dict[str, Any] = field(default_factory=dict)
    raw_meta: dict[str, Any] = field(default_factory=dict)

    def __post_init__(self) -> None:
        if not isinstance(self.status, EnvelopeStatus):
            self.status = EnvelopeStatus(self.status)

    def to_dict(self) -> dict[str, Any]:
        return _dc_to_dict(self)


@dataclass(slots=True)
class RelayRule:
    id: str
    name: str
    enabled: bool = False
    src_link_id: str | None = None
    src_link_kind: str | None = None
    dst_link_id: str = ""
    kinds: tuple[str, ...] = ("text",)
    sender_allowlist: tuple[str, ...] = ()
    text_regex: str = ""
    recipient_override: str = ""
    allow_encrypted_to_amateur: bool = False
    max_hops: int = 1
    truncate_text: bool = False
    rate_limit_per_min: int = 10
    created_ts: float = 0.0
    updated_ts: float = 0.0

    def to_dict(self) -> dict[str, Any]:
        return _dc_to_dict(self)


@dataclass(slots=True)
class RigProfile:
    id: str
    label: str
    rig_group: str = "rig0"
    freq_hz: int = 145050000
    mode: str = "FM"
    passband_hz: int = 12500
    adapter_id: str = ""
    adapter_params: dict[str, Any] = field(default_factory=dict)
    tot_s: float = 60.0
    tx_gain: float = 0.75

    def to_dict(self) -> dict[str, Any]:
        return _dc_to_dict(self)


@dataclass(slots=True)
class RigState:
    rig_group: str
    profile_id: str | None = None
    owner_id: str | None = None
    state: str = "idle"
    freq_hz: int = 0
    mode: str = ""
    passband_hz: int = 0
    ptt: bool = False
    strength_db: float | None = None
    s_meter: str = ""
    connected: bool = False
    supports_cat: bool = False
    cat_synced: bool = False
    backend: str = ""
    updated_at: float = 0.0

    def to_dict(self) -> dict[str, Any]:
        return _dc_to_dict(self)


_APRS_ZERO_SSID_RE = re.compile(r"^([A-Z0-9]{1,6})-0$")
_MESH_HEX_RE = re.compile(r"^(?:!|0x)?([0-9a-fA-F]{8})$")
_LXMF_HEX_RE = re.compile(r"^[0-9a-fA-F]{32}$")


def normalize_address(scheme: str, raw: str) -> str:
    """Normalize a transport endpoint address according to its scheme."""
    scheme_l = (scheme or "").strip().lower()
    val = (raw or "").strip()
    if not val:
        return ""

    prefix = f"{scheme_l}:"
    if scheme_l and val.lower().startswith(prefix):
        val = val[len(prefix) :].strip()

    if scheme_l in ("crowcall", "fldigi", "js8call", "sstv"):
        return " ".join(val.split()).upper()

    if scheme_l == "aprs":
        cleaned = " ".join(val.split()).upper()
        match = _APRS_ZERO_SSID_RE.match(cleaned)
        if match:
            return match.group(1)
        return cleaned

    if scheme_l == "meshtastic":
        lowered = val.lower()
        if lowered in ("^all", "broadcast"):
            return "^all"
        match = _MESH_HEX_RE.match(val)
        if match:
            return f"!{match.group(1).lower()}"
        return val.strip()

    if scheme_l == "lxmf":
        stripped = val.strip().strip("<>").replace(":", "").replace(" ", "")
        if _LXMF_HEX_RE.match(stripped):
            return stripped.lower()
        return stripped.lower()

    if scheme_l == "pipe":
        return val.strip()

    return val.strip()


def compute_thread_key(
    direction: Direction | str,
    contact_id: str | None,
    sender: str,
    recipient: str,
    link_id: str,
    link_kind: str,
) -> str:
    """Compute a stable conversation thread key grouping RX and TX messages."""
    if contact_id:
        return f"contact:{contact_id}"

    dir_val = direction.value if isinstance(direction, Direction) else str(direction).lower()
    if dir_val == Direction.TX.value:
        peer_raw = recipient or sender
    else:
        peer_raw = sender or recipient

    peer_norm = normalize_address(link_kind, peer_raw) if peer_raw else "*"
    if not peer_norm:
        peer_norm = "*"
    if link_id:
        return f"link:{link_id}:{peer_norm}"
    return f"kind:{(link_kind or '').strip().lower()}:{peer_norm}"
