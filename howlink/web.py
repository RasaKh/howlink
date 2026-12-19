"""Flask web server, REST API, SSE stream, and security guards for HOWLINK."""

from __future__ import annotations

import base64
import binascii
import hashlib
import hmac
import json
import logging
import queue
import secrets
import time
from collections.abc import Iterator
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

from flask import (
    Flask,
    Response,
    has_request_context,
    jsonify,
    request,
    send_from_directory,
    session,
    stream_with_context,
)
from flask.sessions import SecureCookieSessionInterface
from werkzeug.exceptions import HTTPException

from . import __version__
from .config import ConfigValidationError, assert_no_runtime_daemon_override
from .models import (
    Contact,
    ContactEndpoint,
    EnvelopeKind,
    EnvelopeStatus,
    RelayRule,
    new_id,
    normalize_address,
)
from .radio import ChannelBusyError, RadioError
from .rigctl import RigError
from .router import HowlinkCore, bus_event_to_sse
from .store import sanitize_filename

logger = logging.getLogger(__name__)

STRICT_CSP = (
    "default-src 'self'; "
    "script-src 'self'; "
    "style-src 'self'; "
    "img-src 'self' data: blob:; "
    "media-src 'self' blob:; "
    "connect-src 'self'; "
    "object-src 'none'; "
    "base-uri 'none'; "
    "frame-ancestors 'none'"
)

STRICT_EMBED_CSP = (
    "default-src 'self'; "
    "script-src 'self'; "
    "style-src 'self'; "
    "img-src 'self' data: blob:; "
    "media-src 'self' blob:; "
    "connect-src 'self'; "
    "object-src 'none'; "
    "base-uri 'none'; "
    "frame-ancestors 'self'"
)


class _SubpathSessionInterface(SecureCookieSessionInterface):
    """Scope session cookies to WSGI SCRIPT_NAME when mounted under a subpath."""

    def get_cookie_path(self, app: Flask) -> str:
        explicit = app.config.get("SESSION_COOKIE_PATH")
        if explicit:
            return str(explicit)
        if has_request_context() and request.script_root:
            return request.script_root
        return super().get_cookie_path(app)

ARTIFACT_CSP = "default-src 'none'; sandbox"
_MUTATING_METHODS = frozenset({"POST", "PUT", "PATCH", "DELETE"})
_HEARTBEAT_S = 15.0
_MAX_BYTES_SANDBOX = 2 * 1024 * 1024
_MAX_BYTES_DEFAULT = 8 * 1024 * 1024

_PNG_MAGIC = b"\x89PNG\r\n\x1a\n"


def _magic_inline_mime(data: bytes) -> str | None:
    """Return safe inline MIME type only for magic-byte verified PNG or WAV."""
    if data.startswith(_PNG_MAGIC):
        return "image/png"
    if len(data) >= 12 and data[:4] == b"RIFF" and data[8:12] == b"WAVE":
        return "audio/wav"
    return None


def _is_same_origin(origin_or_referer: str, req_scheme: str, req_host: str) -> bool:
    parsed = urlparse(origin_or_referer)
    if not parsed.scheme or not parsed.netloc:
        return False
    return (
        parsed.scheme.lower() == req_scheme.lower()
        and parsed.netloc.lower() == req_host.lower()
    )


def _extract_bearer_token(header_val: str | None) -> str | None:
    if not header_val:
        return None
    parts = header_val.strip().split(" ", 1)
    if len(parts) != 2 or parts[0].lower() != "bearer":
        return None
    tok = parts[1].strip()
    return tok or None


def _json_body() -> dict[str, Any]:
    if not request.data and not request.content_length:
        return {}
    data = request.get_json(silent=True)
    if data is None:
        return {}
    if not isinstance(data, dict):
        raise ValueError("JSON body must be an object")
    return data


def _format_sse(event_id: int, event_name: str, data: dict[str, Any]) -> str:
    payload = json.dumps(data, separators=(",", ":"), ensure_ascii=False)
    return f"id: {event_id}\nevent: {event_name}\ndata: {payload}\n\n"


def _parse_bool(val: Any, default: bool = False) -> bool:
    if val is None:
        return default
    if isinstance(val, bool):
        return val
    if isinstance(val, (int, float)):
        return bool(val)
    if isinstance(val, str):
        return val.strip().lower() in ("1", "true", "yes", "on")
    return default


def create_app(
    core: HowlinkCore,
    *,
    sandbox: bool = False,
    auth_token: str | None = None,
    static_dir: str | Path | None = None,
    heartbeat_s: float = _HEARTBEAT_S,
    allow_embed: bool = False,
    cookie_path: str | None = None,
) -> Flask:
    """Create the Flask application serving HOWLINK's REST API, SSE stream, and UI."""
    resolved_static = (
        Path(static_dir).resolve()
        if static_dir is not None
        else (Path(__file__).resolve().parent / "static")
    )

    app = Flask(
        __name__,
        static_folder=str(resolved_static),
        static_url_path="/static",
    )
    app.session_interface = _SubpathSessionInterface()

    eff_token = auth_token.strip() if isinstance(auth_token, str) and auth_token.strip() else None
    auth_required = eff_token is not None
    secret_bytes = secrets.token_bytes(32)
    app.config.update(
        SECRET_KEY=secret_bytes,
        MAX_CONTENT_LENGTH=_MAX_BYTES_SANDBOX if sandbox else _MAX_BYTES_DEFAULT,
        SESSION_COOKIE_NAME="howlink_session",
        SESSION_COOKIE_PATH=cookie_path if cookie_path else None,
        SESSION_COOKIE_HTTPONLY=True,
        SESSION_COOKIE_SAMESITE="Strict",
        SESSION_COOKIE_SECURE=False,
        JSON_SORT_KEYS=False,
    )
    expected_session_digest = (
        hmac.new(secret_bytes, eff_token.encode("utf-8"), hashlib.sha256).hexdigest()
        if eff_token is not None
        else None
    )

    def _is_authenticated() -> bool:
        if not auth_required or eff_token is None or expected_session_digest is None:
            return True
        # Never accept ?token= query parameters.
        bearer = _extract_bearer_token(request.headers.get("Authorization"))
        if bearer is not None and hmac.compare_digest(bearer, eff_token):
            return True
        cookie_digest = session.get("hl_auth")
        if isinstance(cookie_digest, str) and hmac.compare_digest(
            cookie_digest, expected_session_digest
        ):
            return True
        return False

    def _csrf_error() -> tuple[Response, int] | None:
        if request.method not in _MUTATING_METHODS:
            return None
        if request.headers.get("X-Howlink-Request") != "1":
            return jsonify({"error": "missing or invalid X-Howlink-Request header"}), 403

        sfs = request.headers.get("Sec-Fetch-Site")
        if sfs and sfs.strip().lower() not in ("same-origin", "none"):
            return jsonify({"error": "cross-site request rejected"}), 403

        origin = request.headers.get("Origin")
        if origin:
            if not _is_same_origin(origin, request.scheme, request.host):
                return jsonify({"error": "origin mismatch"}), 403
        else:
            referer = request.headers.get("Referer")
            if referer and not _is_same_origin(referer, request.scheme, request.host):
                return jsonify({"error": "referer mismatch"}), 403
        return None

    @app.before_request
    def _security_gates():
        csrf_resp = _csrf_error()
        if csrf_resp is not None:
            return csrf_resp

        path = request.path
        if not path.startswith("/api/"):
            return None
        if path in ("/api/health", "/api/auth/login", "/api/auth/logout"):
            return None
        if not _is_authenticated():
            return jsonify({"error": "unauthorized"}), 401
        return None

    @app.after_request
    def _security_headers(resp: Response) -> Response:
        if "Content-Security-Policy" not in resp.headers:
            resp.headers["Content-Security-Policy"] = (
                STRICT_EMBED_CSP if allow_embed else STRICT_CSP
            )
        resp.headers["X-Content-Type-Options"] = "nosniff"
        resp.headers["X-Frame-Options"] = "SAMEORIGIN" if allow_embed else "DENY"
        resp.headers["Referrer-Policy"] = "no-referrer"
        return resp

    @app.errorhandler(HTTPException)
    def _handle_http_error(exc: HTTPException):
        if request.path.startswith("/api/"):
            return jsonify({"error": exc.description or exc.name}), exc.code or 500
        return exc

    @app.errorhandler(413)
    def _handle_too_large(_exc):
        return jsonify({"error": "payload too large"}), 413

    # ------------------------------------------------------------------
    # Static UI
    # ------------------------------------------------------------------
    @app.route("/", methods=["GET"])
    def _index():
        if not (resolved_static / "index.html").is_file():
            return jsonify({"error": "static UI not installed"}), 404
        return send_from_directory(resolved_static, "index.html")

    @app.route("/<path:filename>", methods=["GET"])
    def _static_root_file(filename: str):
        if filename.startswith("api/"):
            return jsonify({"error": "not found"}), 404
        candidate = resolved_static / filename
        if not candidate.is_file():
            return jsonify({"error": "not found"}), 404
        return send_from_directory(resolved_static, filename)

    # ------------------------------------------------------------------
    # Health & Authentication
    # ------------------------------------------------------------------
    @app.route("/api/health", methods=["GET"])
    def _health():
        return jsonify(
            {
                "ok": True,
                "version": __version__,
                "sandbox": bool(sandbox),
                "auth_required": auth_required,
                "authenticated": _is_authenticated(),
                "links": len(core.list_links()),
            }
        )

    @app.route("/api/auth/login", methods=["POST"])
    def _auth_login():
        if not auth_required or eff_token is None or expected_session_digest is None:
            return jsonify({"ok": True, "auth_required": False, "authenticated": True})
        try:
            body = _json_body()
        except ValueError as exc:
            return jsonify({"error": str(exc)}), 400
        supplied = str(body.get("token") or "")
        if not supplied or not hmac.compare_digest(supplied, eff_token):
            return jsonify({"error": "invalid token"}), 401
        session.clear()
        session["hl_auth"] = expected_session_digest
        return jsonify({"ok": True, "auth_required": True, "authenticated": True})

    @app.route("/api/auth/logout", methods=["POST"])
    def _auth_logout():
        session.clear()
        return jsonify({"ok": True, "authenticated": not auth_required})

    # ------------------------------------------------------------------
    # SSE event stream
    # ------------------------------------------------------------------
    @app.route("/api/events", methods=["GET"])
    def _events():
        raw_last = (request.headers.get("Last-Event-ID") or "").strip()
        last_id: int | None = None
        if raw_last:
            try:
                parsed = int(raw_last)
                if parsed >= 0:
                    last_id = parsed
            except ValueError:
                last_id = None

        # Subscribe before replaying so no events fall between replay and live stream.
        eq = core.bus.subscribe_queue(("*",), maxsize=256)
        replay_events: list[Any] = []
        resync = False
        if last_id is not None:
            replay_events, resync = core.bus.replay_since(last_id)

        def _generate() -> Iterator[str]:
            last_emitted = last_id if last_id is not None else -1
            last_hb = time.monotonic()
            try:
                if resync:
                    cur_seq = core.bus.latest_seq
                    yield _format_sse(
                        cur_seq,
                        "resync_required",
                        {"reason": "last_event_id_expired", "current_seq": cur_seq},
                    )
                for ev in replay_events:
                    translated = bus_event_to_sse(ev)
                    if translated is not None:
                        ev_name, ev_payload = translated
                        last_emitted = max(last_emitted, ev.seq)
                        yield _format_sse(ev.seq, ev_name, ev_payload)

                yield ": connected\n\n"
                while not core._stopped and not getattr(core.bus, "_closed", False):
                    try:
                        ev = eq.get(timeout=min(1.0, heartbeat_s))
                    except queue.Empty:
                        now = time.monotonic()
                        if now - last_hb >= heartbeat_s:
                            last_hb = now
                            yield ": ping\n\n"
                        continue
                    if ev.topic != "system.resync_required" and ev.seq <= last_emitted:
                        continue
                    translated = bus_event_to_sse(ev)
                    if translated is None:
                        continue
                    ev_name, ev_payload = translated
                    if ev.topic != "system.resync_required":
                        last_emitted = ev.seq
                    last_hb = time.monotonic()
                    yield _format_sse(ev.seq, ev_name, ev_payload)
            except GeneratorExit:
                pass
            finally:
                eq.close()

        headers = {
            "Cache-Control": "no-cache, no-transform",
            "X-Accel-Buffering": "no",
            "Connection": "keep-alive",
        }
        return Response(
            stream_with_context(_generate()),
            mimetype="text/event-stream",
            headers=headers,
        )

    # ------------------------------------------------------------------
    # State & Messages
    # ------------------------------------------------------------------
    @app.route("/api/state", methods=["GET"])
    def _state():
        snap = core.snapshot()
        snap["sandbox"] = bool(sandbox)
        snap["auth_required"] = auth_required
        snap["version"] = __version__
        snap["impairments"] = (
            core.sandbox.get_impairments()
            if (sandbox and core.sandbox is not None)
            else None
        )
        return jsonify(snap)

    @app.route("/api/messages", methods=["GET"])
    def _messages():
        contact_id = request.args.get("contact_id") or None
        link_id = request.args.get("link_id") or None
        kind = request.args.get("kind") or None
        before_id = request.args.get("before_id") or None
        search = request.args.get("search") or request.args.get("q") or None
        raw_limit = request.args.get("limit", "50")
        try:
            limit = max(1, min(int(raw_limit), 1000))
        except ValueError:
            return jsonify({"error": "invalid limit"}), 400
        envs = core.store.list_envelopes(
            contact_id=contact_id,
            link_id=link_id,
            kind=kind,
            before_id=before_id,
            limit=limit,
            search=search,
        )
        return jsonify(
            {
                "messages": [e.to_dict() for e in envs],
                "count": len(envs),
                "has_more": len(envs) == limit,
                "next_before_id": envs[-1].id if len(envs) == limit else None,
            }
        )

    @app.route("/api/send", methods=["POST"])
    def _send():
        payload_bytes = b""
        filename = ""
        mime_type = ""
        meta: dict[str, Any] = {}

        if request.content_type and "multipart/form-data" in request.content_type.lower():
            form = request.form
            link_id = form.get("link_id") or None
            contact_id = form.get("contact_id") or None
            recipient = form.get("recipient") or ""
            kind = form.get("kind") or EnvelopeKind.TEXT.value
            text = form.get("text") or ""
            mode = form.get("mode") or ""
            channel_raw = form.get("channel")
            channel = int(channel_raw) if (channel_raw and channel_raw.isdigit()) else channel_raw
            try:
                lat = float(form["lat"]) if form.get("lat") not in (None, "") else None
                lon = float(form["lon"]) if form.get("lon") not in (None, "") else None
                alt_m = float(form["alt_m"]) if form.get("alt_m") not in (None, "") else None
            except (TypeError, ValueError):
                return jsonify({"error": "invalid lat, lon, or alt_m"}), 400
            fobj = request.files.get("file")
            if fobj is not None:
                payload_bytes = fobj.read()
                filename = sanitize_filename(fobj.filename or "", "upload.bin")
                mime_type = fobj.mimetype or ""
                if not form.get("kind"):
                    kind = "image" if mime_type.startswith("image/") else (
                        "voice" if mime_type.startswith("audio/") else "file"
                    )
        else:
            try:
                body = _json_body()
                assert_no_runtime_daemon_override(body)
            except (ValueError, ConfigValidationError) as exc:
                return jsonify({"error": str(exc)}), 400
            link_id = body.get("link_id") or None
            contact_id = body.get("contact_id") or None
            recipient = str(body.get("recipient") or "")
            kind = str(body.get("kind") or EnvelopeKind.TEXT.value)
            text = str(body.get("text") or "")
            mode = str(body.get("mode") or "")
            filename = sanitize_filename(str(body.get("filename") or ""), "")
            mime_type = str(body.get("mime_type") or "")
            try:
                lat = float(body["lat"]) if body.get("lat") is not None else None
                lon = float(body["lon"]) if body.get("lon") is not None else None
                alt_m = float(body["alt_m"]) if body.get("alt_m") is not None else None
            except (TypeError, ValueError):
                return jsonify({"error": "invalid lat, lon, or alt_m"}), 400
            channel = body.get("channel")
            if isinstance(body.get("meta"), dict):
                meta = dict(body["meta"])
            b64 = body.get("payload_b64") or body.get("data_b64")
            if b64:
                try:
                    payload_bytes = base64.b64decode(str(b64), validate=True)
                except (binascii.Error, ValueError):
                    return jsonify({"error": "invalid base64 payload"}), 400

        try:
            env = core.send_message(
                link_id=link_id,
                contact_id=contact_id,
                recipient=recipient,
                kind=kind,
                text=text,
                payload=payload_bytes,
                filename=filename,
                mime_type=mime_type,
                mode=mode,
                lat=lat,
                lon=lon,
                alt_m=alt_m,
                channel=channel,
                meta=meta,
            )
        except KeyError as exc:
            return jsonify({"error": str(exc)}), 404
        except ValueError as exc:
            return jsonify({"error": str(exc)}), 400

        ok = env.status not in (EnvelopeStatus.FAILED, EnvelopeStatus.ABORTED)
        return jsonify({"ok": ok, "envelope": env.to_dict()}), (201 if ok else 502)

    @app.route("/api/forward/<envelope_id>", methods=["POST"])
    def _forward(envelope_id: str):
        try:
            body = _json_body()
            assert_no_runtime_daemon_override(body)
        except (ValueError, ConfigValidationError) as exc:
            return jsonify({"error": str(exc)}), 400

        dst_link_id = str(body.get("dst_link_id") or "").strip()
        if not dst_link_id:
            return jsonify({"error": "dst_link_id is required"}), 400

        try:
            max_hops = int(body.get("max_hops", 1))
        except (TypeError, ValueError):
            return jsonify({"error": "invalid max_hops"}), 400

        try:
            plan, sent = core.forward_envelope(
                envelope_id,
                dst_link_id,
                recipient=str(body.get("recipient") or ""),
                mode=str(body.get("mode") or ""),
                truncate_text=_parse_bool(body.get("truncate_text"), False),
                confirm_declassify_to_amateur=_parse_bool(
                    body.get("confirm_declassify_to_amateur"), False
                ),
                max_hops=max_hops,
                dry_run=_parse_bool(body.get("dry_run"), False),
            )
        except KeyError as exc:
            return jsonify({"error": str(exc)}), 404
        except ValueError as exc:
            return jsonify({"error": str(exc)}), 400

        if not plan.ok:
            return (
                jsonify(
                    {
                        "ok": False,
                        "error": "; ".join(plan.errors),
                        "plan": plan.to_dict(),
                        "envelope": None,
                    }
                ),
                409,
            )
        if sent is None:
            return jsonify({"ok": True, "dry_run": True, "plan": plan.to_dict(), "envelope": None})
        return jsonify({"ok": True, "plan": plan.to_dict(), "envelope": sent.to_dict()}), 201

    # ------------------------------------------------------------------
    # Contacts & Endpoints
    # ------------------------------------------------------------------
    @app.route("/api/contacts", methods=["GET"])
    def _list_contacts():
        search = request.args.get("search") or request.args.get("q") or None
        contacts = core.store.list_contacts(search=search)
        return jsonify({"contacts": [c.to_dict() for c in contacts]})

    @app.route("/api/contacts", methods=["POST"])
    def _upsert_contact():
        try:
            body = _json_body()
        except ValueError as exc:
            return jsonify({"error": str(exc)}), 400
        display_name = str(body.get("display_name") or "").strip()
        if not display_name:
            return jsonify({"error": "display_name is required"}), 400
        cid = str(body.get("id") or "").strip() or new_id()
        raw_eps = body.get("endpoints") if isinstance(body.get("endpoints"), list) else []
        endpoints: list[ContactEndpoint] = []
        for item in raw_eps:
            if not isinstance(item, dict):
                continue
            scheme = str(item.get("scheme") or "").strip().lower()
            address = str(item.get("address") or "").strip()
            if not scheme or not address:
                continue
            try:
                priority = int(item.get("priority", 100))
            except (TypeError, ValueError):
                return jsonify({"error": "invalid endpoint priority"}), 400
            endpoints.append(
                ContactEndpoint(
                    id=str(item.get("id") or ""),
                    contact_id=cid,
                    scheme=scheme,
                    address=normalize_address(scheme, address),
                    link_id=str(item["link_id"]).strip() if item.get("link_id") else None,
                    priority=priority,
                    label=str(item.get("label") or ""),
                    verified=_parse_bool(item.get("verified"), False),
                )
            )
        tags_raw = body.get("tags")
        tags = [str(t) for t in tags_raw] if isinstance(tags_raw, list) else []
        contact = Contact(
            id=cid,
            display_name=display_name,
            callsign=str(body["callsign"]).strip().upper() if body.get("callsign") else None,
            notes=str(body.get("notes") or ""),
            preferred_link_id=(
                str(body["preferred_link_id"]).strip() if body.get("preferred_link_id") else None
            ),
            tags=tags,
            endpoints=endpoints,
        )
        saved = core.store.upsert_contact(contact)
        return jsonify({"ok": True, "contact": saved.to_dict()}), 201

    @app.route("/api/contacts", methods=["DELETE"])
    def _delete_contact_body():
        try:
            body = _json_body()
        except ValueError as exc:
            return jsonify({"error": str(exc)}), 400
        cid = str(request.args.get("id") or body.get("id") or "").strip()
        if not cid:
            return jsonify({"error": "contact id is required"}), 400
        if not core.store.delete_contact(cid):
            return jsonify({"error": "contact not found"}), 404
        return jsonify({"ok": True, "deleted": cid})

    @app.route("/api/contacts/<contact_id>", methods=["DELETE"])
    def _delete_contact(contact_id: str):
        if not core.store.delete_contact(contact_id):
            return jsonify({"error": "contact not found"}), 404
        return jsonify({"ok": True, "deleted": contact_id})

    @app.route("/api/contacts/<contact_id>/endpoints", methods=["POST"])
    def _add_endpoint(contact_id: str):
        if core.store.get_contact(contact_id) is None:
            return jsonify({"error": "contact not found"}), 404
        try:
            body = _json_body()
        except ValueError as exc:
            return jsonify({"error": str(exc)}), 400
        scheme = str(body.get("scheme") or "").strip().lower()
        address = str(body.get("address") or "").strip()
        if not scheme or not address:
            return jsonify({"error": "scheme and address are required"}), 400
        link_id = str(body["link_id"]).strip() if body.get("link_id") else None
        try:
            priority = int(body.get("priority", 100))
        except (TypeError, ValueError):
            return jsonify({"error": "invalid priority"}), 400
        label = str(body.get("label") or "")
        verified = _parse_bool(body.get("verified"), False)
        retroactive = _parse_bool(body.get("retroactive"), True)

        if retroactive:
            ep, attached = core.store.assign_contact_to_endpoint(
                contact_id,
                scheme,
                address,
                link_id,
                label=label,
                verified=verified,
                priority=priority,
            )
        else:
            ep = core.store.add_endpoint(
                ContactEndpoint(
                    id="",
                    contact_id=contact_id,
                    scheme=scheme,
                    address=normalize_address(scheme, address),
                    link_id=link_id,
                    priority=priority,
                    label=label,
                    verified=verified,
                )
            )
            attached = 0
        return jsonify({"ok": True, "endpoint": ep.to_dict(), "attached_envelopes": attached}), 201

    @app.route("/api/contacts/<contact_id>/endpoints", methods=["DELETE"])
    def _delete_endpoint_body(contact_id: str):
        if core.store.get_contact(contact_id) is None:
            return jsonify({"error": "contact not found"}), 404
        try:
            body = _json_body()
        except ValueError as exc:
            return jsonify({"error": str(exc)}), 400
        ep_id = str(
            request.args.get("endpoint_id")
            or request.args.get("id")
            or body.get("endpoint_id")
            or body.get("id")
            or ""
        ).strip()
        if not ep_id:
            return jsonify({"error": "endpoint_id is required"}), 400
        if not core.store.delete_endpoint(ep_id):
            return jsonify({"error": "endpoint not found"}), 404
        return jsonify({"ok": True, "deleted": ep_id})

    @app.route("/api/contacts/<contact_id>/endpoints/<endpoint_id>", methods=["DELETE"])
    def _delete_endpoint_path(contact_id: str, endpoint_id: str):
        if core.store.get_contact(contact_id) is None:
            return jsonify({"error": "contact not found"}), 404
        if not core.store.delete_endpoint(endpoint_id):
            return jsonify({"error": "endpoint not found"}), 404
        return jsonify({"ok": True, "deleted": endpoint_id})

    # ------------------------------------------------------------------
    # Rig & Links
    # ------------------------------------------------------------------
    @app.route("/api/rig/profile", methods=["GET"])
    def _get_rig_profile():
        rigs = [rs.to_dict() for rs in core.get_rig_states()]
        profiles = [p.to_dict() for p in core.list_profiles()]
        active = rigs[0]["profile_id"] if rigs else None
        return jsonify({"rigs": rigs, "profiles": profiles, "active_profile_id": active})

    @app.route("/api/rig/profile", methods=["POST"])
    def _set_rig_profile():
        try:
            body = _json_body()
            assert_no_runtime_daemon_override(body)
        except (ValueError, ConfigValidationError) as exc:
            return jsonify({"error": str(exc)}), 400
        profile_id = str(body.get("profile_id") or body.get("id") or "").strip()
        if not profile_id:
            return jsonify({"error": "profile_id is required"}), 400
        try:
            status = core.switch_rig_profile(
                profile_id,
                force=_parse_bool(body.get("force"), False),
                rollback=_parse_bool(body.get("rollback"), True),
            )
        except KeyError as exc:
            return jsonify({"error": str(exc)}), 404
        except ChannelBusyError as exc:
            return jsonify({"error": str(exc)}), 409
        except (RigError, RadioError, ValueError) as exc:
            return jsonify({"error": str(exc)}), 400
        return jsonify({"ok": True, "rig": status})

    @app.route("/api/rig/freq", methods=["POST"])
    def _set_rig_freq():
        try:
            body = _json_body()
            assert_no_runtime_daemon_override(body)
        except (ValueError, ConfigValidationError) as exc:
            return jsonify({"error": str(exc)}), 400
        if "freq_hz" not in body or body["freq_hz"] is None:
            return jsonify({"error": "freq_hz is required"}), 400
        try:
            state = core.set_rig_freq(
                int(body["freq_hz"]),
                mode=str(body["mode"]) if body.get("mode") else None,
                passband_hz=(
                    int(body["passband_hz"]) if body.get("passband_hz") is not None else None
                ),
                rig_group=str(body.get("rig_group") or "rig0"),
            )
        except KeyError as exc:
            return jsonify({"error": str(exc)}), 404
        except RuntimeError as exc:
            return jsonify({"error": str(exc)}), 409
        except (TypeError, ValueError) as exc:
            return jsonify({"error": str(exc)}), 400
        return jsonify({"ok": True, "rig_state": state})

    @app.route("/api/links/<link_id>/mode", methods=["POST"])
    def _set_link_mode(link_id: str):
        try:
            body = _json_body()
            assert_no_runtime_daemon_override(body)
        except (ValueError, ConfigValidationError) as exc:
            return jsonify({"error": str(exc)}), 400
        mode = str(body.get("mode") or "").strip()
        if not mode:
            return jsonify({"error": "mode is required"}), 400
        try:
            result = core.set_link_mode(link_id, mode)
        except KeyError as exc:
            return jsonify({"error": str(exc)}), 404
        except (NotImplementedError, ValueError) as exc:
            return jsonify({"error": str(exc)}), 400
        adapter = core.get_adapter(link_id)
        caps = core._safe_caps(adapter) if adapter is not None else {}
        return jsonify(
            {
                "ok": True,
                "link_id": link_id,
                "result": result,
                "capabilities": caps,
            }
        )

    @app.route("/api/links/<link_id>/announce", methods=["POST"])
    def _announce_link(link_id: str):
        try:
            result = core.announce_link(link_id)
        except KeyError as exc:
            return jsonify({"error": str(exc)}), 404
        return jsonify(result)

    # ------------------------------------------------------------------
    # Artifacts (magic-byte guarded)
    # ------------------------------------------------------------------
    @app.route("/api/artifacts/<artifact_id>", methods=["GET"])
    def _get_artifact(artifact_id: str):
        art = core.store.get_artifact(artifact_id)
        if art is None:
            return jsonify({"error": "artifact not found"}), 404
        data = core.store.read_artifact_bytes(artifact_id)
        if data is None:
            return jsonify({"error": "artifact data missing"}), 404

        safe_name = sanitize_filename(art.orig_filename, fallback=f"{artifact_id}.bin")
        want_inline = request.args.get("inline") == "1"
        inline_mime = _magic_inline_mime(data) if want_inline else None

        if inline_mime is not None:
            resp = Response(data, mimetype=inline_mime)
            resp.headers["Content-Disposition"] = f'inline; filename="{safe_name}"'
        else:
            resp = Response(data, mimetype="application/octet-stream")
            resp.headers["Content-Disposition"] = f'attachment; filename="{safe_name}"'

        resp.headers["Content-Security-Policy"] = ARTIFACT_CSP
        resp.headers["X-Content-Type-Options"] = "nosniff"
        return resp

    # ------------------------------------------------------------------
    # Relay rules
    # ------------------------------------------------------------------
    @app.route("/api/relay/rules", methods=["GET"])
    def _list_relay_rules():
        rules = [r.to_dict() for r in core.store.list_relay_rules()]
        audit = core.store.list_relay_audit(limit=50)
        return jsonify({"rules": rules, "audit": audit})

    @app.route("/api/relay/rules", methods=["POST"])
    def _upsert_relay_rule():
        try:
            body = _json_body()
            # Reject external daemon fields and allow_encrypted_to_amateur via API.
            assert_no_runtime_daemon_override(body)
        except (ValueError, ConfigValidationError) as exc:
            return jsonify({"error": str(exc)}), 400

        name = str(body.get("name") or "").strip()
        dst_link_id = str(body.get("dst_link_id") or "").strip()
        if not name or not dst_link_id:
            return jsonify({"error": "name and dst_link_id are required"}), 400

        kinds_raw = body.get("kinds")
        kinds = (
            tuple(str(k).strip().lower() for k in kinds_raw if str(k).strip())
            if isinstance(kinds_raw, list) and kinds_raw
            else ("text",)
        )
        allow_raw = body.get("sender_allowlist")
        allowlist = (
            tuple(str(s).strip() for s in allow_raw if str(s).strip())
            if isinstance(allow_raw, list)
            else ()
        )
        try:
            max_hops = max(1, min(int(body.get("max_hops", 1)), 3))
            rate_limit = max(0, min(int(body.get("rate_limit_per_min", 10)), 120))
        except (TypeError, ValueError):
            return jsonify({"error": "invalid max_hops or rate_limit_per_min"}), 400

        rule = RelayRule(
            id=str(body.get("id") or "").strip() or new_id(),
            name=name,
            enabled=_parse_bool(body.get("enabled"), False),
            src_link_id=str(body["src_link_id"]).strip() if body.get("src_link_id") else None,
            src_link_kind=(
                str(body["src_link_kind"]).strip().lower() if body.get("src_link_kind") else None
            ),
            dst_link_id=dst_link_id,
            kinds=kinds,
            sender_allowlist=allowlist,
            text_regex=str(body.get("text_regex") or ""),
            recipient_override=str(body.get("recipient_override") or ""),
            allow_encrypted_to_amateur=False,
            max_hops=max_hops,
            truncate_text=_parse_bool(body.get("truncate_text"), False),
            rate_limit_per_min=rate_limit,
        )
        saved = core.store.upsert_relay_rule(rule)
        return jsonify({"ok": True, "rule": saved.to_dict()}), 201

    @app.route("/api/relay/rules", methods=["DELETE"])
    def _delete_relay_rule_body():
        try:
            body = _json_body()
        except ValueError as exc:
            return jsonify({"error": str(exc)}), 400
        rid = str(request.args.get("id") or body.get("id") or "").strip()
        if not rid:
            return jsonify({"error": "rule id is required"}), 400
        if not core.store.delete_relay_rule(rid):
            return jsonify({"error": "relay rule not found"}), 404
        return jsonify({"ok": True, "deleted": rid})

    @app.route("/api/relay/rules/<rule_id>", methods=["DELETE"])
    def _delete_relay_rule_path(rule_id: str):
        if not core.store.delete_relay_rule(rule_id):
            return jsonify({"error": "relay rule not found"}), 404
        return jsonify({"ok": True, "deleted": rule_id})

    # ------------------------------------------------------------------
    # Export, EmComm macros / ICS-213, and SSTV fastbw video
    # ------------------------------------------------------------------
    @app.route("/api/export/adif", methods=["GET"])
    def _export_adif():
        link_id = request.args.get("link_id") or None
        raw_limit = request.args.get("limit", "1000")
        try:
            limit = max(1, min(int(raw_limit), 1000))
        except ValueError:
            return jsonify({"error": "invalid limit"}), 400
        body = core.export_adif(limit=limit, link_id=link_id)
        resp = Response(body, mimetype="text/plain; charset=utf-8")
        resp.headers["Content-Disposition"] = 'attachment; filename="howlink-logbook.adi"'
        resp.headers["Content-Security-Policy"] = ARTIFACT_CSP
        resp.headers["X-Content-Type-Options"] = "nosniff"
        return resp

    @app.route("/api/export/json", methods=["GET"])
    def _export_json():
        link_id = request.args.get("link_id") or None
        raw_limit = request.args.get("limit", "1000")
        try:
            limit = max(1, min(int(raw_limit), 1000))
        except ValueError:
            return jsonify({"error": "invalid limit"}), 400
        body = core.export_json(limit=limit, link_id=link_id)
        resp = Response(body, mimetype="application/json")
        resp.headers["Content-Disposition"] = 'attachment; filename="howlink-logbook.json"'
        resp.headers["Content-Security-Policy"] = ARTIFACT_CSP
        resp.headers["X-Content-Type-Options"] = "nosniff"
        return resp

    @app.route("/api/emcomm/macro", methods=["POST"])
    def _emcomm_macro():
        try:
            body = _json_body()
            assert_no_runtime_daemon_override(body)
        except (ValueError, ConfigValidationError) as exc:
            return jsonify({"error": str(exc)}), 400

        link_id = str(body.get("link_id") or "").strip()
        macro_id = str(body.get("macro_id") or "").strip()
        if not link_id or not macro_id:
            return jsonify({"error": "link_id and macro_id are required"}), 400
        contact_id = str(body["contact_id"]).strip() if body.get("contact_id") else None
        recipient = str(body.get("recipient") or "")
        note = str(body.get("note") or "")

        try:
            env, text, emergency = core.send_macro(
                link_id,
                macro_id,
                contact_id=contact_id,
                recipient=recipient,
                note=note,
            )
        except KeyError as exc:
            return jsonify({"error": str(exc)}), 404
        except (TypeError, ValueError) as exc:
            return jsonify({"error": str(exc)}), 400

        ok = env.status not in (EnvelopeStatus.FAILED, EnvelopeStatus.ABORTED)
        return (
            jsonify(
                {
                    "ok": ok,
                    "envelope": env.to_dict(),
                    "text": text,
                    "emergency": bool(emergency),
                }
            ),
            (201 if ok else 502),
        )

    @app.route("/api/emcomm/ics213", methods=["POST"])
    def _emcomm_ics213():
        try:
            body = _json_body()
            assert_no_runtime_daemon_override(body)
        except (ValueError, ConfigValidationError) as exc:
            return jsonify({"error": str(exc)}), 400

        link_id = str(body.get("link_id") or "").strip()
        if not link_id:
            return jsonify({"error": "link_id is required"}), 400
        contact_id = str(body["contact_id"]).strip() if body.get("contact_id") else None
        recipient = str(body.get("recipient") or "")

        required_fields = ("incident_name", "to_name", "from_name", "subject", "message")
        missing = [k for k in required_fields if not str(body.get(k) or "").strip()]
        if missing:
            return jsonify({"error": f"missing required ICS-213 fields: {', '.join(missing)}"}), 400

        fields = {
            k: v for k, v in body.items() if k not in ("link_id", "contact_id", "recipient")
        }
        try:
            env, fmt = core.send_ics213(
                link_id,
                fields,
                contact_id=contact_id,
                recipient=recipient,
            )
        except KeyError as exc:
            return jsonify({"error": str(exc)}), 404
        except (TypeError, ValueError) as exc:
            return jsonify({"error": str(exc)}), 400

        ok = env.status not in (EnvelopeStatus.FAILED, EnvelopeStatus.ABORTED)
        return (
            jsonify(
                {
                    "ok": ok,
                    "envelope": env.to_dict(),
                    "format": fmt,
                }
            ),
            (201 if ok else 502),
        )

    @app.route("/api/sstv/video", methods=["POST"])
    def _sstv_video():
        from .adapters.sstv import SstvAdapter, generate_animated_fastbw_frames

        try:
            body = _json_body()
            assert_no_runtime_daemon_override(body)
        except (ValueError, ConfigValidationError) as exc:
            return jsonify({"error": str(exc)}), 400

        link_id = str(body.get("link_id") or "").strip()
        if not link_id:
            return jsonify({"error": "link_id is required"}), 400
        adapter = core.get_adapter(link_id)
        if adapter is None:
            return jsonify({"error": f"link {link_id!r} not found"}), 404
        if not isinstance(adapter, SstvAdapter):
            return jsonify({"error": f"link {link_id!r} is not an SSTV adapter"}), 400

        recipient = str(body.get("recipient") or "CQ").strip() or "CQ"
        try:
            max_tx_s = float(body.get("max_tx_s", 60.0))
        except (TypeError, ValueError):
            return jsonify({"error": "invalid max_tx_s"}), 400
        if max_tx_s <= 0.0 or max_tx_s > 120.0:
            return jsonify({"error": "max_tx_s must be in (0, 120]"}), 400

        frames: list[Any]
        if body.get("frames_b64") is not None:
            raw_frames = body["frames_b64"]
            if not isinstance(raw_frames, list) or not raw_frames:
                return jsonify({"error": "frames_b64 must be a non-empty list"}), 400
            frames = []
            for item in raw_frames:
                try:
                    frames.append(base64.b64decode(str(item), validate=True))
                except (binascii.Error, ValueError):
                    return jsonify({"error": "invalid base64 entry in frames_b64"}), 400
        else:
            raw_demo = body.get("demo_frames", 3)
            try:
                demo_count = int(raw_demo)
            except (TypeError, ValueError):
                return jsonify({"error": "invalid demo_frames"}), 400
            if demo_count < 1 or demo_count > 30:
                return jsonify({"error": "demo_frames must be between 1 and 30"}), 400
            label = str(body.get("label") or core.station_callsign or "HOWLINK")
            frames = generate_animated_fastbw_frames(count=demo_count, label=label)

        result = adapter.send_fastbw_sequence(frames, recipient=recipient, max_tx_s=max_tx_s)
        status_code = 201 if result.ok else (
            409 if result.status == EnvelopeStatus.ABORTED else 502
        )
        return (
            jsonify(
                {
                    "ok": result.ok,
                    "frames": len(frames),
                    "result": result.to_dict(),
                }
            ),
            status_code,
        )

    # ------------------------------------------------------------------
    # Sandbox endpoints (strictly 403 when sandbox=False)
    # ------------------------------------------------------------------
    @app.route("/api/sandbox/impair", methods=["POST"])
    def _sandbox_impair():
        if not sandbox or core.sandbox is None:
            return jsonify({"error": "sandbox endpoints are disabled"}), 403
        try:
            body = _json_body()
        except ValueError as exc:
            return jsonify({"error": str(exc)}), 400
        kwargs: dict[str, Any] = {}
        for key in ("snr_db", "fade_depth_db", "fade_hz", "drop_pct", "delay_ms"):
            if key in body:
                kwargs[key] = body[key]
        if "fade_hz" not in kwargs and "fade_rate_hz" in body:
            kwargs["fade_hz"] = body["fade_rate_hz"]
        try:
            state = core.sandbox.impair(**kwargs)
        except (TypeError, ValueError) as exc:
            return jsonify({"error": str(exc)}), 400
        return jsonify({"ok": True, "impairments": state})

    @app.route("/api/sandbox/simulate", methods=["POST"])
    def _sandbox_simulate():
        if not sandbox or core.sandbox is None:
            return jsonify({"error": "sandbox endpoints are disabled"}), 403
        try:
            body = _json_body()
        except ValueError as exc:
            return jsonify({"error": str(exc)}), 400
        action = str(body.pop("action", "") or "").strip()
        if not action:
            return jsonify({"error": "action is required"}), 400
        try:
            res = core.sandbox.simulate(action, **body)
        except ValueError as exc:
            return jsonify({"error": str(exc)}), 400
        return jsonify(res)

    return app


__all__ = ["ARTIFACT_CSP", "STRICT_CSP", "STRICT_EMBED_CSP", "create_app"]
