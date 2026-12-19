"""Emergency communications helpers: ICS-213 encoders and tactical macros."""

from __future__ import annotations

import binascii
from dataclasses import dataclass
from typing import Any


@dataclass(slots=True)
class Ics213Message:
    """ICS-213 General Message fields."""

    incident_name: str = ""
    to_name: str = ""
    to_position: str = ""
    from_name: str = ""
    from_position: str = ""
    subject: str = ""
    date_str: str = ""
    time_str: str = ""
    message: str = ""
    approved_by: str = ""
    reply: str = ""


def _truncate_utf8(text: str, max_bytes: int | None) -> str:
    if max_bytes is None:
        return text
    limit = int(max_bytes)
    if limit <= 0:
        return ""
    raw = text.encode("utf-8")
    if len(raw) <= limit:
        return text
    return raw[:limit].decode("utf-8", errors="ignore")


def _format_role(name: str, position: str) -> str:
    n = name.strip()
    p = position.strip()
    if n and p:
        return f"{n}, {p}"
    return n or p


def _k2s_field(tag: str, value: str) -> str:
    return f":{tag}:{len(value)}\n{value}"


def encode_ics213_flmsg(msg: Ics213Message) -> str:
    """Encode an ICS-213 message as an NBEMS WRAP + flmsg ``ics213.k2s`` block."""
    to_val = _format_role(msg.to_name, msg.to_position)
    fm_val = _format_role(msg.from_name, msg.from_position)
    hdr_fm = msg.from_name.strip() or fm_val

    lines = [
        "<flmsg>",
        _k2s_field("hdr_fm", hdr_fm),
        _k2s_field("inc", msg.incident_name.strip()),
        _k2s_field("to", to_val),
        _k2s_field("fm", fm_val),
        _k2s_field("sb", msg.subject.strip()),
        _k2s_field("dt", msg.date_str.strip()),
        _k2s_field("tm", msg.time_str.strip()),
        _k2s_field("mg", msg.message.strip()),
        _k2s_field("ab", msg.approved_by.strip()),
    ]
    if msg.reply.strip():
        lines.append(_k2s_field("rp", msg.reply.strip()))

    body = "\n".join(lines)
    checksum = binascii.crc_hqx(body.encode("utf-8"), 0xFFFF)
    return f"[WRAP:beg][WRAP:fn ics213.k2s]\n{body}\n[WRAP:chksum {checksum:04X}][WRAP:end]"


def encode_ics213_compact(msg: Ics213Message, max_bytes: int | None = None) -> str:
    """Encode an ICS-213 message as compact text for non-fldigi transports."""
    parts = ["ICS213"]
    if msg.incident_name.strip():
        parts.append(f"[{msg.incident_name.strip()}]")
    to_val = _format_role(msg.to_name, msg.to_position)
    if to_val:
        parts.append(f"TO:{to_val}")
    fm_val = _format_role(msg.from_name, msg.from_position)
    if fm_val:
        parts.append(f"FM:{fm_val}")
    dt = " ".join(x for x in (msg.date_str.strip(), msg.time_str.strip()) if x)
    if dt:
        parts.append(f"DT:{dt}")
    if msg.subject.strip():
        parts.append(f"SBJ:{msg.subject.strip()}")
    if msg.message.strip():
        parts.append(f"MSG:{' '.join(msg.message.split())}")
    if msg.approved_by.strip():
        parts.append(f"APP:{msg.approved_by.strip()}")
    if msg.reply.strip():
        parts.append(f"RPL:{' '.join(msg.reply.split())}")
    return _truncate_utf8(" | ".join(parts), max_bytes)


TACTICAL_MACROS: dict[str, dict[str, Any]] = {
    "checkin_ok": {
        "label": "Check-in OK",
        "is_emergency": False,
        "description": "Routine net check-in with station callsign and optional location.",
    },
    "need_help_sos": {
        "label": "SOS / Need Help",
        "is_emergency": True,
        "description": "Emergency assistance request.",
    },
    "cq_call": {
        "label": "CQ Call",
        "is_emergency": False,
        "description": "General calling CQ message.",
    },
    "qth_beacon": {
        "label": "QTH Beacon",
        "is_emergency": False,
        "description": "Station location beacon with grid square or coordinates.",
    },
}


def format_macro(
    macro_id: str,
    *,
    callsign: str,
    grid: str = "",
    lat: float | None = None,
    lon: float | None = None,
    note: str = "",
    max_bytes: int | None = None,
) -> tuple[str, bool]:
    """Render a tactical macro into ``(text, is_emergency)`` bounded to ``max_bytes`` UTF-8."""
    key = (macro_id or "").strip().lower()
    if key not in TACTICAL_MACROS:
        raise KeyError(f"unknown tactical macro: {macro_id!r}")

    meta = TACTICAL_MACROS[key]
    is_emergency = bool(meta["is_emergency"])
    call = (callsign or "N0CALL").strip().upper()
    loc_parts: list[str] = []
    if grid.strip():
        loc_parts.append(grid.strip().upper())
    if lat is not None and lon is not None:
        loc_parts.append(f"{float(lat):.4f},{float(lon):.4f}")
    loc = " ".join(loc_parts)
    clean_note = " ".join((note or "").split())

    if key == "checkin_ok":
        parts = [f"CHECK-IN OK DE {call}"]
        if loc:
            parts.append(f"QTH {loc}")
        if clean_note:
            parts.append(clean_note)
        text = " | ".join(parts)
    elif key == "need_help_sos":
        parts = [f"SOS NEED HELP DE {call}"]
        if loc:
            parts.append(f"LOC {loc}")
        if clean_note:
            parts.append(clean_note)
        text = " | ".join(parts)
    elif key == "cq_call":
        parts = [f"CQ CQ DE {call}"]
        if loc:
            parts.append(loc)
        if clean_note:
            parts.append(clean_note)
        text = " ".join(parts)
    else:  # qth_beacon
        parts = [f"QTH DE {call}"]
        if loc:
            parts.append(loc)
        if clean_note:
            parts.append(clean_note)
        text = " ".join(parts)

    return _truncate_utf8(text, max_bytes), is_emergency
