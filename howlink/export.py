"""ADIF 3.1.4 and JSON log exporters for HOWLINK."""

from __future__ import annotations

import json
import time
from typing import Any, Iterable

from .models import Direction, Envelope

ADIF_VERSION = "3.1.4"
PROGRAM_ID = "HOWLINK"
PROGRAM_REV = "0.2.0"


def _clean_adif_value(value: Any) -> str:
    return " ".join(str(value).splitlines()).strip()


def _adif_field(name: str, value: Any) -> str:
    if value is None:
        return ""
    cleaned = _clean_adif_value(value)
    if not cleaned:
        return ""
    return f"<{name}:{len(cleaned)}>{cleaned}"


def _latlon_to_grid(lat: float, lon: float) -> str:
    """Convert decimal WGS84 lat/lon to a 6-character Maidenhead grid square."""
    if not (-90.0 <= lat <= 90.0 and -180.0 <= lon <= 180.0):
        return ""
    adj_lon = min(359.999999, lon + 180.0)
    adj_lat = min(179.999999, lat + 90.0)
    field_lon = int(adj_lon // 20.0)
    field_lat = int(adj_lat // 10.0)
    sq_lon = int((adj_lon % 20.0) // 2.0)
    sq_lat = int((adj_lat % 10.0) // 1.0)
    sub_lon = int(((adj_lon % 2.0) / 2.0) * 24.0)
    sub_lat = int(((adj_lat % 1.0) / 1.0) * 24.0)
    return (
        chr(ord("A") + field_lon)
        + chr(ord("A") + field_lat)
        + str(sq_lon)
        + str(sq_lat)
        + chr(ord("a") + sub_lon)
        + chr(ord("a") + sub_lat)
    )


def _map_mode(link_kind: str, mode: str) -> tuple[str, str]:
    lk = (link_kind or "").strip().lower()
    m = (mode or "").strip().upper()

    if lk == "js8call" or m == "JS8" or m.startswith("JS8"):
        return "MFSK", "JS8"
    if m.startswith("PSK"):
        return "PSK", m
    if m.startswith("BPSK"):
        return "PSK", m[1:]
    if m.startswith("MFSK"):
        return "MFSK", m
    if m.startswith("OLIVIA"):
        return "OLIVIA", m
    if m == "RTTY":
        return "RTTY", ""
    if m == "CW":
        return "CW", ""
    if m.startswith("MT63"):
        return "MT63", m
    if m == "FT8":
        return "FT8", ""
    if m == "FT4":
        return "MFSK", "FT4"
    if lk == "sstv" or m.startswith("SSTV"):
        return "SSTV", m if m and not m.startswith("SSTV") else ""
    if lk in ("aprs", "aprs_is") or m.startswith("APRS"):
        return "PKT", "APRS"
    if lk == "crowcall":
        return "DIGITALVOICE", m or "CROWCALL"
    if lk == "meshtastic":
        return "DATA", m or "MESHTASTIC"
    if lk == "lxmf":
        return "DATA", m or "LXMF"
    return "DATA", m


def export_adif(
    envelopes: Iterable[Envelope],
    *,
    station_call: str = "N0CALL",
    station_grid: str = "",
) -> str:
    """Export HOWLINK envelopes to an ADIF 3.1.4 log string."""
    header = " ".join(
        (
            _adif_field("ADIF_VER", ADIF_VERSION),
            _adif_field("PROGRAMID", PROGRAM_ID),
            _adif_field("PROGRAMREV", PROGRAM_REV),
            "<EOH>",
        )
    )
    lines = [header]

    for env in envelopes:
        rf = env.rf_meta if isinstance(env.rf_meta, dict) else {}
        raw = env.raw_meta if isinstance(env.raw_meta, dict) else {}

        if env.direction == Direction.TX:
            peer_call = env.recipient or env.sender
        elif env.direction == Direction.RX:
            peer_call = env.sender or env.recipient
        else:
            peer_call = env.sender or station_call

        tm = time.gmtime(env.ts)
        qso_date = f"{tm.tm_year:04d}{tm.tm_mon:02d}{tm.tm_mday:02d}"
        time_on = f"{tm.tm_hour:02d}{tm.tm_min:02d}{tm.tm_sec:02d}"

        fields: list[str] = []
        for fld in (
            _adif_field("CALL", peer_call),
            _adif_field("STATION_CALLSIGN", station_call),
            _adif_field("QSO_DATE", qso_date),
            _adif_field("TIME_ON", time_on),
        ):
            if fld:
                fields.append(fld)

        freq_hz = rf.get("freq_hz") if rf.get("freq_hz") is not None else raw.get("freq_hz")
        if freq_hz is not None:
            try:
                mhz = float(freq_hz) / 1_000_000.0
                if mhz > 0.0:
                    freq_str = f"{mhz:.6f}".rstrip("0").rstrip(".")
                    fields.append(_adif_field("FREQ", freq_str))
            except (TypeError, ValueError):
                pass

        adif_mode, adif_submode = _map_mode(env.link_kind, env.mode)
        if adif_mode:
            fields.append(_adif_field("MODE", adif_mode))
        if adif_submode:
            fields.append(_adif_field("SUBMODE", adif_submode))

        rst_rcvd = rf.get("rst_rcvd")
        snr_db = rf.get("snr_db")
        rssi_dbm = rf.get("rssi_dbm")
        if rst_rcvd is not None:
            fields.append(_adif_field("RST_RCVD", rst_rcvd))
        elif snr_db is not None:
            try:
                fields.append(_adif_field("RST_RCVD", f"{float(snr_db):+.0f}"))
            except (TypeError, ValueError):
                pass

        sig_parts: list[str] = []
        if rf.get("sig_info"):
            sig_parts.append(str(rf["sig_info"]))
        if snr_db is not None:
            sig_parts.append(f"SNR {snr_db} dB")
        if rssi_dbm is not None:
            sig_parts.append(f"RSSI {rssi_dbm} dBm")
        if sig_parts:
            fields.append(_adif_field("SIG_INFO", ", ".join(sig_parts)))

        grid = str(rf.get("grid") or raw.get("grid") or "").strip()
        if not grid and rf.get("lat") is not None and rf.get("lon") is not None:
            try:
                grid = _latlon_to_grid(float(rf["lat"]), float(rf["lon"]))
            except (TypeError, ValueError):
                grid = ""
        if grid:
            fields.append(_adif_field("GRIDSQUARE", grid))
        if station_grid:
            fields.append(_adif_field("MY_GRIDSQUARE", station_grid))
        if env.text:
            fields.append(_adif_field("COMMENT", env.text))

        fields.append("<EOR>")
        lines.append(" ".join(fields))

    return "\n".join(lines) + "\n"


def _serialize_item(item: Any) -> Any:
    if hasattr(item, "to_dict") and callable(item.to_dict):
        return item.to_dict()
    return item


def export_json(
    envelopes: Iterable[Envelope],
    *,
    contacts: Iterable[Any] = (),
    station: dict[str, Any] | None = None,
) -> str:
    """Export HOWLINK envelopes, contacts, and station metadata as JSON."""
    payload = {
        "format": "howlink-export",
        "version": PROGRAM_REV,
        "exported_ts": time.time(),
        "station": dict(station) if station is not None else {},
        "contacts": [_serialize_item(c) for c in contacts],
        "envelopes": [_serialize_item(e) for e in envelopes],
    }
    return json.dumps(payload, indent=2, sort_keys=True) + "\n"
