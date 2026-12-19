"""Self-contained ephemeral sandbox environment for HOWLINK (--sandbox)."""

from __future__ import annotations

import logging
import random
import sys
import tempfile
import threading
import time
from typing import Any

import numpy as np

from .adapters.aprs import KissReflector, encode_aprs_position, encode_ax25_ui
from .adapters.crowcall import CrowCallAdapter, SimCrowcallBus
from .adapters.fldigi import MockFldigiServer
from .adapters.js8call import MockJS8CallServer
from .adapters.meshtastic import SimMeshtasticBus
from .adapters.reticulum import SimReticulumBus, deterministic_lxmf_hash
from .adapters.sstv import SSTV_RATE, SstvAdapter, generate_animated_fastbw_frames
from .models import (
    Contact,
    ContactEndpoint,
    RigProfile,
    new_id,
)
from .radio import AdapterOwnership, AudioHub, RadioArbiter, SimAudioChannel
from .rigctl import MockRigControl
from .router import HowlinkCore
from .sstv_dsp import SstvModulator, generate_test_pattern, get_mode_spec

logger = logging.getLogger(__name__)

_PIPE_ECHO_SCRIPT = r"""
import json, sys, time

def emit(obj):
    sys.stdout.write(json.dumps(obj, separators=(",", ":")) + "\n")
    sys.stdout.flush()

emit({
    "type": "hello",
    "protocol": 1,
    "name": "pipe-echo",
    "display_name": "Sandbox Pipe Echo",
    "mode": "ECHO",
    "capabilities": {
        "kinds": ["text", "file"],
        "supports_ack": True,
        "supports_broadcast": True,
        "supports_direct": True,
        "regulatory_domain": "ip_private",
        "half_duplex_rf": False,
        "modes": ["ECHO"],
    },
})

for raw in sys.stdin:
    line = raw.strip()
    if not line:
        continue
    try:
        msg = json.loads(line)
    except Exception:
        continue
    mtype = str(msg.get("type", "")).lower()
    if mtype == "shutdown":
        break
    if mtype == "ping":
        emit({"type": "pong", "id": msg.get("id"), "ts": time.time()})
    elif mtype == "announce":
        emit({"type": "peer", "address": "echo", "display_name": "Pipe Echo", "last_seen": time.time()})
    elif mtype == "tx":
        env_id = msg.get("id", "")
        kind = str(msg.get("kind", "text"))
        text = str(msg.get("text", ""))
        emit({"type": "receipt", "envelope_id": env_id, "status": "acked", "detail": "echoed"})
        reply = {
            "type": "rx",
            "sender": "echo",
            "recipient": "W1HOW",
            "kind": kind,
            "text": ("ECHO: " + text) if text else "ECHO",
            "mode": "ECHO",
            "ts": time.time(),
        }
        if msg.get("payload_b64"):
            reply["payload_b64"] = msg["payload_b64"]
            reply["filename"] = msg.get("filename", "echo.bin")
            reply["mime_type"] = msg.get("mime_type", "application/octet-stream")
        emit(reply)
""".strip()

SANDBOX_ACTIONS = frozenset(
    {
        "sstv_rx",
        "fastbw_video",
        "aprs_beacon",
        "aprs_wx",
        "crowcall_rx",
        "mesh_rx",
        "js8_rx",
        "fldigi_rx",
    }
)


class _SimLxmfPeer:
    """Minimal peer endpoint registered on SimReticulumBus so TX to Bob ACKs."""

    def __init__(self) -> None:
        self.received: list[dict[str, Any]] = []

    def _on_announce_peer(self, src_hash: str, display_name: str, hops: int = 1) -> None:
        return None

    def _ingest_normalized_message(self, **kwargs: Any) -> None:
        self.received.append(kwargs)


class SandboxController:
    """Controls simulated channel impairments and synthetic RX events."""

    def __init__(
        self,
        *,
        core: HowlinkCore,
        sim_channel: SimAudioChannel,
        mock_rig: MockRigControl,
        crowcall_bus: SimCrowcallBus,
        mesh_bus: SimMeshtasticBus,
        lxmf_bus: SimReticulumBus,
        mock_fldigi: MockFldigiServer,
        mock_js8: MockJS8CallServer,
        kiss_reflector: KissReflector,
        bob_lxmf_hash: str,
        mock_aprs_is: Any = None,
        seed: int = 42,
    ) -> None:
        self.core = core
        self.sim_channel = sim_channel
        self.mock_rig = mock_rig
        self.crowcall_bus = crowcall_bus
        self.mesh_bus = mesh_bus
        self.lxmf_bus = lxmf_bus
        self.mock_fldigi = mock_fldigi
        self.mock_js8 = mock_js8
        self.kiss_reflector = kiss_reflector
        self.mock_aprs_is = mock_aprs_is
        self.bob_lxmf_hash = bob_lxmf_hash

        self._lock = threading.Lock()
        self._rng = random.Random(seed)
        self._drop_pct = 0.0
        self._fade_hz = 0.0
        self._fade_depth_db = 0.0
        self._delay_ms = 0.0
        self._snr_db: float | None = 24.0
        self._sim_counter = 0

    def get_impairments(self) -> dict[str, Any]:
        with self._lock:
            return {
                "snr_db": self._snr_db,
                "fade_depth_db": self._fade_depth_db,
                "fade_hz": self._fade_hz,
                "drop_pct": self._drop_pct,
                "delay_ms": self._delay_ms,
            }

    def impair(
        self,
        *,
        snr_db: float | None = ...,  # type: ignore[assignment]
        fade_depth_db: float | None = ...,  # type: ignore[assignment]
        fade_hz: float | None = ...,  # type: ignore[assignment]
        drop_pct: float | None = ...,  # type: ignore[assignment]
        delay_ms: float | None = ...,  # type: ignore[assignment]
    ) -> dict[str, Any]:
        """Update simulated RF channel impairments and return the active settings."""
        with self._lock:
            if snr_db is not ...:
                if snr_db is None:
                    self._snr_db = None
                else:
                    self._snr_db = float(snr_db)
            if fade_depth_db is not ... and fade_depth_db is not None:
                self._fade_depth_db = max(0.0, min(60.0, float(fade_depth_db)))
            if fade_hz is not ... and fade_hz is not None:
                self._fade_hz = max(0.0, min(20.0, float(fade_hz)))
            if drop_pct is not ... and drop_pct is not None:
                self._drop_pct = max(0.0, min(100.0, float(drop_pct)))
            if delay_ms is not ... and delay_ms is not None:
                self._delay_ms = max(0.0, min(5000.0, float(delay_ms)))

            # Apply audio-layer parameters to SimAudioChannel.
            with self.sim_channel._lock:
                self.sim_channel.snr_db = self._snr_db
                self.sim_channel.fade_depth_db = self._fade_depth_db
                self.sim_channel.fade_rate_hz = self._fade_hz
                self.sim_channel.delay_ms = self._delay_ms
                self.sim_channel._delay_frames = (
                    int(round(self._delay_ms / self.sim_channel.frame_ms))
                    if self.sim_channel.frame_ms > 0
                    else 0
                )
            return {
                "snr_db": self._snr_db,
                "fade_depth_db": self._fade_depth_db,
                "fade_hz": self._fade_hz,
                "drop_pct": self._drop_pct,
                "delay_ms": self._delay_ms,
            }

    def simulate(self, action: str, **params: Any) -> dict[str, Any]:
        """Inject a synthetic inbound RF event for the named sandbox action."""
        act = str(action or "").strip().lower()
        if act not in SANDBOX_ACTIONS:
            supported = ", ".join(sorted(SANDBOX_ACTIONS))
            raise ValueError(f"unsupported sandbox action {action!r}; expected one of: {supported}")

        force = bool(params.get("force", False))
        with self._lock:
            drop_pct = self._drop_pct
            delay_ms = self._delay_ms
            self._sim_counter += 1
            seq = self._sim_counter
            dropped = (not force) and drop_pct > 0.0 and (self._rng.random() * 100.0) < drop_pct

        if dropped:
            return {
                "ok": True,
                "action": act,
                "dropped": True,
                "drop_pct": drop_pct,
            }

        if delay_ms > 0.0 and act not in ("sstv_rx", "fastbw_video"):
            time.sleep(min(delay_ms / 1000.0, 2.0))

        if act == "sstv_rx":
            return self._sim_sstv_rx(seq, **params)
        if act == "fastbw_video":
            return self._sim_fastbw_video(seq, **params)
        if act == "aprs_beacon":
            return self._sim_aprs_beacon(seq, **params)
        if act == "aprs_wx":
            return self._sim_aprs_wx(seq, **params)
        if act == "crowcall_rx":
            return self._sim_crowcall_rx(seq, **params)
        if act == "mesh_rx":
            return self._sim_mesh_rx(seq, **params)
        if act == "js8_rx":
            return self._sim_js8_rx(seq, **params)
        if act == "fldigi_rx":
            return self._sim_fldigi_rx(seq, **params)
        raise ValueError(f"unsupported sandbox action {action!r}")

    def _sim_sstv_rx(self, seq: int, **params: Any) -> dict[str, Any]:
        mode = get_mode_spec(str(params.get("mode", "fastbw"))).name
        spec = get_mode_spec(mode)
        label = str(params.get("label") or f"SIM {seq}")
        img = generate_test_pattern(spec.width, spec.height, color=spec.color, label=label)
        mod = SstvModulator(sample_rate=SSTV_RATE)
        wave = mod.encode_frame(img, mode=mode, include_vis=(spec.vis_code is not None))
        # Append trailing silence so the demodulator closes the final line naturally.
        lead = np.zeros(int(SSTV_RATE * 0.05), dtype=np.float32)
        tail = np.zeros(int(SSTV_RATE * 0.30), dtype=np.float32)
        full = np.concatenate([lead, wave, tail])

        def _feed() -> None:
            self.sim_channel.transmit(full, SSTV_RATE, pace=False)
            self.sim_channel.end_tx()
            self.sim_channel.flush()

        if params.get("blocking", False):
            _feed()
            sstv = self.core.get_adapter("sstv0")
            if isinstance(sstv, SstvAdapter):
                deadline = time.monotonic() + 5.0
                while time.monotonic() < deadline:
                    sub = sstv._audio_sub
                    if sub is not None and sub.queue.empty():
                        break
                    time.sleep(0.02)
                sstv.flush_rx()
        else:
            threading.Thread(
                target=_feed, name=f"sandbox-sstv-sim-{seq}", daemon=True
            ).start()

        return {
            "ok": True,
            "action": "sstv_rx",
            "mode": mode,
            "width": spec.width,
            "height": spec.height,
            "samples": int(len(wave)),
            "label": label,
            "dropped": False,
        }

    def _sim_fastbw_video(self, seq: int, **params: Any) -> dict[str, Any]:
        count = max(1, min(int(params.get("frames", params.get("count", 3))), 12))
        label = str(params.get("label") or "HOWLINK")
        recipient = str(params.get("recipient") or "CQ")

        rig_group = self.core.radio_manager.get_rig("rig0")
        if rig_group.rig_state().profile_id != "20m_sstv":
            try:
                self.core.switch_rig_profile("20m_sstv")
            except Exception as exc:
                logger.warning("fastbw_video could not switch rig0 to 20m_sstv: %s", exc)

        frames = generate_animated_fastbw_frames(count=count, label=label)
        sstv = self.core.get_adapter("sstv0")
        if not isinstance(sstv, SstvAdapter):
            raise RuntimeError("sstv0 sandbox adapter is unavailable")

        def _tx() -> None:
            sstv.send_fastbw_sequence(frames, recipient=recipient)
            self.sim_channel.flush()

        if params.get("blocking", False):
            res = sstv.send_fastbw_sequence(frames, recipient=recipient)
            self.sim_channel.flush()
            deadline = time.monotonic() + 8.0
            while time.monotonic() < deadline:
                sub = sstv._audio_sub
                if sub is not None and sub.queue.empty():
                    break
                time.sleep(0.02)
            sstv.flush_rx()
            return {
                "ok": bool(res.ok),
                "action": "fastbw_video",
                "mode": "fastbw",
                "frames": count,
                "label": label,
                "result": res.to_dict(),
                "dropped": False,
            }

        threading.Thread(
            target=_tx, name=f"sandbox-fastbw-video-{seq}", daemon=True
        ).start()
        return {
            "ok": True,
            "action": "fastbw_video",
            "mode": "fastbw",
            "frames": count,
            "label": label,
            "dropped": False,
        }

    def _sim_aprs_wx(self, seq: int, **params: Any) -> dict[str, Any]:
        if self.mock_aprs_is is None:
            raise RuntimeError("aprs_is0 mock server is unavailable")
        call = str(params.get("callsign") or f"EW{1230 + (seq % 100)}").upper()
        lat = float(params.get("lat", 42.3656 + (seq % 5) * 0.002))
        lon = float(params.get("lon", -71.0616 - (seq % 5) * 0.002))
        wx = str(params.get("wx") or "_090/012g020t072r000p000h58b10162").strip()
        pos = encode_aprs_position(
            lat,
            lon,
            symbol_table="/",
            symbol_code="_",
            messaging=False,
            comment="",
        )
        wx_body = wx.lstrip("_") if pos.endswith("_") else wx
        raw_line = params.get("raw_line")
        if raw_line:
            line = str(raw_line).strip()
        else:
            line = f"{call}>APRS,TCPIP*:{pos}{wx_body}"
        self.mock_aprs_is.inject_line(line)
        return {
            "ok": True,
            "action": "aprs_wx",
            "callsign": call,
            "lat": lat,
            "lon": lon,
            "wx": wx if wx.startswith("_") else f"_{wx}",
            "line": line,
            "dropped": False,
        }

    def _sim_aprs_beacon(self, seq: int, **params: Any) -> dict[str, Any]:
        call = str(params.get("callsign") or "W1AW-7").upper()
        lat = float(params.get("lat", 42.3601 + (seq % 5) * 0.004))
        lon = float(params.get("lon", -71.0589 - (seq % 5) * 0.004))
        alt_m = float(params.get("alt_m", 18.0))
        comment = str(params.get("comment") or f"HOWLINK sandbox beacon #{seq}")
        pos = encode_aprs_position(lat, lon, alt_m=alt_m, comment=comment)
        frame = encode_ax25_ui(call, "APRS", pos.encode("ascii"), digis=(("WIDE1-1", True),))
        self.kiss_reflector.inject_ax25(frame)
        return {
            "ok": True,
            "action": "aprs_beacon",
            "callsign": call,
            "lat": lat,
            "lon": lon,
            "comment": comment,
            "dropped": False,
        }

    def _sim_crowcall_rx(self, seq: int, **params: Any) -> dict[str, Any]:
        sender = str(params.get("sender") or "ALICE").upper()[:8]
        text = str(params.get("text") or f"Sandbox CrowCall check-in #{seq} from {sender}")
        adapter = self.core.get_adapter("crowcall0")
        if not isinstance(adapter, CrowCallAdapter):
            raise RuntimeError("crowcall0 sandbox adapter is unavailable")
        mid = self.crowcall_bus.alloc_msg_id()
        adapter._on_crowcall_event(
            "rx_done",
            {
                "msg_id": mid,
                "kind": "text",
                "call": sender,
                "text": text,
                "have": 1,
                "of": 1,
                "lost": 0,
                "repaired": 0,
                "loss_pct": 0.0,
                "intact": True,
                "degraded": False,
                "mode": "1400",
                "modem": "sim",
                "hops": 0,
                "bytes": len(text.encode("utf-8")),
            },
        )
        return {
            "ok": True,
            "action": "crowcall_rx",
            "sender": sender,
            "msg_id": mid,
            "text": text,
            "dropped": False,
        }

    def _sim_mesh_rx(self, seq: int, **params: Any) -> dict[str, Any]:
        sender = str(params.get("sender") or "!a1b2c3d4")
        text = str(params.get("text") or f"Meshtastic sandbox ping #{seq}")
        channel = int(params.get("channel", 0))
        adapter = self.core.get_adapter("meshtastic0")
        if adapter is None:
            raise RuntimeError("meshtastic0 sandbox adapter is unavailable")
        pkt_id = self.mesh_bus.alloc_packet_id()
        snr = float(params.get("snr_db", 6.5))
        if self._snr_db is not None:
            snr = round(min(snr, self._snr_db - 10.0), 1)
        adapter._on_text_packet(  # type: ignore[attr-defined]
            {
                "id": pkt_id,
                "fromId": sender,
                "toId": "^all",
                "channel": channel,
                "rxSnr": snr,
                "rxRssi": -92,
                "hopStart": 3,
                "hopLimit": 2,
                "decoded": {"text": text},
            }
        )
        return {
            "ok": True,
            "action": "mesh_rx",
            "sender": sender,
            "packet_id": pkt_id,
            "text": text,
            "dropped": False,
        }

    def _sim_js8_rx(self, seq: int, **params: Any) -> dict[str, Any]:
        sender = str(params.get("sender") or "K1ABC").upper()
        text = str(params.get("text") or f"HOWL QSO TEST #{seq} 73")
        snr = float(params.get("snr_db", -14.0))
        grid = str(params.get("grid") or "FN42")
        self.mock_js8.inject_directed(sender, "W1HOW", text, snr_db=snr, grid=grid)
        return {
            "ok": True,
            "action": "js8_rx",
            "sender": sender,
            "text": text,
            "snr_db": snr,
            "dropped": False,
        }

    def _sim_fldigi_rx(self, seq: int, **params: Any) -> dict[str, Any]:
        sender = str(params.get("sender") or "W1AW").upper()
        text = str(params.get("text") or f"PSK31 sandbox copy #{seq} K")
        self.mock_fldigi.inject_rx(f"CQ DE {sender} {sender}: {text}\n")
        return {
            "ok": True,
            "action": "fldigi_rx",
            "sender": sender,
            "text": text,
            "dropped": False,
        }


def _seed_contacts(core: HowlinkCore, bob_lxmf_hash: str) -> None:
    alice_id = new_id()
    alice = Contact(
        id=alice_id,
        display_name="Alice",
        callsign="W1AW",
        notes="Sandbox field operator",
        preferred_link_id="crowcall0",
        tags=["sandbox", "field"],
        endpoints=[
            ContactEndpoint(id="", contact_id=alice_id, scheme="crowcall", address="ALICE", link_id="crowcall0", priority=10, label="CrowCall", verified=True),
            ContactEndpoint(id="", contact_id=alice_id, scheme="meshtastic", address="!a1b2c3d4", link_id="meshtastic0", priority=20, label="LoRa Mesh", verified=True),
            ContactEndpoint(id="", contact_id=alice_id, scheme="aprs", address="W1AW-7", link_id="aprs0", priority=30, label="APRS HT", verified=True),
            ContactEndpoint(id="", contact_id=alice_id, scheme="fldigi", address="W1AW", link_id="fldigi0", priority=40, label="HF PSK31", verified=True),
        ],
    )
    core.store.upsert_contact(alice)

    bob_id = new_id()
    bob = Contact(
        id=bob_id,
        display_name="Bob",
        callsign="K1ABC",
        notes="Sandbox base station",
        preferred_link_id="lxmf0",
        tags=["sandbox", "base"],
        endpoints=[
            ContactEndpoint(id="", contact_id=bob_id, scheme="lxmf", address=bob_lxmf_hash, link_id="lxmf0", priority=10, label="Reticulum LXMF", verified=True),
            ContactEndpoint(id="", contact_id=bob_id, scheme="js8call", address="K1ABC", link_id="js80", priority=20, label="40m JS8Call", verified=True),
            ContactEndpoint(id="", contact_id=bob_id, scheme="crowcall", address="BOB", link_id="crowcall0", priority=30, label="CrowCall", verified=True),
            ContactEndpoint(id="", contact_id=bob_id, scheme="pipe", address="echo", link_id="pipe0", priority=40, label="Pipe Echo", verified=True),
        ],
    )
    core.store.upsert_contact(bob)


def create_sandbox(*, seed: int = 42, auto_start: bool = False) -> HowlinkCore:
    """Create a self-contained ephemeral HOWLINK sandbox with all 9 simulated links."""
    tmpdir = tempfile.TemporaryDirectory(prefix="howlink-sandbox-")
    sandbox_id = f"sb-{new_id()[:8]}"

    core = HowlinkCore(
        data_dir=tmpdir.name,
        db_path=f"{tmpdir.name}/sandbox.db",
        station_callsign="W1HOW",
        max_artifact_bytes=2 * 1024 * 1024,
    )
    core.add_cleanup_hook(tmpdir.cleanup)

    # Simulated radio hardware: MockRigControl + AudioHub + loopback SimAudioChannel.
    mock_rig = MockRigControl(
        rig_group="rig0",
        freq_hz=145_050_000,
        mode="FM",
        passband_hz=12500,
        strength_db=-54.0,
        auto_connect=True,
    )
    def _on_spectrum(spec: dict[str, Any]) -> None:
        if core._stopped:
            return
        payload = dict(spec)
        payload["rig_group"] = "rig0"
        try:
            core.bus.publish("audio.spectrum", payload, source="rig0")
        except RuntimeError:
            pass

    audio_hub = AudioHub(
        sample_rate=48000,
        post_unkey_mute_ms=50,
        on_spectrum=_on_spectrum,
    )
    sim_channel = SimAudioChannel(
        sample_rate=48000,
        snr_db=24.0,
        delay_ms=0.0,
        speed_factor=0.0,
        fade_rate_hz=0.0,
        fade_depth_db=0.0,
        loopback=True,
        seed=seed,
        rx_hub=audio_hub,
        mock_rig=mock_rig,
    )
    audio_hub.attach_sim_channel(sim_channel)

    def _on_lease_event(_payload: dict[str, Any]) -> None:
        try:
            grp = core.radio_manager.get_rig("rig0")
            core.bus.publish("rig.state", grp.rig_state().to_dict(), source="rig0")
        except Exception:
            pass

    arbiter = RadioArbiter(
        "rig0",
        mock_rig,
        default_tot_s=120.0,
        tot_cooldown_s=1.0,
        beacon_holdoff_s=0.0,
        on_lease_event=_on_lease_event,
    )
    core.radio_manager.register_rig(
        "rig0", mock_rig, audio_hub=audio_hub, arbiter=arbiter, default_tot_s=120.0
    )

    # Start in-process mock protocol servers (ephemeral localhost ports only).
    mock_fldigi = MockFldigiServer(host="127.0.0.1", port=0, tx_duration_s=0.02).start()
    core.add_cleanup_hook(mock_fldigi.stop)

    mock_js8 = MockJS8CallServer(
        host="127.0.0.1", port=0, callsign="W1HOW", grid="FN31", dial_hz=7_078_000
    ).start()
    core.add_cleanup_hook(mock_js8.stop)

    kiss_reflector = KissReflector(host="127.0.0.1", port=0, echo_self=False).start()
    core.add_cleanup_hook(kiss_reflector.stop)

    from .adapters.aprs_is import AprsIsAdapter, MockAprsIsServer

    mock_aprs_is = MockAprsIsServer(host="127.0.0.1", port=0).start()
    core.add_cleanup_hook(mock_aprs_is.stop)

    # Isolated in-process simulation buses.
    crowcall_bus = SimCrowcallBus(name=sandbox_id)
    mesh_bus = SimMeshtasticBus(name=sandbox_id)
    lxmf_bus = SimReticulumBus(name=sandbox_id)
    bob_lxmf_hash = deterministic_lxmf_hash("sandbox:bob")
    lxmf_bus.register(bob_lxmf_hash, _SimLxmfPeer())  # type: ignore[arg-type]

    # Register all 9 adapters.
    core.register_adapter(
        "crowcall0",
        "crowcall",
        {
            "mode": "sim",
            "callsign": "W1HOW",
            "sim_bus": crowcall_bus,
            "sim_delay_s": 0.01,
            "sim_auto_ack": True,
            "sim_loopback": True,
            "sim_peer_call": "ALICE",
            "radio_group": "rig0",
        },
        ownership=AdapterOwnership.AUDIO_HUB,
        rig_groups=("rig0",),
    )
    core.register_adapter(
        "lxmf0",
        "lxmf",
        {
            "backend": "sim",
            "display_name": "W1HOW-LXMF",
            "storage_path": f"{tmpdir.name}/lxmf",
            "sim_bus": lxmf_bus,
            "sim_delay_s": 0.01,
            "sim_fail_unknown": False,
        },
        ownership=AdapterOwnership.INDEPENDENT,
    )
    core.register_adapter(
        "meshtastic0",
        "meshtastic",
        {
            "backend": "sim",
            "node_id": "!00001001",
            "channel": 0,
            "channels": [0, 1],
            "sim_bus": mesh_bus,
            "sim_delay_s": 0.01,
            "sim_fail_unknown": False,
            "encryption_active": True,
        },
        ownership=AdapterOwnership.INDEPENDENT,
    )
    core.register_adapter(
        "fldigi0",
        "fldigi",
        {
            "callsign": "W1HOW",
            "host": "127.0.0.1",
            "port": mock_fldigi.port,
            "url": mock_fldigi.url,
            "poll_interval_s": 0.1,
            "idle_flush_s": 0.3,
            "radio_group": "rig0",
        },
        ownership=AdapterOwnership.AUDIO_HUB,
        rig_groups=("rig0",),
    )
    core.register_adapter(
        "js80",
        "js8call",
        {
            "callsign": "W1HOW",
            "host": "127.0.0.1",
            "port": mock_js8.port,
            "grid": "FN31",
            "mode": "NORMAL",
            "reconnect_s": 0.5,
            "radio_group": "rig0",
        },
        ownership=AdapterOwnership.AUDIO_HUB,
        rig_groups=("rig0",),
    )
    core.register_adapter(
        "aprs0",
        "aprs",
        {
            "callsign": "W1HOW-10",
            "host": "127.0.0.1",
            "port": kiss_reflector.port,
            "reconnect_s": 0.5,
            "radio_group": "rig0",
        },
        ownership=AdapterOwnership.AUDIO_HUB,
        rig_groups=("rig0",),
    )
    core.register_adapter(
        "sstv0",
        "sstv",
        {
            "callsign": "W1HOW",
            "mode": "robot8bw",
            "radio_group": "rig0",
            "audio_hub": audio_hub,
            "sim_channel": sim_channel,
            "lead_ms": 20,
            "tail_ms": 80,
            "tx_gain": 0.85,
        },
        ownership=AdapterOwnership.AUDIO_HUB,
        rig_groups=("rig0",),
    )
    core.register_adapter(
        "pipe0",
        "pipe",
        {
            "command": [sys.executable, "-u", "-c", _PIPE_ECHO_SCRIPT],
            "restart": True,
            "regulatory_domain": "ip_private",
        },
        ownership=AdapterOwnership.INDEPENDENT,
    )
    aprs_is_adapter = AprsIsAdapter(
        "aprs_is0",
        {
            "callsign": "W1HOW-10",
            "host": "127.0.0.1",
            "port": mock_aprs_is.port,
            "reconnect_backoff_s": 0.5,
        },
        core.make_adapter_context("aprs_is0", "aprs_is"),
    )
    core.register_adapter(
        "aprs_is0",
        aprs_is_adapter,
        ownership=AdapterOwnership.INDEPENDENT,
    )

    # Register 5 rig profiles.
    profiles = (
        RigProfile(
            id="2m_crowcall",
            label="2m CrowCall",
            rig_group="rig0",
            freq_hz=145_050_000,
            mode="FM",
            passband_hz=12500,
            adapter_id="crowcall0",
            tot_s=120.0,
            tx_gain=0.75,
        ),
        RigProfile(
            id="2m_aprs",
            label="2m APRS",
            rig_group="rig0",
            freq_hz=144_390_000,
            mode="PKTFM",
            passband_hz=12500,
            adapter_id="aprs0",
            tot_s=30.0,
            tx_gain=0.70,
        ),
        RigProfile(
            id="40m_psk31",
            label="40m PSK31",
            rig_group="rig0",
            freq_hz=7_070_000,
            mode="USB",
            passband_hz=2400,
            adapter_id="fldigi0",
            adapter_params={"mode": "PSK31"},
            tot_s=180.0,
            tx_gain=0.60,
        ),
        RigProfile(
            id="40m_js8",
            label="40m JS8Call",
            rig_group="rig0",
            freq_hz=7_078_000,
            mode="USB",
            passband_hz=2400,
            adapter_id="js80",
            adapter_params={"mode": "NORMAL"},
            tot_s=60.0,
            tx_gain=0.60,
        ),
        RigProfile(
            id="20m_sstv",
            label="20m SSTV",
            rig_group="rig0",
            freq_hz=14_230_000,
            mode="USB",
            passband_hz=2700,
            adapter_id="sstv0",
            adapter_params={"mode": "robot8bw"},
            tot_s=120.0,
            tx_gain=0.80,
        ),
    )
    for prof in profiles:
        core.register_profile(prof)

    _seed_contacts(core, bob_lxmf_hash)

    controller = SandboxController(
        core=core,
        sim_channel=sim_channel,
        mock_rig=mock_rig,
        crowcall_bus=crowcall_bus,
        mesh_bus=mesh_bus,
        lxmf_bus=lxmf_bus,
        mock_fldigi=mock_fldigi,
        mock_js8=mock_js8,
        kiss_reflector=kiss_reflector,
        mock_aprs_is=mock_aprs_is,
        bob_lxmf_hash=bob_lxmf_hash,
        seed=seed,
    )
    core.sandbox = controller

    if auto_start:
        core.start()
        try:
            core.switch_rig_profile("2m_crowcall")
        except Exception:
            logger.exception("Failed applying initial sandbox rig profile")

    return core


__all__ = ["SANDBOX_ACTIONS", "SandboxController", "create_sandbox"]
