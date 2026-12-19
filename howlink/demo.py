"""Dual-station interconnected HOWLINK demo (ALPHA <-> BRAVO) for ``--demo``."""

from __future__ import annotations

import logging
import tempfile
import threading
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from flask import Flask, Response, jsonify, send_from_directory
from werkzeug.middleware.dispatcher import DispatcherMiddleware

from .adapters.aprs import KissReflector
from .adapters.aprs_is import AprsIsAdapter, MockAprsIsServer
from .adapters.crowcall import SimCrowcallBus
from .adapters.fldigi import MockFldigiServer
from .adapters.js8call import MockJS8CallServer
from .adapters.meshtastic import SimMeshtasticBus
from .adapters.reticulum import SimReticulumBus, deterministic_lxmf_hash
from .config import HowlinkConfig, StationConfig
from .models import Contact, ContactEndpoint, RigProfile, new_id
from .radio import AdapterOwnership, AudioHub, RadioArbiter, SimAudioChannel
from .rigctl import MockRigControl
from .router import HowlinkCore
from .sandbox import SandboxController
from .web import create_app

logger = logging.getLogger(__name__)

DEMO_CSP = (
    "default-src 'self'; "
    "script-src 'self'; "
    "style-src 'self'; "
    "frame-src 'self'; "
    "object-src 'none'; "
    "base-uri 'none'; "
    "frame-ancestors 'none'"
)

DEMO_CSS = """\
:root {
  --navy: #1f3a5c;
  --navy-deep: #17293f;
  --navy-mid: #2a4059;
  --chassis: #161e27;
  --line: #2a3744;
  --ink: #e3eaee;
  --dim: #9db0c0;
  --phosphor: #ffb547;
  --patina: #6f9a8d;
}
* { box-sizing: border-box; }
html, body {
  height: 100%;
  margin: 0;
  background: var(--chassis);
  color: var(--ink);
  font-family: system-ui, -apple-system, "Segoe UI", Roboto, sans-serif;
}
body { display: flex; flex-direction: column; }

.masthead {
  background: var(--navy);
  border-bottom: 2px solid #121c27;
  padding: 9px 18px;
  display: flex;
  align-items: center;
  gap: 14px;
  flex-wrap: wrap;
  flex: 0 0 auto;
}
.brand { font-size: 17px; font-weight: 600; color: #fff; letter-spacing: .04em; }
.subtitle { font-size: 13px; color: #c9d4e0; }
.status-pill {
  margin-left: auto;
  font-family: ui-monospace, Menlo, Consolas, monospace;
  font-size: 11px;
  letter-spacing: .04em;
  text-transform: uppercase;
  color: #c9d4e0;
  padding: 3px 9px;
  border-radius: 3px;
  border: 1px solid rgba(255, 255, 255, .2);
  background: var(--navy-deep);
}
.status-pill.ok {
  color: #d9f2ea;
  border-color: var(--patina);
}

.subbar {
  background: var(--navy-deep);
  border-bottom: 1px solid var(--line);
  padding: 8px 18px;
  display: flex;
  align-items: center;
  gap: 14px;
  flex-wrap: wrap;
  font-size: 13px;
  color: #c9d4e0;
  flex: 0 0 auto;
}
.guide { flex: 1 1 420px; line-height: 1.45; }
.guide b { color: #fff; font-weight: 600; }
.guide code {
  color: var(--phosphor);
  font-family: ui-monospace, Menlo, Consolas, monospace;
  font-size: 12px;
}

.controls { display: flex; align-items: center; gap: 6px; flex-wrap: wrap; }
.btn {
  font-family: ui-monospace, Menlo, Consolas, monospace;
  font-size: 11.5px;
  letter-spacing: .04em;
  text-transform: uppercase;
  padding: 5px 10px;
  border-radius: 3px;
  cursor: pointer;
  border: 1px solid #354c66;
  background: var(--navy-mid);
  color: #dce6f0;
  text-decoration: none;
  display: inline-flex;
  align-items: center;
}
.btn:hover { border-color: var(--patina); color: #fff; }
.btn.active {
  background: var(--patina);
  border-color: var(--patina);
  color: #0e161d;
  font-weight: 600;
}
.sep { width: 1px; height: 18px; background: #304760; margin: 0 3px; }

.stage {
  flex: 1 1 auto;
  min-height: 0;
  display: grid;
  grid-template-columns: 1fr 1fr;
  gap: 2px;
  background: #0d1319;
}
.stage.only-alpha { grid-template-columns: 1fr; }
.stage.only-alpha .pane-bravo { display: none; }
.stage.only-bravo { grid-template-columns: 1fr; }
.stage.only-bravo .pane-alpha { display: none; }

@media (max-width: 1120px) {
  .stage { grid-template-columns: 1fr; grid-template-rows: 1fr 1fr; }
  .stage.only-alpha, .stage.only-bravo { grid-template-rows: 1fr; }
}

.pane {
  display: flex;
  flex-direction: column;
  min-width: 0;
  min-height: 0;
  background: var(--chassis);
}
.pane-bar {
  background: #1a242e;
  border-bottom: 1px solid var(--line);
  padding: 4px 12px;
  display: flex;
  align-items: center;
  gap: 10px;
  font-family: ui-monospace, Menlo, Consolas, monospace;
  font-size: 11.5px;
  color: var(--dim);
  flex: 0 0 auto;
}
.pane-bar .tag { color: var(--phosphor); font-weight: 600; letter-spacing: .08em; }
.pane-bar a { margin-left: auto; color: var(--patina); text-decoration: none; }
.pane-bar a:hover { color: var(--phosphor); }
iframe {
  flex: 1 1 auto;
  width: 100%;
  border: 0;
  background: var(--chassis);
  min-height: 520px;
}
"""

ALPHA_NODE_ID = "!a1b2c3d4"
BRAVO_NODE_ID = "!b2c3d4e5"


class _TrailingSlashMiddleware:
    """Redirect bare mount paths (``/alpha`` -> ``/alpha/``) preserving query strings."""

    def __init__(self, app: Any, prefixes: tuple[str, ...]) -> None:
        self._app = app
        self._prefixes = frozenset(p.rstrip("/") for p in prefixes)

    def __call__(self, environ: dict[str, Any], start_response: Any):
        path = environ.get("PATH_INFO", "")
        if path in self._prefixes:
            qs = environ.get("QUERY_STRING", "")
            location = f"{path}/" + (f"?{qs}" if qs else "")
            start_response(
                "302 Found",
                [
                    ("Location", location),
                    ("Content-Type", "text/plain; charset=utf-8"),
                    ("Content-Length", "0"),
                ],
            )
            return [b""]
        return self._app(environ, start_response)


@dataclass
class DualDemoBundle:
    """Holds both interconnected demo stations, shared buses, and combined WSGI app."""

    app: Any
    root_app: Flask
    alpha: HowlinkCore
    bravo: HowlinkCore
    alpha_app: Flask
    bravo_app: Flask
    alpha_channel: SimAudioChannel
    bravo_channel: SimAudioChannel
    alpha_lxmf_hash: str
    bravo_lxmf_hash: str
    crowcall_bus: SimCrowcallBus
    mesh_bus: SimMeshtasticBus
    lxmf_bus: SimReticulumBus
    mock_fldigi_alpha: MockFldigiServer
    mock_fldigi_bravo: MockFldigiServer
    mock_js8: MockJS8CallServer
    kiss_reflector: KissReflector
    mock_aprs_is: MockAprsIsServer
    _tmpdirs: list[tempfile.TemporaryDirectory[str]] = field(default_factory=list, repr=False)
    _stop_lock: threading.Lock = field(default_factory=threading.Lock, repr=False)
    _stopped: bool = field(default=False, repr=False)

    def stop(self) -> None:
        """Stop both stations, shared mock servers, and clean ephemeral temp dirs."""
        with self._stop_lock:
            if self._stopped:
                return
            self._stopped = True

        for core in (self.alpha, self.bravo):
            try:
                core.stop()
            except Exception:
                logger.exception("Failed stopping demo station %s", core.station_callsign)

        for srv in (
            self.mock_fldigi_alpha,
            self.mock_fldigi_bravo,
            self.mock_js8,
            self.kiss_reflector,
            self.mock_aprs_is,
        ):
            try:
                srv.stop()
            except Exception:
                logger.exception("Failed stopping demo mock server %s", type(srv).__name__)

        for tmp in self._tmpdirs:
            try:
                tmp.cleanup()
            except Exception:
                logger.exception("Failed cleaning demo tempdir")
        self._tmpdirs.clear()

    def __enter__(self) -> DualDemoBundle:
        return self

    def __exit__(self, *args: Any) -> None:
        self.stop()


def _rig_profiles() -> tuple[RigProfile, ...]:
    return (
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
            adapter_params={"mode": "fastbw"},
            tot_s=120.0,
            tx_gain=0.80,
        ),
    )


def _seed_peer_contact(
    core: HowlinkCore,
    *,
    peer_name: str,
    peer_call: str,
    peer_lxmf_hash: str,
    peer_node_id: str,
    peer_grid: str,
) -> None:
    cid = new_id()
    aprs_call = f"{peer_call}-10"
    contact = Contact(
        id=cid,
        display_name=peer_name,
        callsign=peer_call,
        notes=f"Paired dual-demo station ({peer_grid})",
        preferred_link_id="crowcall0",
        tags=["demo", "station"],
        endpoints=[
            ContactEndpoint(id="", contact_id=cid, scheme="crowcall", address=peer_call, link_id="crowcall0", priority=10, label="CrowCall", verified=True),
            ContactEndpoint(id="", contact_id=cid, scheme="lxmf", address=peer_lxmf_hash, link_id="lxmf0", priority=20, label="Reticulum LXMF", verified=True),
            ContactEndpoint(id="", contact_id=cid, scheme="meshtastic", address=peer_node_id, link_id="meshtastic0", priority=30, label="LoRa Mesh", verified=True),
            ContactEndpoint(id="", contact_id=cid, scheme="aprs", address=aprs_call, link_id="aprs0", priority=40, label="APRS KISS", verified=True),
            ContactEndpoint(id="", contact_id=cid, scheme="aprs_is", address=aprs_call, link_id="aprs_is0", priority=50, label="APRS-IS", verified=True),
            ContactEndpoint(id="", contact_id=cid, scheme="fldigi", address=peer_call, link_id="fldigi0", priority=60, label="HF fldigi", verified=True),
            ContactEndpoint(id="", contact_id=cid, scheme="js8call", address=peer_call, link_id="js80", priority=70, label="40m JS8Call", verified=True),
        ],
    )
    core.store.upsert_contact(contact)


def _build_station_core(
    *,
    callsign: str,
    grid: str,
    lat: float,
    lon: float,
    node_id: str,
    lxmf_hash: str,
    tmpdir_path: str,
    sim_channel: SimAudioChannel,
    crowcall_bus: SimCrowcallBus,
    mesh_bus: SimMeshtasticBus,
    lxmf_bus: SimReticulumBus,
    mock_fldigi: MockFldigiServer,
    mock_js8: MockJS8CallServer,
    kiss_reflector: KissReflector,
    mock_aprs_is: MockAprsIsServer,
    peer_name: str,
    peer_call: str,
    peer_lxmf_hash: str,
    peer_node_id: str,
    peer_grid: str,
    seed: int,
) -> HowlinkCore:
    cfg = HowlinkConfig(
        station=StationConfig(
            callsign=callsign,
            ssid=10,
            grid=grid,
            latitude=lat,
            longitude=lon,
            beacon_comment=f"HOWLINK demo station {callsign}",
            licensed=True,
        ),
        data_dir=tmpdir_path,
        db_path=f"{tmpdir_path}/{callsign.lower()}.db",
    )
    core = HowlinkCore(
        config=cfg,
        data_dir=tmpdir_path,
        db_path=f"{tmpdir_path}/{callsign.lower()}.db",
        station_callsign=callsign,
        max_artifact_bytes=2 * 1024 * 1024,
    )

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
    audio_hub.attach_sim_channel(sim_channel)
    sim_channel.attach_rx_hub(audio_hub)
    sim_channel.attach_mock_rig(mock_rig)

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

    aprs_call = f"{callsign}-10"
    core.register_adapter(
        "crowcall0",
        "crowcall",
        {
            "mode": "sim",
            "callsign": callsign,
            "sim_bus": crowcall_bus,
            "sim_delay_s": 0.01,
            "sim_auto_ack": True,
            "sim_loopback": False,
            "sim_peer_call": peer_call,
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
            "display_name": f"{callsign}-LXMF",
            "address": lxmf_hash,
            "storage_path": f"{tmpdir_path}/lxmf",
            "sim_bus": lxmf_bus,
            "sim_delay_s": 0.01,
            "sim_fail_unknown": True,
            "sim_auto_announce": False,
        },
        ownership=AdapterOwnership.INDEPENDENT,
    )
    core.register_adapter(
        "meshtastic0",
        "meshtastic",
        {
            "backend": "sim",
            "node_id": node_id,
            "channel": 0,
            "channels": [0, 1],
            "sim_bus": mesh_bus,
            "sim_delay_s": 0.01,
            "sim_fail_unknown": True,
            "encryption_active": True,
        },
        ownership=AdapterOwnership.INDEPENDENT,
    )
    core.register_adapter(
        "fldigi0",
        "fldigi",
        {
            "callsign": callsign,
            "host": "127.0.0.1",
            "port": mock_fldigi.port,
            "url": mock_fldigi.url,
            "poll_interval_s": 0.05,
            "idle_flush_s": 0.15,
            "radio_group": "rig0",
        },
        ownership=AdapterOwnership.AUDIO_HUB,
        rig_groups=("rig0",),
    )
    core.register_adapter(
        "js80",
        "js8call",
        {
            "callsign": callsign,
            "host": "127.0.0.1",
            "port": mock_js8.port,
            "grid": grid[:4],
            "mode": "NORMAL",
            "reconnect_s": 0.25,
            "radio_group": "rig0",
        },
        ownership=AdapterOwnership.AUDIO_HUB,
        rig_groups=("rig0",),
    )
    core.register_adapter(
        "aprs0",
        "aprs",
        {
            "callsign": aprs_call,
            "host": "127.0.0.1",
            "port": kiss_reflector.port,
            "reconnect_s": 0.25,
            "radio_group": "rig0",
        },
        ownership=AdapterOwnership.AUDIO_HUB,
        rig_groups=("rig0",),
    )
    aprs_is_adapter = AprsIsAdapter(
        "aprs_is0",
        {
            "callsign": aprs_call,
            "host": "127.0.0.1",
            "port": mock_aprs_is.port,
            "reconnect_backoff_s": 0.25,
        },
        core.make_adapter_context("aprs_is0", "aprs_is"),
    )
    core.register_adapter(
        "aprs_is0",
        aprs_is_adapter,
        ownership=AdapterOwnership.INDEPENDENT,
    )
    core.register_adapter(
        "sstv0",
        "sstv",
        {
            "callsign": callsign,
            "mode": "fastbw",
            "radio_group": "rig0",
            "audio_hub": audio_hub,
            "sim_channel": sim_channel,
            "lead_ms": 30,
            "tail_ms": 350,
            "tx_gain": 0.85,
        },
        ownership=AdapterOwnership.AUDIO_HUB,
        rig_groups=("rig0",),
    )

    for prof in _rig_profiles():
        core.register_profile(prof)

    _seed_peer_contact(
        core,
        peer_name=peer_name,
        peer_call=peer_call,
        peer_lxmf_hash=peer_lxmf_hash,
        peer_node_id=peer_node_id,
        peer_grid=peer_grid,
    )

    core.sandbox = SandboxController(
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
        bob_lxmf_hash=peer_lxmf_hash,
        seed=seed,
    )
    return core


def _create_root_app(static_dir: Path) -> Flask:
    root = Flask(__name__, static_folder=None)

    @root.after_request
    def _headers(resp: Response) -> Response:
        resp.headers["Content-Security-Policy"] = DEMO_CSP
        resp.headers["X-Content-Type-Options"] = "nosniff"
        resp.headers["X-Frame-Options"] = "DENY"
        resp.headers["Referrer-Policy"] = "no-referrer"
        return resp

    @root.route("/", methods=["GET"])
    def _demo_index():
        return send_from_directory(static_dir, "demo.html")

    @root.route("/static/demo.js", methods=["GET"])
    def _demo_js():
        return send_from_directory(static_dir, "demo.js")

    @root.route("/static/demo.css", methods=["GET"])
    def _demo_css():
        return Response(DEMO_CSS, mimetype="text/css; charset=utf-8")

    @root.route("/health", methods=["GET"])
    def _health():
        return jsonify({"ok": True, "mode": "dual_demo", "stations": ["ALPHA", "BRAVO"]})

    return root


def create_dual_demo(
    *,
    seed: int = 42,
    auto_start: bool = True,
    auth_token: str | None = None,
    static_dir: str | Path | None = None,
) -> DualDemoBundle:
    """Instantiate two live interconnected HOWLINK stations (ALPHA <-> BRAVO)."""
    resolved_static = (
        Path(static_dir).resolve()
        if static_dir is not None
        else (Path(__file__).resolve().parent / "static")
    )
    demo_id = f"demo-{new_id()[:8]}"
    tmpdir_a = tempfile.TemporaryDirectory(prefix="howlink-demo-alpha-")
    tmpdir_b = tempfile.TemporaryDirectory(prefix="howlink-demo-bravo-")

    # Shared in-process protocol buses & mock servers.
    crowcall_bus = SimCrowcallBus(name=demo_id)
    mesh_bus = SimMeshtasticBus(name=demo_id)
    lxmf_bus = SimReticulumBus(name=demo_id)
    alpha_lxmf_hash = deterministic_lxmf_hash(f"{demo_id}:alpha")
    bravo_lxmf_hash = deterministic_lxmf_hash(f"{demo_id}:bravo")

    ch_a, ch_b = SimAudioChannel.create_pair(
        sample_rate=48000,
        snr_db=24.0,
        delay_ms=0.0,
        speed_factor=0.0,
        fade_rate_hz=0.0,
        fade_depth_db=0.0,
        seed=seed,
    )

    mock_fldigi_a = MockFldigiServer(host="127.0.0.1", port=0, tx_duration_s=0.02).start()
    mock_fldigi_b = MockFldigiServer(host="127.0.0.1", port=0, tx_duration_s=0.02).start()
    mock_fldigi_a.link_peer(mock_fldigi_b, bidirectional=True)

    mock_js8 = MockJS8CallServer(
        host="127.0.0.1", port=0, callsign="DEMO", grid="FN31", dial_hz=7_078_000
    ).start()
    kiss_reflector = KissReflector(host="127.0.0.1", port=0, echo_self=False).start()
    mock_aprs_is = MockAprsIsServer(host="127.0.0.1", port=0, echo_self=False).start()

    try:
        core_a = _build_station_core(
            callsign="ALPHA",
            grid="FN31pr",
            lat=42.3601,
            lon=-71.0589,
            node_id=ALPHA_NODE_ID,
            lxmf_hash=alpha_lxmf_hash,
            tmpdir_path=tmpdir_a.name,
            sim_channel=ch_a,
            crowcall_bus=crowcall_bus,
            mesh_bus=mesh_bus,
            lxmf_bus=lxmf_bus,
            mock_fldigi=mock_fldigi_a,
            mock_js8=mock_js8,
            kiss_reflector=kiss_reflector,
            mock_aprs_is=mock_aprs_is,
            peer_name="BRAVO",
            peer_call="BRAVO",
            peer_lxmf_hash=bravo_lxmf_hash,
            peer_node_id=BRAVO_NODE_ID,
            peer_grid="FN42ab",
            seed=seed,
        )
        core_b = _build_station_core(
            callsign="BRAVO",
            grid="FN42ab",
            lat=42.5195,
            lon=-70.8967,
            node_id=BRAVO_NODE_ID,
            lxmf_hash=bravo_lxmf_hash,
            tmpdir_path=tmpdir_b.name,
            sim_channel=ch_b,
            crowcall_bus=crowcall_bus,
            mesh_bus=mesh_bus,
            lxmf_bus=lxmf_bus,
            mock_fldigi=mock_fldigi_b,
            mock_js8=mock_js8,
            kiss_reflector=kiss_reflector,
            mock_aprs_is=mock_aprs_is,
            peer_name="ALPHA",
            peer_call="ALPHA",
            peer_lxmf_hash=alpha_lxmf_hash,
            peer_node_id=ALPHA_NODE_ID,
            peer_grid="FN31pr",
            seed=seed + 1,
        )

        if auto_start:
            core_a.start()
            core_b.start()
            for core in (core_a, core_b):
                try:
                    core.switch_rig_profile("2m_crowcall")
                except Exception:
                    logger.exception("Failed applying initial demo profile on %s", core.station_callsign)
            for core in (core_a, core_b):
                try:
                    core.announce_link("lxmf0")
                except Exception:
                    logger.exception("Failed initial LXMF announce on %s", core.station_callsign)
            crowcall_bus.beacon("ALPHA", snr_db=14.0)
            crowcall_bus.beacon("BRAVO", snr_db=14.0)

        root_app = _create_root_app(resolved_static)
        alpha_app = create_app(
            core_a,
            sandbox=True,
            auth_token=auth_token,
            static_dir=resolved_static,
            allow_embed=True,
            cookie_path="/alpha",
        )
        bravo_app = create_app(
            core_b,
            sandbox=True,
            auth_token=auth_token,
            static_dir=resolved_static,
            allow_embed=True,
            cookie_path="/bravo",
        )
        dispatched = DispatcherMiddleware(
            root_app,
            {
                "/alpha": alpha_app,
                "/bravo": bravo_app,
            },
        )
        wsgi_app = _TrailingSlashMiddleware(dispatched, ("/alpha", "/bravo"))
    except Exception:
        for srv in (mock_fldigi_a, mock_fldigi_b, mock_js8, kiss_reflector, mock_aprs_is):
            try:
                srv.stop()
            except Exception:
                pass
        for tmp in (tmpdir_a, tmpdir_b):
            try:
                tmp.cleanup()
            except Exception:
                pass
        raise

    return DualDemoBundle(
        app=wsgi_app,
        root_app=root_app,
        alpha=core_a,
        bravo=core_b,
        alpha_app=alpha_app,
        bravo_app=bravo_app,
        alpha_channel=ch_a,
        bravo_channel=ch_b,
        alpha_lxmf_hash=alpha_lxmf_hash,
        bravo_lxmf_hash=bravo_lxmf_hash,
        crowcall_bus=crowcall_bus,
        mesh_bus=mesh_bus,
        lxmf_bus=lxmf_bus,
        mock_fldigi_alpha=mock_fldigi_a,
        mock_fldigi_bravo=mock_fldigi_b,
        mock_js8=mock_js8,
        kiss_reflector=kiss_reflector,
        mock_aprs_is=mock_aprs_is,
        _tmpdirs=[tmpdir_a, tmpdir_b],
    )


__all__ = [
    "ALPHA_NODE_ID",
    "BRAVO_NODE_ID",
    "DEMO_CSP",
    "DEMO_CSS",
    "DualDemoBundle",
    "create_dual_demo",
]
