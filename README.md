# HOWLINK

HOWLINK is an offline radio and mesh workbench. It connects [`crowcall`](https://github.com/RasaKh/crowcall), Reticulum/LXMF, Meshtastic, `fldigi`, JS8Call, APRS over KISS/Direwolf, analog SSTV (`robot8bw`, `fastbw`, `robot36`), and custom external scripts behind a single contact book, SQLite message log, transceiver arbiter, and browser console.

`crowcall` is a standalone store-and-forward voice, text, and file messenger for analog radios; HOWLINK wraps it as one link adapter alongside other amateur and ISM transports.

---

## Quick start

Clone the repository and install the core dependencies (`flask` and `numpy`) with [`uv`](https://docs.astral.sh/uv/):

```bash
git clone https://github.com/RasaKh/howlink.git
cd howlink
uv sync
```

Run the self-contained sandbox to try the console without radio hardware or external daemons:

```bash
uv run howlink --sandbox
```

Open `http://127.0.0.1:8080`. The sandbox starts 8 simulated links, 5 radio presets, two sample contacts (`Alice` and `Bob`), channel impairment sliders (SNR, QSB fading, packet drop, delay), and buttons in the sandbox drawer to inject synthetic incoming messages and SSTV frames.

To run against real configuration and hardware, copy `deploy/howlink.toml.example` and pass it with `--config`:

```bash
cp deploy/howlink.toml.example howlink.toml
uv run howlink --config howlink.toml
```

Without `--sandbox` or `--config`, HOWLINK starts with default local settings (`N0CALL`, localhost web server, and no active links). Useful CLI options:

- `uv run howlink adapters`: lists built-in, entry-point, and plugin adapters.
- `uv run howlink --host 0.0.0.0 --port 8080`: binds to LAN interfaces; if `--auth-token` and `HOWLINK_AUTH_TOKEN` are unset, HOWLINK generates a 128-bit token at startup and prints it to `stderr` (pass `--allow-unauthenticated` to disable).

Optional dependency extras in `pyproject.toml`:

- `image` (`Pillow`): JPEG and WebP decoding for SSTV image uploads.
- `audio` (`sounddevice`, `pyserial`): direct soundcard audio and serial RTS/DTR PTT.
- `reticulum` (`rns`, `lxmf`): live Reticulum/LXMF mesh transport.
- `meshtastic` (`meshtastic`): live USB serial or TCP Meshtastic nodes.
- `dev` (`pytest`): test suite runner.
- `all`: installs `image`, `audio`, `reticulum`, and `meshtastic` together.

---

## Web console

The browser interface serves local static files and streams live updates over Server-Sent Events:

- **Rig bus bar and RF waterfall:** switches active transceiver presets, tunes VFO frequency and mode via Hamlib `rigctld`, shows PTT and S-meter status, and scrolls a 64-bin `300–3000 Hz` audio waterfall with peak frequency and `dBFS` readouts.
- **Capability-driven composer:** enables only the payload kinds, modem modes, and UTF-8 byte limits supported by the chosen link. When attaching an image, **Shrink for RF (~4 KB)** downscales it in the browser (up to `320×240`, WebP with JPEG fallback) to fit small digital bursts or fast SSTV frames.
- **Live SSTV canvas and acoustic WAV tool:** paints `robot8bw`, `fastbw`, and `robot36` scanlines as audio arrives. For testing against external apps like Robot36 or QSSTV, `tools/sstv_wav.py` encodes and decodes `robot8bw`, `fastbw`, and `robot36` WAV files offline:

```bash
uv run python tools/sstv_wav.py --mode robot8bw --label "HOWLINK" --out /tmp/robot8.wav
uv run python tools/sstv_wav.py --decode /tmp/robot8.wav --out-png /tmp/robot8.png
```

- **Tactical bearing and range radar:** plots heard stations that report coordinates by range in kilometers, compass bearing, and 6-character Maidenhead grid square.
- **Themes:** switches between Dusk, Daylight, and Night Red.

---

## Adapters and plugins

HOWLINK ships with 8 built-in adapters configured under `[links.<id>]` in `howlink.toml`:

| Adapter (`kind`) | Transport / protocol | Notes |
| --- | --- | --- |
| `crowcall` | CrowCall HTTP/Socket.IO client or in-process `Station` | Voice, text, files, beacons, and delivery confirmations. |
| `lxmf` | Reticulum/LXMF (`RNS` + `LXMF`) | 32-hex destination hashes, attachments, encrypted by default. |
| `meshtastic` | Meshtastic `serial` or `tcp` | Channels `0..7`, 200-byte UTF-8 splitting, GPS positions, telemetry, ACKs. |
| `fldigi` | `fldigi` XML-RPC (`PSK31`, `MFSK32`, `OLIVIA-8-500`, `RTTY`, `CW`, `MT63-2KL`) | Incremental RX polling, auto `^r`, `[WRAP]` and `<flmsg>` extraction. |
| `js8call` | JS8Call TCP JSON API (`:2442`) | `SLOW`/`NORMAL`/`FAST`/`TURBO` modes, weak-signal spots, directed messages, `@HB`. |
| `aprs` | Direwolf/TNC TCP KISS (`:8001`) + AX.25 UI | Digipeater paths, 67-char messages, position beacons, ACK retries. |
| `sstv` | 48 kHz `AudioHub` or direct `sounddevice` | `robot8bw` (160×120, ~8.9 s), `fastbw` (64×48 continuous, ~1.18 s/frame), `robot36` (320×240, ~36.9 s). |
| `pipe` | Subprocess `stdin`/`stdout` JSON lines | Wraps any external script or custom modem binary. |

The sandbox uses in-memory simulators and loopback servers (`SimCrowcallBus`, `SimReticulumBus`, `SimMeshtasticBus`, `MockFldigiServer`, `MockJS8CallServer`, `KissReflector`) so every link can be exercised without hardware.

Custom adapters can be registered via the `howlink.adapters` Python entry-point group, loaded with `--plugin-module pkg.mod:ClassName` by subclassing `LinkAdapter`, or run as an external `pipe` script exchanging newline-delimited JSON objects (`hello`, `tx`, `rx`, `receipt`, `peer`, `shutdown`).

---

## Shared radio hardware and Raspberry Pi

Adapters declare one of three ownership modes when attached to a transceiver (`rig0` in `howlink.toml`):

- `independent` (`lxmf`, `meshtastic`, `pipe`): runs concurrently on its own USB dongle or network socket.
- `audio_hub` (`sstv`, or in-process audio adapters): shares a 48 kHz audio stream while `RadioArbiter` serializes TX leases and timeout timers.
- `exclusive_rig` (`crowcall` soundcard, `fldigi`, `js8call`, `aprs`/Direwolf): parks any active rig owner before opening the radio interface.

To share serial CAT and PTT across external daemons on one transceiver, run Hamlib `rigctld` (for example on `127.0.0.1:4532`) and set `cat_backend = "rigctld"` and `ptt_mode = "rigctld"` under `[rigs.rig0]`. Direct serial RTS/DTR PTT (`cat_backend = "serial"`) is also supported when `rigctld` is not used. On headless Raspberry Pi systems, point `audio_in` and `audio_out` at direct ALSA devices (`plughw:CARD=...,DEV=0`) and add the service user to the `audio` and `dialout` groups.

Deployment templates live in `deploy/`:

- `deploy/howlink.toml.example`: annotated station, `rigctld`/ALSA, preset, link, and relay configuration.
- `deploy/howlink.service`: `systemd` service unit for headless operation.
- `deploy/README.md`: Raspberry Pi setup guide for `rigctld`, ALSA, and `systemd`.

---

## Forwarding and security

HOWLINK normalizes inbound and outbound messages into `Envelope` records and links one person's endpoints (`crowcall:ALICE`, `meshtastic:!a1b2c3d4`, `aprs:W1AW-7`) under a single contact.

- **Manual forwarding and automated relays:** Operators can forward any message to another link from the UI, or enable declarative `[relay]` rules in `howlink.toml`. Forwarding checks target kind and UTF-8 byte limits first and tags relayed text with `[hl:<origin8>:<hop>]` (where `<origin8>` is a short hash of the source message and `<hop>` counts relays up to `max_hops`) so loops are dropped without wasting rate-limit tokens.
- **Amateur Part-97 guardrails:** Because US FCC Part 97 prohibits obscured or encrypted amateur transmissions, links configured with `regulatory_domain = "amateur_part97"` block raw encrypted payloads and keep `allow_encrypted_to_amateur = false` by default. Manually forwarding plaintext from an encrypted link onto an amateur link requires explicit confirmation in the Forward dialog.
- **Network and daemon isolation:** The web server binds to `127.0.0.1:8080` by default, enforces Same-Origin and `X-Howlink-Request: 1` checks on mutating requests, sets strict CSP and `nosniff` headers, and serves stored uploads by opaque ID rather than filesystem path. External daemon hosts, ports, commands, and serial paths can only be configured via CLI flags or config files, never through the web UI.

---

## Architecture

| Module | Responsibility |
| --- | --- |
| `howlink/cli.py` | CLI entrypoint (`serve`, `adapters`), config loading, and signal handling. |
| `howlink/config.py` | TOML/JSON configuration dataclasses and CLI override validation. |
| `howlink/models.py` | `Envelope`, `Contact`, `ContactEndpoint`, `Artifact`, `PeerInfo`, `AdapterCapabilities`, `RigProfile`, `RigState`, `RelayRule`, UUIDv7 `new_id()`, and address normalization. |
| `howlink/store.py` | SQLite WAL + FTS5 persistence (`Store`) and content-addressed `ArtifactStore` with size quotas. |
| `howlink/bus.py` | Thread-safe `EventBus` with monotonic sequence numbers, bounded SSE queues, and `Last-Event-ID` replay. |
| `howlink/plugins.py` | `LinkAdapter` base class, `AdapterContext`, and `AdapterRegistry`. |
| `howlink/router.py` | `HowlinkCore` wiring storage, event bus, adapters, radio manager, forward planner, and relay engine. |
| `howlink/relay.py` | `ForwardPlanner` and `RelayEngine` enforcing hop limits, loop tags, truncation, rate limits, and Part-97 rules. |
| `howlink/radio.py` | `RadioManager`, `RadioGroup`, `RadioArbiter` (priority TX leases and TOT watchdog), `AudioHub` (48 kHz fan-out + 64-bin FFT), and `SimAudioChannel`. |
| `howlink/rigctl.py` | `RigControl` base class, `RigctldClient` (Hamlib TCP client), `SerialPttRigControl`, and `MockRigControl`. |
| `howlink/sstv_dsp.py` | Pure-NumPy SSTV modulator/demodulator and stdlib PNG codec (`robot8bw`, `fastbw`, `robot36`). |
| `howlink/web.py` | Flask REST API, `/api/events` SSE stream, artifact download handler, and auth/CSRF middleware. |
| `tools/sstv_wav.py` | Standalone CLI to encode and decode SSTV WAV files. |

---

## Verification

Install the dev test runner (`pytest`):

```bash
uv sync --extra dev
```

Run the test suite (runs offline using the built-in simulators, and includes a cross-process bridge test if `/home/ubuntu/Portfolio/crowcall` is present):

```bash
uv run pytest -v
```

Run Python bytecode compilation (`make lint`) and JS syntax checks (requires `node`):

```bash
make lint
node --check howlink/static/app.js
```
