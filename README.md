# HOWLINK

HOWLINK is an offline radio and mesh workbench. It connects [`crowcall`](https://github.com/RasaKh/crowcall), Reticulum/LXMF, Meshtastic, `fldigi`, JS8Call, APRS over KISS/Direwolf, APRS-IS TCP/WX, analog SSTV (`robot8bw`, `fastbw`, `robot36`), and custom external scripts behind a single contact book, SQLite message log, transceiver arbiter, and browser console.

`crowcall` is a standalone store-and-forward voice, text, and file messenger for analog radios. HOWLINK wraps it as one link adapter alongside other amateur, ISM, and IP transports.

---

## Quick start

Clone the repository and install the core dependencies (`flask` and `numpy`) with [`uv`](https://docs.astral.sh/uv/):

```bash
git clone https://github.com/RasaKh/howlink.git
cd howlink
uv sync
```

Run the dual-station split-screen demo to launch two interconnected stations (`ALPHA` and `BRAVO`) side by side without radio hardware or external daemons:

```bash
uv run howlink --demo --host 127.0.0.1 --port 8080
```

Open `http://127.0.0.1:8080` to view `ALPHA` (`/alpha/`) and `BRAVO` (`/bravo/`) in a split layout with `Side-by-side`, `ALPHA`, `BRAVO`, and new-tab buttons. Both stations share in-process simulated buses for `crowcall0`, `lxmf0`, `meshtastic0`, `aprs0`, `aprs_is0`, `fldigi0` (peer-linked mock servers), `js80`, and a paired bidirectional `SimAudioChannel` for `sstv0` (`fastbw`), with pre-seeded cross-contacts between `ALPHA` and `BRAVO`. Use the **Radio / Sim** drawer on either station to adjust SNR, QSB fading, packet drop, and delay, and inspect sent and received traffic in the Ether Log.

To run a single-station sandbox instead:

```bash
uv run howlink --sandbox
```

Open `http://127.0.0.1:8080`. The sandbox starts 9 simulated links, 5 radio presets, two sample contacts (`Alice` and `Bob`), channel impairment controls (SNR, QSB fading, packet drop, delay), and triggers in the sandbox drawer to inject incoming messages, APRS weather reports, SSTV frames, and FastBW video bursts.

To run against real hardware, copy `deploy/howlink.toml.example` to `howlink.toml` and pass it with `--config`:

```bash
cp deploy/howlink.toml.example howlink.toml
uv run howlink --config howlink.toml
```

A minimal `howlink.toml` defines station identity, transceiver CAT/PTT and ALSA audio bindings, and operating presets:

```toml
[station]
callsign = "W1HOW"
ssid = 10
grid = "FN31pr"
beacon_comment = "HOWLINK field node"
licensed = true

[rigs.rig0]
name = "Primary HF/VHF Transceiver"
cat_backend = "rigctld"
rigctld_host = "127.0.0.1"
rigctld_port = 4532
ptt_mode = "rigctld"
audio_in = "plughw:CARD=Device,DEV=0"
audio_out = "plughw:CARD=Device,DEV=0"
sample_rate = 48000
enabled = true

[presets.20m_sstv]
name = "20m SSTV"
adapter = "sstv"
rig = "rig0"
frequency_hz = 14230000
mode = "USB"
description = "20m analog SSTV calling frequency"
```

Without `--sandbox` or `--config`, HOWLINK starts with default local settings (`N0CALL`, localhost web server, and no active links). Two CLI options are useful during setup:

- `uv run howlink adapters` lists built-in, entry-point, and plugin adapters.
- `uv run howlink --host 0.0.0.0 --port 8080` binds to LAN interfaces; when `--auth-token` and `HOWLINK_AUTH_TOKEN` are unset, HOWLINK generates a 128-bit token at startup and prints it to `stderr` (pass `--allow-unauthenticated` to disable).

Optional dependency extras in `pyproject.toml`:

- `image` (`Pillow`) adds JPEG and WebP decoding for SSTV image uploads.
- `audio` (`sounddevice`, `pyserial`) adds direct soundcard audio and serial RTS/DTR PTT.
- `reticulum` (`rns`, `lxmf`) enables live Reticulum/LXMF mesh transport.
- `meshtastic` (`meshtastic`) enables live USB serial or TCP Meshtastic nodes.
- `dev` (`pytest`) installs the test suite runner.
- `all` installs `image`, `audio`, `reticulum`, and `meshtastic` together.

---

## Web console and v0.2 features

The browser interface serves local static files and streams live updates over Server-Sent Events (`/api/events`).

The rig bus bar and RF waterfall switch active transceiver presets, tune VFO frequency and mode through Hamlib `rigctld`, display PTT and S-meter state, and render a 64-bin `300–3000 Hz` audio waterfall with peak frequency and `dBFS` readouts. The composer inspects the selected link's capabilities to enable only supported payload kinds, modem modes, and UTF-8 byte limits, and includes a browser-side **Shrink for RF (~4 KB)** resize option for image attachments.

### Continuous FastBW video streaming

The SSTV subsystem supports `robot8bw` (160x120), `fastbw` (64x48), and `robot36` (320x240) with live scanline rendering as audio is demodulated. In `fastbw` mode, `SstvAdapter.send_fastbw_sequence()` and `POST /api/sstv/video` transmit multiple 64x48 grayscale frames back to back under a single `RadioLease` without per-frame VIS headers, keeping carrier phase and line clock continuous across frames so the receiver paints an animated slow-scan video stream via `sstv_scanline` SSE events. In sandbox mode, `POST /api/sandbox/simulate` with `{"action": "fastbw_video"}` injects a 3-frame animated test sequence.

For testing against external tools such as Robot36 or QSSTV, `tools/sstv_wav.py` encodes and decodes `robot8bw`, `fastbw`, and `robot36` WAV files offline:

```bash
uv run python tools/sstv_wav.py --mode robot8bw --label "HOWLINK" --out /tmp/robot8.wav
uv run python tools/sstv_wav.py --decode /tmp/robot8.wav --out-png /tmp/robot8.png
```

### EmComm ICS-213 forms and tactical macros

`howlink/emcomm.py` provides emergency communications formatting for both wide digital modes and narrow packet links:

- `POST /api/emcomm/ics213` builds an `Ics213Message` and chooses the wire encoding by target link type. On `fldigi`, `encode_ics213_flmsg()` wraps an NBEMS `[WRAP:beg][WRAP:fn ics213.k2s]` and `<flmsg>` payload with CRC-16 checksum; on other links, `encode_ics213_compact()` formats a single-line `ICS213` summary truncated cleanly at UTF-8 character boundaries to the adapter's `max_text_bytes` limit.
- `POST /api/emcomm/macro` renders `TACTICAL_MACROS` (`checkin_ok`, `need_help_sos`, `cq_call`, `qth_beacon`) with the station callsign, grid square or coordinates, and an optional note, bounded to the target adapter's byte cap and marking `need_help_sos` with emergency priority.

### ADIF 3.1.4 and JSON logbook export

`howlink/export.py` exports stored envelopes as standard amateur logs or structured archives:

- `GET /api/export/adif` returns an ADIF 3.1.4 file (`howlink-logbook.adi`) mapping HOWLINK link kinds and modes to ADIF `MODE`/`SUBMODE` pairs (such as `MFSK`/`JS8`, `PKT`/`APRS`, `SSTV`, and `DIGITALVOICE`), converting `freq_hz` to MHz `FREQ`, recording `RST_RCVD` and `SIG_INFO`, and computing 6-character Maidenhead `GRIDSQUARE` values from coordinates when a grid is not already present.
- `GET /api/export/json` returns `howlink-logbook.json` with station configuration, contacts, and serialized envelopes. Both endpoints accept optional `link_id` and `limit` query parameters.

The console also plots stations reporting coordinates on a range-and-bearing radar with 6-character Maidenhead grids and supports Dusk, Daylight, and Night Red themes.

---

## Adapters and plugins

HOWLINK ships with 9 built-in adapters configured under `[links.<id>]` in `howlink.toml`:

| Adapter (`kind`) | Transport / protocol | Notes |
| --- | --- | --- |
| `crowcall` | CrowCall HTTP/Socket.IO client or in-process `Station` | Voice, text, files, beacons, and delivery confirmations. |
| `lxmf` | Reticulum/LXMF (`RNS` + `LXMF`) | 32-hex destination hashes, attachments, encrypted by default. |
| `meshtastic` | Meshtastic `serial` or `tcp` | Channels `0..7`, 200-byte UTF-8 splitting, GPS positions, telemetry, ACKs. |
| `fldigi` | `fldigi` XML-RPC (`PSK31`, `MFSK32`, `OLIVIA-8-500`, `RTTY`, `CW`, `MT63-2KL`) | Incremental RX polling, auto `^r`, `[WRAP]` and `<flmsg>` extraction. |
| `js8call` | JS8Call TCP JSON API (`:2442`) | `SLOW`/`NORMAL`/`FAST`/`TURBO` modes, weak-signal spots, directed messages, `@HB`. |
| `aprs` | Direwolf/TNC TCP KISS (`:8001`) + AX.25 UI | Digipeater paths, 67-char messages, position beacons, ACK retries. |
| `aprs_is` | APRS-IS TCP client (`rotate.aprs2.net:14580`) | `aprs_passcode()` login, TNC2 messaging with auto-ACK, positions, and WX telemetry (`temp_c`, wind, humidity, pressure, rain). |
| `sstv` | 48 kHz `AudioHub` or direct `sounddevice` | `robot8bw` (160x120), `fastbw` (64x48 single or continuous video), `robot36` (320x240). |
| `pipe` | Subprocess `stdin`/`stdout` JSON lines | Wraps any external script or custom modem binary. |

The `aprs_is` adapter runs over TCP without keying a local radio (`independent` ownership), computes the standard `0x73e2` XOR passcode via `aprs_passcode()` (or `-1` in `receive_only` mode), and parses APRS position+WX, positionless `_MMDDhhmm`, and raw WX frames into `TELEMETRY` envelopes. In sandbox mode, `MockAprsIsServer` accepts local TCP connections and `POST /api/sandbox/simulate` with `{"action": "aprs_wx"}` injects synthetic weather frames.

The sandbox uses in-memory simulators and loopback servers (`SimCrowcallBus`, `SimReticulumBus`, `SimMeshtasticBus`, `MockFldigiServer`, `MockJS8CallServer`, `KissReflector`, `MockAprsIsServer`) so all 9 links run without radio hardware.

Custom adapters can be registered via the `howlink.adapters` Python entry-point group, loaded with `--plugin-module pkg.mod:ClassName` by subclassing `LinkAdapter`, or implemented as an external `pipe` script exchanging newline-delimited JSON objects (`hello`, `tx`, `rx`, `receipt`, `peer`, `shutdown`). See `examples/echo_pipe_plugin.py` for a self-contained runnable `PipeAdapter` plugin that handles the `hello` handshake, `ping`, `announce`, text echo, and base64 file echo.

---

## Shared radio hardware and Raspberry Pi

Adapters declare one of three ownership modes when attached to a transceiver (`rig0` in `howlink.toml`):

- `independent` (`lxmf`, `meshtastic`, `aprs_is`, `pipe`) runs concurrently on its own USB dongle or network socket.
- `audio_hub` (`sstv`, or in-process audio adapters) shares a 48 kHz audio stream while `RadioArbiter` serializes TX leases and timeout timers.
- `exclusive_rig` (`crowcall` soundcard, `fldigi`, `js8call`, `aprs`/Direwolf) parks any active rig owner before opening the radio interface.

To share serial CAT and PTT across external daemons on one transceiver, run Hamlib `rigctld` (for example on `127.0.0.1:4532`) and set `cat_backend = "rigctld"` and `ptt_mode = "rigctld"` under `[rigs.rig0]`. Direct serial RTS/DTR PTT (`cat_backend = "serial"`) is also supported when `rigctld` is not used. On headless Raspberry Pi systems, point `audio_in` and `audio_out` at direct ALSA devices (`plughw:CARD=...,DEV=0`) and add the service user to the `audio` and `dialout` groups.

Deployment templates live in `deploy/`:

- `deploy/howlink.toml.example` provides an annotated station, `rigctld`/ALSA, preset, link, and relay configuration.
- `deploy/howlink.service` provides a `systemd` service unit for headless operation.
- `deploy/README.md` covers Raspberry Pi setup for `rigctld`, ALSA, and `systemd`.

---

## Forwarding and security

HOWLINK normalizes inbound and outbound messages into `Envelope` records and links a contact's endpoints (`crowcall:ALICE`, `meshtastic:!a1b2c3d4`, `aprs:W1AW-7`) under one record.

Operators can forward any message manually from the UI or enable declarative `[relay]` rules in `howlink.toml`. Forwarding checks target payload kinds and UTF-8 byte limits before transmission and tags relayed text with `[hl:<origin8>:<hop>]` (where `<origin8>` is a short hash of the source message and `<hop>` counts relays up to `max_hops`) so loops are dropped without consuming rate-limit tokens.

Because US FCC Part 97 prohibits obscured or encrypted amateur transmissions, links configured with `regulatory_domain = "amateur_part97"` block raw encrypted payloads and keep `allow_encrypted_to_amateur = false` by default. Manually forwarding plaintext from an encrypted link onto an amateur link requires explicit confirmation in the Forward dialog.

The web server binds to `127.0.0.1:8080` by default, enforces Same-Origin and `X-Howlink-Request: 1` checks on mutating requests, sets strict CSP and `nosniff` headers, and serves stored uploads by opaque ID rather than filesystem path. External daemon hosts, ports, commands, and serial paths can only be configured via CLI flags or config files, never through the web UI.

---

## Architecture

```mermaid
flowchart LR
    UI["Web UI & REST/SSE API (web.py)"] --> Core["HowlinkCore Router (router.py)"]
    Core --> Contacts["Contacts & Store (SQLite + FTS5)"]
    Core --> Relay["ForwardPlanner & RelayEngine"]
    Core --> Radio["RadioArbiter & AudioHub"]
    Core --> Export["ADIF 3.1.4 & JSON Export"]
    Core --> EmComm["ICS-213 & Tactical Macros"]

    Radio --> A_CC["crowcall (CrowCall)"]
    Radio --> A_FL["fldigi (XML-RPC)"]
    Radio --> A_JS8["js8call (TCP JSON)"]
    Radio --> A_APRS["aprs (KISS / AX.25)"]
    Radio --> A_SSTV["sstv (Robot8/FastBW/Robot36)"]

    Core --> A_LXMF["lxmf (Reticulum/LXMF)"]
    Core --> A_MESH["meshtastic (Serial/TCP)"]
    Core --> A_APRSIS["aprs_is (APRS-IS TCP / WX)"]
    Core --> A_PIPE["pipe (JSON-lines subprocess)"]
```

| Module | Responsibility |
| --- | --- |
| `howlink/cli.py` | CLI entrypoint (`serve`, `adapters`, `--demo`, `--sandbox`), config loading, and signal handling. |
| `howlink/demo.py` | Dual-station `ALPHA`/`BRAVO` demo wiring paired `SimAudioChannel` audio, shared simulated buses, and `DispatcherMiddleware` routes. |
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
| `howlink/emcomm.py` | ICS-213 NBEMS/flmsg and compact encoders plus tactical EmComm macros. |
| `howlink/export.py` | ADIF 3.1.4 and JSON logbook exporters with Maidenhead grid conversion. |
| `howlink/web.py` | Flask REST API, `/api/events` SSE stream, artifact download handler, and auth/CSRF middleware. |
| `howlink/adapters/` | Built-in adapters (`crowcall`, `reticulum`, `meshtastic`, `fldigi`, `js8call`, `aprs`, `aprs_is`, `sstv`, `pipe`). |
| `tools/sstv_wav.py` | Standalone CLI to encode and decode SSTV WAV files. |
| `examples/echo_pipe_plugin.py` | Minimal runnable `PipeAdapter` JSON-lines echo plugin. |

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
