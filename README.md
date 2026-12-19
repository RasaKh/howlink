# HOWLINK

HOWLINK is a unified amateur radio and off-grid communications workbench. It coordinates multiple radio and mesh transports behind a shared contact book, SQLite message store, Server-Sent Events stream, and browser UI.

## Relationship to `crowcall`

[`crowcall`](https://github.com/RasaKh/crowcall) is a single-protocol store-and-forward messenger for analog radios built around Codec2 speech and `aicodix`/FreeDV audio modems or KISS TNCs. HOWLINK wraps `crowcall` as one adapter among eight (`crowcall`, `lxmf`, `meshtastic`, `fldigi`, `js8call`, `aprs`, `sstv`, and `pipe`) and provides the cross-link layer around it:

- An orchestration bus (`EventBus` + `HowlinkCore`) that normalizes inbound and outbound traffic into a single `Envelope` timeline with unified contacts and cross-link forwarding.
- A radio resource arbiter (`RadioManager` + `RadioArbiter`) that serializes CAT/PTT control, TX priority leases, timeout timers (TOT), and shared audio fan-out when multiple modems share one transceiver.
- A policy planner (`ForwardPlanner` + `RelayEngine`) that enforces UTF-8 byte limits, attachment size limits, hop/loop tags, and amateur radio Part-97 encryption restrictions across links.

## Quick Start

Install dependencies with [`uv`](https://docs.astral.sh/uv/):

```bash
uv sync --extra dev
```

Optional extras in `pyproject.toml` add hardware and protocol dependencies (`--extra image`, `--extra audio`, `--extra reticulum`, `--extra meshtastic`, or `--all-extras`).

Start the self-contained sandbox without radio hardware or external daemons:

```bash
uv run howlink --sandbox
```

Open `http://127.0.0.1:8080`. The sandbox boots all 8 simulated links (`crowcall0`, `lxmf0`, `meshtastic0`, `fldigi0`, `js80`, `aprs0`, `sstv0`, `pipe0`), 5 rig profiles (`2m_crowcall`, `2m_aprs`, `40m_psk31`, `40m_js8`, `20m_sstv`), seeded contacts (`Alice` and `Bob`), RF channel impairment controls (SNR, QSB fading, drop rate, delay), and synthetic RX triggers.

CLI entry points (`howlink/cli.py`):

```bash
uv run howlink adapters                    # list built-in, entry-point, and plugin adapters
uv run howlink --config /etc/howlink/howlink.toml
uv run howlink --host 0.0.0.0 --port 8080  # auto-generates a 128-bit auth token if none is set
```

## Architecture Overview

| Module | Responsibility |
| --- | --- |
| `howlink/models.py` | Dataclasses and enums (`Envelope`, `Contact`, `ContactEndpoint`, `Artifact`, `PeerInfo`, `AdapterCapabilities`, `RigProfile`, `RigState`, `RelayRule`, `RegulatoryDomain`), RFC 9562 UUIDv7 `new_id()`, address normalization, and thread-key computation. |
| `howlink/store.py` | SQLite WAL persistence with FTS5 full-text message search (`Store`) and content-addressed file storage (`ArtifactStore`) with SHA-256 deduplication, filename sanitization, path-traversal checks, and size quotas. |
| `howlink/bus.py` | Thread-safe in-process `EventBus` with monotonic sequence numbers, bounded subscriber queues, `system.resync_required` overflow signaling, and `Last-Event-ID` ring replay. |
| `howlink/plugins.py` | `LinkAdapter` base contract, `AdapterContext`, and `AdapterRegistry` supporting lazy built-in adapters, `howlink.adapters` entry points, and `--plugin-module MOD:CLASS` plugins. |
| `howlink/router.py` | `HowlinkCore` runtime wiring storage, event bus, adapters, radio manager, forward planner, and relay engine, plus `bus_event_to_sse()` and `HowlinkCore.from_config()`. |
| `howlink/relay.py` | `ForwardPlanner` and six-stage `RelayEngine` enforcing hop limits (`MAX_RELAY_HOPS_LIMIT = 3`), `[hl:<origin8>:<hop>]` loop tags, UTF-8 truncation, token-bucket rate limiting, and Part-97 rules. |
| `howlink/radio.py` | `RadioManager`, `RadioGroup`, `RadioArbiter` (priority TX leases, TOT watchdog, cooldown, beacon suppression), `AudioHub` (48 kHz mono float32 fan-out), and `SimAudioChannel`. |
| `howlink/rigctl.py` | `RigControl` base class, `RigctldClient` (Hamlib TCP client with reconnect and emergency 3x `T 0` unkey), `SerialPttControl` (RTS/DTR), and `MockRigControl`. |
| `howlink/sstv_dsp.py` | Pure-NumPy SSTV modulator/demodulator and PNG codec implementing `robot8bw` (VIS `0x02`, 160x120), `fastbw` (no VIS, 64x48 continuous grayscale), and `robot36` (VIS `0x08`, 320x240 color). |
| `howlink/web.py` | Flask REST API, SSE stream (`/api/events`), magic-byte guarded artifact downloads (`/api/artifacts/<id>`), CSRF/auth/CSP middleware, and static UI (`howlink/static/`). |

## Adapters

HOWLINK ships with 8 built-in adapters registered under the `howlink.adapters` entry-point group:

| Adapter (`kind`) | Module | Transport / Protocol | Notes |
| --- | --- | --- | --- |
| `crowcall` | `howlink/adapters/crowcall.py` | CrowCall HTTP/Engine.IO v4, `inproc`, or `SimCrowcallBus` | Text, voice, file, beacons, abort, and delivery receipts. |
| `lxmf` | `howlink/adapters/reticulum.py` | Reticulum/LXMF (`RNS` + `LXMF` or `SimReticulumBus`) | 32-hex destination hashes, opportunistic/direct/propagated delivery, attachments; sets `encryption_active=True` by default. |
| `meshtastic` | `howlink/adapters/meshtastic.py` | Meshtastic `serial`, `tcp`, or `SimMeshtasticBus` | Channels `0..7`, 200-byte UTF-8 boundary-safe `[i/N]` splitting, `POSITION_APP`, telemetry, `ROUTING_APP` ACK/NAK. |
| `fldigi` | `howlink/adapters/fldigi.py` | `fldigi` XML-RPC (`PSK31`, `MFSK32`, `OLIVIA-8-500`, `RTTY`, `CW`, `MT63-2KL`) | Incremental RX buffer polling, auto `^r`, `[WRAP:beg]...[WRAP:end]` and `<flmsg>` extraction; includes `MockFldigiServer`. |
| `js8call` | `howlink/adapters/js8call.py` | JS8Call newline-delimited TCP JSON API (`:2442`) | `SLOW`/`NORMAL`/`FAST`/`TURBO` modes, spots, directed TX/RX, `@HB` announce, `RIG.PTT` busy detection; includes `MockJS8CallServer`. |
| `aprs` | `howlink/adapters/aprs.py` | TCP KISS (`:8001`) + AX.25 UI frames | Digipeater paths, 67-char message sanitization, position reports, ACK retry/dedup; includes `KissReflector`. |
| `sstv` | `howlink/adapters/sstv.py` | `AudioHub` (6:1 48 kHz to 8 kHz FIR decimation) or `sounddevice` | `robot8bw`, `fastbw`, and `robot36` TX/RX with progressive `sstv_scanline` SSE events and PNG artifact output. |
| `pipe` | `howlink/adapters/pipe.py` | JSON-lines over child process `stdin`/`stdout` | `shell=False`, `start_new_session=True`, 4 MiB line guard, bounded `stderr` tail, exponential-backoff restart. |

## Hardware Sharing and Raspberry Pi Deployment

When multiple adapters share one transceiver (`rig0`), `RadioManager` enforces a fixed lock order (`RadioGroup._switch_lock` -> `RadioArbiter._cond` -> `AudioHub._tx_lock` -> `RigControl._lock`) and three `AdapterOwnership` modes. Adapters marked `independent` (`lxmf`, `meshtastic`, `pipe`) do not contend for a radio; `exclusive_rig` adapters park any active adapter before activating; `audio_hub` adapters (`crowcall`, `fldigi`, `js8call`, `aprs`, `sstv`) share the 48 kHz `AudioHub` stream while `RadioArbiter` serializes TX leases. During `RadioManager.apply_preset`, HOWLINK checks busy/TX state, parks incompatible adapters, tunes frequency, mode, and passband via `RigControl`, and activates the target adapter with rollback on error.

For serial CAT and PTT control, run Hamlib `rigctld` as the single owner of the radio serial device (such as `127.0.0.1:4532`) and set `cat_backend = "rigctld"` and `ptt_mode = "rigctld"` in `[rigs.rig0]` so programs do not contend for `/dev/serial/by-id/...`. On headless Raspberry Pi OS installations, PipeWire or PulseAudio runs inside a logged-in desktop user session and can hold USB soundcards busy; point `[rigs.rig0].audio_in` and `audio_out` at direct ALSA device names (`plughw:CARD=...,DEV=0`) and add the service user to the `audio` and `dialout` groups.

Deployment files in `deploy/`:

- `deploy/howlink.toml.example` provides sample station, `rigctld`/ALSA, preset, link, and relay configuration.
- `deploy/howlink.service` defines a `systemd` unit running as `howlink` with `SupplementaryGroups=audio dialout`, `KillSignal=SIGTERM`, `TimeoutStopSec=10`, `MemoryHigh=300M`, and `MemoryMax=500M`.
- `deploy/README.md` documents Raspberry Pi Bookworm package installation, `rigctld.service` setup, WirePlumber/ALSA rules, and `systemd` verification.

## Security Model

### Network Bind and Authentication

HOWLINK binds to `127.0.0.1:8080` by default. Binding to a non-loopback address without `--auth-token` or `HOWLINK_AUTH_TOKEN` (and without `--allow-unauthenticated`) automatically generates a 128-bit token and prints it to `stderr`. `POST /api/auth/login` sets an `HttpOnly; SameSite=Strict` session cookie (`howlink_session`), and `Authorization: Bearer <token>` is accepted for API clients. Query-string `?token=` parameters are ignored.

### CSRF and Content Security Policy

Mutating requests (`POST`, `PUT`, `PATCH`, `DELETE`) require `X-Howlink-Request: 1`, reject `Sec-Fetch-Site` values other than `same-origin` or `none`, and reject mismatched `Origin` or `Referer` headers with `403`. HTML responses carry `Content-Security-Policy: default-src 'self'; script-src 'self'; style-src 'self'; img-src 'self' data: blob:; media-src 'self' blob:; connect-src 'self'; object-src 'none'; base-uri 'none'; frame-ancestors 'none'`, `X-Content-Type-Options: nosniff`, `X-Frame-Options: DENY`, and `Referrer-Policy: no-referrer`.

`GET /api/artifacts/<id>` sends `X-Content-Type-Options: nosniff` and `Content-Security-Policy: default-src 'none'; sandbox`. Passing `?inline=1` serves inline only when magic bytes verify PNG or WAV; HTML and arbitrary payloads still receive `Content-Disposition: attachment` and `application/octet-stream`.

### Sandbox and Part-97 Guardrails

`/api/sandbox/simulate` and `/api/sandbox/impair` return `403` unless the server started with `--sandbox`. Runtime API requests reject external daemon and hardware override fields (`daemon_url`, `daemon_host`, `daemon_port`, `daemon_command`, `rigctld_host`, `rigctld_port`, `serial_port`) and `allow_encrypted_to_amateur` (`400`). Those fields are only accepted in configuration files and CLI flags.

Raw encrypted payloads are hard-blocked on `amateur_part97` links. Forwarding plaintext that originated on an `encryption_active` link onto an amateur Part-97 link returns `409` unless `confirm_declassify_to_amateur=True` is explicitly provided.

## Running Tests

Run the full test suite:

```bash
uv run pytest -v
```

Run syntax and lint checks:

```bash
make lint
```
