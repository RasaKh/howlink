# HOWLINK Raspberry Pi Field Deployment Guide

This guide covers deploying HOWLINK on a headless Raspberry Pi (Raspberry Pi OS Bookworm / Debian 12 or newer) with shared Hamlib CAT control, direct ALSA audio access, and systemd supervision.

## 1. System Packages and Service Account

Install Python 3.12+, Hamlib, ALSA utilities, and `uv`:

```bash
sudo apt-get update
sudo apt-get install -y python3 python3-venv libhamlib-utils alsa-utils portaudio19-dev
curl -LsSf https://astral.sh/uv/install.sh | sh
```

Create a dedicated system user with access to audio and serial hardware:

```bash
sudo useradd --system --home-dir /opt/howlink --shell /usr/sbin/nologin howlink
sudo usermod -aG audio,dialout howlink
sudo mkdir -p /opt/howlink /etc/howlink /var/lib/howlink
sudo chown -R howlink:howlink /opt/howlink /var/lib/howlink
```

## 2. Shared CAT Control with `rigctld`

Opening a serial CAT device directly from multiple programs causes port contention and dropped PTT commands. Run `rigctld` as a single owner of the radio serial port and point `rigs.rig0` in `howlink.toml` at `127.0.0.1:4532`.

1. Find the persistent udev path for your radio or DigiRig serial adapter instead of using `/dev/ttyUSB0`:

   ```bash
   ls -l /dev/serial/by-id/
   ```

2. Look up your transceiver's Hamlib model ID:

   ```bash
   rigctl -l | grep -i "<transceiver model>"
   ```

3. Create `/etc/systemd/system/rigctld.service` (example for Hamlib model `1035` at `38400` baud):

   ```ini
   [Unit]
   Description=Hamlib rigctld CAT/PTT Daemon
   After=dev-serial-by\x2did-YOUR_DEVICE.device

   [Service]
   Type=simple
   User=howlink
   Group=dialout
   ExecStart=/usr/bin/rigctld -m 1035 -r /dev/serial/by-id/YOUR_DEVICE -s 38400 -T 127.0.0.1 -t 4532
   Restart=on-failure
   RestartSec=3

   [Install]
   WantedBy=multi-user.target
   ```

4. Enable and start `rigctld`:

   ```bash
   sudo systemctl daemon-reload
   sudo systemctl enable --now rigctld
   ```

5. In `deploy/howlink.service`, uncomment `After=rigctld.service` and `Wants=rigctld.service` so HOWLINK starts after `rigctld`.

## 3. ALSA Ownership and Headless Audio Rules

On Raspberry Pi OS Desktop, PipeWire or PulseAudio runs inside the logged-in desktop user's session and claims USB soundcards exclusively. A systemd service running as `howlink` cannot connect to another user's PipeWire socket and will fail with device-busy or permission errors.

To keep audio reliable for a headless service:

1. **Use direct ALSA devices** (`plughw:CARD=...,DEV=0` or `hw:...`) in `howlink.toml`, rather than `default` or `pulse`.
2. **Identify the card name** (card numbers change across reboots; card names do not):

   ```bash
   arecord -l
   aplay -l
   ```

3. **Verify `audio` group ownership** on `/dev/snd/*`:

   ```bash
   ls -la /dev/snd/
   ```

   Devices in `/dev/snd/` should be owned by `root:audio` with `0660` permissions. If a desktop session (`pipewire-pulse` or `wireplumber`) holds the radio USB card open, add a WirePlumber rule to ignore the radio card by `alsa.card_name` so desktop audio stays on HDMI/3.5mm while HOWLINK owns the radio interface.

4. **Grant `howlink` group access via systemd**: `deploy/howlink.service` sets `SupplementaryGroups=audio dialout` and omits `PrivateDevices=true` so `/dev/snd/*` and serial devices remain reachable.

5. **Avoid concurrent audio opens**: adapters sharing `rig0` should not transmit or hold the same `hw:` device open simultaneously unless routed through ALSA `dsnoop`/`dmix` or an external modem daemon.

## 4. Installing HOWLINK and Configuration

Clone or copy the repository into `/opt/howlink`, install dependencies, and copy the example config:

```bash
cd /opt/howlink
sudo -u howlink uv sync --extra audio --extra image
sudo cp /opt/howlink/deploy/howlink.toml.example /etc/howlink/howlink.toml
sudo chown root:howlink /etc/howlink/howlink.toml
sudo chmod 0640 /etc/howlink/howlink.toml
```

Edit `/etc/howlink/howlink.toml`:

- Set `[station].callsign` and `[station].grid`.
- Set `[rigs.rig0].audio_in` and `[rigs.rig0].audio_out` to your `plughw:CARD=...,DEV=0` strings.
- Keep `[web].host = "127.0.0.1"` unless you terminate TLS and authentication in front of it (for field access over Wi-Fi or Tailscale, use `ssh -L 8080:127.0.0.1:8080 pi@node`).
- Leave `[relay].allow_encrypted_to_amateur = false` when any target link operates on amateur radio frequencies.
- Configure any external daemon endpoints (`daemon_url`, `daemon_host`, `daemon_port`, `daemon_command`) here or via CLI flags; they cannot be modified from the web UI at runtime.

## 5. Systemd Setup and Verification

Install and start the unit from `deploy/howlink.service`:

```bash
sudo cp /opt/howlink/deploy/howlink.service /etc/systemd/system/howlink.service
sudo systemctl daemon-reload
sudo systemctl enable --now howlink
```

Check service health and logs:

```bash
sudo systemctl status howlink
sudo journalctl -u howlink -f
```

`deploy/howlink.service` configures `KillSignal=SIGTERM`, `TimeoutStopSec=10`, `MemoryHigh=300M`, and `MemoryMax=500M` so the service releases PTT and closes audio streams cleanly during shutdown or restart.
