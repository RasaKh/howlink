"""SSTV transport adapter wrapping ``howlink.sstv_dsp`` for HOWLINK."""

from __future__ import annotations

import base64
import logging
import queue
import threading
import time
from collections.abc import Sequence
from typing import Any, ClassVar, Optional

import numpy as np

from ..models import (
    AdapterCapabilities,
    Direction,
    Envelope,
    EnvelopeKind,
    EnvelopeStatus,
    RegulatoryDomain,
    SendRequest,
    SendResult,
    compute_thread_key,
    new_id,
    normalize_address,
)
from ..plugins import AdapterContext, LinkAdapter
from ..sstv_dsp import (
    MODES,
    DecodedFrame,
    DecodedScanline,
    SstvDemodulator,
    SstvModulator,
    _FONT_5X7,
    _draw_text,
    generate_test_pattern,
    get_mode_spec,
    load_and_resize,
)

logger = logging.getLogger(__name__)

SSTV_RATE = 8000
HUB_RATE = 48000


def generate_animated_fastbw_frames(
    count: int = 3, label: str = "HOWLINK"
) -> list[np.ndarray]:
    """Generate ``count`` 64x48 grayscale frames with a moving sweep bar and frame number."""
    n = int(count)
    if n < 1:
        raise ValueError(f"count must be >= 1, got {count!r}")

    spec = get_mode_spec("fastbw")
    w, h = spec.width, spec.height
    bar_w = 8
    max_bar_x = max(0, w - bar_w)
    clean_label = "".join(
        ch if ch in _FONT_5X7 else " " for ch in str(label or "HOWLINK").strip().upper()
    ).strip()[:10]

    frames: list[np.ndarray] = []
    for idx in range(n):
        img = np.full((h, w), 18, dtype=np.uint8)

        # Top registration wedge and alignment ticks.
        for step in range(8):
            x0 = (step * w) // 8
            x1 = ((step + 1) * w) // 8
            img[2:6, x0:x1] = int(round(32 + step * (223.0 / 7.0)))
        for frac in (0.0, 0.25, 0.5, 0.75, 1.0):
            cx = min(w - 1, max(0, int(round(frac * (w - 1)))))
            img[0:2, cx] = 255
            img[h - 2 : h, cx] = 255
            img[6:35, cx] = 48
        img[20, :] = 44

        # Moving bright sweep bar with trailing fade tail.
        bar_x = (max_bar_x // 2) if n == 1 else int(round(idx * max_bar_x / float(n - 1)))
        for tail_off, lum in ((4, 64), (3, 96), (2, 136), (1, 184)):
            tx = bar_x - tail_off
            if 0 <= tx < w:
                img[7:34, tx] = lum
        img[7:34, bar_x : min(w, bar_x + bar_w)] = 250
        # Moving diagonal notch inside the bar for row-by-row motion cue.
        notch_y = 9 + ((idx * 19) // max(1, n))
        img[notch_y : min(34, notch_y + 3), bar_x : min(w, bar_x + bar_w)] = 36

        # Crisp frame counter badge (F1, F2, F3, ...).
        tag = f"F{idx + 1}"
        scale = 2 if len(tag) <= 4 else 1
        tw = max(1, len(tag) * 6 * scale - scale)
        th = 7 * scale
        tx = max(2, (w - tw) // 2)
        ty = 13 if scale == 2 else 17
        bx0 = max(0, tx - 3)
        bx1 = min(w, tx + tw + 3)
        by0 = max(6, ty - 2)
        by1 = min(35, ty + th + 2)
        img[by0:by1, bx0:bx1] = 12
        img[by0, bx0:bx1] = 185
        img[by1 - 1, bx0:bx1] = 185
        img[by0:by1, bx0] = 185
        img[by0:by1, bx1 - 1] = 185
        _draw_text(img, tag, tx, ty, scale, 255)

        # Bottom label band.
        img[36:h, :] = 14
        img[36, :] = 96
        if clean_label:
            lw = max(1, len(clean_label) * 6 - 1)
            lx = max(1, (w - lw) // 2)
            _draw_text(img, clean_label, lx, 39, 1, 235)
        img[0:4, 0:2] = 255
        img[0:4, w - 2 : w] = 255
        img[h - 4 : h, 0:2] = 255
        img[h - 4 : h, w - 2 : w] = 255

        frames.append(img)

    return frames


class _Decimator6x:
    """Stateful anti-aliasing FIR low-pass + 6:1 decimator (48 kHz -> 8 kHz)."""

    def __init__(self, src_rate: int = HUB_RATE, dst_rate: int = SSTV_RATE, taps: int = 63) -> None:
        self.src_rate = int(src_rate)
        self.dst_rate = int(dst_rate)
        if self.src_rate % self.dst_rate == 0:
            self.factor = self.src_rate // self.dst_rate
        else:
            self.factor = 0
        cutoff = min(3100.0, 0.42 * self.dst_rate)
        m = np.arange(taps, dtype=np.float64) - 0.5 * (taps - 1)
        h = (2.0 * cutoff / float(self.src_rate)) * np.sinc(2.0 * cutoff * m / float(self.src_rate))
        h *= np.hamming(taps)
        h /= float(np.sum(h))
        self._kernel = h.astype(np.float32)
        self._tail = np.zeros(taps - 1, dtype=np.float32)
        self._phase = 0

    def reset(self) -> None:
        self._tail.fill(0.0)
        self._phase = 0

    def process(self, samples: np.ndarray) -> np.ndarray:
        x = np.asarray(samples, dtype=np.float32).reshape(-1)
        if len(x) == 0:
            return x
        if self.src_rate == self.dst_rate:
            return x
        if self.factor > 1:
            taps = len(self._kernel)
            padded = np.concatenate([self._tail, x])
            self._tail = padded[-(taps - 1) :].copy()
            filtered = np.convolve(padded, self._kernel, mode="valid").astype(np.float32)
            out = filtered[self._phase :: self.factor]
            rem = (len(filtered) - self._phase) % self.factor
            self._phase = 0 if rem == 0 else (self.factor - rem)
            return out.astype(np.float32)
        # Fallback rational linear resampling if non-integer ratio.
        out_len = max(1, int(round(len(x) * self.dst_rate / float(self.src_rate))))
        pos = np.linspace(0.0, float(len(x) - 1), out_len, dtype=np.float64)
        return np.interp(pos, np.arange(len(x), dtype=np.float64), x).astype(np.float32)


class SstvAdapter(LinkAdapter):
    """HOWLINK SSTV adapter (Robot 8 B/W, FASTBW, Robot 36) over AudioHub or sounddevice."""

    kind: ClassVar[str] = "sstv"
    display_name: ClassVar[str] = "SSTV (Robot8/FASTBW/Robot36)"

    def __init__(self, link_id: str, config: dict[str, Any], ctx: AdapterContext) -> None:
        super().__init__(link_id, config, ctx)
        self._callsign = normalize_address("sstv", str(config.get("callsign", "HOWL"))) or "HOWL"
        self._mode = get_mode_spec(str(config.get("mode", "robot8bw"))).name
        self._include_vis = bool(config.get("include_vis", True))
        self._radio_group = str(config.get("radio_group", "rig0"))
        self._lead_ms = int(config.get("lead_ms", 80))
        self._tail_ms = int(config.get("tail_ms", 250))
        self._tx_gain = float(config.get("tx_gain", 0.9))
        self._use_sounddevice = bool(config.get("use_sounddevice", False))
        self._input_device = config.get("input_device")
        self._output_device = config.get("output_device")

        # Optional direct audio plumbing overrides (used by tests & sandbox).
        self._explicit_hub = config.get("audio_hub")
        self._explicit_sim = config.get("sim_channel")

        self._modulator = SstvModulator(sample_rate=SSTV_RATE)
        self._demod = SstvDemodulator(
            sample_rate=SSTV_RATE,
            on_scanline=self._on_scanline,
            on_frame=self._on_frame,
        )
        self._decimator = _Decimator6x(src_rate=HUB_RATE, dst_rate=SSTV_RATE)

        self._stop_event = threading.Event()
        self._rx_thread: Optional[threading.Thread] = None
        self._audio_sub: Any = None
        self._sd_in_stream: Any = None
        self._audio_hub: Any = None
        self._sim_channel: Any = None
        self._tx_lock = threading.Lock()
        self._tx_abort = threading.Event()
        self._active_lease: Any = None
        self._tx_busy = False
        self._rx_busy = False
        self._frames_rx = 0
        self._frames_tx = 0
        self._last_snr_db: Optional[float] = None
        self._last_slant_ppm: Optional[float] = None

    def _resolve_audio(self) -> tuple[Any, Any]:
        hub = self._explicit_hub
        sim = self._explicit_sim
        if hub is None and self.ctx.radio_manager is not None:
            try:
                group = self.ctx.radio_manager.get_rig(self._radio_group)
                hub = getattr(group, "audio_hub", None)
            except Exception:
                pass
        if sim is None and hub is not None:
            sim = getattr(hub, "_sim_channel", None)
        return hub, sim

    def start(self) -> None:
        if self._rx_thread is not None and self._rx_thread.is_alive():
            return
        self._stop_event.clear()
        self._demod.reset()
        self._decimator.reset()
        self._audio_hub, self._sim_channel = self._resolve_audio()

        if self._audio_hub is not None:
            sub_id = f"sstv:{self.link_id}"
            self._audio_sub = self._audio_hub.subscribe(sub_id, maxsize=256)
            self._rx_thread = threading.Thread(
                target=self._rx_hub_loop, name=f"howlink-sstv-rx-{self.link_id}", daemon=True
            )
            self._rx_thread.start()
            self.ctx.emit_link_state("connected", mode=self._mode, detail="audio_hub")
            return

        if self._use_sounddevice:
            try:
                import sounddevice as sd  # Lazy optional import.

                self._sd_in_stream = sd.InputStream(
                    samplerate=HUB_RATE,
                    channels=1,
                    dtype="float32",
                    blocksize=HUB_RATE // 50,
                    device=self._input_device,
                )
                self._sd_in_stream.start()
                self._rx_thread = threading.Thread(
                    target=self._rx_sd_loop, name=f"howlink-sstv-sd-{self.link_id}", daemon=True
                )
                self._rx_thread.start()
                self.ctx.emit_link_state("connected", mode=self._mode, detail="sounddevice")
                return
            except Exception as exc:
                self.ctx.emit_link_state("degraded", mode=self._mode, detail=str(exc))
                return

        self.ctx.emit_link_state("connected", mode=self._mode, detail="dsp-ready (no rx hub)")

    def stop(self) -> None:
        self._stop_event.set()
        self.abort_tx()
        if self._audio_hub is not None and self._audio_sub is not None:
            try:
                self._audio_hub.unsubscribe(f"sstv:{self.link_id}")
            except Exception:
                pass
            self._audio_sub = None
        if self._sd_in_stream is not None:
            try:
                self._sd_in_stream.stop()
                self._sd_in_stream.close()
            except Exception:
                pass
            self._sd_in_stream = None
        if self._rx_thread is not None:
            self._rx_thread.join(timeout=3.0)
            self._rx_thread = None
        self._rx_busy = False
        self.ctx.emit_link_state("stopped", mode=self._mode)

    def capabilities(self) -> AdapterCapabilities:
        spec = get_mode_spec(self._mode)
        return AdapterCapabilities(
            kinds=frozenset({EnvelopeKind.IMAGE}),
            max_text_bytes=64,
            max_file_bytes=4 * 1024 * 1024,
            max_image_dims=(spec.width, spec.height),
            supports_ack=False,
            supports_store_forward=False,
            supports_broadcast=True,
            supports_direct=False,
            supports_encryption=False,
            encryption_active=False,
            regulatory_domain=RegulatoryDomain.AMATEUR_PART97,
            half_duplex_rf=True,
            radio_group=self._radio_group,
            modes=tuple(MODES.keys()),
        )

    def is_busy(self) -> bool:
        return (
            self._tx_busy
            or self._rx_busy
            or (self._demod._active is not None)
            or bool(self._demod._in_sync_run)
        )

    def set_mode(self, mode: str) -> dict[str, Any]:
        spec = get_mode_spec(mode)
        self._mode = spec.name
        self.ctx.emit_link_state("connected", mode=self._mode)
        return {
            "mode": spec.name,
            "width": spec.width,
            "height": spec.height,
            "color": spec.color,
            "vis_code": spec.vis_code,
        }

    def abort_tx(self) -> bool:
        self._tx_abort.set()
        lease = self._active_lease
        if lease is not None:
            try:
                cancelled = getattr(lease, "cancelled", None)
                if cancelled is not None:
                    cancelled.set()
            except Exception:
                pass
            return True
        return False

    def health(self) -> dict[str, Any]:
        return {
            "ok": True,
            "link_id": self.link_id,
            "kind": self.kind,
            "mode": self._mode,
            "busy": self.is_busy(),
            "frames_rx": self._frames_rx,
            "frames_tx": self._frames_tx,
            "last_snr_db": self._last_snr_db,
            "last_slant_ppm": self._last_slant_ppm,
        }

    def flush_rx(self) -> list[DecodedFrame]:
        """Flush buffered demodulator tail samples (useful after loopback bursts)."""
        return self._demod.flush()

    def _rx_hub_loop(self) -> None:
        sub = self._audio_sub
        while not self._stop_event.is_set() and sub is not None:
            try:
                block = sub.get(timeout=0.2)
            except queue.Empty:
                continue
            except Exception:
                continue
            arr = np.asarray(block, dtype=np.float32)
            if len(arr) == 0:
                continue
            src_rate = int(getattr(self._audio_hub, "sample_rate", HUB_RATE))
            if src_rate != self._decimator.src_rate:
                self._decimator = _Decimator6x(src_rate=src_rate, dst_rate=SSTV_RATE)
            audio_8k = self._decimator.process(arr)
            if len(audio_8k) > 0:
                self._demod.feed(audio_8k)
                self._rx_busy = (self._demod._active is not None) or bool(self._demod._in_sync_run)

    def _rx_sd_loop(self) -> None:
        stream = self._sd_in_stream
        while not self._stop_event.is_set() and stream is not None:
            try:
                data, _overflow = stream.read(HUB_RATE // 50)
            except Exception:
                self._stop_event.wait(0.05)
                continue
            arr = np.asarray(data, dtype=np.float32).reshape(-1)
            audio_8k = self._decimator.process(arr)
            if len(audio_8k) > 0:
                self._demod.feed(audio_8k)
                self._rx_busy = (self._demod._active is not None) or bool(self._demod._in_sync_run)

    def _on_scanline(self, sl: DecodedScanline) -> None:
        self._rx_busy = True
        self._last_snr_db = round(sl.snr_est_db, 2)
        self._last_slant_ppm = round(sl.slant_ppm, 2)
        self.ctx.emit_event(
            "sstv_scanline",
            {
                "link_id": self.link_id,
                "frame_id": sl.frame_id,
                "mode": sl.mode,
                "line": sl.line,
                "total_lines": sl.total_lines,
                "sync_locked": sl.sync_locked,
                "slant_ppm": self._last_slant_ppm,
                "snr_est_db": self._last_snr_db,
                "color": sl.pixels.ndim == 2,
                "width": int(sl.pixels.shape[0]),
                "pixels_b64": base64.b64encode(sl.pixels.tobytes()).decode("ascii"),
            },
        )

    def _on_frame(self, frame: DecodedFrame) -> None:
        self._frames_rx += 1
        self._rx_busy = False
        self._last_snr_db = round(frame.snr_est_db, 2)
        self._last_slant_ppm = round(frame.slant_ppm, 2)
        png_bytes = frame.to_png()
        filename = f"sstv_{frame.mode}_{frame.frame_id}.png"
        art = self.ctx.store_artifact(
            png_bytes,
            EnvelopeKind.IMAGE.value,
            "image/png",
            filename,
            meta={
                "mode": frame.mode,
                "width": frame.width,
                "height": frame.height,
                "color": frame.color,
                "vis_code": frame.vis_code,
                "slant_ppm": self._last_slant_ppm,
                "snr_est_db": self._last_snr_db,
                "sync_locked_lines": frame.sync_locked_lines,
                "total_lines": frame.total_lines,
            },
        )
        now = time.time()
        env = Envelope(
            id=new_id(),
            ts=now,
            direction=Direction.RX,
            contact_id=None,
            sender="SSTV",
            recipient=self._callsign,
            link_id=self.link_id,
            link_kind=self.kind,
            mode=frame.mode,
            kind=EnvelopeKind.IMAGE,
            text=f"SSTV {frame.mode} ({frame.width}x{frame.height})",
            artifact_id=art.id,
            status=EnvelopeStatus.RX,
            rf_meta={
                "snr_db": self._last_snr_db,
                "slant_ppm": self._last_slant_ppm,
                "sync_locked_lines": frame.sync_locked_lines,
                "total_lines": frame.total_lines,
                "vis_code": frame.vis_code,
            },
            thread_key=compute_thread_key(
                Direction.RX, None, "SSTV", self._callsign, self.link_id, self.kind
            ),
        )
        self.ctx.emit_rx(env)

    def _play_sounddevice_tx(self, waveform: np.ndarray, lease: Any) -> bool:
        """Play SSTV TX waveform via sounddevice at HUB_RATE with lead/tail and abort support."""
        import sounddevice as sd

        if HUB_RATE != SSTV_RATE and len(waveform) > 0:
            out_len = max(1, int(round(len(waveform) * HUB_RATE / float(SSTV_RATE))))
            pos = np.linspace(0.0, float(len(waveform) - 1), out_len, dtype=np.float64)
            tx_audio = np.interp(
                pos, np.arange(len(waveform), dtype=np.float64), waveform
            ).astype(np.float32)
        else:
            tx_audio = np.asarray(waveform, dtype=np.float32).reshape(-1)

        scaled = np.clip(tx_audio * self._tx_gain, -1.0, 1.0).astype(np.float32)
        lead_n = max(0, int(round(HUB_RATE * max(0, self._lead_ms) / 1000.0)))
        tail_n = max(0, int(round(HUB_RATE * max(0, self._tail_ms) / 1000.0)))
        full = np.concatenate(
            [
                np.zeros(lead_n, dtype=np.float32),
                scaled,
                np.zeros(tail_n, dtype=np.float32),
            ]
        )
        if self._tx_abort.is_set() or (lease is not None and lease.cancelled.is_set()):
            return True

        chunk_n = max(1, HUB_RATE // 50)
        aborted = False
        stream = sd.OutputStream(
            samplerate=HUB_RATE,
            channels=1,
            dtype="float32",
            blocksize=chunk_n,
            device=self._output_device,
        )
        stream.start()
        try:
            for off in range(0, len(full), chunk_n):
                if self._tx_abort.is_set() or (lease is not None and lease.cancelled.is_set()):
                    aborted = True
                    try:
                        stream.abort()
                    except Exception:
                        stream.stop()
                    break
                chunk = full[off : off + chunk_n].reshape(-1, 1)
                stream.write(chunk)
        finally:
            if not aborted:
                try:
                    stream.stop()
                except Exception:
                    pass
            try:
                stream.close()
            except Exception:
                pass
        return aborted

    def send(self, req: SendRequest) -> SendResult:
        mode = get_mode_spec(req.mode or self._mode).name
        spec = get_mode_spec(mode)
        include_vis = bool(req.meta.get("include_vis", self._include_vis))

        try:
            if req.payload:
                img = load_and_resize(req.payload, spec.width, spec.height, color=spec.color)
            else:
                label = (req.text or self._callsign).strip() or "HOWLINK"
                img = generate_test_pattern(spec.width, spec.height, color=spec.color, label=label)
            waveform = self._modulator.encode_frame(img, mode=mode, include_vis=include_vis)
        except Exception as exc:
            return SendResult(ok=False, status=EnvelopeStatus.FAILED, error=str(exc))

        dur_s = len(waveform) / float(SSTV_RATE)
        hub, sim = self._resolve_audio()
        if hub is None and sim is None and not self._use_sounddevice:
            return SendResult(
                ok=False,
                status=EnvelopeStatus.FAILED,
                error="no audio hub, sim channel, or sounddevice output configured",
            )

        with self._tx_lock:
            self._tx_abort.clear()
            lease: Any = None
            aborted = False
            try:
                if self.ctx.radio_manager is not None:
                    try:
                        lease = self.ctx.radio_manager.acquire_tx(
                            self._radio_group,
                            f"sstv:{self.link_id}",
                            tot_s=max(30.0, dur_s + 15.0),
                        )
                    except KeyError:
                        lease = None
                    except Exception as exc:
                        return SendResult(ok=False, status=EnvelopeStatus.FAILED, error=str(exc))

                self._active_lease = lease
                if lease is not None and self._tx_abort.is_set():
                    try:
                        cancelled = getattr(lease, "cancelled", None)
                        if cancelled is not None:
                            cancelled.set()
                    except Exception:
                        pass
                self._tx_busy = True

                if hub is not None and lease is not None:
                    res = hub.play_tx(
                        waveform,
                        SSTV_RATE,
                        lease,
                        lead_ms=self._lead_ms,
                        tail_ms=self._tail_ms,
                        tx_gain=self._tx_gain,
                    )
                    aborted = bool(res.get("aborted", False))
                elif sim is not None:
                    # Direct SimAudioChannel fallback when no RadioManager lease or AudioHub exists.
                    pad_lead = np.zeros(
                        max(0, int(round(SSTV_RATE * max(0, self._lead_ms) / 1000.0))),
                        dtype=np.float32,
                    )
                    pad_tail = np.zeros(
                        max(0, int(round(SSTV_RATE * max(0, self._tail_ms) / 1000.0))),
                        dtype=np.float32,
                    )
                    full = np.concatenate([pad_lead, waveform * self._tx_gain, pad_tail])
                    if self._tx_abort.is_set() or (lease is not None and lease.cancelled.is_set()):
                        aborted = True
                    else:
                        sim.transmit(full, SSTV_RATE, pace=False)
                        sim.end_tx()
                        sim.flush()
                elif hub is not None:
                    # AudioHub present without RadioManager: create minimal dummy-lease stub.
                    class _StubLease:
                        cancelled = self._tx_abort
                        abort_reason: Optional[str] = "aborted"

                    res = hub.play_tx(
                        waveform,
                        SSTV_RATE,
                        _StubLease(),  # type: ignore[arg-type]
                        lead_ms=self._lead_ms,
                        tail_ms=self._tail_ms,
                        tx_gain=self._tx_gain,
                    )
                    aborted = bool(res.get("aborted", False))
                elif self._use_sounddevice:
                    aborted = self._play_sounddevice_tx(waveform, lease)

                if aborted:
                    return SendResult(
                        ok=False,
                        status=EnvelopeStatus.ABORTED,
                        error="SSTV transmission aborted",
                    )
                self._frames_tx += 1
                return SendResult(
                    ok=True,
                    transport_id=new_id(),
                    status=EnvelopeStatus.SENT,
                    rf_meta={
                        "mode": mode,
                        "width": spec.width,
                        "height": spec.height,
                        "duration_s": round(dur_s, 3),
                        "vis_code": spec.vis_code if include_vis else None,
                    },
                )
            except Exception as exc:
                return SendResult(ok=False, status=EnvelopeStatus.FAILED, error=str(exc))
            finally:
                self._active_lease = None
                self._tx_busy = False
                if lease is not None:
                    try:
                        lease.release()
                    except Exception:
                        pass

    def send_fastbw_sequence(
        self,
        frames: Sequence[bytes | np.ndarray],
        *,
        recipient: str = "CQ",
        max_tx_s: float = 60.0,
    ) -> SendResult:
        """Stream multiple back-to-back phase-continuous FASTBW frames under one RadioLease."""
        frame_list = list(frames)
        if not frame_list:
            return SendResult(
                ok=False,
                status=EnvelopeStatus.FAILED,
                error="no frames provided",
            )
        eff_max_tx_s = float(max_tx_s)
        if eff_max_tx_s <= 0.0:
            return SendResult(
                ok=False,
                status=EnvelopeStatus.FAILED,
                error=f"max_tx_s must be positive, got {max_tx_s!r}",
            )

        spec = get_mode_spec("fastbw")
        norm_recip = normalize_address("sstv", recipient) or "CQ"
        mod = SstvModulator(sample_rate=SSTV_RATE, amplitude=self._modulator.amplitude)
        segments: list[np.ndarray] = []
        try:
            for item in frame_list:
                img = load_and_resize(item, spec.width, spec.height, color=False)
                # Zero VIS, 30 ms v-sync, continuous carrier phase and fractional clock.
                segments.append(mod.encode_frame(img, mode="fastbw", include_vis=False))
            waveform = np.concatenate(segments).astype(np.float32) if len(segments) > 1 else segments[0].astype(np.float32)
        except Exception as exc:
            return SendResult(ok=False, status=EnvelopeStatus.FAILED, error=str(exc))

        dur_s = len(waveform) / float(SSTV_RATE)
        if dur_s > eff_max_tx_s:
            return SendResult(
                ok=False,
                status=EnvelopeStatus.FAILED,
                error=f"sequence duration {dur_s:.2f}s exceeds max_tx_s={eff_max_tx_s:.2f}s",
            )

        hub, sim = self._resolve_audio()
        if hub is None and sim is None and not self._use_sounddevice:
            return SendResult(
                ok=False,
                status=EnvelopeStatus.FAILED,
                error="no audio hub, sim channel, or sounddevice output configured",
            )

        with self._tx_lock:
            self._tx_abort.clear()
            lease: Any = None
            aborted = False
            try:
                if self.ctx.radio_manager is not None:
                    try:
                        lease = self.ctx.radio_manager.acquire_tx(
                            self._radio_group,
                            f"sstv:{self.link_id}",
                            tot_s=eff_max_tx_s,
                        )
                    except KeyError:
                        lease = None
                    except Exception as exc:
                        return SendResult(ok=False, status=EnvelopeStatus.FAILED, error=str(exc))

                self._active_lease = lease
                if lease is not None and self._tx_abort.is_set():
                    try:
                        cancelled = getattr(lease, "cancelled", None)
                        if cancelled is not None:
                            cancelled.set()
                    except Exception:
                        pass
                self._tx_busy = True

                if hub is not None and lease is not None:
                    res = hub.play_tx(
                        waveform,
                        SSTV_RATE,
                        lease,
                        lead_ms=self._lead_ms,
                        tail_ms=self._tail_ms,
                        tx_gain=self._tx_gain,
                    )
                    aborted = bool(res.get("aborted", False))
                elif sim is not None:
                    pad_lead = np.zeros(
                        max(0, int(round(SSTV_RATE * max(0, self._lead_ms) / 1000.0))),
                        dtype=np.float32,
                    )
                    pad_tail = np.zeros(
                        max(0, int(round(SSTV_RATE * max(0, self._tail_ms) / 1000.0))),
                        dtype=np.float32,
                    )
                    full = np.concatenate([pad_lead, waveform * self._tx_gain, pad_tail])
                    chunk_n = max(1, SSTV_RATE // 50)
                    for off in range(0, len(full), chunk_n):
                        if self._tx_abort.is_set() or (
                            lease is not None and lease.cancelled.is_set()
                        ):
                            aborted = True
                            break
                        sim.transmit(full[off : off + chunk_n], SSTV_RATE, pace=False)
                    sim.end_tx()
                    if not aborted:
                        sim.flush()
                elif hub is not None:
                    class _StubLease:
                        cancelled = self._tx_abort
                        abort_reason: Optional[str] = "aborted"

                    res = hub.play_tx(
                        waveform,
                        SSTV_RATE,
                        _StubLease(),  # type: ignore[arg-type]
                        lead_ms=self._lead_ms,
                        tail_ms=self._tail_ms,
                        tx_gain=self._tx_gain,
                    )
                    aborted = bool(res.get("aborted", False))
                elif self._use_sounddevice:
                    aborted = self._play_sounddevice_tx(waveform, lease)

                if aborted:
                    return SendResult(
                        ok=False,
                        status=EnvelopeStatus.ABORTED,
                        error="SSTV fastbw sequence aborted",
                    )
                self._frames_tx += len(frame_list)
                return SendResult(
                    ok=True,
                    transport_id=new_id(),
                    status=EnvelopeStatus.SENT,
                    rf_meta={
                        "mode": "fastbw",
                        "recipient": norm_recip,
                        "frames": len(frame_list),
                        "width": spec.width,
                        "height": spec.height,
                        "duration_s": round(dur_s, 3),
                        "vis_code": None,
                        "max_tx_s": eff_max_tx_s,
                    },
                )
            except Exception as exc:
                return SendResult(ok=False, status=EnvelopeStatus.FAILED, error=str(exc))
            finally:
                self._active_lease = None
                self._tx_busy = False
                if lease is not None:
                    try:
                        lease.release()
                    except Exception:
                        pass
