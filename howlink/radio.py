"""Radio arbitration, audio fan-out hub, channel simulator, and rig manager.

Lock hierarchy (always acquired strictly in this order):
    RadioGroup._switch_lock
        -> RadioArbiter._cond
            -> AudioHub._tx_lock
                -> RigControl._lock

Leaf locks (AudioHub._sub_lock, AudioHub._spec_lock,
RadioManager._registry_lock, SimAudioChannel._lock) never acquire any
higher-level lock.
"""

from __future__ import annotations

from array import array
import base64
from collections import deque
from dataclasses import dataclass, field
from enum import Enum, IntEnum
import heapq
import inspect
import logging
import math
import queue
import random
import threading
import time
from typing import Any, Callable, Iterable
import uuid

from howlink.models import RigProfile, RigState
from howlink.rigctl import MockRigControl, RigControl, RigError, db_to_s_meter

log = logging.getLogger(__name__)

CANONICAL_RATE = 48000
FRAME_MS = 20
FRAME_SAMPLES = CANONICAL_RATE * FRAME_MS // 1000  # 960 samples


class AdapterOwnership(str, Enum):
    """How a modem or service adapter shares a rig group."""

    INDEPENDENT = "independent"
    EXCLUSIVE_RIG = "exclusive_rig"
    AUDIO_HUB = "audio_hub"


class SlotState(str, Enum):
    """Lifecycle state of a rig group's adapter slot."""

    IDLE = "idle"
    ACTIVATING = "activating"
    ACTIVE = "active"
    PARKING = "parking"
    FAULT = "fault"


class ParkStrategy(str, Enum):
    """Mechanism used to release a rig when parking an adapter."""

    IN_PROCESS_CLOSE = "in_process_close"
    MANAGED_SUBPROCESS = "managed_subprocess"
    RPC_SUSPEND = "rpc_suspend"


class TxPriority(IntEnum):
    """Transmission arbitration priority levels."""

    BEACON = 20
    CONTROL = 50
    INTERACTIVE = 70
    EMERGENCY = 100


class RadioError(RuntimeError):
    """Base error for radio arbitration and switching operations."""


class ChannelBusyError(RadioError):
    """Raised when the channel or TX arbiter is busy."""


class BeaconSuppressedError(ChannelBusyError):
    """Raised when a beacon TX is suppressed by active QSO or holdoff."""


class TotCooldownError(RadioError):
    """Raised when TX is blocked by post-TOT cooldown."""


class LeaseAbortedError(RadioError):
    """Raised when operating on an aborted or expired TX lease."""


# ---------------------------------------------------------------------------
# Audio helpers (pure stdlib float32 mono via array('f'), duck-types numpy)
# ---------------------------------------------------------------------------


def _to_float32_mono(samples: Any) -> array:
    """Convert float32 PCM buffers, numpy arrays, arrays, or sequences to array('f')."""
    if isinstance(samples, array) and samples.typecode == "f":
        out = array("f")
        out.extend(samples)
        return out
    if isinstance(samples, (bytes, bytearray, memoryview)):
        mv = memoryview(samples)
        if mv.format == "f" and mv.ndim == 1:
            out = array("f")
            out.frombytes(mv.tobytes())
            return out
        raw = mv.tobytes()
        if len(raw) % 4 != 0:
            raise ValueError(
                f"Raw float32 byte buffer length must be a multiple of 4, got {len(raw)}"
            )
        out = array("f")
        out.frombytes(raw)
        return out
    # Duck-type numpy.ndarray without importing numpy.
    if hasattr(samples, "dtype") and hasattr(samples, "ndim") and hasattr(samples, "tobytes"):
        arr = samples
        if getattr(arr, "ndim", 1) == 2:
            # Average channels to mono.
            if hasattr(arr, "mean"):
                arr = arr.mean(axis=1)
            else:
                arr = arr.reshape(-1)
        elif getattr(arr, "ndim", 1) > 2:
            arr = arr.reshape(-1)
        if hasattr(arr, "astype"):
            arr = arr.astype("float32", copy=False)
        out = array("f")
        out.frombytes(arr.tobytes())
        return out
    return array("f", (float(x) for x in samples))


def _resample_float32(samples: array, src_rate: int, dst_rate: int) -> array:
    """Resample mono float32 audio between sample rates using linear interpolation."""
    if src_rate <= 0 or dst_rate <= 0:
        raise ValueError(f"Sample rates must be positive: {src_rate} -> {dst_rate}")
    n_in = len(samples)
    if n_in == 0 or src_rate == dst_rate:
        out = array("f")
        out.extend(samples)
        return out
    ratio = src_rate / dst_rate
    n_out = max(1, int(round(n_in * dst_rate / src_rate)))
    out = array("f", [0.0]) * n_out
    if ratio <= 1.0:
        # Upsampling or mild rate change: linear interpolation.
        last_idx = n_in - 1
        for i in range(n_out):
            pos = i * ratio
            idx = int(pos)
            if idx >= last_idx:
                out[i] = samples[last_idx]
            else:
                frac = pos - idx
                s0 = samples[idx]
                out[i] = s0 + (samples[idx + 1] - s0) * frac
    else:
        # Downsampling: box-average across each source span to reduce aliasing.
        for i in range(n_out):
            start = i * ratio
            end = min(float(n_in), start + ratio)
            i0 = int(start)
            i1 = min(n_in, max(i0 + 1, int(math.ceil(end))))
            acc = 0.0
            wsum = 0.0
            for j in range(i0, i1):
                w = min(float(j + 1), end) - max(float(j), start)
                if w > 0.0:
                    acc += samples[j] * w
                    wsum += w
            out[i] = acc / wsum if wsum > 0.0 else samples[min(i0, n_in - 1)]
    return out


def _rms(samples: array) -> float:
    n = len(samples)
    if n == 0:
        return 0.0
    total = 0.0
    for s in samples:
        total += s * s
    return math.sqrt(total / n)


def _zeros(count: int) -> array:
    return array("f", [0.0]) * max(0, count)


def _soft_clip_gain(samples: array, gain: float) -> array:
    out = array("f", [0.0]) * len(samples)
    for i, s in enumerate(samples):
        out[i] = math.tanh(s * gain)
    return out


_NP_UNSET = object()
_NP_MOD: Any = _NP_UNSET
_SPECTRUM_BINS = 64
_SPECTRUM_FFT_N = 512
_SPECTRUM_FLOOR_DB = -80.0


def _get_numpy() -> Any:
    global _NP_MOD
    if _NP_MOD is _NP_UNSET:
        try:
            import numpy as np  # Lazy import so radio.py stays importable without numpy.

            _NP_MOD = np
        except ImportError:
            _NP_MOD = None
    return _NP_MOD


def _mag_to_u8(mag: float) -> int:
    db = 20.0 * math.log10(max(mag, 1e-6))
    clamped = max(_SPECTRUM_FLOOR_DB, min(0.0, db))
    return max(0, min(255, int(round((clamped - _SPECTRUM_FLOOR_DB) * (255.0 / -_SPECTRUM_FLOOR_DB)))))


def _parabolic_peak_hz(
    mags: list[float] | Any,
    k: int,
    bin_hz: float,
    lo: float,
    hi: float,
    clamp_to_band: bool,
) -> float:
    peak_k = float(k)
    n_bins = len(mags)
    if 0 < k < n_bins - 1:
        m_prev = float(mags[k - 1])
        m_cur = float(mags[k])
        m_next = float(mags[k + 1])
        denom = m_prev - 2.0 * m_cur + m_next
        if abs(denom) > 1e-12:
            delta = max(-0.5, min(0.5, 0.5 * (m_prev - m_next) / denom))
            peak_k += delta
    hz = peak_k * bin_hz
    if clamp_to_band:
        hz = max(lo, min(hi, hz))
    return round(hz, 1)


def _compute_spectrum_64_numpy(
    np: Any,
    mono: array,
    sr: float,
    factor: int,
    lo: float,
    hi: float,
) -> dict[str, Any]:
    x = np.frombuffer(mono, dtype=np.float32)
    rms = float(np.sqrt(np.mean(x.astype(np.float64) ** 2)))
    rms_db = max(_SPECTRUM_FLOOR_DB, min(0.0, 20.0 * math.log10(max(rms, 1e-6))))

    if factor > 1 and len(x) >= factor:
        usable = (len(x) // factor) * factor
        dec = x[len(x) - usable :].reshape(-1, factor).mean(axis=1, dtype=np.float64)
        eff_sr = sr / factor
    else:
        dec = x.astype(np.float64, copy=False)
        eff_sr = sr

    n = min(len(dec), _SPECTRUM_FFT_N)
    if n < 2:
        return {
            "bins_b64": base64.b64encode(bytes(_SPECTRUM_BINS)).decode("ascii"),
            "rms_db": round(rms_db, 2),
            "peak_hz": 0.0,
            "min_hz": lo,
            "max_hz": hi,
        }

    seg = dec[-n:]
    win = np.hanning(n)
    w_sum = float(np.sum(win))
    mag = np.abs(np.fft.rfft(seg * win))
    if w_sum > 1e-12:
        scale = np.full(mag.shape, 2.0 / w_sum, dtype=np.float64)
        scale[0] = 1.0 / w_sum
        if n % 2 == 0 and len(scale) > 1:
            scale[-1] = 1.0 / w_sum
        mag = mag * scale

    bin_hz = eff_sr / n
    freqs = np.fft.rfftfreq(n, d=1.0 / eff_sr)
    edges = np.linspace(lo, hi, _SPECTRUM_BINS + 1)
    nyq = eff_sr * 0.5
    bins_u8 = bytearray(_SPECTRUM_BINS)
    for i in range(_SPECTRUM_BINS):
        f0 = float(edges[i])
        f1 = float(edges[i + 1])
        if f0 >= nyq:
            m = 0.0
        else:
            mask = (freqs >= f0) & (freqs < f1 if i < _SPECTRUM_BINS - 1 else freqs <= f1)
            if np.any(mask):
                m = float(np.max(mag[mask]))
            else:
                m = float(np.interp(0.5 * (f0 + f1), freqs, mag, left=0.0, right=0.0))
        bins_u8[i] = _mag_to_u8(m)

    in_band = np.where((freqs >= lo) & (freqs <= hi))[0]
    in_band_found = len(in_band) > 0
    if not in_band_found:
        in_band = np.arange(1, len(mag)) if len(mag) > 1 else np.arange(len(mag))
    peak_hz = 0.0
    if len(in_band) > 0:
        k = int(in_band[int(np.argmax(mag[in_band]))])
        if float(mag[k]) > 1e-6:
            peak_hz = _parabolic_peak_hz(mag, k, bin_hz, lo, hi, clamp_to_band=in_band_found)

    return {
        "bins_b64": base64.b64encode(bytes(bins_u8)).decode("ascii"),
        "rms_db": round(rms_db, 2),
        "peak_hz": peak_hz,
        "min_hz": lo,
        "max_hz": hi,
    }


def _compute_spectrum_64_python(
    mono: array,
    sr: float,
    factor: int,
    lo: float,
    hi: float,
) -> dict[str, Any]:
    rms = _rms(mono)
    rms_db = max(_SPECTRUM_FLOOR_DB, min(0.0, 20.0 * math.log10(max(rms, 1e-6))))

    n_in = len(mono)
    if factor > 1 and n_in >= factor:
        usable = (n_in // factor) * factor
        start = n_in - usable
        n_dec = usable // factor
        dec = [
            sum(mono[start + i * factor : start + (i + 1) * factor]) / factor
            for i in range(n_dec)
        ]
        eff_sr = sr / factor
    else:
        dec = list(mono)
        eff_sr = sr

    n = min(len(dec), _SPECTRUM_FFT_N)
    if n < 2:
        return {
            "bins_b64": base64.b64encode(bytes(_SPECTRUM_BINS)).decode("ascii"),
            "rms_db": round(rms_db, 2),
            "peak_hz": 0.0,
            "min_hz": lo,
            "max_hz": hi,
        }

    seg = dec[-n:]
    win = [0.5 - 0.5 * math.cos(2.0 * math.pi * j / (n - 1)) for j in range(n)]
    w_sum = sum(win)
    w_seg = [seg[j] * win[j] for j in range(n)]
    n_rfft = n // 2 + 1
    bin_hz = eff_sr / n
    two_pi_over_n = 2.0 * math.pi / n

    k_lo = max(0, int(math.floor(lo / bin_hz)) - 2)
    k_hi = min(n_rfft - 1, int(math.ceil(hi / bin_hz)) + 2)
    has_band_bins = k_lo <= k_hi and lo <= eff_sr * 0.5
    if not has_band_bins:
        k_lo = 1 if n_rfft > 1 else 0
        k_hi = n_rfft - 1

    mag = [0.0] * n_rfft
    for k in range(k_lo, k_hi + 1):
        angle_step = two_pi_over_n * k
        re = 0.0
        im = 0.0
        for j in range(n):
            ang = angle_step * j
            s = w_seg[j]
            re += s * math.cos(ang)
            im -= s * math.sin(ang)
        raw_mag = math.hypot(re, im)
        if w_sum > 1e-12:
            if k == 0 or (n % 2 == 0 and k == n_rfft - 1):
                raw_mag /= w_sum
            else:
                raw_mag *= 2.0 / w_sum
        mag[k] = raw_mag

    nyq = eff_sr * 0.5
    step = (hi - lo) / _SPECTRUM_BINS
    bins_u8 = bytearray(_SPECTRUM_BINS)
    for i in range(_SPECTRUM_BINS):
        f0 = lo + step * i
        f1 = lo + step * (i + 1)
        if f0 >= nyq:
            m = 0.0
        else:
            b0 = max(0, int(math.ceil(f0 / bin_hz)))
            if i < _SPECTRUM_BINS - 1:
                b1 = min(n_rfft - 1, int(math.ceil(f1 / bin_hz)) - 1)
            else:
                b1 = min(n_rfft - 1, int(math.floor(f1 / bin_hz)))
            if b0 <= b1:
                m = max(mag[b0 : b1 + 1])
            else:
                fc = 0.5 * (f0 + f1)
                pos = fc / bin_hz
                if pos < 0.0 or pos > n_rfft - 1:
                    m = 0.0
                else:
                    idx0 = int(pos)
                    frac = pos - idx0
                    if idx0 >= n_rfft - 1:
                        m = mag[n_rfft - 1]
                    else:
                        m = mag[idx0] * (1.0 - frac) + mag[idx0 + 1] * frac
        bins_u8[i] = _mag_to_u8(m)

    in_band_indices = [k for k in range(n_rfft) if lo <= k * bin_hz <= hi]
    in_band_found = bool(in_band_indices)
    if not in_band_found:
        in_band_indices = list(range(1, n_rfft)) if n_rfft > 1 else list(range(n_rfft))
    peak_hz = 0.0
    if in_band_indices:
        k_peak = max(in_band_indices, key=lambda idx: mag[idx])
        if mag[k_peak] > 1e-6:
            peak_hz = _parabolic_peak_hz(mag, k_peak, bin_hz, lo, hi, clamp_to_band=in_band_found)

    return {
        "bins_b64": base64.b64encode(bytes(bins_u8)).decode("ascii"),
        "rms_db": round(rms_db, 2),
        "peak_hz": peak_hz,
        "min_hz": lo,
        "max_hz": hi,
    }


def compute_spectrum_64(
    samples: Any,
    sample_rate: int | float = CANONICAL_RATE,
    min_hz: float = 300.0,
    max_hz: float = 3000.0,
) -> dict[str, Any]:
    """Compute a 64-bin uint8 dBFS (-80..0 dB) spectrum over [min_hz, max_hz]."""
    sr = float(sample_rate)
    lo = float(min_hz)
    hi = float(max_hz)
    if sr <= 0.0:
        raise ValueError(f"sample_rate must be positive, got {sample_rate!r}")
    if hi <= lo:
        raise ValueError(f"max_hz ({max_hz}) must be greater than min_hz ({min_hz})")

    mono = _to_float32_mono(samples)
    if len(mono) < 2:
        return {
            "bins_b64": base64.b64encode(bytes(_SPECTRUM_BINS)).decode("ascii"),
            "rms_db": _SPECTRUM_FLOOR_DB,
            "peak_hz": 0.0,
            "min_hz": lo,
            "max_hz": hi,
        }

    factor = max(1, int(round(sr / 8000.0))) if sr >= 48000.0 else 1
    np = _get_numpy()
    if np is not None:
        return _compute_spectrum_64_numpy(np, mono, sr, factor, lo, hi)
    return _compute_spectrum_64_python(mono, sr, factor, lo, hi)


class _Biquad:
    """Direct Form II Transposed biquad filter (RBJ Audio EQ Cookbook)."""

    __slots__ = ("b0", "b1", "b2", "a1", "a2", "z1", "z2")

    def __init__(self, b0: float, b1: float, b2: float, a0: float, a1: float, a2: float) -> None:
        inv = 1.0 / a0
        self.b0 = b0 * inv
        self.b1 = b1 * inv
        self.b2 = b2 * inv
        self.a1 = a1 * inv
        self.a2 = a2 * inv
        self.z1 = 0.0
        self.z2 = 0.0

    @classmethod
    def butterworth_hpf(cls, sample_rate: int, cutoff_hz: float) -> _Biquad:
        w0 = 2.0 * math.pi * cutoff_hz / sample_rate
        cos_w0 = math.cos(w0)
        alpha = math.sin(w0) / math.sqrt(2.0)
        return cls(
            (1.0 + cos_w0) * 0.5,
            -(1.0 + cos_w0),
            (1.0 + cos_w0) * 0.5,
            1.0 + alpha,
            -2.0 * cos_w0,
            1.0 - alpha,
        )

    @classmethod
    def butterworth_lpf(cls, sample_rate: int, cutoff_hz: float) -> _Biquad:
        w0 = 2.0 * math.pi * cutoff_hz / sample_rate
        cos_w0 = math.cos(w0)
        alpha = math.sin(w0) / math.sqrt(2.0)
        return cls(
            (1.0 - cos_w0) * 0.5,
            1.0 - cos_w0,
            (1.0 - cos_w0) * 0.5,
            1.0 + alpha,
            -2.0 * cos_w0,
            1.0 - alpha,
        )

    def process_sample(self, x: float) -> float:
        y = self.b0 * x + self.z1
        self.z1 = self.b1 * x - self.a1 * y + self.z2
        self.z2 = self.b2 * x - self.a2 * y
        return y


# ---------------------------------------------------------------------------
# RadioLease & RadioArbiter
# ---------------------------------------------------------------------------


class RadioLease:
    """Context-managed TX lease issued by RadioArbiter."""

    def __init__(
        self,
        *,
        lease_id: str,
        rig_group: str,
        owner_id: str,
        priority: int,
        tot_s: float,
        acquired_at: float,
        expires_at: float,
        generation: int,
        arbiter: RadioArbiter,
        cancelled: threading.Event | None = None,
        is_reentrant: bool = False,
    ) -> None:
        self.lease_id = lease_id
        self.rig_group = rig_group
        self.owner_id = owner_id
        self.priority = int(priority)
        self.tot_s = float(tot_s)
        self.acquired_at = acquired_at
        self.expires_at = expires_at
        self.cancelled = cancelled if cancelled is not None else threading.Event()
        self.abort_reason: str | None = None
        self._generation = generation
        self._arbiter = arbiter
        self._is_reentrant = is_reentrant
        self._released = False
        self._cb_lock = threading.Lock()
        self._callbacks: list[Callable[[str], Any]] = []
        self._callbacks_fired = False

    def on_abort(self, cb: Callable[[str], Any]) -> None:
        """Register a callback invoked as ``cb(reason)`` when the lease is aborted."""
        fire_now: str | None = None
        with self._cb_lock:
            if self._callbacks_fired:
                fire_now = self.abort_reason or "aborted"
            else:
                self._callbacks.append(cb)
        if fire_now is not None:
            _invoke_abort_callbacks([cb], fire_now)

    def _mark_aborted_collect(self, reason: str) -> list[Callable[[str], Any]]:
        with self._cb_lock:
            if self.abort_reason is None:
                self.abort_reason = reason
            self.cancelled.set()
            if self._callbacks_fired:
                return []
            self._callbacks_fired = True
            cbs = list(self._callbacks)
            self._callbacks.clear()
            return cbs

    def remaining_s(self) -> float:
        if not math.isfinite(self.expires_at):
            return float("inf")
        return max(0.0, self.expires_at - time.monotonic())

    def release(self) -> None:
        self._arbiter.release(self)

    def __enter__(self) -> RadioLease:
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> bool:
        self.release()
        return False


def _invoke_abort_callbacks(callbacks: list[Callable[[str], Any]], reason: str) -> None:
    for cb in callbacks:
        try:
            cb(reason)
        except Exception:
            log.exception("Lease abort callback failed (reason=%s)", reason)


class RadioArbiter:
    """Priority PTT/TX arbiter for a single rig group."""

    def __init__(
        self,
        rig_group: str,
        rig: RigControl,
        *,
        default_tot_s: float = 180.0,
        tot_cooldown_s: float = 10.0,
        beacon_holdoff_s: float = 30.0,
        csma_retries: int = 3,
        csma_backoff_s: float = 0.25,
        csma_max_backoff_s: float = 2.0,
        is_busy_fn: Callable[[], bool] | None = None,
        is_qso_active_fn: Callable[[], bool] | None = None,
        on_lease_event: Callable[[dict[str, Any]], Any] | None = None,
    ) -> None:
        self.rig_group = rig_group
        self.rig = rig
        self.default_tot_s = float(default_tot_s)
        self.tot_cooldown_s = float(tot_cooldown_s)
        self.beacon_holdoff_s = float(beacon_holdoff_s)
        self.csma_retries = max(0, int(csma_retries))
        self.csma_backoff_s = max(0.0, float(csma_backoff_s))
        self.csma_max_backoff_s = max(0.0, float(csma_max_backoff_s))
        self._on_lease_event = on_lease_event

        self._cond = threading.Condition(threading.RLock())
        self._active_lease: RadioLease | None = None
        self._active_thread_id: int | None = None
        self._reentry_depth: int = 0
        self._acquiring: bool = False
        self._generation: int = 0
        self._tot_timer: threading.Timer | None = None
        self._tot_cooldown_until: float = 0.0
        self._last_non_beacon_end: float = -math.inf
        self._qso_active_flag: bool = False
        self._waiters: list[tuple[int, int, int]] = []
        self._waiter_seq: int = 0
        self._busy_checks: dict[str, Callable[[], bool]] = {}
        self._qso_checks: dict[str, Callable[[], bool]] = {}
        self._closed: bool = False

        if is_busy_fn is not None:
            self._busy_checks["default"] = is_busy_fn
        if is_qso_active_fn is not None:
            self._qso_checks["default"] = is_qso_active_fn

    def add_busy_check(self, name: str, fn: Callable[[], bool]) -> None:
        with self._cond:
            self._busy_checks[name] = fn

    def remove_busy_check(self, name: str) -> None:
        with self._cond:
            self._busy_checks.pop(name, None)

    def add_qso_check(self, name: str, fn: Callable[[], bool]) -> None:
        with self._cond:
            self._qso_checks[name] = fn

    def remove_qso_check(self, name: str) -> None:
        with self._cond:
            self._qso_checks.pop(name, None)

    def set_qso_active(self, active: bool) -> None:
        with self._cond:
            self._qso_active_flag = bool(active)
            if not active:
                self._last_non_beacon_end = time.monotonic()

    def is_busy(self) -> bool:
        with self._cond:
            checks = list(self._busy_checks.values())
        for fn in checks:
            try:
                if fn():
                    return True
            except Exception as exc:
                log.warning(
                    "External busy check failed on %s (%s); treating channel as busy",
                    self.rig_group,
                    exc,
                )
                return True
        return False

    def _eval_qso_checks(self) -> bool:
        with self._cond:
            checks = list(self._qso_checks.values())
        for fn in checks:
            try:
                if fn():
                    return True
            except Exception as exc:
                log.warning(
                    "External QSO check failed on %s (%s); suppressing beacon",
                    self.rig_group,
                    exc,
                )
                return True
        return False

    def _is_qso_active_locked(self) -> bool:
        if self._qso_active_flag:
            return True
        if self._active_lease is not None and self._active_lease.priority > TxPriority.BEACON:
            return True
        if (
            self.beacon_holdoff_s > 0.0
            and (time.monotonic() - self._last_non_beacon_end) < self.beacon_holdoff_s
        ):
            return True
        return False

    def _check_beacon_allowed_locked(self, priority: int) -> None:
        if priority <= TxPriority.BEACON and self._is_qso_active_locked():
            raise BeaconSuppressedError(
                f"Beacon suppressed on {self.rig_group} due to active QSO or holdoff"
            )

    def _check_cooldown_locked(self, priority: int) -> None:
        if priority >= TxPriority.EMERGENCY:
            return
        rem = self._tot_cooldown_until - time.monotonic()
        if rem > 0.0:
            raise TotCooldownError(
                f"TOT cooldown active on {self.rig_group} ({rem:.2f}s remaining)"
            )

    def _cancel_timer_locked(self) -> None:
        timer = self._tot_timer
        self._tot_timer = None
        if timer is not None:
            timer.cancel()

    def _safe_unkey_locked(self) -> None:
        try:
            self.rig.set_ptt(False)
        except Exception as exc:
            log.error("Failed to unkey rig %s: %s", self.rig_group, exc)

    def _emit_event(self, event: str, lease: RadioLease | None, **extra: Any) -> None:
        if self._on_lease_event is None:
            return
        payload: dict[str, Any] = {
            "event": event,
            "rig_group": self.rig_group,
            "ts": time.time(),
        }
        if lease is not None:
            payload.update(
                {
                    "lease_id": lease.lease_id,
                    "owner_id": lease.owner_id,
                    "priority": lease.priority,
                    "abort_reason": lease.abort_reason,
                }
            )
        payload.update(extra)
        try:
            self._on_lease_event(payload)
        except Exception:
            log.exception("Arbiter event callback failed for %s", event)

    def _remove_waiter_locked(self, entry: tuple[int, int, int]) -> None:
        try:
            self._waiters.remove(entry)
            heapq.heapify(self._waiters)
        except ValueError:
            pass

    def _on_tot_expired(self, gen: int, lease_id: str) -> None:
        callbacks: list[Callable[[str], Any]] = []
        expired_lease: RadioLease | None = None
        with self._cond:
            if (
                self._generation != gen
                or self._active_lease is None
                or self._active_lease.lease_id != lease_id
            ):
                return
            expired_lease = self._active_lease
            self._tot_timer = None
            self._tot_cooldown_until = time.monotonic() + self.tot_cooldown_s
            reason = f"TOT expired ({expired_lease.tot_s:.1f}s)"
            callbacks = expired_lease._mark_aborted_collect(reason)
            expired_lease._released = True
            self._active_lease = None
            self._active_thread_id = None
            self._reentry_depth = 0
            self._generation += 1
            try:
                self._safe_unkey_locked()
            finally:
                self._cond.notify_all()
        _invoke_abort_callbacks(callbacks, expired_lease.abort_reason or "TOT expired")
        self._emit_event("tot_expired", expired_lease)

    def _start_lease_locked(
        self,
        owner_id: str,
        priority: int,
        tot_s: float,
        key_ptt: bool,
    ) -> RadioLease:
        now = time.monotonic()
        expires_at = now + tot_s if (tot_s > 0.0 and math.isfinite(tot_s)) else float("inf")
        self._generation += 1
        gen = self._generation
        lease = RadioLease(
            lease_id=uuid.uuid4().hex[:12],
            rig_group=self.rig_group,
            owner_id=owner_id,
            priority=priority,
            tot_s=tot_s,
            acquired_at=now,
            expires_at=expires_at,
            generation=gen,
            arbiter=self,
        )
        self._active_lease = lease
        self._active_thread_id = threading.get_ident()
        self._reentry_depth = 1
        if key_ptt:
            try:
                self.rig.set_ptt(True)
            except Exception:
                self._safe_unkey_locked()
                self._active_lease = None
                self._active_thread_id = None
                self._reentry_depth = 0
                self._generation += 1
                self._cond.notify_all()
                raise
        if tot_s > 0.0 and math.isfinite(tot_s):
            timer = threading.Timer(tot_s, self._on_tot_expired, args=(gen, lease.lease_id))
            timer.daemon = True
            self._tot_timer = timer
            timer.start()
        return lease

    def acquire(
        self,
        owner_id: str,
        *,
        priority: int | TxPriority = TxPriority.INTERACTIVE,
        tot_s: float | None = None,
        timeout: float | None = None,
        preempt: bool = False,
        check_busy: bool = True,
        csma_retries: int | None = None,
        csma_backoff_s: float | None = None,
        key_ptt: bool = True,
    ) -> RadioLease:
        """Acquire a TX lease (and optionally key PTT)."""
        prio = int(priority)
        eff_tot = self.default_tot_s if tot_s is None else float(tot_s)
        retries = self.csma_retries if csma_retries is None else max(0, int(csma_retries))
        base_backoff = (
            self.csma_backoff_s if csma_backoff_s is None else max(0.0, float(csma_backoff_s))
        )
        deadline = None if timeout is None else time.monotonic() + float(timeout)
        tid = threading.get_ident()

        preempted_lease: RadioLease | None = None
        preempted_cbs: list[Callable[[str], Any]] = []
        waiter_entry: tuple[int, int, int] | None = None
        lease: RadioLease | None = None
        csma_attempt = 0

        with self._cond:
            if self._closed:
                raise RadioError(f"RadioArbiter for {self.rig_group} is closed")

            # Reentrant same-thread lease shares the outer lease lifecycle and TOT.
            if self._active_lease is not None and self._active_thread_id == tid:
                if self._active_lease.cancelled.is_set():
                    raise LeaseAbortedError(
                        self._active_lease.abort_reason or "Active lease was aborted"
                    )
                self._reentry_depth += 1
                parent = self._active_lease
                return RadioLease(
                    lease_id=parent.lease_id,
                    rig_group=self.rig_group,
                    owner_id=owner_id,
                    priority=max(parent.priority, prio),
                    tot_s=parent.tot_s,
                    acquired_at=parent.acquired_at,
                    expires_at=parent.expires_at,
                    generation=parent._generation,
                    arbiter=self,
                    cancelled=parent.cancelled,
                    is_reentrant=True,
                )

            self._check_cooldown_locked(prio)
            self._check_beacon_allowed_locked(prio)

            # Emergency preemption supersedes a lower-priority active lease immediately.
            if (
                preempt
                and prio >= TxPriority.EMERGENCY
                and self._active_lease is not None
                and prio > self._active_lease.priority
            ):
                preempted_lease = self._active_lease
                reason = f"preempted by {owner_id}"
                preempted_cbs = preempted_lease._mark_aborted_collect(reason)
                preempted_lease._released = True
                self._cancel_timer_locked()
                self._active_lease = None
                self._active_thread_id = None
                self._reentry_depth = 0
                self._generation += 1
                try:
                    if not key_ptt:
                        self._safe_unkey_locked()
                    lease = self._start_lease_locked(owner_id, prio, eff_tot, key_ptt)
                finally:
                    self._cond.notify_all()
            else:
                self._waiter_seq += 1
                waiter_entry = (-prio, self._waiter_seq, self._waiter_seq)
                heapq.heappush(self._waiters, waiter_entry)
                try:
                    while True:
                        if self._closed:
                            raise RadioError(f"RadioArbiter for {self.rig_group} is closed")
                        self._check_cooldown_locked(prio)
                        self._check_beacon_allowed_locked(prio)

                        is_head = bool(self._waiters) and self._waiters[0] == waiter_entry
                        if self._active_lease is None and not self._acquiring and is_head:
                            self._acquiring = True
                            break

                        if deadline is not None:
                            remaining = deadline - time.monotonic()
                            if remaining <= 0.0:
                                raise ChannelBusyError(
                                    f"Timed out waiting for TX lease on {self.rig_group}"
                                )
                            self._cond.wait(timeout=remaining)
                        else:
                            self._cond.wait()
                except BaseException:
                    self._remove_waiter_locked(waiter_entry)
                    self._cond.notify_all()
                    raise

        if lease is not None:
            if preempted_lease is not None:
                _invoke_abort_callbacks(
                    preempted_cbs, preempted_lease.abort_reason or "preempted"
                )
                self._emit_event("preempted", preempted_lease)
            self._emit_event("acquired", lease)
            return lease

        # CSMA backoff loop: we hold _acquiring=True while checking QSO/busy outside _cond.
        assert waiter_entry is not None
        try:
            while True:
                if prio <= TxPriority.BEACON and self._eval_qso_checks():
                    raise BeaconSuppressedError(
                        f"Beacon suppressed on {self.rig_group} due to active QSO or holdoff"
                    )
                busy = self.is_busy() if check_busy else False
                if not busy:
                    with self._cond:
                        if self._closed:
                            raise RadioError(f"RadioArbiter for {self.rig_group} is closed")
                        self._check_cooldown_locked(prio)
                        self._check_beacon_allowed_locked(prio)
                        lease = self._start_lease_locked(owner_id, prio, eff_tot, key_ptt)
                        self._remove_waiter_locked(waiter_entry)
                        self._acquiring = False
                        self._cond.notify_all()
                    self._emit_event("acquired", lease)
                    return lease

                if csma_attempt >= retries:
                    raise ChannelBusyError(
                        f"Channel busy on {self.rig_group} after {csma_attempt + 1} checks"
                    )

                delay = min(self.csma_max_backoff_s, base_backoff * (2 ** csma_attempt))
                if delay > 0.0:
                    delay *= random.uniform(0.8, 1.2)
                if deadline is not None:
                    rem = deadline - time.monotonic()
                    if rem <= 0.0:
                        raise ChannelBusyError(
                            f"Channel busy on {self.rig_group} (timeout exceeded)"
                        )
                    delay = min(delay, rem)

                with self._cond:
                    self._acquiring = False
                    self._cond.notify_all()

                if delay > 0.0:
                    time.sleep(delay)
                csma_attempt += 1

                # Re-acquire head-of-queue slot before next busy check.
                with self._cond:
                    while True:
                        if self._closed:
                            raise RadioError(f"RadioArbiter for {self.rig_group} is closed")
                        self._check_cooldown_locked(prio)
                        self._check_beacon_allowed_locked(prio)
                        is_head = bool(self._waiters) and self._waiters[0] == waiter_entry
                        if self._active_lease is None and not self._acquiring and is_head:
                            self._acquiring = True
                            break
                        if deadline is not None:
                            rem = deadline - time.monotonic()
                            if rem <= 0.0:
                                raise ChannelBusyError(
                                    f"Timed out waiting for TX lease on {self.rig_group}"
                                )
                            self._cond.wait(timeout=rem)
                        else:
                            self._cond.wait()
        except BaseException:
            with self._cond:
                self._acquiring = False
                self._remove_waiter_locked(waiter_entry)
                self._cond.notify_all()
            raise

    def release(self, lease: RadioLease) -> None:
        """Release a lease and guarantee unkey when the outermost lease exits."""
        released_outer = False
        with self._cond:
            if lease._released:
                return
            lease._released = True
            if self._active_lease is None or self._generation != lease._generation:
                return
            if lease._is_reentrant:
                if self._reentry_depth > 1:
                    self._reentry_depth -= 1
                return
            if self._reentry_depth > 1:
                self._reentry_depth -= 1
                return
            self._cancel_timer_locked()
            if lease.priority > TxPriority.BEACON:
                self._last_non_beacon_end = time.monotonic()
            self._generation += 1
            self._active_lease = None
            self._active_thread_id = None
            self._reentry_depth = 0
            released_outer = True
            try:
                self._safe_unkey_locked()
            finally:
                self._cond.notify_all()
        if released_outer:
            self._emit_event("released", lease)

    def force_abort(self, reason: str = "forced abort") -> bool:
        """Abort the active lease (if any) and unkey the rig."""
        callbacks: list[Callable[[str], Any]] = []
        aborted: RadioLease | None = None
        with self._cond:
            if self._active_lease is None:
                self._safe_unkey_locked()
                return False
            aborted = self._active_lease
            callbacks = aborted._mark_aborted_collect(reason)
            aborted._released = True
            self._cancel_timer_locked()
            if aborted.priority > TxPriority.BEACON:
                self._last_non_beacon_end = time.monotonic()
            self._generation += 1
            self._active_lease = None
            self._active_thread_id = None
            self._reentry_depth = 0
            try:
                self._safe_unkey_locked()
            finally:
                self._cond.notify_all()
        _invoke_abort_callbacks(callbacks, reason)
        self._emit_event("aborted", aborted)
        return True

    @property
    def active_lease(self) -> RadioLease | None:
        with self._cond:
            return self._active_lease

    def status(self) -> dict[str, Any]:
        with self._cond:
            lease = self._active_lease
            cooldown_rem = max(0.0, self._tot_cooldown_until - time.monotonic())
            return {
                "rig_group": self.rig_group,
                "active": lease is not None,
                "owner_id": lease.owner_id if lease is not None else "",
                "lease_id": lease.lease_id if lease is not None else "",
                "priority": lease.priority if lease is not None else None,
                "remaining_s": lease.remaining_s() if lease is not None else None,
                "waiters": len(self._waiters),
                "tot_cooldown_remaining_s": cooldown_rem,
                "closed": self._closed,
            }

    def close(self) -> None:
        with self._cond:
            self._closed = True
            self._cond.notify_all()
        self.force_abort("arbiter closed")


# ---------------------------------------------------------------------------
# AudioHub & SimAudioChannel
# ---------------------------------------------------------------------------


class AudioSubscription:
    """Non-blocking RX frame subscription queue owned by an AudioHub."""

    def __init__(self, sub_id: str, maxsize: int, hub: AudioHub) -> None:
        self.sub_id = sub_id
        self.queue: queue.Queue[array] = queue.Queue(maxsize=maxsize)
        self.overruns: int = 0
        self.frames_received: int = 0
        self.closed: bool = False
        self._hub = hub

    def get(self, timeout: float | None = None) -> array:
        return self.queue.get(timeout=timeout)

    def get_nowait(self) -> array:
        return self.queue.get_nowait()

    def close(self) -> None:
        if not self.closed:
            self.closed = True
            self._hub.unsubscribe(self.sub_id)

    def __enter__(self) -> AudioSubscription:
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> bool:
        self.close()
        return False


class AudioHub:
    """Canonical 48 kHz float32 mono RX fan-out hub and interruptible TX player."""

    def __init__(
        self,
        *,
        sample_rate: int = CANONICAL_RATE,
        frame_ms: int = FRAME_MS,
        post_unkey_mute_ms: int = 150,
        output_sink: Callable[[array, int], Any] | None = None,
        sim_channel: SimAudioChannel | None = None,
        use_sounddevice: bool = False,
        input_device: Any = None,
        output_device: Any = None,
        on_spectrum: Callable[[dict[str, Any]], Any] | None = None,
        spectrum_interval_s: float = 0.20,
    ) -> None:
        if sample_rate <= 0:
            raise ValueError(f"sample_rate must be positive, got {sample_rate!r}")
        self.sample_rate = int(sample_rate)
        self.frame_ms = int(frame_ms)
        self.frame_samples = max(1, int(round(self.sample_rate * self.frame_ms / 1000.0)))
        self.post_unkey_mute_ms = max(0, int(post_unkey_mute_ms))
        self._output_sink = output_sink
        self._sim_channel = sim_channel
        self._use_sounddevice = bool(use_sounddevice)
        self._input_device = input_device
        self._output_device = output_device
        self._sd_out_stream: Any = None

        self._tx_lock = threading.RLock()
        self._sub_lock = threading.Lock()
        self._subs: dict[str, AudioSubscription] = {}
        self._mute_until: float = 0.0
        self._tx_active: bool = False

        self._spec_lock = threading.Lock()
        self._on_spectrum = on_spectrum
        self._spectrum_interval_s = max(0.0, float(spectrum_interval_s))
        decim = max(1, int(round(self.sample_rate / 8000.0))) if self.sample_rate >= 48000 else 1
        self._spec_buf_cap = _SPECTRUM_FFT_N * decim
        self._spec_buf = array("f")
        self._last_spectrum_ts: float = -math.inf

    @property
    def on_spectrum(self) -> Callable[[dict[str, Any]], Any] | None:
        with self._spec_lock:
            return self._on_spectrum

    @on_spectrum.setter
    def on_spectrum(self, cb: Callable[[dict[str, Any]], Any] | None) -> None:
        with self._spec_lock:
            self._on_spectrum = cb

    def _feed_spectrum(self, mono: array) -> None:
        cb: Callable[[dict[str, Any]], Any] | None = None
        snap: array | None = None
        with self._spec_lock:
            if self._on_spectrum is None:
                return
            if len(mono) >= self._spec_buf_cap:
                self._spec_buf = array("f")
                self._spec_buf.extend(mono[len(mono) - self._spec_buf_cap :])
            else:
                self._spec_buf.extend(mono)
                overflow = len(self._spec_buf) - self._spec_buf_cap
                if overflow > 0:
                    del self._spec_buf[:overflow]
            now = time.monotonic()
            if now - self._last_spectrum_ts < self._spectrum_interval_s:
                return
            self._last_spectrum_ts = now
            cb = self._on_spectrum
            snap = array("f")
            snap.extend(self._spec_buf)

        if cb is not None and snap is not None:
            try:
                spec = compute_spectrum_64(snap, sample_rate=self.sample_rate)
                cb(spec)
            except Exception:
                log.exception("AudioHub spectrum callback failed")

    def attach_sim_channel(self, sim_channel: SimAudioChannel | None) -> None:
        with self._tx_lock:
            self._sim_channel = sim_channel

    def subscribe(self, sub_id: str, maxsize: int = 64) -> AudioSubscription:
        sub = AudioSubscription(sub_id=sub_id, maxsize=maxsize, hub=self)
        with self._sub_lock:
            self._subs[sub_id] = sub
        return sub

    def unsubscribe(self, sub_id: str) -> None:
        with self._sub_lock:
            sub = self._subs.pop(sub_id, None)
            if sub is not None:
                sub.closed = True

    def is_muted(self) -> bool:
        return time.monotonic() < self._mute_until

    @property
    def mute_until(self) -> float:
        return self._mute_until

    def publish_rx(
        self,
        samples: Any,
        rate: int = CANONICAL_RATE,
        *,
        bypass_mute: bool = False,
    ) -> int:
        """Normalize RX audio to canonical 48 kHz float32 mono and fan out non-blockingly.

        Returns the total number of frame deliveries queued across subscribers.
        """
        if not bypass_mute and (self._tx_active or self.is_muted()):
            return 0
        mono = _to_float32_mono(samples)
        if len(mono) == 0:
            return 0
        if rate != self.sample_rate:
            mono = _resample_float32(mono, int(rate), self.sample_rate)

        frames: list[array] = []
        n = len(mono)
        if n <= self.frame_samples:
            frames.append(mono)
        else:
            for off in range(0, n, self.frame_samples):
                chunk = array("f")
                chunk.extend(mono[off : off + self.frame_samples])
                frames.append(chunk)

        delivered = 0
        with self._sub_lock:
            subs = list(self._subs.values())
            for frame in frames:
                for sub in subs:
                    if sub.closed:
                        continue
                    try:
                        sub.queue.put_nowait(frame)
                        sub.frames_received += 1
                        delivered += 1
                    except queue.Full:
                        sub.overruns += 1
        self._feed_spectrum(mono)
        return delivered

    def _ensure_sd_output_locked(self) -> Any:
        if not self._use_sounddevice:
            return None
        if self._sd_out_stream is None:
            import sounddevice as sd  # Lazy import per design requirement.

            self._sd_out_stream = sd.RawOutputStream(
                samplerate=self.sample_rate,
                channels=1,
                dtype="float32",
                blocksize=self.frame_samples,
                device=self._output_device,
            )
            self._sd_out_stream.start()
        return self._sd_out_stream

    def play_tx(
        self,
        samples: Any,
        rate: int,
        lease: RadioLease,
        *,
        lead_ms: int = 80,
        tail_ms: int = 300,
        tx_gain: float = 1.0,
        chunk_ms: int = FRAME_MS,
        realtime: bool | None = None,
    ) -> dict[str, Any]:
        """Play TX audio in 20 ms interruptible chunks honoring lease.cancelled."""
        if lease.cancelled.is_set():
            return {
                "frames_sent": 0,
                "samples_sent": 0,
                "aborted": True,
                "abort_reason": lease.abort_reason,
                "duration_s": 0.0,
            }

        mono = _to_float32_mono(samples)
        if rate != self.sample_rate:
            mono = _resample_float32(mono, int(rate), self.sample_rate)
        clipped = _soft_clip_gain(mono, float(tx_gain))

        lead_samples = max(0, int(round(self.sample_rate * max(0, lead_ms) / 1000.0)))
        tail_samples = max(0, int(round(self.sample_rate * max(0, tail_ms) / 1000.0)))
        full = array("f")
        if lead_samples:
            full.extend(_zeros(lead_samples))
        full.extend(clipped)
        if tail_samples:
            full.extend(_zeros(tail_samples))

        chunk_samples = max(1, int(round(self.sample_rate * max(1, chunk_ms) / 1000.0)))
        frame_dt = chunk_samples / self.sample_rate

        frames_sent = 0
        samples_sent = 0
        aborted = False
        abort_reason: str | None = None
        t0 = time.monotonic()

        with self._tx_lock:
            sim = self._sim_channel
            suppress_rx = not (sim is not None and sim.loopback)
            sd_stream = self._ensure_sd_output_locked()
            if realtime is None:
                if sim is not None:
                    pace_factor = float(sim.speed_factor)
                else:
                    pace_factor = 1.0
            else:
                pace_factor = 1.0 if realtime else 0.0

            if suppress_rx:
                self._tx_active = True
            try:
                for idx, off in enumerate(range(0, len(full), chunk_samples)):
                    if lease.cancelled.is_set():
                        aborted = True
                        abort_reason = lease.abort_reason
                        break
                    chunk = array("f")
                    chunk.extend(full[off : off + chunk_samples])
                    if self._output_sink is not None:
                        self._output_sink(chunk, self.sample_rate)
                    if sim is not None:
                        sim.transmit(chunk, self.sample_rate, pace=False)
                    if sd_stream is not None:
                        sd_stream.write(chunk.tobytes())
                    frames_sent += 1
                    samples_sent += len(chunk)

                    if pace_factor > 0.0:
                        target_t = t0 + (idx + 1) * (frame_dt / pace_factor)
                        wait_s = target_t - time.monotonic()
                        if wait_s > 0.0:
                            if lease.cancelled.wait(wait_s):
                                aborted = True
                                abort_reason = lease.abort_reason
                                break
            finally:
                try:
                    if sim is not None:
                        sim.end_tx()
                finally:
                    if suppress_rx:
                        self._tx_active = False
                    self._mute_until = time.monotonic() + self.post_unkey_mute_ms / 1000.0

        return {
            "frames_sent": frames_sent,
            "samples_sent": samples_sent,
            "aborted": aborted,
            "abort_reason": abort_reason,
            "duration_s": time.monotonic() - t0,
        }

    def close(self) -> None:
        with self._tx_lock:
            if self._sd_out_stream is not None:
                try:
                    self._sd_out_stream.stop()
                    self._sd_out_stream.close()
                except Exception:
                    pass
                self._sd_out_stream = None
        with self._sub_lock:
            for sub in self._subs.values():
                sub.closed = True
            self._subs.clear()


@dataclass
class _ScheduledFade:
    start_s: float
    duration_s: float
    depth_db: float

    def attenuation_db(self, t_s: float) -> float:
        end_s = self.start_s + self.duration_s
        if self.duration_s <= 0.0 or t_s < self.start_s or t_s >= end_s:
            return 0.0
        # Smooth raised-cosine envelope peaking at fade midpoint.
        phase = (t_s - self.start_s) / self.duration_s
        shape = 0.5 * (1.0 - math.cos(2.0 * math.pi * phase))
        return self.depth_db * shape


class SimAudioChannel:
    """Loopback or paired simulated RF audio channel with AWGN, fades, and delay."""

    def __init__(
        self,
        *,
        sample_rate: int = CANONICAL_RATE,
        frame_ms: int = FRAME_MS,
        snr_db: float | None = 20.0,
        delay_ms: float = 0.0,
        speed_factor: float = 1.0,
        passband_low_hz: float = 300.0,
        passband_high_hz: float = 2700.0,
        signal_s_db: float = -12.0,
        noise_floor_db: float = -54.0,
        fade_rate_hz: float = 0.0,
        fade_depth_db: float = 0.0,
        loopback: bool = True,
        seed: int | None = None,
        rx_hub: AudioHub | None = None,
        mock_rig: MockRigControl | None = None,
    ) -> None:
        self.sample_rate = int(sample_rate)
        self.frame_ms = int(frame_ms)
        self.frame_samples = max(1, int(round(self.sample_rate * self.frame_ms / 1000.0)))
        self.frame_dt = self.frame_samples / self.sample_rate
        self.snr_db = None if snr_db is None else float(snr_db)
        self.delay_ms = max(0.0, float(delay_ms))
        self.speed_factor = max(0.0, float(speed_factor))
        self.passband_low_hz = float(passband_low_hz)
        self.passband_high_hz = float(passband_high_hz)
        self.signal_s_db = float(signal_s_db)
        self.noise_floor_db = float(noise_floor_db)
        self.fade_rate_hz = max(0.0, float(fade_rate_hz))
        self.fade_depth_db = max(0.0, float(fade_depth_db))
        self.loopback = bool(loopback)

        self._lock = threading.Lock()
        self._rng = random.Random(seed)
        self._rx_hub = rx_hub
        self._mock_rig = mock_rig
        self._peer: SimAudioChannel | None = None
        self._strength_db: float = self.noise_floor_db
        self._sim_time_s: float = 0.0
        self._ref_rms: float = 0.5
        self._pending = array("f")
        self._fades: list[_ScheduledFade] = []
        self._delay_frames = int(round(self.delay_ms / self.frame_ms)) if self.frame_ms > 0 else 0
        self._delay_queue: deque[tuple[array, float]] = deque()

        self._hpf = _Biquad.butterworth_hpf(self.sample_rate, self.passband_low_hz)
        self._lpf = _Biquad.butterworth_lpf(self.sample_rate, self.passband_high_hz)
        self._noise_scale = self._calibrate_noise_filter()

        if mock_rig is not None:
            mock_rig.attach_sim_channel(self)

    @classmethod
    def create_pair(cls, **kwargs: Any) -> tuple[SimAudioChannel, SimAudioChannel]:
        """Create two cross-wired SimAudioChannels forming a bidirectional RF bus."""
        kwargs = dict(kwargs)
        kwargs["loopback"] = False
        seed = kwargs.pop("seed", None)
        ch_a = cls(seed=seed, **kwargs)
        ch_b = cls(seed=None if seed is None else seed + 1, **kwargs)
        ch_a.pair_with(ch_b)
        return ch_a, ch_b

    def pair_with(self, peer: SimAudioChannel) -> None:
        with self._lock:
            self._peer = peer
            self.loopback = False
        with peer._lock:
            peer._peer = self
            peer.loopback = False

    def attach_rx_hub(self, rx_hub: AudioHub | None) -> None:
        with self._lock:
            self._rx_hub = rx_hub

    def attach_mock_rig(self, mock_rig: MockRigControl | None) -> None:
        with self._lock:
            self._mock_rig = mock_rig
        if mock_rig is not None:
            mock_rig.attach_sim_channel(self)

    @property
    def current_strength_db(self) -> float:
        with self._lock:
            return self._strength_db

    @property
    def sim_time_s(self) -> float:
        with self._lock:
            return self._sim_time_s

    def _calibrate_noise_filter(self) -> float:
        """Normalize cascaded [passband_low_hz, passband_high_hz] biquad to unit RMS."""
        cal_rng = random.Random(0xC0FFEE)
        hpf = _Biquad.butterworth_hpf(self.sample_rate, self.passband_low_hz)
        lpf = _Biquad.butterworth_lpf(self.sample_rate, self.passband_high_hz)
        warmup = 512
        measure = 4096
        for _ in range(warmup):
            lpf.process_sample(hpf.process_sample(cal_rng.gauss(0.0, 1.0)))
        sq_sum = 0.0
        for _ in range(measure):
            y = lpf.process_sample(hpf.process_sample(cal_rng.gauss(0.0, 1.0)))
            sq_sum += y * y
        rms_out = math.sqrt(sq_sum / measure)
        return (1.0 / rms_out) if rms_out > 1e-9 else 1.0

    def schedule_fade(self, start_s: float, duration_s: float, depth_db: float) -> None:
        """Schedule a deterministic raised-cosine fade relative to current sim time."""
        with self._lock:
            self._fades.append(
                _ScheduledFade(
                    start_s=self._sim_time_s + max(0.0, float(start_s)),
                    duration_s=max(0.0, float(duration_s)),
                    depth_db=max(0.0, float(depth_db)),
                )
            )

    def _active_fade_db_locked(self, t_s: float) -> float:
        if self.fade_rate_hz > 0.0 and self.fade_depth_db > 0.0:
            p = 1.0 - math.exp(-self.fade_rate_hz * self.frame_dt)
            if self._rng.random() < p:
                dur = self._rng.uniform(0.1, 0.6)
                depth = self.fade_depth_db * self._rng.uniform(0.5, 1.0)
                self._fades.append(_ScheduledFade(start_s=t_s, duration_s=dur, depth_db=depth))
        atten = 0.0
        alive: list[_ScheduledFade] = []
        for fade in self._fades:
            if t_s < fade.start_s + fade.duration_s:
                alive.append(fade)
                a = fade.attenuation_db(t_s)
                if a > atten:
                    atten = a
        self._fades = alive
        return atten

    def _process_frame_locked(self, frame: array) -> tuple[array, float]:
        t_mid = self._sim_time_s + 0.5 * self.frame_dt
        self._sim_time_s += self.frame_dt

        atten_db = self._active_fade_db_locked(t_mid)
        fade_gain = 10.0 ** (-atten_db / 20.0) if atten_db > 0.0 else 1.0

        sig_rms_in = _rms(frame)
        if sig_rms_in > 1e-3:
            self._ref_rms = sig_rms_in

        out = array("f", [0.0]) * len(frame)
        for i, s in enumerate(frame):
            out[i] = s * fade_gain

        if self.snr_db is not None:
            noise_rms = self._ref_rms * (10.0 ** (-self.snr_db / 20.0))
            scale = noise_rms * self._noise_scale
            gauss = self._rng.gauss
            hpf = self._hpf
            lpf = self._lpf
            for i in range(len(out)):
                n = lpf.process_sample(hpf.process_sample(gauss(0.0, 1.0))) * scale
                out[i] += n

        if sig_rms_in > 1e-4:
            strength_db = max(
                self.noise_floor_db,
                min(
                    60.0,
                    self.signal_s_db
                    + 20.0 * math.log10(max(sig_rms_in, 1e-6) / 0.5)
                    - atten_db,
                ),
            )
        else:
            strength_db = self.noise_floor_db

        # Apply frame-quantized propagation delay to both audio and S-meter level.
        if self._delay_frames > 0:
            self._delay_queue.append((out, strength_db))
            if len(self._delay_queue) <= self._delay_frames:
                delivered = _zeros(len(out))
                delivered_strength = self.noise_floor_db
            else:
                delivered, delivered_strength = self._delay_queue.popleft()
        else:
            delivered = out
            delivered_strength = strength_db

        return delivered, delivered_strength

    def _deliver_frame(self, frame: array, strength_db: float) -> None:
        with self._lock:
            is_loopback = self.loopback
            target = self if (self.loopback or self._peer is None) else self._peer
        with target._lock:
            target._strength_db = strength_db
            hub = target._rx_hub
            rig = target._mock_rig
        if rig is not None:
            rig.set_strength_db(strength_db)
        if hub is not None:
            hub.publish_rx(frame, self.sample_rate, bypass_mute=is_loopback)

    def transmit(
        self,
        samples: Any,
        rate: int = CANONICAL_RATE,
        *,
        pace: bool = False,
    ) -> list[array]:
        """Feed TX audio through fading, passband AWGN, and delay to RX target."""
        mono = _to_float32_mono(samples)
        if rate != self.sample_rate:
            mono = _resample_float32(mono, int(rate), self.sample_rate)

        produced: list[tuple[array, float]] = []
        with self._lock:
            self._pending.extend(mono)
            while len(self._pending) >= self.frame_samples:
                chunk = array("f")
                chunk.extend(self._pending[: self.frame_samples])
                del self._pending[: self.frame_samples]
                produced.append(self._process_frame_locked(chunk))

        out_frames: list[array] = []
        t0 = time.monotonic()
        for idx, (frame, strength_db) in enumerate(produced):
            self._deliver_frame(frame, strength_db)
            out_frames.append(frame)
            if pace and self.speed_factor > 0.0:
                wait_s = t0 + (idx + 1) * (self.frame_dt / self.speed_factor) - time.monotonic()
                if wait_s > 0.0:
                    time.sleep(wait_s)
        return out_frames

    def end_tx(self) -> list[array]:
        """Flush any partial trailing frame and return target S-meter to noise floor."""
        produced: list[tuple[array, float]] = []
        with self._lock:
            if len(self._pending) > 0:
                padded = array("f")
                padded.extend(self._pending)
                padded.extend(_zeros(self.frame_samples - len(self._pending)))
                self._pending = array("f")
                produced.append(self._process_frame_locked(padded))
        frames: list[array] = []
        for frame, strength_db in produced:
            self._deliver_frame(frame, strength_db)
            frames.append(frame)
        with self._lock:
            target = self if (self.loopback or self._peer is None) else self._peer
        with target._lock:
            target._strength_db = target.noise_floor_db
            rig = target._mock_rig
        if rig is not None:
            rig.set_strength_db(target.noise_floor_db)
        return frames

    def flush(self) -> list[array]:
        """Drain any frames remaining in the propagation delay buffer."""
        drained: list[tuple[array, float]] = []
        with self._lock:
            while self._delay_queue:
                drained.append(self._delay_queue.popleft())
        out: list[array] = []
        for frame, strength_db in drained:
            self._deliver_frame(frame, strength_db)
            out.append(frame)
        return out


# ---------------------------------------------------------------------------
# RadioGroup & RadioManager
# ---------------------------------------------------------------------------


def _call_hook(fn: Callable[..., Any], rig_group: str, params: dict[str, Any] | None = None) -> Any:
    """Invoke an adapter lifecycle callback matching its declared arity."""
    try:
        sig = inspect.signature(fn)
    except (TypeError, ValueError):
        return fn() if params is None else fn(rig_group, params)
    positional = [
        p
        for p in sig.parameters.values()
        if p.kind in (inspect.Parameter.POSITIONAL_ONLY, inspect.Parameter.POSITIONAL_OR_KEYWORD)
    ]
    has_varargs = any(p.kind == inspect.Parameter.VAR_POSITIONAL for p in sig.parameters.values())
    if has_varargs or len(positional) >= 2:
        return fn(rig_group, params or {})
    if len(positional) == 1:
        return fn(rig_group)
    return fn()


@dataclass
class _AdapterEntry:
    adapter_id: str
    ownership: AdapterOwnership
    park_strategy: ParkStrategy
    adapter: Any = None
    activate_fn: Callable[..., Any] | None = None
    park_fn: Callable[..., Any] | None = None
    is_busy_fn: Callable[[], bool] | None = None
    rig_groups: frozenset[str] | None = None

    def invoke_activate(self, rig_group: str, params: dict[str, Any] | None = None) -> Any:
        if self.activate_fn is not None:
            return _call_hook(self.activate_fn, rig_group, params or {})
        if self.adapter is None:
            return None
        for name in ("activate", "start"):
            fn = getattr(self.adapter, name, None)
            if callable(fn):
                return _call_hook(fn, rig_group, params or {})
        return None

    def invoke_park(self, rig_group: str) -> Any:
        if self.park_fn is not None:
            return _call_hook(self.park_fn, rig_group)
        if self.adapter is None:
            return None
        order: tuple[str, ...]
        if self.park_strategy == ParkStrategy.RPC_SUSPEND:
            order = ("suspend", "park", "stop", "close")
        elif self.park_strategy == ParkStrategy.MANAGED_SUBPROCESS:
            order = ("stop", "park", "terminate", "close")
        else:
            order = ("park", "close", "stop")
        for name in order:
            fn = getattr(self.adapter, name, None)
            if callable(fn):
                return _call_hook(fn, rig_group)
        return None

    def resolve_is_busy(self) -> Callable[[], bool] | None:
        if self.is_busy_fn is not None:
            return self.is_busy_fn
        if self.adapter is not None:
            fn = getattr(self.adapter, "is_busy", None)
            if callable(fn):
                return fn
        return None


@dataclass
class RadioGroup:
    """Owns one rig control backend, its TX arbiter, and its RX/TX audio hub."""

    rig_group: str
    rig_control: RigControl
    arbiter: RadioArbiter
    audio_hub: AudioHub
    state: SlotState = SlotState.IDLE
    active_adapter_id: str | None = None
    active_adapters: list[str] = field(default_factory=list)
    active_profile_id: str | None = None
    active_tot_s: float | None = None
    active_tx_gain: float = 1.0
    last_error: str | None = None
    _switch_lock: threading.RLock = field(default_factory=threading.RLock, repr=False)

    def rig_state(self, *, refresh: bool = False) -> RigState:
        snap = self.rig_control.snapshot(refresh=refresh)
        lease = self.arbiter.active_lease
        state_str = "tx" if snap.ptt else self.state.value
        return RigState(
            rig_group=self.rig_group,
            profile_id=self.active_profile_id or snap.profile_id,
            owner_id=lease.owner_id if lease is not None else "",
            state=state_str,
            freq_hz=snap.freq_hz,
            mode=snap.mode,
            passband_hz=snap.passband_hz,
            ptt=snap.ptt,
            strength_db=snap.strength_db,
            s_meter=db_to_s_meter(snap.strength_db),
            connected=snap.connected,
            supports_cat=snap.supports_cat,
            cat_synced=snap.cat_synced,
            backend=snap.backend,
            updated_at=snap.updated_at,
        )

    def status(self, *, refresh: bool = False) -> dict[str, Any]:
        with self._switch_lock:
            rs = self.rig_state(refresh=refresh)
            arb = self.arbiter.status()
            return {
                "rig_group": self.rig_group,
                "slot_state": self.state.value,
                "active_adapter_id": self.active_adapter_id,
                "active_adapters": list(self.active_adapters),
                "active_profile_id": self.active_profile_id,
                "active_tot_s": self.active_tot_s,
                "active_tx_gain": self.active_tx_gain,
                "last_error": self.last_error,
                "rig_state": {
                    "rig_group": rs.rig_group,
                    "profile_id": rs.profile_id,
                    "owner_id": rs.owner_id,
                    "state": rs.state,
                    "freq_hz": rs.freq_hz,
                    "mode": rs.mode,
                    "passband_hz": rs.passband_hz,
                    "ptt": rs.ptt,
                    "strength_db": rs.strength_db,
                    "s_meter": rs.s_meter,
                    "connected": rs.connected,
                    "supports_cat": rs.supports_cat,
                    "cat_synced": rs.cat_synced,
                    "backend": rs.backend,
                    "updated_at": rs.updated_at,
                },
                "arbiter": arb,
            }


class RadioManager:
    """Coordinates rig groups, adapter ownership/parking, presets, and TX leases."""

    def __init__(self) -> None:
        self._registry_lock = threading.Lock()
        self._groups: dict[str, RadioGroup] = {}
        self._adapters: dict[str, _AdapterEntry] = {}
        self._profiles: dict[str, RigProfile] = {}
        self._independent_active: set[str] = set()

    def register_rig(
        self,
        rig_group: str,
        rig_control: RigControl,
        *,
        audio_hub: AudioHub | None = None,
        arbiter: RadioArbiter | None = None,
        default_tot_s: float = 180.0,
        tot_cooldown_s: float = 10.0,
        beacon_holdoff_s: float = 30.0,
    ) -> RadioGroup:
        rig_control.rig_group = rig_group
        hub = audio_hub if audio_hub is not None else AudioHub()
        arb = (
            arbiter
            if arbiter is not None
            else RadioArbiter(
                rig_group,
                rig_control,
                default_tot_s=default_tot_s,
                tot_cooldown_s=tot_cooldown_s,
                beacon_holdoff_s=beacon_holdoff_s,
            )
        )
        group = RadioGroup(
            rig_group=rig_group,
            rig_control=rig_control,
            arbiter=arb,
            audio_hub=hub,
            active_tot_s=default_tot_s,
        )
        with self._registry_lock:
            self._groups[rig_group] = group
        return group

    def get_rig(self, rig_group: str) -> RadioGroup:
        with self._registry_lock:
            return self._groups[rig_group]

    def register_adapter(
        self,
        adapter_id: str,
        adapter: Any = None,
        *,
        ownership: AdapterOwnership = AdapterOwnership.EXCLUSIVE_RIG,
        park_strategy: ParkStrategy = ParkStrategy.IN_PROCESS_CLOSE,
        activate: Callable[..., Any] | None = None,
        park: Callable[..., Any] | None = None,
        is_busy: Callable[[], bool] | None = None,
        rig_groups: Iterable[str] | None = None,
    ) -> None:
        entry = _AdapterEntry(
            adapter_id=adapter_id,
            ownership=AdapterOwnership(ownership),
            park_strategy=ParkStrategy(park_strategy),
            adapter=adapter,
            activate_fn=activate,
            park_fn=park,
            is_busy_fn=is_busy,
            rig_groups=frozenset(rig_groups) if rig_groups is not None else None,
        )
        with self._registry_lock:
            self._adapters[adapter_id] = entry

    def register_profile(self, profile: RigProfile) -> None:
        with self._registry_lock:
            self._profiles[profile.id] = profile

    def _get_group_and_adapter(
        self, rig_group: str, adapter_id: str | None
    ) -> tuple[RadioGroup, _AdapterEntry | None]:
        with self._registry_lock:
            group = self._groups[rig_group]
            entry = self._adapters[adapter_id] if adapter_id is not None else None
        return group, entry

    def _park_adapters_locked(
        self,
        group: RadioGroup,
        adapter_ids: list[str],
        *,
        force: bool,
        unkey: bool = True,
    ) -> None:
        # Abort or reject active TX before parking any adapter.
        active = group.arbiter.active_lease
        if active is not None:
            if not force:
                raise ChannelBusyError(
                    f"Cannot park {group.rig_group}: TX lease active for {active.owner_id}"
                )
            group.arbiter.force_abort("rig park/switch")

        if not adapter_ids:
            if unkey and group.rig_control.get_ptt_cached():
                try:
                    group.rig_control.set_ptt(False)
                except RigError as exc:
                    log.warning("Unkey during idle park failed on %s: %s", group.rig_group, exc)
            return

        group.state = SlotState.PARKING
        errors: list[Exception] = []
        for aid in list(adapter_ids):
            with self._registry_lock:
                entry = self._adapters.get(aid)
            if entry is not None:
                try:
                    entry.invoke_park(group.rig_group)
                except Exception as exc:
                    errors.append(exc)
                    log.exception("Failed to park adapter %s on %s", aid, group.rig_group)
                group.arbiter.remove_busy_check(f"adapter:{aid}")
            if aid in group.active_adapters:
                group.active_adapters.remove(aid)
        group.active_adapter_id = (
            group.active_adapters[-1] if group.active_adapters else None
        )

        if unkey and group.rig_control.get_ptt_cached():
            try:
                group.rig_control.set_ptt(False)
            except RigError as exc:
                log.warning("Unkey after park failed on %s: %s", group.rig_group, exc)

        if errors:
            group.state = SlotState.FAULT
            group.last_error = str(errors[0])
            raise errors[0]

        if not group.active_adapters:
            group.state = SlotState.IDLE
            group.active_profile_id = None
            group.last_error = None

    def _activate_entry_locked(
        self,
        group: RadioGroup,
        entry: _AdapterEntry,
        params: dict[str, Any] | None = None,
    ) -> None:
        group.state = SlotState.ACTIVATING
        entry.invoke_activate(group.rig_group, params)
        busy_fn = entry.resolve_is_busy()
        if busy_fn is not None:
            group.arbiter.add_busy_check(f"adapter:{entry.adapter_id}", busy_fn)
        if entry.adapter_id not in group.active_adapters:
            group.active_adapters.append(entry.adapter_id)
        group.active_adapter_id = entry.adapter_id
        group.state = SlotState.ACTIVE
        group.last_error = None

    def switch_to(
        self,
        rig_group: str,
        adapter_id: str,
        *,
        force: bool = False,
        params: dict[str, Any] | None = None,
    ) -> RadioGroup:
        """Activate ``adapter_id`` on ``rig_group``, parking conflicting adapters first."""
        group, entry = self._get_group_and_adapter(rig_group, adapter_id)
        assert entry is not None

        if entry.rig_groups is not None and rig_group not in entry.rig_groups:
            raise RadioError(
                f"Adapter {adapter_id!r} is not permitted on rig_group {rig_group!r}"
            )

        if entry.ownership == AdapterOwnership.INDEPENDENT:
            entry.invoke_activate(rig_group, params)
            with self._registry_lock:
                self._independent_active.add(adapter_id)
            return group

        with group._switch_lock:
            if (
                entry.ownership == AdapterOwnership.EXCLUSIVE_RIG
                and group.active_adapters == [adapter_id]
                and group.state == SlotState.ACTIVE
                and params is None
            ):
                return group

            to_park: list[str] = []
            if entry.ownership == AdapterOwnership.EXCLUSIVE_RIG:
                to_park = [aid for aid in group.active_adapters if aid != adapter_id]
            elif entry.ownership == AdapterOwnership.AUDIO_HUB:
                with self._registry_lock:
                    for aid in group.active_adapters:
                        other = self._adapters.get(aid)
                        if other is not None and other.ownership == AdapterOwnership.EXCLUSIVE_RIG:
                            to_park.append(aid)

            if to_park:
                self._park_adapters_locked(group, to_park, force=force)
            elif entry.ownership == AdapterOwnership.EXCLUSIVE_RIG:
                # Ensure no active TX lease blocks switching into exclusive ownership.
                active = group.arbiter.active_lease
                if active is not None:
                    if not force:
                        raise ChannelBusyError(
                            f"Cannot switch {rig_group}: TX lease active for {active.owner_id}"
                        )
                    group.arbiter.force_abort("rig switch")

            try:
                self._activate_entry_locked(group, entry, params)
            except Exception as exc:
                group.state = SlotState.FAULT
                group.last_error = str(exc)
                raise
            return group

    def park_rig(self, rig_group: str, *, force: bool = False) -> None:
        """Park all active adapters on ``rig_group`` and ensure PTT is released."""
        group = self.get_rig(rig_group)
        with group._switch_lock:
            self._park_adapters_locked(
                group, list(group.active_adapters), force=force, unkey=True
            )
            group.active_profile_id = None

    def apply_preset(
        self,
        preset_id: str,
        *,
        force: bool = False,
        rollback: bool = False,
    ) -> RadioGroup:
        """Apply a registered RigProfile in exact sequence:

        ``park -> set_ptt(False) -> set_freq -> set_mode -> activate``
        """
        with self._registry_lock:
            profile = self._profiles[preset_id]
        group, entry = self._get_group_and_adapter(
            profile.rig_group, profile.adapter_id if profile.adapter_id else None
        )
        if entry is not None and entry.rig_groups is not None and profile.rig_group not in entry.rig_groups:
            raise RadioError(
                f"Adapter {entry.adapter_id!r} is not permitted on rig_group {profile.rig_group!r}"
            )

        with group._switch_lock:
            prev_adapters = list(group.active_adapters)
            prev_profile_id = group.active_profile_id
            prev_tot_s = group.active_tot_s
            prev_tx_gain = group.active_tx_gain
            prev_freq: int | None = None
            prev_mode: tuple[str, int] | None = None
            if rollback:
                try:
                    prev_freq = group.rig_control.get_freq()
                    prev_mode = group.rig_control.get_mode()
                except RigError:
                    pass

            # 1. Park active adapters (checks active TX lease before mutating state).
            try:
                self._park_adapters_locked(
                    group, list(group.active_adapters), force=force, unkey=False
                )
            except ChannelBusyError:
                raise

            try:
                # 2. Explicitly unkey PTT before retuning.
                group.rig_control.set_ptt(False)
                # 3. Retune frequency.
                group.rig_control.set_freq(profile.freq_hz)
                # 4. Set mode and passband.
                group.rig_control.set_mode(profile.mode, profile.passband_hz)
                # 5. Activate target adapter (if configured on the profile).
                if entry is not None:
                    self._activate_entry_locked(group, entry, profile.adapter_params)
                else:
                    group.state = SlotState.IDLE
                group.active_profile_id = profile.id
                group.active_tot_s = profile.tot_s
                group.active_tx_gain = profile.tx_gain
                group.last_error = None
                return group
            except Exception as exc:
                if rollback:
                    restored = self._rollback_preset_locked(
                        group,
                        prev_adapters=prev_adapters,
                        prev_freq=prev_freq,
                        prev_mode=prev_mode,
                    )
                    group.active_profile_id = prev_profile_id
                    group.active_tot_s = prev_tot_s
                    group.active_tx_gain = prev_tx_gain
                    if restored and prev_adapters:
                        group.state = SlotState.ACTIVE
                    elif restored:
                        group.state = SlotState.IDLE
                    else:
                        group.state = SlotState.FAULT
                    group.last_error = str(exc)
                else:
                    group.state = SlotState.FAULT
                    group.last_error = str(exc)
                raise

    def _rollback_preset_locked(
        self,
        group: RadioGroup,
        *,
        prev_adapters: list[str],
        prev_freq: int | None,
        prev_mode: tuple[str, int] | None,
    ) -> bool:
        ok = True
        try:
            group.rig_control.set_ptt(False)
        except Exception:
            log.exception("Rollback set_ptt(False) failed on %s", group.rig_group)
            ok = False
        if prev_freq is not None:
            try:
                group.rig_control.set_freq(prev_freq)
            except Exception:
                log.exception("Rollback set_freq failed on %s", group.rig_group)
                ok = False
        if prev_mode is not None:
            try:
                group.rig_control.set_mode(prev_mode[0], prev_mode[1])
            except Exception:
                log.exception("Rollback set_mode failed on %s", group.rig_group)
                ok = False
        for aid in prev_adapters:
            with self._registry_lock:
                prev_entry = self._adapters.get(aid)
            if prev_entry is not None:
                try:
                    self._activate_entry_locked(group, prev_entry, None)
                except Exception:
                    log.exception("Rollback reactivate %s failed on %s", aid, group.rig_group)
                    ok = False
        return ok

    def acquire_tx(
        self,
        rig_group: str,
        owner_id: str,
        *,
        priority: int | TxPriority = TxPriority.INTERACTIVE,
        tot_s: float | None = None,
        timeout: float | None = None,
        preempt: bool = False,
        check_busy: bool = True,
        csma_retries: int | None = None,
        csma_backoff_s: float | None = None,
        key_ptt: bool = True,
    ) -> RadioLease:
        """Acquire a TX lease on ``rig_group``."""
        group = self.get_rig(rig_group)
        eff_tot = group.active_tot_s if tot_s is None else tot_s
        return group.arbiter.acquire(
            owner_id,
            priority=priority,
            tot_s=eff_tot,
            timeout=timeout,
            preempt=preempt,
            check_busy=check_busy,
            csma_retries=csma_retries,
            csma_backoff_s=csma_backoff_s,
            key_ptt=key_ptt,
        )

    def status(self, *, refresh: bool = False) -> dict[str, Any]:
        with self._registry_lock:
            groups = dict(self._groups)
            adapters = {
                aid: {
                    "ownership": e.ownership.value,
                    "park_strategy": e.park_strategy.value,
                    "rig_groups": sorted(e.rig_groups) if e.rig_groups is not None else None,
                    "independent_active": aid in self._independent_active,
                }
                for aid, e in self._adapters.items()
            }
            profiles = sorted(self._profiles.keys())
        return {
            "rigs": {rg: grp.status(refresh=refresh) for rg, grp in groups.items()},
            "adapters": adapters,
            "profiles": profiles,
        }

    def close(self) -> None:
        with self._registry_lock:
            groups = list(self._groups.values())
            indep = list(self._independent_active)
        for aid in indep:
            with self._registry_lock:
                entry = self._adapters.get(aid)
            if entry is not None:
                try:
                    entry.invoke_park("")
                except Exception:
                    log.exception("Failed to park independent adapter %s on close", aid)
        with self._registry_lock:
            self._independent_active.clear()
        for grp in groups:
            try:
                self.park_rig(grp.rig_group, force=True)
            except Exception:
                log.exception("Failed to park rig group %s on close", grp.rig_group)
            try:
                grp.arbiter.close()
            except Exception:
                log.exception("Failed to close arbiter for %s", grp.rig_group)
            try:
                grp.audio_hub.close()
            except Exception:
                log.exception("Failed to close audio hub for %s", grp.rig_group)
            try:
                grp.rig_control.close()
            except Exception:
                log.exception("Failed to close rig control for %s", grp.rig_group)
