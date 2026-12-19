"""CAT and PTT rig control backends for HOWLINK.

Provides a Hamlib rigctld TCP client, a glitch-free serial RTS/DTR PTT driver,
a thread-safe in-memory mock rig with fault injection, and a factory helper.
"""

from __future__ import annotations

from abc import ABC, abstractmethod
import atexit
import logging
import math
import socket
import threading
import time
from typing import Any, Callable
import weakref

from howlink.models import RigState

log = logging.getLogger(__name__)

VALID_MODES: frozenset[str] = frozenset(
    {
        "AM",
        "FM",
        "WFM",
        "USB",
        "LSB",
        "CW",
        "CWR",
        "PKTUSB",
        "PKTLSB",
        "PKTFM",
        "DIGU",
        "DIGL",
    }
)

_MAX_LINE_BYTES = 65536
_RECV_CHUNK = 4096
_RECONNECT_BACKOFF_S = 0.05
_FINALIZE_TIMEOUT_S = 0.5
_RPRT_OK = 0
_RPRT_ENAVAIL = -11


class RigError(RuntimeError):
    """Raised when a rig control operation fails."""

    def __init__(self, message: str = "", *, code: int | None = None) -> None:
        super().__init__(message)
        self.code = code


def db_to_s_meter(db: float | None) -> str:
    """Convert Hamlib STRENGTH dB (relative to S9) to an S-meter label.

    Maps -54..0 dB in 6 dB steps to S0..S9, >0 dB to S9+<n>, and None or
    non-finite values to "--".
    """
    if db is None:
        return "--"
    value = float(db)
    if not math.isfinite(value):
        return "--"
    if value > 0.0:
        over = int(round(value))
        return f"S9+{over}" if over > 0 else "S9"
    s_unit = int(round((value + 54.0) / 6.0))
    if s_unit < 0:
        s_unit = 0
    elif s_unit > 9:
        s_unit = 9
    return f"S{s_unit}"


def _validate_freq(hz: int) -> int:
    freq = int(hz)
    if freq <= 0:
        raise ValueError(f"Frequency must be positive Hz, got {hz!r}")
    return freq


def _validate_mode(mode: str, passband: int = 0) -> tuple[str, int]:
    norm = str(mode).strip().upper()
    if norm not in VALID_MODES:
        raise ValueError(
            f"Unsupported mode {mode!r}; expected one of {sorted(VALID_MODES)}"
        )
    pb = int(passband)
    if pb < 0:
        raise ValueError(f"Passband must be >= 0 Hz, got {passband!r}")
    return norm, pb


class _ProtocolError(RigError):
    """Internal non-retryable rigctld protocol error."""


def _parse_rprt(line: str) -> int | None:
    if line.startswith("RPRT "):
        raw = line[5:].strip()
        try:
            return int(raw)
        except ValueError as exc:
            raise _ProtocolError(f"Malformed RPRT reply: {line!r}") from exc
    return None


class RigControl(ABC):
    """Abstract base class for CAT and/or PTT transceiver control."""

    supports_cat: bool = True
    backend: str = "unknown"

    def __init__(self, *, rig_group: str = "") -> None:
        self.rig_group = rig_group
        self._lock = threading.RLock()
        self._profile_id: str = ""
        self._freq_hz: int = 0
        self._mode: str = "FM"
        self._passband_hz: int = 0
        self._ptt: bool = False
        self._strength_db: float | None = None
        self._connected: bool = False
        self._cat_synced: bool = False

    def __enter__(self) -> RigControl:
        if not self.is_connected():
            self.connect()
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> bool:
        self.close()
        return False

    @abstractmethod
    def connect(self) -> None:
        """Open the underlying control transport."""

    @abstractmethod
    def close(self) -> None:
        """Ensure PTT is released when possible and close the transport."""

    @abstractmethod
    def is_connected(self) -> bool:
        """Return True if the transport is currently open."""

    @abstractmethod
    def get_freq(self) -> int:
        """Return current operating frequency in Hz."""

    @abstractmethod
    def set_freq(self, hz: int) -> None:
        """Set operating frequency in Hz."""

    @abstractmethod
    def get_mode(self) -> tuple[str, int]:
        """Return (mode, passband_hz)."""

    @abstractmethod
    def set_mode(self, mode: str, passband: int = 0) -> None:
        """Set operating mode and optional passband width in Hz (0 = default)."""

    @abstractmethod
    def get_ptt(self) -> bool:
        """Query current PTT state."""

    @abstractmethod
    def set_ptt(self, on: bool) -> None:
        """Key (True) or unkey (False) the transceiver PTT."""

    @abstractmethod
    def get_strength(self) -> float | None:
        """Return signal strength in dB relative to S9, or None if unavailable."""

    def get_ptt_cached(self) -> bool:
        """Return the last known PTT state without performing I/O."""
        with self._lock:
            return self._ptt

    def snapshot(self, *, refresh: bool = False) -> RigState:
        """Return a RigState snapshot, optionally polling live CAT values."""
        with self._lock:
            if refresh and self.is_connected():
                try:
                    self.get_freq()
                    self.get_mode()
                    self.get_ptt()
                    self.get_strength()
                except RigError as exc:
                    log.debug("Rig snapshot refresh failed (%s): %s", self.backend, exc)
            state_label = (
                "tx"
                if self._ptt
                else ("rx" if self._connected else "disconnected")
            )
            return RigState(
                rig_group=self.rig_group,
                profile_id=self._profile_id,
                owner_id="",
                state=state_label,
                freq_hz=self._freq_hz,
                mode=self._mode,
                passband_hz=self._passband_hz,
                ptt=self._ptt,
                strength_db=self._strength_db,
                s_meter=db_to_s_meter(self._strength_db),
                connected=self._connected,
                supports_cat=self.supports_cat,
                cat_synced=self._cat_synced,
                backend=self.backend,
                updated_at=time.time(),
            )


class _RigctldHandle:
    """Cycle-free socket and unkey state shared with finalizers and atexit."""

    __slots__ = ("host", "port", "timeout", "lock", "sock", "may_be_keyed", "closed")

    def __init__(self, host: str, port: int, timeout: float) -> None:
        self.host = host
        self.port = port
        self.timeout = timeout
        self.lock = threading.Lock()
        self.sock: socket.socket | None = None
        self.may_be_keyed: bool = False
        self.closed: bool = False


def _send_emergency_unkey(handle: _RigctldHandle) -> None:
    """Best-effort T 0 unkey without holding a strong reference to RigctldClient."""
    with handle.lock:
        if handle.closed:
            return
        handle.closed = True
        sock = handle.sock
        handle.sock = None
        need_unkey = handle.may_be_keyed
    if need_unkey:
        timeout = min(max(handle.timeout, 0.1), _FINALIZE_TIMEOUT_S)
        try:
            if sock is None:
                sock = socket.create_connection((handle.host, handle.port), timeout=timeout)
            else:
                sock.settimeout(timeout)
            sock.sendall(b"T 0\n")
            try:
                sock.recv(64)
            except OSError:
                pass
            handle.may_be_keyed = False
        except OSError:
            log.debug(
                "Finalizer unkey failed for rigctld %s:%s", handle.host, handle.port
            )
    if sock is not None:
        try:
            sock.close()
        except OSError:
            pass


class RigctldClient(RigControl):
    """TCP client speaking the Hamlib rigctld line protocol."""

    supports_cat: bool = True
    backend: str = "rigctld"

    def __init__(
        self,
        host: str = "127.0.0.1",
        port: int = 4532,
        timeout: float = 1.5,
        ptt_mode: int = 1,
        *,
        rig_group: str = "",
        auto_connect: bool = False,
    ) -> None:
        super().__init__(rig_group=rig_group)
        if ptt_mode not in (1, 2, 3):
            raise ValueError(f"ptt_mode must be 1, 2, or 3; got {ptt_mode!r}")
        self.host = str(host)
        self.port = int(port)
        self.timeout = float(timeout)
        self.ptt_mode = int(ptt_mode)
        self._rx_buf = bytearray()
        self._explicitly_closed = False
        self._handle = _RigctldHandle(self.host, self.port, self.timeout)
        self._finalizer = weakref.finalize(self, _send_emergency_unkey, self._handle)
        self._atexit_cb: Callable[[], None] = self._make_atexit_cb()
        atexit.register(self._atexit_cb)
        if auto_connect:
            self.connect()

    @property
    def _may_be_keyed(self) -> bool:
        return self._handle.may_be_keyed

    @_may_be_keyed.setter
    def _may_be_keyed(self, value: bool) -> None:
        self._handle.may_be_keyed = bool(value)

    def _make_atexit_cb(self) -> Callable[[], None]:
        ref = weakref.ref(self)

        def _on_exit() -> None:
            client = ref()
            if client is not None:
                try:
                    client.close()
                except Exception:
                    pass

        return _on_exit

    def _reregister_safety(self) -> None:
        with self._handle.lock:
            self._handle.closed = False
        if not self._finalizer.alive:
            self._finalizer = weakref.finalize(
                self, _send_emergency_unkey, self._handle
            )
        try:
            atexit.unregister(self._atexit_cb)
        except Exception:
            pass
        atexit.register(self._atexit_cb)

    def _connect_locked(self, *, mark_open: bool = True) -> None:
        self._close_sock_locked()
        try:
            sock = socket.create_connection(
                (self.host, self.port), timeout=self.timeout
            )
            sock.settimeout(self.timeout)
            try:
                sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            except OSError:
                pass
        except OSError as exc:
            self._connected = False
            raise RigError(
                f"Failed to connect to rigctld at {self.host}:{self.port}: {exc}"
            ) from exc
        with self._handle.lock:
            self._handle.sock = sock
            if mark_open:
                self._handle.closed = False
        self._rx_buf.clear()
        self._connected = True
        if mark_open:
            self._explicitly_closed = False

    def _close_sock_locked(self) -> None:
        with self._handle.lock:
            sock = self._handle.sock
            self._handle.sock = None
        if sock is not None:
            try:
                sock.close()
            except OSError:
                pass
        self._rx_buf.clear()
        self._connected = False

    def connect(self) -> None:
        with self._lock:
            self._reregister_safety()
            self._connect_locked()

    def close(self) -> None:
        with self._lock:
            self._explicitly_closed = True
            if self._may_be_keyed:
                try:
                    self._set_ptt_locked(False, allow_closed=True)
                except RigError as exc:
                    log.warning(
                        "Failed to unkey rigctld %s:%s during close: %s",
                        self.host,
                        self.port,
                        exc,
                    )
            self._close_sock_locked()
            with self._handle.lock:
                self._handle.closed = True
            if self._finalizer.alive:
                self._finalizer.detach()
            try:
                atexit.unregister(self._atexit_cb)
            except Exception:
                pass

    def is_connected(self) -> bool:
        with self._lock:
            return self._connected and self._handle.sock is not None

    def _readline_locked(self) -> str:
        sock = self._handle.sock
        if sock is None:
            raise RigError("rigctld socket is not connected")
        while True:
            nl = self._rx_buf.find(b"\n")
            if nl != -1:
                raw = bytes(self._rx_buf[:nl])
                del self._rx_buf[: nl + 1]
                return raw.rstrip(b"\r").decode("ascii", errors="replace")
            if len(self._rx_buf) > _MAX_LINE_BYTES:
                raise _ProtocolError("rigctld reply exceeded maximum line length")
            chunk = sock.recv(_RECV_CHUNK)
            if not chunk:
                raise ConnectionError("rigctld closed connection (EOF)")
            self._rx_buf.extend(chunk)

    def _transact_locked(
        self,
        cmd: str,
        *,
        expected_lines: int = 1,
        max_reconnects: int = 1,
        allow_rprt_codes: frozenset[int] = frozenset(),
        is_set_cmd: bool = False,
        allow_closed: bool = False,
    ) -> list[str]:
        if self._explicitly_closed and not allow_closed:
            raise RigError("RigctldClient is closed")
        payload = cmd.encode("ascii")
        last_exc: Exception | None = None
        for attempt in range(max_reconnects + 1):
            try:
                if self._handle.sock is None:
                    self._connect_locked(mark_open=not allow_closed)
                sock = self._handle.sock
                assert sock is not None
                sock.sendall(payload)
                first = self._readline_locked()
                rprt = _parse_rprt(first)
                if rprt is not None:
                    if is_set_cmd:
                        if rprt == _RPRT_OK or rprt in allow_rprt_codes:
                            return [first]
                        raise _ProtocolError(
                            f"rigctld command {cmd.strip()!r} failed: RPRT {rprt}",
                            code=rprt,
                        )
                    if rprt in allow_rprt_codes:
                        return [first]
                    raise _ProtocolError(
                        f"rigctld command {cmd.strip()!r} failed: RPRT {rprt}",
                        code=rprt,
                    )
                if is_set_cmd:
                    raise _ProtocolError(
                        f"Unexpected non-RPRT reply for {cmd.strip()!r}: {first!r}"
                    )
                lines = [first]
                for _ in range(expected_lines - 1):
                    lines.append(self._readline_locked())
                return lines
            except _ProtocolError as exc:
                if exc.code is None:
                    self._close_sock_locked()
                raise
            except RigError as exc:
                last_exc = exc
                self._close_sock_locked()
            except OSError as exc:
                last_exc = exc
                self._close_sock_locked()
            if attempt < max_reconnects:
                time.sleep(_RECONNECT_BACKOFF_S)
        raise RigError(
            f"rigctld command {cmd.strip()!r} failed after "
            f"{max_reconnects + 1} attempts: {last_exc}"
        ) from last_exc

    def get_freq(self) -> int:
        with self._lock:
            lines = self._transact_locked("f\n", expected_lines=1, max_reconnects=1)
            raw = lines[0].strip()
            try:
                freq = int(raw)
            except ValueError as exc:
                raise RigError(f"Invalid frequency reply: {raw!r}") from exc
            self._freq_hz = freq
            self._cat_synced = True
            return freq

    def set_freq(self, hz: int) -> None:
        freq = _validate_freq(hz)
        with self._lock:
            self._transact_locked(
                f"F {freq}\n", is_set_cmd=True, max_reconnects=1
            )
            self._freq_hz = freq
            self._cat_synced = True

    def get_mode(self) -> tuple[str, int]:
        with self._lock:
            lines = self._transact_locked("m\n", expected_lines=2, max_reconnects=1)
            mode = lines[0].strip().upper()
            try:
                passband = int(lines[1].strip())
            except ValueError as exc:
                raise RigError(f"Invalid passband reply: {lines[1]!r}") from exc
            self._mode = mode
            self._passband_hz = passband
            self._cat_synced = True
            return (mode, passband)

    def set_mode(self, mode: str, passband: int = 0) -> None:
        norm, pb = _validate_mode(mode, passband)
        with self._lock:
            self._transact_locked(
                f"M {norm} {pb}\n", is_set_cmd=True, max_reconnects=1
            )
            self._mode = norm
            self._passband_hz = pb
            self._cat_synced = True

    def get_ptt(self) -> bool:
        with self._lock:
            lines = self._transact_locked("t\n", expected_lines=1, max_reconnects=1)
            raw = lines[0].strip()
            try:
                val = int(raw)
            except ValueError as exc:
                raise RigError(f"Invalid PTT reply: {raw!r}") from exc
            ptt = val != 0
            self._ptt = ptt
            self._may_be_keyed = ptt
            return ptt

    def _set_ptt_locked(self, on: bool, *, allow_closed: bool = False) -> None:
        if on:
            self._may_be_keyed = True
            self._transact_locked(
                f"T {self.ptt_mode}\n",
                is_set_cmd=True,
                max_reconnects=1,
                allow_closed=allow_closed,
            )
            self._ptt = True
        else:
            self._transact_locked(
                "T 0\n",
                is_set_cmd=True,
                max_reconnects=3,
                allow_closed=allow_closed,
            )
            self._ptt = False
            self._may_be_keyed = False

    def set_ptt(self, on: bool) -> None:
        with self._lock:
            self._set_ptt_locked(bool(on))

    def get_strength(self) -> float | None:
        with self._lock:
            lines = self._transact_locked(
                "l STRENGTH\n",
                expected_lines=1,
                max_reconnects=1,
                allow_rprt_codes=frozenset({_RPRT_ENAVAIL}),
            )
            rprt = _parse_rprt(lines[0])
            if rprt == _RPRT_ENAVAIL:
                self._strength_db = None
                return None
            raw = lines[0].strip()
            try:
                strength = float(raw)
            except ValueError as exc:
                raise RigError(f"Invalid STRENGTH reply: {raw!r}") from exc
            self._strength_db = strength
            return strength


class MockRigControl(RigControl):
    """Thread-safe in-memory mock transceiver with fault injection."""

    supports_cat: bool = True
    backend: str = "mock"

    def __init__(
        self,
        *,
        rig_group: str = "",
        freq_hz: int = 145_050_000,
        mode: str = "FM",
        passband_hz: int = 12500,
        strength_db: float | None = -54.0,
        sim_channel: Any = None,
        auto_connect: bool = True,
    ) -> None:
        super().__init__(rig_group=rig_group)
        norm_mode, pb = _validate_mode(mode, passband_hz)
        self._freq_hz = _validate_freq(freq_hz)
        self._mode = norm_mode
        self._passband_hz = pb
        self._ptt = False
        self._strength_db = strength_db
        self._cat_synced = True
        self._connected = bool(auto_connect)
        self._sim_channel = sim_channel
        self._faults: dict[str, tuple[BaseException, int | None]] = {}

    def attach_sim_channel(self, sim_channel: Any) -> None:
        """Link a SimAudioChannel whose signal level drives get_strength()."""
        with self._lock:
            self._sim_channel = sim_channel

    def set_strength_db(self, db: float | None) -> None:
        """Update simulated S-meter strength in dB relative to S9."""
        with self._lock:
            self._strength_db = None if db is None else float(db)

    def inject_error(
        self,
        method: str,
        exc: BaseException | None,
        *,
        count: int | None = 1,
    ) -> None:
        """Inject an exception to be raised on calls to ``method``.

        Pass ``exc=None`` to clear the fault. ``count=None`` persists until
        cleared; positive integers fire that many times.
        """
        with self._lock:
            if exc is None:
                self._faults.pop(method, None)
                return
            if count is not None and count <= 0:
                self._faults.pop(method, None)
                return
            self._faults[method] = (exc, count)

    def clear_errors(self) -> None:
        with self._lock:
            self._faults.clear()

    def simulate_disconnect(self) -> None:
        """Simulate an unexpected CAT/transport disconnect."""
        with self._lock:
            self._connected = False

    def _maybe_raise_locked(self, method: str) -> None:
        entry = self._faults.get(method)
        if entry is None:
            return
        exc, remaining = entry
        if remaining is not None:
            if remaining <= 1:
                self._faults.pop(method, None)
            else:
                self._faults[method] = (exc, remaining - 1)
        raise exc

    def _require_connected_locked(self) -> None:
        if not self._connected:
            raise RigError("Mock rig is disconnected")

    def connect(self) -> None:
        with self._lock:
            self._maybe_raise_locked("connect")
            self._connected = True

    def close(self) -> None:
        with self._lock:
            self._ptt = False
            self._connected = False

    def is_connected(self) -> bool:
        with self._lock:
            return self._connected

    def get_freq(self) -> int:
        with self._lock:
            self._maybe_raise_locked("get_freq")
            self._require_connected_locked()
            return self._freq_hz

    def set_freq(self, hz: int) -> None:
        freq = _validate_freq(hz)
        with self._lock:
            self._maybe_raise_locked("set_freq")
            self._require_connected_locked()
            self._freq_hz = freq
            self._cat_synced = True

    def get_mode(self) -> tuple[str, int]:
        with self._lock:
            self._maybe_raise_locked("get_mode")
            self._require_connected_locked()
            return (self._mode, self._passband_hz)

    def set_mode(self, mode: str, passband: int = 0) -> None:
        norm, pb = _validate_mode(mode, passband)
        with self._lock:
            self._maybe_raise_locked("set_mode")
            self._require_connected_locked()
            self._mode = norm
            self._passband_hz = pb
            self._cat_synced = True

    def get_ptt(self) -> bool:
        with self._lock:
            self._maybe_raise_locked("get_ptt")
            self._require_connected_locked()
            return self._ptt

    def set_ptt(self, on: bool) -> None:
        with self._lock:
            self._maybe_raise_locked("set_ptt")
            self._require_connected_locked()
            self._ptt = bool(on)

    def get_strength(self) -> float | None:
        with self._lock:
            self._maybe_raise_locked("get_strength")
            self._require_connected_locked()
            chan = self._sim_channel
        if chan is not None and hasattr(chan, "current_strength_db"):
            raw = chan.current_strength_db
            with self._lock:
                self._strength_db = None if raw is None else float(raw)
                return self._strength_db
        with self._lock:
            return self._strength_db


class _SerialPttHandle:
    """Cycle-free serial port state shared with finalizer and atexit."""

    __slots__ = ("port", "pin", "invert", "lock", "ser", "closed")

    def __init__(self, port: str, pin: str, invert: bool) -> None:
        self.port = port
        self.pin = pin
        self.invert = invert
        self.lock = threading.Lock()
        self.ser: Any = None
        self.closed = False


def _finalize_serial_ptt(handle: _SerialPttHandle) -> None:
    with handle.lock:
        if handle.closed:
            return
        handle.closed = True
        ser = handle.ser
        handle.ser = None
    if ser is not None:
        try:
            setattr(ser, handle.pin, bool(handle.invert))
        except Exception:
            pass
        try:
            ser.close()
        except Exception:
            pass


class SerialPttRigControl(RigControl):
    """Serial RTS/DTR PTT-only transceiver control without CAT."""

    supports_cat: bool = False

    def __init__(
        self,
        port: str,
        pin: str = "rts",
        *,
        invert: bool = False,
        baudrate: int = 9600,
        freq_hz: int = 145_050_000,
        mode: str = "FM",
        passband_hz: int = 12500,
        rig_group: str = "",
        auto_connect: bool = False,
    ) -> None:
        norm_pin = str(pin).strip().lower()
        if norm_pin not in ("rts", "dtr"):
            raise ValueError(f"pin must be 'rts' or 'dtr'; got {pin!r}")
        super().__init__(rig_group=rig_group)
        norm_mode, pb = _validate_mode(mode, passband_hz)
        self.port = str(port)
        self.pin = norm_pin
        self.invert = bool(invert)
        self.baudrate = int(baudrate)
        self.backend = f"serial_{norm_pin}"
        self._freq_hz = _validate_freq(freq_hz)
        self._mode = norm_mode
        self._passband_hz = pb
        self._cat_synced = False
        self._handle = _SerialPttHandle(self.port, self.pin, self.invert)
        self._finalizer = weakref.finalize(self, _finalize_serial_ptt, self._handle)
        self._atexit_cb = self._make_atexit_cb()
        atexit.register(self._atexit_cb)
        if auto_connect:
            self.connect()

    def _make_atexit_cb(self) -> Callable[[], None]:
        ref = weakref.ref(self)

        def _on_exit() -> None:
            rig = ref()
            if rig is not None:
                try:
                    rig.close()
                except Exception:
                    pass

        return _on_exit

    def _pin_level(self, ptt_on: bool) -> bool:
        return (not ptt_on) if self.invert else bool(ptt_on)

    def _apply_pin_locked(self, ser: Any, ptt_on: bool) -> None:
        level = self._pin_level(ptt_on)
        setattr(ser, self.pin, level)

    def connect(self) -> None:
        with self._lock:
            if self._connected and self._handle.ser is not None:
                return
            import serial  # Lazy import per design requirement.

            inactive = self._pin_level(False)
            ser = serial.Serial()
            ser.port = self.port
            ser.baudrate = self.baudrate
            ser.rtscts = False
            ser.dsrdtr = False
            # Pre-assert safe levels before open() because pyserial defaults both to True.
            ser.rts = inactive if self.pin == "rts" else False
            ser.dtr = inactive if self.pin == "dtr" else False
            try:
                ser.open()
                self._apply_pin_locked(ser, False)
            except Exception as exc:
                try:
                    ser.close()
                except Exception:
                    pass
                raise RigError(
                    f"Failed to open serial PTT port {self.port} ({self.pin}): {exc}"
                ) from exc
            with self._handle.lock:
                self._handle.ser = ser
                self._handle.closed = False
            if not self._finalizer.alive:
                self._finalizer = weakref.finalize(
                    self, _finalize_serial_ptt, self._handle
                )
            try:
                atexit.unregister(self._atexit_cb)
            except Exception:
                pass
            atexit.register(self._atexit_cb)
            self._ptt = False
            self._connected = True
            self._cat_synced = False

    def close(self) -> None:
        with self._lock:
            with self._handle.lock:
                ser = self._handle.ser
                self._handle.ser = None
                self._handle.closed = True
            if ser is not None:
                try:
                    self._apply_pin_locked(ser, False)
                except Exception as exc:
                    log.warning(
                        "Failed to unkey serial PTT %s (%s) on close: %s",
                        self.port,
                        self.pin,
                        exc,
                    )
                try:
                    ser.close()
                except Exception:
                    pass
            if self._finalizer.alive:
                self._finalizer.detach()
            try:
                atexit.unregister(self._atexit_cb)
            except Exception:
                pass
            self._ptt = False
            self._connected = False

    def is_connected(self) -> bool:
        with self._lock:
            return self._connected and self._handle.ser is not None

    def get_freq(self) -> int:
        with self._lock:
            return self._freq_hz

    def set_freq(self, hz: int) -> None:
        freq = _validate_freq(hz)
        with self._lock:
            self._freq_hz = freq
            self._cat_synced = False

    def get_mode(self) -> tuple[str, int]:
        with self._lock:
            return (self._mode, self._passband_hz)

    def set_mode(self, mode: str, passband: int = 0) -> None:
        norm, pb = _validate_mode(mode, passband)
        with self._lock:
            self._mode = norm
            self._passband_hz = pb
            self._cat_synced = False

    def get_ptt(self) -> bool:
        with self._lock:
            return self._ptt

    def set_ptt(self, on: bool) -> None:
        with self._lock:
            ser = self._handle.ser
            if not self._connected or ser is None:
                raise RigError(f"Serial PTT port {self.port} is not connected")
            try:
                self._apply_pin_locked(ser, bool(on))
            except Exception as exc:
                raise RigError(
                    f"Failed to set {self.pin.upper()}={on} on {self.port}: {exc}"
                ) from exc
            self._ptt = bool(on)

    def get_strength(self) -> float | None:
        return None


def create_rig_control(cfg: dict[str, Any]) -> RigControl:
    """Instantiate a RigControl backend from a configuration dictionary.

    Supported ``backend`` (or ``type``) values:
    ``"rigctld"``, ``"mock"``, ``"serial_rts"``, ``"serial_dtr"``, ``"auto"``.
    """
    backend = str(cfg.get("backend") or cfg.get("type") or "auto").strip().lower()
    rig_group = str(cfg.get("rig_group", ""))

    if backend == "rigctld":
        return RigctldClient(
            host=str(cfg.get("host", "127.0.0.1")),
            port=int(cfg.get("port", 4532)),
            timeout=float(cfg.get("timeout", 1.5)),
            ptt_mode=int(cfg.get("ptt_mode", 1)),
            rig_group=rig_group,
            auto_connect=bool(cfg.get("auto_connect", False)),
        )

    if backend == "mock":
        return MockRigControl(
            rig_group=rig_group,
            freq_hz=int(cfg.get("freq_hz", 145_050_000)),
            mode=str(cfg.get("mode", "FM")),
            passband_hz=int(cfg.get("passband_hz", 12500)),
            strength_db=cfg.get("strength_db", -54.0),
            sim_channel=cfg.get("sim_channel"),
            auto_connect=bool(cfg.get("auto_connect", True)),
        )

    if backend in ("serial_rts", "serial_dtr"):
        pin = "rts" if backend == "serial_rts" else "dtr"
        port = cfg.get("serial_port") or cfg.get("port")
        if not port:
            raise ValueError(f"{backend} backend requires 'port' or 'serial_port'")
        return SerialPttRigControl(
            port=str(port),
            pin=pin,
            invert=bool(cfg.get("invert", False)),
            baudrate=int(cfg.get("baudrate", 9600)),
            freq_hz=int(cfg.get("freq_hz", 145_050_000)),
            mode=str(cfg.get("mode", "FM")),
            passband_hz=int(cfg.get("passband_hz", 12500)),
            rig_group=rig_group,
            auto_connect=bool(cfg.get("auto_connect", False)),
        )

    if backend == "auto":
        host = str(cfg.get("host", "127.0.0.1"))
        raw_port = cfg.get("rigctld_port", cfg.get("port", 4532))
        if isinstance(raw_port, int) or (
            isinstance(raw_port, str) and raw_port.isdigit()
        ):
            tcp_port = int(raw_port)
            probe_timeout = min(float(cfg.get("timeout", 1.5)), 0.5)
            client = RigctldClient(
                host=host,
                port=tcp_port,
                timeout=probe_timeout,
                ptt_mode=int(cfg.get("ptt_mode", 1)),
                rig_group=rig_group,
                auto_connect=False,
            )
            try:
                client.connect()
                client.get_freq()
                client.timeout = float(cfg.get("timeout", 1.5))
                if client._handle.sock is not None:
                    client._handle.sock.settimeout(client.timeout)
                client._handle.timeout = client.timeout
                return client
            except RigError as exc:
                log.debug("auto backend rigctld probe failed (%s:%s): %s", host, tcp_port, exc)
                client.close()

        serial_port = cfg.get("serial_port") or (
            raw_port if isinstance(raw_port, str) and not raw_port.isdigit() else None
        )
        if serial_port:
            pin = str(cfg.get("pin", "rts")).strip().lower()
            serial_rig = SerialPttRigControl(
                port=str(serial_port),
                pin=pin,
                invert=bool(cfg.get("invert", False)),
                baudrate=int(cfg.get("baudrate", 9600)),
                freq_hz=int(cfg.get("freq_hz", 145_050_000)),
                mode=str(cfg.get("mode", "FM")),
                passband_hz=int(cfg.get("passband_hz", 12500)),
                rig_group=rig_group,
                auto_connect=False,
            )
            try:
                serial_rig.connect()
                return serial_rig
            except RigError as exc:
                log.debug("auto backend serial probe failed (%s): %s", serial_port, exc)
                serial_rig.close()

        log.warning(
            "No rigctld or serial PTT detected for rig_group=%r; falling back to MockRigControl",
            rig_group,
        )
        return MockRigControl(
            rig_group=rig_group,
            freq_hz=int(cfg.get("freq_hz", 145_050_000)),
            mode=str(cfg.get("mode", "FM")),
            passband_hz=int(cfg.get("passband_hz", 12500)),
            strength_db=cfg.get("strength_db", -54.0),
            sim_channel=cfg.get("sim_channel"),
            auto_connect=True,
        )

    raise ValueError(f"Unknown rig backend: {backend!r}")
