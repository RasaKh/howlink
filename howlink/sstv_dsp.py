"""Clean-room SSTV DSP engine for HOWLINK.

Implements Robot 8 B/W (VIS 0x02), FASTBW (64x48 continuous grayscale, no VIS),
and Robot 36 color (VIS 0x08) modulation, demodulation, PNG encode/decode,
image resizing, test pattern generation, and channel impairment simulation.

Runtime dependencies: ``numpy`` and Python standard library only.
``PIL`` (Pillow) is strictly optional and only used as a convenience fallback
for non-PNG image decoding and interlaced PNG files.
"""

from __future__ import annotations

from collections import deque
from dataclasses import dataclass
import io
import math
import os
import struct
from typing import Callable, Deque, Dict, List, Optional, Tuple, Union
import zlib

import numpy as np

try:  # Optional convenience dependency only.
    from PIL import Image as _PILImage  # type: ignore
except Exception:  # pragma: no cover - PIL is optional
    _PILImage = None

# ---------------------------------------------------------------------------
# SSTV frequencies and mode specifications
# ---------------------------------------------------------------------------

FREQ_LEADER = 1900.0
FREQ_SYNC = 1200.0
FREQ_PORCH = 1500.0
FREQ_BLACK = 1500.0
FREQ_WHITE = 2300.0
FREQ_VIS_ONE = 1100.0
FREQ_VIS_ZERO = 1300.0
FREQ_SEP_EVEN_CR = 1500.0
FREQ_SEP_ODD_CB = 2300.0
FREQ_CHROMA_PORCH = 1900.0

VIS_LEADER_MS = 300.0
VIS_BREAK_MS = 10.0
VIS_BIT_MS = 30.0
# Total VIS duration = 300 + 10 + 300 + 30 + 8*30 + 30 = 910 ms (0.910 s)
VIS_TOTAL_MS = VIS_LEADER_MS + VIS_BREAK_MS + VIS_LEADER_MS + 10.0 * VIS_BIT_MS


@dataclass(frozen=True)
class SstvModeSpec:
    """Timing and geometry specification for an SSTV mode."""

    name: str
    vis_code: Optional[int]
    width: int
    height: int
    color: bool
    sync_ms: float
    porch_ms: float
    scan_ms: float
    # Frame-level vertical sync (used by fastbw).
    v_sync_ms: float = 0.0
    v_porch_ms: float = 0.0
    # Chroma segment timings (used by robot36).
    sep_ms: float = 0.0
    chroma_porch_ms: float = 0.0
    chroma_scan_ms: float = 0.0

    @property
    def line_ms(self) -> float:
        return (
            self.sync_ms
            + self.porch_ms
            + self.scan_ms
            + self.sep_ms
            + self.chroma_porch_ms
            + self.chroma_scan_ms
        )

    @property
    def image_duration_s(self) -> float:
        return (self.v_sync_ms + self.v_porch_ms + self.height * self.line_ms) * 1e-3

    def total_duration_s(self, include_vis: bool = True) -> float:
        vis_s = (VIS_TOTAL_MS * 1e-3) if (include_vis and self.vis_code is not None) else 0.0
        return vis_s + self.image_duration_s


MODES: Dict[str, SstvModeSpec] = {
    "robot8bw": SstvModeSpec(
        name="robot8bw",
        vis_code=0x02,
        width=160,
        height=120,
        color=False,
        sync_ms=9.5,
        # Exact 1.1666... ms gives 66.6666... ms/line and 8.000 s per 120-line image.
        porch_ms=(200.0 / 3.0) - 9.5 - 56.0,
        scan_ms=56.0,
    ),
    "fastbw": SstvModeSpec(
        name="fastbw",
        vis_code=None,
        width=64,
        height=48,
        color=False,
        v_sync_ms=30.0,
        v_porch_ms=2.0,
        sync_ms=4.0,
        porch_ms=0.0,
        scan_ms=20.0,
    ),
    "robot36": SstvModeSpec(
        name="robot36",
        vis_code=0x08,
        width=320,
        height=240,
        color=True,
        sync_ms=9.0,
        porch_ms=3.0,
        scan_ms=88.0,
        sep_ms=4.5,
        chroma_porch_ms=1.5,
        chroma_scan_ms=44.0,
    ),
}

VIS_TO_MODE: Dict[int, str] = {
    spec.vis_code: name for name, spec in MODES.items() if spec.vis_code is not None
}


@dataclass
class DecodedScanline:
    """Progressive scanline emitted by :class:`SstvDemodulator`."""

    frame_id: int
    mode: str
    line: int
    total_lines: int
    pixels: np.ndarray  # (W,) uint8 for grayscale, (W, 3) uint8 for RGB
    sync_locked: bool
    slant_ppm: float
    snr_est_db: float


@dataclass
class DecodedFrame:
    """Finalized SSTV frame emitted by :class:`SstvDemodulator`."""

    frame_id: int
    mode: str
    image: np.ndarray  # (H, W) uint8 for grayscale, (H, W, 3) uint8 for RGB
    width: int
    height: int
    color: bool
    vis_code: Optional[int]
    slant_ppm: float
    snr_est_db: float
    sync_locked_lines: int
    total_lines: int

    def to_png(self) -> bytes:
        """Encode the decoded image as PNG bytes."""
        return encode_png(self.image)


def get_mode_spec(mode: str) -> SstvModeSpec:
    """Look up an SSTV mode specification by name (case-insensitive)."""
    key = mode.strip().lower()
    if key not in MODES:
        supported = ", ".join(sorted(MODES))
        raise ValueError(f"Unsupported SSTV mode {mode!r}; expected one of: {supported}")
    return MODES[key]


# ---------------------------------------------------------------------------
# Color conversion and resampling helpers
# ---------------------------------------------------------------------------

def _rgb_to_gray(arr: np.ndarray) -> np.ndarray:
    if arr.ndim == 2:
        return arr.astype(np.float32)
    if arr.ndim == 3 and arr.shape[2] in (1, 2):
        return arr[:, :, 0].astype(np.float32)
    rgb = arr[:, :, :3].astype(np.float32)
    return 0.299 * rgb[:, :, 0] + 0.587 * rgb[:, :, 1] + 0.114 * rgb[:, :, 2]


def _ensure_rgb(arr: np.ndarray) -> np.ndarray:
    if arr.ndim == 2:
        g = arr.astype(np.float32)
        return np.stack([g, g, g], axis=2)
    if arr.ndim == 3 and arr.shape[2] in (1, 2):
        g = arr[:, :, 0].astype(np.float32)
        return np.stack([g, g, g], axis=2)
    if arr.ndim == 3 and arr.shape[2] >= 3:
        return arr[:, :, :3].astype(np.float32)
    raise ValueError(f"Unsupported image shape {arr.shape!r}")


def _rgb_to_ycbcr(rgb: np.ndarray) -> Tuple[np.ndarray, np.ndarray, np.ndarray]:
    """Full-range BT.601 RGB (0..255) -> (Y, Cr, Cb) (0..255)."""
    r = rgb[:, :, 0].astype(np.float32)
    g = rgb[:, :, 1].astype(np.float32)
    b = rgb[:, :, 2].astype(np.float32)
    y = np.clip(0.299 * r + 0.587 * g + 0.114 * b, 0.0, 255.0)
    cr = np.clip(128.0 + 0.5 * r - 0.418688 * g - 0.081312 * b, 0.0, 255.0)
    cb = np.clip(128.0 - 0.168736 * r - 0.331264 * g + 0.5 * b, 0.0, 255.0)
    return y, cr, cb


def _ycbcr_to_rgb(y: np.ndarray, cr: np.ndarray, cb: np.ndarray) -> np.ndarray:
    """Full-range BT.601 (Y, Cr, Cb) (0..255) -> RGB uint8."""
    yf = y.astype(np.float32)
    crf = cr.astype(np.float32) - 128.0
    cbf = cb.astype(np.float32) - 128.0
    r = np.clip(yf + 1.402 * crf, 0.0, 255.0)
    g = np.clip(yf - 0.344136 * cbf - 0.714136 * crf, 0.0, 255.0)
    b = np.clip(yf + 1.772 * cbf, 0.0, 255.0)
    return np.rint(np.stack([r, g, b], axis=-1)).astype(np.uint8)


def _resize_bilinear(arr: np.ndarray, width: int, height: int) -> np.ndarray:
    """Pure-numpy pixel-center aligned bilinear resizer for 2D or 3D arrays."""
    if width <= 0 or height <= 0:
        raise ValueError("Target width and height must be positive")
    src = arr.astype(np.float32, copy=False)
    src_h, src_w = src.shape[:2]
    if src_h == height and src_w == width:
        return src.copy()

    ys = (np.arange(height, dtype=np.float32) + 0.5) * (src_h / float(height)) - 0.5
    xs = (np.arange(width, dtype=np.float32) + 0.5) * (src_w / float(width)) - 0.5
    ys = np.clip(ys, 0.0, max(0.0, float(src_h - 1)))
    xs = np.clip(xs, 0.0, max(0.0, float(src_w - 1)))

    y0 = np.floor(ys).astype(np.int32)
    x0 = np.floor(xs).astype(np.int32)
    y1 = np.minimum(y0 + 1, src_h - 1)
    x1 = np.minimum(x0 + 1, src_w - 1)

    wy = ys - y0
    wx = xs - x0

    if src.ndim == 3:
        wy = wy[:, None, None]
        wx = wx[None, :, None]
        top = src[y0[:, None], x0[None, :], :] * (1.0 - wx) + src[y0[:, None], x1[None, :], :] * wx
        bot = src[y1[:, None], x0[None, :], :] * (1.0 - wx) + src[y1[:, None], x1[None, :], :] * wx
        return top * (1.0 - wy) + bot * wy

    wy = wy[:, None]
    wx = wx[None, :]
    top = src[y0[:, None], x0[None, :]] * (1.0 - wx) + src[y0[:, None], x1[None, :]] * wx
    bot = src[y1[:, None], x0[None, :]] * (1.0 - wx) + src[y1[:, None], x1[None, :]] * wx
    return top * (1.0 - wy) + bot * wy


def _catmull_rom_resample(samples: np.ndarray, positions: np.ndarray) -> np.ndarray:
    """4-point Catmull-Rom cubic interpolation for fractional resampling."""
    n = len(samples)
    if n == 0 or len(positions) == 0:
        return np.zeros(len(positions), dtype=np.float32)
    if n < 4:
        return np.interp(positions, np.arange(n, dtype=np.float64), samples).astype(np.float32)

    idx = np.floor(positions).astype(np.int64)
    t = positions - idx
    i0 = np.clip(idx - 1, 0, n - 1)
    i1 = np.clip(idx, 0, n - 1)
    i2 = np.clip(idx + 1, 0, n - 1)
    i3 = np.clip(idx + 2, 0, n - 1)

    p0 = samples[i0].astype(np.float64)
    p1 = samples[i1].astype(np.float64)
    p2 = samples[i2].astype(np.float64)
    p3 = samples[i3].astype(np.float64)

    t2 = t * t
    t3 = t2 * t
    out = 0.5 * (
        (2.0 * p1)
        + (-p0 + p2) * t
        + (2.0 * p0 - 5.0 * p1 + 4.0 * p2 - p3) * t2
        + (-p0 + 3.0 * p1 - 3.0 * p2 + p3) * t3
    )
    return out.astype(np.float32)


# ---------------------------------------------------------------------------
# Pure stdlib PNG encoder and decoder
# ---------------------------------------------------------------------------

_PNG_SIGNATURE = b"\x89PNG\r\n\x1a\n"


def _png_chunk(chunk_type: bytes, data: bytes) -> bytes:
    crc = zlib.crc32(chunk_type)
    crc = zlib.crc32(data, crc) & 0xFFFFFFFF
    return struct.pack(">I", len(data)) + chunk_type + data + struct.pack(">I", crc)


def encode_png(arr: np.ndarray, *, compress_level: int = 6) -> bytes:
    """Encode a 2D grayscale or 3D RGB/RGBA numpy array as 8-bit PNG bytes."""
    data = np.asarray(arr)
    if data.ndim == 3 and data.shape[2] == 1:
        data = data[:, :, 0]
    if data.dtype != np.uint8:
        data = np.rint(np.clip(data, 0.0, 255.0)).astype(np.uint8)
    data = np.ascontiguousarray(data)

    if data.ndim == 2:
        height, width = data.shape
        color_type = 0
        raw_rows = data
    elif data.ndim == 3 and data.shape[2] == 2:
        height, width, _ = data.shape
        color_type = 4
        raw_rows = data.reshape(height, width * 2)
    elif data.ndim == 3 and data.shape[2] == 3:
        height, width, _ = data.shape
        color_type = 2
        raw_rows = data.reshape(height, width * 3)
    elif data.ndim == 3 and data.shape[2] == 4:
        height, width, _ = data.shape
        color_type = 6
        raw_rows = data.reshape(height, width * 4)
    else:
        raise ValueError(f"Unsupported PNG array shape {data.shape!r}")

    if width <= 0 or height <= 0:
        raise ValueError("PNG dimensions must be positive")

    filter_col = np.zeros((height, 1), dtype=np.uint8)
    scanlines = np.hstack([filter_col, raw_rows]).tobytes()
    compressed = zlib.compress(scanlines, level=compress_level)
    ihdr = struct.pack(">IIBBBBB", width, height, 8, color_type, 0, 0, 0)
    return (
        _PNG_SIGNATURE
        + _png_chunk(b"IHDR", ihdr)
        + _png_chunk(b"IDAT", compressed)
        + _png_chunk(b"IEND", b"")
    )


def _paeth_predictor(a: int, b: int, c: int) -> int:
    p = a + b - c
    pa = abs(p - a)
    pb = abs(p - b)
    pc = abs(p - c)
    if pa <= pb and pa <= pc:
        return a
    if pb <= pc:
        return b
    return c


def _unfilter_png_rows(
    raw: bytes, width: int, height: int, bit_depth: int, channels: int
) -> bytearray:
    bits_per_pixel = bit_depth * channels
    bpp = max(1, (bits_per_pixel + 7) // 8)
    row_bytes = (width * bits_per_pixel + 7) // 8
    expected = height * (1 + row_bytes)
    if len(raw) < expected:
        raise ValueError(f"Truncated PNG IDAT stream: got {len(raw)} bytes, need {expected}")

    out = bytearray(height * row_bytes)
    src_off = 0
    for row in range(height):
        ftype = raw[src_off]
        src_off += 1
        dst_off = row * row_bytes
        prev_off = dst_off - row_bytes
        if ftype == 0:  # None
            out[dst_off : dst_off + row_bytes] = raw[src_off : src_off + row_bytes]
        elif ftype == 1:  # Sub
            for i in range(row_bytes):
                left = out[dst_off + i - bpp] if i >= bpp else 0
                out[dst_off + i] = (raw[src_off + i] + left) & 0xFF
        elif ftype == 2:  # Up
            if row == 0:
                out[dst_off : dst_off + row_bytes] = raw[src_off : src_off + row_bytes]
            else:
                for i in range(row_bytes):
                    out[dst_off + i] = (raw[src_off + i] + out[prev_off + i]) & 0xFF
        elif ftype == 3:  # Average
            for i in range(row_bytes):
                left = out[dst_off + i - bpp] if i >= bpp else 0
                up = out[prev_off + i] if row > 0 else 0
                out[dst_off + i] = (raw[src_off + i] + ((left + up) >> 1)) & 0xFF
        elif ftype == 4:  # Paeth
            for i in range(row_bytes):
                left = out[dst_off + i - bpp] if i >= bpp else 0
                up = out[prev_off + i] if row > 0 else 0
                up_left = out[prev_off + i - bpp] if (row > 0 and i >= bpp) else 0
                out[dst_off + i] = (
                    raw[src_off + i] + _paeth_predictor(left, up, up_left)
                ) & 0xFF
        else:
            raise ValueError(f"Unsupported PNG filter type {ftype}")
        src_off += row_bytes
    return out


def decode_png(data: bytes) -> np.ndarray:
    """Decode PNG bytes into a uint8 numpy array (``(H, W)`` or ``(H, W, C)``)."""
    buf = bytes(data)
    if not buf.startswith(_PNG_SIGNATURE):
        raise ValueError("Input is not a valid PNG stream")

    pos = len(_PNG_SIGNATURE)
    ihdr: Optional[Tuple[int, int, int, int, int, int, int]] = None
    palette: Optional[bytes] = None
    trns: Optional[bytes] = None
    idat_parts: List[bytes] = []

    while pos + 8 <= len(buf):
        length = struct.unpack_from(">I", buf, pos)[0]
        ctype = buf[pos + 4 : pos + 8]
        data_start = pos + 8
        data_end = data_start + length
        if data_end + 4 > len(buf):
            raise ValueError("Truncated PNG chunk")
        chunk_data = buf[data_start:data_end]
        pos = data_end + 4

        if ctype == b"IHDR":
            if length != 13:
                raise ValueError("Invalid IHDR chunk length")
            ihdr = struct.unpack(">IIBBBBB", chunk_data)
        elif ctype == b"PLTE":
            palette = chunk_data
        elif ctype == b"tRNS":
            trns = chunk_data
        elif ctype == b"IDAT":
            idat_parts.append(chunk_data)
        elif ctype == b"IEND":
            break

    if ihdr is None:
        raise ValueError("PNG missing IHDR chunk")
    width, height, bit_depth, color_type, compression, filt_method, interlace = ihdr
    if compression != 0 or filt_method != 0:
        raise ValueError("Unsupported PNG compression or filter method")
    if interlace != 0:
        if _PILImage is not None:
            with _PILImage.open(io.BytesIO(buf)) as im:
                return np.asarray(im, dtype=np.uint8)
        raise ValueError("Interlaced PNG requires Pillow")

    channels_map = {0: 1, 2: 3, 3: 1, 4: 2, 6: 4}
    if color_type not in channels_map:
        raise ValueError(f"Unsupported PNG color type {color_type}")
    channels = channels_map[color_type]

    raw = zlib.decompress(b"".join(idat_parts))
    unfiltered = _unfilter_png_rows(raw, width, height, bit_depth, channels)

    if bit_depth == 8:
        arr = np.frombuffer(unfiltered, dtype=np.uint8)
    elif bit_depth == 16:
        arr = np.frombuffer(unfiltered, dtype=">u2")
        arr = (arr >> 8).astype(np.uint8)
    elif bit_depth in (1, 2, 4) and color_type in (0, 3):
        row_bytes = (width * bit_depth + 7) // 8
        packed = np.frombuffer(unfiltered, dtype=np.uint8).reshape(height, row_bytes)
        mask = (1 << bit_depth) - 1
        vals = np.empty((height, width), dtype=np.uint8)
        px_per_byte = 8 // bit_depth
        for x in range(width):
            byte_idx = x // px_per_byte
            shift = 8 - bit_depth * ((x % px_per_byte) + 1)
            vals[:, x] = (packed[:, byte_idx] >> shift) & mask
        if color_type == 0:
            scale = 255 // mask
            return (vals * scale).astype(np.uint8)
        arr = vals.reshape(-1)
    else:
        raise ValueError(f"Unsupported PNG bit_depth={bit_depth} for color_type={color_type}")

    if color_type == 0:
        return arr.reshape(height, width).copy()
    if color_type == 2:
        return arr.reshape(height, width, 3).copy()
    if color_type == 4:
        return arr.reshape(height, width, 2).copy()
    if color_type == 6:
        return arr.reshape(height, width, 4).copy()

    # Palette (color_type == 3)
    if palette is None or len(palette) % 3 != 0:
        raise ValueError("PNG palette image missing valid PLTE chunk")
    lut = np.frombuffer(palette, dtype=np.uint8).reshape(-1, 3)
    idx = arr.reshape(height, width)
    rgb = lut[idx]
    if trns is not None:
        alpha_lut = np.full(len(lut), 255, dtype=np.uint8)
        n_alpha = min(len(trns), len(lut))
        alpha_lut[:n_alpha] = np.frombuffer(trns[:n_alpha], dtype=np.uint8)
        alpha = alpha_lut[idx][:, :, None]
        return np.concatenate([rgb, alpha], axis=2)
    return rgb.copy()


def load_and_resize(
    source: Union[np.ndarray, bytes, bytearray, memoryview, str, os.PathLike, io.IOBase],
    width: int,
    height: int,
    color: bool = False,
) -> np.ndarray:
    """Load an image from array/path/bytes/stream and resize for an SSTV mode."""
    arr: Optional[np.ndarray] = None
    if isinstance(source, np.ndarray):
        arr = source
    else:
        if isinstance(source, (bytes, bytearray, memoryview)):
            raw = bytes(source)
        elif isinstance(source, (str, os.PathLike)):
            with open(source, "rb") as fh:
                raw = fh.read()
        elif hasattr(source, "read"):
            raw = source.read()
        else:
            raise TypeError(f"Unsupported image source type: {type(source).__name__}")

        if raw.startswith(_PNG_SIGNATURE):
            arr = decode_png(raw)
        elif _PILImage is not None:
            with _PILImage.open(io.BytesIO(raw)) as im:
                im = im.convert("RGB" if color else "L")
                resampling = getattr(_PILImage, "Resampling", _PILImage).BILINEAR
                im = im.resize((width, height), resample=resampling)
                return np.asarray(im, dtype=np.uint8)
        else:
            raise ValueError("Non-PNG image decoding requires Pillow (PIL) to be installed")

    if arr.ndim == 3 and arr.shape[2] == 2:
        arr = arr[:, :, 0]
    prepared = _ensure_rgb(arr) if color else _rgb_to_gray(arr)
    resized = _resize_bilinear(prepared, width, height)
    return np.rint(np.clip(resized, 0.0, 255.0)).astype(np.uint8)


# ---------------------------------------------------------------------------
# Built-in 5x7 bitmap font and test pattern generator
# ---------------------------------------------------------------------------

_FONT_5X7: Dict[str, Tuple[str, ...]] = {
    "A": ("01110", "10001", "10001", "11111", "10001", "10001", "10001"),
    "B": ("11110", "10001", "10001", "11110", "10001", "10001", "11110"),
    "C": ("01110", "10001", "10000", "10000", "10000", "10001", "01110"),
    "D": ("11110", "10001", "10001", "10001", "10001", "10001", "11110"),
    "E": ("11111", "10000", "10000", "11110", "10000", "10000", "11111"),
    "F": ("11111", "10000", "10000", "11110", "10000", "10000", "10000"),
    "G": ("01110", "10001", "10000", "10111", "10001", "10001", "01110"),
    "H": ("10001", "10001", "10001", "11111", "10001", "10001", "10001"),
    "I": ("01110", "00100", "00100", "00100", "00100", "00100", "01110"),
    "J": ("00111", "00010", "00010", "00010", "10010", "10010", "01100"),
    "K": ("10001", "10010", "10100", "11000", "10100", "10010", "10001"),
    "L": ("10000", "10000", "10000", "10000", "10000", "10000", "11111"),
    "M": ("10001", "11011", "10101", "10101", "10001", "10001", "10001"),
    "N": ("10001", "11001", "10101", "10011", "10001", "10001", "10001"),
    "O": ("01110", "10001", "10001", "10001", "10001", "10001", "01110"),
    "P": ("11110", "10001", "10001", "11110", "10000", "10000", "10000"),
    "Q": ("01110", "10001", "10001", "10001", "10101", "10010", "01101"),
    "R": ("11110", "10001", "10001", "11110", "10100", "10010", "10001"),
    "S": ("01111", "10000", "10000", "01110", "00001", "00001", "11110"),
    "T": ("11111", "00100", "00100", "00100", "00100", "00100", "00100"),
    "U": ("10001", "10001", "10001", "10001", "10001", "10001", "01110"),
    "V": ("10001", "10001", "10001", "10001", "10001", "01010", "00100"),
    "W": ("10001", "10001", "10001", "10101", "10101", "11011", "10001"),
    "X": ("10001", "10001", "01010", "00100", "01010", "10001", "10001"),
    "Y": ("10001", "10001", "01010", "00100", "00100", "00100", "00100"),
    "Z": ("11111", "00001", "00010", "00100", "01000", "10000", "11111"),
    "0": ("01110", "10001", "10011", "10101", "11001", "10001", "01110"),
    "1": ("00100", "01100", "00100", "00100", "00100", "00100", "01110"),
    "2": ("01110", "10001", "00001", "00110", "01000", "10000", "11111"),
    "3": ("11110", "00001", "00001", "01110", "00001", "00001", "11110"),
    "4": ("00010", "00110", "01010", "10010", "11111", "00010", "00010"),
    "5": ("11111", "10000", "10000", "11110", "00001", "00001", "11110"),
    "6": ("01110", "10000", "10000", "11110", "10001", "10001", "01110"),
    "7": ("11111", "00001", "00010", "00100", "01000", "01000", "01000"),
    "8": ("01110", "10001", "10001", "01110", "10001", "10001", "01110"),
    "9": ("01110", "10001", "10001", "01111", "00001", "00001", "01110"),
    "-": ("00000", "00000", "00000", "11111", "00000", "00000", "00000"),
    ".": ("00000", "00000", "00000", "00000", "00000", "01100", "01100"),
    ":": ("00000", "01100", "01100", "00000", "01100", "01100", "00000"),
    "/": ("00001", "00010", "00010", "00100", "01000", "01000", "10000"),
    " ": ("00000", "00000", "00000", "00000", "00000", "00000", "00000"),
}


def _draw_text(
    img: np.ndarray, text: str, x: int, y: int, scale: int, value: Union[int, Tuple[int, int, int]]
) -> None:
    h, w = img.shape[:2]
    cursor = x
    for ch in text.upper():
        glyph = _FONT_5X7.get(ch, _FONT_5X7[" "])
        for gy, row in enumerate(glyph):
            for gx, bit in enumerate(row):
                if bit != "1":
                    continue
                py0 = max(0, y + gy * scale)
                py1 = min(h, py0 + scale)
                px0 = max(0, cursor + gx * scale)
                px1 = min(w, px0 + scale)
                if py0 < py1 and px0 < px1:
                    img[py0:py1, px0:px1] = value
        cursor += 6 * scale


def generate_test_pattern(
    width: int, height: int, color: bool = False, label: str = "HOWLINK"
) -> np.ndarray:
    """Generate an SMPTE/grayscale test pattern with step wedge and sync markers."""
    if width <= 0 or height <= 0:
        raise ValueError("Test pattern dimensions must be positive")

    y_bars = int(round(height * 0.56))
    y_mid = int(round(height * 0.70))
    y_wedge = int(round(height * 0.85))

    if color:
        img = np.zeros((height, width, 3), dtype=np.uint8)
        top_bars = [
            (235, 235, 235),  # White
            (235, 235, 16),   # Yellow
            (16, 235, 235),   # Cyan
            (16, 235, 16),    # Green
            (235, 16, 235),   # Magenta
            (235, 16, 16),    # Red
            (16, 16, 235),    # Blue
        ]
        mid_bars = [
            (16, 16, 235),
            (16, 16, 16),
            (235, 16, 235),
            (16, 16, 16),
            (16, 235, 235),
            (16, 16, 16),
            (235, 235, 235),
        ]
        for i, col in enumerate(top_bars):
            x0 = (i * width) // len(top_bars)
            x1 = ((i + 1) * width) // len(top_bars)
            img[:y_bars, x0:x1] = col
        for i, col in enumerate(mid_bars):
            x0 = (i * width) // len(mid_bars)
            x1 = ((i + 1) * width) // len(mid_bars)
            img[y_bars:y_mid, x0:x1] = col
        # 16-step grayscale luminance wedge
        steps = 16
        for i in range(steps):
            x0 = (i * width) // steps
            x1 = ((i + 1) * width) // steps
            lv = int(round(255.0 * i / (steps - 1)))
            img[y_mid:y_wedge, x0:x1] = (lv, lv, lv)
        img[y_wedge:, :] = (16, 16, 16)
        fg: Union[int, Tuple[int, int, int]] = (255, 255, 255)
        marker: Union[int, Tuple[int, int, int]] = (255, 255, 0)
    else:
        img = np.zeros((height, width), dtype=np.uint8)
        n_bars = 7
        for i in range(n_bars):
            x0 = (i * width) // n_bars
            x1 = ((i + 1) * width) // n_bars
            lv = int(round(255.0 * (n_bars - 1 - i) / (n_bars - 1)))
            img[:y_bars, x0:x1] = lv
        # Fine vertical timing/resolution bars
        stripe_w = max(1, width // 32)
        xs = np.arange(width)
        img[y_bars:y_mid, :] = np.where((xs // stripe_w) % 2 == 0, 230, 25).astype(np.uint8)
        # 16-step luminance wedge
        steps = 16
        for i in range(steps):
            x0 = (i * width) // steps
            x1 = ((i + 1) * width) // steps
            lv = int(round(255.0 * i / (steps - 1)))
            img[y_mid:y_wedge, x0:x1] = lv
        img[y_wedge:, :] = 16
        fg = 255
        marker = 255

    # Sync / alignment border ticks at 0%, 25%, 50%, 75%, 100% and corners
    tick_h = max(2, height // 24)
    for frac in (0.0, 0.25, 0.5, 0.75, 1.0):
        cx = min(width - 1, max(0, int(round(frac * (width - 1)))))
        x0 = max(0, cx - (1 if width >= 120 else 0))
        x1 = min(width, x0 + (2 if width >= 120 else 1))
        img[0:tick_h, x0:x1] = marker
        img[height - tick_h : height, x0:x1] = marker

    # Corner registration markers (visible slant indicators)
    c_len = max(2, min(width, height) // 16)
    img[0:c_len, 0:2] = fg
    img[0:c_len, max(0, width - 2) : width] = fg
    img[max(0, height - c_len) : height, 0:2] = fg
    img[max(0, height - c_len) : height, max(0, width - 2) : width] = fg

    # Label text in bottom band (or centered overlay if band is small)
    if label:
        clean = label.strip().upper()
        band_h = max(1, height - y_wedge)
        scale = max(1, min(band_h // 8, width // max(1, len(clean) * 6 + 2)))
        text_w = max(0, len(clean) * 6 * scale - scale)
        text_h = 7 * scale
        tx = max(2, (width - text_w) // 2)
        if text_h <= band_h - 1:
            ty = y_wedge + (band_h - text_h) // 2
        else:
            ty = max(0, height - text_h - 1)
        if scale >= 1 and text_w <= width:
            _draw_text(img, clean, tx, ty, scale, fg)

    return img


# ---------------------------------------------------------------------------
# Channel impairment utility
# ---------------------------------------------------------------------------

def impair_audio(
    samples: np.ndarray,
    fs: int,
    *,
    snr_db: Optional[float] = None,
    fade_hz: float = 0.0,
    fade_depth_db: float = 0.0,
    slant_ppm: float = 0.0,
    seed: int = 42,
) -> np.ndarray:
    """Apply optional clock slant, QSB fading, and AWGN to an audio waveform.

    Positive ``slant_ppm`` lengthens the waveform (simulates a slower TX clock,
    matching :attr:`DecodedFrame.slant_ppm`).
    """
    out = np.asarray(samples, dtype=np.float32).copy()
    if out.ndim != 1 or len(out) == 0:
        return out
    rng = np.random.default_rng(seed)

    if slant_ppm != 0.0:
        ratio = 1.0 + float(slant_ppm) * 1e-6
        if ratio <= 0.0:
            raise ValueError("slant_ppm results in non-positive clock ratio")
        out_len = max(1, int(round(len(out) * ratio)))
        positions = np.arange(out_len, dtype=np.float64) / ratio
        out = _catmull_rom_resample(out, positions)

    if fade_hz > 0.0 and fade_depth_db > 0.0:
        g_min = 10.0 ** (-float(fade_depth_db) / 20.0)
        t = np.arange(len(out), dtype=np.float64) / float(fs)
        phi0 = float(rng.uniform(0.0, 2.0 * math.pi))
        gain = g_min + (1.0 - g_min) * 0.5 * (1.0 + np.cos(2.0 * math.pi * fade_hz * t + phi0))
        out = (out * gain.astype(np.float32)).astype(np.float32)

    if snr_db is not None:
        sig_pow = float(np.mean(out.astype(np.float64) ** 2))
        if sig_pow > 0.0:
            noise_pow = sig_pow / (10.0 ** (float(snr_db) / 10.0))
            noise = rng.normal(0.0, math.sqrt(noise_pow), size=len(out))
            out = (out.astype(np.float64) + noise).astype(np.float32)

    return out


# ---------------------------------------------------------------------------
# Continuous-phase fractional-clock FM modulator
# ---------------------------------------------------------------------------

def _val_to_freq(val: np.ndarray) -> np.ndarray:
    return FREQ_BLACK + (np.clip(val, 0.0, 255.0) / 255.0) * (FREQ_WHITE - FREQ_BLACK)


class SstvModulator:
    """Continuous-phase fractional-clock SSTV FM modulator."""

    def __init__(self, sample_rate: int = 8000, amplitude: float = 0.8) -> None:
        if sample_rate <= 0:
            raise ValueError("sample_rate must be positive")
        self.sample_rate = int(sample_rate)
        self.amplitude = float(amplitude)
        self._phase = 0.0
        self._frac_samples = 0.0

    def reset(self) -> None:
        """Reset carrier phase and fractional-sample clock accumulator."""
        self._phase = 0.0
        self._frac_samples = 0.0

    def _synthesize_freqs(self, freqs: np.ndarray) -> np.ndarray:
        if len(freqs) == 0:
            return np.zeros(0, dtype=np.float32)
        dphi = (2.0 * np.pi / float(self.sample_rate)) * freqs.astype(np.float64)
        phase = self._phase + np.concatenate(([0.0], np.cumsum(dphi[:-1])))
        self._phase = float((self._phase + float(np.sum(dphi))) % (2.0 * np.pi))
        return (self.amplitude * np.sin(phase)).astype(np.float32)

    def _build_timeline_freqs(
        self, segments: List[Tuple[float, Union[float, np.ndarray]]]
    ) -> np.ndarray:
        """Sample piecewise-constant / piecewise-scan segments on a continuous clock.

        Each segment is ``(duration_s, freq_hz_or_pixel_values)``. When an array
        is supplied, it is interpolated linearly in frequency across the segment's
        exact fractional duration so non-integer-sample line periods (such as
        Robot 8 B/W at 8 kHz) incur zero cumulative slant error.
        """
        fs = float(self.sample_rate)
        total_dur_s = sum(dur for dur, _ in segments)
        start_sample = self._frac_samples
        end_sample = start_sample + total_dur_s * fs
        n_samples = int(math.floor(end_sample + 1e-12))
        self._frac_samples = end_sample - float(n_samples)
        if n_samples <= 0:
            return np.zeros(0, dtype=np.float64)

        sample_times = (np.arange(n_samples, dtype=np.float64) + 0.0 - start_sample) / fs
        freqs = np.full(n_samples, FREQ_PORCH, dtype=np.float64)

        t0 = 0.0
        idx_start = 0
        for dur, payload in segments:
            t1 = t0 + dur
            idx_end = int(np.searchsorted(sample_times, t1 - 1e-12, side="left"))
            idx_end = min(n_samples, max(idx_start, idx_end))
            if idx_end > idx_start:
                if isinstance(payload, np.ndarray):
                    ts = sample_times[idx_start:idx_end]
                    u = (ts - t0) / max(dur, 1e-12)
                    pixel_pos = np.clip(u * float(len(payload)), 0.0, float(len(payload)) - 1e-9)
                    # Nearest/sample-and-hold matches crisp pixel steps without edge smear
                    # while keeping exact fractional pixel timing across lines.
                    p_idx = pixel_pos.astype(np.int64)
                    freqs[idx_start:idx_end] = _val_to_freq(payload[p_idx])
                else:
                    freqs[idx_start:idx_end] = float(payload)
            idx_start = idx_end
            t0 = t1

        if idx_start < n_samples and segments:
            last_payload = segments[-1][1]
            if isinstance(last_payload, np.ndarray):
                freqs[idx_start:] = float(_val_to_freq(last_payload[-1:]))
            else:
                freqs[idx_start:] = float(last_payload)
        return freqs

    def _vis_segments(self, vis_code: int) -> List[Tuple[float, Union[float, np.ndarray]]]:
        segs: List[Tuple[float, Union[float, np.ndarray]]] = [
            (VIS_LEADER_MS * 1e-3, FREQ_LEADER),
            (VIS_BREAK_MS * 1e-3, FREQ_SYNC),
            (VIS_LEADER_MS * 1e-3, FREQ_LEADER),
            (VIS_BIT_MS * 1e-3, FREQ_SYNC),  # Start bit
        ]
        ones = 0
        for bit_idx in range(7):
            bit = (vis_code >> bit_idx) & 1
            ones += bit
            segs.append((VIS_BIT_MS * 1e-3, FREQ_VIS_ONE if bit else FREQ_VIS_ZERO))
        parity = ones & 1  # Even parity across 7 data bits + parity bit
        segs.append((VIS_BIT_MS * 1e-3, FREQ_VIS_ONE if parity else FREQ_VIS_ZERO))
        segs.append((VIS_BIT_MS * 1e-3, FREQ_SYNC))  # Stop bit
        return segs

    def encode_vis(self, vis_code: int) -> np.ndarray:
        """Synthesize a 0.910 s SSTV VIS header for ``vis_code`` (7-bit int)."""
        freqs = self._build_timeline_freqs(self._vis_segments(vis_code & 0x7F))
        return self._synthesize_freqs(freqs)

    def encode_frame(
        self,
        arr: np.ndarray,
        mode: str = "robot8bw",
        include_vis: bool = True,
    ) -> np.ndarray:
        """Modulate an image array into a continuous-phase SSTV audio waveform."""
        spec = get_mode_spec(mode)
        img = load_and_resize(arr, spec.width, spec.height, color=spec.color)

        segs: List[Tuple[float, Union[float, np.ndarray]]] = []
        if include_vis and spec.vis_code is not None:
            segs.extend(self._vis_segments(spec.vis_code))

        if spec.v_sync_ms > 0.0:
            segs.append((spec.v_sync_ms * 1e-3, FREQ_SYNC))
        if spec.v_porch_ms > 0.0:
            segs.append((spec.v_porch_ms * 1e-3, FREQ_PORCH))

        sync_s = spec.sync_ms * 1e-3
        porch_s = spec.porch_ms * 1e-3
        scan_s = spec.scan_ms * 1e-3

        if spec.name == "robot36":
            y_plane, cr_plane, cb_plane = _rgb_to_ycbcr(img)
            sep_s = spec.sep_ms * 1e-3
            cporch_s = spec.chroma_porch_ms * 1e-3
            cscan_s = spec.chroma_scan_ms * 1e-3
            for row in range(spec.height):
                segs.append((sync_s, FREQ_SYNC))
                segs.append((porch_s, FREQ_PORCH))
                segs.append((scan_s, y_plane[row]))
                if row % 2 == 0:
                    r_next = min(row + 1, spec.height - 1)
                    chroma_row = 0.5 * (cr_plane[row] + cr_plane[r_next])
                    sep_freq = FREQ_SEP_EVEN_CR
                else:
                    r_prev = max(row - 1, 0)
                    chroma_row = 0.5 * (cb_plane[r_prev] + cb_plane[row])
                    sep_freq = FREQ_SEP_ODD_CB
                segs.append((sep_s, sep_freq))
                segs.append((cporch_s, FREQ_CHROMA_PORCH))
                segs.append((cscan_s, chroma_row))
        else:
            gray = img.astype(np.float32)
            for row in range(spec.height):
                segs.append((sync_s, FREQ_SYNC))
                if porch_s > 0.0:
                    segs.append((porch_s, FREQ_PORCH))
                segs.append((scan_s, gray[row]))

        freqs = self._build_timeline_freqs(segs)
        return self._synthesize_freqs(freqs)


# ---------------------------------------------------------------------------
# Complex analytic FIR bandpass + FM discriminator + sync-locked demodulator
# ---------------------------------------------------------------------------

def _design_analytic_bandpass(
    sample_rate: int, f_low: float = 950.0, f_high: float = 2550.0, base_taps_8k: int = 65
) -> np.ndarray:
    """Design a single-pass complex analytic FIR bandpass filter."""
    if sample_rate == 8000:
        num_taps = base_taps_8k
    else:
        num_taps = max(base_taps_8k, int(round(base_taps_8k * sample_rate / 8000.0)))
        if num_taps % 2 == 0:
            num_taps += 1

    f_c = 0.5 * (f_low + f_high)
    half_bw = 0.5 * (f_high - f_low)
    m = np.arange(num_taps, dtype=np.float64) - 0.5 * (num_taps - 1)
    # Ideal baseband low-pass kernel shifted up to f_c yields an analytic bandpass filter.
    h_lp = (2.0 * half_bw / float(sample_rate)) * np.sinc(2.0 * half_bw * m / float(sample_rate))
    window = np.hamming(num_taps)
    shift = np.exp(1j * 2.0 * np.pi * f_c * m / float(sample_rate))
    h = h_lp * window * shift
    gain = np.sum(h * np.exp(-1j * 2.0 * np.pi * f_c * m / float(sample_rate)))
    if abs(gain) > 1e-12:
        h /= gain
    return h.astype(np.complex64)


def _median3(a: np.ndarray, b: np.ndarray, c: np.ndarray) -> np.ndarray:
    """Branchless element-wise median of three arrays."""
    return np.maximum(np.minimum(a, b), np.minimum(np.maximum(a, b), c))


def _fit_line_robust(anchors: List[Tuple[int, float]], nominal_period: float) -> Tuple[float, float]:
    """Fit ``t = intercept + slope * line_idx`` with 1-pass MAD outlier rejection."""
    n = len(anchors)
    if n == 0:
        return 0.0, nominal_period
    if n == 1:
        return anchors[0][1] - anchors[0][0] * nominal_period, nominal_period

    xs = np.array([float(a[0]) for a in anchors], dtype=np.float64)
    ys = np.array([float(a[1]) for a in anchors], dtype=np.float64)

    def _ols(x: np.ndarray, y: np.ndarray) -> Tuple[float, float]:
        xm = float(np.mean(x))
        ym = float(np.mean(y))
        dx = x - xm
        denom = float(np.sum(dx * dx))
        if denom < 1e-9:
            return ym - nominal_period * xm, nominal_period
        slope = float(np.sum(dx * (y - ym)) / denom)
        # Guard against wildly corrupted slopes (> ±5% clock error).
        slope = float(np.clip(slope, nominal_period * 0.95, nominal_period * 1.05))
        return ym - slope * xm, slope

    intercept, slope = _ols(xs, ys)
    if n >= 5:
        resid = ys - (intercept + slope * xs)
        mad = float(np.median(np.abs(resid - np.median(resid))))
        thresh = max(nominal_period * 0.03, 4.0 * 1.4826 * mad)
        keep = np.abs(resid) <= thresh
        if int(np.sum(keep)) >= 3:
            intercept, slope = _ols(xs[keep], ys[keep])
    return intercept, slope


class _ActiveFrame:
    """Internal state for an in-progress decoded SSTV frame."""

    def __init__(
        self,
        frame_id: int,
        spec: SstvModeSpec,
        start_abs: float,
        nominal_line_samples: float,
        vis_code: Optional[int],
    ) -> None:
        self.frame_id = frame_id
        self.spec = spec
        self.vis_code = vis_code
        self.nominal_line_samples = nominal_line_samples
        self.line_period_est = nominal_line_samples
        self.expected_sync_start = start_abs
        self.line_idx = 0
        self.missed_count = 0
        self.locked_lines = 0
        self.anchors: List[Tuple[int, float]] = []
        self.snr_samples: List[float] = []
        self.slant_ppm = 0.0

        if spec.color:
            self.y_buf = np.zeros((spec.height, spec.width), dtype=np.float32)
            self.cr_buf = np.full((spec.height, spec.width), 128.0, dtype=np.float32)
            self.cb_buf = np.full((spec.height, spec.width), 128.0, dtype=np.float32)
            self.image = np.zeros((spec.height, spec.width, 3), dtype=np.uint8)
        else:
            self.y_buf = np.zeros((spec.height, spec.width), dtype=np.float32)
            self.cr_buf = np.empty((0, 0), dtype=np.float32)
            self.cb_buf = np.empty((0, 0), dtype=np.float32)
            self.image = np.zeros((spec.height, spec.width), dtype=np.uint8)


class SstvDemodulator:
    """Single-pass analytic bandpass + quadrature FM SSTV demodulator.

    Supports progressive ``on_scanline`` callbacks, finalized ``on_frame``
    callbacks, VIS decoding, un-VIS'd auto-lock, per-line sync-locked slant
    cancellation, and fade flywheel tracking.
    """

    BP_LOW_HZ = 950.0
    BP_HIGH_HZ = 2550.0

    def __init__(
        self,
        sample_rate: int = 8000,
        on_scanline: Optional[Callable[[DecodedScanline], None]] = None,
        on_frame: Optional[Callable[[DecodedFrame], None]] = None,
    ) -> None:
        if sample_rate <= 0:
            raise ValueError("sample_rate must be positive")
        self.sample_rate = int(sample_rate)
        self.on_scanline = on_scanline
        self.on_frame = on_frame

        self._bp_kernel = _design_analytic_bandpass(
            self.sample_rate, self.BP_LOW_HZ, self.BP_HIGH_HZ, base_taps_8k=65
        )
        self._bp_bw_hz = self.BP_HIGH_HZ - self.BP_LOW_HZ
        self._bp_gain_db = 10.0 * math.log10(self._bp_bw_hz / (0.5 * self.sample_rate))
        self.reset()

    def reset(self) -> None:
        """Reset all filter, buffer, and state-machine state."""
        taps = len(self._bp_kernel)
        self._bp_tail = np.zeros(taps - 1, dtype=np.float32)
        self._prev_z = np.complex64(0.0 + 0.0j)
        self._med_tail_f = np.zeros(2, dtype=np.float32)
        self._med_tail_e = np.zeros(2, dtype=np.float32)
        self._med_primed = False

        # Rolling history of demodulated samples starting at absolute index _buf_start.
        self._buf_f = np.zeros(0, dtype=np.float32)
        self._buf_e = np.zeros(0, dtype=np.float32)
        self._buf_start = 0
        self._total_samples = 0

        self._env_ref = 0.05
        self._scan_cursor = 0
        self._next_frame_id = 1
        self._active: Optional[_ActiveFrame] = None
        self._in_sync_run = False
        self._sync_run_start = 0
        self._sync_run_env_sum = 0.0
        self._sync_run_len = 0
        self._sync_high_count = 0
        self._recent_pulses: Deque[Tuple[int, int, float]] = deque(maxlen=16)

    # ------------------------------------------------------------------
    # Front-end DSP: analytic FIR -> quadrature discriminator -> median-3
    # ------------------------------------------------------------------

    def _frontend(self, chunk: np.ndarray) -> Tuple[np.ndarray, np.ndarray]:
        x = np.asarray(chunk, dtype=np.float32).reshape(-1)
        if len(x) == 0:
            return np.zeros(0, dtype=np.float32), np.zeros(0, dtype=np.float32)

        taps = len(self._bp_kernel)
        padded = np.concatenate([self._bp_tail, x])
        self._bp_tail = padded[-(taps - 1) :].copy()

        # Single-pass complex analytic FIR convolution (valid mode keeps exact length).
        z = np.convolve(padded, self._bp_kernel, mode="valid").astype(np.complex64)
        env_raw = np.abs(z).astype(np.float32)

        z_prev = np.empty_like(z)
        z_prev[0] = self._prev_z
        if len(z) > 1:
            z_prev[1:] = z[:-1]
        self._prev_z = z[-1]

        prod = z * np.conj(z_prev)
        dphi = np.arctan2(prod.imag, prod.real)
        freq_raw = (dphi * (self.sample_rate / (2.0 * np.pi))).astype(np.float32)

        # 3-sample median spike filter with aligned envelope delay.
        if not self._med_primed:
            self._med_tail_f[:] = freq_raw[0]
            self._med_tail_e[:] = env_raw[0]
            self._med_primed = True

        pf = np.concatenate([self._med_tail_f, freq_raw])
        pe = np.concatenate([self._med_tail_e, env_raw])
        self._med_tail_f = pf[-2:].copy()
        self._med_tail_e = pe[-2:].copy()

        freq_med = _median3(pf[:-2], pf[1:-1], pf[2:]).astype(np.float32)
        env_med = pe[1:-1].astype(np.float32)
        return freq_med, env_med

    def _update_env_ref(self, env: np.ndarray) -> None:
        if len(env) == 0:
            return
        # Track upper envelope slowly so fades do not drag the reference down.
        hi = float(np.percentile(env, 92))
        if hi > self._env_ref:
            self._env_ref = 0.6 * self._env_ref + 0.4 * hi
        else:
            alpha = min(0.08, len(env) / max(1.0, 6.0 * self.sample_rate))
            self._env_ref = max(1e-3, (1.0 - alpha) * self._env_ref + alpha * hi)

    def _ms_to_samples(self, ms: float) -> float:
        return ms * 1e-3 * float(self.sample_rate)

    def _buf_end(self) -> int:
        return self._buf_start + len(self._buf_f)

    def _slice_abs(self, start: float, end: float) -> Tuple[np.ndarray, np.ndarray]:
        i0 = max(self._buf_start, int(math.floor(start)))
        i1 = min(self._buf_end(), int(math.ceil(end)))
        if i1 <= i0:
            return np.zeros(0, dtype=np.float32), np.zeros(0, dtype=np.float32)
        return (
            self._buf_f[i0 - self._buf_start : i1 - self._buf_start],
            self._buf_e[i0 - self._buf_start : i1 - self._buf_start],
        )

    def _interp_freq(self, abs_positions: np.ndarray) -> np.ndarray:
        local = abs_positions - float(self._buf_start)
        if len(self._buf_f) == 0:
            return np.full(len(abs_positions), FREQ_BLACK, dtype=np.float32)
        return np.interp(
            local, np.arange(len(self._buf_f), dtype=np.float64), self._buf_f
        ).astype(np.float32)

    def _interp_env(self, abs_positions: np.ndarray) -> np.ndarray:
        local = abs_positions - float(self._buf_start)
        if len(self._buf_e) == 0:
            return np.zeros(len(abs_positions), dtype=np.float32)
        return np.interp(
            local, np.arange(len(self._buf_e), dtype=np.float64), self._buf_e
        ).astype(np.float32)

    def _estimate_pulse_snr_db(self, start_abs: float, end_abs: float) -> Optional[float]:
        """Estimate wideband audio SNR from detrended envelope variance on a sync tone."""
        margin = self._ms_to_samples(1.0)
        f_seg, e_seg = self._slice_abs(start_abs + margin, end_abs - margin)
        if len(e_seg) < 12:
            return None
        mean_e = float(np.mean(e_seg))
        if mean_e < max(0.01, 0.25 * self._env_ref):
            return None
        # Ensure we are actually on a flat sync pulse (not noise).
        if abs(float(np.median(f_seg)) - FREQ_SYNC) > 120.0:
            return None
        # Remove linear amplitude slope so slow QSB fading does not bias the estimate.
        x = np.linspace(-1.0, 1.0, len(e_seg), dtype=np.float64)
        ef = e_seg.astype(np.float64)
        slope = float(np.sum(x * (ef - mean_e)) / max(1e-12, float(np.sum(x * x))))
        resid = ef - (mean_e + slope * x)
        var_r = float(np.var(resid))
        if var_r <= 1e-12:
            return 50.0
        snr_bp = (mean_e * mean_e) / (2.0 * var_r)
        if snr_bp <= 0.0:
            return None
        snr_db = 10.0 * math.log10(snr_bp) + self._bp_gain_db
        return float(np.clip(snr_db, -10.0, 50.0))

    # ------------------------------------------------------------------
    # IDLE sync classifier (VIS start bit vs fastbw v-sync vs h-sync)
    # ------------------------------------------------------------------

    def _try_decode_vis_at(self, start_abs: int) -> Optional[Tuple[int, float]]:
        """Attempt to decode a 10-bit VIS frame beginning at ``start_abs``."""
        bit_samps = self._ms_to_samples(VIS_BIT_MS)
        total_vis = 10.0 * bit_samps
        if start_abs + total_vis + 2 >= self._buf_end():
            return None

        # Check start bit (~1200 Hz)
        sb_f, sb_e = self._slice_abs(start_abs + 0.18 * bit_samps, start_abs + 0.82 * bit_samps)
        if len(sb_f) < 10 or float(np.mean(sb_e)) < 0.15 * self._env_ref:
            return None
        if abs(float(np.median(sb_f)) - FREQ_SYNC) > 105.0:
            return None

        # Check stop bit (~1200 Hz)
        st_start = start_abs + 9.0 * bit_samps
        st_f, st_e = self._slice_abs(st_start + 0.18 * bit_samps, st_start + 0.82 * bit_samps)
        if len(st_f) < 10 or float(np.mean(st_e)) < 0.15 * self._env_ref:
            return None
        if abs(float(np.median(st_f)) - FREQ_SYNC) > 105.0:
            return None

        # Decode 7 data bits + 1 even parity bit (LSB first).
        bits_val = 0
        max_dev = 0.0
        for b in range(8):
            b0 = start_abs + (1.0 + b) * bit_samps + 0.2 * bit_samps
            b1 = start_abs + (1.0 + b) * bit_samps + 0.8 * bit_samps
            bf, be = self._slice_abs(b0, b1)
            if len(bf) < 8:
                return None
            # Weight slightly away from zero-envelope dropouts.
            good = be >= 0.10 * self._env_ref
            med_f = float(np.median(bf[good])) if np.any(good) else float(np.median(bf))
            bit = 1 if med_f < FREQ_SYNC else 0
            target = FREQ_VIS_ONE if bit else FREQ_VIS_ZERO
            max_dev = max(max_dev, abs(med_f - target))
            if bit:
                bits_val |= 1 << b

        if max_dev > 75.0:
            return None

        vis_code = bits_val & 0x7F
        parity_bit = (bits_val >> 7) & 1
        if (bin(vis_code).count("1") + parity_bit) % 2 != 0:
            return None
        if vis_code not in VIS_TO_MODE:
            return None

        # Refine exact stop-bit end (where 1200 Hz rises toward line-0 sync/porch,
        # which stays at 1200 Hz right after VIS because line 0 starts with sync!).
        return vis_code, float(start_abs) + total_vis

    def _has_preceding_leader(self, start_abs: int) -> bool:
        """Check whether ~250 ms before ``start_abs`` is predominantly 1900 Hz leader."""
        pre_samps = self._ms_to_samples(220.0)
        gap_samps = self._ms_to_samples(15.0)
        if start_abs - pre_samps < self._buf_start:
            # Leader may have started slightly before rolling window edge; inspect what exists.
            f_seg, e_seg = self._slice_abs(self._buf_start, start_abs - gap_samps)
        else:
            f_seg, e_seg = self._slice_abs(start_abs - pre_samps, start_abs - gap_samps)
        if len(f_seg) < self._ms_to_samples(80.0):
            return False
        good = e_seg >= 0.15 * self._env_ref
        if int(np.sum(good)) < self._ms_to_samples(40.0):
            return False
        leader_frac = float(np.mean(np.abs(f_seg[good] - FREQ_LEADER) < 120.0))
        return leader_frac >= 0.55

    def _start_frame(
        self, spec: SstvModeSpec, start_abs: float, vis_code: Optional[int]
    ) -> None:
        nominal = self._ms_to_samples(spec.line_ms)
        self._active = _ActiveFrame(
            frame_id=self._next_frame_id,
            spec=spec,
            start_abs=start_abs,
            nominal_line_samples=nominal,
            vis_code=vis_code,
        )
        self._next_frame_id += 1
        self._in_sync_run = False
        self._sync_run_len = 0
        self._sync_high_count = 0
        self._recent_pulses.clear()

    def _try_autolock_unvis(self, p_start: int, p_end: int, dur_ms: float) -> bool:
        """Classify completed 1200 Hz sync pulses when no VIS header was seen."""
        # FASTBW vertical sync: 30 ms nominal (22..42 ms) followed by 2 ms 1500 Hz v-porch.
        if 22.0 <= dur_ms <= 42.0:
            # Verify v-porch rises above 1400 Hz within 3.5 ms after pulse end.
            post_f, _ = self._slice_abs(p_end, p_end + self._ms_to_samples(4.0))
            if len(post_f) >= 2 and float(np.max(post_f)) >= 1420.0:
                v_porch = self._ms_to_samples(MODES["fastbw"].v_porch_ms)
                self._start_frame(MODES["fastbw"], float(p_end) + v_porch, vis_code=None)
                return True

        # Line sync candidates for un-VIS'd Robot 8 B/W (9.5 ms) and Robot 36 (9.0 ms).
        if 6.0 <= dur_ms <= 13.5:
            self._recent_pulses.append((p_start, p_end, dur_ms))
            # Check spacing against earlier pulses in rolling history.
            for prev_start, _, prev_dur in reversed(list(self._recent_pulses)[:-1]):
                if not (6.0 <= prev_dur <= 13.5):
                    continue
                gap_ms = (p_start - prev_start) * 1000.0 / float(self.sample_rate)
                # Robot 8 B/W: 66.667 ms spacing (allow ±3.5 ms).
                if abs(gap_ms - MODES["robot8bw"].line_ms) <= 3.5:
                    # Confirm two matching intervals (3 pulses) OR a matching porch+scan profile.
                    if any(
                        abs(((prev_start - e0) * 1000.0 / float(self.sample_rate)) - MODES["robot8bw"].line_ms)
                        <= 4.0
                        for e0, _, ed in self._recent_pulses
                        if e0 < prev_start and 6.0 <= ed <= 13.5
                    ):
                        first = min(
                            (e0 for e0, _, ed in self._recent_pulses if 6.0 <= ed <= 13.5 and abs(((prev_start - e0) * 1000.0 / float(self.sample_rate)) - MODES["robot8bw"].line_ms) <= 4.0),
                            default=prev_start,
                        )
                        self._start_frame(MODES["robot8bw"], float(first), vis_code=None)
                        return True
                # Robot 36: 150.0 ms spacing (allow ±6 ms) + separator confirmation at +100 ms.
                if abs(gap_ms - MODES["robot36"].line_ms) <= 6.0:
                    sep_f, sep_e = self._slice_abs(
                        prev_start + self._ms_to_samples(100.8),
                        prev_start + self._ms_to_samples(103.8),
                    )
                    porch_f, _ = self._slice_abs(
                        prev_start + self._ms_to_samples(104.8),
                        prev_start + self._ms_to_samples(105.8),
                    )
                    if len(sep_f) >= 4 and float(np.mean(sep_e)) >= 0.15 * self._env_ref:
                        s_med = float(np.median(sep_f))
                        p_med = float(np.median(porch_f)) if len(porch_f) >= 2 else FREQ_CHROMA_PORCH
                        sep_ok = (abs(s_med - FREQ_SEP_EVEN_CR) < 160.0) or (
                            abs(s_med - FREQ_SEP_ODD_CB) < 160.0
                        )
                        if sep_ok and abs(p_med - FREQ_CHROMA_PORCH) < 220.0:
                            self._start_frame(MODES["robot36"], float(prev_start), vis_code=None)
                            return True
        return False

    def _scan_idle(self) -> None:
        """Scan demodulated samples while waiting for VIS, v-sync, or line sync."""
        end_abs = self._buf_end()
        vis_needed = int(math.ceil(self._ms_to_samples(10.0 * VIS_BIT_MS + 10.0)))
        post_needed = int(math.ceil(self._ms_to_samples(5.0)))
        hi_break_needed = max(2, int(round(self._ms_to_samples(0.6))))

        while self._active is None and self._scan_cursor < end_abs:
            # If we are currently inside a low-freq (<1390 Hz) run that might be a VIS header,
            # hold until enough samples arrive to inspect the full 300 ms VIS word.
            if self._in_sync_run:
                run_len = self._scan_cursor - self._sync_run_start
                if run_len >= int(self._ms_to_samples(18.0)) and run_len <= int(self._ms_to_samples(40.0)):
                    # Check if preceded by 1900 Hz leader -> wait for full VIS word.
                    if self._has_preceding_leader(self._sync_run_start):
                        if self._sync_run_start + vis_needed > end_abs:
                            break
                        vis_res = self._try_decode_vis_at(self._sync_run_start)
                        if vis_res is not None:
                            vis_code, frame_start = vis_res
                            self._start_frame(MODES[VIS_TO_MODE[vis_code]], frame_start, vis_code)
                            return
                if run_len >= int(self._ms_to_samples(295.0)):
                    # Fallback VIS check even if leader was clipped or faded.
                    if self._sync_run_start + vis_needed > end_abs:
                        break
                    vis_res = self._try_decode_vis_at(self._sync_run_start)
                    if vis_res is not None:
                        vis_code, frame_start = vis_res
                        self._start_frame(MODES[VIS_TO_MODE[vis_code]], frame_start, vis_code)
                        return

            idx = self._scan_cursor
            if idx < self._buf_start:
                self._scan_cursor = self._buf_start
                continue
            off = idx - self._buf_start
            f = float(self._buf_f[off])
            e = float(self._buf_e[off])
            is_low = (980.0 <= f <= 1370.0) and (e >= max(0.008, 0.14 * self._env_ref))

            if not self._in_sync_run:
                if is_low:
                    self._in_sync_run = True
                    self._sync_run_start = idx
                    self._sync_run_env_sum = e
                    self._sync_run_len = 1
                    self._sync_high_count = 0
                self._scan_cursor += 1
            else:
                if is_low:
                    self._sync_run_env_sum += e
                    self._sync_run_len += 1
                    self._sync_high_count = 0
                    self._scan_cursor += 1
                else:
                    self._sync_high_count += 1
                    if self._sync_high_count < hi_break_needed:
                        self._scan_cursor += 1
                        continue
                    # Pulse finished; verify trailing samples exist before classifying fastbw v-sync.
                    p_end = idx - self._sync_high_count + 1
                    if p_end + post_needed > end_abs:
                        break
                    p_start = self._sync_run_start
                    dur_ms = (p_end - p_start) * 1000.0 / float(self.sample_rate)
                    self._in_sync_run = False
                    self._sync_high_count = 0
                    self._scan_cursor += 1
                    if self._try_autolock_unvis(p_start, p_end, dur_ms):
                        return

    # ------------------------------------------------------------------
    # Locked per-line sync tracking, slant cancellation, and decoding
    # ------------------------------------------------------------------

    def _find_line_sync(self, af: _ActiveFrame) -> Tuple[float, bool]:
        """Locate the current line's sync start with sub-sample matched filtering."""
        spec = af.spec
        sync_len = max(4, int(round(self._ms_to_samples(spec.sync_ms))))
        wing_len = max(2, int(round(self._ms_to_samples(min(1.5, max(0.8, spec.porch_ms or 1.2))))))
        # Search radius scales slightly with missed lines (flywheel) without crossing adjacent lines.
        if af.line_idx == 0:
            radius = self._ms_to_samples(6.0 if spec.name != "fastbw" else 3.5)
        else:
            base_r = self._ms_to_samples(5.5 if spec.name != "fastbw" else 3.5)
            extra = self._ms_to_samples(0.8 * min(af.missed_count, 8))
            radius = min(0.24 * af.nominal_line_samples, base_r + extra)

        win_start = int(math.floor(af.expected_sync_start - radius))
        win_end = int(math.ceil(af.expected_sync_start + radius + sync_len + wing_len))
        f_win, e_win = self._slice_abs(win_start, win_end)
        if len(f_win) < sync_len + wing_len + 3:
            return af.expected_sync_start, False

        # Score: +1 at 1200 Hz, 0 at 1380 Hz, -0.5 above 1470 Hz; weight by capped envelope
        # so deep fades cannot capture the sync correlator.
        env_w = np.clip(e_win / max(1e-3, 0.45 * self._env_ref), 0.0, 1.0)
        tone_score = np.clip(1.0 - np.abs(f_win - FREQ_SYNC) / 180.0, -0.5, 1.0) * env_w
        # Positive template over sync pulse, negative wing over following porch/scan (>1400 Hz).
        template = np.empty(sync_len + wing_len, dtype=np.float32)
        template[:sync_len] = 1.0 / float(sync_len)
        template[sync_len:] = -0.35 / float(wing_len)
        corr = np.correlate(tone_score, template, mode="valid")
        if len(corr) == 0:
            return af.expected_sync_start, False

        best_k = int(np.argmax(corr))
        best_val = float(corr[best_k])

        # Verify pulse envelope and frequency inside the detected sync region.
        p_e = e_win[best_k : best_k + sync_len]
        p_f = f_win[best_k : best_k + sync_len]
        mean_e = float(np.mean(p_e))
        med_f = float(np.median(p_f))
        locked = (
            mean_e >= max(0.01, 0.22 * self._env_ref)
            and abs(med_f - FREQ_SYNC) <= 110.0
            and best_val >= 0.30
        )
        if not locked:
            return af.expected_sync_start, False

        base_abs = float(max(win_start, self._buf_start))
        # Refine on the sync -> porch/scan trailing edge so a bright 2300 Hz pixel
        # at the end of the previous line never pulls the sync timing late.
        # Guard against noise-triggered crossings at low SNR by requiring agreement
        # with the matched-filter peak.
        scale = af.line_period_est / af.nominal_line_samples
        sync_len_f = self._ms_to_samples(spec.sync_ms) * scale
        search_lo = best_k + max(2, sync_len // 2)
        search_hi = min(len(f_win) - 1, best_k + sync_len + max(3, int(round(self._ms_to_samples(1.2)))))
        edge_pos: Optional[float] = None
        if spec.porch_ms > 0.0:
            thresh = 1350.0
        else:
            # FASTBW transitions directly from 1200 Hz sync into pixel 0 (1500..2300 Hz).
            post_slice = f_win[min(len(f_win) - 1, best_k + sync_len + 1) : min(len(f_win), best_k + sync_len + 4)]
            post_f = float(np.median(post_slice)) if len(post_slice) > 0 else FREQ_PORCH
            thresh = 0.5 * (FREQ_SYNC + float(np.clip(post_f, FREQ_PORCH, FREQ_WHITE)))
        # Require pulse to stay above thresh for >=2 samples to ignore single spikes.
        for k in range(search_lo, search_hi):
            f0 = float(f_win[k])
            f1 = float(f_win[k + 1])
            if f0 < thresh <= f1 and (f1 - f0) > 1e-3:
                if k + 2 < len(f_win) and float(f_win[k + 2]) < thresh - 40.0:
                    continue
                frac = (thresh - f0) / (f1 - f0)
                cand = base_abs + float(k) + frac
                # Accept trailing edge only if it agrees closely with correlator peak.
                if abs((cand - sync_len_f) - (base_abs + float(best_k))) <= self._ms_to_samples(1.0):
                    edge_pos = cand
                break

        if edge_pos is not None:
            return edge_pos - sync_len_f, True

        # Fallback: parabolic sub-sample refinement of correlation peak.
        delta = 0.0
        if 0 < best_k < len(corr) - 1:
            y0, y1, y2 = float(corr[best_k - 1]), float(corr[best_k]), float(corr[best_k + 1])
            denom = y0 - 2.0 * y1 + y2
            if abs(denom) > 1e-9:
                delta = float(np.clip(0.5 * (y0 - y2) / denom, -0.5, 0.5))

        return base_abs + float(best_k) + delta, True

    def _sample_scan_pixels(self, start_abs: float, dur_samps: float, num_pixels: int) -> np.ndarray:
        """Box-averaged fractional-clock sampler for ``num_pixels`` scanline values."""
        dw = dur_samps / float(num_pixels)
        centers = start_abs + (np.arange(num_pixels, dtype=np.float64) + 0.5) * dw
        if dw <= 1.25:
            freqs = self._interp_freq(centers)
        else:
            # 3-tap symmetric box average suppresses AWGN while preserving crisp edges.
            offsets = np.array([-0.32 * dw, 0.0, 0.32 * dw], dtype=np.float64)
            freqs = (
                self._interp_freq(centers + offsets[0])
                + self._interp_freq(centers + offsets[1])
                + self._interp_freq(centers + offsets[2])
            ) / 3.0
        return np.clip((freqs - FREQ_BLACK) * (255.0 / (FREQ_WHITE - FREQ_BLACK)), 0.0, 255.0)

    def _process_locked(self, completed: List[DecodedFrame], flush: bool = False) -> None:
        while self._active is not None:
            af = self._active
            spec = af.spec
            scale = af.line_period_est / af.nominal_line_samples
            line_len = af.line_period_est
            sync_margin = self._ms_to_samples(6.0 if spec.name != "fastbw" else 3.5)
            needed_end = af.expected_sync_start + line_len + sync_margin
            if not flush and self._buf_end() < needed_end:
                break
            if flush and self._buf_end() < af.expected_sync_start + self._ms_to_samples(spec.sync_ms):
                # No more audio for remaining lines; finalize if we locked enough.
                if af.locked_lines >= max(2, spec.height // 8):
                    completed.append(self._finalize_frame(af))
                else:
                    self._active = None
                break

            sync_start, locked = self._find_line_sync(af)
            if locked:
                af.anchors.append((af.line_idx, sync_start))
                af.locked_lines += 1
                af.missed_count = 0
                snr_pt = self._estimate_pulse_snr_db(
                    sync_start, sync_start + self._ms_to_samples(spec.sync_ms)
                )
                if snr_pt is not None:
                    af.snr_samples.append(snr_pt)
                if len(af.anchors) >= 3:
                    intercept, slope = _fit_line_robust(af.anchors, af.nominal_line_samples)
                    af.line_period_est = slope
                    af.slant_ppm = (slope / af.nominal_line_samples - 1.0) * 1e6
                    next_expected = intercept + slope * float(af.line_idx + 1)
                elif len(af.anchors) == 2:
                    di = af.anchors[1][0] - af.anchors[0][0]
                    if di > 0:
                        est = (af.anchors[1][1] - af.anchors[0][1]) / float(di)
                        if 0.95 * af.nominal_line_samples <= est <= 1.05 * af.nominal_line_samples:
                            af.line_period_est = est
                            af.slant_ppm = (est / af.nominal_line_samples - 1.0) * 1e6
                    next_expected = sync_start + af.line_period_est
                else:
                    next_expected = sync_start + af.line_period_est
                scale = af.line_period_est / af.nominal_line_samples
            else:
                af.missed_count += 1
                next_expected = af.expected_sync_start + af.line_period_est

            # Decode scanline using sync-locked start and slant-adjusted duration.
            scan_start = sync_start + self._ms_to_samples(spec.sync_ms + spec.porch_ms) * scale
            scan_dur = self._ms_to_samples(spec.scan_ms) * scale
            y_row = self._sample_scan_pixels(scan_start, scan_dur, spec.width)
            row = af.line_idx
            af.y_buf[row] = y_row

            if spec.name == "robot36":
                sep_start = scan_start + scan_dur
                sep_dur = self._ms_to_samples(spec.sep_ms) * scale
                sep_f, sep_e = self._slice_abs(sep_start + 0.18 * sep_dur, sep_start + 0.82 * sep_dur)
                if len(sep_f) >= 4 and float(np.mean(sep_e)) >= 0.18 * self._env_ref:
                    sep_med = float(np.median(sep_f))
                    if abs(sep_med - 1900.0) > 150.0:
                        is_cr = sep_med < 1900.0
                    else:
                        is_cr = (row % 2 == 0)
                else:
                    is_cr = (row % 2 == 0)

                c_start = sep_start + self._ms_to_samples(spec.sep_ms + spec.chroma_porch_ms) * scale
                c_dur = self._ms_to_samples(spec.chroma_scan_ms) * scale
                c_row = self._sample_scan_pixels(c_start, c_dur, spec.width)

                if is_cr:
                    af.cr_buf[row] = c_row
                    if row + 1 < spec.height:
                        af.cr_buf[row + 1] = c_row
                    if row > 0:
                        af.cb_buf[row] = af.cb_buf[row - 1]
                else:
                    af.cb_buf[row] = c_row
                    if row > 0:
                        af.cb_buf[row - 1] = c_row
                        af.cr_buf[row] = af.cr_buf[row - 1]
                        af.image[row - 1] = _ycbcr_to_rgb(
                            af.y_buf[row - 1], af.cr_buf[row - 1], af.cb_buf[row - 1]
                        )

                rgb_row = _ycbcr_to_rgb(af.y_buf[row], af.cr_buf[row], af.cb_buf[row])
                af.image[row] = rgb_row
                emit_pixels = rgb_row
            else:
                gray_row = np.rint(y_row).astype(np.uint8)
                af.image[row] = gray_row
                emit_pixels = gray_row

            snr_cur = float(np.median(af.snr_samples[-16:])) if af.snr_samples else 0.0
            if self.on_scanline is not None:
                self.on_scanline(
                    DecodedScanline(
                        frame_id=af.frame_id,
                        mode=spec.name,
                        line=row,
                        total_lines=spec.height,
                        pixels=emit_pixels.copy(),
                        sync_locked=locked,
                        slant_ppm=af.slant_ppm,
                        snr_est_db=snr_cur,
                    )
                )

            af.line_idx += 1
            af.expected_sync_start = next_expected

            if af.line_idx >= spec.height:
                frame_end = sync_start + af.line_period_est
                completed.append(self._finalize_frame(af))
                # Resume IDLE scanning cleanly right at the end of the last line
                # so continuous fastbw frames back-to-back are never missed.
                self._scan_cursor = max(self._buf_start, int(math.floor(frame_end - self._ms_to_samples(2.0))))
                return

    def _finalize_frame(self, af: _ActiveFrame) -> DecodedFrame:
        if len(af.anchors) >= 2:
            _, slope = _fit_line_robust(af.anchors, af.nominal_line_samples)
            slant_ppm = float((slope / af.nominal_line_samples - 1.0) * 1e6)
        else:
            slant_ppm = float(af.slant_ppm)
        snr_est_db = float(np.median(af.snr_samples)) if af.snr_samples else 0.0
        frame = DecodedFrame(
            frame_id=af.frame_id,
            mode=af.spec.name,
            image=af.image.copy(),
            width=af.spec.width,
            height=af.spec.height,
            color=af.spec.color,
            vis_code=af.vis_code,
            slant_ppm=slant_ppm,
            snr_est_db=snr_est_db,
            sync_locked_lines=af.locked_lines,
            total_lines=af.spec.height,
        )
        self._active = None
        if self.on_frame is not None:
            self.on_frame(frame)
        return frame

    def _trim_buffer(self) -> None:
        keep_idle = int(self._ms_to_samples(1000.0))
        if self._active is not None:
            safe_floor = int(math.floor(self._active.expected_sync_start - self._ms_to_samples(40.0)))
        else:
            safe_floor = min(self._scan_cursor, self._buf_end()) - keep_idle
            if self._in_sync_run:
                safe_floor = min(safe_floor, self._sync_run_start - int(self._ms_to_samples(350.0)))
        drop = safe_floor - self._buf_start
        if drop > max(2048, self.sample_rate // 2):
            self._buf_f = self._buf_f[drop:]
            self._buf_e = self._buf_e[drop:]
            self._buf_start += drop

    # ------------------------------------------------------------------
    # Public streaming interface
    # ------------------------------------------------------------------

    def feed(self, samples: np.ndarray) -> List[DecodedFrame]:
        """Feed a chunk of mono float samples and return any newly finalized frames."""
        freq, env = self._frontend(samples)
        if len(freq) == 0:
            return []
        self._update_env_ref(env)
        if len(self._buf_f) == 0:
            self._buf_f = freq
            self._buf_e = env
        else:
            self._buf_f = np.concatenate([self._buf_f, freq])
            self._buf_e = np.concatenate([self._buf_e, env])
        self._total_samples += len(freq)

        completed: List[DecodedFrame] = []
        while True:
            if self._active is None:
                prev_cursor = self._scan_cursor
                self._scan_idle()
                if self._active is None:
                    if self._scan_cursor == prev_cursor:
                        break
                    break
            else:
                prev_line = self._active.line_idx
                self._process_locked(completed, flush=False)
                if self._active is not None and self._active.line_idx == prev_line:
                    break

        self._trim_buffer()
        return completed

    def flush(self) -> List[DecodedFrame]:
        """Flush buffered tail samples (feeds short zero tail for FIR delay)."""
        completed: List[DecodedFrame] = []
        tail_zeros = np.zeros(len(self._bp_kernel), dtype=np.float32)
        completed.extend(self.feed(tail_zeros))
        if self._active is not None:
            self._process_locked(completed, flush=True)
        self._trim_buffer()
        return completed
