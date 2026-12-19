#!/usr/bin/env python3
"""CLI tool for encoding and decoding SSTV WAV files using ``howlink.sstv_dsp``."""

from __future__ import annotations

import argparse
import sys
import wave
from pathlib import Path

import numpy as np

# Allow running directly as ``python tools/sstv_wav.py`` from any working directory.
_REPO_ROOT = Path(__file__).resolve().parent.parent
if str(_REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(_REPO_ROOT))

from howlink import sstv_dsp  # noqa: E402


def write_wav(path: Path, samples: np.ndarray, sample_rate: int) -> None:
    """Write mono float32 samples in [-1, 1] as 16-bit PCM WAV."""
    path.parent.mkdir(parents=True, exist_ok=True)
    clipped = np.clip(np.asarray(samples, dtype=np.float32).reshape(-1), -1.0, 1.0)
    pcm = np.rint(clipped * 32767.0).astype("<i2")
    with wave.open(str(path), "wb") as wf:
        wf.setnchannels(1)
        wf.setsampwidth(2)
        wf.setframerate(int(sample_rate))
        wf.writeframes(pcm.tobytes())


def read_wav(path: Path) -> tuple[np.ndarray, int]:
    """Read a PCM WAV file as mono float32 samples in [-1, 1] and its sample rate."""
    with wave.open(str(path), "rb") as wf:
        nchannels = wf.getnchannels()
        sampwidth = wf.getsampwidth()
        sample_rate = wf.getframerate()
        nframes = wf.getnframes()
        raw = wf.readframes(nframes)

    if sampwidth == 1:
        arr = (np.frombuffer(raw, dtype=np.uint8).astype(np.float32) - 128.0) / 128.0
    elif sampwidth == 2:
        arr = np.frombuffer(raw, dtype="<i2").astype(np.float32) / 32768.0
    elif sampwidth == 4:
        arr = np.frombuffer(raw, dtype="<i4").astype(np.float32) / 2147483648.0
    else:
        raise ValueError(f"Unsupported WAV sample width: {sampwidth} bytes")

    if nchannels > 1:
        arr = arr.reshape(-1, nchannels).mean(axis=1).astype(np.float32)
    return arr, int(sample_rate)


def _encode(args: argparse.Namespace) -> int:
    spec = sstv_dsp.get_mode_spec(args.mode)
    if args.image:
        img = sstv_dsp.load_and_resize(
            args.image, spec.width, spec.height, color=spec.color
        )
    else:
        img = sstv_dsp.generate_test_pattern(
            spec.width, spec.height, color=spec.color, label=args.label
        )

    mod = sstv_dsp.SstvModulator(sample_rate=args.rate)
    samples = mod.encode_frame(img, mode=spec.name, include_vis=not args.no_vis)
    out_path = Path(args.out)
    write_wav(out_path, samples, args.rate)
    dur_s = len(samples) / float(args.rate)
    print(
        f"encoded mode={spec.name} size={spec.width}x{spec.height} "
        f"rate={args.rate} duration_s={dur_s:.2f} out={out_path}"
    )
    return 0


def _decode(args: argparse.Namespace) -> int:
    in_path = Path(args.decode)
    samples, sample_rate = read_wav(in_path)
    demod = sstv_dsp.SstvDemodulator(sample_rate=sample_rate)

    frames: list[sstv_dsp.DecodedFrame] = []
    chunk_size = max(512, sample_rate // 10)
    for idx in range(0, len(samples), chunk_size):
        frames.extend(demod.feed(samples[idx : idx + chunk_size]))
    frames.extend(demod.flush())

    if not frames:
        print(f"error: no SSTV frame decoded from {in_path}", file=sys.stderr)
        return 1

    frame = frames[0]
    out_png = Path(args.out_png)
    out_png.parent.mkdir(parents=True, exist_ok=True)
    out_png.write_bytes(frame.to_png())
    print(
        f"decoded mode={frame.mode} lines={frame.sync_locked_lines}/{frame.total_lines} "
        f"size={frame.width}x{frame.height} "
        f"snr_est_db={frame.snr_est_db:.2f} slant_ppm={frame.slant_ppm:.1f} "
        f"out_png={out_png}"
    )
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Encode or decode HOWLINK SSTV WAV files (Robot 8 B/W, FASTBW, Robot 36)."
    )
    parser.add_argument(
        "--decode",
        metavar="IN.wav",
        help="Decode an SSTV WAV file to PNG instead of encoding.",
    )
    parser.add_argument(
        "--out-png",
        metavar="OUT.png",
        help="Output PNG path when --decode is used.",
    )
    parser.add_argument(
        "--mode",
        choices=tuple(sstv_dsp.MODES.keys()),
        default="robot8bw",
        help="SSTV mode for encoding (default: robot8bw).",
    )
    parser.add_argument(
        "--image",
        metavar="PATH",
        help="Input image path to encode (defaults to generated test pattern).",
    )
    parser.add_argument(
        "--label",
        default="HOWLINK",
        help="Label text for generated test pattern when --image is omitted.",
    )
    parser.add_argument(
        "--rate",
        type=int,
        default=8000,
        help="WAV sample rate in Hz (e.g. 8000 or 48000; default: 8000).",
    )
    parser.add_argument(
        "--no-vis",
        action="store_true",
        help="Omit VIS header when encoding.",
    )
    parser.add_argument(
        "--out",
        metavar="OUT.wav",
        help="Output WAV path for encode mode.",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)

    if args.decode:
        if not args.out_png:
            parser.error("--out-png is required with --decode")
        return _decode(args)

    if not args.out:
        parser.error("--out is required in encode mode")
    if args.rate <= 0:
        parser.error("--rate must be positive")
    return _encode(args)


if __name__ == "__main__":
    raise SystemExit(main())
