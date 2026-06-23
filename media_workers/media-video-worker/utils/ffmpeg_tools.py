"""Resolve ffmpeg/ffprobe executables across PATH, env vars, and fallbacks."""
from __future__ import annotations

import os
import shutil
from functools import lru_cache
from pathlib import Path

_FFMPEG_MISSING_MSG = (
    "FFmpeg not found. Install FFmpeg and add it to PATH, set FFMPEG_PATH or "
    "FFMPEG_BIN, or install the bundled fallback: pip install static-ffmpeg"
)


def _exe_name(name: str) -> str:
    return f"{name}.exe" if os.name == "nt" else name


def _is_executable(path: str | Path) -> bool:
    return Path(path).is_file()


@lru_cache(maxsize=1)
def get_ffmpeg_executable() -> str | None:
    explicit = os.getenv("FFMPEG_PATH")
    if explicit and _is_executable(explicit):
        return str(Path(explicit).resolve())

    bin_dir = os.getenv("FFMPEG_BIN")
    if bin_dir:
        candidate = Path(bin_dir).expanduser() / _exe_name("ffmpeg")
        if candidate.is_file():
            return str(candidate.resolve())

    found = shutil.which("ffmpeg")
    if found:
        return found

    try:
        import static_ffmpeg

        static_ffmpeg.add_paths()
        found = shutil.which("ffmpeg")
        if found:
            return found
    except ImportError:
        pass

    return None


@lru_cache(maxsize=1)
def get_ffprobe_executable() -> str | None:
    explicit = os.getenv("FFPROBE_PATH")
    if explicit and _is_executable(explicit):
        return str(Path(explicit).resolve())

    ffmpeg = get_ffmpeg_executable()
    if ffmpeg:
        sibling = Path(ffmpeg).with_name(_exe_name("ffprobe"))
        if sibling.is_file():
            return str(sibling.resolve())

    bin_dir = os.getenv("FFMPEG_BIN")
    if bin_dir:
        candidate = Path(bin_dir).expanduser() / _exe_name("ffprobe")
        if candidate.is_file():
            return str(candidate.resolve())

    found = shutil.which("ffprobe")
    if found:
        return found

    try:
        import static_ffmpeg

        static_ffmpeg.add_paths()
        found = shutil.which("ffprobe")
        if found:
            return found
    except ImportError:
        pass

    return None


def require_ffmpeg_tools() -> tuple[str, str]:
    ffmpeg = get_ffmpeg_executable()
    ffprobe = get_ffprobe_executable()
    if not ffmpeg or not ffprobe:
        raise FileNotFoundError(_FFMPEG_MISSING_MSG)
    return ffmpeg, ffprobe
