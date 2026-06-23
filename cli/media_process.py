#!/usr/bin/env python3
"""
Media Process CLI — beautiful terminal interface for local media processing.

Usage:
  python cli/media_process.py INPUT_FILE -o OUTPUT_DIR
  ./bin/media-cli INPUT_FILE -o OUTPUT_DIR
"""
from __future__ import annotations

import argparse
import asyncio
import logging
import sys
from collections import deque
from contextlib import contextmanager
from datetime import datetime
from pathlib import Path
from typing import Deque, Iterator, Optional, Tuple

from rich import box
from rich.align import Align
from rich.console import Console, Group
from rich.live import Live
from rich.panel import Panel
from rich.progress import BarColumn, Progress, SpinnerColumn, TaskProgressColumn, TextColumn
from rich.rule import Rule
from rich.table import Table
from rich.text import Text

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))


def _ensure_utf8_stdio() -> None:
    for stream in (sys.stdout, sys.stderr):
        reconfigure = getattr(stream, "reconfigure", None)
        if callable(reconfigure):
            try:
                reconfigure(encoding="utf-8")
            except (OSError, ValueError):
                pass


_ensure_utf8_stdio()

from config.bootstrap import setup_project_env

setup_project_env()

try:
    from dotenv import load_dotenv

    load_dotenv(PROJECT_ROOT / ".env")
    load_dotenv(PROJECT_ROOT / ".env.local")
except ImportError:
    pass

from batch_folder_processor import detect_media_kind, process_file

console = Console()
error_console = Console(stderr=True)

THEME = {
    "brand": "#7C3AED",
    "accent": "#06B6D4",
    "success": "#22C55E",
    "warning": "#F59E0B",
    "error": "#EF4444",
    "muted": "#64748B",
    "image": "#A78BFA",
    "video": "#38BDF8",
}


def _format_bytes(size: int) -> str:
    if size <= 0:
        return "—"
    units = ["B", "KB", "MB", "GB"]
    value = float(size)
    for unit in units:
        if value < 1024 or unit == units[-1]:
            return f"{value:.1f} {unit}" if unit != "B" else f"{int(value)} B"
        value /= 1024
    return f"{size} B"


def _human_duration(seconds: float) -> str:
    if seconds <= 0:
        return "—"
    minutes, secs = divmod(int(seconds), 60)
    hours, minutes = divmod(minutes, 60)
    if hours:
        return f"{hours}h {minutes}m {secs}s"
    if minutes:
        return f"{minutes}m {secs}s"
    return f"{secs}s"


def localize_progress_message(message: str) -> str:
    return message


LIVE_DISPLAY_KWARGS = {
    "refresh_per_second": 8,
    "screen": True,
    "transient": False,
}


_QUIET_LOGGER_NAMES = (
    "batch_folder_processor",
    "batch_image_processor",
    "batch_video_processor",
    "shared.storage",
    "utils.gpu_detector",
    "processors.image_processor",
    "processors.video_processor",
)


@contextmanager
def quiet_worker_logs() -> Iterator[None]:
    previous: dict[str, int] = {}
    for name in _QUIET_LOGGER_NAMES:
        log = logging.getLogger(name)
        previous[name] = log.level
        log.setLevel(logging.WARNING)
    try:
        yield
    finally:
        for name, level in previous.items():
            logging.getLogger(name).setLevel(level)


class LiveProgressDisplay:
    """Rich live UI wired to worker progress_callback."""

    def __init__(self, input_path: Path, output_path: Path, kind: str):
        self.input_path = input_path
        self.output_path = output_path
        self.kind = kind
        self.messages: Deque[Tuple[str, str, str]] = deque(maxlen=12)
        self.current_pct = 0.0
        self.failed = False

        self.progress = Progress(
            SpinnerColumn(style=THEME["accent"]),
            TextColumn("[bold]{task.description}"),
            BarColumn(bar_width=40, complete_style=THEME["brand"], finished_style=THEME["success"]),
            TaskProgressColumn(),
            expand=True,
        )
        self.task_id = self.progress.add_task("Preparing...", total=100)

    async def __call__(self, pct: float, message: str) -> None:
        message = localize_progress_message(message)
        ts = datetime.now().strftime("%H:%M:%S")
        if pct < 0:
            self.failed = True
            self.messages.append((ts, message, THEME["error"]))
            self.progress.update(self.task_id, description="Processing failed")
        else:
            self.current_pct = max(self.current_pct, pct)
            self.progress.update(self.task_id, completed=self.current_pct, description=message)
            self.messages.append((ts, message, THEME["accent"]))

    def _header(self) -> Panel:
        kind_color = THEME["image"] if self.kind == "image" else THEME["video"]
        kind_label = "Image" if self.kind == "image" else "Video"
        grid = Table.grid(padding=(0, 2))
        grid.add_column(style=THEME["muted"], justify="right", width=8)
        grid.add_column()
        grid.add_row("Input", str(self.input_path))
        grid.add_row("Output", str(self.output_path))
        grid.add_row("Type", Text(kind_label, style=f"bold {kind_color}"))

        title = Text(" Media Process ", style=f"bold {THEME['brand']}")
        return Panel(
            grid,
            title=title,
            subtitle="[dim]local worker · no queue[/dim]",
            border_style=THEME["brand"],
            box=box.ROUNDED,
            padding=(1, 2),
        )

    def _log_panel(self) -> Panel:
        if not self.messages:
            body = Text("Waiting for worker events...", style=THEME["muted"])
        else:
            lines = []
            for ts, msg, color in self.messages:
                lines.append(Text.assemble((f" {ts} ", THEME["muted"]), (msg, color)))
            body = Group(*lines)

        return Panel(
            body,
            title="[bold]Worker Events[/bold]",
            border_style=THEME["muted"],
            box=box.ROUNDED,
            padding=(0, 1),
        )

    def render(self):
        return Group(
            self._header(),
            Rule(style=THEME["muted"]),
            self.progress,
            self._log_panel(),
        )


class BatchFolderProgressDisplay:
    """Rich live UI for batch folder processing."""

    def __init__(self, input_dir: Path, output_dir: Path, total_files: int):
        self.input_dir = input_dir
        self.output_dir = output_dir
        self.total_files = total_files
        self.current_index = 0
        self.current_file: Optional[Path] = None
        self.current_kind = "image"
        self.messages: Deque[Tuple[str, str, str]] = deque(maxlen=12)
        self.current_pct = 0.0
        self.completed_ok = 0
        self.completed_failed = 0

        self.batch_progress = Progress(
            SpinnerColumn(style=THEME["accent"]),
            TextColumn("[bold]{task.description}"),
            BarColumn(bar_width=30, complete_style=THEME["brand"], finished_style=THEME["success"]),
            TaskProgressColumn(),
            expand=True,
        )
        self.file_progress = Progress(
            TextColumn("[dim]{task.description}"),
            BarColumn(bar_width=30, complete_style=THEME["accent"], finished_style=THEME["success"]),
            TaskProgressColumn(),
            expand=True,
        )
        self.batch_task = self.batch_progress.add_task("Preparing...", total=max(total_files, 1))
        self.file_task = self.file_progress.add_task("Waiting for file...", total=100)

    def start_file(self, file_path: Path, index: int, kind: str) -> None:
        self.current_index = index
        self.current_file = file_path
        self.current_kind = kind
        self.current_pct = 0.0
        kind_label = "Image" if kind == "image" else "Video"
        self.batch_progress.update(
            self.batch_task,
            description=f"File {index + 1} of {self.total_files}",
        )
        self.file_progress.update(
            self.file_task,
            completed=0,
            description=f"{kind_label}: {file_path.name}",
        )

    def finish_file(self, success: bool) -> None:
        if success:
            self.completed_ok += 1
        else:
            self.completed_failed += 1
        self.batch_progress.update(self.batch_task, completed=self.completed_ok + self.completed_failed)
        self.file_progress.update(self.file_task, completed=100)

    async def __call__(self, pct: float, message: str) -> None:
        message = localize_progress_message(message)
        ts = datetime.now().strftime("%H:%M:%S")
        if pct < 0:
            self.messages.append((ts, message, THEME["error"]))
            self.file_progress.update(self.file_task, description="File processing failed")
        else:
            self.current_pct = max(self.current_pct, pct)
            self.file_progress.update(
                self.file_task,
                completed=self.current_pct,
                description=message,
            )
            self.messages.append((ts, message, THEME["accent"]))

    def _header(self) -> Panel:
        grid = Table.grid(padding=(0, 2))
        grid.add_column(style=THEME["muted"], justify="right", width=14)
        grid.add_column()
        grid.add_row("Input folder", str(self.input_dir))
        grid.add_row("Output folder", str(self.output_dir))
        grid.add_row("File count", str(self.total_files))

        title = Text(" Folder Processing ", style=f"bold {THEME['brand']}")
        return Panel(
            grid,
            title=title,
            subtitle="[dim]local worker · no queue[/dim]",
            border_style=THEME["brand"],
            box=box.ROUNDED,
            padding=(1, 2),
        )

    def _log_panel(self) -> Panel:
        if not self.messages:
            body = Text("Waiting for worker events...", style=THEME["muted"])
        else:
            lines = [Text.assemble((f" {ts} ", THEME["muted"]), (msg, color)) for ts, msg, color in self.messages]
            body = Group(*lines)

        return Panel(
            body,
            title="[bold]Worker Events[/bold]",
            border_style=THEME["muted"],
            box=box.ROUNDED,
            padding=(0, 1),
        )

    def render(self):
        return Group(
            self._header(),
            Rule(style=THEME["muted"]),
            self.batch_progress,
            self.file_progress,
            self._log_panel(),
        )


def _build_image_summary_table(worker: dict) -> Table:
    table = Table(show_header=False, box=box.SIMPLE, padding=(0, 1))
    table.add_column("key", style=THEME["muted"], justify="right")
    table.add_column("value")

    info = worker.get("image_info") or {}
    table.add_row("Dimensions", f"{info.get('width', '?')} × {info.get('height', '?')}")
    table.add_row("Format", str(info.get("format", "—")))
    table.add_row("Orientation", str(info.get("orientation", "—")))
    table.add_row("Original size", _format_bytes(int(info.get("file_size") or 0)))
    table.add_row("Transparency", "Yes" if info.get("has_transparency") else "No")

    variants = worker.get("variants") or []
    table.add_row("Variant count", str(len(variants)))
    for variant in variants[:6]:
        label = variant.get("type", "?")
        size = variant.get("size") or f"{variant.get('width')}x{variant.get('height')}"
        table.add_row(
            f"  ↳ {label}",
            f"{size} · {_format_bytes(int(variant.get('file_size') or 0))} · {variant.get('format', '')}",
        )
    if len(variants) > 6:
        table.add_row("", f"[dim]+{len(variants) - 6} more[/dim]")

    return table


def _build_video_summary_table(worker: dict) -> Table:
    table = Table(show_header=False, box=box.SIMPLE, padding=(0, 1))
    table.add_column("key", style=THEME["muted"], justify="right")
    table.add_column("value")

    info = worker.get("video_info") or {}
    table.add_row("Dimensions", f"{info.get('width', '?')} × {info.get('height', '?')}")
    table.add_row("Duration", _human_duration(float(info.get("duration") or 0)))
    table.add_row("FPS", str(info.get("fps", "—")))
    table.add_row("Codec", str(info.get("codec", "—")))
    table.add_row("Original quality", str(info.get("original_quality", "—")))
    table.add_row("Audio", "Yes" if info.get("has_audio") else "No")
    table.add_row("Original size", _format_bytes(int(info.get("file_size") or 0)))
    table.add_row("Content type", str(worker.get("content_type", "—")))
    table.add_row("Segment duration", f"{worker.get('segment_duration', '—')}s")

    variants = worker.get("variants") or []
    table.add_row("HLS qualities", str(len(variants)))
    for variant in variants:
        quality = variant.get("quality", "?")
        res = variant.get("resolution", "—")
        segs = variant.get("segment_count", "—")
        enc = variant.get("encoder", "—")
        table.add_row(
            f"  ↳ {quality}",
            f"{res} · {segs} segment · {enc} · {_format_bytes(int(variant.get('total_size') or 0))}",
        )

    if worker.get("hls_manifest_url"):
        table.add_row("manifest", str(worker["hls_manifest_url"]))

    thumb = worker.get("thumbnail_image")
    if thumb and thumb.get("success"):
        table.add_row("thumbnail", "[green]Optimized[/green]")

    return table


def _print_result(result, *, json_output: bool) -> int:
    if json_output:
        import json

        payload = {
            "success": result.success,
            "input": result.path,
            "kind": result.kind,
            "output_dir": result.output_dir,
            "error": result.error,
            "details": result.details,
            "worker_result": result.worker_result,
        }
        console.print_json(json.dumps(payload, indent=2, ensure_ascii=False, default=str))
        return 0 if result.success else 1

    console.print()
    if not result.success:
        error_console.print(
            Panel(
                result.error or "Unknown error",
                title="[bold red]Processing Failed[/bold red]",
                border_style=THEME["error"],
                box=box.ROUNDED,
            )
        )
        return 1

    worker = result.worker_result or {}
    if result.kind == "image":
        summary = _build_image_summary_table(worker)
        title = "Image Summary"
    else:
        summary = _build_video_summary_table(worker)
        title = "Video Summary"

    console.print(
        Panel(
            summary,
            title=f"[bold {THEME['success']}]{title}[/bold {THEME['success']}]",
            subtitle=f"Files saved to: {result.output_dir}",
            border_style=THEME["success"],
            box=box.ROUNDED,
            padding=(1, 2),
        )
    )

    footer = Table.grid(padding=(0, 2))
    footer.add_column(justify="center")
    footer.add_row(
        Text.assemble(
            ("✓ ", THEME["success"]),
            ("Processing completed successfully", "bold"),
        )
    )
    footer.add_row(
        Text.assemble(
            ("Files copied: ", THEME["muted"]),
            (str(result.details.get("files_copied", 0)), "bold"),
        )
    )
    console.print(Panel(Align.center(footer), border_style=THEME["success"], box=box.ROUNDED))
    return 0


def _print_banner() -> None:
    banner = Text.assemble(
        ("◆ ", THEME["brand"]),
        ("Media CLI", f"bold {THEME['brand']}"),
        (" · Local Media Processing", THEME["muted"]),
    )
    console.print()
    console.print(Panel(Align.center(banner), border_style=THEME["brand"], box=box.HEAVY, padding=(0, 2)))
    console.print()


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="media-cli",
        description="Process images or videos with live progress and worker details",
    )
    parser.add_argument("input", help="Input file path (image or video)")
    parser.add_argument(
        "-o",
        "--output",
        required=True,
        help="Output folder for processed files",
    )
    parser.add_argument(
        "--media-id",
        type=int,
        default=1000,
        help="Internal media ID for processing (default: 1000)",
    )
    parser.add_argument(
        "--json",
        action="store_true",
        help="Output JSON instead of the graphical UI",
    )
    parser.add_argument(
        "-q",
        "--quiet",
        action="store_true",
        help="Skip banner and live UI (final result only)",
    )
    return parser


async def _run(args: argparse.Namespace) -> int:
    input_path = Path(args.input).expanduser().resolve()
    output_path = Path(args.output).expanduser().resolve()

    if not input_path.is_file():
        error_console.print(f"[red]Input file not found:[/red] {input_path}")
        return 1

    kind = detect_media_kind(input_path)
    if not kind:
        error_console.print(
            f"[red]Unsupported format:[/red] {input_path.suffix}\n"
            "[dim]Supported formats: jpg, png, webp, mp4, mov, mkv, ...[/dim]"
        )
        return 2

    if not args.quiet and not args.json:
        _print_banner()

    if args.json or args.quiet:
        result = await process_file(
            str(input_path),
            str(output_path),
            media_id=args.media_id,
        )
        return _print_result(result, json_output=args.json)

    display = LiveProgressDisplay(input_path, output_path, kind)
    with Live(display.render(), console=console, **LIVE_DISPLAY_KWARGS) as live:

        async def callback(pct: float, message: str) -> None:
            await display(pct, message)
            live.update(display.render())

        result = await process_file(
            str(input_path),
            str(output_path),
            media_id=args.media_id,
            progress_callback=callback,
        )
        if result.success:
            display.progress.update(display.task_id, completed=100, description="Completed")
        live.update(display.render())

    return _print_result(result, json_output=False)


def main() -> int:
    parser = build_parser()
    args = parser.parse_args()
    try:
        return asyncio.run(_run(args))
    except KeyboardInterrupt:
        error_console.print("\n[yellow]Cancelled by user[/yellow]")
        return 130
    except FileNotFoundError as exc:
        error_console.print(f"[red]{exc}[/red]")
        return 1
    except ValueError as exc:
        error_console.print(f"[red]{exc}[/red]")
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
