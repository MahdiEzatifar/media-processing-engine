#!/usr/bin/env python3
"""Interactive menu for Media CLI — runs until the user chooses exit."""
from __future__ import annotations
from cli.media_process import (
    BatchFolderProgressDisplay,
    LiveProgressDisplay,
    LIVE_DISPLAY_KWARGS,
    THEME,
    _print_banner,
    _print_result,
    quiet_worker_logs,
)
from batch_folder_processor import detect_media_kind, discover_media_files, process_file, process_folder
from config.bootstrap import setup_project_env

import asyncio
import sys
from pathlib import Path
from typing import Optional

from rich import box
from rich.align import Align
from rich.console import Console, Group
from rich.live import Live
from rich.panel import Panel
from rich.prompt import Prompt
from rich.rule import Rule
from rich.table import Table
from rich.text import Text

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))


setup_project_env()

try:
    from dotenv import load_dotenv

    load_dotenv(PROJECT_ROOT / ".env")
    load_dotenv(PROJECT_ROOT / ".env.local")
except ImportError:
    pass


console = Console()
error_console = Console(stderr=True)

MAIN_MENU = [
    ("1", "Image Process", "image"),
    ("2", "Video Process", "video"),
    ("3", "Mixed Folder Process", "mixed_folder"),
    ("0", "Exit", "exit"),
]

SUB_MENU = [
    ("1", "Folder Input", "folder"),
    ("2", "File Input", "file"),
    ("0", "Back", "back"),
]


def _print_main_menu() -> None:
    console.print()
    table = Table(show_header=False, box=box.SIMPLE, padding=(0, 2))
    table.add_column(style=THEME["brand"], justify="center", width=4)
    table.add_column()

    for key, label, _ in MAIN_MENU:
        table.add_row(key, label)

    banner = Text.assemble(
        ("◆ ", THEME["brand"]),
        ("Media CLI", f"bold {THEME['brand']}"),
        (" · Main Menu", THEME["muted"]),
    )
    console.print(Panel(Align.center(banner),
                  border_style=THEME["brand"], box=box.HEAVY, padding=(0, 2)))
    console.print(Panel(table, title="[bold]Select An Option[/bold]",
                  border_style=THEME["muted"], box=box.ROUNDED))
    console.print()


def _print_sub_menu(kind_label: str) -> None:
    console.print()
    table = Table(show_header=False, box=box.SIMPLE, padding=(0, 2))
    table.add_column(style=THEME["accent"], justify="center", width=4)
    table.add_column()

    for key, label, _ in SUB_MENU:
        table.add_row(key, label)

    console.print(
        Panel(
            table,
            title=f"[bold]{kind_label}[/bold]",
            subtitle="[dim]0 = Return to main menu[/dim]",
            border_style=THEME["accent"],
            box=box.ROUNDED,
        )
    )
    console.print()


def _read_choice(options: list[tuple[str, str, str]], prompt: str = "choice") -> str:
    valid = {key: action for key, _, action in options}
    labels = " / ".join(key for key, _, _ in options)

    while True:
        raw = Prompt.ask(f"[bold]{prompt}[/bold]", default="0").strip()
        if raw in valid:
            return valid[raw]
        error_console.print(
            f"[red]Invalid option.[/red] Enter one of these: {labels}")


def _resolve_path(raw: str, *, must_exist: bool, kind: Optional[str] = None) -> Optional[Path]:
    path = Path(raw.strip().strip('"').strip("'")).expanduser().resolve()

    if must_exist and not path.exists():
        error_console.print(f"[red]Path not found:[/red] {path}")
        return None

    if kind == "file" and must_exist and not path.is_file():
        error_console.print(f"[red]The file is not valid:[/red] {path}")
        return None

    if kind == "dir" and must_exist and not path.is_dir():
        error_console.print(f"[red]The folder is not valid:[/red] {path}")
        return None

    return path


def _ask_output_dir(default: Path) -> Path:
    raw = Prompt.ask(
        "[bold]Output Folder[/bold]",
        default=str(default),
    )
    output = Path(raw.strip().strip('"\'')).expanduser()
    output.mkdir(parents=True, exist_ok=True)
    return output.resolve()


async def _run_single_file(kind: str) -> None:
    kind_label = "Image" if kind == "image" else "Video"
    raw_input = Prompt.ask(f"[bold]File path {kind_label}[/bold]")
    input_path = _resolve_path(raw_input, must_exist=True, kind="file")
    if not input_path:
        return

    detected = detect_media_kind(input_path)
    if detected != kind:
        error_console.print(
            f"[red]The file type does not match your selection.[/red] "
            f"Expected {kind_label}, got: {detected or input_path.suffix}"
        )
        return

    default_output = input_path.parent / f"{input_path.stem}_processed"
    output_path = _ask_output_dir(default_output)

    _print_banner()

    display = LiveProgressDisplay(input_path, output_path, kind)
    with quiet_worker_logs():
        with Live(display.render(), console=console, **LIVE_DISPLAY_KWARGS) as live:

            async def callback(pct: float, message: str) -> None:
                await display(pct, message)
                live.update(display.render())

            result = await process_file(
                str(input_path),
                str(output_path),
                progress_callback=callback,
            )
            if result.success:
                display.progress.update(
                    display.task_id, completed=100, description="Completed")
            live.update(display.render())

    _print_result(result, json_output=False)
    console.print()


async def _run_folder(kind: Optional[str] = None) -> None:
    if kind == "image":
        kind_label = "Image"
    elif kind == "video":
        kind_label = "Video"
    else:
        kind_label = "Mixed Media"

    prompt = f"[bold]{kind_label} folder path[/bold]"
    raw_input = Prompt.ask(prompt)
    input_dir = _resolve_path(raw_input, must_exist=True, kind="dir")
    if not input_dir:
        return

    default_output = input_dir.parent / f"{input_dir.name}_processed"
    output_dir = _ask_output_dir(default_output)
    same_dir = input_dir.resolve() == output_dir.resolve()

    images, videos = discover_media_files(
        input_dir,
        output_dir=None if same_dir else output_dir
    )
    if same_dir:
        images = [f for f in images if "_processed" not in f.name]
        videos = [f for f in videos if "_processed" not in f.name]
    if kind == "image":
        videos = []
    elif kind == "video":
        images = []

    total = len(images) + len(videos)
    if total == 0:
        error_console.print(
            "[yellow]No media files found in this folder.[/yellow]")
        console.print()
        return

    _print_banner()
    display = BatchFolderProgressDisplay(input_dir, output_dir, total)

    with quiet_worker_logs():
        with Live(display.render(), console=console, **LIVE_DISPLAY_KWARGS) as live:

            async def on_file_start(file_path: Path, index: int, file_kind: str) -> None:
                display.start_file(file_path, index, file_kind)
                live.update(display.render())

            async def on_file_complete(result) -> None:
                display.finish_file(result.success)
                live.update(display.render())

            async def callback(pct: float, message: str) -> None:
                await display(pct, message)
                live.update(display.render())

            try:
                summary = await process_folder(
                    str(input_dir),
                    output_folder=str(output_dir),
                    kind_filter=kind if kind else None,
                    progress_callback=callback,
                    on_file_start=on_file_start,
                    on_file_complete=on_file_complete,
                )
            except FileNotFoundError as exc:
                error_console.print(f"[red]{exc}[/red]")
                return

    ok = summary["processed_ok"]
    total = summary["images_found"] + summary["videos_found"]
    color = THEME["success"] if summary["failed"] == 0 else THEME["warning"]

    stats = Table.grid(padding=(0, 2))
    stats.add_column(style=THEME["muted"], justify="right")
    stats.add_column()
    stats.add_row("Input folder", summary["input_folder"])
    stats.add_row("Output folder", summary["output_folder"])
    stats.add_row("Succeeded", f"{ok}/{total}")
    stats.add_row("Failed", str(summary["failed"]))

    file_rows = Table(show_header=True, box=box.SIMPLE, padding=(0, 1))
    file_rows.add_column("File", style=THEME["muted"])
    file_rows.add_column("Status", justify="center")
    file_rows.add_column("Output")
    for item in summary["results"]:
        status = Text("✓", style=THEME["success"]) if item["success"] else Text(
            "✗", style=THEME["error"])
        output = item.get("output_dir") or "—"
        file_rows.add_row(Path(item["file"]).name, status, output)

    console.print(
        Panel(
            Group(stats, Rule(style=THEME["muted"]), file_rows),
            title=f"[bold {color}]{kind_label} Folder Processing[/bold {color}]",
            border_style=color,
            box=box.ROUNDED,
            padding=(1, 2),
        )
    )

    if summary["failed"]:
        for item in summary["results"]:
            if not item["success"]:
                error_console.print(
                    f"[red]✗[/red] {item['file']}: {item['error']}")

    console.print()


async def _handle_kind(kind: str) -> None:
    kind_label = "Image Processing" if kind == "image" else "Video Processing"

    while True:
        _print_sub_menu(kind_label)
        action = _read_choice(SUB_MENU)

        if action == "back":
            return
        if action == "folder":
            await _run_folder(kind)
        elif action == "file":
            await _run_single_file(kind)


async def _menu_loop() -> int:
    while True:
        _print_main_menu()
        action = _read_choice(MAIN_MENU)

        if action == "exit":
            console.print("[dim]Goodbye![/dim]")
            return 0
        if action == "mixed_folder":
            await _run_folder(kind=None)
        elif action in ("image", "video"):
            await _handle_kind(action)


def run_interactive_menu() -> int:
    try:
        return asyncio.run(_menu_loop())
    except KeyboardInterrupt:
        console.print("\n[yellow]Cancelled — exiting[/yellow]")
        return 130
