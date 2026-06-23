"""
Batch folder processor — process all images and videos in a folder without database.

Outputs are organized into meaningful subfolders under the output directory.
"""
from __future__ import annotations

import importlib
import importlib.util
import json
import logging
import os
import re
import shutil
import sys
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Awaitable, Callable, Dict, List, Optional, Tuple

from config.bootstrap import PROJECT_ROOT

logger = logging.getLogger(__name__)

IMAGE_EXTENSIONS = {".jpg", ".jpeg", ".png", ".webp",
                    ".gif", ".bmp", ".tiff", ".tif", ".heic", ".heif"}
VIDEO_EXTENSIONS = {".mp4", ".mov", ".avi", ".mkv",
                    ".webm", ".m4v", ".flv", ".wmv", ".mpeg", ".mpg"}

SKIP_DIR_NAMES = {".staging", "images", "videos", "__pycache__", ".git"}


@dataclass
class FileResult:
    path: str
    kind: str
    success: bool
    output_dir: Optional[str] = None
    error: Optional[str] = None
    details: Dict[str, Any] = field(default_factory=dict)
    worker_result: Dict[str, Any] = field(default_factory=dict)


def detect_media_kind(file_path: Path) -> Optional[str]:
    ext = file_path.suffix.lower()
    if ext in IMAGE_EXTENSIONS:
        return "image"
    if ext in VIDEO_EXTENSIONS:
        return "video"
    return None


def _sanitize_folder_name(name: str) -> str:
    cleaned = re.sub(r'[<>:"/\\|?*]', "_", name.strip())
    cleaned = re.sub(r"\s+", "_", cleaned)
    return cleaned[:120] or "unnamed"


def _worker_dir(name: str) -> Path:
    return PROJECT_ROOT / "media_workers" / f"media-{name}-worker"


def _setup_batch_storage(staging_root: Path):
    os.environ["STORAGE_MODE"] = "local"
    os.environ["LOCAL_STORAGE_ROOT"] = str(staging_root)
    staging_root.mkdir(parents=True, exist_ok=True)

    if str(PROJECT_ROOT) not in sys.path:
        sys.path.insert(0, str(PROJECT_ROOT))

    import shared.storage as storage_mod

    importlib.reload(storage_mod)
    return storage_mod.storage_manager


def _clear_worker_modules():
    for name in list(sys.modules):
        if name == "utils" or name.startswith(("utils.", "processors.")):
            del sys.modules[name]


def _prepare_worker_path(worker_dir: Path):
    worker_path = str(worker_dir.resolve())
    other_worker = _worker_dir(
        "video" if "image" in worker_dir.name else "image")
    other_path = str(other_worker.resolve())
    sys.path = [p for p in sys.path if p not in {worker_path, other_path}]
    sys.path.insert(0, worker_path)


def _load_processor_module(worker: str, filename: str, module_name: str):
    worker_dir = _worker_dir(worker)
    _clear_worker_modules()
    _prepare_worker_path(worker_dir)

    spec = importlib.util.spec_from_file_location(
        module_name,
        worker_dir / "processors" / filename,
    )
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _load_processors():
    image_mod = _load_processor_module(
        "image", "image_processor.py", "batch_image_processor")
    video_mod = _load_processor_module(
        "video", "video_processor.py", "batch_video_processor")
    return image_mod.image_processor, video_mod.video_processor


def discover_media_files(
    input_dir: Path,
    *,
    recursive: bool = True,
    output_dir: Optional[Path] = None,
) -> Tuple[List[Path], List[Path]]:
    input_dir = input_dir.resolve()
    output_resolved = output_dir.resolve() if output_dir else None

    images: List[Path] = []
    videos: List[Path] = []

    iterator = input_dir.rglob("*") if recursive else input_dir.glob("*")
    for path in iterator:
        if not path.is_file():
            continue

        if output_resolved and input_dir != output_resolved:
            if output_resolved == path or output_resolved in path.parents:
                continue

        if any(part.startswith(".") or part in SKIP_DIR_NAMES for part in path.parts):
            continue

        ext = path.suffix.lower()
        if ext in IMAGE_EXTENSIONS:
            images.append(path)
        elif ext in VIDEO_EXTENSIONS:
            videos.append(path)

    images.sort()
    videos.sort()
    return images, videos


def _copy_tree_contents(src_dir: Path, dest_dir: Path) -> int:
    if not src_dir.is_dir():
        return 0

    dest_dir.mkdir(parents=True, exist_ok=True)
    count = 0
    for item in src_dir.rglob("*"):
        if not item.is_file():
            continue
        relative = item.relative_to(src_dir)
        target = dest_dir / relative
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(item, target)
        count += 1
    return count


def _organize_image_output(
    storage_root: Path,
    encrypted_id: str,
    dest_base: Path,
    result: Dict[str, Any],
) -> int:
    copied = 0
    src_base = storage_root / "media" / encrypted_id

    type_folders = {
        "thumb": dest_base / "thumbnail",
        "feed": dest_base / "feed",
        "detail": dest_base / "detail",
    }

    for variant in result.get("variants", []):
        variant_type = variant.get("type")
        object_key = variant.get("file_path")
        if not object_key or variant_type not in type_folders:
            continue

        src_file = storage_root / object_key.replace("/", os.sep)
        if not src_file.is_file():
            continue

        dest_dir = type_folders[variant_type]
        dest_dir.mkdir(parents=True, exist_ok=True)
        size_label = variant.get("size", "unknown")
        ext = src_file.suffix
        dest_name = f"{variant_type}_{size_label}{ext}"
        shutil.copy2(src_file, dest_dir / dest_name)
        copied += 1

    if copied == 0:
        folder_map = {"thumbs": "thumbnail",
                      "feed": "feed", "detail": "detail"}
        for src_name, dest_name in folder_map.items():
            src_dir = src_base / src_name
            if src_dir.is_dir():
                copied += _copy_tree_contents(src_dir, dest_base / dest_name)

    return copied


def _organize_video_output(
    storage_root: Path,
    encrypted_id: str,
    dest_base: Path,
    video_result: Dict[str, Any],
    image_result: Optional[Dict[str, Any]],
) -> int:
    copied = 0
    src_base = storage_root / "media" / encrypted_id

    streaming_src = src_base / "streaming"
    if streaming_src.is_dir():
        copied += _copy_tree_contents(streaming_src,
                                      dest_base / "streaming_hls")

    raw_thumb = src_base / "original" / "video_thumbnail.jpg"
    if raw_thumb.is_file():
        raw_dest = dest_base / "thumbnail_raw"
        raw_dest.mkdir(parents=True, exist_ok=True)
        shutil.copy2(raw_thumb, raw_dest / "video_thumbnail.jpg")
        copied += 1

    if image_result:
        copied += _organize_image_output(storage_root,
                                         encrypted_id, dest_base, image_result)

    if copied == 0 and video_result.get("hls_manifest_url"):
        logger.warning(
            "Video processed but no output files copied for %s", dest_base.name)

    return copied


async def _progress_logger(progress: float, message: str):
    if progress >= 0:
        logger.info("[%.0f%%] %s", progress, message)
    else:
        logger.error("%s", message)


async def process_single_image(
    file_path: Path,
    media_id: int,
    *,
    storage_manager,
    image_processor,
    staging_root: Path,
    output_images_dir: Path,
    output_base: Optional[Path] = None,
    progress_callback=None,
) -> FileResult:
    from common import encrypt_media_public_id

    file_path = file_path.resolve()
    folder_name = _sanitize_folder_name(file_path.stem)
    dest_base = output_base if output_base else output_images_dir / folder_name

    object_key = f"uploads/local/{media_id}/{file_path.name}"
    if not storage_manager.upload_file(str(file_path), object_key):
        return FileResult(str(file_path), "image", False, error="Failed to stage input file")

    logger.info("Processing image: %s (media_id=%s)", file_path.name, media_id)
    callback = progress_callback or _progress_logger
    result = await image_processor.process_image(
        media_id=media_id,
        original_path=object_key,
        progress_callback=callback,
    )

    if not result.get("success"):
        return FileResult(
            str(file_path),
            "image",
            False,
            error=result.get("error", "Unknown error"),
            worker_result=result,
        )

    encrypted_id = encrypt_media_public_id(media_id)
    copied = _organize_image_output(
        staging_root, encrypted_id, dest_base, result)

    staging_media = staging_root / "media" / encrypted_id
    if staging_media.exists():
        shutil.rmtree(staging_media, ignore_errors=True)

    return FileResult(
        str(file_path),
        "image",
        True,
        output_dir=str(dest_base),
        details={"files_copied": copied, "variants": len(
            result.get("variants", []))},
        worker_result=result,
    )


async def process_single_video(
    file_path: Path,
    media_id: int,
    *,
    storage_manager,
    image_processor,
    video_processor,
    staging_root: Path,
    output_videos_dir: Path,
    output_base: Optional[Path] = None,
    progress_callback=None,
) -> FileResult:
    from common import encrypt_media_public_id

    file_path = file_path.resolve()
    folder_name = _sanitize_folder_name(file_path.stem)
    dest_base = output_base if output_base else output_videos_dir / folder_name
    encrypted_id = encrypt_media_public_id(media_id)
    callback = progress_callback or _progress_logger

    object_key = f"uploads/local/{media_id}/{file_path.name}"
    if not storage_manager.upload_file(str(file_path), object_key):
        return FileResult(str(file_path), "video", False, error="Failed to stage input file")

    async def upload_thumbnail(thumbnail_path: str):
        thumb_key = f"media/{encrypted_id}/original/video_thumbnail.jpg"
        storage_manager.upload_file(thumbnail_path, thumb_key)

    logger.info("Processing video: %s (media_id=%s)", file_path.name, media_id)
    video_result = await video_processor.process_video(
        media_id=media_id,
        original_path=object_key,
        progress_callback=callback,
        thumbnail_upload_callback=upload_thumbnail,
    )

    if not video_result.get("success"):
        return FileResult(
            str(file_path),
            "video",
            False,
            error=video_result.get("error", "Unknown error"),
            worker_result=video_result,
        )

    image_result: Optional[Dict[str, Any]] = None
    thumb_key = f"media/{encrypted_id}/original/video_thumbnail.jpg"
    if storage_manager.file_exists(thumb_key):
        logger.info("Optimizing video thumbnail: %s", file_path.name)
        image_result = await image_processor.process_image(
            media_id=media_id,
            original_path=thumb_key,
            progress_callback=callback,
        )
        if image_result.get("success"):
            storage_manager.delete_file(thumb_key)

    copied = _organize_video_output(
        staging_root, encrypted_id, dest_base, video_result, image_result)

    staging_media = staging_root / "media" / encrypted_id
    if staging_media.exists():
        shutil.rmtree(staging_media, ignore_errors=True)

    upload_staging = staging_root / "uploads" / "local" / str(media_id)
    if upload_staging.exists():
        shutil.rmtree(upload_staging, ignore_errors=True)

    combined_result = dict(video_result)
    if image_result:
        combined_result["thumbnail_image"] = image_result

    return FileResult(
        str(file_path),
        "video",
        True,
        output_dir=str(dest_base),
        details={
            "files_copied": copied,
            "hls_manifest": video_result.get("hls_manifest_url"),
            "thumbnail_optimized": bool(image_result and image_result.get("success")),
        },
        worker_result=combined_result,
    )


async def process_file(
    input_file: str,
    output_folder: str,
    *,
    media_id: int = 1000,
    progress_callback=None,
) -> FileResult:
    """Process a single image or video file into the given output directory."""
    file_path = Path(input_file).resolve()
    if not file_path.is_file():
        raise FileNotFoundError(f"Input file not found: {file_path}")

    kind = detect_media_kind(file_path)
    if not kind:
        raise ValueError(
            f"Unsupported file type: {file_path.suffix!r}. "
            f"Supported images: {sorted(IMAGE_EXTENSIONS)}; "
            f"videos: {sorted(VIDEO_EXTENSIONS)}"
        )

    output_dir = Path(output_folder).resolve()
    output_dir.mkdir(parents=True, exist_ok=True)
    staging_root = output_dir / ".staging"

    storage_manager = _setup_batch_storage(staging_root)
    image_processor, video_processor = _load_processors()

    try:
        if kind == "image":
            result = await process_single_image(
                file_path,
                media_id,
                storage_manager=storage_manager,
                image_processor=image_processor,
                staging_root=staging_root,
                output_images_dir=output_dir,
                output_base=output_dir,
                progress_callback=progress_callback,
            )
        else:
            result = await process_single_video(
                file_path,
                media_id,
                storage_manager=storage_manager,
                image_processor=image_processor,
                video_processor=video_processor,
                staging_root=staging_root,
                output_videos_dir=output_dir,
                output_base=output_dir,
                progress_callback=progress_callback,
            )
    finally:
        if staging_root.exists():
            shutil.rmtree(staging_root, ignore_errors=True)

    return result


async def process_folder(
    input_folder: str,
    *,
    output_folder: Optional[str] = None,
    recursive: bool = True,
    start_media_id: int = 1000,
    kind_filter: Optional[str] = None,
    progress_callback: Optional[Callable[[
        float, str], Awaitable[None]]] = None,
    on_file_start: Optional[Callable[[
        Path, int, str], Awaitable[None]]] = None,
    on_file_complete: Optional[Callable[[FileResult], Awaitable[None]]] = None,
) -> Dict[str, Any]:
    input_dir = Path(input_folder).resolve()
    if not input_dir.is_dir():
        raise FileNotFoundError(f"Input folder not found: {input_dir}")

    if output_folder:
        output_dir = Path(output_folder).resolve()
    else:
        output_dir = input_dir.parent / f"{input_dir.name}_processed"

    output_images_dir = output_dir / "images"
    output_videos_dir = output_dir / "videos"
    staging_root = output_dir / ".staging"

    output_images_dir.mkdir(parents=True, exist_ok=True)
    output_videos_dir.mkdir(parents=True, exist_ok=True)

    storage_manager = _setup_batch_storage(staging_root)
    image_processor, video_processor = _load_processors()

    images, videos = discover_media_files(
        input_dir, recursive=recursive, output_dir=output_dir)

    if kind_filter == "image":
        videos = []
    elif kind_filter == "video":
        images = []

    logger.info("Found %d image(s) and %d video(s) in %s",
                len(images), len(videos), input_dir)
    logger.info("Output directory: %s", output_dir)

    results: List[FileResult] = []
    media_id = start_media_id
    file_index = 0

    for image_path in images:
        if on_file_start:
            await on_file_start(image_path, file_index, "image")
        result = await process_single_image(
            image_path,
            media_id,
            storage_manager=storage_manager,
            image_processor=image_processor,
            staging_root=staging_root,
            output_images_dir=output_images_dir,
            progress_callback=progress_callback,
        )
        results.append(result)
        if on_file_complete:
            await on_file_complete(result)
        media_id += 1
        file_index += 1

    for video_path in videos:
        if on_file_start:
            await on_file_start(video_path, file_index, "video")
        result = await process_single_video(
            video_path,
            media_id,
            storage_manager=storage_manager,
            image_processor=image_processor,
            video_processor=video_processor,
            staging_root=staging_root,
            output_videos_dir=output_videos_dir,
            progress_callback=progress_callback,
        )
        results.append(result)
        if on_file_complete:
            await on_file_complete(result)
        media_id += 1
        file_index += 1

    if staging_root.exists():
        shutil.rmtree(staging_root, ignore_errors=True)

    succeeded = [r for r in results if r.success]
    failed = [r for r in results if not r.success]

    summary = {
        "input_folder": str(input_dir),
        "output_folder": str(output_dir),
        "images_found": len(images),
        "videos_found": len(videos),
        "processed_ok": len(succeeded),
        "failed": len(failed),
        "results": [
            {
                "file": r.path,
                "kind": r.kind,
                "success": r.success,
                "output_dir": r.output_dir,
                "error": r.error,
                "details": r.details,
            }
            for r in results
        ],
    }

    logger.info(
        "Batch complete: %d/%d succeeded (%d images, %d videos)",
        len(succeeded),
        len(results),
        len(images),
        len(videos),
    )

    if failed:
        for item in failed:
            logger.error("Failed [%s] %s: %s", item.kind,
                         item.path, item.error)

    return summary
