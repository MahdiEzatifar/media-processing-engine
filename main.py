#!/usr/bin/env python3
"""
Media Workers — unified entry point for local development and production.

Usage:
  python main.py                      # interactive menu (exit with option 0)
  python main.py image              # run image worker (RabbitMQ consumer)
  python main.py video              # run video worker (RabbitMQ consumer)
  python main.py both               # run both workers concurrently
  python main.py process-image FILE   # process one image locally (no queue)
  python main.py process-video FILE   # process one video locally (no queue)
  python main.py process-folder DIR   # process all images/videos in a folder (no database)
  python main.py check                # verify local services connectivity
"""
from __future__ import annotations

import argparse
import asyncio
import json
import logging
import os
import subprocess
import sys
from pathlib import Path

from config.bootstrap import PROJECT_ROOT, setup_project_env

setup_project_env()

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
)
logger = logging.getLogger("main")


def _worker_dir(name: str) -> Path:
    return PROJECT_ROOT / "media_workers" / f"media-{name}-worker"


def _run_worker_script(worker: str) -> int:
    worker_main = _worker_dir(worker) / "main.py"
    if not worker_main.is_file():
        logger.error("Worker not found: %s", worker_main)
        return 1

    env = os.environ.copy()
    env["PYTHONPATH"] = str(PROJECT_ROOT) + os.pathsep + env.get("PYTHONPATH", "")

    logger.info("Starting %s worker from %s", worker, worker_main)
    return subprocess.call([sys.executable, str(worker_main)], cwd=str(_worker_dir(worker)), env=env)


async def _run_both_workers() -> int:
    env = os.environ.copy()
    env["PYTHONPATH"] = str(PROJECT_ROOT) + os.pathsep + env.get("PYTHONPATH", "")

    image_proc = await asyncio.create_subprocess_exec(
        sys.executable,
        "main.py",
        cwd=str(_worker_dir("image")),
        env=env,
    )
    video_proc = await asyncio.create_subprocess_exec(
        sys.executable,
        "main.py",
        cwd=str(_worker_dir("video")),
        env=env,
    )

    results = await asyncio.gather(image_proc.wait(), video_proc.wait())
    return 0 if all(code == 0 for code in results) else 1


async def _progress_logger(progress: float, message: str):
    logger.info("[%.0f%%] %s", progress, message)


async def _process_image_local(file_path: str, media_id: int) -> int:
    file_path = str(Path(file_path).resolve())
    if not Path(file_path).is_file():
        logger.error("File not found: %s", file_path)
        return 1

    sys.path.insert(0, str(_worker_dir("image")))
    from processors.image_processor import image_processor
    from shared.storage import storage_manager

    object_key = f"uploads/local/{media_id}/{Path(file_path).name}"
    if not storage_manager.upload_file(file_path, object_key):
        logger.error("Failed to stage input file in local storage")
        return 1

    logger.info("Processing image (media_id=%s, input=%s)", media_id, file_path)
    result = await image_processor.process_image(
        media_id=media_id,
        original_path=object_key,
        progress_callback=_progress_logger,
    )

    print(json.dumps(result, indent=2, ensure_ascii=False, default=str))
    logger.info("Done. Outputs in: %s", storage_manager.local_root)
    return 0


async def _process_video_local(file_path: str, media_id: int) -> int:
    file_path = str(Path(file_path).resolve())
    if not Path(file_path).is_file():
        logger.error("File not found: %s", file_path)
        return 1

    sys.path.insert(0, str(_worker_dir("video")))
    from processors.video_processor import video_processor
    from shared.storage import storage_manager

    object_key = f"uploads/local/{media_id}/{Path(file_path).name}"
    if not storage_manager.upload_file(file_path, object_key):
        logger.error("Failed to stage input file in local storage")
        return 1

    logger.info("Processing video (media_id=%s, input=%s)", media_id, file_path)
    result = await video_processor.process_video(
        media_id=media_id,
        original_path=object_key,
        progress_callback=_progress_logger,
    )

    print(json.dumps(result, indent=2, ensure_ascii=False, default=str))
    logger.info("Done. Outputs in: %s", storage_manager.local_root)
    return 0


async def _check_services() -> int:
    errors = []

    redis_url = os.getenv("REDIS_URL", "redis://localhost:6379/0")
    rabbitmq_url = os.getenv("RABBITMQ_URL", "amqp://guest:guest@localhost:5672")
    mongodb_url = os.getenv("MONGODB_URL", "mongodb://localhost:27017")
    database_url = os.getenv("DATABASE_URL")

    try:
        import redis.asyncio as redis

        client = redis.from_url(redis_url, decode_responses=True)
        await client.ping()
        await client.aclose()
        logger.info("Redis: OK (%s)", redis_url)
    except Exception as exc:
        errors.append(f"Redis: {exc}")

    try:
        import aio_pika

        connection = await aio_pika.connect_robust(rabbitmq_url)
        await connection.close()
        logger.info("RabbitMQ: OK")
    except Exception as exc:
        errors.append(f"RabbitMQ: {exc}")

    try:
        import motor.motor_asyncio

        client = motor.motor_asyncio.AsyncIOMotorClient(mongodb_url, serverSelectionTimeoutMS=3000)
        await client.admin.command("ping")
        client.close()
        logger.info("MongoDB: OK")
    except Exception as exc:
        errors.append(f"MongoDB: {exc}")

    if database_url:
        try:
            from sqlalchemy import text
            from sqlalchemy.ext.asyncio import create_async_engine

            engine = create_async_engine(database_url)
            async with engine.connect() as conn:
                await conn.execute(text("SELECT 1"))
            await engine.dispose()
            logger.info("PostgreSQL: OK")
        except Exception as exc:
            errors.append(f"PostgreSQL: {exc}")
    else:
        errors.append("PostgreSQL: DATABASE_URL not set")

    storage_mode = os.getenv("STORAGE_MODE", "local")
    logger.info("Storage: %s mode", storage_mode)

    if errors:
        for err in errors:
            logger.error(err)
        logger.error("Some checks failed. Run: docker compose up -d")
        return 1

    logger.info("All services reachable.")
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Media Workers — local-first runner")
    sub = parser.add_subparsers(dest="command", required=True)

    sub.add_parser("image", help="Run image processing worker")
    sub.add_parser("video", help="Run video processing worker")
    sub.add_parser("both", help="Run image and video workers together")
    sub.add_parser("check", help="Verify connectivity to local services")

    p_img = sub.add_parser("process-image", help="Process a single image file locally")
    p_img.add_argument("file", help="Path to image file")
    p_img.add_argument("--media-id", type=int, default=1, help="Synthetic media ID")

    p_vid = sub.add_parser("process-video", help="Process a single video file locally")
    p_vid.add_argument("file", help="Path to video file")
    p_vid.add_argument("--media-id", type=int, default=1, help="Synthetic media ID")

    p_folder = sub.add_parser(
        "process-folder",
        help="Process all images and videos in a folder (no database required)",
    )
    p_folder.add_argument("folder", help="Path to folder containing media files")
    p_folder.add_argument(
        "--output",
        help="Output folder (default: <input_folder>_processed next to input)",
    )
    p_folder.add_argument(
        "--no-recursive",
        action="store_true",
        help="Only scan the top level of the folder, not subfolders",
    )
    p_folder.add_argument(
        "--start-media-id",
        type=int,
        default=1000,
        help="Starting synthetic media ID for internal processing",
    )

    return parser


def main() -> int:
    if len(sys.argv) == 1:
        from cli.interactive_menu import run_interactive_menu

        return run_interactive_menu()

    parser = build_parser()
    args = parser.parse_args()

    if args.command == "image":
        return _run_worker_script("image")
    if args.command == "video":
        return _run_worker_script("video")
    if args.command == "both":
        return asyncio.run(_run_both_workers())
    if args.command == "check":
        return asyncio.run(_check_services())
    if args.command == "process-image":
        return asyncio.run(_process_image_local(args.file, args.media_id))
    if args.command == "process-video":
        return asyncio.run(_process_video_local(args.file, args.media_id))
    if args.command == "process-folder":
        from batch_folder_processor import process_folder

        try:
            summary = asyncio.run(
                process_folder(
                    args.folder,
                    output_folder=args.output,
                    recursive=not args.no_recursive,
                    start_media_id=args.start_media_id,
                )
            )
        except FileNotFoundError as exc:
            logger.error("%s", exc)
            return 1

        print(json.dumps(summary, indent=2, ensure_ascii=False))
        return 0 if summary["failed"] == 0 else 1

    parser.print_help()
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
