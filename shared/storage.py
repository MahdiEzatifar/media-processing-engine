"""Shared storage manager — local filesystem or S3-compatible object storage."""
import logging
import os
import shutil
import tempfile
from pathlib import Path
from typing import Any, Dict, Optional

logger = logging.getLogger(__name__)

PROJECT_ROOT = Path(__file__).resolve().parent.parent


def _resolve_local_root() -> Path:
    configured = os.getenv("LOCAL_STORAGE_ROOT", "data/storage")
    root = Path(configured)
    if not root.is_absolute():
        root = PROJECT_ROOT / root
    root.mkdir(parents=True, exist_ok=True)
    return root


class StorageManager:
    """Manage media files on local disk or remote object storage."""

    def __init__(self):
        self.mode = os.getenv("STORAGE_MODE", "local").lower()
        self.local_root = _resolve_local_root()
        self.temp_dir = os.getenv("TEMP_DIR") or str(Path(tempfile.gettempdir()) / "media_processing")
        self.endpoint_url = os.getenv("ARVAN_ENDPOINT", "https://s3.ir-thr-at1.arvanstorage.ir")
        self.bucket_name = os.getenv("ARVAN_BUCKET", "haladecor-media")
        self.client = None

        os.makedirs(self.temp_dir, exist_ok=True)

        if self.mode == "s3":
            self._init_s3_client()
        else:
            logger.info("Storage mode: local (%s)", self.local_root)

    def _init_s3_client(self):
        import boto3
        from botocore.config import Config

        self.client = boto3.client(
            "s3",
            endpoint_url=self.endpoint_url,
            aws_access_key_id=os.getenv("ARVAN_ACCESS_KEY"),
            aws_secret_access_key=os.getenv("ARVAN_SECRET_KEY"),
            config=Config(
                region_name="us-east-1",
                retries={"max_attempts": 3},
                max_pool_connections=20,
            ),
        )
        logger.info("Storage mode: s3 (%s/%s)", self.endpoint_url, self.bucket_name)

    def _local_path(self, object_key: str) -> Path:
        normalized = object_key.replace("\\", "/").lstrip("/")
        return self.local_root / normalized

    def get_temp_path(self, filename: str) -> str:
        return os.path.join(self.temp_dir, filename)

    def download_file(self, object_key: str, local_path: str) -> bool:
        try:
            os.makedirs(os.path.dirname(local_path) or ".", exist_ok=True)

            if os.path.isfile(object_key):
                shutil.copy2(object_key, local_path)
                return True

            if self.mode == "local":
                source = self._local_path(object_key)
                if not source.is_file():
                    logger.error("Local file not found: %s", source)
                    return False
                shutil.copy2(source, local_path)
                return True

            file_info = self.get_file_info(object_key)
            if file_info and file_info.get("size", 0) > 100 * 1024 * 1024:
                self._download_large_file(object_key, local_path)
            else:
                self.client.download_file(self.bucket_name, object_key, local_path)
            return True
        except Exception as exc:
            logger.error("Error downloading %s: %s", object_key, exc)
            return False

    def _download_large_file(self, object_key: str, local_path: str):
        response = self.client.head_object(Bucket=self.bucket_name, Key=object_key)
        file_size = response["ContentLength"]
        chunk_size = min(8 * 1024 * 1024, file_size)

        with open(local_path, "wb") as handle:
            for offset in range(0, file_size, chunk_size):
                end_byte = min(offset + chunk_size - 1, file_size - 1)
                part = self.client.get_object(
                    Bucket=self.bucket_name,
                    Key=object_key,
                    Range=f"bytes={offset}-{end_byte}",
                )
                handle.write(part["Body"].read())

    def upload_file(self, local_path: str, object_key: str, mime_type: Optional[str] = None) -> bool:
        try:
            if self.mode == "local":
                destination = self._local_path(object_key)
                destination.parent.mkdir(parents=True, exist_ok=True)
                shutil.copy2(local_path, destination)
                return True

            file_size = os.path.getsize(local_path)
            extra_args: Dict[str, str] = {}
            if mime_type:
                extra_args["ContentType"] = mime_type
            if mime_type and (mime_type.startswith("video/") or mime_type.startswith("image/")):
                extra_args["CacheControl"] = "max-age=31536000"

            if file_size > 100 * 1024 * 1024:
                self._upload_large_file(local_path, object_key, extra_args)
            else:
                self.client.upload_file(local_path, self.bucket_name, object_key, ExtraArgs=extra_args or None)
            return True
        except Exception as exc:
            logger.error("Error uploading %s: %s", object_key, exc)
            return False

    def _upload_large_file(self, local_path: str, object_key: str, extra_args: Dict[str, str]):
        upload_id = None
        try:
            response = self.client.create_multipart_upload(
                Bucket=self.bucket_name,
                Key=object_key,
                **extra_args,
            )
            upload_id = response["UploadId"]
            chunk_size = 8 * 1024 * 1024
            parts = []
            part_number = 1

            with open(local_path, "rb") as handle:
                while True:
                    chunk = handle.read(chunk_size)
                    if not chunk:
                        break
                    part = self.client.upload_part(
                        Bucket=self.bucket_name,
                        Key=object_key,
                        PartNumber=part_number,
                        UploadId=upload_id,
                        Body=chunk,
                    )
                    parts.append({"ETag": part["ETag"], "PartNumber": part_number})
                    part_number += 1

            self.client.complete_multipart_upload(
                Bucket=self.bucket_name,
                Key=object_key,
                UploadId=upload_id,
                MultipartUpload={"Parts": parts},
            )
        except Exception:
            if upload_id:
                try:
                    self.client.abort_multipart_upload(
                        Bucket=self.bucket_name,
                        Key=object_key,
                        UploadId=upload_id,
                    )
                except Exception:
                    pass
            raise

    def upload_directory(self, local_dir: str, object_prefix: str) -> Dict[str, bool]:
        results: Dict[str, bool] = {}
        for root, _, files in os.walk(local_dir):
            for filename in files:
                local_path = os.path.join(root, filename)
                relative_path = os.path.relpath(local_path, local_dir)
                object_key = f"{object_prefix}/{relative_path}".replace("\\", "/")
                results[object_key] = self.upload_file(
                    local_path,
                    object_key,
                    self._get_mime_type(filename),
                )
        return results

    def _get_mime_type(self, filename: str) -> Optional[str]:
        ext = filename.lower().split(".")[-1] if "." in filename else ""
        return {
            "mp4": "video/mp4",
            "webm": "video/webm",
            "mov": "video/quicktime",
            "avi": "video/x-msvideo",
            "mkv": "video/x-matroska",
            "m3u8": "application/vnd.apple.mpegurl",
            "ts": "video/mp2t",
            "m4s": "video/iso.segment",
            "jpg": "image/jpeg",
            "jpeg": "image/jpeg",
            "png": "image/png",
            "webp": "image/webp",
            "gif": "image/gif",
            "json": "application/json",
            "txt": "text/plain",
        }.get(ext)

    def get_object_url(self, object_key: str) -> str:
        if self.mode == "local":
            return str(self._local_path(object_key)).replace("\\", "/")
        return f"{self.endpoint_url}/{self.bucket_name}/{object_key}"

    def delete_file(self, object_key: str) -> bool:
        try:
            if self.mode == "local":
                path = self._local_path(object_key)
                if path.is_file():
                    path.unlink()
                return True
            self.client.delete_object(Bucket=self.bucket_name, Key=object_key)
            return True
        except Exception as exc:
            logger.error("Error deleting %s: %s", object_key, exc)
            return False

    def cleanup_temp_files(self, media_id: int):
        try:
            temp_dir_path = os.path.join(self.temp_dir, f"media_{media_id}")
            for filename in os.listdir(self.temp_dir):
                if filename.startswith(f"media_{media_id}_"):
                    try:
                        os.remove(os.path.join(self.temp_dir, filename))
                    except OSError:
                        pass
            if os.path.exists(temp_dir_path):
                try:
                    shutil.rmtree(temp_dir_path)
                except OSError:
                    pass
        except Exception as exc:
            logger.error("Error cleaning up temp files for media %s: %s", media_id, exc)

    def get_file_info(self, object_key: str) -> Optional[Dict[str, Any]]:
        if self.mode == "local":
            path = self._local_path(object_key)
            if not path.is_file():
                return None
            stat = path.stat()
            return {"size": stat.st_size, "content_type": self._get_mime_type(path.name)}

        try:
            response = self.client.head_object(Bucket=self.bucket_name, Key=object_key)
            return {
                "size": response.get("ContentLength", 0),
                "last_modified": response.get("LastModified"),
                "content_type": response.get("ContentType"),
                "etag": response.get("ETag", "").strip('"'),
            }
        except Exception as exc:
            code = getattr(getattr(exc, "response", None), "get", lambda *_: {})()
            if isinstance(code, dict) and code.get("Error", {}).get("Code") == "404":
                return None
            logger.error("Error getting file info for %s: %s", object_key, exc)
            return None

    def file_exists(self, object_key: str) -> bool:
        return self.get_file_info(object_key) is not None

    def delete_directory(self, directory_path: str) -> bool:
        if self.mode == "local":
            path = self._local_path(directory_path.rstrip("/"))
            if path.is_dir():
                shutil.rmtree(path, ignore_errors=True)
            return True

        try:
            if not directory_path.endswith("/"):
                directory_path += "/"
            try:
                self.client.delete_object(Bucket=self.bucket_name, Key=directory_path)
            except Exception:
                pass
            response = self.client.list_objects_v2(
                Bucket=self.bucket_name,
                Prefix=directory_path,
                MaxKeys=1,
            )
            return "Contents" not in response or len(response["Contents"]) == 0
        except Exception as exc:
            logger.error("Error checking/deleting directory %s: %s", directory_path, exc)
            return False


storage_manager = StorageManager()
