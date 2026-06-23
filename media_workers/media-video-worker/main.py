from common import encrypt_media_public_id, decrypt_media_public_id, encrypt_public_id, decrypt_public_id
from services.user_service.models import User
from services.media_service.models.postgres_models import Media, MediaType, ProcessingStatus
from sqlalchemy import select, update, func
from processors.video_processor import video_processor
from utils.secure_naming import generate_secure_path
from utils.security_validator import SecurityValidator, ThreatLevel
from utils.storage import storage_manager
from utils.gpu_detector import gpu_detector
from config.bootstrap import setup_project_env
import asyncio
import json
import logging
import os
import signal
import sys
from typing import Dict, Any, Optional
from datetime import datetime, timezone, timedelta
import aio_pika

# Bootstrap project root, .env.local, and shared imports
sys.path.insert(0, os.path.abspath(os.path.join(
    os.path.dirname(__file__), "..", "..", "..")))

setup_project_env()

# Add worker directory to path for local imports
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

# Removed response_handler import - using simple responses

# تنظیم logging
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s"
)
logger = logging.getLogger(__name__)


class VideoWorker:
    """
    Worker برای پردازش ویدیوها
    """

    def __init__(self):
        self.worker_id = os.getenv("WORKER_ID", f"video-worker-{os.getpid()}")
        self.max_concurrent = int(
            os.getenv("MAX_CONCURRENT_JOBS", "6"))  # مطابق .env
        self.rabbitmq_url = os.getenv(
            "RABBITMQ_URL", "amqp://guest:guest@localhost:5672")
        self.redis_url = os.getenv("REDIS_URL", "redis://localhost:6379/0")
        self.mongodb_url = os.getenv(
            "MONGODB_URL", "mongodb://localhost:27017")
        self.database_url = os.getenv("DATABASE_URL")
        self.posts_count_ttl = int(os.getenv("PROFILE_POSTS_COUNT_TTL", "600"))
        self.new_post_limits = self._load_new_post_limits()
        self.new_post_prefix = os.getenv(
            "NEW_POST_SUBCATEGORY_PREFIX", "media:new:subcategory:")
        self.new_post_ttl = int(
            os.getenv("NEW_POST_SUBCATEGORY_TTL_SECONDS", "0"))

        if not self.database_url:
            raise RuntimeError("DATABASE_URL not found in environment")

        # اتصالات
        self.connection: Optional[aio_pika.Connection] = None
        self.channel: Optional[aio_pika.Channel] = None
        self.queue: Optional[aio_pika.Queue] = None
        # Exchange برای story distribution
        self.story_exchange: Optional[aio_pika.Exchange] = None
        # Exchange برای home distribution
        self.home_exchange: Optional[aio_pika.Exchange] = None

        self.semaphore = asyncio.Semaphore(self.max_concurrent)

        # Flag برای graceful shutdown
        self.shutdown_flag = False

        # آمار
        self.stats = {
            "processed": 0,
            "failed": 0,
            "started_at": datetime.now(timezone.utc),
            "current_jobs": 0
        }

    def _load_new_post_limits(self) -> Dict[int, int]:
        """
        Parse environment configuration for per-subcategory new-post list limits.
        Format: NEW_POST_SUBCATEGORY_LIMITS="69:20,70:15"
        Fallback: NEW_POST_SUBCATEGORY_IDS + NEW_POST_SUBCATEGORY_DEFAULT_LIMIT.
        """
        limits: Dict[int, int] = {}
        raw_limits = os.getenv("NEW_POST_SUBCATEGORY_LIMITS", "")
        if raw_limits:
            for pair in raw_limits.split(","):
                if ":" not in pair:
                    continue
                subcat_raw, limit_raw = pair.split(":", 1)
                try:
                    subcat_id = int(subcat_raw.strip())
                    limit_val = int(limit_raw.strip())
                    if limit_val > 0:
                        limits[subcat_id] = limit_val
                except (ValueError, TypeError):
                    continue

        if not limits:
            default_ids = os.getenv("NEW_POST_SUBCATEGORY_IDS", "69,70,71,72")
            default_limit = int(
                os.getenv("NEW_POST_SUBCATEGORY_DEFAULT_LIMIT", "20"))
            for subcat_raw in default_ids.split(","):
                try:
                    subcat_id = int(subcat_raw.strip())
                    if default_limit > 0:
                        limits[subcat_id] = default_limit
                except (ValueError, TypeError):
                    continue

        return {subcat_id: limit for subcat_id, limit in limits.items() if limit > 0}

    async def start(self):
        """شروع worker"""
        try:

            # نمایش اطلاعات سیستم
            system_info = gpu_detector.get_system_info()
            logger.info("=" * 60)
            logger.info(f"🚀 Video Worker Started: {self.worker_id}")
            logger.info(f"   PID: {os.getpid()}")
            logger.info(
                f"   GPU Available: {system_info.get('gpu_available', False)}")
            logger.info(
                f"   CPU Cores: {system_info.get('cpu_count', 'Unknown')}")
            logger.info(
                f"   NVENC Available: {system_info.get('nvenc_available', False)}")
            logger.info(f"   Max Concurrent Jobs: {self.max_concurrent}")
            logger.info("=" * 60)

            # تنظیم concurrent jobs بر اساس سیستم
            recommended_concurrent = gpu_detector.get_recommended_concurrent_jobs()
            if self.max_concurrent != recommended_concurrent:
                logger.info(
                    f"⚡ Optimizing concurrent jobs: {self.max_concurrent} → {recommended_concurrent}")
                self.max_concurrent = recommended_concurrent
                self.semaphore = asyncio.Semaphore(self.max_concurrent)

            # اتصال به RabbitMQ
            await self._connect_rabbitmq()

            # تست اتصالات
            await self._test_connections()

            # شروع مصرف jobs
            await self._start_consuming()

        except Exception as e:
            logger.error(f"Error starting worker: {e}")
            raise

    async def _connect_rabbitmq(self):
        """اتصال به RabbitMQ"""
        try:
            self.connection = await aio_pika.connect_robust(
                self.rabbitmq_url,
                heartbeat=300,  # 5 minutes heartbeat
                blocked_connection_timeout=60,
                client_properties={
                    "connection_name": self.worker_id,
                    "capabilities": {
                        "consumer_cancel_notify": True,
                        "publisher_confirms": True
                    }
                }
            )

            self.channel = await self.connection.channel()
            await self.channel.set_qos(prefetch_count=self.max_concurrent)

            declare_queues = os.getenv(
                "RABBITMQ_DECLARE_QUEUES", "true").lower() == "true"
            self.queue = await self.channel.declare_queue(
                "video_processing",
                durable=True,
                passive=not declare_queues,
            )

            # ایجاد exchange برای story distribution
            from aio_pika import ExchangeType
            self.story_exchange = await self.channel.declare_exchange(
                "story_distribution_exchange",
                ExchangeType.DIRECT,
                durable=True,
            )
            # Ensure queue exists even if distributor worker is offline
            story_queue = await self.channel.declare_queue(
                "story_distribution_events",
                durable=True,
            )
            await story_queue.bind(
                self.story_exchange,
                routing_key="story_distribution_events",
            )

            # ایجاد exchange برای home distribution
            self.home_exchange = await self.channel.declare_exchange(
                "home_distribution_exchange",
                ExchangeType.DIRECT,
                durable=True,
            )

            logger.debug(f"Connected to RabbitMQ queue: video_processing")

        except Exception as e:
            logger.error(f"Error connecting to RabbitMQ: {e}")
            raise

    async def _start_consuming(self):
        """شروع مصرف jobs"""
        try:
            await self.queue.consume(self._process_message)

            # نگهداری worker زنده
            while not self.shutdown_flag:
                await asyncio.sleep(1)

                # گزارش آمار هر 60 ثانیه
                if int(datetime.now(timezone.utc).timestamp()) % 60 == 0:
                    await self._report_stats()

        except Exception as e:
            logger.error(f"Error in consuming: {e}")
            raise

    async def _process_message(self, message: aio_pika.IncomingMessage):
        """پردازش یک پیام"""
        async with message.process():
            async with self.semaphore:
                await self._handle_job(message)

    async def _handle_job(self, message: aio_pika.IncomingMessage):
        """پردازش یک job"""
        job_data = None
        media_id = None

        try:
            # Parse job data
            job_data = json.loads(message.body.decode('utf-8'))

            # تشخیص نوع job (media یا story)
            is_story = "story_id" in job_data

            # رمزگشایی media_id و user_id از ورودی (اگر به صورت encrypted string باشند)
            media_id_str = job_data.get("media_id") or job_data.get("story_id")
            user_id_str = job_data.get("user_id")

            # اگر string است، رمزگشایی کن (encrypted ID)
            if isinstance(media_id_str, str):
                try:
                    media_id = decrypt_media_public_id(media_id_str)
                except Exception as e:
                    logger.error(f"Failed to decrypt media_id: {e}")
                    await self._handle_failure(job_data, f"Invalid encrypted media_id: {media_id_str}")
                    return
            else:
                media_id = media_id_str

            if isinstance(user_id_str, str):
                try:
                    user_id = decrypt_public_id(user_id_str)
                except Exception as e:
                    logger.error(f"Failed to decrypt user_id: {e}")
                    # برای user_id، اگر رمزگشایی نشد، می‌توانیم ادامه دهیم (اختیاری)
                    user_id = user_id_str
            else:
                user_id = user_id_str

            storage_token = job_data.get("storage_token")
            if not storage_token and media_id:
                try:
                    storage_token = encrypt_media_public_id(media_id)
                except Exception:
                    storage_token = None

            self.stats["current_jobs"] += 1

            # آپدیت وضعیت job به processing با started_at
            start_time = datetime.now(timezone.utc)
            await self._update_job_status(media_id, "PROCESSING", started_at=start_time)

            if is_story:
                # آپدیت وضعیت story به processing
                await self._update_story_status(media_id, "PROCESSING")
            else:
                logger.info(
                    "Job started")
                # آپدیت وضعیت media به processing
                await self._update_media_status(media_id, "PROCESSING")

            # بررسی حجم فایل قبل از دانلود - بهینه‌سازی هوشمند
            original_path = job_data.get("original_path")
            file_size = job_data.get("file_size", 0)

            # بررسی محدودیت 1GB
            MAX_FILE_SIZE = 1024 * 1024 * 1024  # 1GB
            if file_size > MAX_FILE_SIZE:
                # حذف فایل از object storage بدون دانلود
                try:
                    storage_manager.delete_file(original_path)
                    logger.warning(
                        f"File {media_id} deleted due to size limit: {file_size} bytes")
                except Exception as e:
                    logger.error(f"Error deleting oversized file: {e}")

                # گزارش به سرویس اصلی
                await self._report_file_size_violation(job_data, file_size, MAX_FILE_SIZE)
                await self._handle_failure(job_data, f"حجم فایل بیش از حد مجاز: {file_size / (1024*1024*1024):.2f}GB (حداکثر: 1GB)")
                return

            # بررسی امنیتی فایل
            local_file = storage_manager.get_temp_path(
                f"security_check_{media_id}.tmp")

            # دانلود برای بررسی امنیتی
            if not storage_manager.download_file(original_path, local_file):
                await self._handle_failure(job_data, "خطا در دانلود فایل برای بررسی امنیتی")
                return

            # اعتبارسنجی امنیتی
            security_validator = SecurityValidator()
            threat_level, reason, details = security_validator.validate_video_file(
                local_file)

            if threat_level in [ThreatLevel.MALICIOUS, ThreatLevel.CRITICAL]:
                # گزارش فوری تخلف امنیتی - ban کاربر
                violation_data = {
                    "threat_level": threat_level.value,
                    "reason": reason,
                    "details": details,
                    "file_info": {
                        "filename": os.path.basename(original_path),
                        "expected_mime": job_data.get("mime_type", "unknown"),
                        "file_size": details.get("file_size", 0),
                        "media_id": media_id
                    },
                    "worker_type": "video",
                    "action_required": "ban_user_immediately"
                }

                # اطلاع‌رسانی فوری به سرویس اصلی
                await security_validator.report_to_main_service(
                    job_data.get("user_id"), violation_data
                )

                # حذف کامل فایل‌ها
                try:
                    os.remove(local_file)
                    storage_manager.delete_file(original_path)
                    # حذف directory کامل media اگر وجود دارد
                    media_dir = f"media/{media_id}"
                    # TODO: حذف کامل directory از object storage
                except Exception as e:
                    logger.error(f"خطا در حذف فایل مخرب: {e}")

                await self._handle_failure(job_data, f"تخلف امنیتی شناسایی شد - کاربر مسدود گردید: {reason}")

                # لاگ امنیتی
                logger.critical(
                    f"SECURITY VIOLATION: user_id={job_data.get('user_id')}, media_id={media_id}, threat={threat_level.value}, reason={reason}")
                return

            # پاکسازی فایل موقت
            try:
                os.remove(local_file)
            except Exception:
                pass  # Ignore cleanup errors

            # آپدیت وضعیت به processing
            await self._update_progress(media_id, "processing", 5, "Security validation passed, starting video processing...")

            # پردازش ویدیو با progress tracking دقیق
            result = await video_processor.process_video(
                media_id=media_id,
                original_path=original_path,
                progress_callback=lambda progress, message: self._update_detailed_progress(
                    media_id, progress, message
                ),
                thumbnail_upload_callback=lambda thumbnail_path: self._upload_thumbnail_immediately(
                    media_id, thumbnail_path, is_story, storage_token
                ),
                is_story=is_story,
                storage_token=storage_token
            )

            if result.get("success"):
                # موفقیت‌آمیز
                await self._handle_success(job_data, result)
                self.stats["processed"] += 1

            else:
                # خطا
                await self._handle_failure(job_data, result.get("error", "Unknown error"))
                self.stats["failed"] += 1
                logger.error(
                    f"Failed to process media {media_id}: {result.get('error')}")

        except Exception as e:
            logger.error(f"Error handling job: {e}")
            if media_id:
                await self._handle_failure(job_data, str(e))
                self.stats["failed"] += 1

        finally:
            self.stats["current_jobs"] -= 1

    async def _update_job_status(self, media_id: int, status: str, progress: float = None,
                                 error_message: str = None, started_at: datetime = None,
                                 completed_at: datetime = None, retry_count: int = None):
        """آپدیت وضعیت job در PostgreSQL"""
        try:
            from sqlalchemy import text

            # Create new session for each operation to avoid connection issues
            async with self.pg_session() as session:
                # Build update query dynamically
                update_fields = ["status = :status"]
                params = {"status": status, "media_id": media_id}

                if progress is not None:
                    update_fields.append("progress_percent = :progress")
                    params["progress"] = progress

                if error_message is not None:
                    update_fields.append("error_message = :error_message")
                    params["error_message"] = error_message

                if started_at is not None:
                    update_fields.append("started_at = :started_at")
                    params["started_at"] = started_at

                if completed_at is not None:
                    update_fields.append("completed_at = :completed_at")
                    params["completed_at"] = completed_at

                if retry_count is not None:
                    update_fields.append("retry_count = :retry_count")
                    params["retry_count"] = retry_count

                # Always update worker_id when status changes
                update_fields.append("worker_id = :worker_id")
                params["worker_id"] = self.worker_id

                update_query = text(f"""
                    UPDATE media_processing_jobs 
                    SET {', '.join(update_fields)}
                    WHERE media_id = :media_id AND job_type = 'video_processing'
                """)

                await session.execute(update_query, params)
                await session.commit()

                logger.debug(
                    f"Updated job status for media {media_id}: {status}")

        except Exception as e:
            logger.error(f"Error updating job status: {e}")

    async def _update_media_status(self, media_id: int, status: str, processed_at: datetime = None):
        """آپدیت وضعیت media در PostgreSQL"""
        try:
            from sqlalchemy import text

            async with self.pg_session() as session:
                update_fields = ["status = :status"]
                params = {"status": status, "media_id": media_id}

                if processed_at is not None:
                    update_fields.append("processed_at = :processed_at")
                    params["processed_at"] = processed_at
                elif status == "PROCESSING":
                    # Set processed_at when starting processing
                    update_fields.append("processed_at = :processed_at")
                    params["processed_at"] = datetime.now(timezone.utc)

                update_query = text(f"""
                    UPDATE media 
                    SET {', '.join(update_fields)}
                    WHERE id = :media_id
                """)

                await session.execute(update_query, params)
                await session.commit()

                logger.debug(
                    f"Updated media status for media {media_id}: {status}")

        except Exception as e:
            logger.error(f"Error updating media status: {e}")

    async def _update_story_status(self, story_id: int, status: str, processed_at: datetime = None):
        """آپدیت وضعیت story در MongoDB"""
        try:
            update_fields = {
                "status": status,
                "updated_at": datetime.now(timezone.utc)
            }

            if processed_at is not None:
                update_fields["processed_at"] = processed_at
            elif status == "PROCESSING":
                update_fields["processed_at"] = datetime.now(timezone.utc)

            result = await self.mongo_db.stories.update_one(
                {"story_id": story_id},
                {"$set": update_fields}
            )

            if result.matched_count == 0:
                logger.warning(
                    f"Story document {story_id} not found while updating status to {status}")
            else:
                logger.debug(
                    f"Updated story status for story {story_id}: {status}")

        except Exception as e:
            logger.error(f"Error updating story status: {e}")

    async def _notify_search_service_media_ready(self, media_id: int):
        """ارسال رویداد به Redis stream برای اطلاع به search service که media آماده است"""
        try:
            import time

            # دریافت title از دیتابیس
            title = None
            try:
                async with self.pg_session() as session:
                    result = await session.execute(
                        select(Media.title, Media.status).where(
                            Media.id == media_id)
                    )
                    media = result.first()
                    if media:
                        title = media.title
            except Exception as e:
                logger.warning(
                    f"Could not fetch title for media {media_id}: {e}")

            # آماده‌سازی داده رویداد
            event_data = {
                "media_id": media_id,
                "status": "READY",
            }
            if title:
                event_data["title"] = title

            # ارسال به Redis stream
            stream_data = {
                "type": "media_updated",
                "data": json.dumps(event_data),
                "timestamp": str(time.time())
            }

            await self.redis.xadd(
                "search_events",
                stream_data,
                maxlen=10000  # Keep last 10k events
            )

            logger.info(
                f"✅ Notified search service that media")

        except Exception as e:
            # Log but don't fail - search sync is best-effort
            logger.warning(
                f"Failed to notify search service about media {media_id} READY status: {e}")

    async def _publish_story_ready(self, story_id: int, user_id: int):
        """انتشار پیام برای توزیع استوری به فالورها"""
        try:
            # دریافت اطلاعات استوری از MongoDB برای expires_at و ObjectId
            story_doc = await self.mongo_db.stories.find_one({"story_id": story_id})
            if not story_doc:
                logger.warning(
                    f"Story document {story_id} not found, cannot publish story ready message")
                return

            expires_at = story_doc.get("expires_at")
            if not expires_at:
                logger.warning(
                    f"Story {story_id} has no expires_at, cannot publish story ready message")
                return

            # دریافت ObjectId برای سرعت بیشتر در MongoDB lookup
            object_id = str(story_doc.get("_id", ""))
            if not object_id:
                logger.warning(
                    f"Story {story_id} has no _id, cannot publish story ready message")
                return

            # تبدیل expires_at به ISO format string
            if isinstance(expires_at, datetime):
                expires_at_str = expires_at.isoformat()
            else:
                expires_at_str = str(expires_at)

            # ایجاد پیام
            message_body = json.dumps({
                "story_id": story_id,
                "object_id": object_id,  # MongoDB ObjectId برای سرعت بیشتر
                "user_id": user_id,
                "expires_at": expires_at_str,
                "trace_id": f"video-worker-{os.getpid()}-{datetime.now(timezone.utc).timestamp()}"
            })

            # انتشار پیام
            if self.story_exchange:
                await self.story_exchange.publish(
                    aio_pika.Message(
                        message_body.encode('utf-8'),
                        delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
                    ),
                    routing_key="story_distribution_events",
                )
            else:
                logger.warning(
                    "Story exchange not initialized, cannot publish story ready message")
        except Exception as e:
            logger.error(
                f"Error publishing story ready message for story {story_id}: {e}", exc_info=True)
            raise

    def _extract_new_post_subcategories(self, job_data: Dict[str, Any]) -> set:
        """Extract configured subcategory ids from job payload."""
        if not self.new_post_limits:
            return set()

        subcategories = set()

        primary = job_data.get("subcategory_id")
        if primary is not None:
            try:
                subcategories.add(int(primary))
            except (ValueError, TypeError):
                pass

        extras = job_data.get("subcategory_ids") or []
        if isinstance(extras, str):
            extras = [part.strip()
                      for part in extras.split(",") if part.strip()]
        if isinstance(extras, (list, tuple, set)):
            for raw_val in extras:
                try:
                    subcategories.add(int(raw_val))
                except (ValueError, TypeError):
                    continue

        return {sub for sub in subcategories if sub in self.new_post_limits}

    async def _fetch_media_metadata(self, media_id: int) -> Optional[Dict[str, Any]]:
        """
        Fetch lightweight metadata for new-post cache (single-row select by PK).
        Keeps DB pressure minimal (one row, indexed by id).
        """
        try:
            async with self.pg_session() as session:
                result = await session.execute(
                    select(
                        Media.id,
                        Media.feed_path,
                        Media.thumbnail_path,
                        Media.media_type,
                        Media.title,
                        Media.caption,
                        Media.category_id,
                        Media.subcategory_id,
                        Media.is_featured,
                        Media.decobam_activated_at,
                    ).where(Media.id == media_id)
                )
                row = result.first()
                if not row:
                    return None

            decobam_flag = bool(row.is_featured) or bool(
                row.decobam_activated_at)
            media_type_value = row.media_type or ""

            return {
                "media_id": row.id,
                "feed": row.feed_path or "",
                "thumbnail": row.thumbnail_path or "",
                "media_type": media_type_value,
                "type": media_type_value.lower(),
                "decobam": decobam_flag,
                "title": row.title or "",
                "caption": row.caption or "",
                "category_id": row.category_id,
                "subcategory_id": row.subcategory_id,
            }
        except Exception as exc:
            logger.debug(
                "Skip fetching metadata for media %s: %s", media_id, exc)
            return None

    async def _push_new_post_to_subcategory_lists(self, media_id: int, job_data: Dict[str, Any]) -> None:
        """
        Cache media_id into per-subcategory Redis lists, bounded by configured limits.
        Uses LPUSH+LTRIM and deduplicates each key before insert.
        """
        if not self.new_post_limits or not self.redis:
            return

        metadata = await self._fetch_media_metadata(media_id)
        if not metadata:
            return

        target_subcategories = self._extract_new_post_subcategories(job_data)
        if not target_subcategories:
            return

        try:
            pipeline = self.redis.pipeline(transaction=False)
            member_value = json.dumps(metadata, ensure_ascii=False)
            ttl_seconds = self.new_post_ttl

            for subcat_id in sorted(target_subcategories):
                limit = self.new_post_limits.get(subcat_id)
                if not limit or limit <= 0:
                    continue

                key = f"{self.new_post_prefix}{subcat_id}"
                # remove duplicates to keep list clean
                pipeline.lrem(key, 0, member_value)
                pipeline.lpush(key, member_value)    # newest first
                pipeline.ltrim(key, 0, limit - 1)    # cap list size
                if ttl_seconds > 0:
                    pipeline.expire(key, ttl_seconds)
        except Exception as exc:
            logger.debug(
                "Skip caching new-post list for media",
                media_id,
                target_subcategories,
                exc,
            )

    def _classify_media_type(self, metadata: Dict[str, Any]) -> str:
        """
        Classify media into one of four categories: decobam, shot, image, video.
        Similar to Explore worker classification logic.
        """
        # Decobam flag wins over media_type strings
        if metadata.get("decobam") is True:
            return "decobam"

        media_type = str(metadata.get("type") or metadata.get(
            "media_type") or "").lower()

        if "shot" in media_type:
            return "shot"
        if "image" in media_type or media_type in ("post_image", "image"):
            return "image"
        if "video" in media_type or media_type in ("post_video", "video"):
            return "video"

        # Default to shot if unknown
        return "shot"

    async def _save_media_to_redis_explore_format(self, media_id: int) -> None:
        """
        Save media to Redis in Explore-like format for each subcategory.
        Uses ZSET for each media_type (decobam, shot, image, video) and HASH for metadata.
        Structure similar to Explore worker batch format.
        For each subcategory_id, keeps max 100 newest items per media_type.
        """
        if not self.redis:
            return

        try:
            metadata = await self._fetch_media_metadata(media_id)
            if not metadata:
                logger.debug(
                    f"Skip saving media {media_id} to Redis: metadata not found")
                return

            subcategory_id = metadata.get("subcategory_id")
            if not subcategory_id:
                logger.debug(
                    f"Skip saving media {media_id} to Redis: no subcategory_id")
                return

            # Classify media type
            classified_type = self._classify_media_type(metadata)

            # Format metadata similar to Explore worker format
            explore_metadata = {
                "media_id": metadata.get("media_id"),
                "type": metadata.get("type", ""),
                "media_type": metadata.get("media_type", ""),
                "thumbnail": metadata.get("thumbnail") or "",
                "feed": metadata.get("feed") or "",
                "title": metadata.get("title") or None,
                "caption": metadata.get("caption") or None,
                "decobam": metadata.get("decobam", False),
                "category_id": metadata.get("category_id"),
                "subcategory_id": subcategory_id,
            }

            # Redis keys: ZSET for media_type and HASH for metadata
            zset_key = f"new_posts:{subcategory_id}:z:{classified_type}"
            meta_key = f"new_posts:{subcategory_id}:meta"

            # Use media_id as record_id (unique identifier)
            record_id = str(media_id)
            metadata_json = json.dumps(explore_metadata, ensure_ascii=False)

            # Use pipeline for atomic operations
            pipeline = self.redis.pipeline(transaction=False)

            # Check current count for this media_type
            current_count = await self.redis.zcard(zset_key)

            # If already at max (100), remove oldest item
            if current_count >= 100:
                # Get oldest item (lowest score)
                oldest_items = await self.redis.zrange(zset_key, 0, 0, withscores=True)
                if oldest_items:
                    oldest_record_id = oldest_items[0][0]
                    # Remove from ZSET
                    pipeline.zrem(zset_key, oldest_record_id)
                    # Remove from metadata hash
                    pipeline.hdel(meta_key, oldest_record_id)

            # Check if media_id already exists (remove if exists to avoid duplicates)
            existing_score = await self.redis.zscore(zset_key, record_id)
            if existing_score is not None:
                # Remove existing entry
                pipeline.zrem(zset_key, record_id)
                pipeline.hdel(meta_key, record_id)

            # Add to ZSET with current timestamp as score (newest first = highest score)
            score = float(datetime.now(timezone.utc).timestamp())
            pipeline.zadd(zset_key, {record_id: score})

            # Add metadata to hash (all metadata in one hash file)
            pipeline.hset(meta_key, record_id, metadata_json)

            # Keep only top 100 items (newest) - remove oldest if more than 100
            # After adding, if count > 100, remove items from start (oldest = lowest score)
            # We'll check and remove after pipeline execution

            await pipeline.execute()

            # After adding, check if we need to remove oldest items
            final_count = await self.redis.zcard(zset_key)
            if final_count > 100:
                # Remove oldest items (lowest scores) - keep only top 100
                items_to_remove = final_count - 100
                oldest_record_ids = await self.redis.zrange(zset_key, 0, items_to_remove - 1)
                if oldest_record_ids:
                    # Remove from ZSET and metadata hash
                    remove_pipeline = self.redis.pipeline(transaction=False)
                    for old_record_id in oldest_record_ids:
                        remove_pipeline.zrem(zset_key, old_record_id)
                        remove_pipeline.hdel(meta_key, old_record_id)
                    await remove_pipeline.execute()

            logger.info(
                f"✅ Saved media"
            )
        except Exception as exc:
            logger.error(
                f"Error saving media {media_id} to Redis in Explore format: {exc}",
                exc_info=True
            )

    async def _publish_home_distribution(self, media_id: int, user_id: int, media_type: str, created_at: Optional[Any] = None):
        """انتشار پیام برای توزیع پست به فید هوم فالورها"""
        try:
            created_at_value = created_at

            if created_at_value is None:
                # دریافت created_at از PostgreSQL (fallback only when payload lacks value)
                async with self.pg_session() as session:
                    from sqlalchemy import select
                    from services.media_service.models.postgres_models import Media

                    result = await session.execute(
                        select(
                            Media.id,
                            Media.created_at,
                        )
                        .where(Media.id == media_id)
                    )
                    media_row = result.first()

                    if not media_row:
                        logger.warning(
                            f"Media {media_id} not found, cannot publish home distribution message")
                        return

                    created_at_value = media_row.created_at

            # تبدیل created_at به ISO format string
            if isinstance(created_at_value, datetime):
                created_at_str = created_at_value.isoformat()
            else:
                created_at_str = str(created_at_value)

            # ایجاد پیام (فقط timestamp - sorting بر اساس جدیدترین پست‌ها)
            message_body = json.dumps({
                "media_id": media_id,
                "user_id": user_id,
                "media_type": media_type,
                "created_at": created_at_str,
                "trace_id": f"video-worker-{os.getpid()}-{datetime.now(timezone.utc).timestamp()}"
            })

            # انتشار پیام
            if self.home_exchange:
                await self.home_exchange.publish(
                    aio_pika.Message(
                        message_body.encode('utf-8'),
                        delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
                    ),
                    routing_key="home_distribution_events",
                )
            else:
                logger.warning(
                    "Home exchange not initialized, cannot publish home distribution message")
        except Exception as e:
            logger.error(
                f"Error publishing home distribution message: {e}", exc_info=True)
            # Don't raise - non-critical error

    async def _update_media_manifest_urls(self, media_id: int, result: Dict[str, Any]):
        """آپدیت manifest URLs در PostgreSQL - thumbnail قبلاً set شده"""
        try:
            from sqlalchemy import text

            async with self.pg_session() as session:
                update_fields = []
                params = {"media_id": media_id}

                # HLS manifest URL (already complete URL) - فقط HLS
                hls_manifest_url = result.get("hls_manifest_url")
                if hls_manifest_url:
                    update_fields.append(
                        "hls_manifest_url = :hls_manifest_url")
                    params["hls_manifest_url"] = hls_manifest_url

                # NOTE: thumbnail_path را اینجا update نمی‌کنیم
                # چون قبلاً در _upload_thumbnail_immediately set شده است
                # و به original/video_thumbnail.jpg اشاره می‌کند
                # بعداً image worker آن را به thumbs/...webp تغییر می‌دهد

                if update_fields:
                    update_query = text(f"""
                        UPDATE media 
                        SET {', '.join(update_fields)}
                        WHERE id = :media_id
                    """)

                    await session.execute(update_query, params)
                    await session.commit()

                    logger.info(
                        "Updated media")

        except Exception as e:
            logger.error(f"Error updating media manifest URLs: {e}")

    async def _update_story_manifest_urls(self, media_id: int, result: Dict[str, Any]):
        """آپدیت manifest URLs در MongoDB برای Story - بدون لمس thumbnail_path و detail_path"""
        try:
            update_fields = {"updated_at": datetime.now(timezone.utc)}
            hls_manifest_url = result.get("hls_manifest_url")
            if hls_manifest_url:
                update_fields["hls_manifest_url"] = hls_manifest_url

            if len(update_fields) > 1:
                await self.mongo_db.stories.update_one(
                    {"story_id": media_id},
                    {"$set": update_fields}
                )
            else:
                logger.warning(f"No manifest URLs found for story {media_id}")

        except Exception as e:
            logger.error(f"❌ Error updating story manifest URLs: {e}")

    async def _update_progress(self, media_id: int, status: str, progress: float, message: str):
        """آپدیت progress در Redis"""
        try:
            # بررسی progress فعلی برای جلوگیری از regression
            current_progress_data = await self.redis.hgetall(f"media:progress:{media_id}")
            if current_progress_data:
                try:
                    current_progress = float(
                        current_progress_data.get("progress_percent", 0))
                    # اگر progress جدید کمتر از فعلی است و کمتر از 95% نیست، آن را نادیده بگیر
                    if progress < current_progress and current_progress < 95:
                        logger.warning(
                            f"Progress regression prevented for media {media_id}: {current_progress}% -> {progress}% (message: {message})")
                        return
                except (ValueError, TypeError):
                    pass  # اگر نمی‌توانیم progress فعلی را بخوانیم، ادامه می‌دهیم

            # Store simple progress data in Redis - استفاده از key صحیح که media service انتظار دارد
            progress_data = {
                "status": status,
                "progress_percent": str(progress),
                "message": message,
                "worker_id": self.worker_id,
                "timestamp": datetime.now(timezone.utc).isoformat()
            }

            # استفاده از key صحیح که redis_client انتظار دارد
            await self.redis.hset(f"media:progress:{media_id}", mapping=progress_data)
            # 30 minutes
            await self.redis.expire(f"media:progress:{media_id}", 1800)

            # Update PostgreSQL job progress
            await self._update_job_status(media_id, status.upper(), progress=progress)

            logger.debug(
                f"Updated progress for media {media_id}: {progress}% - {message}")

        except Exception as e:
            logger.error(f"Error updating progress: {e}")

    async def _update_detailed_progress(self, media_id: int, processor_progress: float, message: str):
        """
        آپدیت progress با محاسبه دقیق بر اساس مراحل مختلف ویدیو

        مراحل پردازش ویدیو:
        1. دانلود (0-10%)
        2. تحلیل و تولید thumbnail (10-20%)
        3. پردازش HLS variants (20-80%)
        4. آپلود نتایج (80-95%)
        5. حذف فایل اصلی (95-100%)

        توجه: processor_progress بین 0 تا 100 است
        """
        try:
            # تشخیص مرحله بر اساس message
            message_lower = message.lower()

            # محاسبه progress بر اساس مرحله
            if "download" in message_lower or "دانلود" in message_lower:
                # مرحله 1: دانلود (0-10%)
                # processor_progress از 0 تا 100 است
                progress = 0 + (processor_progress / 100.0) * 10
                status = "processing"

            elif "analyz" in message_lower or "تحلیل" in message_lower or "thumbnail" in message_lower:
                # مرحله 2: تحلیل و thumbnail (10-20%)
                progress = 10 + (processor_progress / 100.0) * 10
                status = "processing"

            elif "completed" in message_lower or "successfully" in message_lower or "finished" in message_lower:
                # مرحله نهایی: تکمیل پردازش (100%)
                progress = 100.0
                status = "processing"

            elif "upload" in message_lower or "آپلود" in message_lower:
                # مرحله 4: آپلود (80-90%)
                progress = 80 + (processor_progress / 100.0) * 10
                status = "processing"

            elif "manifest" in message_lower or "creating" in message_lower:
                # مرحله 4.5: ایجاد manifest (90-95%)
                progress = 90 + (processor_progress / 100.0) * 5
                status = "processing"

            elif "variant" in message_lower or "hls" in message_lower or "processing" in message_lower or "پردازش" in message_lower or "encoding" in message_lower:
                # مرحله 3: پردازش HLS (20-80%)
                progress = 20 + (processor_progress / 100.0) * 60
                status = "processing"

            elif "delet" in message_lower or "حذف" in message_lower:
                # مرحله 5: حذف فایل اصلی (95-100%)
                progress = 95 + (processor_progress / 100.0) * 5
                status = "processing"

            else:
                # حالت پیش‌فرض: فرض می‌کنیم processor_progress مستقیماً درصد کلی است
                # اما اگر processor_progress بالای 80 است، احتمالاً در مرحله آپلود هستیم
                if processor_progress >= 80:
                    progress = 80 + \
                        ((processor_progress - 80) / 20.0) * 15  # 80-95%
                else:
                    progress = min(100, max(0, processor_progress))
                status = "processing"

            # محدود کردن progress بین 0 تا 100 (اطمینان دوباره)
            progress = max(0, min(100, progress))

            # Log برای debug
            logger.info(
                "Progress update for media")

            await self._update_progress(media_id, status, progress, message)

        except Exception as e:
            logger.error(f"Error updating detailed progress: {e}")

    async def _upload_thumbnail_immediately(self, media_id: int, thumbnail_path: str, is_story: bool = False, storage_token: Optional[str] = None):
        """آپلود فوری thumbnail و آپدیت دیتابیس با complete URL"""
        try:
            if not thumbnail_path or not os.path.exists(thumbnail_path):
                logger.warning(
                    f"Thumbnail file not found for media {media_id}: {thumbnail_path}")
                return

            # تعیین مسیر در object storage - استفاده از encrypted media_id
            filename = os.path.basename(thumbnail_path)
            object_key = generate_secure_path(
                media_id, "original", filename, is_story, encrypted_id=storage_token)

            # آپلود فایل
            if storage_manager.upload_file(thumbnail_path, object_key, "image/jpeg"):
                logger.info(
                    "✅ Video thumbnail uploaded")

                # تولید complete URL
                complete_url = storage_manager.get_object_url(object_key)

                # آپدیت فوری دیتابیس با complete URL (موقت)
                await self._update_thumbnail_in_database(media_id, complete_url, is_story)

                # آپدیت progress
                await self._update_progress(media_id, "processing", 30, "Video thumbnail uploaded, optimizing...")

                # ارسال job برای بهینه‌سازی thumbnail توسط image worker
                await self._enqueue_thumbnail_optimization(media_id, object_key, complete_url, is_story, storage_token)

            else:
                logger.error(
                    f"❌ Failed to upload video thumbnail immediately for media {media_id}: {object_key}")

        except Exception as e:
            logger.error(
                f"Error uploading video thumbnail immediately for media {media_id}: {e}")

    async def _update_thumbnail_in_database(self, media_id: int, thumbnail_path: str, is_story: bool = False):
        """آپدیت فوری thumbnail path در دیتابیس"""
        try:
            if is_story:
                await self.mongo_db.stories.update_one(
                    {"story_id": media_id},
                    {
                        "$set": {
                            "thumbnail_path": thumbnail_path,
                            "updated_at": datetime.now(timezone.utc)
                        }
                    }
                )
                return

            from sqlalchemy import text
            async with self.pg_session() as session:
                update_query = text("""
                    UPDATE media 
                    SET thumbnail_path = :thumbnail_path
                    WHERE id = :media_id
                """)

                await session.execute(update_query, {
                    "thumbnail_path": thumbnail_path,
                    "media_id": media_id
                })
                await session.commit()
        except Exception as e:
            logger.error(
                f"Error updating video thumbnail in database for {'story' if is_story else 'media'} {media_id}: {e}")

    async def _enqueue_thumbnail_optimization(self, media_id: int, thumbnail_object_key: str, thumbnail_url: str, is_story: bool = False, storage_token: Optional[str] = None):
        """ارسال job برای بهینه‌سازی thumbnail توسط image worker"""
        try:
            # ایجاد job payload
            job_payload = {
                "media_id": media_id,
                # مسیر thumbnail خودکار در object storage
                "original_path": thumbnail_object_key,
                "mime_type": "image/jpeg",
                "media_type": "video_thumbnail_optimization",  # نوع خاص برای تشخیص
                "timestamp": datetime.now(timezone.utc).isoformat(),
                "storage_token": storage_token,
            }

            # اگر story است، story_id را اضافه کن
            if is_story:
                job_payload["story_id"] = media_id

            # ارسال job به queue تصاویر
            import aio_pika

            if self.channel and not self.channel.is_closed:
                message_body = json.dumps(job_payload).encode('utf-8')

                message = aio_pika.Message(
                    message_body,
                    delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
                    priority=8,  # اولویت بالا برای thumbnail ویدیو
                    headers={
                        "content_type": "application/json",
                        "job_type": "video_thumbnail_optimization"
                    }
                )

                # ارسال به image_processing queue
                await self.channel.default_exchange.publish(
                    message,
                    routing_key="image_processing"
                )

                logger.info(
                    f"✅ Thumbnail optimization job enqueued for media")
            else:
                logger.error(
                    f"❌ RabbitMQ channel not available for thumbnail optimization job")

        except Exception as e:
            logger.error(
                f"Error enqueueing thumbnail optimization for media {media_id}: {e}")

    async def _update_posts_counter(self, job_data: Dict[str, Any]):
        """به‌روزرسانی شمارنده پست کاربر برای مدیای ویدیویی"""
        media_id = job_data.get("media_id")
        media_type_value = job_data.get("media_type")

        if not media_id:
            logger.debug(f"_update_posts_counter: media_id is None, skipping")
            return

        # بررسی اولیه بر اساس job_data (ممکن است lowercase باشد)
        # اما بررسی اصلی بر اساس دیتابیس انجام می‌شود
        if media_type_value and media_type_value.lower() not in {"post_image", "post_video", "shot"}:
            logger.debug(
                f"_update_posts_counter: media_type_value '{media_type_value}' not in allowed types, skipping")
            return

        posts_count_value: Optional[int] = None
        user_id: Optional[int] = None

        try:
            async with self.pg_session() as session:
                async with session.begin():
                    result = await session.execute(
                        select(
                            Media.user_id,
                            Media.media_type,
                            Media.status,
                            Media.post_group_id,
                            Media.is_main_image,
                            Media.posts_counted,
                        )
                        .where(Media.id == media_id)
                        .with_for_update()
                    )
                    row = result.first()
                    if not row:
                        logger.warning(
                            f"_update_posts_counter: Media {media_id} not found in database")
                        return

                    # تبدیل رشته به enum - media_type در دیتابیس به صورت String ذخیره می‌شود
                    try:
                        # اگر media_type یک رشته است (مثلاً "POST_IMAGE")، آن را به enum تبدیل می‌کنیم
                        if isinstance(row.media_type, str):
                            media_type = MediaType(row.media_type.upper())
                        else:
                            media_type = row.media_type
                    except (ValueError, AttributeError) as e:
                        logger.warning(
                            f"_update_posts_counter: Invalid media_type '{row.media_type}' for media {media_id}: {e}")
                        # اگر media_type معتبر نیست، فقط posts_counted را mark می‌کنیم
                        if not row.posts_counted:
                            await session.execute(
                                update(Media)
                                .where(Media.id == media_id, Media.posts_counted.is_(False))
                                .values(posts_counted=True)
                            )
                        return

                    # بررسی نوع media
                    if media_type not in {MediaType.POST_IMAGE, MediaType.POST_VIDEO, MediaType.SHOT}:
                        logger.debug(
                            f"_update_posts_counter: Media {media_id} type '{media_type.value}' is not a post type, marking as counted")
                        if not row.posts_counted:
                            await session.execute(
                                update(Media)
                                .where(Media.id == media_id, Media.posts_counted.is_(False))
                                .values(posts_counted=True)
                            )
                        return

                    # تبدیل رشته به enum - status در دیتابیس به صورت String ذخیره می‌شود
                    try:
                        if isinstance(row.status, str):
                            status = ProcessingStatus(row.status.upper())
                        else:
                            status = row.status
                    except (ValueError, AttributeError) as e:
                        logger.warning(
                            f"_update_posts_counter: Invalid status '{row.status}' for media {media_id}: {e}")
                        return

                    # بررسی وضعیت - باید READY باشد
                    if status != ProcessingStatus.READY:
                        logger.debug(
                            f"_update_posts_counter: Media {media_id} status is '{status.value}', not READY, skipping")
                        return

                    user_id = row.user_id
                    should_increment = True

                    # اگر در یک post_group است و main image نیست، نباید increment شود
                    if row.post_group_id is not None and not row.is_main_image:
                        logger.debug(
                            f"_update_posts_counter: Media {media_id} is in post_group {row.post_group_id} but not main image, skipping increment")
                        should_increment = False

                    # Mark as counted
                    mark_result = await session.execute(
                        update(Media)
                        .where(Media.id == media_id, Media.posts_counted.is_(False))
                        .values(posts_counted=True)
                    )
                    marked_counted = mark_result.rowcount > 0

                    if should_increment and marked_counted:
                        logger.info(
                            "_update_posts_counter: Incrementing posts_count for user")
                        # استفاده از coalesce برای مدیریت NULL: اگر مقدار NULL باشد، 0 در نظر گرفته می‌شود
                        user_update = await session.execute(
                            update(User)
                            .where(User.id == user_id)
                            .values(posts_count=func.coalesce(User.posts_count, 0) + 1)
                            .returning(User.posts_count)
                        )
                        user_row = user_update.first()
                        if user_row:
                            posts_count_value = int(user_row.posts_count)
                            logger.info(
                                f"_update_posts_counter: Successfully incremented posts_count for user")
                    elif not marked_counted:
                        logger.debug(
                            f"_update_posts_counter: Media {media_id} already counted, skipping increment")
                    elif not should_increment:
                        logger.debug(
                            f"_update_posts_counter: Media {media_id} should not increment (not main image in group)")
        except Exception as e:
            logger.error(
                f"_update_posts_counter: Error updating posts counter for media {media_id}: {e}", exc_info=True)
            return

        if user_id is not None and posts_count_value is not None:
            try:
                await self.redis.set(
                    f"posts:count:{user_id}",
                    posts_count_value,
                    ex=self.posts_count_ttl,
                )
                stats_key = f"profile:follow-stats:{user_id}"
                pipeline = self.redis.pipeline()
                pipeline.get(stats_key)
                pipeline.get(f"followers:count:{user_id}")
                pipeline.get(f"followings:count:{user_id}")
                cached_stats, followers_cached, followings_cached = await pipeline.execute()

                if cached_stats:
                    try:
                        stats_payload = json.loads(cached_stats)
                    except Exception:
                        stats_payload = {}
                    stats_payload["user_id"] = user_id
                    stats_payload["posts_count"] = posts_count_value
                    if "followers_count" not in stats_payload:
                        stats_payload["followers_count"] = int(
                            followers_cached) if followers_cached is not None else 0
                    if "followings_count" not in stats_payload:
                        stats_payload["followings_count"] = int(
                            followings_cached) if followings_cached is not None else 0
                else:
                    stats_payload = {
                        "user_id": user_id,
                        "followers_count": int(followers_cached) if followers_cached is not None else 0,
                        "followings_count": int(followings_cached) if followings_cached is not None else 0,
                        "posts_count": posts_count_value,
                    }

                await self.redis.set(
                    stats_key,
                    json.dumps(stats_payload, ensure_ascii=False),
                    ex=self.posts_count_ttl,
                )
            except Exception as exc:
                logger.debug(
                    "Failed to update follow stats cache for user %s: %s",
                    user_id,
                    exc,
                )

    async def _handle_success(self, job_data: Dict[str, Any], result: Dict[str, Any]):
        """پردازش موفقیت‌آمیز job"""
        # تشخیص نوع job (media یا story)
        is_story = "story_id" in job_data
        media_id = job_data.get("media_id") or job_data.get("story_id")
        original_path = job_data.get("original_path")

        # متغیر برای track کردن موفقیت
        final_update_done = False

        try:
            # آپدیت MongoDB

            if is_story:
                message = "Story video processing completed successfully"
            else:
                message = "Video processing completed successfully"

            media_detail_update = {
                "$set": {
                    "hls_info": {
                        "manifest_url": result.get("manifest_url"),
                        "variants": result.get("variants", []),
                        "processed_at": datetime.now(timezone.utc)
                    },
                    "thumbnails": [
                        {
                            "size": "large",
                            "width": 1280,
                            "height": 720,
                            "file_path": result.get("thumbnail", {}).get("path", ""),
                            "file_size": result.get("thumbnail", {}).get("size", 0)
                        }
                    ],
                    "updated_at": datetime.now(timezone.utc)
                },
                "$push": {
                    "processing_logs": {
                        "timestamp": datetime.now(timezone.utc),
                        "level": "info",
                        "message": message,
                        "worker_id": self.worker_id
                    }
                }
            }

            await self.mongo_db.media_details.update_one(
                {"media_id": media_id},
                media_detail_update,
                upsert=True
            )

            # آپدیت PostgreSQL با manifest URLs و thumbnail path (complete URLs)
            if is_story:
                await self._update_story_manifest_urls(media_id, result)
            else:
                await self._update_media_manifest_urls(media_id, result)

            # حذف فایل اصلی پس از پردازش موفقیت‌آمیز
            if original_path:
                try:
                    await self._update_progress(media_id, "processing", 95, "Deleting original file...")

                    deletion_success = await video_processor.delete_original_file(original_path, media_id)

                    if deletion_success:
                        # آپدیت MongoDB با اطلاعات حذف فایل و directory اصلی
                        await self.mongo_db.media_details.update_one(
                            {"media_id": media_id},
                            {
                                "$push": {
                                    "processing_logs": {
                                        "timestamp": datetime.now(timezone.utc),
                                        "level": "info",
                                        "message": "Original file and directory deleted successfully after processing",
                                        "worker_id": self.worker_id,
                                        "original_file_path": original_path,
                                        "original_directory": f"media/{media_id}/original/"
                                    }
                                },
                                "$set": {
                                    "original_file_deleted": True,
                                    "original_directory_deleted": True,
                                    "original_file_deleted_at": datetime.now(timezone.utc),
                                    "updated_at": datetime.now(timezone.utc)
                                }
                            }
                        )
                    else:
                        # آپدیت MongoDB با هشدار عدم حذف فایل اصلی
                        await self.mongo_db.media_details.update_one(
                            {"media_id": media_id},
                            {
                                "$push": {
                                    "processing_logs": {
                                        "timestamp": datetime.now(timezone.utc),
                                        "level": "warning",
                                        "message": "Failed to delete original file after processing",
                                        "worker_id": self.worker_id,
                                        "original_file_path": original_path
                                    }
                                },
                                "$set": {
                                    "original_file_deleted": False,
                                    "original_directory_deleted": False,
                                    "updated_at": datetime.now(timezone.utc)
                                }
                            }
                        )
                        logger.warning(
                            f"⚠️ Failed to delete original file for media {media_id}")

                except Exception as e:
                    logger.error(
                        f"❌ Error during original file deletion for media {media_id}: {e}")
                    # آپدیت MongoDB با خطای حذف فایل اصلی
                    await self.mongo_db.media_details.update_one(
                        {"media_id": media_id},
                        {
                            "$push": {
                                "processing_logs": {
                                    "timestamp": datetime.now(timezone.utc),
                                    "level": "error",
                                    "message": f"Error deleting original file: {str(e)}",
                                    "worker_id": self.worker_id,
                                    "original_file_path": original_path
                                }
                            },
                            "$set": {
                                "original_file_deleted": False,
                                "original_directory_deleted": False,
                                "updated_at": datetime.now(timezone.utc)
                            }
                        }
                    )

            # علامت‌گذاری که آپدیت نهایی باید انجام شود
            final_update_done = False

        except Exception as e:
            logger.error(f"Error in MongoDB/file operations: {e}")
            # ادامه می‌دهیم تا حتماً progress و status را آپدیت کنیم

        finally:
            # حتماً باید این آپدیت‌ها انجام شود، حتی اگر خطایی در بالا رخ داده باشد
            try:
                if not final_update_done:
                    # آپدیت final status و progress به READY و 100%
                    # مهم: ابتدا PostgreSQL را آپدیت کنیم
                    await self._update_job_status(
                        media_id, "READY",
                        progress=100,
                        completed_at=datetime.now(timezone.utc)
                    )

                    if is_story:
                        await self._update_story_status(media_id, "READY", processed_at=datetime.now(timezone.utc))
                        # سپس Redis را آپدیت کنیم (این باید آخرین کار باشد)
                        await self._update_progress(media_id, "ready", 100, "Story video processing completed successfully")

                        # Set وضعیت استوری فعال کاربر در Redis
                        user_id = job_data.get("user_id")
                        if user_id:
                            await self._set_user_story_active(user_id)

                        # انتشار پیام برای توزیع استوری به فالورها
                        try:
                            await self._publish_story_ready(media_id, user_id)
                        except Exception as e:
                            logger.error(
                                f"Error publishing story ready message for story {media_id}: {e}", exc_info=True)
                            # ادامه می‌دهیم حتی اگر انتشار پیام با خطا مواجه شود

                        # حذف کش‌های مربوط به media
                        await self._invalidate_media_caches(media_id, user_id, is_story=True)

                        logger.info(
                            "✅ Successfully updated final status")
                    else:
                        await self._update_media_status(media_id, "READY", processed_at=datetime.now(timezone.utc))
                        # سپس Redis را آپدیت کنیم (این باید آخرین کار باشد)
                        await self._update_progress(media_id, "ready", 100, "Video processing completed successfully")

                        # اطلاع به search service برای ایندکس کردن title
                        await self._notify_search_service_media_ready(media_id)

                        # حذف کش‌های مربوط به media
                        user_id = job_data.get("user_id")
                        await self._invalidate_media_caches(media_id, user_id, is_story=False)

                        await self._update_posts_counter(job_data)
                        await self._push_new_post_to_subcategory_lists(media_id, job_data)

                        # Save media to Redis in Explore-like format
                        try:
                            await self._save_media_to_redis_explore_format(media_id)
                        except Exception as e:
                            logger.error(
                                f"Error saving media {media_id} to Redis in Explore format: {e}", exc_info=True)
                            # Continue - non-critical error

                        # Publish to home distribution if media type is post_image, post_video, or shot
                        media_type = job_data.get("media_type", "").lower()
                        if media_type in {"post_image", "post_video", "shot"}:
                            try:
                                await self._publish_home_distribution(
                                    media_id,
                                    user_id,
                                    media_type,
                                    created_at=job_data.get("created_at"),
                                )
                            except Exception as e:
                                logger.error(
                                    f"Error publishing home distribution message for media {media_id}: {e}", exc_info=True)
                                # Continue - non-critical error

                        logger.info(
                            f"✅ Successfully updated final status for media")
            except Exception as final_error:
                logger.error(
                    f"❌ CRITICAL: Failed to update final status for {'story' if is_story else 'media'} {media_id}: {final_error}")

    async def _set_user_story_active(self, user_id: int):
        """ذخیره وضعیت استوری فعال کاربر در Redis با TTL 24 ساعته"""
        try:
            # Key برای وضعیت استوری فعال کاربر
            redis_key = f"user:story:active:{user_id}"

            # Set مقدار به true با TTL 24 ساعت (86400 ثانیه)
            await self.redis.set(redis_key, "true", ex=86400)

        except Exception as e:
            logger.error(
                f"Error setting user story active status for user {user_id}: {e}")

    async def _invalidate_media_caches(self, media_id: int, user_id: Optional[int] = None, is_story: bool = False):
        """
        حذف تمام کش‌های مربوط به media از Redis (بهینه‌سازی شده با pipeline)

        این تابع کش‌های endpoint های زیر را حذف می‌کند:
        - /media/story/media-to-attach: media:user:{user_id}:story:attach:limit:{limit}
        - /media/story/search-to-attach: media:user:{user_id}:search:{query_hash}:limit:{limit}
        - /profiles/{user_id}/media: profile:user:{user_id}:media:feed:cursor:{cursor}:limit:{limit}:type:{type}:subcats:{subcats}
        - /profiles/{user_id}/media/{media_id}/detail: profile:user:{user_id}:media:{actual_media_id}:detail:cursor:{cursor}

        Args:
            media_id: شناسه media یا story
            user_id: شناسه کاربر (اگر None باشد، از دیتابیس دریافت می‌شود)
            is_story: آیا این یک story است یا media
        """
        try:
            # دریافت user_id از دیتابیس اگر ارائه نشده باشد
            if user_id is None:
                user_id = await self._get_user_id_from_media(media_id, is_story)
                if user_id is None:
                    logger.warning(
                        f"Could not find user_id for media {media_id}, skipping cache invalidation")
                    return

            # بهینه‌سازی: اجرای موازی pattern ها و استفاده از pipeline
            patterns = []

            # 1. حذف کش endpoint /media/story/media-to-attach
            # Cache key format: media:user:{user_id}:story:attach:limit:{limit}
            patterns.append(f"media:user:{user_id}:story:attach:limit:*")

            # 2. حذف کش endpoint /media/story/search-to-attach
            # Cache key format: media:user:{user_id}:search:{query_hash}:limit:{limit}
            patterns.append(f"media:user:{user_id}:search:*")

            # 3. حذف کش endpoint /profiles/{user_id}/media
            # Cache key format: profile:user:{user_id}:media:feed:cursor:{cursor_key}:limit:{limit}:type:{media_type_key}:subcats:{subcategory_ids_key}
            patterns.append(f"profile:user:{user_id}:media:feed:*")

            # 4. حذف کش endpoint /profiles/{user_id}/media/{media_id}/detail
            # Cache key format: profile:user:{user_id}:media:{actual_media_id}:detail:cursor:{cursor_key}
            # باید تمام حالت‌های ممکن را حذف کنیم:
            # - actual_media_id = media_id فعلی (تمام cursor ها)
            # - actual_media_id = هر media_id دیگر که cursor = media_id فعلی است
            # - تمام کش‌های detail کاربر که ممکن است media_id فعلی در before یا after آن‌ها باشد
            # Pattern: profile:user:{user_id}:media:*:detail:*
            # این pattern تمام کش‌های detail کاربر را پیدا می‌کند و حذف می‌کند
            # این شامل تمام حالت‌های زیر می‌شود:
            # - profile:user:{user_id}:media:{media_id}:detail:* (actual_media_id = media_id فعلی)
            # - profile:user:{user_id}:media:*:detail:cursor:{media_id} (cursor = media_id فعلی)
            # - profile:user:{user_id}:media:{any_media_id}:detail:* (تمام کش‌های detail که ممکن است media_id فعلی در before/after آن‌ها باشد)
            patterns.append(f"profile:user:{user_id}:media:*:detail:*")

            # اجرای موازی حذف pattern ها برای سرعت بیشتر
            deleted_count = await self._delete_keys_by_patterns_parallel(patterns)

        except Exception as e:
            logger.error(
                f"Error invalidating caches for media {media_id}: {e}")

    async def _get_user_id_from_media(self, media_id: int, is_story: bool = False) -> Optional[int]:
        """دریافت user_id از media_id از دیتابیس"""
        try:
            if is_story:
                doc = await self.mongo_db.stories.find_one({"story_id": media_id}, {"user_id": 1})
                if doc and doc.get("user_id") is not None:
                    return int(doc["user_id"])
                logger.warning(
                    f"Story document not found while fetching user_id for story {media_id}")
                return None

            from sqlalchemy import text

            async with self.pg_session() as session:
                query = text(f"""
                    SELECT user_id
                    FROM media
                    WHERE id = :media_id
                """)

                result = await session.execute(query, {"media_id": media_id})
                row = result.first()

                if row:
                    return row[0]
                return None

        except Exception as e:
            logger.error(
                f"Error getting user_id for {'story' if is_story else 'media'} {media_id}: {e}")
            return None

    async def _delete_keys_by_pattern(self, pattern: str) -> int:
        """
        حذف تمام کلیدهای Redis که با pattern مطابقت دارند (بهینه‌سازی شده با pipeline)

        Args:
            pattern: Pattern برای جستجو (مثلاً "media:user:123:*")

        Returns:
            تعداد کلیدهای حذف شده
        """
        try:
            deleted_count = 0
            batch_size = 50  # حذف به صورت batch برای کارایی بهتر

            # استفاده از scan_iter برای کارایی بهتر (به جای scan + loop)
            keys_batch = []
            async for key in self.redis.scan_iter(match=pattern, count=100):
                keys_batch.append(key)

                # اگر batch پر شد، حذف کن
                if len(keys_batch) >= batch_size:
                    if keys_batch:
                        deleted = await self.redis.delete(*keys_batch)
                        deleted_count += deleted
                        keys_batch = []

            # حذف کلیدهای باقی‌مانده
            if keys_batch:
                deleted = await self.redis.delete(*keys_batch)
                deleted_count += deleted

            if deleted_count > 0:
                logger.debug(
                    f"Deleted {deleted_count} keys matching pattern: {pattern}")

            return deleted_count

        except Exception as e:
            logger.error(f"Error deleting keys by pattern {pattern}: {e}")
            return 0

    async def _delete_keys_by_patterns_parallel(self, patterns: list) -> int:
        """
        حذف کلیدهای Redis برای چندین pattern به صورت موازی (بهینه‌سازی شده)

        Args:
            patterns: لیست pattern ها برای جستجو

        Returns:
            تعداد کل کلیدهای حذف شده
        """
        try:
            # اجرای موازی حذف pattern ها
            tasks = [self._delete_keys_by_pattern(
                pattern) for pattern in patterns]
            results = await asyncio.gather(*tasks, return_exceptions=True)

            total_deleted = 0
            for i, result in enumerate(results):
                if isinstance(result, Exception):
                    logger.error(
                        f"Error deleting keys for pattern {patterns[i]}: {result}")
                else:
                    total_deleted += result

            return total_deleted

        except Exception as e:
            logger.error(f"Error deleting keys by patterns: {e}")
            return 0

    async def _handle_failure(self, job_data: Dict[str, Any], error_message: str):
        """پردازش خطا"""
        media_id = job_data.get("media_id")

        try:
            # آپدیت MongoDB
            if media_id:
                await self.mongo_db.media_details.update_one(
                    {"media_id": media_id},
                    {
                        "$push": {
                            "processing_logs": {
                                "timestamp": datetime.now(timezone.utc),
                                "level": "error",
                                "message": f"Video processing failed: {error_message}",
                                "worker_id": self.worker_id
                            }
                        },
                        "$set": {
                            "updated_at": datetime.now(timezone.utc)
                        }
                    },
                    upsert=True
                )

                # دریافت retry_count فعلی و افزایش آن
                from sqlalchemy import text
                async with self.pg_session() as session:
                    get_retry_query = text("""
                        SELECT retry_count FROM media_processing_jobs 
                        WHERE media_id = :media_id AND job_type = 'video_processing'
                    """)
                    result = await session.execute(get_retry_query, {"media_id": media_id})
                    row = result.first()
                    current_retry_count = row[0] if row else 0
                    new_retry_count = current_retry_count + 1

                # آپدیت PostgreSQL با افزایش retry count
                await self._update_job_status(
                    media_id, "FAILED",
                    error_message=error_message,
                    completed_at=datetime.now(timezone.utc),
                    retry_count=new_retry_count
                )

                await self._update_media_status(media_id, "FAILED")

                # آپدیت progress با خطا
                await self._update_progress(media_id, "failed", -1, f"Processing failed (attempt {new_retry_count}): {error_message}")

                logger.error(
                    f"Media {media_id} failed after {new_retry_count} attempts: {error_message}")

        except Exception as e:
            logger.error(f"Error handling failure: {e}")

    async def _report_file_size_violation(self, job_data: Dict[str, Any], file_size: int, max_size: int):
        """گزارش تخلف حجم فایل به سرویس اصلی"""
        try:
            violation_data = {
                "violation_type": "file_size_exceeded",
                "file_size": file_size,
                "max_allowed_size": max_size,
                "file_size_gb": file_size / (1024*1024*1024),
                "max_size_gb": max_size / (1024*1024*1024),
                "media_id": job_data.get("media_id"),
                "original_path": job_data.get("original_path"),
                "worker_type": "video",
                "action_taken": "file_deleted_from_storage",
                "timestamp": datetime.now(timezone.utc).isoformat()
            }

            # گزارش به سرویس اصلی
            import httpx
            async with httpx.AsyncClient(timeout=5.0) as client:
                response = await client.post(
                    "http://localhost:8000/internal/security/file-size-violation",
                    json={
                        "user_id": job_data.get("user_id"),
                        "worker_type": "video",
                        "violation_data": violation_data
                    }
                )
                if response.status_code == 200:
                    logger.info(
                        f"File size violation reported for media")
                else:
                    logger.warning(
                        f"Failed to report file size violation: {response.status_code}")

        except Exception as e:
            logger.error(f"Error reporting file size violation: {e}")

    async def _report_stats(self):
        """گزارش آمار worker"""
        uptime = datetime.now(timezone.utc) - self.stats["started_at"]

        stats_report = {
            "worker_id": self.worker_id,
            "processed": self.stats["processed"],
            "failed": self.stats["failed"],
            "current_jobs": self.stats["current_jobs"],
            "max_concurrent": self.max_concurrent,
            "timestamp": datetime.now(timezone.utc).isoformat()
        }

        # ذخیره در Redis برای monitoring
        try:
            await self.redis.set(
                f"worker:stats:{self.worker_id}",
                json.dumps(stats_report),
                ex=120  # 2 minutes TTL
            )
        except Exception as e:
            logger.error(f"Error saving stats: {e}")

    async def shutdown(self):
        """خاموش کردن worker"""
        self.shutdown_flag = True

        # انتظار برای تکمیل jobs جاری
        while self.stats["current_jobs"] > 0:
            await asyncio.sleep(1)

        # بستن اتصالات
        if self.connection and not self.connection.is_closed:
            await self.connection.close()

        await self.redis.aclose()
        self.mongo_client.close()
        await self.pg_engine.dispose()


# Global worker instance
worker = VideoWorker()


async def main():
    """تابع اصلی"""

    # Signal handlers برای graceful shutdown
    def signal_handler(signum, frame):
        asyncio.create_task(worker.shutdown())

    signal.signal(signal.SIGINT, signal_handler)
    signal.signal(signal.SIGTERM, signal_handler)

    try:
        await worker.start()
    except KeyboardInterrupt:
        pass
    except Exception as e:
        logger.error(f"Fatal error: {e}")
        sys.exit(1)
    finally:
        await worker.shutdown()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
    except Exception as e:
        logger.error(f"Failed to start video worker: {e}")
        sys.exit(1)
