from common import encrypt_media_public_id, decrypt_media_public_id, encrypt_public_id, decrypt_public_id
from services.user_service.models import User
from services.media_service.models.postgres_models import Media, MediaType, ProcessingStatus
from sqlalchemy import select, update, func
from processors.image_processor import image_processor
from utils.secure_naming import generate_secure_filename, generate_secure_path
from utils.security_validator import SecurityValidator, ThreatLevel
from utils.gpu_detector import gpu_detector
from utils.storage import storage_manager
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


# تنظیم logging
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s"
)
logger = logging.getLogger(__name__)


class ImageWorker:
    """
    Worker برای پردازش تصاویر
    """

    def __init__(self):
        self.worker_id = os.getenv("WORKER_ID", f"image-worker-{os.getpid()}")
        self.max_concurrent = int(os.getenv("MAX_CONCURRENT_JOBS", "6"))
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
        self.story_exchange: Optional[aio_pika.Exchange] = None
        self.home_exchange: Optional[aio_pika.Exchange] = None

        # Redis برای progress updates
        import redis.asyncio as redis
        self.redis = redis.from_url(self.redis_url, decode_responses=True)

        # MongoDB برای جزئیات
        import motor.motor_asyncio
        self.mongo_client = motor.motor_asyncio.AsyncIOMotorClient(
            self.mongodb_url)
        # PostgreSQL برای آپدیت جداول اصلی
        from sqlalchemy.ext.asyncio import create_async_engine, AsyncSession
        from sqlalchemy.orm import sessionmaker
        self.pg_engine = create_async_engine(self.database_url)
        self.pg_session = sessionmaker(
            self.pg_engine, class_=AsyncSession, expire_on_commit=False)

        # Semaphore برای محدود کردن concurrent jobs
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
        Format: NEW_POST_SUBCATEGORY_LIMITS=\"69:20,70:15\"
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

            # نمایش اطلاعات سیستم و GPU
            system_info = gpu_detector.get_system_info()
            logger.info(
                f"System initialized: GPU={system_info['gpu_available']}, CPU_cores={system_info['cpu_count']}")

            # تنظیم concurrent jobs بر اساس GPU
            recommended_concurrent = gpu_detector.get_recommended_concurrent_jobs()

            if recommended_concurrent != self.max_concurrent:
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
                "image_processing",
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

        except Exception as e:
            logger.error(f"Error connecting to RabbitMQ: {e}")
            raise

    async def _test_connections(self):
        """تست اتصالات"""
        try:
            # تست Redis
            await self.redis.ping()

            # تست MongoDB
            await self.mongo_client.admin.command('ping')

            # تست PostgreSQL
            from sqlalchemy import text
            async with self.pg_session() as session:
                await session.execute(text("SELECT 1"))

        except Exception as e:
            logger.error(f"Connection test failed: {e}")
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

            # تشخیص نوع job (media، story یا profile)
            is_profile = job_data.get("media_type") == "profile"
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

            upload_id = job_data.get("upload_id")

            # برای profile، از upload_id و user_id استفاده می‌کنیم
            if is_profile:
                if not upload_id or not user_id:
                    await self._handle_failure(job_data, "upload_id و user_id برای پروفایل الزامی است")
                    return
                # استفاده از upload_id به عنوان identifier برای profile
                profile_identifier = upload_id
            else:
                profile_identifier = None

            self.stats["current_jobs"] += 1

            # آپدیت وضعیت job به processing با started_at
            # Skip برای video thumbnail optimization - نباید status ویدیو را تغییر دهد
            if not job_data.get("media_type") == "video_thumbnail_optimization":
                start_time = datetime.now(timezone.utc)
                if is_profile:
                    logger.info("Profile job started")
                    # برای profile، آپدیت Redis و job status
                    await self._update_profile_progress(upload_id, "processing", 5, "Starting profile image processing...")
                    await self._update_job_status(upload_id=upload_id, status="PROCESSING", started_at=start_time)
                elif media_id:
                    await self._update_job_status(media_id=media_id, status="PROCESSING", started_at=start_time)

                    if is_story:
                        logger.info(
                            "Story job started")
                        # آپدیت وضعیت story به processing
                        await self._update_story_status(media_id, "PROCESSING")
                    else:
                        logger.info(
                            "Job started")
                        # آپدیت وضعیت media به processing
                        await self._update_media_status(media_id, "PROCESSING")
            else:
                # برای video thumbnail optimization فقط log می‌کنیم
                logger.info(
                    f"🎨 Video thumbnail optimization job started")

            # تشخیص نوع پردازش
            is_video_cover = job_data.get("media_type") == "video_cover"
            is_video_thumbnail_optimization = job_data.get(
                "media_type") == "video_thumbnail_optimization"
            is_story_image = job_data.get("media_type") == "story_image"

            # بررسی امنیتی فایل (skip برای video thumbnail optimization - قبلاً بررسی شده)
            original_path = job_data.get("original_path")

            if not is_video_thumbnail_optimization:
                local_file = storage_manager.get_temp_path(
                    f"security_check_{media_id}.tmp")

                # دانلود برای بررسی امنیتی
                if not storage_manager.download_file(original_path, local_file):
                    await self._handle_failure(job_data, "خطا در دانلود فایل برای بررسی امنیتی")
                    return

                # اعتبارسنجی امنیتی - بررسی دقیق‌تر برای کاور ویدیو
                security_validator = SecurityValidator()
                threat_level, reason, details = security_validator.validate_image_file(
                    local_file)

                # بررسی اضافی برای کاور ویدیو
                if is_video_cover:
                    # بررسی ابعاد تصویر - کاور باید مناسب باشد
                    try:
                        from PIL import Image
                        with Image.open(local_file) as img:
                            width, height = img.size

                            # بررسی ابعاد منطقی
                            if width < 100 or height < 100:
                                await self._handle_failure(job_data, "ابعاد تصویر کاور خیلی کوچک")
                                return

                            if width > 10000 or height > 10000:
                                await self._handle_failure(job_data, "ابعاد تصویر کاور خیلی بزرگ")
                                return

                            # بررسی نسبت ابعاد - کاور باید مربعی یا مستطیلی باشد
                            aspect_ratio = width / height
                            if aspect_ratio < 0.1 or aspect_ratio > 10:
                                await self._handle_failure(job_data, "نسبت ابعاد تصویر کاور نامناسب")
                                return

                    except Exception as e:
                        await self._handle_failure(job_data, f"خطا در بررسی ابعاد تصویر: {str(e)}")
                        return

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
                        "worker_type": "image",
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
            if is_video_thumbnail_optimization:
                # برای video thumbnail optimization، progress را update نمی‌کنیم
                # چون این یک job background است و نباید با progress ویدیو تداخل کند
                pass
            elif is_profile:
                await self._update_profile_progress(upload_id, "processing", 5, "Security validation passed, starting profile image processing...")
            else:
                await self._update_progress(media_id, "processing", 5, "Security validation passed, starting image processing...")

            # پردازش تصویر با progress tracking دقیق
            if is_video_thumbnail_optimization:
                # پردازش بهینه‌سازی thumbnail ویدیو - بدون progress callback
                # تا با progress اصلی ویدیو تداخل نکند
                result = await self._process_video_thumbnail_optimization(
                    media_id=media_id,
                    original_thumbnail_path=original_path,
                    progress_callback=None,  # غیرفعال برای جلوگیری از conflict با video progress
                    is_story=is_story,
                    storage_token=storage_token
                )
            elif is_profile:
                # بررسی اضافی: برای profile باید حتماً تصویر باشد
                mime_type = job_data.get("mime_type", "").lower()
                if not mime_type.startswith("image/"):
                    await self._handle_profile_failure(
                        job_data,
                        f"فایل پروفایل باید تصویر باشد. نوع دریافت شده: {mime_type}"
                    )
                    return

                # بررسی فرمت‌های مجاز تصویر
                allowed_image_types = {
                    'image/jpeg', 'image/jpg', 'image/png', 'image/webp',
                    'image/gif', 'image/bmp', 'image/tiff'
                }
                if mime_type not in allowed_image_types:
                    await self._handle_profile_failure(
                        job_data,
                        f"فرمت تصویر پشتیبانی نمی‌شود. فرمت دریافت شده: {mime_type}"
                    )
                    return

                # پردازش پروفایل - فقط thumbnail
                # ایجاد async wrapper برای callback
                async def profile_thumbnail_callback(thumbnail_path: str):
                    await self._upload_profile_thumbnail_immediately(
                        upload_id, user_id, thumbnail_path
                    )

                result = await image_processor.process_image(
                    media_id=user_id,  # برای profile از user_id استفاده می‌کنیم
                    original_path=original_path,
                    progress_callback=lambda progress, message: self._update_profile_detailed_progress(
                        upload_id, progress, message
                    ),
                    is_video_cover=False,
                    thumbnail_upload_callback=profile_thumbnail_callback,
                    is_story=False,
                    is_profile=True,  # فقط thumbnail تولید شود
                    storage_token=storage_token
                )
            else:
                # پردازش عادی تصویر
                result = await image_processor.process_image(
                    media_id=media_id,
                    original_path=original_path,
                    progress_callback=lambda progress, message: self._update_detailed_progress(
                        media_id, progress, message
                    ),
                    is_video_cover=is_video_cover,
                    thumbnail_upload_callback=lambda thumbnail_path: self._upload_thumbnail_immediately(
                        media_id, thumbnail_path, is_video_cover, is_story, storage_token
                    ),
                    is_story=is_story,
                    storage_token=storage_token
                )

            if result.get("success"):
                # موفقیت‌آمیز
                if is_profile:
                    await self._handle_profile_success(job_data, result)
                else:
                    await self._handle_success(job_data, result)
                self.stats["processed"] += 1

            else:
                # خطا
                if is_profile:
                    await self._handle_profile_failure(job_data, result.get("error", "Unknown error"))
                else:
                    await self._handle_failure(job_data, result.get("error", "Unknown error"))
                self.stats["failed"] += 1
                identifier = f"upload_id {upload_id}" if is_profile else f"media {media_id}"
                logger.error(
                    f"Failed to process {identifier}: {result.get('error')}")

        except Exception as e:
            logger.error(f"Error handling job: {e}")
            if media_id:
                await self._handle_failure(job_data, str(e))
                self.stats["failed"] += 1

        finally:
            self.stats["current_jobs"] -= 1

    async def _update_job_status(self, media_id: int = None, status: str = None, progress: float = None,
                                 error_message: str = None, started_at: datetime = None,
                                 completed_at: datetime = None, retry_count: int = None,
                                 upload_id: str = None):
        """آپدیت وضعیت job در PostgreSQL

        Args:
            media_id: شناسه media (برای media/story)
            upload_id: شناسه upload UUID (برای profile)
            status: وضعیت جدید
            progress: درصد پیشرفت
            error_message: پیام خطا (در صورت وجود)
            started_at: زمان شروع
            completed_at: زمان تکمیل
            retry_count: تعداد تلاش مجدد
        """
        try:
            from sqlalchemy import text
            import uuid

            # Create new session for each operation to avoid connection issues
            async with self.pg_session() as session:
                # Build update query dynamically
                update_fields = []
                params = {}
                where_clause = ""

                if upload_id:
                    # برای profile از upload_id استفاده می‌کنیم
                    update_fields.append("status = :status")
                    params["status"] = status
                    params["upload_id"] = uuid.UUID(upload_id)
                    where_clause = "upload_id = :upload_id AND job_type = 'image_processing'"
                elif media_id:
                    # برای media/story از media_id استفاده می‌کنیم
                    update_fields.append("status = :status")
                    params["status"] = status
                    params["media_id"] = media_id
                    where_clause = "media_id = :media_id AND job_type = 'image_processing'"
                else:
                    logger.warning(
                        "Neither media_id nor upload_id provided for job status update")
                    return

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

                if not update_fields:
                    logger.warning("No fields to update")
                    return

                update_query = text(f"""
                    UPDATE media_processing_jobs 
                    SET {', '.join(update_fields)}
                    WHERE {where_clause}
                """)

                await session.execute(update_query, params)
                await session.commit()

                identifier = upload_id if upload_id else f"media {media_id}"
                logger.debug(f"Updated job status for {identifier}: {status}")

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
                "trace_id": f"image-worker-{os.getpid()}-{datetime.now(timezone.utc).timestamp()}"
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

            await pipeline.execute()

        except Exception as exc:
            logger.debug(
                "Skip caching",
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
                "trace_id": f"image-worker-{os.getpid()}-{datetime.now(timezone.utc).timestamp()}"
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

    async def _update_story_paths(self, story_id: int, result: Dict[str, Any]):
        """آپدیت مسیرهای تصاویر story در MongoDB - شامل thumbnail، feed و detail"""
        try:
            variants = result.get("variants", []) or []
            thumbnails = result.get("thumbnails", []) or []

            thumbnail_url = None
            if thumbnails:
                for thumb in thumbnails:
                    url = thumb.get("file_url")
                    if url:
                        thumbnail_url = url
                        break
            if not thumbnail_url:
                for variant in variants:
                    if variant.get("type") == "thumb" and variant.get("file_url"):
                        thumbnail_url = variant["file_url"]
                        break

            feed_url = None
            detail_url = None
            for variant in variants:
                variant_type = variant.get("type")
                file_url = variant.get("file_url")
                if not file_url:
                    continue
                if variant_type == "feed" and not feed_url:
                    feed_url = file_url
                elif variant_type == "detail" and not detail_url:
                    detail_url = file_url

            update_fields = {"updated_at": datetime.now(timezone.utc)}
            if thumbnail_url:
                update_fields["thumbnail_path"] = thumbnail_url
            if feed_url:
                update_fields["feed_path"] = feed_url
            if detail_url:
                update_fields["detail_path"] = detail_url

            if len(update_fields) > 1:
                await self.mongo_db.stories.update_one(
                    {"story_id": story_id},
                    {"$set": update_fields}
                )
                logger.debug(
                    "Updated story paths for story %s (thumb=%s, feed=%s, detail=%s)",
                    story_id,
                    bool(thumbnail_url),
                    bool(feed_url),
                    bool(detail_url),
                )
            else:
                logger.warning(
                    f"No story variants found to update paths for story {story_id}")
        except Exception as e:
            logger.error(f"Error updating story paths: {e}")

    async def _update_media_paths(self, media_id: int, result: Dict[str, Any], is_video_cover: bool = False):
        """آپدیت مسیرهای تصاویر در PostgreSQL - ذخیره complete URLs"""
        try:
            from sqlalchemy import text

            # استخراج مسیرهای تصاویر از نتیجه پردازش
            thumbnail_path = None
            feed_path = None
            detail_path = None

            variants = result.get("variants", [])
            for variant in variants:
                variant_type = variant.get("type")
                file_path = variant.get("file_path")
                file_url = variant.get("file_url")  # استفاده از complete URL

                if variant_type == "thumb" and file_url:
                    thumbnail_path = file_url
                elif variant_type == "feed" and file_url:
                    feed_path = file_url
                elif variant_type == "detail" and file_url:
                    detail_path = file_url

            # برای کاور ویدیو، ذخیره در جدول video_covers
            if is_video_cover:
                await self._save_video_cover(media_id, thumbnail_path, feed_path)
                return

            # آپدیت مسیرها در PostgreSQL
            async with self.pg_session() as session:
                update_fields = []
                params = {"media_id": media_id}

                if thumbnail_path:
                    update_fields.append("thumbnail_path = :thumbnail_path")
                    params["thumbnail_path"] = thumbnail_path

                if feed_path:
                    update_fields.append("feed_path = :feed_path")
                    params["feed_path"] = feed_path

                if detail_path:
                    update_fields.append("detail_path = :detail_path")
                    params["detail_path"] = detail_path

                if update_fields:
                    update_query = text(f"""
                        UPDATE media 
                        SET {', '.join(update_fields)}
                        WHERE id = :media_id
                    """)

                    await session.execute(update_query, params)
                    await session.commit()

                    logger.info(
                        "Updated image paths")
                else:
                    logger.warning(
                        f"No image paths found for media {media_id}")

        except Exception as e:
            logger.error(f"Error updating media paths: {e}")

    async def _save_video_cover(self, cover_media_id: int, thumbnail_path: str, feed_path: str):
        """
        ذخیره اطلاعات کاور ویدیو در جدول video_covers (self-sufficient)
        و حذف رکورد موقت media بعد از پردازش موفق
        """
        try:
            from sqlalchemy import text
            from datetime import datetime, timezone

            if not feed_path:
                logger.error(
                    f"Feed path is required for video cover {cover_media_id}")
                return

            async with self.pg_session() as session:
                # دریافت اطلاعات از رکورد media و video_covers
                get_cover_info_query = text("""
                    SELECT m.user_id, m.upload_id, m.original_filename, m.mime_type, m.file_size, vc.video_id
                    FROM media m
                    LEFT JOIN video_covers vc ON m.upload_id = vc.upload_id
                    WHERE m.id = :cover_media_id
                """)
                result = await session.execute(get_cover_info_query, {"cover_media_id": cover_media_id})
                row = result.first()

                if not row:
                    logger.error(
                        f"Cover media info not found for {cover_media_id}")
                    return

                user_id = row[0]
                upload_id = row[1]
                original_filename = row[2]
                mime_type = row[3]
                file_size = row[4]
                video_media_id = row[5]  # از video_covers

                if not video_media_id:
                    logger.error(
                        f"Video ID not found in video_covers for cover {cover_media_id}")
                    return

                # بررسی وجود رکورد قبلی در video_covers
                check_existing_query = text("""
                    SELECT id FROM video_covers WHERE video_id = :video_id
                """)
                existing_result = await session.execute(check_existing_query, {"video_id": video_media_id})
                existing_row = existing_result.first()

                if existing_row:
                    # آپدیت رکورد موجود
                    video_cover_id = existing_row[0]

                    update_query = text("""
                        UPDATE video_covers 
                        SET thumbnail_path = :thumbnail_path,
                            feed_path = :feed_path,
                            status = 'READY',
                            processed_at = :processed_at
                        WHERE video_id = :video_id
                    """)

                    await session.execute(update_query, {
                        "thumbnail_path": thumbnail_path,
                        "feed_path": feed_path,
                        "processed_at": datetime.now(timezone.utc),
                        "video_id": video_media_id
                    })

                    logger.info(
                        f"✅ Updated video_covers record for video")

                    # آپدیت video_cover_id در ویدیوی اصلی
                    update_video_query = text("""
                        UPDATE media 
                        SET video_cover_id = :video_cover_id
                        WHERE id = :video_id
                    """)
                    await session.execute(update_video_query, {
                        "video_cover_id": video_cover_id,
                        "video_id": video_media_id
                    })
                    logger.info(
                        f"✅ Set video_cover")
                else:
                    # ایجاد رکورد جدید - self-sufficient
                    insert_query = text("""
                        INSERT INTO video_covers (
                            video_id, user_id, upload_id, 
                            original_filename, mime_type, file_size,
                            thumbnail_path, feed_path, 
                            status, processed_at
                        )
                        VALUES (
                            :video_id, :user_id, :upload_id,
                            :original_filename, :mime_type, :file_size,
                            :thumbnail_path, :feed_path,
                            'READY', :processed_at
                        )
                        RETURNING id
                    """)

                    result = await session.execute(insert_query, {
                        "video_id": video_media_id,
                        "user_id": user_id,
                        "upload_id": upload_id,
                        "original_filename": original_filename,
                        "mime_type": mime_type,
                        "file_size": file_size,
                        "thumbnail_path": thumbnail_path,
                        "feed_path": feed_path,
                        "processed_at": datetime.now(timezone.utc)
                    })

                    video_cover_id = result.scalar_one()

                    # 🔥 آپدیت video_cover_id در ویدیوی اصلی (قبل از حذف رکورد موقت)
                    update_video_query = text("""
                        UPDATE media 
                        SET video_cover_id = :video_cover_id
                        WHERE id = :video_id
                    """)
                    await session.execute(update_video_query, {
                        "video_cover_id": video_cover_id,
                        "video_id": video_media_id
                    })
                    logger.info(
                        "✅ Set video_cover_id")

                # 🔥 قبل از حذف media، progress نهایی را در Redis ست کن
                # تا user بتواند حتی بعد از حذف، با upload_id یا temp_media_id track کنه

                # ست کردن progress برای temp_media_id
                await self.redis.hset(f"media:progress:{cover_media_id}", mapping={
                    "status": "ready",
                    "progress_percent": "100",
                    "message": "Video cover processing completed successfully",
                    "video_id": str(video_media_id),
                    "cover_id": str(video_cover_id),
                    "upload_id": str(upload_id),
                    "timestamp": datetime.now(timezone.utc).isoformat()
                })
                # 24 hours
                await self.redis.expire(f"media:progress:{cover_media_id}", 86400)

                # ست کردن mapping برای temp_media_id -> video_id
                await self.redis.hset(f"cover:mapping:{cover_media_id}", mapping={
                    "video_id": str(video_media_id),
                    "upload_id": str(upload_id),
                    "cover_id": str(video_cover_id)
                })
                # 24 hours
                await self.redis.expire(f"cover:mapping:{cover_media_id}", 86400)

                # حذف رکورد موقت media
                delete_media_query = text("""
                    DELETE FROM media WHERE id = :cover_media_id
                """)
                await session.execute(delete_media_query, {"cover_media_id": cover_media_id})

                await session.commit()

                logger.info(
                    "✅ Video cover saved & temp media deleted")

        except Exception as e:
            logger.error(f"Error saving video cover: {e}")

    async def _update_progress(self, media_id: int, status: str, progress: float, message: str):
        """آپدیت progress در Redis"""
        try:
            progress_data = {
                "status": status,
                "progress_percent": str(progress),
                "message": message,
                "worker_id": self.worker_id,
                "timestamp": datetime.now(timezone.utc).isoformat()
            }

            # Redis - استفاده از key صحیح که redis_client انتظار دارد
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
        """آپدیت progress با محاسبه دقیق بر اساس مراحل مختلف"""
        try:
            # مراحل پردازش و درصد هر مرحله:
            # 1. دانلود (0-20%)
            # 2. تحلیل و پردازش (20-80%)
            # 3. آپلود نتایج (80-100%)

            if "download" in message.lower() or "دانلود" in message:
                # مرحله دانلود: 0-20%
                progress = min(20, processor_progress * 0.2)
                status = "processing"
            elif "analysis" in message.lower() or "تحلیل" in message or ("processing" in message.lower() and "completed" not in message.lower()) or "پردازش" in message:
                # مرحله پردازش: 20-80%
                progress = 20 + (processor_progress * 0.6)
                status = "processing"
            elif "upload" in message.lower() or "آپلود" in message:
                # مرحله آپلود: 80-100%
                progress = 80 + (processor_progress * 0.2)
                status = "processing"
            elif "completed" in message.lower() or "successfully" in message.lower() or "finished" in message.lower():
                # مرحله نهایی: تکمیل پردازش (100%)
                progress = 100.0
                status = "processing"
            else:
                # حالت پیش‌فرض
                progress = min(100, processor_progress)
                status = "processing"

            # محدود کردن progress بین 0 تا 100
            progress = max(0, min(100, progress))

            # Log برای debug
            logger.info(
                "Progress update")

            await self._update_progress(media_id, status, progress, message)

        except Exception as e:
            logger.error(f"Error updating detailed progress: {e}")

    async def _update_profile_progress(self, upload_id: str, status: str, progress: float, message: str):
        """آپدیت progress برای پروفایل در Redis"""
        try:
            progress_data = {
                "status": status,
                "progress_percent": str(progress),
                "message": message,
                "worker_id": self.worker_id,
                "timestamp": datetime.now(timezone.utc).isoformat()
            }

            # Redis - استفاده از upload_id
            await self.redis.hset(f"media:upload:{upload_id}", mapping=progress_data)
            # 2 hours
            await self.redis.expire(f"media:upload:{upload_id}", 7200)

            logger.debug(
                f"Updated profile progress for upload_id {upload_id}: {progress}% - {message}")

        except Exception as e:
            logger.error(f"Error updating profile progress: {e}")

    async def _update_profile_detailed_progress(self, upload_id: str, processor_progress: float, message: str):
        """آپدیت progress با محاسبه دقیق برای پروفایل"""
        try:
            # مراحل مشابه پردازش عادی
            if "download" in message.lower() or "دانلود" in message:
                progress = min(20, processor_progress * 0.2)
                status = "processing"
            elif "analysis" in message.lower() or "تحلیل" in message or ("processing" in message.lower() and "completed" not in message.lower()) or "پردازش" in message:
                progress = 20 + (processor_progress * 0.6)
                status = "processing"
            elif "upload" in message.lower() or "آپلود" in message:
                progress = 80 + (processor_progress * 0.2)
                status = "processing"
            elif "completed" in message.lower() or "successfully" in message.lower() or "finished" in message.lower():
                progress = 100.0
                status = "processing"
            else:
                progress = min(100, processor_progress)
                status = "processing"

            progress = max(0, min(100, progress))

            await self._update_profile_progress(upload_id, status, progress, message)

        except Exception as e:
            logger.error(f"Error updating profile detailed progress: {e}")

    async def _upload_profile_thumbnail_immediately(self, upload_id: str, user_id: int, thumbnail_path: str):
        """آپلود فوری thumbnail پروفایل و آپدیت جدول کاربر"""
        try:
            if not thumbnail_path or not os.path.exists(thumbnail_path):
                logger.warning(
                    f"Profile thumbnail file not found for user {user_id}: {thumbnail_path}")
                return

            # 1️⃣ حذف عکس پروفایل قبلی (اگر وجود داشت)
            await self._delete_old_profile_images(user_id)

            # تعیین مسیر در object storage - profiles path
            filename = os.path.basename(thumbnail_path)
            object_key = f"profiles/{user_id}/thumbs/{filename}"

            # آپلود فایل
            if storage_manager.upload_file(thumbnail_path, object_key, "image/jpeg"):

                # تولید complete URL
                complete_url = storage_manager.get_object_url(object_key)

                # آپدیت فوری جدول کاربر با complete URL
                await self._update_user_thumbnail(user_id, complete_url)

                # آپدیت progress
                await self._update_profile_progress(upload_id, "processing", 25, "Profile thumbnail uploaded and ready")

            else:
                logger.error(
                    f"Failed to upload profile thumbnail for user {user_id}: {object_key}")

        except Exception as e:
            logger.error(
                f"Error uploading profile thumbnail for user {user_id}: {e}")

    async def _delete_old_profile_images(self, user_id: int):
        """حذف عکس‌های پروفایل قبلی کاربر"""
        try:
            from sqlalchemy import text

            # دریافت thumbnail_path قبلی از دیتابیس
            async with self.pg_session() as session:
                select_query = text("""
                    SELECT thumbnail_path 
                    FROM users 
                    WHERE id = :user_id AND thumbnail_path IS NOT NULL
                """)

                result = await session.execute(select_query, {"user_id": user_id})
                row = result.first()

                if row and row.thumbnail_path:
                    old_thumbnail_path = row.thumbnail_path

                    # استخراج object_key از URL کامل
                    # یا فقط: profiles/1/thumbs/...
                    if old_thumbnail_path.startswith("http"):
                        # استخراج path از URL
                        try:
                            from urllib.parse import urlparse
                            parsed = urlparse(old_thumbnail_path)
                            path_parts = parsed.path.lstrip('/').split('/', 1)
                            if len(path_parts) > 1:
                                # profiles/1/thumbs/file.jpg
                                object_key = path_parts[1]
                            else:
                                object_key = old_thumbnail_path
                        except Exception as e:
                            logger.warning(
                                f"Error parsing thumbnail URL for user {user_id}: {e}")
                            object_key = old_thumbnail_path
                    else:
                        # اگر قبلاً object_key بود
                        object_key = old_thumbnail_path

                    # حذف فایل از object storage
                    storage_manager.delete_file(object_key)

            # همچنین حذف همه فایل‌های موجود در مسیر profiles/{user_id}/thumbs/ (برای اطمینان)
            try:
                prefix = f"profiles/{user_id}/thumbs/"
                paginator = storage_manager.client.get_paginator(
                    'list_objects_v2')
                pages = paginator.paginate(
                    Bucket=storage_manager.bucket_name,
                    Prefix=prefix
                )

                deleted_count = 0
                for page in pages:
                    if 'Contents' in page:
                        for obj in page['Contents']:
                            if storage_manager.delete_file(obj['Key']):
                                deleted_count += 1

                if deleted_count > 0:
                    logger.info(
                        f"Deleted {deleted_count} old profile file(s) for user {user_id}")

            except Exception as e:
                logger.warning(
                    f"Error deleting old profile files for user {user_id}: {e}")

        except Exception as e:
            logger.error(
                f"Error deleting old profile images for user {user_id}: {e}")
            # ادامه می‌دهیم حتی اگر خطا رخ دهد

    async def _update_user_thumbnail(self, user_id: int, thumbnail_path: str):
        """آپدیت thumbnail_path در جدول users"""
        try:
            from sqlalchemy import text

            async with self.pg_session() as session:
                update_query = text("""
                    UPDATE users 
                    SET thumbnail_path = :thumbnail_path,
                        updated_at = :updated_at
                    WHERE id = :user_id
                """)

                result = await session.execute(update_query, {
                    "thumbnail_path": thumbnail_path,
                    "user_id": user_id,
                    "updated_at": datetime.now(timezone.utc)
                })

                if result.rowcount == 0:
                    logger.warning(f"No rows updated for user {user_id}")
                    await session.rollback()
                    return

                await session.commit()
                logger.info(
                    f"Updated thumbnail_path")

                # 🚀 Update profile cache in Redis with new thumbnail_url (instead of invalidate)
                try:
                    # Generate thumbnail URL using same logic as user service
                    thumbnail_url = self._get_thumbnail_url(thumbnail_path)

                    # Update user:profile cache with new thumbnail_url
                    profile_cache_key = f"user:profile:{user_id}"
                    cached_profile = await self.redis.get(profile_cache_key)

                    if cached_profile:
                        import json
                        profile_data = json.loads(cached_profile)
                        profile_data["thumbnail_url"] = thumbnail_url
                        # Save updated cache with 24 hour TTL (86400 seconds)
                        await self.redis.set(profile_cache_key, json.dumps(profile_data, ensure_ascii=False), ex=86400)
                    else:
                        # Cache doesn't exist, will be created on next profile fetch
                        logger.debug(
                            f"Profile cache not found for user {user_id}, will be created on next fetch")

                    # 🚀 Update profile:follow-stats cache with new thumbnail_url
                    stats_key = f"profile:follow-stats:{user_id}"
                    cached_stats = await self.redis.get(stats_key)

                    if cached_stats:
                        try:
                            stats_payload = json.loads(cached_stats)
                            stats_payload["thumbnail_url"] = thumbnail_url
                            # Get current TTL or use default
                            ttl = await self.redis.ttl(stats_key)
                            if ttl is None or ttl < 0:
                                ttl = self.posts_count_ttl
                            await self.redis.set(
                                stats_key,
                                json.dumps(stats_payload, ensure_ascii=False),
                                ex=ttl
                            )
                        except Exception as stats_error:
                            logger.warning(
                                f"Failed to update profile:follow-stats cache for user {user_id}: {stats_error}")
                    else:
                        # Cache doesn't exist, will be created on next profile fetch
                        logger.debug(
                            f"Profile:follow-stats cache not found for user {user_id}, will be created on next fetch")
                except Exception as cache_error:
                    logger.warning(
                        f"Failed to update profile cache for user {user_id}: {cache_error}")

        except Exception as e:
            logger.error(
                f"Error updating user thumbnail for user {user_id}: {e}")

    def _get_thumbnail_url(self, thumbnail_path: Optional[str]) -> Optional[str]:
        """
        Generate CDN URL for thumbnail - same logic as user service
        """
        if not thumbnail_path:
            return None

        # Check if already a full URL
        if thumbnail_path.startswith(('http://', 'https://')):
            return thumbnail_path

        if os.getenv("STORAGE_MODE", "local").lower() == "local":
            return storage_manager.get_object_url(thumbnail_path)

        cdn_domain = os.getenv("ARVAN_CDN_DOMAIN", "")
        if cdn_domain:
            return f"https://{cdn_domain}/{thumbnail_path}"

        return storage_manager.get_object_url(thumbnail_path)

    async def _handle_profile_success(self, job_data: Dict[str, Any], result: Dict[str, Any]):
        """پردازش موفقیت‌آمیز profile job"""
        try:
            upload_id = job_data.get("upload_id")
            user_id = job_data.get("user_id")
            original_path = job_data.get("original_path")
            completed_at = datetime.now(timezone.utc)

            # آپدیت final status در Redis
            await self._update_profile_progress(upload_id, "ready", 100, "Profile image processing completed successfully")

            # آپدیت job status در دیتابیس
            await self._update_job_status(
                upload_id=upload_id,
                status="READY",
                progress=100.0,
                completed_at=completed_at
            )

            # حذف فایل اصلی از object storage
            if original_path:
                storage_manager.delete_file(original_path)

            logger.info(
                "processing completed successfully")

        except Exception as e:
            logger.error(f"Error handling profile success: {e}")
            # آپدیت وضعیت به failed در صورت خطا
            try:
                await self._update_profile_progress(
                    job_data.get("upload_id"),
                    "failed",
                    0,
                    f"Error in profile processing: {str(e)}"
                )
                await self._update_job_status(
                    upload_id=job_data.get("upload_id"),
                    status="FAILED",
                    error_message=f"Error in profile processing: {str(e)}"
                )
            except:
                pass

    async def _handle_profile_failure(self, job_data: Dict[str, Any], error_message: str):
        """پردازش خطای profile job"""
        try:
            upload_id = job_data.get("upload_id")
            await self._update_profile_progress(upload_id, "failed", 0, f"Profile processing failed: {error_message}")

            # آپدیت job status در دیتابیس
            await self._update_job_status(
                upload_id=upload_id,
                status="FAILED",
                error_message=error_message,
                completed_at=datetime.now(timezone.utc)
            )

            logger.error(
                f"Profile processing failed for upload_id {upload_id}: {error_message}")
        except Exception as e:
            logger.error(f"Error handling profile failure: {e}")

    async def _upload_thumbnail_immediately(self, media_id: int, thumbnail_path: str, is_video_cover: bool = False, is_story: bool = False, storage_token: Optional[str] = None):
        """آپلود فوری thumbnail و آپدیت دیتابیس با complete URL"""
        try:
            if not thumbnail_path or not os.path.exists(thumbnail_path):
                logger.warning(
                    f"Thumbnail file not found for media {media_id}: {thumbnail_path}")
                return

            # تعیین مسیر در object storage - استفاده از encrypted media_id
            filename = os.path.basename(thumbnail_path)

            if is_video_cover:
                # برای کاور ویدیو، feed_path را آپدیت کن
                object_key = generate_secure_path(
                    media_id, "feed", filename, is_story, encrypted_id=storage_token
                )
                field_to_update = "feed_path"
            else:
                # برای تصاویر عادی، thumbnail_path را آپدیت کن
                object_key = generate_secure_path(
                    media_id, "thumb", filename, is_story, encrypted_id=storage_token
                )
                field_to_update = "thumbnail_path"

            # آپلود فایل
            if storage_manager.upload_file(thumbnail_path, object_key, "image/jpeg"):
                logger.info(
                    f"✅ Thumbnail uploaded immediately")

                # تولید complete URL
                complete_url = storage_manager.get_object_url(object_key)

                # آپدیت فوری دیتابیس با complete URL
                await self._update_thumbnail_in_database(media_id, complete_url, field_to_update, is_story)

                # آپدیت progress
                await self._update_progress(media_id, "processing", 25, "Thumbnail uploaded and ready for display")

            else:
                logger.error(
                    f"❌ Failed to upload thumbnail immediately for media {media_id}: {object_key}")

        except Exception as e:
            logger.error(
                f"Error uploading thumbnail immediately for media {media_id}: {e}")

    async def _update_thumbnail_in_database(self, media_id: int, thumbnail_path: str, field_name: str, is_story: bool = False):
        """آپدیت فوری thumbnail path در دیتابیس"""
        try:
            if is_story:
                await self.mongo_db.stories.update_one(
                    {"story_id": media_id},
                    {
                        "$set": {
                            field_name: thumbnail_path,
                            "updated_at": datetime.now(timezone.utc)
                        }
                    }
                )
                return

            from sqlalchemy import text
            async with self.pg_session() as session:
                update_query = text(f"""
                    UPDATE media 
                    SET {field_name} = :thumbnail_path
                    WHERE id = :media_id
                """)

                await session.execute(update_query, {
                    "thumbnail_path": thumbnail_path,
                    "media_id": media_id
                })
                await session.commit()

        except Exception as e:
            logger.error(
                f"Error updating thumbnail in database for {'story' if is_story else 'media'} {media_id}: {e}")

    async def _update_posts_counter(self, job_data: Dict[str, Any]):
        """به‌روزرسانی شمارنده پست کاربر بدون وابستگی به سرویس خارجی"""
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
        is_video_cover = job_data.get("media_type") == "video_cover"
        is_video_thumbnail_optimization = job_data.get(
            "media_type") == "video_thumbnail_optimization"
        is_story_image = job_data.get("media_type") == "story_image"

        # برای video thumbnail optimization، فقط log می‌کنیم و return
        if is_video_thumbnail_optimization:
            logger.info(
                "✅ Video thumbnail optimization completed successfully")
            return

        # متغیر برای track کردن موفقیت
        final_update_done = False

        try:
            # آپدیت MongoDB

            if is_video_cover:
                # برای کاور ویدیو، پیام متفاوت
                message = "Video cover processing completed successfully"
            elif is_story_image:
                # برای استوری عکس، پیام متفاوت
                message = "Story image processing completed successfully"
            else:
                message = "Image processing completed successfully"

            media_detail_update = {
                "$set": {
                    "thumbnails": result.get("thumbnails", []),
                    "variants": result.get("variants", []),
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

            # آپدیت PostgreSQL با مسیرهای تصاویر (complete URLs)
            if is_story:
                await self._update_story_paths(media_id, result)
            else:
                await self._update_media_paths(media_id, result, is_video_cover)

            # حذف فایل اصلی از object storage پس از پردازش موفق
            if original_path:
                await self._delete_original_file(media_id, original_path)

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
                    await self._update_job_status(
                        media_id, "READY",
                        progress=100,
                        completed_at=datetime.now(timezone.utc)
                    )

                    if is_story:
                        await self._update_story_status(media_id, "READY", processed_at=datetime.now(timezone.utc))
                        # آپدیت final progress
                        await self._update_progress(media_id, "ready", 100, "Story processing completed")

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
                            f"✅ Successfully updated final status")
                    else:
                        await self._update_media_status(media_id, "READY", processed_at=datetime.now(timezone.utc))
                        # آپدیت final progress
                        await self._update_progress(media_id, "ready", 100, "Image processing completed")

                        # اطلاع به search service برای ایندکس کردن title (فقط برای media اصلی، نه video cover)
                        if not is_video_cover:
                            await self._notify_search_service_media_ready(media_id)

                        # حذف کش‌های مربوط به media
                        user_id = job_data.get("user_id")

                        # برای video cover، باید کش ویدیوی اصلی را حذف کنیم
                        if is_video_cover:
                            video_id = await self._get_video_id_from_cover(media_id)
                            if video_id:
                                await self._invalidate_media_caches(video_id, user_id, is_story=False)
                        else:
                            await self._invalidate_media_caches(media_id, user_id, is_story=False)

                        logger.info(
                            f"✅ Successfully updated final status")
                        if not is_video_cover and not is_video_thumbnail_optimization:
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

    async def _get_video_id_from_cover(self, cover_media_id: int) -> Optional[int]:
        """دریافت video_id از cover_media_id از دیتابیس"""
        try:
            from sqlalchemy import text

            async with self.pg_session() as session:
                query = text("""
                    SELECT vc.video_id
                    FROM media m
                    LEFT JOIN video_covers vc ON m.upload_id = vc.upload_id
                    WHERE m.id = :cover_media_id
                """)

                result = await session.execute(query, {"cover_media_id": cover_media_id})
                row = result.first()

                if row and row[0]:
                    return row[0]
                return None

        except Exception as e:
            logger.error(
                f"Error getting video_id from cover {cover_media_id}: {e}")
            return None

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

    async def _delete_original_file(self, media_id: int, original_path: str):
        """حذف فایل اصلی و directory اصلی از object storage پس از پردازش موفق"""
        try:
            # حذف فایل اصلی
            file_deleted = storage_manager.delete_file(original_path)

            # استخراج مسیر directory اصلی
            original_dir = f"media/{media_id}/original/"

            # حذف directory اصلی (اگر خالی باشد)
            directory_deleted = storage_manager.delete_directory(original_dir)

            if file_deleted:
                pass

                # آپدیت MongoDB با اطلاعات حذف فایل و directory اصلی
                await self.mongo_db.media_details.update_one(
                    {"media_id": media_id},
                    {
                        "$push": {
                            "processing_logs": {
                                "timestamp": datetime.now(timezone.utc),
                                "level": "info",
                                "message": f"Original file and directory deleted after successful processing: {original_path}",
                                "worker_id": self.worker_id,
                                "file_deleted": file_deleted,
                                "directory_deleted": directory_deleted
                            }
                        },
                        "$set": {
                            "original_file_deleted": True,
                            "original_directory_deleted": directory_deleted,
                            "original_file_deleted_at": datetime.now(timezone.utc),
                            "updated_at": datetime.now(timezone.utc)
                        }
                    },
                    upsert=True
                )
            else:
                logger.warning(
                    f"Failed to delete original file for media {media_id}: {original_path}")

                # آپدیت MongoDB با خطای حذف فایل
                await self.mongo_db.media_details.update_one(
                    {"media_id": media_id},
                    {
                        "$push": {
                            "processing_logs": {
                                "timestamp": datetime.now(timezone.utc),
                                "level": "warning",
                                "message": f"Failed to delete original file after processing: {original_path}",
                                "worker_id": self.worker_id
                            }
                        },
                        "$set": {
                            "original_file_deleted": False,
                            "original_directory_deleted": False,
                            "updated_at": datetime.now(timezone.utc)
                        }
                    },
                    upsert=True
                )

        except Exception as e:
            logger.error(
                f"Error deleting original file and directory for media {media_id}: {e}")

            # آپدیت MongoDB با خطای حذف فایل
            try:
                await self.mongo_db.media_details.update_one(
                    {"media_id": media_id},
                    {
                        "$push": {
                            "processing_logs": {
                                "timestamp": datetime.now(timezone.utc),
                                "level": "error",
                                "message": f"Error deleting original file and directory: {str(e)}",
                                "worker_id": self.worker_id
                            }
                        },
                        "$set": {
                            "original_file_deleted": False,
                            "original_directory_deleted": False,
                            "updated_at": datetime.now(timezone.utc)
                        }
                    },
                    upsert=True
                )
            except Exception as mongo_error:
                logger.error(
                    f"Error updating MongoDB for original file deletion error: {mongo_error}")

    async def _process_video_thumbnail_optimization(
        self,
        media_id: int,
        original_thumbnail_path: str,
        progress_callback: Optional[callable] = None,
        is_story: bool = False,
        storage_token: Optional[str] = None
    ) -> Dict[str, Any]:
        """
        بهینه‌سازی thumbnail خودکار ویدیو

        این متد:
        1. thumbnail خودکار را دانلود می‌کند
        2. thumbnail بهینه (300x300) و feed (600x600) تولید می‌کند
        3. thumbnail قدیمی را حذف می‌کند (همه thumbnails قبلی)
        4. thumbnail و feed جدید را در دیتابیس ذخیره می‌کند

        NOTE: progress_callback معمولاً None است برای video thumbnails
              تا با progress اصلی ویدیو conflict نکند
        """
        temp_dir = None
        old_thumbnail_path = None

        try:
            # ابتدا thumbnail فعلی را از database بگیریم (برای حذف بعدی)
            old_thumbnail_path = await self._get_current_thumbnail_path(media_id)

            # ایجاد directory موقت
            temp_dir = os.path.join(
                storage_manager.temp_dir, f"media_{media_id}_thumb_opt")
            os.makedirs(temp_dir, exist_ok=True)

            # دانلود thumbnail خودکار
            logger.info(
                "📥 Loading video thumbnail for optimization")

            local_thumbnail = os.path.join(temp_dir, "video_thumbnail.jpg")

            if not storage_manager.download_file(original_thumbnail_path, local_thumbnail):
                raise Exception(
                    "Failed to download video thumbnail for optimization")

            logger.info(
                "✅ Loading completed, processing thumbnail")

            # پردازش thumbnail و feed با استفاده از image_processor
            from PIL import Image, ImageOps

            with Image.open(local_thumbnail) as img:
                # تصحیح orientation
                img = ImageOps.exif_transpose(img)

                # تبدیل به RGB اگر لازم باشد
                if img.mode != 'RGB':
                    img = img.convert('RGB')

                # تولید thumbnail بهینه (300x300)
                logger.info(
                    "🖼️ Creating optimized thumbnail (300x300)")

                thumbnail_variant = await self._create_optimized_variant(
                    img, 300, 300, temp_dir, media_id, "thumb"
                )

                # تولید feed (600x600)
                logger.info(
                    "🖼️ Creating feed image (600x600)")

                feed_variant = await self._create_optimized_variant(
                    img, 600, 600, temp_dir, media_id, "feed"
                )

            # آپلود thumbnail و feed جدید
            upload_results = await self._upload_optimized_variants(
                media_id,
                thumbnail_variant,
                feed_variant,
                is_story,
                storage_token
            )

            storage_manager.delete_file(original_thumbnail_path)

            await self._update_video_thumbnail_paths(
                media_id,
                upload_results["thumbnail_url"],
                upload_results["feed_url"],
                is_story
            )

            logger.info(
                "✅ Video thumbnail optimization completed successfully")

            return {
                "success": True,
                "thumbnail_url": upload_results["thumbnail_url"],
                "feed_url": upload_results["feed_url"]
            }

        except Exception as e:
            logger.error(
                f"❌ Error optimizing video thumbnail for media {media_id}: {e}")

            return {
                "success": False,
                "error": str(e)
            }

        finally:
            # پاکسازی فایل‌های موقت
            if temp_dir and os.path.exists(temp_dir):
                try:
                    import shutil
                    shutil.rmtree(temp_dir)
                    logger.debug(f"Cleaned up temp directory: {temp_dir}")
                except Exception as e:
                    pass  # Ignore cleanup errors

    async def _create_optimized_variant(
        self,
        original_img: Any,  # PIL Image
        target_width: int,
        target_height: int,
        temp_dir: str,
        media_id: int,
        variant_type: str
    ) -> Dict[str, Any]:
        """ایجاد variant بهینه‌شده"""
        try:
            from PIL import Image

            original_width, original_height = original_img.size
            original_aspect = original_width / original_height
            target_aspect = target_width / target_height

            # crop مربعی از مرکز (مشابه Instagram)
            if target_width == target_height:
                # مربعی - crop از مرکز
                if original_aspect > 1:
                    # تصویر افقی - crop عرض
                    crop_height = original_height
                    crop_width = original_height
                    left = (original_width - crop_width) // 2
                    top = 0
                else:
                    # تصویر عمودی - crop ارتفاع
                    crop_width = original_width
                    crop_height = original_width
                    left = 0
                    top = (original_height - crop_height) // 2

                cropped_img = original_img.crop(
                    (left, top, left + crop_width, top + crop_height))
                resized_img = cropped_img.resize(
                    (target_width, target_height), Image.Resampling.LANCZOS)
            else:
                # حفظ aspect ratio
                if original_aspect > target_aspect:
                    new_width = target_width
                    new_height = int(target_width / original_aspect)
                else:
                    new_height = target_height
                    new_width = int(target_height * original_aspect)

                resized_img = original_img.resize(
                    (new_width, new_height), Image.Resampling.LANCZOS)

            # ذخیره با فرمت بهینه
            if variant_type == "thumb":
                format_ext = "webp"
                mime_type = "image/webp"
                save_kwargs = {"optimize": True, "quality": 85, "method": 6}
            else:  # feed
                format_ext = "jpg"
                mime_type = "image/jpeg"
                save_kwargs = {"optimize": True,
                               "quality": 88, "progressive": True}

            # استفاده از encrypted media_id برای نام فایل
            filename = generate_secure_filename(
                media_id=media_id,
                variant_type=variant_type,
                width=target_width,
                height=target_height,
                format_ext=format_ext,
                is_profile=False
            )
            file_path = os.path.join(temp_dir, filename)

            resized_img.save(file_path, **save_kwargs)

            file_size = os.path.getsize(file_path)
            final_width, final_height = resized_img.size

            return {
                "type": variant_type,
                "width": final_width,
                "height": final_height,
                "format": format_ext,
                "mime_type": mime_type,
                "file_size": file_size,
                "file_path": file_path,
                "filename": filename
            }

        except Exception as e:
            logger.error(
                f"Error creating optimized variant {variant_type}: {e}")
            raise

    async def _upload_optimized_variants(
        self,
        media_id: int,
        thumbnail_variant: Dict[str, Any],
        feed_variant: Dict[str, Any],
        is_story: bool = False,
        storage_token: Optional[str] = None
    ) -> Dict[str, str]:
        """آپلود variants بهینه‌شده"""
        try:
            # تعیین prefix بر اساس نوع (story یا media)
            path_prefix = "stories" if is_story else "media"

            # آپلود thumbnail - استفاده از encrypted media_id
            thumb_object_key = generate_secure_path(
                media_id=media_id,
                variant_type="thumb",
                filename=thumbnail_variant['filename'],
                is_story=is_story,
                encrypted_id=storage_token
            )

            if not storage_manager.upload_file(
                thumbnail_variant['file_path'],
                thumb_object_key,
                thumbnail_variant['mime_type']
            ):
                raise Exception("Failed to upload optimized thumbnail")

            thumbnail_url = storage_manager.get_object_url(thumb_object_key)
            logger.info(
                "✅ Optimized thumbnail Created")

            # آپلود feed - استفاده از encrypted media_id
            feed_object_key = generate_secure_path(
                media_id=media_id,
                variant_type="feed",
                filename=feed_variant['filename'],
                is_story=is_story,
                encrypted_id=storage_token
            )

            if not storage_manager.upload_file(
                feed_variant['file_path'],
                feed_object_key,
                feed_variant['mime_type']
            ):
                raise Exception("Failed to upload feed image")

            feed_url = storage_manager.get_object_url(feed_object_key)
            logger.info(
                "✅ Feed image Created")

            return {
                "thumbnail_url": thumbnail_url,
                "feed_url": feed_url
            }

        except Exception as e:
            logger.error(
                f"Error uploading optimized variants for media {media_id}: {e}")
            raise

    async def _get_current_thumbnail_path(self, media_id: int) -> Optional[str]:
        """دریافت thumbnail path فعلی از database"""
        try:
            from sqlalchemy import text

            async with self.pg_session() as session:
                query = text("""
                    SELECT thumbnail_path
                    FROM media
                    WHERE id = :media_id
                """)

                result = await session.execute(query, {"media_id": media_id})
                row = result.first()

                if row and row[0]:
                    return row[0]
                return None

        except Exception as e:
            logger.error(
                f"Error getting current thumbnail path for media {media_id}: {e}")
            return None

    def _extract_object_key_from_url(self, url: str) -> Optional[str]:
        """استخراج object key از URL کامل"""
        try:
            # URL format: https://s3.../bucket/media/123/thumbs/file.jpg
            # Object key: media/123/thumbs/file.jpg

            if not url:
                return None
            if url.startswith("media/"):
                return url

            # Try to extract from path
            if "/media/" in url:
                parts = url.split("/media/")
                if len(parts) > 1:
                    return "media/" + parts[1]

            return None

        except Exception as e:
            logger.error(f"Error extracting object key from URL {url}: {e}")
            return None

    async def _update_video_thumbnail_paths(
        self,
        media_id: int,
        thumbnail_url: str,
        feed_url: str,
        is_story: bool = False
    ):
        """آپدیت مسیرهای thumbnail و feed در دیتابیس"""
        try:
            if is_story:
                story_update = {"updated_at": datetime.now(timezone.utc)}
                if thumbnail_url:
                    story_update["thumbnail_path"] = thumbnail_url
                if feed_url:
                    story_update["feed_path"] = feed_url
                await self.mongo_db.stories.update_one(
                    {"story_id": media_id},
                    {"$set": story_update}
                )
            else:
                from sqlalchemy import text
                async with self.pg_session() as session:
                    update_query = text("""
                        UPDATE media 
                        SET thumbnail_path = :thumbnail_path,
                            feed_path = :feed_path
                        WHERE id = :media_id
                    """)

                    await session.execute(update_query, {
                        "thumbnail_path": thumbnail_url,
                        "feed_path": feed_url,
                        "media_id": media_id
                    })
                    await session.commit()

        except Exception as e:
            logger.error(
                f"Error updating video thumbnail paths for media {media_id}: {e}")
            raise

    async def _handle_failure(self, job_data: Dict[str, Any], error_message: str):
        """پردازش خطا"""
        media_id = job_data.get("media_id")
        is_video_thumbnail_optimization = job_data.get(
            "media_type") == "video_thumbnail_optimization"

        # برای video thumbnail optimization، فقط log می‌کنیم
        if is_video_thumbnail_optimization:
            logger.error(
                f"❌ Video thumbnail optimization failed for media {media_id}: {error_message}")
            # اینجا می‌توانیم retry logic اضافه کنیم در آینده
            return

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
                                "message": f"Image processing failed: {error_message}",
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
                        WHERE media_id = :media_id AND job_type = 'image_processing'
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
            logger.debug(
                f"Stats reported: processed={self.stats['processed']}, failed={self.stats['failed']}, current={self.stats['current_jobs']}")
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
worker = ImageWorker()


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
        logger.info("Worker stopped by user")
    except Exception as e:
        logger.error(f"Fatal error: {e}")
        sys.exit(1)
    finally:
        await worker.shutdown()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        logger.info("Worker startup interrupted")
    except Exception as e:
        logger.error(f"Failed to start image worker: {e}")
        sys.exit(1)
