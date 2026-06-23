"""
Error handling for video worker
All error messages are in Persian and user-friendly
"""

import logging
from typing import Optional, Dict, Any
from datetime import datetime, timezone

logger = logging.getLogger(__name__)

class VideoWorkerErrorCodes:
    # Processing errors
    PROCESSING_FAILED = "PROCESSING_FAILED"
    INVALID_VIDEO_FORMAT = "INVALID_VIDEO_FORMAT"
    VIDEO_CORRUPTED = "VIDEO_CORRUPTED"
    PROCESSING_TIMEOUT = "PROCESSING_TIMEOUT"
    ENCODING_FAILED = "ENCODING_FAILED"
    
    # Security errors
    MALICIOUS_FILE = "MALICIOUS_FILE"
    SECURITY_VIOLATION = "SECURITY_VIOLATION"
    
    # System errors
    GPU_ERROR = "GPU_ERROR"
    MEMORY_ERROR = "MEMORY_ERROR"
    STORAGE_ERROR = "STORAGE_ERROR"
    WORKER_OVERLOAD = "WORKER_OVERLOAD"
    FFMPEG_ERROR = "FFMPEG_ERROR"

VIDEO_WORKER_ERROR_MESSAGES = {
    VideoWorkerErrorCodes.PROCESSING_FAILED: "پردازش ویدیو ناموفق بود",
    VideoWorkerErrorCodes.INVALID_VIDEO_FORMAT: "فرمت ویدیو نامعتبر است",
    VideoWorkerErrorCodes.VIDEO_CORRUPTED: "ویدیو آسیب دیده است",
    VideoWorkerErrorCodes.PROCESSING_TIMEOUT: "زمان پردازش به پایان رسید",
    VideoWorkerErrorCodes.ENCODING_FAILED: "کدگذاری ویدیو ناموفق بود",
    VideoWorkerErrorCodes.MALICIOUS_FILE: "فایل مشکوک شناسایی شد",
    VideoWorkerErrorCodes.SECURITY_VIOLATION: "تخلف امنیتی شناسایی شد",
    VideoWorkerErrorCodes.GPU_ERROR: "خطا در پردازشگر گرافیکی",
    VideoWorkerErrorCodes.MEMORY_ERROR: "کمبود حافظه سیستم",
    VideoWorkerErrorCodes.STORAGE_ERROR: "خطا در ذخیره‌سازی",
    VideoWorkerErrorCodes.WORKER_OVERLOAD: "سیستم پردازش مشغول است",
    VideoWorkerErrorCodes.FFMPEG_ERROR: "خطا در پردازش ویدیو",
}

def get_error_message(error_code: str, custom_message: Optional[str] = None) -> str:
    """Get Persian error message for error code"""
    return custom_message or VIDEO_WORKER_ERROR_MESSAGES.get(error_code, "خطای نامشخص در پردازش")

def log_critical_error(error_code: str, details: Dict[str, Any], media_id: Optional[int] = None):
    """Log only critical errors"""
    if error_code in [VideoWorkerErrorCodes.MALICIOUS_FILE, VideoWorkerErrorCodes.SECURITY_VIOLATION]:
        logger.critical(f"SECURITY: {error_code} - media_id={media_id}, details={details}")
    elif error_code in [VideoWorkerErrorCodes.PROCESSING_FAILED, VideoWorkerErrorCodes.FFMPEG_ERROR]:
        logger.error(f"PROCESSING: {error_code} - media_id={media_id}, details={details}")
