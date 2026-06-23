"""
Error handling for image worker
All error messages are in Persian and user-friendly
"""

import logging
from typing import Optional, Dict, Any
from datetime import datetime, timezone

logger = logging.getLogger(__name__)

class ImageWorkerErrorCodes:
    # Processing errors
    PROCESSING_FAILED = "PROCESSING_FAILED"
    INVALID_IMAGE_FORMAT = "INVALID_IMAGE_FORMAT"
    IMAGE_CORRUPTED = "IMAGE_CORRUPTED"
    PROCESSING_TIMEOUT = "PROCESSING_TIMEOUT"
    
    # Security errors
    MALICIOUS_FILE = "MALICIOUS_FILE"
    SECURITY_VIOLATION = "SECURITY_VIOLATION"
    
    # System errors
    GPU_ERROR = "GPU_ERROR"
    MEMORY_ERROR = "MEMORY_ERROR"
    STORAGE_ERROR = "STORAGE_ERROR"
    WORKER_OVERLOAD = "WORKER_OVERLOAD"

IMAGE_WORKER_ERROR_MESSAGES = {
    ImageWorkerErrorCodes.PROCESSING_FAILED: "پردازش تصویر ناموفق بود",
    ImageWorkerErrorCodes.INVALID_IMAGE_FORMAT: "فرمت تصویر نامعتبر است",
    ImageWorkerErrorCodes.IMAGE_CORRUPTED: "تصویر آسیب دیده است",
    ImageWorkerErrorCodes.PROCESSING_TIMEOUT: "زمان پردازش به پایان رسید",
    ImageWorkerErrorCodes.MALICIOUS_FILE: "فایل مشکوک شناسایی شد",
    ImageWorkerErrorCodes.SECURITY_VIOLATION: "تخلف امنیتی شناسایی شد",
    ImageWorkerErrorCodes.GPU_ERROR: "خطا در پردازشگر گرافیکی",
    ImageWorkerErrorCodes.MEMORY_ERROR: "کمبود حافظه سیستم",
    ImageWorkerErrorCodes.STORAGE_ERROR: "خطا در ذخیره‌سازی",
    ImageWorkerErrorCodes.WORKER_OVERLOAD: "سیستم پردازش مشغول است",
}

def get_error_message(error_code: str, custom_message: Optional[str] = None) -> str:
    """Get Persian error message for error code"""
    return custom_message or IMAGE_WORKER_ERROR_MESSAGES.get(error_code, "خطای نامشخص در پردازش")

def log_critical_error(error_code: str, details: Dict[str, Any], media_id: Optional[int] = None):
    """Log only critical errors"""
    if error_code in [ImageWorkerErrorCodes.MALICIOUS_FILE, ImageWorkerErrorCodes.SECURITY_VIOLATION]:
        logger.critical(f"SECURITY: {error_code} - media_id={media_id}, details={details}")
    elif error_code in [ImageWorkerErrorCodes.PROCESSING_FAILED, ImageWorkerErrorCodes.GPU_ERROR]:
        logger.error(f"PROCESSING: {error_code} - media_id={media_id}, details={details}")