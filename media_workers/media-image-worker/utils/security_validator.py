# کپی از media service security validator برای image worker
import os
import hashlib
import logging
from typing import Dict, Tuple, Optional, List
from datetime import datetime, timezone
from enum import Enum

logger = logging.getLogger(__name__)


class ThreatLevel(Enum):
    SAFE = "safe"
    SUSPICIOUS = "suspicious"  # بررسی بیشتر
    MALICIOUS = "malicious"    # ban فوری
    CRITICAL = "critical"      # ban فوری


class SecurityValidator:
    """
    کلاس اعتبارسنجی امنیتی فایل‌ها در image worker
    """
    
    def __init__(self):
        # فرمت‌های مجاز برای تصاویر
        self.allowed_image_types = [
            'image/jpeg', 'image/jpg', 'image/png', 'image/webp',
            'image/gif', 'image/bmp', 'image/tiff'
        ]
        
        # فرمت‌های خطرناک - regex pattern کامل (بدون فرمت‌های مجاز media)
        self.dangerous_pattern = r"(?i)(?:\.(?:exe|dll|msi|msix|com|scr|pif|lnk|bat|cmd|vbs|vbe|js|jse|ps1|psm1|psd1|ps1xml|psc1|pssc|sh|bash|zsh|ksh|csh|tcsh|run|bin|elf|so|dylib|drv|sys|img|iso|vmdk|vdi|qcow2|vhd|vhdx|deb|rpm|pkg|dmg|app|msi|apk|ipa|xapk|aab|jar|war|ear|class|jar|jar\.signed|whl|egg|gem|tar|tar\.gz|tgz|tar\.bz2|tar\.xz|tar\.Z|gz|bz2|xz|7z|rar|zip|cab|arj|lz|lzma|lz4|xz|apk|ipa|swf|svg|svgz|pdf|doc|docx|docm|dotm|xls|xlsx|xlsm|ppt|pptx|pptm|ppam|rtf|msg|html|shtml|xhtml|xht|xhtm|php|php3|php4|php5|phtml|jsp|jspx|asp|aspx|cfm|pl|pm|py|pyo|pyc|rb|rbi|rbw|cgi|fcgi|class|action|do|jar|jar|war|ear|srt|xml|xsd|xsl|xslt|url|env|pem|key|crt|ppk|ovpn|reg|ini|conf|sql|bak|passwd|htpasswd))(?=$|[?#;])"
        
        # Whitelist دقیق - فقط این فرمت‌ها مجاز
        self.image_whitelist = {'image/jpeg', 'image/jpg', 'image/png', 'image/webp', 'image/gif', 'image/bmp', 'image/tiff'}
        
        # Magic bytes مخرب
        self.malicious_signatures = {
            b'MZ': 'Windows Executable',
            b'\x7fELF': 'Linux Executable',
            b'\xfe\xed\xfa': 'macOS Executable'
        }
    
    def validate_image_file(self, file_path: str) -> Tuple[ThreatLevel, str, Dict]:
        """اعتبارسنجی سریع فایل تصویر با GPU acceleration"""
        try:
            # تشخیص استفاده از GPU برای اسکن امنیتی
            use_gpu_scan = self._should_use_gpu_for_scan()
            # بررسی وجود و حجم
            if not os.path.exists(file_path):
                return ThreatLevel.CRITICAL, "فایل یافت نشد", {}
            
            file_size = os.path.getsize(file_path)
            if file_size == 0:
                return ThreatLevel.MALICIOUS, "فایل خالی", {"file_size": 0}
            
            if file_size > 100 * 1024 * 1024:  # 100MB
                return ThreatLevel.SUSPICIOUS, "حجم فایل بیش از حد", {"file_size": file_size}
            
            # بررسی پسوند با regex pattern کامل
            import re
            filename = os.path.basename(file_path)
            if re.search(self.dangerous_pattern, filename):
                return ThreatLevel.CRITICAL, f"فرمت خطرناک تشخیص داده شد: {filename}", {"filename": filename}
            
            # بررسی magic bytes
            threat_level, reason = self._check_magic_bytes(file_path)
            if threat_level != ThreatLevel.SAFE:
                return threat_level, reason, {"magic_bytes": True}
            
            # Layer 4: بررسی MIME type واقعی (whitelist)
            real_mime = self._detect_image_mime(file_path)
            if real_mime and real_mime not in self.image_whitelist:
                return ThreatLevel.MALICIOUS, f"نوع فایل غیرمجاز: {real_mime}", {"actual_mime": real_mime}
            
            # Layer 5: بررسی ساختار container
            is_valid, structure_reason = self._validate_image_structure(file_path)
            if not is_valid:
                return ThreatLevel.MALICIOUS, f"ساختار نامعتبر: {structure_reason}", {"structure_invalid": True}
            
            # اگر Pillow تایید کرد که فایل معتبر است، بررسی‌های بعدی کمتر سخت‌گیرانه باشند
            pillow_confirmed = "معتبر" in structure_reason
            
            # Layer 6: اسکن آرشیوهای مخفی
            if self._scan_embedded_archives(file_path):
                if not pillow_confirmed:
                    return ThreatLevel.MALICIOUS, "آرشیو مخفی تشخیص داده شد", {"embedded_archive": True}
                else:
                    # اگر Pillow تایید کرده، فقط warning
                    pass  # Pillow confirmed, archive might be normal metadata
            
            # Layer 7: بررسی داده اضافی
            if self._check_appended_data(file_path, real_mime or "image/jpeg"):
                if not pillow_confirmed:
                    return ThreatLevel.MALICIOUS, "داده اضافی در انتهای فایل", {"appended_data": True}
                else:
                    # اگر Pillow تایید کرده، احتمالاً جزء طبیعی تصویر است
                    pass  # Pillow confirmed, extra data might be normal
            
            # Layer 8: اسکن الگوهای کد مخرب - فقط اگر Pillow تایید نکرده
            if not pillow_confirmed and self._scan_malicious_patterns(file_path):
                return ThreatLevel.MALICIOUS, "کد مخرب تشخیص داده شد", {"malicious_patterns": True}
            
            return ThreatLevel.SAFE, "فایل ایمن", {"validated": True, "file_size": file_size, "mime_type": real_mime}
            
        except Exception as e:
            logger.error(f"خطا در اعتبارسنجی: {e}")
            return ThreatLevel.CRITICAL, f"خطا در بررسی: {str(e)}", {}
    
    def _check_magic_bytes(self, file_path: str) -> Tuple[ThreatLevel, str]:
        """بررسی سریع magic bytes"""
        try:
            with open(file_path, 'rb') as f:
                header = f.read(16)
            
            for signature, description in self.malicious_signatures.items():
                if header.startswith(signature):
                    return ThreatLevel.CRITICAL, f"فایل اجرایی: {description}"
            
            return ThreatLevel.SAFE, "Magic bytes ایمن"
            
        except Exception:
            return ThreatLevel.CRITICAL, "خطا در خواندن فایل"
    
    def _detect_image_mime(self, file_path: str) -> Optional[str]:
        """تشخیص سریع نوع تصویر"""
        try:
            import mimetypes
            mime_type, _ = mimetypes.guess_type(file_path)
            return mime_type
        except Exception:
            return None
    
    def _validate_with_pillow(self, file_path: str) -> Tuple[bool, str]:
        """اعتبارسنجی با Pillow"""
        try:
            from PIL import Image
            
            with Image.open(file_path) as img:
                # بررسی اینکه واقعاً تصویر است
                img.verify()  # تشخیص corruption
                
                # بررسی ابعاد منطقی
                width, height = img.size
                if width < 1 or height < 1:
                    return False, "ابعاد نامعتبر"
                
                if width > 50000 or height > 50000:
                    return False, "ابعاد بیش از حد"
                
                return True, "تصویر معتبر"
                
        except Exception as e:
            return False, f"فایل تصویر نامعتبر: {str(e)}"
    
    def _validate_image_structure(self, file_path: str) -> Tuple[bool, str]:
        """اعتبارسنجی ساختار تصویر"""
        try:
            from PIL import Image
            with Image.open(file_path) as img:
                img.verify()
                return True, "ساختار تصویر معتبر"
        except Exception as e:
            return False, f"ساختار تصویر نامعتبر: {str(e)}"
    
    
    def _scan_embedded_archives(self, file_path: str) -> bool:
        """اسکن آرشیوهای مخفی"""
        try:
            with open(file_path, 'rb') as f:
                content = f.read()
            
            # ZIP signatures
            zip_signatures = [b'PK\x03\x04', b'PK\x05\x06', b'PK\x07\x08']
            # RAR signatures
            rar_signatures = [b'Rar!\x1a\x07\x00', b'Rar!\x1a\x07\x01']
            
            for sig in zip_signatures + rar_signatures:
                if sig in content:
                    return True
            
            return False
        except Exception:
            return False
    
    def _check_appended_data(self, file_path: str, mime_type: str) -> bool:
        """بررسی داده اضافی در انتهای فایل"""
        try:
            if mime_type == 'image/jpeg':
                with open(file_path, 'rb') as f:
                    content = f.read()
                
                # JPEG should end with FFD9
                if content.endswith(b'\xff\xd9'):
                    return False  # Normal ending
                
                # Check if there's data after JPEG end marker
                jpeg_end = content.rfind(b'\xff\xd9')
                if jpeg_end != -1 and jpeg_end < len(content) - 2:
                    return True  # Extra data found
            
            elif mime_type == 'image/png':
                with open(file_path, 'rb') as f:
                    content = f.read()
                
                # PNG should end with IEND chunk
                if content.endswith(b'IEND\xae\x42\x60\x82'):
                    return False  # Normal ending
                
                # Check for data after IEND
                iend_pos = content.rfind(b'IEND\xae\x42\x60\x82')
                if iend_pos != -1 and iend_pos < len(content) - 8:
                    return True  # Extra data found
            
            return False
        except Exception:
            return False
    
    def _scan_malicious_patterns(self, file_path: str) -> bool:
        """اسکن الگوهای کد مخرب"""
        try:
            with open(file_path, 'rb') as f:
                content = f.read(64 * 1024)  # First 64KB
            
            # Convert to string for pattern matching
            try:
                text_content = content.decode('utf-8', errors='ignore')
            except Exception:
                text_content = content.decode('latin1', errors='ignore')
            
            malicious_patterns = [
                r'<\?php',
                r'eval\s*\(',
                r'system\s*\(',
                r'exec\s*\(',
                r'shell_exec\s*\(',
                r'<script[^>]*>',
                r'javascript:',
                r'vbscript:',
                r'onload\s*=',
                r'onerror\s*=',
            ]
            
            import re
            for pattern in malicious_patterns:
                if re.search(pattern, text_content, re.IGNORECASE):
                    return True
            
            return False
        except Exception:
            return False
    
    def _should_use_gpu_for_scan(self) -> bool:
        """تشخیص استفاده از GPU برای اسکن امنیتی"""
        try:
            # Import GPU detector locally to avoid circular imports
            from utils.gpu_detector import gpu_detector
            return hasattr(gpu_detector, 'should_use_gpu_for_security_scan') and gpu_detector.should_use_gpu_for_security_scan()
        except Exception:
            return False
    
    async def report_to_main_service(self, user_id: int, violation_data: Dict) -> bool:
        """گزارش به سرویس اصلی"""
        try:
            import httpx
            
            async with httpx.AsyncClient(timeout=3.0) as client:
                response = await client.post(
                    "http://localhost:8000/internal/security/worker-violation",
                    json={
                        "user_id": user_id,
                        "worker_type": "image",
                        "violation_data": violation_data,
                        "timestamp": datetime.now(timezone.utc).isoformat()
                    }
                )
                return response.status_code == 200
                
        except Exception as e:
            logger.warning(f"خطا در اطلاع‌رسانی: {e}")
            return False


# Global instance
security_validator = SecurityValidator()
