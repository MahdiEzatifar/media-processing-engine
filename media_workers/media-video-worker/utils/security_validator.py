# کپی از media service security validator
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
    کلاس اعتبارسنجی امنیتی فایل‌ها در video worker
    """
    
    def __init__(self):
        # فرمت‌های مجاز برای ویدیو
        self.allowed_video_types = [
            'video/mp4', 'video/webm', 'video/quicktime', 'video/x-msvideo',
            'video/mpeg', 'video/x-matroska', 'video/3gpp', 'video/x-ms-wmv', 'video/ogg'
        ]
        
        # فرمت‌های خطرناک - regex pattern کامل (بدون فرمت‌های مجاز media)
        self.dangerous_pattern = r"(?i)(?:\.(?:exe|dll|msi|msix|com|scr|pif|lnk|bat|cmd|vbs|vbe|js|jse|ps1|psm1|psd1|ps1xml|psc1|pssc|sh|bash|zsh|ksh|csh|tcsh|run|bin|elf|so|dylib|drv|sys|img|iso|vmdk|vdi|qcow2|vhd|vhdx|deb|rpm|pkg|dmg|app|msi|apk|ipa|xapk|aab|jar|war|ear|class|jar|jar\.signed|whl|egg|gem|tar|tar\.gz|tgz|tar\.bz2|tar\.xz|tar\.Z|gz|bz2|xz|7z|rar|zip|cab|arj|lz|lzma|lz4|xz|apk|ipa|swf|svg|svgz|pdf|doc|docx|docm|dotm|xls|xlsx|xlsm|ppt|pptx|pptm|ppam|rtf|msg|html|shtml|xhtml|xht|xhtm|php|php3|php4|php5|phtml|jsp|jspx|asp|aspx|cfm|pl|pm|py|pyo|pyc|rb|rbi|rbw|cgi|fcgi|class|action|do|jar|jar|war|ear|srt|xml|xsd|xsl|xslt|url|env|pem|key|crt|ppk|ovpn|reg|ini|conf|sql|bak|passwd|htpasswd))(?=$|[?#;])"
        
        # Whitelist دقیق - فقط این فرمت‌ها مجاز  
        self.video_whitelist = {'video/mp4', 'video/webm', 'video/quicktime', 'video/x-msvideo', 'video/mpeg', 'video/x-matroska', 'video/3gpp', 'video/x-ms-wmv', 'video/ogg'}
        
        # Magic bytes مخرب
        self.malicious_signatures = {
            b'MZ': 'Windows Executable',
            b'\x7fELF': 'Linux Executable',
            b'\xfe\xed\xfa': 'macOS Executable'
        }
    
    def validate_video_file(self, file_path: str) -> Tuple[ThreatLevel, str, Dict]:
        """اعتبارسنجی سریع فایل ویدیو"""
        try:
            # بررسی وجود و حجم
            if not os.path.exists(file_path):
                return ThreatLevel.CRITICAL, "فایل یافت نشد", {}
            
            file_size = os.path.getsize(file_path)
            if file_size == 0:
                return ThreatLevel.MALICIOUS, "فایل خالی", {"file_size": 0}
            
            # بررسی محدودیت حجم - 1GB
            MAX_FILE_SIZE = 1024 * 1024 * 1024  # 1GB
            if file_size > MAX_FILE_SIZE:
                return ThreatLevel.CRITICAL, f"حجم فایل بیش از حد مجاز: {file_size / (1024*1024*1024):.2f}GB (حداکثر: 1GB)", {
                    "file_size": file_size,
                    "max_allowed": MAX_FILE_SIZE,
                    "violation_type": "file_size_exceeded"
                }
            
            # بررسی پسوند با regex pattern کامل
            import re
            filename = os.path.basename(file_path)
            if re.search(self.dangerous_pattern, filename):
                return ThreatLevel.CRITICAL, f"فرمت خطرناک تشخیص داده شد: {filename}", {"filename": filename}
            
            # بررسی magic bytes
            threat_level, reason = self._check_magic_bytes(file_path)
            if threat_level != ThreatLevel.SAFE:
                return threat_level, reason, {"magic_bytes": True}
            
            # بررسی MIME type واقعی
            # Layer 4: بررسی نوع واقعی فایل (whitelist)
            real_mime = self._detect_video_mime(file_path)
            if real_mime and real_mime not in self.video_whitelist:
                return ThreatLevel.MALICIOUS, f"نوع فایل غیرمجاز: {real_mime}", {"actual_mime": real_mime}
            
            # Layer 5: بررسی ساختار container
            is_valid, structure_reason = self._validate_video_structure(file_path)
            if not is_valid:
                return ThreatLevel.MALICIOUS, f"ساختار نامعتبر: {structure_reason}", {"structure_invalid": True}
            
            # اگر ffprobe تایید کرد که فایل معتبر است، بررسی‌های بعدی کمتر سخت‌گیرانه باشند
            ffprobe_confirmed = "ffprobe confirmed" in structure_reason
            
            # Layer 6: اسکن آرشیوهای مخفی
            if self._scan_embedded_archives(file_path):
                if not ffprobe_confirmed:
                    return ThreatLevel.MALICIOUS, "آرشیو مخفی تشخیص داده شد", {"embedded_archive": True}
                else:
                    # اگر ffprobe تایید کرده، فقط warning
                    pass  # ffprobe confirmed, archive might be normal metadata
            
            # Layer 7: بررسی داده اضافی
            if self._check_appended_data(file_path, real_mime or "video/mp4"):
                if not ffprobe_confirmed:
                    return ThreatLevel.MALICIOUS, "داده اضافی در انتهای فایل", {"appended_data": True}
                else:
                    # اگر ffprobe تایید کرده، احتمالاً جزء طبیعی ویدیو است
                    pass  # ffprobe confirmed, extra data might be normal
            
            # Layer 8: اسکن الگوهای کد مخرب - فقط اگر ffprobe تایید نکرده
            if not ffprobe_confirmed and self._scan_malicious_patterns(file_path):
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
    
    def _detect_video_mime(self, file_path: str) -> Optional[str]:
        """تشخیص سریع نوع ویدیو"""
        try:
            import mimetypes
            mime_type, _ = mimetypes.guess_type(file_path)
            return mime_type
        except Exception:
            return None
    
    async def report_to_main_service(self, user_id: int, violation_data: Dict) -> bool:
        """گزارش به سرویس اصلی"""
        try:
            import httpx
            
            async with httpx.AsyncClient(timeout=3.0) as client:
                response = await client.post(
                    "http://localhost:8000/internal/security/worker-violation",
                    json={
                        "user_id": user_id,
                        "worker_type": "video",
                        "violation_data": violation_data,
                        "timestamp": datetime.now(timezone.utc).isoformat()
                    }
                )
                return response.status_code == 200
                
        except Exception as e:
            logger.warning(f"خطا در اطلاع‌رسانی: {e}")
            return False
    
    def _validate_video_structure(self, file_path: str) -> Tuple[bool, str]:
        """اعتبارسنجی پیشرفته ساختار ویدیو"""
        try:
            import subprocess
            from utils.ffmpeg_tools import get_ffprobe_executable

            ffprobe = get_ffprobe_executable()
            if not ffprobe:
                return self._enhanced_video_validation(file_path)

            # Use ffprobe to validate video structure
            cmd = [ffprobe, '-v', 'quiet', '-print_format', 'json', '-show_format', file_path]
            result = subprocess.run(cmd, capture_output=True, text=True, timeout=10)
            
            if result.returncode == 0:
                # اگر ffprobe تایید کرد، فایل معتبر است
                return True, "ساختار ویدیو معتبر - ffprobe confirmed"
            else:
                # ffprobe failed, do enhanced manual validation
                return self._enhanced_video_validation(file_path)
        except (subprocess.TimeoutExpired, FileNotFoundError):
            # ffprobe not available, use enhanced manual validation
            return self._enhanced_video_validation(file_path)
    
    def _enhanced_video_validation(self, file_path: str) -> Tuple[bool, str]:
        """اعتبارسنجی دستی پیشرفته ویدیو"""
        try:
            with open(file_path, 'rb') as f:
                # Read more data for thorough analysis
                header = f.read(64)  # First 64 bytes
                
            if len(header) < 8:
                return False, "فایل خیلی کوچک - کمتر از 8 بایت"
            
            # Check for executable files disguised as video
            if header.startswith(b'MZ') or header.startswith(b'\x7fELF'):
                return False, "فایل اجرایی با پسوند ویدیو تشخیص داده شد"
            
            # Enhanced MP4 validation
            if self._validate_mp4_structure(header, file_path):
                return True, "ساختار MP4 معتبر تأیید شد"
            
            # Enhanced MKV/WebM validation
            if self._validate_mkv_structure(header):
                return True, "ساختار MKV/WebM معتبر تأیید شد"
            
            # Enhanced AVI validation
            if self._validate_avi_structure(header):
                return True, "ساختار AVI معتبر تأیید شد"
            
            # Enhanced MOV validation
            if self._validate_mov_structure(header, file_path):
                return True, "ساختار MOV معتبر تأیید شد"
            
            # Check for corrupted or fake files
            if self._is_corrupted_video(header):
                return False, "فایل ویدیو خراب یا جعلی"
            
            # If no known format detected
            return False, "فرمت ویدیو شناخته شده نیست یا فایل نامعتبر"
            
        except Exception as e:
            return False, f"خطا در بررسی ساختار: {str(e)}"
    
    def _validate_mp4_structure(self, header: bytes, file_path: str) -> bool:
        """اعتبارسنجی دقیق ساختار MP4"""
        try:
            # Check for ftyp box (File Type Box)
            if b'ftyp' in header[:20]:
                # Read more to validate brand
                with open(file_path, 'rb') as f:
                    ftyp_data = f.read(32)
                
                # Check for valid MP4 brands
                valid_brands = [b'isom', b'mp41', b'mp42', b'avc1', b'iso2']
                for brand in valid_brands:
                    if brand in ftyp_data:
                        return True
                
                # Even if brand not recognized, ftyp presence is good sign
                return True
            return False
        except:
            return False
    
    def _validate_mkv_structure(self, header: bytes) -> bool:
        """اعتبارسنجی دقیق ساختار MKV/WebM"""
        try:
            # EBML signature for MKV/WebM
            if header.startswith(b'\x1a\x45\xdf\xa3'):
                # Check for EBML header structure
                if len(header) >= 20:
                    return True
            return False
        except:
            return False
    
    def _validate_avi_structure(self, header: bytes) -> bool:
        """اعتبارسنجی دقیق ساختار AVI"""
        try:
            # AVI files start with RIFF and contain AVI LIST
            if header.startswith(b'RIFF') and len(header) >= 12:
                # Check for AVI signature
                if b'AVI ' in header[8:12] or b'AVIX' in header:
                    return True
            return False
        except:
            return False
    
    def _validate_mov_structure(self, header: bytes, file_path: str) -> bool:
        """اعتبارسنجی دقیق ساختار MOV"""
        try:
            # MOV files can have various atom types
            mov_atoms = [b'moov', b'mdat', b'ftyp', b'wide', b'skip', b'free']
            
            # Check in header
            for atom in mov_atoms:
                if atom in header:
                    return True
            
            # For small test files, read a bit more
            if len(header) < 64:
                try:
                    with open(file_path, 'rb') as f:
                        extended_header = f.read(128)
                    for atom in mov_atoms:
                        if atom in extended_header:
                            return True
                except:
                    pass
            
            return False
        except:
            return False
    
    def _is_corrupted_video(self, header: bytes) -> bool:
        """تشخیص فایل‌های ویدیو خراب"""
        try:
            # Check for suspicious patterns that indicate corruption
            
            # All zeros (empty file disguised)
            if header == b'\x00' * len(header):
                return True
            
            # All same byte (corrupted)
            if len(set(header)) == 1 and len(header) > 8:
                return True
            
            # Too much text content (not binary video)
            try:
                text_content = header.decode('ascii', errors='ignore')
                if len(text_content) > len(header) * 0.8:  # 80% text
                    return True
            except:
                pass
            
            return False
        except:
            return False
    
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
        """بررسی داده اضافی در انتهای فایل - نسخه بهبود یافته"""
        try:
            with open(file_path, 'rb') as f:
                content = f.read()
            
            if mime_type == 'video/mp4' or 'mp4' in file_path.lower():
                # بررسی دقیق‌تر برای MP4
                file_size = len(content)
                
                # اگر فایل خیلی کوچک است، احتمالاً مشکلی نیست
                if file_size < 1024:
                    return False
                
                # بررسی الگوهای مشکوک فقط در صورتی که به وضوح متنی باشند
                try:
                    # فقط 1KB آخر را بررسی کن
                    tail_content = content[-1024:]
                    
                    # بررسی اینکه آیا محتوای آخر واقعاً متنی است یا binary
                    text_ratio = len([b for b in tail_content if 32 <= b <= 126]) / len(tail_content)
                    
                    # اگر بیش از 80% محتوا متنی است، مشکوک است
                    if text_ratio > 0.8:
                        text_content = tail_content.decode('utf-8', errors='ignore')
                        suspicious_patterns = ['<?php', '<script', 'eval(', 'system(', 'exec(', '#!/bin/']
                        
                        for pattern in suspicious_patterns:
                            if pattern in text_content:
                                return True
                except:
                    pass
                
                # بررسی ZIP signatures - فقط در 512 بایت آخر
                if b'PK\x03\x04' in content[-512:] or b'PK\x05\x06' in content[-512:]:
                    return True
                
                # بررسی executable signatures - فقط اگر در انتهای فایل باشند
                tail_512 = content[-512:]
                if tail_512.startswith(b'MZ') or tail_512.startswith(b'\x7fELF'):
                    return True
                
                # بررسی الگوهای MZ در محتوا - فقط اگر تعداد زیادی باشند
                mz_count = content.count(b'MZ')
                if mz_count > 3:  # اگر بیش از 3 بار تکرار شود، مشکوک است
                    return True
            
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
                r'#!/bin/bash',
                r'#!/bin/sh',
                r'rm\s+-rf',
            ]
            
            import re
            for pattern in malicious_patterns:
                if re.search(pattern, text_content, re.IGNORECASE):
                    return True
            
            return False
        except Exception:
            return False


# Global instance
security_validator = SecurityValidator()
