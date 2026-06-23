import subprocess
import logging
import os
from typing import Dict, Optional, List
import platform

from utils.ffmpeg_tools import get_ffmpeg_executable

logger = logging.getLogger(__name__)


class GPUDetector:
    """
    کلاس تشخیص و مدیریت GPU برای پردازش ویدیو
    """
    
    def __init__(self):
        self.gpu_available = False
        self.gpu_info = {}
        self.cuda_available = False
        self.nvenc_available = False
        self.force_cpu_only = os.getenv("FORCE_CPU_ONLY", "false").lower() == "true"
        self.ffmpeg = get_ffmpeg_executable()
        
        if not self.force_cpu_only:
            self._detect_gpu()
    
    def _detect_gpu(self):
        """تشخیص GPU و قابلیت‌های آن"""
        try:
            # بررسی NVIDIA GPU
            self._check_nvidia_gpu()
            
            # بررسی AMD GPU (در آینده)
            # self._check_amd_gpu()
            
            # بررسی Intel GPU (در آینده)
            # self._check_intel_gpu()
            
        except Exception as e:
            logger.warning(f"GPU detection failed: {e}")
            self.gpu_available = False
    
    def _check_nvidia_gpu(self):
        """بررسی NVIDIA GPU و CUDA"""
        try:
            # بررسی nvidia-smi
            result = subprocess.run(
                ["nvidia-smi", "--query-gpu=name,memory.total,driver_version", "--format=csv,noheader,nounits"],
                capture_output=True,
                text=True,
                timeout=10
            )
            
            if result.returncode == 0 and result.stdout.strip():
                gpu_lines = result.stdout.strip().split('\n')
                self.gpu_info['nvidia_gpus'] = []
                
                for line in gpu_lines:
                    parts = line.split(', ')
                    if len(parts) >= 3:
                        self.gpu_info['nvidia_gpus'].append({
                            'name': parts[0].strip(),
                            'memory_mb': int(parts[1].strip()),
                            'driver_version': parts[2].strip()
                        })
                
                self.gpu_available = True
                
                # بررسی CUDA
                self._check_cuda()
                
                # بررسی NVENC
                self._check_nvenc()
                
        except (subprocess.TimeoutExpired, subprocess.CalledProcessError, FileNotFoundError):
            pass  # GPU not available
    
    def _check_cuda(self):
        """بررسی CUDA"""
        try:
            result = subprocess.run(
                ["nvcc", "--version"],
                capture_output=True,
                text=True,
                timeout=5
            )
            
            if result.returncode == 0:
                self.cuda_available = True
                # استخراج ورژن CUDA
                for line in result.stdout.split('\n'):
                    if 'release' in line.lower():
                        self.gpu_info['cuda_version'] = line.strip()
                        break
            
        except (subprocess.TimeoutExpired, subprocess.CalledProcessError, FileNotFoundError):
            pass  # CUDA not available
    
    def _check_nvenc(self):
        """بررسی NVENC encoder"""
        try:
            ffmpeg = self.ffmpeg
            if not ffmpeg:
                return  # FFmpeg not available

            # بررسی ffmpeg با NVENC
            result = subprocess.run(
                [ffmpeg, "-hide_banner", "-encoders"],
                capture_output=True,
                text=True,
                timeout=10
            )
            
            if result.returncode == 0:
                output = result.stdout.lower()
                if 'h264_nvenc' in output or 'hevc_nvenc' in output:
                    # تست واقعی NVENC با فایل کوچک
                    if self._test_nvenc_functionality():
                        self.nvenc_available = True
                        
                        # لیست encoders موجود
                        encoders = []
                        if 'h264_nvenc' in output:
                            encoders.append('h264_nvenc')
                        if 'hevc_nvenc' in output:
                            encoders.append('hevc_nvenc')
                        
                        self.gpu_info['nvenc_encoders'] = encoders
                    else:
                        self.nvenc_available = False
            
        except (subprocess.TimeoutExpired, subprocess.CalledProcessError, FileNotFoundError):
            pass  # NVENC not available
    
    def _test_nvenc_functionality(self) -> bool:
        """تست عملکرد واقعی NVENC"""
        try:
            ffmpeg = self.ffmpeg
            if not ffmpeg:
                return False

            # ایجاد یک فایل تست کوچک
            import tempfile
            with tempfile.NamedTemporaryFile(suffix='.mp4', delete=False) as temp_input:
                # ایجاد یک ویدیو 1 ثانیه‌ای
                cmd = [
                    ffmpeg, "-y", "-f", "lavfi", "-i", "testsrc=duration=1:size=320x240:rate=1",
                    "-c:v", "libx264", "-t", "1", temp_input.name
                ]
                
                result = subprocess.run(cmd, capture_output=True, timeout=30)
                if result.returncode != 0:
                    return False
                
                # تست NVENC
                with tempfile.NamedTemporaryFile(suffix='.mp4', delete=False) as temp_output:
                    nvenc_cmd = [
                        ffmpeg, "-y", "-hwaccel", "cuda", "-i", temp_input.name,
                        "-c:v", "h264_nvenc", "-t", "1", temp_output.name
                    ]
                    
                    nvenc_result = subprocess.run(nvenc_cmd, capture_output=True, timeout=30)
                    
                    # پاکسازی
                    try:
                        os.unlink(temp_input.name)
                        os.unlink(temp_output.name)
                    except:
                        pass
                    
                    return nvenc_result.returncode == 0
                    
        except Exception as e:
            logger.debug(f"NVENC test failed: {e}")
            return False
    
    def get_optimal_ffmpeg_params(self, quality: str = "720p", video_info: dict = None) -> Dict[str, List[str]]:
        """
        دریافت پارامترهای بهینه ffmpeg بر اساس GPU موجود و orientation ویدیو
        """
        if self.should_use_gpu():
            return self._get_gpu_params(quality, video_info)
        else:
            return self._get_cpu_params(quality, video_info)
    
    def should_use_gpu(self) -> bool:
        """تشخیص اینکه آیا باید از GPU استفاده کرد یا نه"""
        return (
            not self.force_cpu_only and 
            self.gpu_available and 
            self.nvenc_available
        )
    
    def _get_gpu_params(self, quality: str, video_info: dict = None) -> Dict[str, List[str]]:
        """پارامترهای GPU برای ffmpeg"""
        quality_settings = self._get_quality_settings(quality, video_info)
        
        # خواندن GPU preset از .env - مطابق worker_exact_test.py
        gpu_preset = os.getenv("GPU_PRESET", "p4")
        
        # تشخیص orientation برای scaling مناسب
        scale_filter = self._get_smart_scale_filter(quality_settings["resolution"], video_info)
        
        # پارامترهای عمومی (شامل input options)
        general_params = [
            "-y", "-hide_banner", "-loglevel", "info",
            "-hwaccel", "cuda",
            "-hwaccel_output_format", "cuda"
        ]
        
        # پارامترهای ویدیو - بهینه شده برای کیفیت بالا fMP4
        video_params = [
            "-c:v", "h264_nvenc",
            "-vf", scale_filter,  # استفاده از smart scale filter
            "-preset", gpu_preset,  # NVENC preset از .env
            "-profile:v", "high",
            "-level", "4.1",
            "-rc", "vbr",  # Variable bitrate
            "-spatial_aq", "1",
            "-temporal_aq", "1",
            "-tune", "hq"  # High quality tune
        ]
        
        # تنظیمات audio - بهینه شده برای fMP4
        audio_params = [
            "-c:a", "aac",
            "-b:a", "64k",  # bitrate فوق‌العاده کم برای حجم کمتر
            "-ar", "44100",  # sample rate استاندارد
            "-ac", "2",
            "-aac_coder", "fast"  # بهینه‌سازی AAC
        ]
        
        return {
            "video": video_params,
            "audio": audio_params,
            "general": general_params
        }
    
    def _get_cpu_params(self, quality: str, video_info: dict = None) -> Dict[str, List[str]]:
        """پارامترهای CPU برای ffmpeg"""
        quality_settings = self._get_quality_settings(quality, video_info)
        threads = os.getenv("FFMPEG_THREADS", "0")
        cpu_preset = os.getenv("CPU_PRESET", "veryfast")  # مطابق worker_exact_test.py و .env
        
        # تشخیص orientation برای scaling مناسب
        scale_filter = self._get_smart_scale_filter(quality_settings["resolution"], video_info)
        
        base_params = [
            "-c:v", "libx264",
            "-threads", str(threads),
        ]
        
        # تنظیمات کیفیت
        base_params.extend([
            "-b:v", quality_settings["bitrate"],
            "-maxrate", quality_settings["maxrate"],
            "-bufsize", quality_settings["bufsize"],
            "-vf", scale_filter,  # استفاده از smart scale filter
            "-preset", cpu_preset,  # CPU preset از .env
            "-profile:v", "high",
            "-level", "4.1",
            "-crf", "23",  # Constant Rate Factor
            "-x264opts", "keyint=48:min-keyint=48:scenecut=-1"
        ])
        
        # تنظیمات audio - بهینه شده برای fMP4
        audio_params = [
            "-c:a", "aac",
            "-b:a", "64k",  # bitrate فوق‌العاده کم برای حجم کمتر
            "-ar", "44100",  # sample rate استاندارد
            "-ac", "2",
            "-aac_coder", "fast"  # بهینه‌سازی AAC
        ]
        
        return {
            "video": base_params,
            "audio": audio_params,
            "general": ["-y", "-hide_banner", "-loglevel", "info"]
        }
    
    def _get_smart_scale_filter(self, target_resolution: str, video_info: dict = None) -> str:
        """تولید smart scale filter - بدون padding سیاه برای ویدیوهای عمودی"""
        
        # برای ویدیوهای عمودی، از crop استفاده می‌کنیم تا padding سیاه نباشد
        # این یعنی ممکن است قسمت کوچکی از ویدیو crop شود ولی UX بهتر می‌شود
        
        if video_info:
            input_width = video_info.get('width', 1920)
            input_height = video_info.get('height', 1080)
            rotation = video_info.get('rotation', 0)
            
            # تشخیص orientation واقعی
            if rotation in [90, 270]:
                actual_width = input_height
                actual_height = input_width
            else:
                actual_width = input_width
                actual_height = input_height
            
            input_aspect = actual_width / actual_height
            target_width, target_height = map(int, target_resolution.split(':'))
            target_aspect = target_width / target_height
            
            # استراتژی: همیشه crop کن تا padding سیاه نباشد
            # این Instagram-like UX ایجاد می‌کند
            return f"scale={target_resolution}:force_original_aspect_ratio=increase,crop={target_resolution}"
        else:
            # Fallback - scale معمولی
            return f"scale={target_resolution}:force_original_aspect_ratio=decrease"
    
    
    def get_system_info(self) -> Dict[str, any]:
        """دریافت اطلاعات سیستم"""
        info = {
            "platform": platform.system(),
            "cpu_count": os.cpu_count(),
            "gpu_available": self.gpu_available,
            "cuda_available": self.cuda_available,
            "nvenc_available": self.nvenc_available,
            "force_cpu_only": self.force_cpu_only,
            "gpu_info": self.gpu_info
        }
        
        return info
    
    def get_recommended_concurrent_jobs(self) -> int:
        """تعداد job های همزمان پیشنهادی - بهینه شده برای Instagram-like platform"""
        if self.should_use_gpu():
            # برای GPU، بر اساس memory و قدرت GPU
            total_memory = 0
            if 'nvidia_gpus' in self.gpu_info:
                total_memory = sum(gpu['memory_mb'] for gpu in self.gpu_info['nvidia_gpus'])
            
            # بهینه‌سازی برای ویدیوهای 2 دقیقه‌ای
            if total_memory >= 12000:  # 12GB+ (RTX 3080+)
                return 16  # حداکثر پرفرمنس
            elif total_memory >= 8000:  # 8GB+ (RTX 3070+)
                return 12  # پرفرمنس بالا
            elif total_memory >= 6000:  # 6GB+ (RTX 3060+)
                return 8   # پرفرمنس متوسط
            else:
                return 6   # پرفرمنس پایه
        else:
            # برای CPU، بر اساس تعداد cores و قدرت
            cpu_count = os.cpu_count() or 4
            
            # بهینه‌سازی برای ویدیوهای 2 دقیقه‌ای
            if cpu_count >= 16:  # Server-grade
                return 12
            elif cpu_count >= 12:  # High-end desktop
                return 8
            elif cpu_count >= 8:   # Mid-range desktop
                return 6
            else:  # Low-end
                return 4
    
    def _get_quality_settings(self, quality: str, video_info: dict = None) -> Dict[str, str]:
        """تنظیمات کیفیت برای هر resolution - بهینه شده برای ایران و Instagram-like UX"""
        
        # تشخیص orientation ویدیو
        is_portrait = False
        if video_info:
            width = video_info.get('width', 1920)
            height = video_info.get('height', 1080)
            rotation = video_info.get('rotation', 0)
            
            if rotation in [90, 270]:
                # ویدیو rotate شده
                is_portrait = width > height
            else:
                is_portrait = height > width
        
        # تنظیمات برای ویدیوهای افقی (استاندارد) - مطابق سناریو جدید
        landscape_settings = {
            "1080p": {
                "resolution": "1920:1080",
                "bitrate": "5000k",  # 5 Mbps مطابق سناریو
                "maxrate": "6000k",
                "bufsize": "10000k"
            },
            "720p": {
                "resolution": "1280:720", 
                "bitrate": "3000k",  # 3 Mbps مطابق سناریو
                "maxrate": "3600k",
                "bufsize": "6000k"
            },
            "480p": {
                "resolution": "854:480",
                "bitrate": "1500k",  # 1.5 Mbps مطابق سناریو
                "maxrate": "1800k",
                "bufsize": "3000k"
            },
        }
        
        # تنظیمات برای ویدیوهای عمودی (Stories/Reels)
        portrait_settings = {
            "1080p": {
                "resolution": "1080:1920",  # 9:16 aspect ratio
                "bitrate": "5000k",  # 5 Mbps مطابق سناریو
                "maxrate": "6000k", 
                "bufsize": "10000k"
            },
            "720p": {
                "resolution": "720:1280",   # 9:16 aspect ratio
                "bitrate": "3000k",  # 3 Mbps مطابق سناریو
                "maxrate": "3600k",
                "bufsize": "6000k"
            },
            "480p": {
                "resolution": "480:854",    # 9:16 aspect ratio
                "bitrate": "1500k",  # 1.5 Mbps مطابق سناریو
                "maxrate": "1800k",
                "bufsize": "3000k"
            },
        }
        
        # انتخاب settings مناسب
        settings = portrait_settings if is_portrait else landscape_settings
        return settings.get(quality, settings.get("720p", landscape_settings["720p"]))


# Global instance
gpu_detector = GPUDetector()
