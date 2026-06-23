import subprocess
import logging
import os
from typing import Dict, Optional, List
import platform

logger = logging.getLogger(__name__)


class GPUDetector:
    """
    کلاس تشخیص و مدیریت GPU برای پردازش تصاویر
    """
    
    def __init__(self):
        self.gpu_available = False
        self.gpu_info = {}
        self.cuda_available = False
        self.opencl_available = False
        self.force_cpu_only = os.getenv("FORCE_CPU_ONLY", "false").lower() == "true"
        
        if not self.force_cpu_only:
            self._detect_gpu()
    
    def _detect_gpu(self):
        """تشخیص GPU و قابلیت‌های آن"""
        try:
            # بررسی NVIDIA GPU
            self._check_nvidia_gpu()
            
            # بررسی OpenCL (برای AMD/Intel)
            self._check_opencl()
            
        except Exception as e:
            logger.warning(f"GPU detection failed: {e}")
            self.gpu_available = False
    
    def _check_nvidia_gpu(self):
        """بررسی NVIDIA GPU"""
        try:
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
                logger.debug(f"Found {len(self.gpu_info['nvidia_gpus'])} NVIDIA GPU(s)")
                
                # بررسی CUDA
                self._check_cuda()
                
        except (subprocess.TimeoutExpired, subprocess.CalledProcessError, FileNotFoundError) as e:
            logger.info(f"NVIDIA GPU not found: {e}")
    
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
                for line in result.stdout.split('\n'):
                    if 'release' in line.lower():
                        self.gpu_info['cuda_version'] = line.strip()
                        break
                logger.debug("CUDA is available")
            
        except (subprocess.TimeoutExpired, subprocess.CalledProcessError, FileNotFoundError):
            pass  # CUDA not available
    
    def _check_opencl(self):
        """بررسی OpenCL برای AMD/Intel GPU"""
        try:
            # تلاش برای import OpenCL
            import pyopencl as cl
            
            platforms = cl.get_platforms()
            if platforms:
                self.opencl_available = True
                self.gpu_info['opencl_platforms'] = []
                
                for platform in platforms:
                    devices = platform.get_devices()
                    for device in devices:
                        if device.type == cl.device_type.GPU:
                            self.gpu_info['opencl_platforms'].append({
                                'name': device.name.strip(),
                                'vendor': device.vendor.strip(),
                                'memory_mb': device.global_mem_size // (1024 * 1024)
                            })
                            self.gpu_available = True
                
                logger.debug(f"OpenCL GPU support available")
            
        except ImportError:
            pass  # PyOpenCL not available
        except Exception as e:
            pass  # OpenCL detection failed
    
    def should_use_gpu_for_images(self) -> bool:
        """تشخیص اینکه آیا باید از GPU برای پردازش تصاویر استفاده کرد"""
        return (
            not self.force_cpu_only and 
            self.gpu_available and 
            (self.cuda_available or self.opencl_available)
        )
    
    def get_optimal_image_processing_method(self) -> Dict[str, any]:
        """دریافت روش بهینه پردازش تصاویر"""
        if self.should_use_gpu_for_images():
            if self.cuda_available:
                return {
                    "method": "cuda",
                    "library": "cupy",  # یا opencv-cuda
                    "acceleration": "nvidia_gpu",
                    "concurrent_jobs": self._get_gpu_concurrent_jobs()
                }
            elif self.opencl_available:
                return {
                    "method": "opencl", 
                    "library": "opencv_opencl",
                    "acceleration": "opencl_gpu",
                    "concurrent_jobs": self._get_gpu_concurrent_jobs()
                }
        
        return {
            "method": "cpu",
            "library": "pillow",
            "acceleration": "cpu_multithread",
            "concurrent_jobs": self._get_cpu_concurrent_jobs()
        }
    
    def _get_gpu_concurrent_jobs(self) -> int:
        """تعداد job های همزمان برای GPU"""
        if 'nvidia_gpus' in self.gpu_info:
            total_memory = sum(gpu['memory_mb'] for gpu in self.gpu_info['nvidia_gpus'])
            if total_memory >= 8000:  # 8GB+
                return 16
            elif total_memory >= 4000:  # 4GB+
                return 12
            else:
                return 8
        elif 'opencl_platforms' in self.gpu_info:
            return 10
        else:
            return 6
    
    def _get_cpu_concurrent_jobs(self) -> int:
        """تعداد job های همزمان برای CPU"""
        cpu_count = os.cpu_count() or 4
        return min(max(cpu_count, 4), 12)  # حداقل 4، حداکثر 12
    
    def get_system_info(self) -> Dict[str, any]:
        """دریافت اطلاعات سیستم"""
        info = {
            "platform": platform.system(),
            "cpu_count": os.cpu_count(),
            "gpu_available": self.gpu_available,
            "cuda_available": self.cuda_available,
            "opencl_available": self.opencl_available,
            "force_cpu_only": self.force_cpu_only,
            "gpu_info": self.gpu_info,
            "recommended_method": self.get_optimal_image_processing_method()
        }
        
        return info
    
    def should_use_gpu_for_security_scan(self) -> bool:
        """آیا باید از GPU برای اسکن امنیتی استفاده کرد"""
        # اسکن امنیتی معمولاً CPU-bound است
        # ولی اگر GPU قوی داریم، می‌توان از parallel processing استفاده کرد
        return (
            self.gpu_available and 
            self.cuda_available and
            len(self.gpu_info.get('nvidia_gpus', [])) > 0
        )
    
    def get_recommended_concurrent_jobs(self) -> int:
        """تعداد job های همزمان پیشنهادی"""
        if self.should_use_gpu_for_images():
            return self._get_gpu_concurrent_jobs()
        else:
            return self._get_cpu_concurrent_jobs()


# Global instance
gpu_detector = GPUDetector()
