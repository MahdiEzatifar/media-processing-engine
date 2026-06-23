import subprocess
import os
import json
import logging
import asyncio
import tempfile
import shutil
from typing import Dict, List, Optional, Tuple, Any
from datetime import datetime, timezone
import re

from utils.gpu_detector import gpu_detector
from utils.ffmpeg_tools import get_ffmpeg_executable, get_ffprobe_executable, require_ffmpeg_tools
from utils.storage import storage_manager
from common import encrypt_media_public_id

logger = logging.getLogger(__name__)


class VideoProcessor:
    """
    کلاس پردازش ویدیو - تبدیل به HLS و تولید thumbnail
    """

    def __init__(self):
        # Production Ready - مطابق worker_exact_test.py
        # همه تنظیمات از .env خوانده می‌شوند
        self.base_segment_duration = int(
            os.getenv("HLS_SEGMENT_DURATION", "3"))
        self.playlist_type = os.getenv("HLS_PLAYLIST_TYPE", "vod")
        self.processing_timeout = int(os.getenv("PROCESSING_TIMEOUT", "1200"))

        # Quality settings - from .env
        qualities_str = os.getenv("DEFAULT_QUALITIES", "1080p,720p,480p")
        self.default_qualities = [q.strip() for q in qualities_str.split(",")]
        self.enable_hls_fmp4 = os.getenv(
            "ENABLE_HLS_FMP4", "true").lower() == "true"

        # GPU detection - using gpu_detector module (like media-image-worker)
        self.has_gpu = gpu_detector.should_use_gpu()

        # Encoding presets - from .env (مطابق worker_exact_test.py)
        self.encoding_preset = os.getenv("CPU_PRESET", "veryfast")
        self.gpu_preset = os.getenv("GPU_PRESET", "p4")
        self.ffmpeg_threads = os.getenv("FFMPEG_THREADS", "0")

        # Video size limit
        self.max_video_size = self._parse_size_limit(
            os.getenv("MAX_VIDEO_SIZE", "1GB"))

        self.ffmpeg = get_ffmpeg_executable()
        self.ffprobe = get_ffprobe_executable()
        if not self.ffmpeg or not self.ffprobe:
            require_ffmpeg_tools()

        # Quality config - EXACT from worker_exact_test.py
        self.quality_config = {
            '1080p': {
                'resolution': '1920:1080',
                'maxrate': '3000k',
                'bufsize': '6000k',
                'audio_bitrate': '192k'
            },
            '720p': {
                'resolution': '1280:720',
                'maxrate': '1600k',
                'bufsize': '3200k',
                'audio_bitrate': '192k'
            },
            '480p': {
                'resolution': '854:480',
                'maxrate': '900k',
                'bufsize': '1800k',
                'audio_bitrate': '160k'
            }
        }

    def _parse_size_limit(self, size_str: str) -> int:
        """تبدیل محدودیت حجم از string به bytes"""
        size_str = size_str.upper().strip()

        if size_str.endswith('GB'):
            return int(float(size_str[:-2]) * 1024 * 1024 * 1024)
        elif size_str.endswith('MB'):
            return int(float(size_str[:-2]) * 1024 * 1024)
        elif size_str.endswith('KB'):
            return int(float(size_str[:-2]) * 1024)
        else:
            # فرض بر bytes
            return int(size_str)

    def _get_optimal_crf(self, video_path: str, quality: str, video_info: Dict[str, Any]) -> int:
        """CRF optimization - EXACT from worker_exact_test.py"""
        try:
            if quality == "1080p":
                base_crf = 20
            elif quality == "720p":
                base_crf = 21
            else:  # 480p
                base_crf = 22

            optimal_crf = max(19, min(26, base_crf))
            logger.info(f"Optimal CRF for {quality}: {optimal_crf}")
            return optimal_crf
        except Exception as e:
            logger.warning(f"Could not calculate CRF: {e}")

        return {"1080p": 20, "720p": 21, "480p": 22}.get(quality, 21)

    def _get_segment_duration(self, duration: float, content_type: str = None) -> int:
        """تعیین مدت segment بهینه برای فروش محصولات (کیفیت بالا + سرعت دانلود)"""
        if duration <= 60:
            # ویدیوهای ≤ 1 دقیقه - segments 3 ثانیه‌ای
            return 3
        elif duration <= 120:
            # ویدیوهای > 1 و ≤ 2 دقیقه - segments 4 ثانیه‌ای
            return 4
        else:
            # ویدیوهای > 2 دقیقه - segments 5 ثانیه‌ای
            return 5

    def _detect_content_type(self, duration: float) -> str:
        """تشخیص نوع محتوا بر اساس مدت زمان"""
        if duration <= 60:
            return "shot"  # شات/استوری
        elif duration <= 120:
            return "post"  # پست
        else:
            return "long"  # ویدیو طولانی

    async def process_video(
        self,
        media_id: int,
        original_path: str,
        progress_callback: Optional[callable] = None,
        content_type: str = None,
        thumbnail_upload_callback: Optional[callable] = None,
        is_story: bool = False,
        storage_token: Optional[str] = None
    ) -> Dict[str, Any]:
        """
        پردازش کامل ویدیو

        Args:
            media_id: شناسه media
            original_path: مسیر فایل اصلی در object storage
            progress_callback: تابع callback برای گزارش progress

        Returns:
            Dict حاوی اطلاعات فایل‌های تولید شده
        """
        temp_dir = None
        try:
            # ایجاد directory موقت
            temp_dir = os.path.join(
                storage_manager.temp_dir, f"media_{media_id}")
            os.makedirs(temp_dir, exist_ok=True)
            print(f"DEBUG: Temp dir created: {temp_dir}")  # Debug

            # دانلود فایل اصلی
            if progress_callback:
                await progress_callback(10, "Selecting original file...")

            original_filename = os.path.basename(original_path)
            local_original = os.path.join(temp_dir, original_filename)

            if not storage_manager.download_file(original_path, local_original):
                raise Exception("Failed to download original file")

            if progress_callback:
                await progress_callback(15, "Selecting completed, analyzing video...")

            # بررسی محدودیت حجم فایل - اینجا باید قبلاً بررسی شده باشد
            file_size = os.path.getsize(local_original)
            file_size_gb = file_size / (1024*1024*1024)
            max_size_gb = self.max_video_size / (1024*1024*1024)

            logger.info(
                f"📁 Video file size: {file_size_gb:.2f}GB (max allowed: {max_size_gb:.2f}GB)")

            # Double-check file size (should already be validated in worker)
            if file_size > self.max_video_size:
                logger.warning(
                    f"File size validation bypassed in worker: {file_size_gb:.2f}GB > {max_size_gb:.2f}GB")
                raise Exception(
                    f"Video file too large: {file_size_gb:.2f}GB (max: {max_size_gb:.2f}GB)")

            # تحلیل ویدیو
            if progress_callback:
                await progress_callback(20, "Analyzing video...")

            video_info = await self._analyze_video(local_original)

            # تشخیص نوع محتوا و segment duration
            duration = video_info.get("duration", 0)
            detected_content_type = content_type or self._detect_content_type(
                duration)
            segment_duration = self._get_segment_duration(
                duration, detected_content_type)

            if progress_callback:
                await progress_callback(25, "Video analysis completed, generating thumbnail...")

            # تولید thumbnail
            thumbnail_path = await self._generate_thumbnail(local_original, temp_dir, media_id)

            # آپلود فوری thumbnail
            if thumbnail_path and thumbnail_upload_callback:
                try:
                    await thumbnail_upload_callback(thumbnail_path)
                    logger.info(
                        f"✅ Video thumbnail uploaded immediately for media {media_id}")
                except Exception as e:
                    logger.error(f"Error video thumbnail immediately: {e}")

            if progress_callback:
                await progress_callback(30, "Thumbnail generated and uploaded, processing streaming formats...")

            # پردازش Modern Streaming (HLS fMP4 + DASH)
            streaming_results = await self._process_modern_streaming(
                local_original,
                temp_dir,
                media_id,
                video_info,
                segment_duration,
                progress_callback
            )

            # آپلود فایل‌ها
            if progress_callback:
                await progress_callback(85, "processed files...")

            upload_results = await self._upload_results(
                temp_dir,
                media_id,
                thumbnail_path,
                streaming_results,
                is_story,
                storage_token
            )

            if progress_callback:
                await progress_callback(100, "Processing completed successfully")

            return {
                "success": True,
                "video_info": video_info,
                "content_type": detected_content_type,
                "segment_duration": segment_duration,
                "thumbnail": upload_results.get("thumbnail"),
                "hls": upload_results.get("hls"),
                # "dash": upload_results.get("dash"),  # REMOVED
                "variants": upload_results.get("variants", []),
                "hls_manifest_url": upload_results.get("hls_manifest_url"),
                # "dash_manifest_url": upload_results.get("dash_manifest_url")  # REMOVED
            }

        except Exception as e:
            logger.error(f"Error processing video {media_id}: {e}")
            if progress_callback:
                await progress_callback(-1, f"Processing failed: {str(e)}")

            return {
                "success": False,
                "error": str(e)
            }

        finally:
            # پاکسازی فایل‌های موقت
            if temp_dir and os.path.exists(temp_dir):
                try:
                    shutil.rmtree(temp_dir)
                except Exception as e:
                    logger.error(f"Could not clean up temp directory: {e}")

    async def _analyze_video(self, video_path: str) -> Dict[str, Any]:
        """تحلیل فایل ویدیو با ffprobe"""
        try:
            cmd = [
                self.ffprobe,
                "-v", "quiet",
                "-print_format", "json",
                "-show_format",
                "-show_streams",
                video_path
            ]

            process = await asyncio.create_subprocess_exec(
                *cmd,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE
            )

            stdout, stderr = await asyncio.wait_for(
                process.communicate(),
                timeout=30
            )

            if process.returncode != 0:
                raise Exception(f"ffprobe failed: {stderr.decode()}")

            probe_data = json.loads(stdout.decode())

            # استخراج اطلاعات ویدیو
            video_stream = None
            audio_stream = None

            for stream in probe_data.get("streams", []):
                if stream.get("codec_type") == "video" and not video_stream:
                    video_stream = stream
                elif stream.get("codec_type") == "audio" and not audio_stream:
                    audio_stream = stream

            if not video_stream:
                raise Exception("No video stream found")

            # محاسبه resolution و bitrate
            width = int(video_stream.get("width", 0))
            height = int(video_stream.get("height", 0))
            duration = float(probe_data.get("format", {}).get("duration", 0))
            bitrate = int(probe_data.get("format", {}).get("bit_rate", 0))

            # تشخیص کیفیت اصلی
            original_quality = self._detect_quality(width, height)

            # بررسی rotation
            rotation = 0
            side_data_list = video_stream.get("side_data_list", [])
            for side_data in side_data_list:
                if side_data.get("side_data_type") == "Display Matrix":
                    rotation = int(side_data.get("rotation", 0))
                    break

            return {
                "width": width,
                "height": height,
                "duration": duration,
                "bitrate": bitrate,
                "fps": self._get_fps(video_stream),
                "codec": video_stream.get("codec_name"),
                "original_quality": original_quality,
                "has_audio": audio_stream is not None,
                "audio_codec": audio_stream.get("codec_name") if audio_stream else None,
                "file_size": int(probe_data.get("format", {}).get("size", 0)),
                "rotation": rotation
            }

        except Exception as e:
            logger.error(f"Error analyzing video: {e}")
            raise

    def _get_fps(self, video_stream: Dict) -> float:
        """استخراج frame rate"""
        fps_str = video_stream.get("r_frame_rate", "25/1")
        try:
            if "/" in fps_str:
                num, den = fps_str.split("/")
                return float(num) / float(den)
            else:
                return float(fps_str)
        except Exception:
            return 25.0

    def _detect_quality(self, width: int, height: int) -> str:
        """تشخیص کیفیت بر اساس resolution"""
        if height >= 1080:
            return "1080p"
        elif height >= 720:
            return "720p"
        elif height >= 480:
            return "480p"
        else:
            return "360p"

    async def _generate_thumbnail(self, video_path: str, temp_dir: str, media_id: int) -> str:
        """تولید thumbnail - مطابق worker_exact_test.py"""
        try:
            # تحلیل ابعاد ویدیو برای تشخیص orientation
            probe_cmd = [
                self.ffprobe, "-v", "quiet", "-print_format", "json",
                "-show_streams", "-select_streams", "v:0", video_path
            ]

            probe_process = await asyncio.create_subprocess_exec(
                *probe_cmd,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE
            )

            stdout, stderr = await probe_process.communicate()
            if probe_process.returncode == 0:
                import json
                probe_data = json.loads(stdout.decode())
                stream = probe_data.get("streams", [{}])[0]
                width = int(stream.get("width", 1920))
                height = int(stream.get("height", 1080))

                # بررسی rotation برای تشخیص orientation واقعی
                rotation = 0
                side_data_list = stream.get("side_data_list", [])
                for side_data in side_data_list:
                    if side_data.get("side_data_type") == "Display Matrix":
                        rotation = abs(int(side_data.get("rotation", 0)))
                        break

                # تشخیص orientation واقعی - مطابق worker_exact_test.py
                is_portrait = False
                if rotation in [90, 270]:
                    is_portrait = width > height
                else:
                    is_portrait = height > width

                orientation = "portrait" if is_portrait else "landscape"

                # تنظیم thumbnail filter
                if is_portrait:
                    thumbnail_filter = "scale=720:1280:force_original_aspect_ratio=increase,crop=720:1280"
                else:
                    thumbnail_filter = "scale=1280:720:force_original_aspect_ratio=increase,crop=1280:720"
            else:
                thumbnail_filter = "scale=1280:720:force_original_aspect_ratio=increase,crop=1280:720"

            # نام نهایی thumbnail - مطابق worker_exact_test.py
            thumbnail_filename = f"thumbnail_{orientation}.jpg"
            thumbnail_path = os.path.join(temp_dir, thumbnail_filename)

            # محاسبه زمان 25% برای thumbnail بهتر
            duration_cmd = [self.ffprobe, "-v", "quiet", "-show_entries",
                            "format=duration", "-of", "csv=p=0", video_path]
            duration_process = await asyncio.create_subprocess_exec(
                *duration_cmd, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE
            )
            duration_stdout, _ = await duration_process.communicate()

            try:
                duration = float(duration_stdout.decode().strip())
                seek_time = duration * 0.25  # 25% از مدت ویدیو
                seek_str = f"{seek_time:.2f}"
            except Exception:
                seek_str = "2.0"  # fallback به 2 ثانیه

            # استخراج frame از وسط ویدیو
            cmd = [
                self.ffmpeg,
                "-i", video_path,
                "-ss", seek_str,
                "-vframes", "1",
                "-vf", thumbnail_filter,
                "-q:v", "2",  # کیفیت بالا
                "-y",
                thumbnail_path
            ]

            process = await asyncio.create_subprocess_exec(
                *cmd,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE
            )

            stdout, stderr = await asyncio.wait_for(
                process.communicate(),
                timeout=60
            )

            if process.returncode != 0:
                raise Exception(
                    f"Thumbnail generation failed: {stderr.decode()}")

            if not os.path.exists(thumbnail_path):
                raise Exception("Thumbnail file not created")

            return thumbnail_path

        except Exception as e:
            logger.error(f"Error generating thumbnail: {e}")
            raise

    async def _process_modern_streaming(
        self,
        video_path: str,
        temp_dir: str,
        media_id: int,
        video_info: Dict[str, Any],
        segment_duration: int,
        progress_callback: Optional[callable] = None
    ) -> Dict[str, Any]:
        """پردازش معماری مدرن: HLS fMP4 + MPEG-DASH fMP4"""

        streaming_dir = os.path.join(temp_dir, "streaming")
        os.makedirs(streaming_dir, exist_ok=True)

        # تعیین کیفیت‌های قابل پردازش
        original_quality = video_info.get("original_quality", "720p")
        available_qualities = self._get_available_qualities(original_quality)

        results = {
            "hls": {},
            "dash": {},
            "variants": [],
            "segment_duration": segment_duration
        }

        total_qualities = len(available_qualities)

        # پردازش هر کیفیت
        for i, quality in enumerate(available_qualities):
            if progress_callback:
                # محاسبه progress دقیق: 30% تا 80% برای پردازش variants
                progress = 30 + (50 * i // total_qualities)
                await progress_callback(progress, f"Processing {quality} fMP4 variant...")

            variant_result = await self._process_fmp4_variant(
                video_path,
                streaming_dir,
                media_id,
                quality,
                video_info,
                segment_duration
            )

            if variant_result:
                results["variants"].append(variant_result)

        if not results["variants"]:
            raise Exception("No variants were successfully processed")

        # ایجاد HLS fMP4 manifest
        if self.enable_hls_fmp4:
            if progress_callback:
                await progress_callback(80, "Creating HLS fMP4 manifest...")

            hls_manifest = await self._create_hls_fmp4_manifest(
                streaming_dir, media_id, results["variants"], video_info
            )
            results["hls"] = hls_manifest

        return results

    async def _process_fmp4_variant(
        self,
        video_path: str,
        streaming_dir: str,
        media_id: int,
        quality: str,
        video_info: Dict[str, Any],
        segment_duration: int
    ) -> Optional[Dict[str, Any]]:
        """پردازش یک variant با fMP4 format"""
        try:
            quality_dir = os.path.join(streaming_dir, quality)
            os.makedirs(quality_dir, exist_ok=True)

            # نام فایل‌ها - EXACT مطابق worker_exact_test.py
            init_filename = "init.mp4"
            init_path = os.path.join(quality_dir, init_filename)
            segment_pattern = os.path.join(quality_dir, "segment_%03d.m4s")
            playlist_path = os.path.join(quality_dir, "playlist.m3u8")

            # محاسبه CRF بهینه - مطابق worker_exact_test.py
            crf = self._get_optimal_crf(video_path, quality, video_info)

            # GOP size calculation
            fps = video_info.get("fps", 25)
            gop_size = int(fps * segment_duration)

            # انتخاب encoder (GPU یا CPU) - مطابق worker_exact_test.py
            if self.has_gpu:
                video_codec = "h264_nvenc"
                preset_flag = "-preset"
                preset_value = self.gpu_preset
                logger.info(f"Using GPU encoding for {quality}")
            else:
                video_codec = "libx264"
                preset_flag = "-preset"
                preset_value = self.encoding_preset
                logger.info(f"Using CPU encoding for {quality}")

            # ساخت filter برای scale - مطابق worker_exact_test.py
            config = self.quality_config.get(
                quality, self.quality_config['720p'])
            target_height = int(config['resolution'].split(':')[1])

            # فیلتر حرفه‌ای
            filters = [
                f"scale=-2:{target_height}:flags=lanczos",
                "format=yuv420p"
            ]
            scale_filter = ",".join(filters)

            # ساخت دستور ffmpeg - EXACT مطابق worker_exact_test.py
            cmd = [
                self.ffmpeg, "-y", "-i", video_path,
                "-c:v", video_codec,
                "-c:a", "aac"
            ]

            # اضافه کردن فیلتر
            cmd.extend(["-vf", scale_filter])

            # تنظیمات encoding
            cmd.extend([preset_flag, preset_value])

            # CRF mode برای کیفیت بهتر
            if self.has_gpu:
                cmd.extend(["-cq", str(crf)])
                cmd.extend(["-rc", "vbr"])
                cmd.extend(["-rc-lookahead", "32"])
            else:
                cmd.extend(["-crf", str(crf)])
                cmd.extend(["-tune", "film"])
                cmd.extend(["-profile:v", "high"])
                cmd.extend(["-level", "4.0"])
                cmd.extend(["-threads", "0"])

            # Rate control
            cmd.extend([
                "-maxrate", config['maxrate'],
                "-bufsize", config['bufsize']
            ])

            # GOP و keyframe settings
            cmd.extend([
                "-g", str(gop_size),
                "-keyint_min", str(gop_size),
                "-sc_threshold", "0",
                "-force_key_frames", f"expr:gte(t,n_forced*{segment_duration})"
            ])

            # Audio settings - حرفه‌ای (همیشه فعال)
            cmd.extend([
                "-b:a", config['audio_bitrate'],
                "-ar", "44100",
                "-ac", "2",
                "-profile:a", "aac_low"
            ])

            # HLS settings - EXACT ترتیب مطابق worker_exact_test.py
            cmd.extend([
                "-f", "hls",
                "-hls_time", str(segment_duration),
                "-hls_playlist_type", self.playlist_type,
                "-hls_segment_type", "fmp4",
                "-hls_fmp4_init_filename", init_filename,
                "-hls_segment_filename", segment_pattern,
                "-hls_flags", "independent_segments",
                "-movflags", "frag_keyframe+empty_moov+default_base_moof+faststart"
            ])

            # Output - مطابق worker_exact_test.py
            cmd.append(playlist_path)

            # Processing fMP4 variant

            # اجرای ffmpeg
            process = await asyncio.create_subprocess_exec(
                *cmd,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE
            )

            stdout, stderr = await asyncio.wait_for(
                process.communicate(),
                timeout=self.processing_timeout
            )

            # اگر GPU encoding شکست خورد، به CPU fallback کن - EXACT مطابق worker_exact_test.py
            if process.returncode != 0 and self.has_gpu:
                error_msg = stderr.decode()
                logger.warning(
                    f"GPU encoding failed for {quality}, falling back to CPU...")
                logger.warning(f"GPU error: {error_msg}")

                # ساخت command با CPU - EXACT مطابق worker_exact_test.py
                cmd = [
                    self.ffmpeg, "-y", "-i", video_path,
                    "-c:v", "libx264",
                    "-c:a", "aac"
                ]

                cmd.extend(["-vf", scale_filter])
                cmd.extend(["-preset", self.encoding_preset])
                cmd.extend(["-crf", str(crf)])

                # تنظیمات حرفه‌ای برای کیفیت بالا
                cmd.extend(["-tune", "film"])
                cmd.extend(["-profile:v", "high"])
                cmd.extend(["-level", "4.0"])
                cmd.extend(["-threads", "0"])

                cmd.extend([
                    "-maxrate", config['maxrate'],
                    "-bufsize", config['bufsize']
                ])

                cmd.extend([
                    "-g", str(gop_size),
                    "-keyint_min", str(gop_size),
                    "-sc_threshold", "0",
                    "-force_key_frames", f"expr:gte(t,n_forced*{segment_duration})"
                ])

                # Audio settings
                cmd.extend([
                    "-b:a", config['audio_bitrate'],
                    "-ar", "44100",
                    "-ac", "2",
                    "-profile:a", "aac_low"
                ])

                # HLS settings
                cmd.extend([
                    "-f", "hls",
                    "-hls_time", str(segment_duration),
                    "-hls_playlist_type", self.playlist_type,
                    "-hls_segment_type", "fmp4",
                    "-hls_fmp4_init_filename", init_filename,
                    "-hls_segment_filename", segment_pattern,
                    "-hls_flags", "independent_segments",
                    "-movflags", "frag_keyframe+empty_moov+default_base_moof+faststart"
                ])

                # Output - مطابق worker_exact_test.py
                cmd.append(playlist_path)

                logger.info(f"Retrying with CPU encoding...")
                process = await asyncio.create_subprocess_exec(
                    *cmd,
                    stdout=asyncio.subprocess.PIPE,
                    stderr=asyncio.subprocess.PIPE
                )

                stdout, stderr = await asyncio.wait_for(
                    process.communicate(),
                    timeout=self.processing_timeout
                )

                video_codec = "libx264"

            if process.returncode != 0:
                error_msg = stderr.decode()
                logger.error(f"ffmpeg failed for {quality}: {error_msg}")
                return None

            # ساخت init.mp4 اگر وجود ندارد - EXACT مطابق worker_exact_test.py
            if not os.path.exists(init_path):
                logger.info(f"Creating init.mp4 for {quality}...")
                try:
                    # استخراج init fragment از اولین segment یا ساخت جداگانه
                    init_cmd = [
                        self.ffmpeg, "-y", "-i", video_path,
                        "-c:v", video_codec,
                        "-c:a", "aac",
                        "-vf", scale_filter
                    ]

                    if video_codec == "libx264":
                        init_cmd.extend(
                            ["-preset", self.encoding_preset, "-crf", str(crf)])
                        init_cmd.extend(
                            ["-tune", "film", "-profile:v", "high", "-level", "4.0"])
                    else:
                        init_cmd.extend(
                            ["-preset", self.gpu_preset, "-cq", str(crf)])

                    init_cmd.extend([
                        "-maxrate", config['maxrate'],
                        "-bufsize", config['bufsize'],
                        "-b:a", config['audio_bitrate'],
                        "-profile:a", "aac_low",
                        "-t", "0",  # فقط header
                        "-f", "mp4",
                        "-movflags", "frag_keyframe+empty_moov+default_base_moof",
                        init_path
                    ])

                    init_process = await asyncio.create_subprocess_exec(
                        *init_cmd,
                        stdout=asyncio.subprocess.PIPE,
                        stderr=asyncio.subprocess.PIPE
                    )

                    init_stdout, init_stderr = await asyncio.wait_for(
                        init_process.communicate(),
                        timeout=30
                    )

                    if init_process.returncode == 0:
                        logger.info(
                            f"✅ Init file created successfully for {quality}")
                    else:
                        logger.warning(
                            f"Could not create init file for {quality}")
                except Exception as e:
                    logger.warning(f"Error creating init file: {e}")

            # بررسی نهایی فایل‌ها
            if not os.path.exists(playlist_path):
                logger.error(f"Playlist not created for {quality}")
                return None

            # شمارش segments
            segment_count = len(
                [f for f in os.listdir(quality_dir) if f.endswith('.m4s')])

            # محاسبه حجم کل
            total_size = sum(
                os.path.getsize(os.path.join(quality_dir, f))
                for f in os.listdir(quality_dir)
                if f.endswith(('.m4s', '.mp4'))
            )

            # خواندن resolution واقعی از init.mp4 - EXACT مطابق worker_exact_test.py
            actual_width = None
            actual_height = None

            if os.path.exists(init_path):
                try:
                    probe_cmd = [
                        self.ffprobe, "-v", "quiet", "-print_format", "json",
                        "-show_streams", "-select_streams", "v:0", init_path
                    ]
                    probe_process = await asyncio.create_subprocess_exec(
                        *probe_cmd,
                        stdout=asyncio.subprocess.PIPE,
                        stderr=asyncio.subprocess.PIPE
                    )
                    probe_stdout, _ = await probe_process.communicate()

                    if probe_process.returncode == 0:
                        probe_data = json.loads(probe_stdout.decode())
                        stream = probe_data.get("streams", [{}])[0]
                        actual_width = stream.get("width")
                        actual_height = stream.get("height")
                except Exception as e:
                    logger.warning(
                        f"Could not read resolution from init.mp4: {e}")

            # Fallback به config resolution
            if not actual_width or not actual_height:
                actual_width, actual_height = config['resolution'].split(':')

            logger.info(
                f"✅ {quality} processed: {segment_count} segments, {total_size/(1024*1024):.2f}MB, {actual_width}x{actual_height}")

            return {
                "quality": quality,
                "crf": crf,
                "maxrate": config['maxrate'],
                "resolution": f"{actual_width}x{actual_height}",
                "init_file": init_path,
                "playlist_path": playlist_path,
                "variant_dir": quality_dir,
                "segment_count": segment_count,
                "total_size": total_size,
                "format": "fmp4",
                "segment_duration": segment_duration,
                "encoder": video_codec
            }

        except Exception as e:
            logger.error(f"Error processing {quality} fMP4 variant: {e}")
            return None

    async def _create_hls_fmp4_manifest(
        self,
        streaming_dir: str,
        media_id: int,
        variants: List[Dict[str, Any]],
        video_info: Dict[str, Any] = None
    ) -> Dict[str, Any]:
        """ایجاد HLS fMP4 master manifest - Production Ready"""
        master_filename = "master.m3u8"
        master_path = os.path.join(streaming_dir, master_filename)

        # HLS v7 برای fMP4
        content = "#EXTM3U\n#EXT-X-VERSION:7\n\n"

        # مرتب‌سازی variants از بالا به پایین (مانند YouTube/Instagram)
        sorted_variants = sorted(variants, key=lambda x: int(
            self.quality_config[x["quality"]]["maxrate"].rstrip('k')), reverse=True)

        # استخراج FPS از ویدیو اصلی
        original_fps = video_info.get("fps", 25.0) if video_info else 25.0

        # اضافه کردن variants با اطلاعات کامل
        for variant in sorted_variants:
            quality = variant["quality"]
            config = self.quality_config.get(
                quality, self.quality_config['720p'])

            # خواندن resolution واقعی از init.mp4 با ffprobe
            init_path = variant.get("init_file")
            actual_resolution = None

            if init_path and os.path.exists(init_path):
                try:
                    probe_cmd = [
                        self.ffprobe, "-v", "quiet", "-print_format", "json",
                        "-show_streams", "-select_streams", "v:0", init_path
                    ]
                    probe_process = await asyncio.create_subprocess_exec(
                        *probe_cmd,
                        stdout=asyncio.subprocess.PIPE,
                        stderr=asyncio.subprocess.PIPE
                    )
                    stdout, _ = await probe_process.communicate()

                    if probe_process.returncode == 0:
                        probe_data = json.loads(stdout.decode())
                        stream = probe_data.get("streams", [{}])[0]
                        width = stream.get("width")
                        height = stream.get("height")
                        if width and height:
                            actual_resolution = f"{width}x{height}"
                except Exception as e:
                    logger.warning(
                        f"Could not read resolution from {init_path}: {e}")

            # Fallback به resolution ذخیره شده
            if not actual_resolution:
                actual_resolution = variant.get("resolution", "1280x720")

            # محاسبه bandwidth واقعی بر اساس maxrate + audio
            video_bitrate = int(config['maxrate'].rstrip('k')) * 1000

            # Audio bitrates - تطابق با config
            audio_bitrates = {
                "1080p": 192000,
                "720p": 192000,
                "480p": 160000
            }
            audio_bitrate = audio_bitrates.get(quality, 192000)

            bandwidth = video_bitrate + audio_bitrate

            # اضافه کردن اطلاعات کامل برای ABR بهتر - مطابق worker_exact_test.py
            content += f"#EXT-X-STREAM-INF:BANDWIDTH={bandwidth}"
            content += f",AVERAGE-BANDWIDTH={int(bandwidth * 0.85)}"
            content += f",RESOLUTION={actual_resolution}"
            content += f",FRAME-RATE={original_fps:.3f}"
            content += f",CODECS=\"avc1.64001f,mp4a.40.2\""
            content += f",NAME=\"{quality}\""
            content += "\n"
            content += f"{quality}/playlist.m3u8\n\n"

        with open(master_path, 'w', encoding='utf-8') as f:
            f.write(content)

        logger.info(f"✅ Master playlist created with {len(variants)} variants")

        return {
            "master_playlist": master_path,
            "format": "hls_fmp4",
            "variants_count": len(variants)
        }

    def _get_available_qualities(self, original_quality: str) -> List[str]:
        """
        تعیین کیفیت‌های قابل پردازش - مطابق worker_exact_test.py
        همیشه هر 3 کیفیت تولید می‌شود (1080p, 720p, 480p)
        """
        # برگرداندن کیفیت‌های تنظیم شده در .env
        # بدون محدودیت به کیفیت اصلی - همیشه upscale یا downscale می‌کنیم
        return self.default_qualities if self.default_qualities else ["1080p", "720p", "480p"]

    async def _upload_results(
        self,
        temp_dir: str,
        media_id: int,
        thumbnail_path: str,
        streaming_results: Dict[str, Any],
        is_story: bool = False,
        storage_token: Optional[str] = None
    ) -> Dict[str, Any]:
        """آپلود فایل‌های نهایی - معماری مدرن fMP4"""
        results = {}

        try:
            # NOTE: Thumbnail قبلاً در _upload_thumbnail_immediately آپلود شده است
            # به مسیر: media/{id}/original/video_thumbnail.jpg
            # اینجا فقط metadata را برمی‌گردانیم، بدون آپلود مجدد

            if thumbnail_path and os.path.exists(thumbnail_path):
                from PIL import Image
                with Image.open(thumbnail_path) as img:
                    width, height = img.size
                    orientation = "landscape" if width > height else "portrait"

                # Thumbnail قبلاً به original/ آپلود شده، پس اینجا فقط metadata
                # استفاده از encrypted media_id
                encrypted_id = storage_token or encrypt_media_public_id(
                    media_id)
                path_prefix = "stories" if is_story else "media"
                thumbnail_key = f"{path_prefix}/{encrypted_id}/original/video_thumbnail.jpg"

                results["thumbnail"] = {
                    "path": thumbnail_key,
                    "url": storage_manager.get_object_url(thumbnail_key),
                    "size": os.path.getsize(thumbnail_path),
                    "orientation": orientation,
                    "dimensions": f"{width}x{height}"
                }

                logger.info(
                    f"✅ Thumbnail metadata prepared for media {media_id}: {thumbnail_key}")

            # آپلود Streaming files (HLS fMP4 only) - استفاده از encrypted media_id
            streaming_dir = os.path.join(temp_dir, "streaming")

            # ساخت streaming prefix با encrypted media_id
            encrypted_id = storage_token or encrypt_media_public_id(media_id)
            path_prefix = "stories" if is_story else "media"
            streaming_prefix = f"{path_prefix}/{encrypted_id}/streaming"

            # آپلود directory با prefix امن
            upload_results = storage_manager.upload_directory(
                streaming_dir, streaming_prefix)

            # بررسی موفقیت آپلود
            failed_uploads = [k for k, v in upload_results.items() if not v]
            if failed_uploads:
                logger.warning(
                    f"Failed to upload some streaming files: {failed_uploads}")

            # HLS master URL - استفاده از encrypted media_id
            hls_master_path = f"{streaming_prefix}/master.m3u8"

            results["hls_manifest_url"] = storage_manager.get_object_url(
                hls_master_path)

            # اطلاعات variants - EXACT مطابق worker_exact_test.py
            results["variants"] = []
            for variant in streaming_results.get("variants", []):
                quality = variant["quality"]

                # تولید مسیرهای امن برای init و playlist
                init_path = f"{streaming_prefix}/{quality}/init.mp4"
                playlist_path = f"{streaming_prefix}/{quality}/playlist.m3u8"

                variant_info = {
                    "quality": quality,
                    "maxrate": variant.get("maxrate", "1000k"),
                    "crf": variant.get("crf", 26),
                    "encoder": variant.get("encoder", "libx264"),
                    "resolution": variant["resolution"],
                    "file_size": variant["total_size"],
                    "segment_count": variant["segment_count"],
                    "format": variant["format"],
                    "segment_duration": variant["segment_duration"],
                    "init_file_url": storage_manager.get_object_url(init_path),
                    "playlist_url": storage_manager.get_object_url(playlist_path)
                }
                results["variants"].append(variant_info)

            # HLS Info
            results["hls"] = {
                "master_playlist": hls_master_path,
                "format": "fmp4",
                "variants_count": len(results["variants"]),
                "segment_duration": streaming_results.get("segment_duration", 3)
            }

            return results

        except Exception as e:
            logger.error(f"Error results: {e}")
            raise

    async def delete_original_file(self, original_path: str, media_id: int) -> bool:
        """
        حذف فایل اصلی و directory اصلی پس از پردازش موفقیت‌آمیز

        Args:
            original_path: مسیر فایل اصلی در object storage
            media_id: شناسه media

        Returns:
            bool: True اگر حذف موفقیت‌آمیز باشد
        """
        try:
            logger.info(
                f"🗑️ Deleting original file for media {media_id}: {original_path}")

            # حذف فایل اصلی از object storage
            file_deleted = storage_manager.delete_file(original_path)

            # استخراج مسیر directory اصلی
            original_dir = f"media/{media_id}/original/"

            # حذف directory اصلی (اگر خالی باشد)
            directory_deleted = storage_manager.delete_directory(original_dir)

            if file_deleted:
                logger.info(
                    f"✅ Successfully deleted original file for media {media_id}")

                if directory_deleted:
                    logger.info(
                        f"✅ Successfully deleted original directory for media {media_id}: {original_dir}")
                else:
                    logger.info(
                        f"ℹ️ Original directory not empty or already deleted for media {media_id}: {original_dir}")

                return True
            else:
                logger.warning(
                    f"⚠️ Failed to delete original file for media {media_id}: {original_path}")
                return False

        except Exception as e:
            logger.error(
                f"❌ Error deleting original file for media {media_id}: {e}")
            return False


# Global instance
video_processor = VideoProcessor()
