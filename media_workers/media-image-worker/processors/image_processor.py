import os
import logging
import asyncio
import tempfile
import shutil
from typing import Dict, List, Optional, Tuple, Any
from datetime import datetime, timezone
from PIL import Image, ImageOps, ExifTags
from io import BytesIO

from utils.storage import storage_manager
from utils.gpu_detector import gpu_detector
from utils.secure_naming import generate_secure_filename, generate_secure_path

logger = logging.getLogger(__name__)

# Try to register HEIF opener with Pillow (optional)
try:
    import pillow_heif
    pillow_heif.register_heif_opener()
except ImportError:
    pass  # HEIF support not available


class ImageProcessor:
    """
    کلاس پردازش تصاویر - تولید سایزهای مختلف و بهینه‌سازی
    """

    def __init__(self):
        self.jpeg_quality = int(os.getenv("JPEG_QUALITY", "85"))
        self.webp_quality = int(os.getenv("WEBP_QUALITY", "80"))
        self.png_compression = int(os.getenv("PNG_COMPRESSION", "6"))
        self.processing_timeout = int(
            os.getenv("PROCESSING_TIMEOUT", "300"))  # 5 minutes

        # تنظیم سایزهای بهینه - فقط سایزهای ضروری
        self.thumbnail_size = (300, 300)  # بهترین کیفیت thumbnail
        self.feed_size = (600, 600)       # کیفیت متوسط feed
        # detail به صورت شرطی تعیین می‌شود

        # فرمت‌های پشتیبانی شده - whitelist دقیق
        self.supported_formats = {'JPEG', 'PNG', 'WEBP', 'TIFF', 'BMP', 'GIF'}

    def should_generate_detail(self, original_width: int, original_height: int) -> bool:
        """تشخیص اینکه آیا باید detail تولید کرد"""
        # فقط اگر عکس به اندازه کافی بزرگ باشد
        return min(original_width, original_height) >= 400

    def get_optimal_detail_size(self, original_width: int, original_height: int) -> Optional[Tuple[int, int]]:
        """دریافت سایز بهینه detail"""
        if not self.should_generate_detail(original_width, original_height):
            return None

        # اگر عکس خیلی بزرگ است، محدود به 1200 کن (بالاترین کیفیت)
        if max(original_width, original_height) > 1200:
            # حفظ aspect ratio
            if original_width > original_height:
                return (1200, int(1200 * original_height / original_width))
            else:
                return (int(1200 * original_width / original_height), 1200)

        # اگر عکس متوسط است، همان سایز اصلی را نگه دار
        return (original_width, original_height)

    def _init_processing_method(self):
        """تشخیص روش پردازش بهینه"""
        self.processing_method = gpu_detector.get_optimal_image_processing_method()
        self.use_gpu = gpu_detector.should_use_gpu_for_images()

        logger.debug(f"Image processing method: {self.processing_method}")

        # تنظیم GPU libraries
        self.gpu_cv2 = None
        self.cupy = None

        # Initialize processing method
        self._init_processing_method()

        if self.use_gpu:
            self._init_gpu_libraries()

    def _init_gpu_libraries(self):
        """راه‌اندازی کتابخانه‌های GPU"""
        try:
            if self.processing_method["method"] == "cuda":
                # تلاش برای import CuPy
                try:
                    import cupy as cp
                    self.cupy = cp
                    logger.debug("CuPy initialized for GPU image processing")
                except ImportError:
                    pass  # CuPy not available

                # تلاش برای OpenCV CUDA
                try:
                    import cv2
                    if cv2.cuda.getCudaEnabledDeviceCount() > 0:
                        self.gpu_cv2 = cv2
                        logger.debug("OpenCV CUDA initialized")
                    else:
                        pass  # OpenCV CUDA not available
                except ImportError:
                    pass  # OpenCV not available

            elif self.processing_method["method"] == "opencl":
                try:
                    import cv2
                    if cv2.ocl.haveOpenCL():
                        cv2.ocl.setUseOpenCL(True)
                        self.gpu_cv2 = cv2
                        logger.debug("OpenCV OpenCL initialized")
                    else:
                        pass  # OpenCV OpenCL not available
                except ImportError:
                    pass  # OpenCV not available

        except Exception as e:
            logger.debug(f"GPU initialization failed, using CPU: {e}")
            self.use_gpu = False

    def _parse_sizes(self, sizes_str: str) -> List[Tuple[int, int]]:
        """پارس کردن سایزها از string"""
        sizes = []
        for size_str in sizes_str.split(','):
            try:
                width, height = map(int, size_str.strip().split('x'))
                sizes.append((width, height))
            except ValueError:
                logger.warning(f"Invalid size format: {size_str}")
        return sizes

    async def process_image(
        self,
        media_id: int,
        original_path: str,
        progress_callback: Optional[callable] = None,
        is_video_cover: bool = False,
        thumbnail_upload_callback: Optional[callable] = None,
        is_story: bool = False,
        is_profile: bool = False,
        storage_token: Optional[str] = None
    ) -> Dict[str, Any]:
        """
        پردازش کامل تصویر

        Args:
            media_id: شناسه media
            original_path: مسیر فایل اصلی در object storage
            progress_callback: تابع callback برای گزارش progress
            is_video_cover: آیا این تصویر کاور ویدیو است

        Returns:
            Dict حاوی اطلاعات فایل‌های تولید شده
        """
        temp_dir = None
        try:
            # ایجاد directory موقت
            temp_dir = os.path.join(
                storage_manager.temp_dir, f"media_{media_id}")
            os.makedirs(temp_dir, exist_ok=True)

            # دانلود فایل اصلی
            if progress_callback:
                await progress_callback(10, "Selecting original image...")

            original_filename = os.path.basename(original_path)
            local_original = os.path.join(temp_dir, original_filename)

            if not storage_manager.download_file(original_path, local_original):
                raise Exception("Failed to Selecting original image")

            if progress_callback:
                await progress_callback(20, "Selecting completed, analyzing image...")

            # تحلیل تصویر
            image_info = await self._analyze_image(local_original)
            logger.debug(f"Image info for media {media_id}: {image_info}")

            if progress_callback:
                await progress_callback(30, "Image analysis completed, processing variants...")

            # پردازش سایزهای مختلف
            if is_profile:
                # برای پروفایل فقط thumbnail تولید کن
                variants = await self._process_profile_variants(
                    local_original,
                    temp_dir,
                    media_id,
                    image_info,
                    progress_callback,
                    thumbnail_upload_callback
                )
            elif is_video_cover:
                # برای کاور ویدیو فقط feed تولید کن
                variants = await self._process_video_cover_variants(
                    local_original,
                    temp_dir,
                    media_id,
                    image_info,
                    progress_callback,
                    thumbnail_upload_callback
                )
            else:
                # برای تصاویر عادی تمام سایزها را تولید کن
                variants = await self._process_image_variants(
                    local_original,
                    temp_dir,
                    media_id,
                    image_info,
                    progress_callback,
                    thumbnail_upload_callback
                )

            # آپلود فایل‌ها
            if progress_callback:
                await progress_callback(80, "processed images...")

            # برای profile، upload_results خالی است چون thumbnail قبلاً آپلود شده
            if is_profile:
                upload_results = {
                    "variants": [],
                    "thumbnails": []
                }
            else:
                upload_results = await self._upload_results(
                    temp_dir,
                    media_id,
                    variants,
                    is_video_cover,
                    is_story,
                    storage_token
                )

            if progress_callback:
                await progress_callback(100, "Image processing completed successfully")

            return {
                "success": True,
                "image_info": image_info,
                "variants": upload_results.get("variants", []),
                "thumbnails": upload_results.get("thumbnails", [])
            }

        except Exception as e:
            logger.error(f"Error processing image {media_id}: {e}")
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
                    logger.debug(f"Cleaned up temp directory: {temp_dir}")
                except Exception as e:
                    pass  # Ignore cleanup errors

    async def _analyze_image(self, image_path: str) -> Dict[str, Any]:
        """تحلیل فایل تصویر"""
        try:
            with Image.open(image_path) as img:
                # اطلاعات پایه
                width, height = img.size
                format_name = img.format
                mode = img.mode

                # EXIF data
                exif_data = {}
                if hasattr(img, '_getexif') and img._getexif():
                    exif = img._getexif()
                    if exif:
                        for tag_id, value in exif.items():
                            tag = ExifTags.TAGS.get(tag_id, tag_id)
                            if isinstance(value, (str, int, float)):
                                exif_data[tag] = value

                # محاسبه aspect ratio
                aspect_ratio = width / height if height > 0 else 1.0

                # تشخیص orientation
                orientation = self._get_orientation(img)

                # حجم فایل
                file_size = os.path.getsize(image_path)

                return {
                    "width": width,
                    "height": height,
                    "format": format_name,
                    "mode": mode,
                    "aspect_ratio": aspect_ratio,
                    "orientation": orientation,
                    "file_size": file_size,
                    "exif_data": exif_data,
                    "has_transparency": mode in ('RGBA', 'LA') or 'transparency' in img.info
                }

        except Exception as e:
            logger.error(f"Error analyzing image: {e}")
            raise

    def _get_orientation(self, img: Image.Image) -> str:
        """تشخیص orientation تصویر"""
        try:
            if hasattr(img, '_getexif') and img._getexif():
                exif = img._getexif()
                if exif:
                    orientation = exif.get(0x0112, 1)  # Orientation tag
                    if orientation in [3, 4]:
                        return "upside_down"
                    elif orientation in [5, 6]:
                        return "rotated_right"
                    elif orientation in [7, 8]:
                        return "rotated_left"

            width, height = img.size
            if width > height:
                return "landscape"
            elif height > width:
                return "portrait"
            else:
                return "square"

        except Exception:
            return "unknown"

    async def _process_image_variants(
        self,
        image_path: str,
        temp_dir: str,
        media_id: int,
        image_info: Dict[str, Any],
        progress_callback: Optional[callable] = None,
        thumbnail_upload_callback: Optional[callable] = None
    ) -> Dict[str, List[Dict[str, Any]]]:
        """پردازش سایزهای مختلف تصویر"""

        variants = {
            "thumbnails": [],
            "feed": [],
            "detail": []
        }

        try:
            with Image.open(image_path) as original_img:
                # تصحیح orientation
                original_img = ImageOps.exif_transpose(original_img)

                # تبدیل به RGB اگر لازم باشد
                if original_img.mode in ('RGBA', 'LA'):
                    # حفظ transparency برای PNG، تبدیل به سفید برای JPEG
                    pass
                elif original_img.mode not in ('RGB', 'RGBA', 'LA'):
                    original_img = original_img.convert('RGB')

                # محاسبه تعداد کل variants - فقط سایزهای ضروری
                all_sizes = []

                # Thumbnail - همیشه تولید شود
                all_sizes.append((*self.thumbnail_size, "thumb"))

                # Feed - همیشه تولید شود
                all_sizes.append((*self.feed_size, "feed"))

                # Detail - فقط اگر عکس به اندازه کافی بزرگ باشد
                original_width, original_height = original_img.size
                detail_size = self.get_optimal_detail_size(
                    original_width, original_height)
                if detail_size:
                    all_sizes.append((*detail_size, "detail"))

                total_variants = len(all_sizes)
                processed = 0

                # پردازش همه سایزها
                for width, height, variant_type in all_sizes:
                    if progress_callback:
                        # محاسبه progress دقیق: 30% تا 80% برای پردازش variants
                        progress = 30 + (50 * processed / total_variants)
                        await progress_callback(progress, f"Processing {variant_type} {width}x{height}...")

                    variant = await self._create_variant(
                        original_img, width, height, temp_dir, media_id, variant_type
                    )
                    if variant:
                        if variant_type in variants:
                            variants[variant_type].append(variant)
                        else:
                            variants[variant_type] = [variant]

                        # آپلود فوری thumbnail اگر thumb باشد
                        if variant_type == "thumb" and thumbnail_upload_callback:
                            try:
                                await thumbnail_upload_callback(variant["file_path"])
                                logger.info(
                                    f"✅ Thumbnail uploaded immediately for media {media_id}")
                            except Exception as e:
                                logger.error(
                                    f"Error thumbnail immediately: {e}")

                    processed += 1

                return variants

        except Exception as e:
            logger.error(f"Error processing image variants: {e}")
            raise

    def _resize_with_gpu(self, image_array, new_width: int, new_height: int):
        """تغییر اندازه با GPU"""
        try:
            if self.gpu_cv2 and self.processing_method["method"] == "cuda":
                # استفاده از OpenCV CUDA
                gpu_img = self.gpu_cv2.cuda_GpuMat()
                gpu_img.upload(image_array)

                gpu_resized = self.gpu_cv2.cuda.resize(
                    gpu_img, (new_width, new_height), interpolation=self.gpu_cv2.INTER_LANCZOS4)

                result = gpu_resized.download()
                return result

            elif self.gpu_cv2 and self.processing_method["method"] == "opencl":
                # استفاده از OpenCV OpenCL
                umat_img = self.gpu_cv2.UMat(image_array)
                resized = self.gpu_cv2.resize(
                    umat_img, (new_width, new_height), interpolation=self.gpu_cv2.INTER_LANCZOS4)
                return resized.get()

            elif self.cupy:
                # استفاده از CuPy
                gpu_array = self.cupy.asarray(image_array)
                # CuPy resize implementation
                # Note: نیاز به cupyx.scipy.ndimage.zoom یا custom kernel
                return self.cupy.asnumpy(gpu_array)  # placeholder

        except Exception as e:
            logger.debug(f"GPU resize failed, falling back to CPU: {e}")

        return None

    async def _create_variant(
        self,
        original_img: Image.Image,
        target_width: int,
        target_height: int,
        temp_dir: str,
        media_id: int,
        variant_type: str,
        is_profile: bool = False
    ) -> Optional[Dict[str, Any]]:
        """ایجاد یک variant از تصویر - Instagram/Pinterest style بدون padding"""
        try:
            original_width, original_height = original_img.size
            original_aspect = original_width / original_height
            target_aspect = target_width / target_height

            # استراتژی Smart crop بدون padding سیاه
            if variant_type == "thumb":
                # برای سایزهای کوچک - crop مربعی (Instagram style)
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
                    # غیرمربعی - scale و crop
                    if original_aspect > target_aspect:
                        # تصویر عریض‌تر - crop عرض
                        scale_factor = target_height / original_height
                        new_width = int(original_width * scale_factor)
                        temp_resized = original_img.resize(
                            (new_width, target_height), Image.Resampling.LANCZOS)

                        # crop از مرکز
                        left = (new_width - target_width) // 2
                        resized_img = temp_resized.crop(
                            (left, 0, left + target_width, target_height))
                    else:
                        # تصویر بلندتر - crop ارتفاع
                        scale_factor = target_width / original_width
                        new_height = int(original_height * scale_factor)
                        temp_resized = original_img.resize(
                            (target_width, new_height), Image.Resampling.LANCZOS)

                        # crop از مرکز
                        top = (new_height - target_height) // 2
                        resized_img = temp_resized.crop(
                            (0, top, target_width, top + target_height))
            else:
                # برای feed و detail - حفظ aspect ratio (Pinterest style)
                if original_aspect > target_aspect:
                    # عرض محدود کننده است
                    new_width = target_width
                    new_height = int(target_width / original_aspect)
                else:
                    # ارتفاع محدود کننده است
                    new_height = target_height
                    new_width = int(target_height * original_aspect)

                # اگر سایز جدید بزرگتر از اصلی باشد، از اصلی استفاده کن
                if new_width > original_width or new_height > original_height:
                    new_width = original_width
                    new_height = original_height

                resized_img = original_img.resize(
                    (new_width, new_height), Image.Resampling.LANCZOS)

            # resized_img قبلاً محاسبه شده در بالا

            # تعیین فرمت بهینه - Instagram/Pinterest style
            has_transparency = original_img.mode in (
                'RGBA', 'LA') or 'transparency' in original_img.info

            # انتخاب هوشمند فرمت بر اساس variant type و browser support
            if variant_type == "thumb":
                # سایزهای کوچک - WebP برای فشرده‌سازی بهتر
                if has_transparency:
                    format_ext = "webp"
                    mime_type = "image/webp"
                    save_kwargs = {"optimize": True,
                                   "quality": self.webp_quality, "method": 6}
                else:
                    format_ext = "webp"
                    mime_type = "image/webp"
                    save_kwargs = {"optimize": True,
                                   "quality": self.webp_quality, "method": 6}
                    # تبدیل به RGB
                    if resized_img.mode != 'RGB':
                        resized_img = resized_img.convert('RGB')
            else:  # feed و detail
                # سایزهای بزرگ - JPEG progressive برای loading سریع‌تر
                if has_transparency:
                    format_ext = "png"
                    mime_type = "image/png"
                    save_kwargs = {"optimize": True,
                                   "compress_level": self.png_compression}
                else:
                    format_ext = "jpg"
                    mime_type = "image/jpeg"
                    # کیفیت بالاتر برای detail
                    if variant_type == "detail":
                        quality = 90  # کیفیت 90% برای detail
                    else:
                        quality = self.jpeg_quality
                    save_kwargs = {"optimize": True,
                                   "quality": quality, "progressive": True}
                    # تبدیل به RGB
                    if resized_img.mode != 'RGB':
                        resized_img = resized_img.convert('RGB')

            # اطلاعات نهایی تصویر
            final_width, final_height = resized_img.size

            # نام فایل - استفاده از encrypted media_id برای امنیت
            filename = generate_secure_filename(
                media_id=media_id,
                variant_type=variant_type,
                width=final_width,
                height=final_height,
                format_ext=format_ext,
                is_profile=is_profile
            )
            file_path = os.path.join(temp_dir, filename)

            # ذخیره فایل
            resized_img.save(file_path, **save_kwargs)

            # اطلاعات variant
            file_size = os.path.getsize(file_path)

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
                f"Error creating variant {variant_type} {target_width}x{target_height}: {e}")
            return None

    async def _upload_results(
        self,
        temp_dir: str,
        media_id: int,
        variants: Dict[str, List[Dict[str, Any]]],
        is_video_cover: bool = False,
        is_story: bool = False,
        storage_token: Optional[str] = None
    ) -> Dict[str, Any]:
        """آپلود فایل‌های نهایی"""
        results = {
            "variants": [],
            "thumbnails": []
        }

        try:
            # تعیین prefix برای مسیر (stories یا media)
            path_prefix = "stories" if is_story else "media"

            # جمع‌آوری همه variants
            all_variants = []
            for variant_type, type_variants in variants.items():
                all_variants.extend(type_variants)

            for variant in all_variants:
                if not variant or "file_path" not in variant:
                    continue

                file_path = variant["file_path"]
                if not os.path.exists(file_path):
                    continue

                # تعیین مسیر در object storage - استفاده از encrypted media_id برای امنیت
                variant_type = variant["type"]
                filename = variant["filename"]

                # ساختار بهینه برای CDN با encrypted media_id
                object_key = generate_secure_path(
                    media_id=media_id,
                    variant_type=variant_type,
                    filename=filename,
                    is_story=is_story,
                    encrypted_id=storage_token
                )

                # بررسی اینکه آیا قبلاً آپلود شده یا نه
                already_uploaded = False
                if variant_type == "thumb" or (variant_type == "feed" and is_video_cover):
                    # بررسی وجود فایل در object storage
                    try:
                        if storage_manager.file_exists(object_key):
                            already_uploaded = True
                            logger.info(
                                f"✅ {variant_type} already uploaded for media {media_id}: {object_key}")
                    except Exception:
                        pass  # اگر خطا در بررسی وجود فایل، آپلود کن

                # آپلود فایل فقط اگر قبلاً آپلود نشده باشد
                if not already_uploaded:
                    if storage_manager.upload_file(file_path, object_key, variant["mime_type"]):
                        logger.info(
                            f"✅ Uploaded {variant_type} for media {media_id}: {object_key}")
                    else:
                        logger.error(
                            f"❌ Failed to upload {variant_type}: {object_key}")
                        continue

                # اضافه کردن اطلاعات variant به نتایج
                variant_info = {
                    "size": f"{variant['width']}x{variant['height']}",
                    "type": variant_type,
                    "width": variant["width"],
                    "height": variant["height"],
                    "format": variant["format"],
                    "file_size": variant["file_size"],
                    "file_path": object_key,
                    "file_url": storage_manager.get_object_url(object_key)
                }

                results["variants"].append(variant_info)

                # اضافه کردن به thumbnails اگر thumb باشد
                if variant_type == "thumb":
                    results["thumbnails"].append(variant_info)

            return results

        except Exception as e:
            logger.error(f"Error results: {e}")
            raise

    async def _process_profile_variants(
        self,
        image_path: str,
        temp_dir: str,
        user_id: int,
        image_info: Dict[str, Any],
        progress_callback: Optional[callable] = None,
        thumbnail_upload_callback: Optional[callable] = None
    ) -> Dict[str, List[Dict[str, Any]]]:
        """پردازش پروفایل - فقط thumbnail تولید می‌شود"""

        variants = {
            "thumbnails": [],
            "feed": [],
            "detail": []
        }

        try:
            with Image.open(image_path) as original_img:
                # تصحیح orientation
                original_img = ImageOps.exif_transpose(original_img)

                # تبدیل به RGB اگر لازم باشد
                if original_img.mode in ('RGBA', 'LA'):
                    pass
                elif original_img.mode not in ('RGB', 'RGBA', 'LA'):
                    original_img = original_img.convert('RGB')

                # فقط thumbnail تولید می‌شود
                width, height = self.thumbnail_size

                if progress_callback:
                    await progress_callback(40, "Generating profile thumbnail...")

                # ایجاد thumbnail
                thumbnail = await self._create_variant(
                    original_img,
                    width,
                    height,
                    temp_dir,
                    user_id,
                    "thumb",
                    is_profile=True  # برای profile از مسیر profiles استفاده می‌شود
                )

                if thumbnail:
                    variants["thumbnails"].append(thumbnail)

                    # فراخوانی callback برای آپلود فوری (مسیر profiles در callback تنظیم می‌شود)
                    if thumbnail_upload_callback:
                        # اگر callback async است، await کنیم
                        if asyncio.iscoroutinefunction(thumbnail_upload_callback):
                            await thumbnail_upload_callback(thumbnail["file_path"])
                        else:
                            thumbnail_upload_callback(thumbnail["file_path"])

                    if progress_callback:
                        await progress_callback(60, "Profile thumbnail generated")

                return variants

        except Exception as e:
            logger.error(f"Error processing profile variants: {e}")
            raise

    async def _process_video_cover_variants(
        self,
        image_path: str,
        temp_dir: str,
        media_id: int,
        image_info: Dict[str, Any],
        progress_callback: Optional[callable] = None,
        thumbnail_upload_callback: Optional[callable] = None
    ) -> Dict[str, List[Dict[str, Any]]]:
        """پردازش کاور ویدیو - تولید thumbnail و feed"""

        variants = {
            "thumbnails": [],
            "feed": [],
            "detail": []
        }

        try:
            with Image.open(image_path) as original_img:
                # تصحیح orientation
                original_img = ImageOps.exif_transpose(original_img)

                # تبدیل به RGB اگر لازم باشد
                if original_img.mode in ('RGBA', 'LA'):
                    # حفظ transparency برای PNG، تبدیل به سفید برای JPEG
                    pass
                elif original_img.mode not in ('RGB', 'RGBA', 'LA'):
                    original_img = original_img.convert('RGB')

                # تولید thumbnail برای کاور ویدیو
                if progress_callback:
                    await progress_callback(40, f"Processing video cover thumbnail variant...")

                thumb_width, thumb_height = self.thumbnail_size
                thumb_variant = await self._create_variant(
                    original_img,
                    thumb_width,
                    thumb_height,
                    temp_dir,
                    media_id,
                    "thumb"
                )

                if thumb_variant:
                    variants["thumbnails"].append(thumb_variant)
                    logger.info(
                        f"✅ Thumbnail variant created for video cover {media_id}")

                # تولید feed برای کاور ویدیو
                if progress_callback:
                    await progress_callback(70, f"Processing video cover feed variant...")

                feed_width, feed_height = self.feed_size
                feed_variant = await self._create_variant(
                    original_img,
                    feed_width,
                    feed_height,
                    temp_dir,
                    media_id,
                    "feed"
                )

                if feed_variant:
                    variants["feed"].append(feed_variant)
                    logger.info(
                        f"✅ Feed variant created for video cover {media_id}")

                    # آپلود فوری feed variant برای کاور ویدیو
                    if thumbnail_upload_callback:
                        try:
                            await thumbnail_upload_callback(feed_variant["file_path"])
                            logger.info(
                                f"✅ Video cover uploaded immediately for media {media_id}")
                        except Exception as e:
                            logger.error(f"Error video cover immediately: {e}")

                return variants

        except Exception as e:
            logger.error(f"Error processing video cover variants: {e}")
            raise


# Global instance
image_processor = ImageProcessor()
