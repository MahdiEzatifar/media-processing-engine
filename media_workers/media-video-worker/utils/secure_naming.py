"""
Utility functions for generating secure, non-guessable file names and paths
using encrypted IDs instead of clear media_id/user_id
"""
import os
import uuid
from typing import Optional

# Import encryption functions from common
import sys
sys.path.append(os.path.join(os.path.dirname(os.path.abspath(__file__)), '../../../'))
from common import encrypt_media_public_id, encrypt_public_id


def generate_secure_filename(
    media_id: int,
    variant_type: str,
    width: int,
    height: int,
    format_ext: str,
    is_profile: bool = False
) -> str:
    """
    Generate a secure, non-guessable filename using encrypted media_id
    
    Args:
        media_id: Media ID (will be encrypted)
        variant_type: Type of variant (thumb, feed, detail)
        width: Image width
        height: Image height
        format_ext: File extension (webp, jpg, etc.)
        is_profile: Whether this is a profile image
        
    Returns:
        Secure filename like: media_AbC123XyZ_thumb_300x300.webp
    """
    # Encrypt media_id to get a secure, non-guessable identifier
    encrypted_id = encrypt_media_public_id(media_id)
    
    # Generate filename with encrypted ID
    prefix = "profile" if is_profile else "media"
    filename = f"{prefix}_{encrypted_id}_{variant_type}_{width}x{height}.{format_ext}"
    
    return filename


def generate_secure_path(
    media_id: int,
    variant_type: str,
    filename: str,
    is_story: bool = False,
    encrypted_id: Optional[str] = None
) -> str:
    """
    Generate a secure path using encrypted media_id
    
    Args:
        media_id: Media ID (will be encrypted)
        variant_type: Type of variant (thumb, feed, detail, streaming, original)
        filename: Filename (already secure)
        is_story: Whether this is a story
        
    Returns:
        Secure path like: media/AbC123XyZ/thumbs/media_AbC123XyZ_thumb_300x300.webp
    """
    # Encrypt media_id for path
    encrypted_id = encrypted_id or encrypt_media_public_id(media_id)
    
    # Determine path prefix
    path_prefix = "stories" if is_story else "media"
    
    # Build secure path
    if variant_type == "thumb":
        path = f"{path_prefix}/{encrypted_id}/thumbs/{filename}"
    elif variant_type == "feed":
        path = f"{path_prefix}/{encrypted_id}/feed/{filename}"
    elif variant_type == "detail":
        path = f"{path_prefix}/{encrypted_id}/detail/{filename}"
    elif variant_type == "streaming":
        path = f"{path_prefix}/{encrypted_id}/streaming/{filename}"
    elif variant_type == "original":
        path = f"{path_prefix}/{encrypted_id}/original/{filename}"
    else:
        # Default to base path
        path = f"{path_prefix}/{encrypted_id}/{filename}"
    
    return path


def generate_secure_hls_path(
    media_id: int,
    filename: str,
    quality: Optional[str] = None,
    is_story: bool = False
) -> str:
    """
    Generate secure HLS path using encrypted media_id
    
    Args:
        media_id: Media ID (will be encrypted)
        filename: Filename (e.g., master.m3u8, init.mp4, playlist.m3u8)
        quality: Quality variant (e.g., 1080p, 720p) - optional
        is_story: Whether this is a story
        
    Returns:
        Secure path like: media/AbC123XyZ/streaming/1080p/playlist.m3u8
    """
    # Encrypt media_id for path
    encrypted_id = encrypt_media_public_id(media_id)
    
    # Determine path prefix
    path_prefix = "stories" if is_story else "media"
    
    # Build secure HLS path
    if quality:
        path = f"{path_prefix}/{encrypted_id}/streaming/{quality}/{filename}"
    else:
        path = f"{path_prefix}/{encrypted_id}/streaming/{filename}"
    
    return path


def extract_media_id_from_path(path: str) -> Optional[int]:
    """
    Extract media_id from a secure path by decrypting the encrypted ID
    
    Args:
        path: Secure path like: media/AbC123XyZ/thumbs/file.webp
        
    Returns:
        Decrypted media_id or None if extraction fails
    """
    try:
        from common import decrypt_media_public_id
        
        # Extract encrypted ID from path
        # Path format: media/AbC123XyZ/thumbs/file.webp or stories/AbC123XyZ/feed/file.jpg
        parts = path.split('/')
        if len(parts) < 2:
            return None
        
        # Second part should be the encrypted ID
        encrypted_id = parts[1]
        
        # Decrypt to get media_id
        media_id = decrypt_media_public_id(encrypted_id)
        return media_id
        
    except Exception:
        return None

