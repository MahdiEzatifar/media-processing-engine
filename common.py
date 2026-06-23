"""
Shared ID encryption utilities for media workers.
Uses Hashids for reversible, URL-safe public identifiers.
"""
import os
from functools import lru_cache
from typing import Optional

from hashids import Hashids


@lru_cache(maxsize=1)
def _get_hashids(prefix: str = "") -> Hashids:
    salt = os.getenv("ID_ENCRYPTION_SALT", "local-haladecor-dev-salt")
    min_length = int(os.getenv("ID_ENCRYPTION_MIN_LENGTH", "8"))
    alphabet = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ1234567890"
    return Hashids(salt=salt + prefix, min_length=min_length, alphabet=alphabet)


def encrypt_media_public_id(media_id: int) -> str:
    return _get_hashids("media").encode(media_id)


def decrypt_media_public_id(encrypted_id: str) -> Optional[int]:
    decoded = _get_hashids("media").decode(encrypted_id)
    return decoded[0] if decoded else None


def encrypt_public_id(value: int) -> str:
    return _get_hashids("user").encode(value)


def decrypt_public_id(encrypted_id: str) -> Optional[int]:
    decoded = _get_hashids("user").decode(encrypted_id)
    return decoded[0] if decoded else None
