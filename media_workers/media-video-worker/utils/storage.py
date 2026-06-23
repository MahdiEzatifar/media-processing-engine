"""Re-export shared storage manager for local/S3 operation."""
import os
import sys

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..", "..")))

from shared.storage import StorageManager, storage_manager

__all__ = ["StorageManager", "storage_manager"]
