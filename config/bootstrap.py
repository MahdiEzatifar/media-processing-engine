"""Bootstrap project paths and environment variables."""
import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent


def setup_project_env() -> Path:
    """Add project root to sys.path and load .env files (local first)."""
    root_str = str(PROJECT_ROOT)
    if root_str not in sys.path:
        sys.path.insert(0, root_str)
    return PROJECT_ROOT
