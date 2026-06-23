"""Minimal User model used by media workers."""
from typing import Optional

from sqlalchemy import BigInteger, Integer, String
from sqlalchemy.orm import Mapped, mapped_column

from services.media_service.models.postgres_models import Base


class User(Base):
    __tablename__ = "users"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    posts_count: Mapped[int] = mapped_column(Integer, default=0)
    thumbnail_path: Mapped[Optional[str]] = mapped_column(String(1024), nullable=True)
