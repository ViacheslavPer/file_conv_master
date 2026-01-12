from sqlalchemy.ext.asyncio import AsyncAttrs
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column
from sqlalchemy import String, Integer, Text, Enum, TIMESTAMP, Boolean, UniqueConstraint
import enum
from datetime import datetime

class StatusEnum(str, enum.Enum):
    queued = "queued"
    in_progress = "in_progress"
    done = "done"
    failed = "failed"

class Base(AsyncAttrs, DeclarativeBase):
    pass

class Task(Base):
    __tablename__ = "tasks"
    __table_args__ = (
        UniqueConstraint('relative_path', name='uq_task_relative_path'),
    )

    id: Mapped[str] = mapped_column(String, primary_key=True)
    relative_path: Mapped[str] = mapped_column(Text, nullable=False)
    source_path: Mapped[str] = mapped_column(Text, nullable=False)
    working_path: Mapped[str] = mapped_column(Text, nullable=True)
    source_md5: Mapped[str] = mapped_column(String(32), nullable=True)
    status: Mapped[StatusEnum] = mapped_column(Enum(StatusEnum), default=StatusEnum.queued)
    assigned_to: Mapped[str] = mapped_column(String, nullable=True)
    assigned_at: Mapped[datetime] = mapped_column(TIMESTAMP, nullable=True)
    retry_count: Mapped[int] = mapped_column(Integer, default=0)
    md5_conflict: Mapped[bool] = mapped_column(Boolean, default=False)
    created_at: Mapped[datetime] = mapped_column(TIMESTAMP, default=datetime.utcnow)
    updated_at: Mapped[datetime] = mapped_column(TIMESTAMP, default=datetime.utcnow, onupdate=datetime.utcnow)
