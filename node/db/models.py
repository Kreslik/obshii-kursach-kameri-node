"""Модели по ER-диаграмме: Cameras, Zones, Detections, Shutdown_logs."""
import uuid
from datetime import datetime
from typing import List, Optional

from sqlalchemy import JSON, Boolean, DateTime, Float, ForeignKey, Index, String
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column, relationship


class Base(DeclarativeBase):
    pass


def new_uuid() -> str:
    return str(uuid.uuid4())


class Camera(Base):
    __tablename__ = "cameras"

    id: Mapped[int] = mapped_column(primary_key=True)
    name: Mapped[str] = mapped_column(String(100), unique=True)
    rtsp_url: Mapped[str] = mapped_column(String(500))  # RTSP-адрес (для тестов можно путь к видеофайлу)
    is_active: Mapped[bool] = mapped_column(Boolean, default=True)
    status: Mapped[str] = mapped_column(String(20), default="offline")  # online / offline
    last_frame_time: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)

    zones: Mapped[List["Zone"]] = relationship(back_populates="camera", cascade="all, delete-orphan")


class Zone(Base):
    __tablename__ = "zones"

    id: Mapped[int] = mapped_column(primary_key=True)
    camera_id: Mapped[int] = mapped_column(ForeignKey("cameras.id", ondelete="CASCADE"))
    name: Mapped[str] = mapped_column(String(100))
    # [[[x, y], [x, y], ...], ...] - список полигонов, координаты нормированы 0..1
    polygons: Mapped[list] = mapped_column(JSON)

    camera: Mapped[Camera] = relationship(back_populates="zones")


class Detection(Base):
    __tablename__ = "detections"

    # UUID создаётся на узле; по нему центр отсеивает повторную доставку одного и того же события
    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=new_uuid)
    camera_id: Mapped[int] = mapped_column(ForeignKey("cameras.id"))
    zone_id: Mapped[Optional[int]] = mapped_column(ForeignKey("zones.id", ondelete="SET NULL"), nullable=True)
    detected_time: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    person_count: Mapped[int]
    confidence: Mapped[float] = mapped_column(Float)
    # ключ снимка в MinIO центра; снимок лежит в памяти узла, пока не будет залит туда
    frame_key: Mapped[Optional[str]] = mapped_column(String(300), nullable=True)
    is_alert: Mapped[bool] = mapped_column(Boolean)
    is_sended: Mapped[bool] = mapped_column(Boolean, default=False)

    __table_args__ = (Index("ix_detections_unsent", "is_sended", "is_alert", "detected_time"),)


class ShutdownLog(Base):
    """Камера выключилась (viable = false) или включилась снова (viable = true). Уходит в центр сообщением в Kafka."""

    __tablename__ = "shutdown_logs"

    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=new_uuid)
    camera_id: Mapped[int] = mapped_column(ForeignKey("cameras.id"))
    time: Mapped[datetime] = mapped_column(DateTime(timezone=True))  # когда камера выключилась / включилась
    # Поля viable и is_sended добавлены сверх диаграммы: viable входит в сообщение центру, а is_sended нужен,
    # чтобы доотправлять лог, пока центр недоступен.
    viable: Mapped[bool] = mapped_column(Boolean)  # true - камера включилась, false - выключилась
    is_sended: Mapped[bool] = mapped_column(Boolean, default=False)

    __table_args__ = (Index("ix_shutdown_logs_unsent", "is_sended", "time"),)
