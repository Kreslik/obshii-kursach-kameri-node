"""Запросы к БД. Остальной код работает с БД только через эти функции (см. node/db/__init__.py)."""
from datetime import datetime
from typing import List, Optional

from sqlalchemy import func, select, update

from node.db.models import Camera, Detection, ShutdownLog, Zone
from node.db.session import session_scope


# ---------- камеры и зоны ----------

def get_active_cameras() -> List[Camera]:
    with session_scope() as s:
        return list(s.scalars(select(Camera).where(Camera.is_active.is_(True)).order_by(Camera.id)))


def get_zones(camera_id: int) -> List[Zone]:
    with session_scope() as s:
        return list(s.scalars(select(Zone).where(Zone.camera_id == camera_id).order_by(Zone.id)))


def touch_camera(camera_id: int, status: str, last_frame_time: Optional[datetime] = None) -> None:
    values = {"status": status}
    if last_frame_time is not None:
        values["last_frame_time"] = last_frame_time
    with session_scope() as s:
        s.execute(update(Camera).where(Camera.id == camera_id).values(**values))


# ---------- детекции ----------

def create_detections(rows: List[dict]) -> List[Detection]:
    """Создаёт записи одной транзакцией (все записи одного кадра появляются разом)."""
    with session_scope() as s:
        detections = [Detection(is_sended=False, **row) for row in rows]
        s.add_all(detections)
        s.flush()  # получаем id
        return detections


def get_unsent_detections(is_alert: bool, limit: int) -> List[Detection]:
    """Неотправленные детекции, старые первыми."""
    stmt = (
        select(Detection)
        .where(Detection.is_sended.is_(False), Detection.is_alert.is_(is_alert))
        .order_by(Detection.detected_time, Detection.id)
        .limit(limit)
    )
    with session_scope() as s:
        return list(s.scalars(stmt))


def mark_detection_sent(detection_id: str) -> None:
    with session_scope() as s:
        s.execute(update(Detection).where(Detection.id == detection_id).values(is_sended=True))


def count_unsent_by_frame_key(frame_key: str) -> int:
    """Сколько неотправленных записей ссылаются на этот снимок (один кадр может породить несколько записей)."""
    with session_scope() as s:
        stmt = select(func.count()).select_from(Detection).where(
            Detection.frame_key == frame_key, Detection.is_sended.is_(False)
        )
        return s.scalar(stmt) or 0


# ---------- логи "камера не отвечает" ----------

def create_shutdown_log(camera_id: int, time: datetime, viable: bool) -> ShutdownLog:
    with session_scope() as s:
        entry = ShutdownLog(camera_id=camera_id, time=time, viable=viable, is_sended=False)
        s.add(entry)
        s.flush()
        return entry


def get_unsent_shutdown_logs(limit: int) -> List[ShutdownLog]:
    """Неотправленные логи, старые первыми."""
    stmt = (
        select(ShutdownLog)
        .where(ShutdownLog.is_sended.is_(False))
        .order_by(ShutdownLog.time, ShutdownLog.id)
        .limit(limit)
    )
    with session_scope() as s:
        return list(s.scalars(stmt))


def get_last_viable(camera_id: int) -> Optional[bool]:
    """Что узел последним сообщил центру о камере: True - включена, False - выключена, None - ничего."""
    stmt = (
        select(ShutdownLog.viable)
        .where(ShutdownLog.camera_id == camera_id)
        .order_by(ShutdownLog.time.desc(), ShutdownLog.id.desc())
        .limit(1)
    )
    with session_scope() as s:
        return s.scalar(stmt)


def mark_shutdown_log_sent(log_id: str) -> None:
    with session_scope() as s:
        s.execute(update(ShutdownLog).where(ShutdownLog.id == log_id).values(is_sended=True))


# ---------- статистика (manage.py stats) ----------

def get_stats() -> dict:
    with session_scope() as s:
        def count(model, *conditions):
            return s.scalar(select(func.count()).select_from(model).where(*conditions)) or 0

        return {
            "detections": count(Detection),
            "alerts": count(Detection, Detection.is_alert.is_(True)),
            "unsent_detections": count(Detection, Detection.is_sended.is_(False)),
            "shutdown_logs": count(ShutdownLog),
            "unsent_shutdown_logs": count(ShutdownLog, ShutdownLog.is_sended.is_(False)),
        }
