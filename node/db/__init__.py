"""Слой БД. Снаружи используется как `from node import db` -> `db.get_active_cameras()` и т. д.

    models.py      - таблицы
    session.py     - подключение, init_db, session_scope
    repository.py  - все запросы
"""
from node.db.models import Camera, Detection, ShutdownLog, Zone
from node.db.repository import (
    count_unsent_by_frame_key,
    create_detections,
    create_shutdown_log,
    get_active_cameras,
    get_last_viable,
    get_stats,
    get_unsent_detections,
    get_unsent_shutdown_logs,
    get_zones,
    mark_detection_sent,
    mark_shutdown_log_sent,
    touch_camera,
)
from node.db.session import init_db, session_scope

__all__ = [
    "Camera", "Detection", "ShutdownLog", "Zone",
    "init_db", "session_scope",
    "count_unsent_by_frame_key", "create_detections", "create_shutdown_log",
    "get_active_cameras", "get_last_viable", "get_stats", "get_unsent_detections",
    "get_unsent_shutdown_logs", "get_zones", "mark_detection_sent", "mark_shutdown_log_sent", "touch_camera",
]
