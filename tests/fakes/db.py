"""Подмена node.db в памяти: тот же интерфейс, но без SQLAlchemy. Только для тестов."""
import threading
import uuid
from types import SimpleNamespace as NS

_lock = threading.RLock()
cameras, zones, detections, shutdown_logs = {}, [], [], []
status_history = []   # (camera_id, is_active) в порядке записи: тесты не ловят состояние выборкой


def reset():
    with _lock:
        cameras.clear(); zones.clear(); detections.clear(); shutdown_logs.clear(); status_history.clear()


def get_cameras():
    with _lock:
        return list(cameras.values())


def get_zones(camera_id):
    with _lock:
        return [z for z in zones if z.camera_id == camera_id]


def set_camera_state(camera_id, is_active, last_frame_time=None):
    with _lock:
        cameras[camera_id].is_active = is_active
        status_history.append((camera_id, is_active))
        if last_frame_time is not None:
            cameras[camera_id].last_frame_time = last_frame_time


def create_detections(rows):
    with _lock:
        out = []
        for row in rows:
            d = NS(id=str(uuid.uuid4()), is_sended=False, **row)
            detections.append(d)
            out.append(d)
        return out


def get_unsent_detections(is_alert, limit):
    with _lock:
        rows = [d for d in detections if not d.is_sended and d.is_alert == is_alert]
        rows.sort(key=lambda d: (d.detected_time, d.id))
        return rows[:limit]


def mark_detection_sent(detection_id):
    with _lock:
        next(d for d in detections if d.id == detection_id).is_sended = True


def count_unsent_detections():   # вспомогательная функция тестов (в настоящем db её нет)
    with _lock:
        return sum(1 for d in detections if not d.is_sended)


def count_unsent_by_frame_key(frame_key):
    with _lock:
        return sum(1 for d in detections if d.frame_key == frame_key and not d.is_sended)


def create_shutdown_log(camera_id, time, is_active):
    with _lock:
        entry = NS(id=str(uuid.uuid4()), camera_id=camera_id, time=time, is_active=is_active, is_sended=False)
        shutdown_logs.append(entry)
        return entry


def get_last_camera_state(camera_id):
    with _lock:
        rows = sorted((e for e in shutdown_logs if e.camera_id == camera_id), key=lambda e: (e.time, e.id))
        return rows[-1].is_active if rows else None


def get_unsent_shutdown_logs(limit):
    with _lock:
        rows = sorted((e for e in shutdown_logs if not e.is_sended), key=lambda e: (e.time, e.id))
        return rows[:limit]


def mark_shutdown_log_sent(log_id):
    with _lock:
        next(e for e in shutdown_logs if e.id == log_id).is_sended = True
