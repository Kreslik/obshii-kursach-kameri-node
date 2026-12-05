"""Формат сообщений в Kafka (JSON). Названия полей заданы здесь и больше нигде:
если центр ждёт другие названия или регистр, меняйте только этот файл.

Топики (названия настраиваются, см. config.py):
    camera.detections - детекция людей
    camera.status     - у камеры появился или пропал видеопоток
    node.heartbeat    - сигнал "узел жив"
"""
from node.timeutil import iso, utcnow


def detection_message(cfg, d, frame_key) -> dict:
    """Детекция. file - путь (ключ объекта) снимка в MinIO центра или null, если снимка нет."""
    return {
        "event_id": d.id,
        "node_id": cfg.node_id,
        "camera_id": d.camera_id,
        "detected_time": iso(d.detected_time),
        "people_count": d.person_count,
        "confidence": round(d.confidence, 4),
        "is_alert": d.is_alert,
        "file": frame_key,
    }


def camera_status_message(cfg, entry) -> dict:
    """is_active = true: видеопоток камеры появился, false: пропал."""
    return {
        "event_id": entry.id,
        "node_id": cfg.node_id,
        "camera_id": entry.camera_id,
        "time": iso(entry.time),
        "is_active": entry.is_active,
    }


def heartbeat_message(cfg) -> dict:
    """Сигнал "узел жив": номер подстанции и время."""
    return {
        "node_id": cfg.node_id,
        "time": iso(utcnow()),
    }
