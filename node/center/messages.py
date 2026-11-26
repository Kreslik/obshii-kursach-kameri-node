"""Формат сообщений в Kafka (JSON). Названия полей заданы здесь и больше нигде:
если центр ждёт другие названия или регистр, меняйте только этот файл."""
from node.timeutil import iso, utcnow


def event_message(cfg, d, frame_key) -> dict:
    """Детекция. file - путь (ключ объекта) снимка в MinIO центра или null, если снимка нет."""
    return {
        "id": d.id,
        "camera_id": d.camera_id,
        "zone_id": d.zone_id,
        "detected_time": iso(d.detected_time),
        "person_count": d.person_count,
        "confidence": round(d.confidence, 4),
        "is_alert": d.is_alert,
        "file": frame_key,
        "Sender": cfg.sender_id,
    }


def shutdown_log_message(cfg, entry) -> dict:
    """Камера выключилась (Viable = false) или включилась (Viable = true)."""
    return {
        "id": entry.id,
        "Camera_id": entry.camera_id,
        "Time": iso(entry.time),
        "Viable": entry.viable,
        "Sender": cfg.sender_id,
    }


def heartbeat_message(cfg) -> dict:
    """Сигнал "узел жив": номер подстанции и время."""
    return {
        "Sender": cfg.sender_id,
        "Time": iso(utcnow()),
    }
