"""Настройки узла. Любое значение можно переопределить переменной окружения."""
import json
import os
from dataclasses import dataclass
from typing import Optional

DEFAULT_DB_URL = "sqlite:///data/node.db"


@dataclass(frozen=True)
class Config:
    node_id: int                   # номер подстанции (поле node_id в сообщениях); задаётся при запуске
    db_url: str                      # строка подключения SQLAlchemy (SQLite)

    # Kafka: все сообщения в центр (события, логи, heartbeat) идут продюсером
    kafka_bootstrap: str             # host:port[,host:port]
    kafka_extra: dict                # доп. настройки librdkafka (SASL/SSL и т. п.), JSON в KAFKA_CONFIG_JSON
    kafka_delivery_timeout_ms: int   # сколько ждём подтверждения доставки одного сообщения
    topic_detections: str            # детекции людей
    topic_camera_status: str         # камера: есть видеопоток / нет
    topic_heartbeat: str

    # MinIO центра: сюда узел заливает снимки перед отправкой события
    center_minio_endpoint: str       # host:port
    center_minio_access_key: str
    center_minio_secret_key: str
    center_minio_bucket: str
    center_minio_secure: bool        # https

    snapshot_memory_mb: int          # сколько памяти отдать под снимки, которые ещё не ушли в MinIO центра

    yolo_weights: str
    conf: float                      # порог уверенности YOLO
    frame_step: int                  # обрабатывать каждый N-й кадр
    cooldown_sec: float              # мин. интервал между записями для одной группы людей (0 = каждый обработанный кадр)
    retry_interval_sec: float        # повтор отправки после неудачи
    heartbeat_interval_sec: float
    camera_sync_sec: float           # как часто перечитывать список камер из БД
    zones_reload_sec: float          # как часто перечитывать зоны камеры из БД
    reconnect_sec: float             # пауза перед переподключением к потоку
    camera_timeout_ms: int           # таймаут открытия и чтения RTSP-потока
    camera_offline_after_sec: float  # камера без кадров столько секунд = "не отвечает" (запись в shutdown_logs)
    watchdog_interval_sec: float     # как часто проверять камеры на "не отвечает"
    pace_files: bool                 # для видеофайлов: воспроизводить в реальном времени
    jpeg_quality: int


def _bool(value: str) -> bool:
    return value.strip().lower() in ("1", "true", "yes", "on")


def get_db_url() -> str:
    return os.environ.get("DB_URL", DEFAULT_DB_URL)


def _resolve_node_id(node_id: Optional[int]) -> int:
    """Номер подстанции: аргумент запуска (--node-id), иначе переменная NODE_ID. Значения по умолчанию нет:
    ошибочный номер исказил бы все сообщения."""
    raw = node_id if node_id is not None else os.environ.get("NODE_ID", "").strip()
    if raw in (None, ""):
        raise SystemExit("Не задан номер подстанции: запустите с аргументом --node-id N или задайте переменную NODE_ID")
    try:
        value = int(raw)
    except ValueError:
        raise SystemExit(f"Номер подстанции должен быть целым числом, получено: {raw!r}")
    if value < 0:
        raise SystemExit("Номер подстанции не может быть отрицательным")
    return value


def load_config(node_id: Optional[int] = None) -> Config:
    e = os.environ.get
    return Config(
        node_id=_resolve_node_id(node_id),
        db_url=get_db_url(),
        kafka_bootstrap=e("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
        kafka_extra=json.loads(e("KAFKA_CONFIG_JSON", "{}") or "{}"),
        kafka_delivery_timeout_ms=int(e("KAFKA_DELIVERY_TIMEOUT_MS", "10000")),
        topic_detections=e("KAFKA_TOPIC_DETECTIONS", "camera.detections"),
        topic_camera_status=e("KAFKA_TOPIC_CAMERA_STATUS", "camera.status"),
        topic_heartbeat=e("KAFKA_TOPIC_HEARTBEAT", "node.heartbeat"),
        center_minio_endpoint=e("CENTER_MINIO_ENDPOINT", "localhost:9000"),
        center_minio_access_key=e("CENTER_MINIO_ACCESS_KEY", ""),
        center_minio_secret_key=e("CENTER_MINIO_SECRET_KEY", ""),
        center_minio_bucket=e("CENTER_MINIO_BUCKET", "snapshots"),
        center_minio_secure=_bool(e("CENTER_MINIO_SECURE", "false")),
        snapshot_memory_mb=max(1, int(e("SNAPSHOT_MEMORY_MB", "256"))),
        yolo_weights=e("YOLO_WEIGHTS", "yolo11n.pt"),
        conf=float(e("YOLO_CONF", "0.4")),
        frame_step=max(1, int(e("FRAME_STEP", "5"))),
        cooldown_sec=float(e("DETECTION_COOLDOWN_SEC", "5")),
        retry_interval_sec=float(e("RETRY_INTERVAL_SEC", "30")),
        heartbeat_interval_sec=float(e("HEARTBEAT_INTERVAL_SEC", "30")),
        camera_sync_sec=float(e("CAMERA_SYNC_SEC", "30")),
        zones_reload_sec=float(e("ZONES_RELOAD_SEC", "30")),
        reconnect_sec=float(e("RECONNECT_SEC", "5")),
        camera_timeout_ms=int(e("CAMERA_TIMEOUT_MS", "5000")),
        camera_offline_after_sec=float(e("CAMERA_OFFLINE_AFTER_SEC", "15")),
        watchdog_interval_sec=float(e("WATCHDOG_INTERVAL_SEC", "2")),
        pace_files=_bool(e("PACE_FILES", "true")),
        jpeg_quality=int(e("JPEG_QUALITY", "85")),
    )
