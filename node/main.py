"""Сборка и запуск узла: python -m node"""
import argparse
import logging
import signal
import threading

from node import db
from node.cameras.manager import CameraManager
from node.cameras.watchdog import CameraWatchdog
from node.center.event_sender import EventSender
from node.center.heartbeat import HeartbeatSender
from node.center.kafka_publisher import KafkaPublisher
from node.config import load_config
from node.storage import CenterImageUploader, MemorySnapshotBuffer
from node.vision.detector import PersonDetector


def parse_args():
    parser = argparse.ArgumentParser(prog="python -m node", description="Узел подстанции: видеомониторинг")
    parser.add_argument(
        "--sender", "-s", type=int,
        help="номер подстанции (поле Sender в сообщениях); если не указан, берётся из переменной SENDER_ID",
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s [%(threadName)s] %(message)s")
    log = logging.getLogger("main")

    cfg = load_config(sender_id=args.sender)
    db.init_db(cfg.db_url)

    stop = threading.Event()
    for sig in (signal.SIGINT, signal.SIGTERM):
        signal.signal(sig, lambda *_: stop.set())

    log.info("подстанция %s: загрузка модели %s", cfg.sender_id, cfg.yolo_weights)
    detector = PersonDetector(cfg.yolo_weights, cfg.conf)

    buffer = MemorySnapshotBuffer(cfg.snapshot_memory_mb * 1024 * 1024)
    uploader = CenterImageUploader.from_config(cfg)
    publisher = KafkaPublisher.from_config(cfg)

    sender = EventSender(cfg, buffer, uploader, publisher, stop)
    heartbeat = HeartbeatSender(cfg, publisher, stop)
    manager = CameraManager(cfg, detector, buffer, sender.notify)
    watchdog = CameraWatchdog(cfg, manager, sender.notify, stop)

    sender.start()
    heartbeat.start()
    watchdog.start()
    log.info("узел запущен: Kafka %s, MinIO центра %s, буфер снимков %s МБ",
             cfg.kafka_bootstrap, cfg.center_minio_endpoint, cfg.snapshot_memory_mb)

    try:
        while not stop.is_set():
            manager.sync()
            stop.wait(cfg.camera_sync_sec)
    finally:
        log.info("остановка...")
        stop.set()
        sender.notify()  # разбудить отправщика, чтобы он увидел stop
        manager.stop_all()
        sender.join(timeout=5)
        heartbeat.join(timeout=5)
        watchdog.join(timeout=5)
        publisher.close()


if __name__ == "__main__":
    main()
