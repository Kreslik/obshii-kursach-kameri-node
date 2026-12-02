"""Заглушка центра для проверки узла (не часть системы подстанции).

Читает три топика Kafka, печатает сообщения узла и проверяет, что снимок лежит в MinIO.
Повторы одного и того же id помечает: настоящий центр должен отсеивать их сам.

Запуск в составе стенда: docker compose --profile mock up -d
Вывод:                   docker compose logs -f mock-consumer
Зависимости (если запускать вручную): pip install confluent-kafka minio
"""
import json
import os
import signal
import sys
import time

from confluent_kafka import Consumer, KafkaError
from minio import Minio

env = os.environ.get
topic_detections = env("KAFKA_TOPIC_DETECTIONS", "camera.detections")
topic_status = env("KAFKA_TOPIC_CAMERA_STATUS", "camera.status")
topic_heartbeat = env("KAFKA_TOPIC_HEARTBEAT", "node.heartbeat")
bucket = env("CENTER_MINIO_BUCKET", "snapshots")

minio_client = Minio(
    env("CENTER_MINIO_ENDPOINT", "center-minio:9000"),
    access_key=env("CENTER_MINIO_ACCESS_KEY", "minioadmin"),
    secret_key=env("CENTER_MINIO_SECRET_KEY", "minioadmin123"),
    secure=False,
)
consumer = Consumer({
    "bootstrap.servers": env("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"),
    "group.id": "mock-center",
    "auto.offset.reset": "earliest",
})
consumer.subscribe([topic_detections, topic_status, topic_heartbeat])

running = True
signal.signal(signal.SIGTERM, lambda *_: globals().update(running=False))
seen = set()


def image_state(frame_key):
    if not frame_key:
        return "нет снимка"
    try:
        info = minio_client.stat_object(bucket, frame_key)
        return f"снимок OK ({info.size} байт)"
    except Exception as e:
        return f"СНИМКА НЕТ В MINIO: {e}"


def ensure_bucket():
    """В настоящем центре бакет создаёт сам центр; в стенде это делаем здесь."""
    while running:
        try:
            if not minio_client.bucket_exists(bucket):
                minio_client.make_bucket(bucket)
                print(f"создан бакет {bucket}", flush=True)
            return
        except Exception as e:
            print(f"MinIO ещё не готов ({e}), повтор через 2 с", flush=True)
            time.sleep(2)


ensure_bucket()
print("заглушка центра запущена, жду сообщения...", flush=True)
try:
    while running:
        msg = consumer.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            if msg.error().code() != KafkaError.UNKNOWN_TOPIC_OR_PART:  # топики появятся при первом сообщении узла
                print("ошибка Kafka:", msg.error(), file=sys.stderr, flush=True)
            continue
        data = json.loads(msg.value().decode("utf-8"))
        topic = msg.topic()
        if topic == topic_detections:
            repeat = " (ПОВТОР)" if data["event_id"] in seen else ""
            seen.add(data["event_id"])
            print(f"DETECTION{repeat} event_id={data['event_id'][:8]} node_id={data['node_id']} камера={data['camera_id']} "
                  f"людей={data['people_count']} conf={data['confidence']} alert={data['is_alert']} "
                  f"время={data['detected_time']} | {image_state(data['file'])}", flush=True)
        elif topic == topic_status:
            repeat = " (ПОВТОР)" if data["event_id"] in seen else ""
            seen.add(data["event_id"])
            state = "ВИДЕОПОТОК ЕСТЬ" if data["is_active"] else "ВИДЕОПОТОКА НЕТ"
            print(f"CAMERA{repeat} event_id={data['event_id'][:8]} node_id={data['node_id']}: камера {data['camera_id']} {state} в {data['Time']}", flush=True)
        else:
            print(f"HEARTBEAT node_id={data['node_id']} Time={data['Time']}", flush=True)
finally:
    consumer.close()
