"""Тесты отдельных компонентов: буфер в памяти, загрузка в MinIO центра, продюсер Kafka.
Запуск из корня проекта: python tests/test_components.py"""
import json
import os
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
sys.path.insert(0, os.path.join(ROOT, "tests", "fakes"))  # поддельные minio и confluent_kafka

import confluent_kafka
import minio

from node.cameras.urls import safe_url
from node.center.kafka_publisher import KafkaPublisher
from node.config import load_config
from node.storage import CenterImageUploader, MemorySnapshotBuffer, UploadError

# ---------- буфер в памяти ----------
buf = MemorySnapshotBuffer(max_bytes=100)
buf.put("a", b"x" * 40, alert=False)
buf.put("b", b"x" * 40, alert=True)
buf.put("c", b"x" * 40, alert=False)           # 120 > 100: вытесняется старейший без тревоги (a)
assert buf.get("a") is None and buf.get("b") and buf.get("c")
buf.put("d", b"x" * 40, alert=True)            # вытесняется c (без тревоги), а не старый тревожный b
assert buf.get("c") is None and buf.get("b") and buf.get("d")
buf.put("e", b"x" * 40, alert=True)            # без тревоги больше нет: вытесняется старейший тревожный (b)
assert buf.get("b") is None and buf.get("d") and buf.get("e")
assert buf.stats() == (2, 80)
buf.discard("d"); buf.discard("e"); buf.discard("нет такого")
assert buf.stats() == (0, 0)
big = MemorySnapshotBuffer(max_bytes=10)
big.put("huge", b"x" * 50, alert=False)
assert big.get("huge"), "единственный снимок не вытесняется, даже если он больше лимита"
print("MemorySnapshotBuffer: вытеснение (без тревоги раньше тревожных), discard, stats - OK")

# ---------- загрузка в MinIO центра ----------
up = CenterImageUploader("center:9000", "u", "p", "snapshots", secure=False)
client = minio.Minio.instances[0]
up.put("n1/cam1/20261124/a.jpg", b"\xff\xd8jpg")
assert client.buckets["snapshots"]["n1/cam1/20261124/a.jpg"] == b"\xff\xd8jpg"
assert up.exists("n1/cam1/20261124/a.jpg") is True
assert up.exists("нет") is False
assert client.made_buckets == 0, "бакет принадлежит центру, узел его создавать не должен"
minio.Minio.fail = True
for op in (lambda: up.put("k", b"x"), lambda: up.exists("k")):
    try:
        op(); raise SystemExit("ожидали UploadError")
    except UploadError:
        pass
minio.Minio.fail = False
bad = CenterImageUploader("center:9000", "u", "p", "нет_такого_бакета")
minio.Minio.instances[-1].buckets.clear()
try:
    bad.put("k", b"x"); raise SystemExit("ожидали UploadError (NoSuchBucket)")
except UploadError:
    pass
print("CenterImageUploader: put / exists / NoSuchKey / недоступность / нет бакета (не создаётся) - OK")

# ---------- продюсер Kafka ----------
pub = KafkaPublisher("kafka:9092", "node-1", delivery_timeout_ms=5000, extra={"security.protocol": "SASL_SSL"})
producer = confluent_kafka.Producer.instances[0]
assert producer.conf["acks"] == "all" and producer.conf["enable.idempotence"] is True
assert producer.conf["message.timeout.ms"] == 5000 and producer.conf["security.protocol"] == "SASL_SSL"

confluent_kafka.Producer.mode = "ok"
assert pub.send("node.events", "node-1", {"id": "u1", "camera_name": "Камера 1"}) is True
topic, key, value = producer.sent[-1]
assert (topic, key) == ("node.events", b"node-1")
assert json.loads(value.decode("utf-8"))["camera_name"] == "Камера 1" and "Камера" in value.decode("utf-8")

confluent_kafka.Producer.mode = "error"
assert pub.send("node.events", "node-1", {"id": "u2"}) is False
confluent_kafka.Producer.mode = "raise"
assert pub.send("node.events", "node-1", {"id": "u3"}) is False
confluent_kafka.Producer.mode = "noack"
assert pub.send("node.events", "node-1", {"id": "u4"}) is False
confluent_kafka.Producer.mode = "ok"
print("KafkaPublisher: настройки (acks=all, идемпотентность, таймаут), успех, ошибка доставки, переполнение очереди, нет подтверждения - OK")
# ---------- пароль камеры не попадает в журнал ----------
assert safe_url("rtsp://admin:pa%40ss@10.0.0.5:554/s?channel=1&subtype=0") == "rtsp://admin:***@10.0.0.5:554/s?channel=1&subtype=0"
assert safe_url("rtsp://admin:secret@[fe80::1]:554/x") == "rtsp://admin:***@[fe80::1]:554/x"
assert safe_url("rtsp://10.0.0.5/stream") == "rtsp://10.0.0.5/stream"
assert safe_url("/videos/video1.mp4") == "/videos/video1.mp4"
assert "secret" not in safe_url("rtsp://u:secret@h/x")
print("safe_url: пароль в адресе камеры скрывается, адреса без пароля не меняются - OK")

# ---------- номер подстанции ----------
os.environ.pop("NODE_ID", None)
for bad in (lambda: load_config(), lambda: load_config(node_id=-1)):
    try:
        bad(); raise SystemExit("ожидали отказ: номер подстанции не задан или некорректен")
    except SystemExit as e:
        assert "подстанции" in str(e), e
os.environ["NODE_ID"] = "12"
assert load_config().node_id == 12, "из переменной NODE_ID"
assert load_config(node_id=5).node_id == 5, "аргумент важнее переменной"
os.environ["NODE_ID"] = "abc"
try:
    load_config(); raise SystemExit("ожидали отказ для нечислового NODE_ID")
except SystemExit as e:
    assert "целым числом" in str(e)
print("Номер подстанции: аргумент, NODE_ID, отказ без номера / с нечисловым / отрицательным - OK")
print("\nКОМПОНЕНТЫ: ВСЕ ТЕСТЫ ПРОЙДЕНЫ")
