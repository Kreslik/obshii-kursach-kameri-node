"""Интеграционный тест узла без SQLAlchemy, YOLO, Kafka и MinIO: вместо них подмены с теми же интерфейсами.
Проверяет: зоны и is_alert, порядок "снимок в MinIO -> JSON в Kafka", повторы, буфер в памяти,
UUID, потерянные снимки после перезапуска, лог "камера не отвечает".

Нужны только numpy, opencv-python. Запуск из корня проекта: python tests/test_pipeline.py"""
import dataclasses
import logging
import os
import shutil
import sys
import tempfile
import threading
import time
import uuid
from types import SimpleNamespace as NS

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
sys.path.insert(0, os.path.join(ROOT, "tests", "fakes"))

import cv2
import numpy as np

import node
from tests.fakes import db as fakedb

sys.modules["node.db"] = fakedb  # вместо настоящего слоя БД
node.db = fakedb

from node.cameras.manager import CameraManager
from node.cameras.watchdog import CameraWatchdog
from node.center.event_sender import EventSender
from node.center.heartbeat import HeartbeatSender
from node.config import load_config
from node.storage import MemorySnapshotBuffer, UploadError
from node.timeutil import utcnow
from node.vision.detector import Person

logging.basicConfig(level=logging.INFO, format="%(relativeCreated)6dms %(levelname)s [%(threadName)s] %(message)s")
TMP = tempfile.mkdtemp()

# ---------- синтетическое видео: 60 кадров, 25 FPS ----------
VIDEO = os.path.join(TMP, "test.avi")
vw = cv2.VideoWriter(VIDEO, cv2.VideoWriter_fourcc(*"MJPG"), 25, (320, 240))
assert vw.isOpened(), "VideoWriter не открылся"
for i in range(60):
    vw.write(np.full((240, 320, 3), 40 + i, np.uint8))
vw.release()

CFG = dataclasses.replace(
    load_config(node_id=7), frame_step=5, cooldown_sec=1.0, retry_interval_sec=1.0,
    heartbeat_interval_sec=1.0, reconnect_sec=0.5, camera_timeout_ms=1000,
    camera_offline_after_sec=1.5, watchdog_interval_sec=0.5, pace_files=True, zones_reload_sec=30,
)


class FakeUploader:
    """MinIO центра."""
    def __init__(self):
        self.objects, self.put_calls, self.down_until = {}, [], 0.0
        self.up_at = 0.0

    def put(self, key, data):
        if time.monotonic() < self.down_until:
            raise UploadError("MinIO центра недоступен")
        self.objects[key] = data
        self.put_calls.append(key)

    def exists(self, key):
        if time.monotonic() < self.down_until:
            raise UploadError("MinIO центра недоступен")
        return key in self.objects


class FakePublisher:
    """Kafka. Запоминает сообщения и проверяет, что снимок к моменту отправки JSON уже лежит в MinIO."""
    def __init__(self, uploader):
        self.uploader, self.down_until = uploader, 0.0
        self.messages, self.attempts, self.violations = [], [], []

    def send(self, topic, key, payload):
        now = time.monotonic()
        self.attempts.append((now, topic))
        if now < self.down_until:
            return False
        fk = payload.get("file")
        if fk is not None and fk not in self.uploader.objects:
            self.violations.append(payload["event_id"])
        self.messages.append((topic, key, payload, now))
        return True

    def of(self, topic):
        return [m[2] for m in self.messages if m[0] == topic]


class FakeDetector:
    def __init__(self, fn):
        self.fn, self.calls = fn, 0

    def detect(self, frame):
        self.calls += 1
        return self.fn(self.calls)


IN = Person(60, 100, 100, 200, 0.9)     # низ рамки (0.25, 0.83): слева
OUT = Person(240, 100, 280, 200, 0.8)   # низ рамки (0.81, 0.83): справа


def setup(camera_url=VIDEO, with_zone=False):
    fakedb.reset()
    fakedb.cameras[1] = NS(id=1, name="Камера 1", rtsp_url=camera_url, is_active=False, last_frame_time=None)
    if with_zone:  # охраняемая территория - левая половина кадра
        fakedb.zones.append(NS(id=7, camera_id=1, name="Двор", polygons=[[[0, 0], [0.5, 0], [0.5, 1], [0, 1]]]))
    uploader = FakeUploader()
    return uploader, FakePublisher(uploader), MemorySnapshotBuffer(50 * 1024 * 1024)


class Node:
    """Запускает все потоки узла на подменах."""
    def __init__(self, uploader, publisher, buffer, detector_fn=lambda n: [], cameras=True):
        self.stop = threading.Event()
        self.buffer, self.uploader, self.publisher = buffer, uploader, publisher
        self.sender = EventSender(CFG, buffer, uploader, publisher, self.stop)
        self.hb = HeartbeatSender(CFG, publisher, self.stop)
        self.mgr = CameraManager(CFG, FakeDetector(detector_fn), buffer, self.sender.notify)
        self.wd = CameraWatchdog(CFG, self.mgr, self.sender.notify, self.stop)
        self.cameras = cameras

    def start(self):
        self.sender.start(); self.hb.start(); self.wd.start()
        if self.cameras:
            self.mgr.sync()

    def wait_done(self, timeout):
        t0 = time.monotonic()
        while time.monotonic() - t0 < timeout:
            time.sleep(0.2)
            done_cams = all(w.finished for w in self.mgr.workers())
            nothing_left = fakedb.count_unsent_detections() == 0 and not any(not e.is_sended for e in fakedb.shutdown_logs)
            if done_cams and nothing_left and (fakedb.detections or fakedb.shutdown_logs):
                break
        time.sleep(1.2)  # heartbeat

    def shutdown(self):
        self.stop.set(); self.sender.notify(); self.mgr.stop_all()
        self.sender.join(3); self.hb.join(3); self.wd.join(3)


def run(detector_fn, with_zone=False, kafka_down=0.0, minio_down=0.0, wait=8.0):
    uploader, publisher, buffer = setup(with_zone=with_zone)
    now = time.monotonic()
    publisher.down_until = now + kafka_down
    uploader.down_until = now + minio_down
    n = Node(uploader, publisher, buffer, detector_fn)
    n.start(); n.wait_done(wait); n.shutdown()
    return uploader, publisher, buffer


def check_uuid(value):
    assert str(uuid.UUID(value)) == value


# ======================================================================
print("\n===== A: зон нет, человек в кадре всё время =====")
up, pub, buf = run(lambda n: [IN])
events = pub.of("camera.detections")
d = fakedb.detections
print("detections:", [(x.id[:8], x.zone_id, x.person_count, x.is_alert, x.is_sended) for x in d])
assert 2 <= len(d) <= 4 and all(x.is_alert and x.zone_id is None and x.is_sended for x in d)
assert len(events) == len(d) and len({e["event_id"] for e in events}) == len(d)
for e in events:
    check_uuid(e["event_id"])
    assert set(e) == {"event_id", "node_id", "camera_id", "detected_time", "people_count", "confidence", "is_alert", "file"}, set(e)
    assert e["node_id"] == 7 and isinstance(e["node_id"], int) and e["camera_id"] == 1
    assert e["detected_time"].endswith("Z") and e["is_alert"] is True and 0 < e["confidence"] <= 1
    assert e["file"] in up.objects and up.objects[e["file"]][:2] == b"\xff\xd8", "снимок должен лежать в MinIO центра"
    assert e["file"].startswith("7/cam1/") and e["file"].endswith(".jpg")
assert pub.violations == [], "JSON ушёл раньше снимка"
assert buf.stats() == (0, 0), f"после загрузки буфер должен быть пуст: {buf.stats()}"
assert all(m[1] == "7" for m in pub.messages), "ключ сообщения = номер подстанции"
hb = pub.of("node.heartbeat")
assert hb and all(set(h) == {"node_id", "Time"} for h in hb), "heartbeat: только node_id и Time"
assert hb[0]["node_id"] == 7 and isinstance(hb[0]["node_id"], int) and hb[0]["Time"].endswith("Z")
assert len(hb) >= 2, "heartbeat должен уходить регулярно"
assert fakedb.cameras[1].is_active is False and fakedb.cameras[1].last_frame_time is not None
assert [(e.camera_id, e.is_active) for e in fakedb.shutdown_logs] == [(1, True)], \
    "при запуске уходит один лог is_active=true; конец тестового файла простоем не считается"
assert [m["is_active"] for m in pub.of("camera.status")] == [True]
assert fakedb.status_history[0] == (1, False), "при старте потока is_active сбрасывается в false"
assert (1, True) in fakedb.status_history, "после первого кадра cameras.is_active = true"
print("event:", {k: v for k, v in events[0].items()})
print("OK: uuid, снимок в MinIO центра до JSON, буфер пуст, heartbeat в Kafka")

print("\n===== B: зона слева, два человека (в зоне и за забором) =====")
up, pub, buf = run(lambda n: [IN, OUT], with_zone=True)
d = fakedb.detections
print("detections:", [(x.id[:8], x.zone_id, x.person_count, x.is_alert, x.is_sended) for x in d])
assert {(x.zone_id, x.is_alert) for x in d[:2]} == {(7, True), (None, False)}
assert d[0].frame_key == d[1].frame_key, "записи одного кадра ссылаются на один снимок"
assert all(x.is_sended for x in d) and pub.violations == []
assert len(up.put_calls) == len(set(up.put_calls)) == len({x.frame_key for x in d}), "каждый снимок заливается один раз"
by_id = {e["event_id"]: e for e in pub.of("camera.detections")}
assert {by_id[x.id]["is_alert"] for x in d[:2]} == {True, False}
assert buf.stats() == (0, 0)
print("OK: человек в зоне -> alert=true, за забором -> false; общий снимок залит один раз")

print("\n===== C: Kafka недоступна первые 3.5 c =====")
up, pub, buf = run(lambda n: [IN, OUT], with_zone=True, kafka_down=3.5, wait=12)
d = fakedb.detections
t0 = pub.attempts[0][0]
att_down = [t for t, topic in pub.attempts if topic == "camera.detections" and t < t0 + 3.5]
print(f"detections: {len(d)}, попыток отправки событий при недоступной Kafka: {len(att_down)} (за 3.5 c, retry раз в 1 c), доставлено: {len(pub.of('camera.detections'))}")
assert len(d) >= 4 and all(x.is_sended for x in d) and len(pub.of("camera.detections")) == len(d)
assert len(att_down) <= 5, "при недоступной Kafka повторы событий должны идти не чаще retry_interval, а не на каждую новую запись"
assert len(up.put_calls) == len(set(up.put_calls)), "снимок не должен заливаться повторно, пока Kafka недоступна"
order = [e["event_id"] for e in pub.of("camera.detections")]
alert_ids = {x.id for x in d if x.is_alert}
first_plain = next(i for i, x in enumerate(order) if x not in alert_ids)
assert all(x in alert_ids for x in order[:first_plain]), "тревоги должны уходить первыми"
assert buf.stats() == (0, 0) and pub.violations == []
print("OK: повторы раз в retry_interval, снимки залиты один раз, тревоги ушли первыми")

print("\n===== D: MinIO центра недоступен первые 3 c, Kafka работает =====")
t_start = time.monotonic()
up, pub, buf = run(lambda n: [IN, OUT], with_zone=True, minio_down=3.0, wait=12)
d = fakedb.detections
event_times = [m[3] for m in pub.messages if m[0] == "camera.detections"]
print(f"detections: {len(d)}, первое событие в Kafka через {min(event_times) - t_start:.1f} c после старта")
assert all(x.is_sended for x in d) and len(event_times) == len(d)
assert min(event_times) >= t_start + 3.0 - 0.1, "JSON не должен уходить, пока снимок не залит"
assert pub.violations == [] and buf.stats() == (0, 0)
print("OK: пока MinIO центра недоступен, события держатся (снимок копится в памяти), потом уходят в правильном порядке")

print("\n===== E: перезапуск узла: снимков нет в памяти =====")
up, pub, buf = setup()
fakedb.create_detections([
    dict(camera_id=1, zone_id=None, detected_time=utcnow(), person_count=1, confidence=0.9, frame_key="test-node/cam1/20261124/uploaded.jpg", is_alert=True),
    dict(camera_id=1, zone_id=None, detected_time=utcnow(), person_count=1, confidence=0.8, frame_key="test-node/cam1/20261124/lost.jpg", is_alert=True),
    dict(camera_id=1, zone_id=None, detected_time=utcnow(), person_count=1, confidence=0.7, frame_key=None, is_alert=False),
])
up.objects["test-node/cam1/20261124/uploaded.jpg"] = b"\xff\xd8"   # залили до остановки узла
n = Node(up, pub, buf, cameras=False); n.start()
t0 = time.monotonic()
while fakedb.count_unsent_detections() and time.monotonic() - t0 < 6: time.sleep(0.2)
n.shutdown()
res = {e["file"] for e in pub.of("camera.detections")}
print("file в сообщениях:", sorted(map(str, res)))
assert len(pub.of("camera.detections")) == 3 and all(x.is_sended for x in fakedb.detections)
assert res == {"test-node/cam1/20261124/uploaded.jpg", None}, "залитый снимок сохраняется, потерянный заменяется на null"
assert pub.violations == [] and not up.put_calls
print("OK: после перезапуска записи доотправлены; снимок, залитый до остановки, сохранён, потерянный -> frame_key = null")

print("\n===== F: камера выключилась (Kafka недоступна первые 3 c), потом включилась =====")
later = os.path.join(TMP, "later.avi")           # файла пока нет: камера "молчит"
up, pub, buf = setup(camera_url=later)
pub.down_until = time.monotonic() + 3.0
n = Node(up, pub, buf); n.start()
time.sleep(5.0)
logs = list(fakedb.shutdown_logs)
print("shutdown_logs:", [(e.id[:8], e.camera_id, e.is_active, e.is_sended) for e in logs])
assert len(logs) == 1 and logs[0].is_active is False, f"один лог is_active=false на весь простой, получили {[(e.is_active) for e in logs]}"
assert fakedb.cameras[1].is_active is False and logs[0].is_sended, "после восстановления Kafka лог должен уйти"
shutil.copy(VIDEO, later)                          # камера "включилась"
t_on = time.monotonic()
while len(fakedb.shutdown_logs) < 2 and time.monotonic() - t_on < 5: time.sleep(0.1)
time.sleep(2.0)                                    # файл проигрывается мгновенно и по кругу, как переподключающийся поток
logs = sorted(fakedb.shutdown_logs, key=lambda e: e.time)
print("shutdown_logs:", [(e.id[:8], e.is_active, e.is_sended) for e in logs])
assert [e.is_active for e in logs] == [False, True], "лог is_active=true записывается один раз, когда вернулись кадры"
assert all(e.is_sended for e in logs)
msgs = pub.of("camera.status")
assert [m["is_active"] for m in msgs] == [False, True], "сообщения уходят по порядку времени"
for m in msgs:
    assert set(m) == {"event_id", "node_id", "camera_id", "Time", "is_active"}, set(m)
    check_uuid(m["event_id"])
    assert m["camera_id"] == 1 and m["node_id"] == 7 and isinstance(m["is_active"], bool) and m["Time"].endswith("Z")
assert msgs[0]["Time"] < msgs[1]["Time"]
new_statuses = [st for cid, st in fakedb.status_history]
assert True in new_statuses, f"после возвращения кадров у камеры должен появиться is_active=true: {new_statuses[:10]}"
n.shutdown()
print("OK: is_active=false при пропаже кадров, is_active=true при возвращении, по одному разу, порядок сохранён")

print("\n===== G: узел перезапущен, пока камера числится выключенной =====")
up, pub, buf = setup(camera_url=VIDEO)
t_off = utcnow()
old = fakedb.create_shutdown_log(1, t_off, is_active=False)
old.is_sended = True                               # о выключении центру уже сообщили до перезапуска
n = Node(up, pub, buf); n.start()
t0 = time.monotonic()
while len(fakedb.shutdown_logs) < 2 and time.monotonic() - t0 < 5: time.sleep(0.1)
time.sleep(1.5)
n.shutdown()
logs = sorted(fakedb.shutdown_logs, key=lambda e: e.time)
print("shutdown_logs:", [(e.id[:8], e.is_active, e.is_sended) for e in logs])
assert [e.is_active for e in logs] == [False, True], "новый is_active=false писать не нужно, только is_active=true"
assert [m["is_active"] for m in pub.of("camera.status")] == [True], "в Kafka уходит только новый лог"
print("OK: после перезапуска узел помнит, что камера числилась выключенной, и сообщает о её включении")

print("\n===== H: при запуске и при добавлении камеры уходит лог is_active=true =====")
# H1: камера уже была включена до перезапуска - при запуске всё равно сообщаем, что она работает
up, pub, buf = setup(camera_url=VIDEO)
old = fakedb.create_shutdown_log(1, utcnow(), is_active=True)
old.is_sended = True
n = Node(up, pub, buf); n.start()
t0 = time.monotonic()
while len(fakedb.shutdown_logs) < 2 and time.monotonic() - t0 < 5: time.sleep(0.1)
time.sleep(1.5)
assert [e.is_active for e in sorted(fakedb.shutdown_logs, key=lambda e: e.time)] == [True, True]
assert [m["is_active"] for m in pub.of("camera.status")] == [True], "новый лог при запуске ушёл в Kafka"
print("H1 OK: перезапуск узла -> лог is_active=true, даже если раньше камера тоже была включена")

# H2: камеру добавили, пока узел работает
fakedb.cameras[2] = NS(id=2, name="Камера 2", rtsp_url=VIDEO, is_active=False, last_frame_time=None)
n.mgr.sync()                                       # в проде это делает основной цикл раз в CAMERA_SYNC_SEC
t0 = time.monotonic()
while not any(e.camera_id == 2 for e in fakedb.shutdown_logs) and time.monotonic() - t0 < 5: time.sleep(0.1)
time.sleep(1.5)
n.shutdown()
cam2 = [e for e in fakedb.shutdown_logs if e.camera_id == 2]
assert len(cam2) == 1 and cam2[0].is_active is True and cam2[0].is_sended, cam2
msgs = [m for m in pub.of("camera.status") if m["camera_id"] == 2]
assert len(msgs) == 1 and msgs[0]["is_active"] is True and msgs[0]["node_id"] == 7
print("H2 OK: добавленная камера сообщила is_active=true один раз")

print("\nПАЙПЛАЙН: ВСЕ ТЕСТЫ ПРОЙДЕНЫ")
