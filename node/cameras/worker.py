"""Поток обработки одной камеры: чтение видео, YOLO, проверка зон, запись в detections."""
import logging
import os
import threading
import time
import uuid
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Dict, List, Optional

import cv2

from node import db
from node.cameras.urls import safe_url
from node.timeutil import utcnow
from node.vision.zones import build_shapes, find_zone

log = logging.getLogger(__name__)

RED = (0, 0, 255)      # человек в зоне (тревога)
GREEN = (0, 200, 0)    # человек вне зоны
TOUCH_INTERVAL_SEC = 5  # как часто обновлять last_frame_time камеры в БД


@dataclass
class _GroupState:
    count: int
    sent_at: float   # когда последний раз создали запись
    seen_at: float   # когда группа последний раз была в кадре


class CameraWorker(threading.Thread):
    """Один поток на камеру."""

    def __init__(self, camera, cfg, detector, buffer, notify_sender):
        super().__init__(name=f"cam-{camera.id}", daemon=True)
        self.camera_id = camera.id
        self.url = camera.rtsp_url
        self.cfg = cfg
        self.detector = detector
        self.buffer = buffer              # буфер снимков в памяти
        self.notify_sender = notify_sender  # вызывается после создания записей (будит отправщика)
        self.stop_event = threading.Event()
        self.finished = False  # тестовый видеофайл закончился

        self._zone_shapes = []
        self._zones_loaded_at: Optional[float] = None
        self._groups: Dict[Optional[int], _GroupState] = {}  # ключ: id зоны или None
        self._stream: Optional[bool] = None   # что последним записано в cameras.is_active
        self._last_touch = 0.0

        # Что центру известно о камере - это состояние читает watchdog из другого потока.
        #   starting     - поток камеры только что запущен (старт узла, новая камера, смена адреса):
        #                  первый кадр -> запись is_active=true ("видеопоток есть")
        #   up           - центру сообщили, что видеопоток есть
        #   down_pending - watchdog обнаружил простой и записывает запись is_active=false
        #   down         - в БД последним записано is_active=false: первый кадр -> запись is_active=true
        # После перезапуска узла камера, о которой центр знает "потока нет", остаётся в down (повторного
        # is_active=false не будет), все остальные начинают со starting.
        self._alive_lock = threading.Lock()
        self._started_mono = time.monotonic()
        self._started_wall = utcnow()
        self._last_frame_mono = self._started_mono
        self._link = "down" if db.get_last_camera_state(camera.id) is False else "starting"
        self._link_before_pending = "starting"
        self._recovery_retry_at = 0.0

    def stop(self) -> None:
        self.stop_event.set()

    # ---------- "камера не отвечает" ----------

    def _mark_alive(self) -> None:
        now = time.monotonic()
        with self._alive_lock:
            self._last_frame_mono = now
            link = self._link
        if link in ("starting", "down") and now >= self._recovery_retry_at:
            self._report_working(now, was_down=(link == "down"))

    def _report_working(self, now: float, was_down: bool) -> None:
        """Пришёл кадр, а центр ещё не знает, что видеопоток есть (запуск или конец простоя): запись is_active=true."""
        try:
            entry = db.create_shutdown_log(self.camera_id, utcnow(), is_active=True)
        except Exception:
            log.exception("камера %s: не удалось записать лог о работе камеры, повторим", self.camera_id)
            self._recovery_retry_at = now + 5
            return
        with self._alive_lock:
            self._link = "up"
        self._stream = None  # заставим _set_stream записать is_active=true в БД сразу
        log.info("камера %s: %s, запись %s", self.camera_id,
                 "поток восстановлен" if was_down else "камера работает", entry.id[:8])
        self.notify_sender()

    def check_outage(self, offline_after: float) -> Optional[datetime]:
        """Вызывает watchdog. Если кадров нет дольше offline_after секунд, возвращает время начала
        простоя (один раз за простой), иначе None."""
        with self._alive_lock:
            if self._link not in ("starting", "up") or time.monotonic() - self._last_frame_mono < offline_after:
                return None
            self._link_before_pending = self._link
            self._link = "down_pending"
            return self._started_wall + timedelta(seconds=self._last_frame_mono - self._started_mono)

    def outage_logged(self) -> None:
        """Watchdog записал is_active=false."""
        with self._alive_lock:
            if self._link == "down_pending":
                self._link = "down"

    def reset_outage_report(self) -> None:
        """Запись is_active=false не удалось сохранить: watchdog попробует снова."""
        with self._alive_lock:
            if self._link == "down_pending":
                self._link = self._link_before_pending

    # ---------- жизненный цикл ----------

    def _open(self):
        if os.path.isfile(self.url):
            return cv2.VideoCapture(self.url)
        ms = self.cfg.camera_timeout_ms  # таймауты, чтобы оборванный поток не подвешивал чтение навсегда
        return cv2.VideoCapture(
            self.url, cv2.CAP_FFMPEG,
            [cv2.CAP_PROP_OPEN_TIMEOUT_MSEC, ms, cv2.CAP_PROP_READ_TIMEOUT_MSEC, ms],
        )

    def run(self) -> None:
        is_file = os.path.isfile(self.url)
        log.info("камера %s: старт (%s)", self.camera_id, safe_url(self.url))
        try:
            self._set_stream(False)   # в БД мог остаться устаревший is_active=true: пока не пришёл кадр, потока нет
            while not self.stop_event.is_set():
                cap = self._open()
                if cap.isOpened():
                    try:
                        self._read_loop(cap, is_file)
                    except Exception:
                        log.exception("камера %s: ошибка обработки", self.camera_id)
                    finally:
                        cap.release()
                else:
                    log.warning("камера %s: не удалось открыть источник %s", self.camera_id, safe_url(self.url))
                self._set_stream(False)
                if is_file:
                    self.finished = True  # файл не переоткрываем
                    break
                if not self.stop_event.is_set():
                    log.warning("камера %s: нет потока, переподключение через %s с", self.camera_id, self.cfg.reconnect_sec)
                    self.stop_event.wait(self.cfg.reconnect_sec)
        finally:
            self._set_stream(False)
            log.info("камера %s: остановлена", self.camera_id)

    def _read_loop(self, cap, is_file: bool) -> None:
        fps = cap.get(cv2.CAP_PROP_FPS) or 25
        step = self.cfg.frame_step
        pace = is_file and self.cfg.pace_files
        started = time.monotonic()
        idx = 0
        while not self.stop_event.is_set():
            if pace:  # файл воспроизводим как живой поток
                delay = started + idx / fps - time.monotonic()
                if delay > 0 and self.stop_event.wait(delay):
                    return
            if idx % step == 0:
                ok, frame = cap.read()
            else:
                ok, frame = cap.grab(), None  # лишние кадры только пропускаем, без декодирования
            if not ok:
                return
            self._mark_alive()
            if frame is not None:
                self._set_stream(True)
                self._process(frame)
            idx += 1

    def _set_stream(self, is_active: bool) -> None:
        """Обновляет cameras.is_active (есть ли видеопоток) и last_frame_time; не чаще раза в TOUCH_INTERVAL_SEC."""
        now = time.monotonic()
        if is_active != self._stream or now - self._last_touch >= TOUCH_INTERVAL_SEC:
            db.set_camera_state(self.camera_id, is_active, utcnow() if is_active else None)
            self._stream = is_active
            self._last_touch = now

    # ---------- обработка кадра ----------

    def _reload_zones_if_needed(self, now: float) -> None:
        if self._zones_loaded_at is not None and now - self._zones_loaded_at < self.cfg.zones_reload_sec:
            return
        self._zone_shapes = build_shapes(db.get_zones(self.camera_id))
        self._zones_loaded_at = now

    def _process(self, frame) -> None:
        now = time.monotonic()
        self._reload_zones_if_needed(now)

        persons = self.detector.detect(frame)
        has_zones = bool(self._zone_shapes)
        h, w = frame.shape[:2]

        # Группируем людей по зонам. Ключ None: зоны не заданы (вся картинка - зона)
        # либо человек вне всех зон (за забором).
        groups: Dict[Optional[int], list] = {}
        for p in persons:
            zone_id = None
            if has_zones:
                fx, fy = p.foot_point
                zone = find_zone(self._zone_shapes, min(max(fx / w, 0.0), 1.0), min(max(fy / h, 0.0), 1.0))
                zone_id = zone.id if zone else None
            groups.setdefault(zone_id, []).append(p)

        def is_alert(key: Optional[int]) -> bool:
            return key is not None or not has_zones

        # Какие группы заслуживают новой записи: появились, изменилось число людей,
        # либо прошло cooldown секунд с прошлой записи.
        to_create: List[Optional[int]] = []
        for key, group in groups.items():
            count = len(group)
            st = self._groups.get(key)
            if st is None or count != st.count or now - st.sent_at >= self.cfg.cooldown_sec:
                to_create.append(key)
                self._groups[key] = _GroupState(count, now, now)
            else:
                st.seen_at = now
        for key in [k for k, st in self._groups.items() if k not in groups and now - st.seen_at > self.cfg.cooldown_sec]:
            del self._groups[key]  # группы давно нет в кадре - при появлении снова создадим запись сразу

        if not to_create:
            return

        detected_time = utcnow()
        frame_key = self._save_snapshot(frame, groups, is_alert, detected_time)
        rows = [
            dict(
                camera_id=self.camera_id,
                zone_id=key,
                detected_time=detected_time,
                person_count=len(groups[key]),
                confidence=max(p.conf for p in groups[key]),
                frame_key=frame_key,
                is_alert=is_alert(key),
            )
            for key in to_create
        ]
        for d in db.create_detections(rows):
            log.info(
                "камера %s: detection %s зона=%s людей=%s conf=%.2f is_alert=%s",
                self.camera_id, d.id[:8], d.zone_id, d.person_count, d.confidence, d.is_alert,
            )
        self.notify_sender()

    def _save_snapshot(self, frame, groups, is_alert, ts) -> Optional[str]:
        """Кладёт кадр с рамками (красные - в зоне, зелёные - вне зоны) в буфер в памяти.
        Возвращает frame_key - будущий ключ объекта в MinIO центра (None, если кадр не закодировался)."""
        img = frame.copy()
        for key, group in groups.items():
            color = RED if is_alert(key) else GREEN
            for p in group:
                x1, y1, x2, y2 = int(p.x1), int(p.y1), int(p.x2), int(p.y2)
                cv2.rectangle(img, (x1, y1), (x2, y2), color, 2)
                cv2.putText(img, f"{p.conf:.2f}", (x1, max(15, y1 - 5)), cv2.FONT_HERSHEY_SIMPLEX, 0.6, color, 2)

        ok, buf = cv2.imencode(".jpg", img, [cv2.IMWRITE_JPEG_QUALITY, self.cfg.jpeg_quality])
        if not ok:
            log.error("камера %s: не удалось закодировать кадр в jpg", self.camera_id)
            return None
        key = f"{self.cfg.node_id}/cam{self.camera_id}/{ts:%Y%m%d}/{uuid.uuid4()}.jpg"
        self.buffer.put(key, buf.tobytes(), alert=any(is_alert(k) for k in groups))
        return key
