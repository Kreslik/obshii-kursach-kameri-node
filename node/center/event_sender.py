"""Отправка событий и логов в центр.

Порядок для каждой детекции:
  1. снимок заливается в MinIO центра (при неудаче повтор позже);
  2. когда снимок залит, JSON уходит в Kafka;
  3. после подтверждения доставки is_sended = true.
Сообщения о видеопотоке камер (camera.status) идут первыми, потом тревоги, потом остальные детекции.
"""
import logging
import threading
import time
from typing import Optional, Tuple

from node import db
from node.center import messages
from node.storage import UploadError

log = logging.getLogger(__name__)

BATCH = 50


class EventSender(threading.Thread):
    """Новая запись будит поток, и она уходит сразу. Если центр недоступен (Kafka или MinIO),
    следующая попытка не раньше чем через retry_interval_sec, сколько бы новых записей ни появилось."""

    def __init__(self, cfg, buffer, uploader, publisher, stop_event: threading.Event):
        super().__init__(name="event-sender", daemon=True)
        self.cfg = cfg
        self.buffer = buffer
        self.uploader = uploader
        self.publisher = publisher
        self.stop_event = stop_event
        self._wake = threading.Event()
        self._wake.set()  # на старте сразу досылаем то, что осталось с прошлого запуска
        self._blocked_until = 0.0
        self._center_up = None
        self._uploaded = set()  # ключи снимков, уже лежащих в MinIO центра (пока есть неотправленные записи на них)

    def notify(self) -> None:
        self._wake.set()

    def run(self) -> None:
        while not self.stop_event.is_set():
            now = time.monotonic()
            blocked = now < self._blocked_until
            self._wake.wait(self._blocked_until - now if blocked else self.cfg.retry_interval_sec)
            self._wake.clear()
            if self.stop_event.is_set():
                break
            if time.monotonic() < self._blocked_until:
                continue
            try:
                ok = self._flush_logs() and self._flush_detections()
            except Exception:
                log.exception("ошибка при отправке событий")
                ok = False
            if not ok:
                self._blocked_until = time.monotonic() + self.cfg.retry_interval_sec

    # ---------- состояние видеопотока камер (camera.status) ----------

    def _flush_logs(self) -> bool:
        while not self.stop_event.is_set():
            batch = db.get_unsent_shutdown_logs(BATCH)
            if not batch:
                return True
            for entry in batch:
                message = messages.camera_status_message(self.cfg, entry)
                if not self.publisher.send(self.cfg.topic_camera_status, f"{self.cfg.node_id}:{entry.camera_id}", message):
                    self._set_center_state(False)
                    return False
                db.mark_shutdown_log_sent(entry.id)
                self._set_center_state(True)
        return True

    # ---------- детекции ----------

    def _flush_detections(self) -> bool:
        for alert_flag in (True, False):  # сначала тревоги
            while not self.stop_event.is_set():
                batch = db.get_unsent_detections(alert_flag, BATCH)
                if not batch:
                    break
                for detection in batch:
                    ok, frame_key = self._prepare_image(detection.frame_key)
                    if not ok:
                        self._set_center_state(False)
                        return False
                    message = messages.detection_message(self.cfg, detection, frame_key)
                    if not self.publisher.send(self.cfg.topic_detections, f"{self.cfg.node_id}:{detection.camera_id}", message):
                        self._set_center_state(False)
                        return False
                    db.mark_detection_sent(detection.id)
                    self._release_image(detection.frame_key)
                    self._set_center_state(True)
        return True

    def _prepare_image(self, frame_key: Optional[str]) -> Tuple[bool, Optional[str]]:
        """Убеждается, что снимок лежит в MinIO центра.
        Возвращает (ok, ключ для сообщения). ok = False: MinIO центра недоступен, повторим позже."""
        if not frame_key:
            return True, None
        if frame_key in self._uploaded:
            return True, frame_key

        data = self.buffer.get(frame_key)
        try:
            if data is not None:
                self.uploader.put(frame_key, data)
                self._uploaded.add(frame_key)
                self.buffer.discard(frame_key)  # залит - память больше не нужна
                return True, frame_key

            # Снимка нет в памяти: узел перезапускали или снимок вытеснен из буфера.
            # Если его успели залить до остановки, он уже у центра.
            if self.uploader.exists(frame_key):
                self._uploaded.add(frame_key)
                return True, frame_key
        except UploadError as e:
            log.warning("MinIO центра недоступен: %s", e)
            return False, None

        log.warning("снимок %s потерян (нет ни в памяти узла, ни у центра), событие уйдёт без кадра", frame_key)
        return True, None

    def _release_image(self, frame_key: Optional[str]) -> None:
        """Когда отправлены все записи, ссылающиеся на снимок, забываем про него."""
        if not frame_key:
            return
        try:
            if db.count_unsent_by_frame_key(frame_key) == 0:
                self._uploaded.discard(frame_key)
                self.buffer.discard(frame_key)
        except Exception:
            log.exception("не удалось освободить снимок %s", frame_key)

    def _set_center_state(self, up: bool) -> None:
        if up == self._center_up:
            return
        if up and self._center_up is False:
            log.info("центр снова доступен")
        elif not up:
            log.warning("центр недоступен, события копятся в БД, повтор через %s с", self.cfg.retry_interval_sec)
        self._center_up = up
