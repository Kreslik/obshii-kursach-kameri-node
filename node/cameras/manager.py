"""Следит за таблицей cameras: запускает потоки для активных камер, останавливает отключённые."""
import logging
import threading
from typing import Dict, List

from node import db
from node.cameras.worker import CameraWorker

log = logging.getLogger(__name__)


class CameraManager:
    def __init__(self, cfg, detector, buffer, notify_sender):
        self.cfg = cfg
        self.detector = detector
        self.buffer = buffer
        self.notify_sender = notify_sender
        self._lock = threading.Lock()
        self._workers: Dict[int, CameraWorker] = {}

    def workers(self) -> List[CameraWorker]:
        """Снимок текущих потоков (для watchdog)."""
        with self._lock:
            return list(self._workers.values())

    def sync(self) -> None:
        cameras = {c.id: c for c in db.get_active_cameras()}

        with self._lock:
            current = dict(self._workers)

        for cam_id, worker in current.items():
            camera = cameras.get(cam_id)
            if camera is None or worker.url != camera.rtsp_url:
                log.info("камера %s: отключена или изменён адрес, останавливаем", cam_id)
                worker.stop()
                worker.join(timeout=5)
                with self._lock:
                    self._workers.pop(cam_id, None)

        for cam_id, camera in cameras.items():
            with self._lock:
                worker = self._workers.get(cam_id)
            if worker is not None and (worker.is_alive() or worker.finished):
                continue
            if worker is not None:
                log.warning("камера %s: поток завершился аварийно, перезапуск", cam_id)
            worker = CameraWorker(camera, self.cfg, self.detector, self.buffer, self.notify_sender)
            worker.start()
            with self._lock:
                self._workers[cam_id] = worker

    def stop_all(self) -> None:
        workers = self.workers()
        for worker in workers:
            worker.stop()
        for worker in workers:
            worker.join(timeout=5)
