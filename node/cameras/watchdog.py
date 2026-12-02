"""Сторож камер: если от камеры нет кадров дольше camera_offline_after_sec, пишет в shutdown_logs is_active=false.

Работает отдельным потоком, потому что поток самой камеры может надолго зависнуть в чтении потока.
Запись создаётся один раз за простой. Когда кадры вернутся, поток камеры сам запишет is_active=true.
"""
import logging
import threading

from node import db

log = logging.getLogger(__name__)


class CameraWatchdog(threading.Thread):
    def __init__(self, cfg, manager, on_shutdown_log, stop_event: threading.Event):
        super().__init__(name="watchdog", daemon=True)
        self.cfg = cfg
        self.manager = manager
        self.on_shutdown_log = on_shutdown_log  # будит отправщика
        self.stop_event = stop_event

    def run(self) -> None:
        while not self.stop_event.wait(self.cfg.watchdog_interval_sec):
            for worker in self.manager.workers():
                if worker.finished or worker.stop_event.is_set():
                    continue  # тестовый файл закончился или камеру останавливают: это не простой
                started = worker.check_outage(self.cfg.camera_offline_after_sec)
                if started is None:
                    continue
                try:
                    db.set_camera_state(worker.camera_id, False)
                    entry = db.create_shutdown_log(worker.camera_id, started, is_active=False)
                except Exception:
                    log.exception("камера %s: не удалось записать простой, повторим", worker.camera_id)
                    worker.reset_outage_report()
                    continue
                worker.outage_logged()
                log.warning("камера %s не отвечает с %s, запись %s", worker.camera_id, started.isoformat(), entry.id[:8])
                self.on_shutdown_log()
