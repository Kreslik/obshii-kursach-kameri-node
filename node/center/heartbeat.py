"""Раз в HEARTBEAT_INTERVAL_SEC сообщает центру через Kafka, что узел жив: отправляет Sender и Time."""
import logging
import threading

from node.center import messages

log = logging.getLogger(__name__)


class HeartbeatSender(threading.Thread):
    def __init__(self, cfg, publisher, stop_event: threading.Event):
        super().__init__(name="heartbeat", daemon=True)
        self.cfg = cfg
        self.publisher = publisher
        self.stop_event = stop_event
        self._center_up = None

    def run(self) -> None:
        while not self.stop_event.is_set():
            try:
                ok = self.publisher.send(
                    self.cfg.topic_heartbeat, str(self.cfg.sender_id), messages.heartbeat_message(self.cfg)
                )
            except Exception:
                log.exception("ошибка heartbeat")
                ok = False
            if ok != self._center_up:
                if ok:
                    log.info("heartbeat: Kafka принимает сообщения")
                else:
                    log.warning("heartbeat: сообщение не доставлено")
                self._center_up = ok
            self.stop_event.wait(self.cfg.heartbeat_interval_sec)
