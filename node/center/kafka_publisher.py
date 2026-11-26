"""Продюсер Kafka. send() возвращает True только после подтверждения доставки брокером."""
import json
import logging

log = logging.getLogger(__name__)


class KafkaPublisher:
    def __init__(self, bootstrap: str, client_id: str, delivery_timeout_ms: int = 10000, extra: dict = None):
        from confluent_kafka import KafkaException, Producer

        self._kafka_exception = KafkaException
        conf = {
            "bootstrap.servers": bootstrap,
            "client.id": client_id,
            "acks": "all",
            "enable.idempotence": True,                # брокер отбрасывает дубли при внутренних повторах
            "message.timeout.ms": delivery_timeout_ms,  # по истечении сообщение гарантированно снимается с очереди
        }
        conf.update(extra or {})
        self._producer = Producer(conf)
        self._flush_timeout = delivery_timeout_ms / 1000 + 2

    @classmethod
    def from_config(cls, cfg) -> "KafkaPublisher":
        return cls(cfg.kafka_bootstrap, f"substation-{cfg.sender_id}", cfg.kafka_delivery_timeout_ms, cfg.kafka_extra)

    def send(self, topic: str, key: str, payload: dict) -> bool:
        outcome = {}

        def on_delivery(err, _msg):
            outcome["err"] = err

        value = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        try:
            self._producer.produce(topic, key=key.encode("utf-8"), value=value, on_delivery=on_delivery)
        except (BufferError, self._kafka_exception) as e:
            log.warning("Kafka: не удалось поставить сообщение в очередь (%s): %s", topic, e)
            return False

        remaining = self._producer.flush(self._flush_timeout)
        if "err" not in outcome:
            # Подтверждения нет, сообщение ещё в очереди. Возможна повторная доставка при следующей попытке:
            # центр отсеивает такие дубли по полю id.
            log.warning("Kafka: нет подтверждения доставки (%s), в очереди осталось %s", topic, remaining)
            return False
        if outcome["err"] is not None:
            log.warning("Kafka: сообщение не доставлено (%s): %s", topic, outcome["err"])
            return False
        return True

    def close(self) -> None:
        self._producer.flush(5)
