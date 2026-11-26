"""Поддельный confluent_kafka (только для тестов)."""


class KafkaException(Exception):
    pass


class Producer:
    instances = []
    mode = "ok"  # ok | error | noack | raise

    def __init__(self, conf):
        self.conf = conf
        self.sent = []
        self._pending = []
        Producer.instances.append(self)

    def produce(self, topic, key=None, value=None, on_delivery=None):
        if Producer.mode == "raise":
            raise BufferError("очередь продюсера переполнена")
        self._pending.append((topic, key, value, on_delivery))

    def flush(self, timeout=None):
        if Producer.mode == "noack":
            return len(self._pending)
        for topic, key, value, cb in self._pending:
            if Producer.mode == "ok":
                self.sent.append((topic, key, value))
                cb(None, None)
            else:
                cb("KafkaError{_MSG_TIMED_OUT}", None)
        self._pending = []
        return 0
