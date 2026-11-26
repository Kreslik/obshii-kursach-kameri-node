"""Буфер снимков в памяти.

Локального хранилища на подстанции нет: снимок живёт в оперативной памяти от момента
детекции до успешной загрузки в MinIO центра. Объём ограничен: если центр недоступен долго,
самые старые снимки вытесняются (сначала снимки без тревоги, потом тревожные).
При перезапуске узла содержимое буфера теряется, записи в SQLite остаются.
"""
import logging
import threading
from collections import OrderedDict
from typing import Optional, Tuple

log = logging.getLogger(__name__)


class MemorySnapshotBuffer:
    def __init__(self, max_bytes: int):
        self._max_bytes = max_bytes
        self._lock = threading.Lock()
        self._items: "OrderedDict[str, Tuple[bytes, bool]]" = OrderedDict()  # ключ -> (jpg, is_alert)
        self._bytes = 0
        self._evicted = 0

    def put(self, key: str, data: bytes, alert: bool) -> None:
        with self._lock:
            old = self._items.pop(key, None)
            if old is not None:
                self._bytes -= len(old[0])
            self._items[key] = (data, alert)
            self._bytes += len(data)
            self._evict()

    def get(self, key: str) -> Optional[bytes]:
        with self._lock:
            item = self._items.get(key)
            return item[0] if item else None

    def discard(self, key: str) -> None:
        with self._lock:
            item = self._items.pop(key, None)
            if item is not None:
                self._bytes -= len(item[0])

    def stats(self) -> Tuple[int, int]:
        """(количество снимков, байт в буфере)"""
        with self._lock:
            return len(self._items), self._bytes

    def _evict(self) -> None:
        while self._bytes > self._max_bytes and len(self._items) > 1:
            victim = next((k for k, (_, alert) in self._items.items() if not alert), None)  # старейший без тревоги
            if victim is None:
                victim = next(iter(self._items))  # старейший тревожный
            data, alert = self._items.pop(victim)
            self._bytes -= len(data)
            self._evicted += 1
            log.warning("буфер снимков переполнен (%s МБ), удалён снимок %s%s; всего удалено: %s",
                        self._max_bytes // (1024 * 1024), victim, " (тревога)" if alert else "", self._evicted)
