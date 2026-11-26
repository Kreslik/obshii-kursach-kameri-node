"""Обёртка над YOLO: поиск людей на кадре."""
import threading
from dataclasses import dataclass
from typing import List, Tuple

PERSON_CLASS = 0  # в COCO класс 0 = person


@dataclass
class Person:
    x1: float
    y1: float
    x2: float
    y2: float
    conf: float

    @property
    def foot_point(self) -> Tuple[float, float]:
        """Точка на земле под человеком (середина нижней грани рамки) - по ней проверяем зону."""
        return (self.x1 + self.x2) / 2, self.y2


class PersonDetector:
    """Одна модель на все камеры. Вызовы идут по очереди (модель не потокобезопасна)."""

    def __init__(self, weights: str, conf: float):
        from ultralytics import YOLO  # импорт здесь, чтобы остальной код не требовал ultralytics

        self._model = YOLO(weights)
        self._conf = conf
        self._lock = threading.Lock()

    def detect(self, frame) -> List[Person]:
        with self._lock:
            result = self._model.predict(frame, classes=[PERSON_CLASS], conf=self._conf, verbose=False)[0]
        boxes = result.boxes.xyxy.tolist()
        confs = result.boxes.conf.tolist()
        return [Person(x1, y1, x2, y2, c) for (x1, y1, x2, y2), c in zip(boxes, confs)]
