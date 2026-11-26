"""Геометрия зон.

Зона - охраняемая территория (внутри забора). Человек за забором в зону не попадает.
Координаты полигонов нормированы (0..1 от ширины и высоты кадра), поэтому не зависят
от разрешения камеры.
"""
import logging
from dataclasses import dataclass
from typing import List, Optional

import cv2
import numpy as np

log = logging.getLogger(__name__)


@dataclass
class ZoneShape:
    id: int
    name: str
    polygons: List[np.ndarray]  # каждый - массив N x 2, float32


def parse_polygons(raw) -> List[List[List[float]]]:
    """Проверяет формат и приводит к виду [[[x, y], ...], ...]. Бросает ValueError."""
    if not isinstance(raw, list) or not raw:
        raise ValueError("polygons должен быть непустым списком")
    first = raw[0]
    if isinstance(first, (list, tuple)) and first and isinstance(first[0], (int, float)):
        raw = [raw]  # передан один полигон - оборачиваем

    result = []
    for poly in raw:
        if not isinstance(poly, (list, tuple)) or len(poly) < 3:
            raise ValueError("в полигоне должно быть минимум 3 точки")
        points = []
        for point in poly:
            if not isinstance(point, (list, tuple)) or len(point) != 2:
                raise ValueError("точка должна быть парой [x, y]")
            x, y = float(point[0]), float(point[1])
            if not (0.0 <= x <= 1.0 and 0.0 <= y <= 1.0):
                raise ValueError("координаты должны быть в диапазоне 0..1")
            points.append([x, y])
        result.append(points)
    return result


def build_shapes(zones) -> List[ZoneShape]:
    """Строки таблицы zones -> готовые к проверке фигуры. Некорректные зоны пропускаются."""
    shapes = []
    for zone in zones:
        try:
            polygons = parse_polygons(zone.polygons)
        except (ValueError, TypeError) as e:
            log.warning("зона %s (%s) пропущена: %s", zone.id, zone.name, e)
            continue
        shapes.append(ZoneShape(zone.id, zone.name, [np.array(p, dtype=np.float32) for p in polygons]))
    return shapes


def find_zone(shapes: List[ZoneShape], x: float, y: float) -> Optional[ZoneShape]:
    """Первая зона, в которую попадает точка (x, y в нормированных координатах)."""
    point = (float(x), float(y))
    for shape in shapes:
        for polygon in shape.polygons:
            if cv2.pointPolygonTest(polygon, point, False) >= 0:  # внутри или на границе
                return shape
    return None
