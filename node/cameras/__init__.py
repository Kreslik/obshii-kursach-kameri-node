"""Камеры.

    worker.py    - поток одной камеры: видео, YOLO, зоны, запись в detections
    manager.py   - следит за таблицей cameras, запускает и останавливает потоки
    watchdog.py  - замечает камеры без кадров и пишет shutdown_logs
"""
