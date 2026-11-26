"""Управление камерами и зонами в БД узла.

В Docker запускайте внутри работающего контейнера:
    docker compose exec node python -m node.manage list

    python -m node.manage init-db
    python -m node.manage add-camera --name "Камера 1" --url rtsp://user:pass@10.0.0.5/stream1
    python -m node.manage add-camera --name "Тест" --url papka/video1.mp4
    python -m node.manage add-zone --camera 1 --name "Территория" --polygons "[[[0.1,0.3],[0.9,0.3],[0.9,0.95],[0.1,0.95]]]"
    python -m node.manage set-active --camera 1 --off
    python -m node.manage list
    python -m node.manage stats

Координаты полигона - доли от ширины и высоты кадра (0..1).
У камеры без зон тревогой считается любой человек в кадре.
"""
import argparse
import json

from sqlalchemy import select

from node import db
from node.config import get_db_url
from node.db import Camera, Zone
from node.timeutil import iso
from node.vision.zones import parse_polygons


def cmd_add_camera(args):
    with db.session_scope() as s:
        camera = Camera(name=args.name, rtsp_url=args.url, is_active=not args.inactive, status="offline")
        s.add(camera)
        s.flush()
        print(f"камера добавлена: id={camera.id}")


def cmd_add_zone(args):
    polygons = parse_polygons(json.loads(args.polygons))
    with db.session_scope() as s:
        if s.get(Camera, args.camera) is None:
            raise SystemExit(f"камеры с id={args.camera} нет")
        zone = Zone(camera_id=args.camera, name=args.name, polygons=polygons)
        s.add(zone)
        s.flush()
        print(f"зона добавлена: id={zone.id}")


def cmd_set_active(args):
    with db.session_scope() as s:
        camera = s.get(Camera, args.camera)
        if camera is None:
            raise SystemExit(f"камеры с id={args.camera} нет")
        camera.is_active = not args.off
        print(f"камера {camera.id}: is_active={camera.is_active}")


def cmd_list(_args):
    with db.session_scope() as s:
        for c in s.scalars(select(Camera).order_by(Camera.id)):
            print(f"[{c.id}] {c.name}  active={c.is_active}  status={c.status}  last_frame={iso(c.last_frame_time)}")
            print(f"     url: {c.rtsp_url}")
            for z in c.zones:
                print(f"     зона {z.id}: {z.name} (полигонов: {len(z.polygons)})")


def cmd_stats(_args):
    st = db.get_stats()
    print(f"detections: всего {st['detections']}, тревог {st['alerts']}, не отправлено {st['unsent_detections']}")
    print(f"shutdown_logs: всего {st['shutdown_logs']}, не отправлено {st['unsent_shutdown_logs']}")


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    sub = parser.add_subparsers(dest="cmd", required=True)

    sub.add_parser("init-db", help="создать таблицы")

    p = sub.add_parser("add-camera")
    p.add_argument("--name", required=True)
    p.add_argument("--url", required=True, help="RTSP-адрес или путь к видеофайлу")
    p.add_argument("--inactive", action="store_true")
    p.set_defaults(func=cmd_add_camera)

    p = sub.add_parser("add-zone")
    p.add_argument("--camera", type=int, required=True)
    p.add_argument("--name", required=True)
    p.add_argument("--polygons", required=True, help="JSON: [[[x,y],...], ...], координаты 0..1")
    p.set_defaults(func=cmd_add_zone)

    p = sub.add_parser("set-active")
    p.add_argument("--camera", type=int, required=True)
    p.add_argument("--off", action="store_true", help="отключить камеру")
    p.set_defaults(func=cmd_set_active)

    sub.add_parser("list").set_defaults(func=cmd_list)
    sub.add_parser("stats").set_defaults(func=cmd_stats)

    args = parser.parse_args()
    db.init_db(get_db_url())
    if args.cmd == "init-db":
        print("БД готова")
        return
    args.func(args)


if __name__ == "__main__":
    main()
