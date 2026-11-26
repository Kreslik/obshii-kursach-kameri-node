"""Подключение к БД: engine, инициализация, сессии."""
import logging
import time
from contextlib import contextmanager
from pathlib import Path

from sqlalchemy import create_engine, event
from sqlalchemy.exc import OperationalError
from sqlalchemy.orm import sessionmaker

from node.db.models import Base

log = logging.getLogger(__name__)

_engine = None
_SessionFactory = None


def init_db(db_url: str) -> None:
    global _engine, _SessionFactory
    kwargs = {"pool_pre_ping": True}  # проверка соединения перед использованием
    if db_url.startswith("sqlite"):
        # timeout: при одновременной записи из нескольких потоков ждём до 30 с вместо "database is locked"
        kwargs["connect_args"] = {"check_same_thread": False, "timeout": 30}
        path = db_url[len("sqlite:///"):] if db_url.startswith("sqlite:///") else ""
        if path and path != ":memory:":
            Path(path).parent.mkdir(parents=True, exist_ok=True)

    _engine = create_engine(db_url, **kwargs)

    if db_url.startswith("sqlite"):
        @event.listens_for(_engine, "connect")
        def _sqlite_pragmas(dbapi_conn, _record):
            cur = dbapi_conn.cursor()
            cur.execute("PRAGMA journal_mode=WAL")   # параллельные чтение и запись из разных потоков
            cur.execute("PRAGMA foreign_keys=ON")
            cur.close()

    # Новые таблицы (например shutdown_logs) создаются в уже существующей БД сами.
    attempts = 30
    for attempt in range(1, attempts + 1):
        try:
            Base.metadata.create_all(_engine)
            break
        except OperationalError as e:
            if attempt == attempts:
                raise
            log.warning("БД недоступна (%s/%s): %s", attempt, attempts, str(e).splitlines()[0])
            time.sleep(2)
    _SessionFactory = sessionmaker(bind=_engine, expire_on_commit=False)


@contextmanager
def session_scope():
    session = _SessionFactory()
    try:
        yield session
        session.commit()
    except Exception:
        session.rollback()
        raise
    finally:
        session.close()
