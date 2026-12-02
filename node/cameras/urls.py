"""Адреса камер: в журнал пароль попадать не должен."""
from urllib.parse import urlsplit, urlunsplit


def safe_url(url: str) -> str:
    """rtsp://user:pass@host:554/x -> rtsp://user:***@host:554/x. Адреса без пароля возвращаются как есть."""
    try:
        parts = urlsplit(url)
        if not parts.password:
            return url
        host = parts.hostname or ""
        if ":" in host:          # IPv6
            host = f"[{host}]"
        if parts.port:
            host += f":{parts.port}"
        return urlunsplit(parts._replace(netloc=f"{parts.username}:***@{host}"))
    except ValueError:
        return "<адрес камеры скрыт>"
