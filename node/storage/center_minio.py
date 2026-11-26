"""Загрузка снимков в MinIO центра. Бакет принадлежит центру: узел его не создаёт."""
import io
import logging

log = logging.getLogger(__name__)


class UploadError(Exception):
    """MinIO центра недоступен или вернул ошибку."""


class CenterImageUploader:
    def __init__(self, endpoint: str, access_key: str, secret_key: str, bucket: str, secure: bool = False):
        import urllib3
        from minio import Minio

        # Короткие таймауты: недоступный MinIO не должен надолго подвешивать отправщик.
        http = urllib3.PoolManager(
            timeout=urllib3.Timeout(connect=3, read=10),
            retries=urllib3.Retry(total=1, backoff_factor=0.3),
        )
        self._client = Minio(endpoint, access_key=access_key, secret_key=secret_key, secure=secure, http_client=http)
        self._bucket = bucket

    @classmethod
    def from_config(cls, cfg) -> "CenterImageUploader":
        if not (cfg.center_minio_access_key and cfg.center_minio_secret_key):
            raise SystemExit("не заданы CENTER_MINIO_ACCESS_KEY / CENTER_MINIO_SECRET_KEY")
        return cls(cfg.center_minio_endpoint, cfg.center_minio_access_key, cfg.center_minio_secret_key,
                   cfg.center_minio_bucket, cfg.center_minio_secure)

    def put(self, key: str, data: bytes) -> None:
        try:
            self._client.put_object(self._bucket, key, io.BytesIO(data), length=len(data), content_type="image/jpeg")
        except Exception as e:
            raise UploadError(f"put {key}: {e}") from e

    def exists(self, key: str) -> bool:
        """Есть ли объект у центра. Нужно после перезапуска узла: заливали ли снимок до остановки."""
        try:
            self._client.stat_object(self._bucket, key)
            return True
        except Exception as e:
            if getattr(e, "code", "") in ("NoSuchKey", "NoSuchObject", "NotFound"):
                return False
            raise UploadError(f"stat {key}: {e}") from e
