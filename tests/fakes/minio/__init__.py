"""Поддельный пакет minio (только для тестов)."""
from .error import S3Error


class _Resp:
    def __init__(self, data):
        self._d = data

    def read(self):
        return self._d


class Minio:
    instances = []
    fail = False

    def __init__(self, endpoint, access_key=None, secret_key=None, session_token=None, secure=True,
                 region=None, http_client=None, credentials=None, cert_check=True):
        assert http_client is not None
        self.endpoint, self.secure = endpoint, secure
        self.buckets = {"snapshots": {}}   # бакет создаёт центр, не узел
        self.made_buckets = 0
        Minio.instances.append(self)

    def _check(self):
        if Minio.fail:
            raise ConnectionError("minio недоступен")

    def make_bucket(self, bucket_name, location=None, object_lock=False):
        self.made_buckets += 1
        self.buckets[bucket_name] = {}

    def put_object(self, bucket_name, object_name, data, length, content_type="application/octet-stream", **kw):
        self._check()
        if bucket_name not in self.buckets:
            raise S3Error("NoSuchBucket")
        body = data.read()
        assert len(body) == length
        self.buckets[bucket_name][object_name] = body

    def stat_object(self, bucket_name, object_name, **kw):
        self._check()
        if object_name not in self.buckets.get(bucket_name, {}):
            raise S3Error("NoSuchKey")
        return object()

    def get_object(self, bucket_name, object_name, **kw):
        self._check()
        return _Resp(self.buckets[bucket_name][object_name])
