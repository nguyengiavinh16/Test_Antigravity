"""
FILE: scripts/check_connectivity.py
THUỘC PHẦN: Người 1 – Kiểm tra kết nối các dịch vụ hạ tầng

NÓ LÀM GÌ:
    Kiểm tra nhanh tình trạng kết nối tới Kafka, MinIO, Postgres, MongoDB, Redis
    và MLflow dựa trên cấu hình `common.config.settings` để phát hiện dịch vụ nào
    chưa sẵn sàng trước khi chạy demo.

CÁCH CHẠY:
    python -m scripts.check_connectivity
"""

from __future__ import annotations

import logging
import socket
from urllib.parse import urlparse

from common.config import settings
from common.log import setup_logging

log = logging.getLogger(__name__)


def _tcp_check(host: str, port: int, timeout: float = 2.0) -> bool:
    try:
        with socket.create_connection((host, port), timeout=timeout):
            return True
    except OSError:
        return False


def check_all() -> dict[str, bool]:
    kafka_host, kafka_port = (settings.kafka_bootstrap.split(",", 1)[0].split(":") + ["9092"])[:2]
    s3_parsed = urlparse(settings.s3_endpoint)
    mlflow_parsed = urlparse(settings.mlflow_tracking_uri)
    redis_parsed = urlparse(settings.redis_url)
    mongo_host = "localhost" if "localhost" in settings.mongo_uri else "mongo"

    results = {
        "kafka": _tcp_check(kafka_host, int(kafka_port)),
        "minio": _tcp_check(s3_parsed.hostname or "localhost", s3_parsed.port or 9000),
        "postgres": _tcp_check(settings.pg_host, settings.pg_port),
        "redis": _tcp_check(redis_parsed.hostname or "localhost", redis_parsed.port or 6379),
        "mongo": _tcp_check(mongo_host, 27017),
        "mlflow": _tcp_check(mlflow_parsed.hostname or "localhost", mlflow_parsed.port or 5000),
    }
    return results


def main() -> int:
    setup_logging("check-connectivity")
    res = check_all()
    for name, ok in res.items():
        log.info("%-10s : %s", name, "OK" if ok else "UNREACHABLE")
    return 0 if all(res.values()) else 1


if __name__ == "__main__":
    raise SystemExit(main())
