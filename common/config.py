"""
FILE: common/config.py
THUỘC PHẦN: Thư viện dùng chung (cả nhóm)

NÓ LÀM GÌ:
    Đọc tất cả "cài đặt" của hệ thống (địa chỉ Kafka, mật khẩu MinIO, địa chỉ
    MongoDB...) từ biến môi trường rồi gom vào một đối tượng duy nhất tên là
    `settings`.

    Biến môi trường giống như những tờ giấy nhớ dán lên máy tính: chương trình
    không ghi cứng "Kafka ở localhost:9094" trong code mà đọc tờ giấy nhớ
    KAFKA_BOOTSTRAP. Khi chạy trên máy cá nhân, tờ giấy ghi "localhost:9094";
    khi chạy trên Kubernetes, tờ giấy ghi "cryptoguard-kafka-bootstrap:9092".
    Code không cần sửa một dòng nào.

VÌ SAO CẦN:
    - Không lộ mật khẩu trong code (mật khẩu nằm ở file .env, file này không
      được đưa lên git).
    - Cùng một code chạy được ở nhiều môi trường (máy cá nhân, Docker, K8s).

ĐẦU VÀO:
    - Biến môi trường của hệ điều hành.
    - File `.env` ở thư mục gốc repo (nếu có). Xem mẫu ở `.env.example`.

CÁCH DÙNG:
    from common.config import settings
    print(settings.kafka_bootstrap)

THUẬT NGỮ:
    dataclass = một cách viết class ngắn gọn trong Python, chỉ để chứa dữ liệu.
    frozen    = đối tượng không sửa được sau khi tạo, tránh vô tình ghi đè cấu hình.
"""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path

# Thư mục gốc của repo: common/config.py -> lên 2 cấp.
REPO_ROOT = Path(__file__).resolve().parent.parent


def _load_dotenv(path: Path) -> None:
    """Đọc file .env đơn giản (KEY=VALUE mỗi dòng) vào biến môi trường.

    Tự viết thay vì dùng thư viện python-dotenv để `common` không phụ thuộc
    thêm gói nào. Biến đã có sẵn trong môi trường thì KHÔNG bị ghi đè, nhờ vậy
    giá trị do Docker/K8s truyền vào luôn được ưu tiên.
    """
    if not path.exists():
        return
    for raw_line in path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        key = key.strip()
        value = value.strip().strip('"').strip("'")
        os.environ.setdefault(key, value)


_load_dotenv(REPO_ROOT / ".env")


def _env(name: str, default: str) -> str:
    return os.environ.get(name, default)


def _env_int(name: str, default: int) -> int:
    return int(os.environ.get(name, default))


def _env_float(name: str, default: float) -> float:
    return float(os.environ.get(name, default))


def _env_bool(name: str, default: bool) -> bool:
    return os.environ.get(name, str(default)).strip().lower() in {"1", "true", "yes", "on"}


@dataclass(frozen=True)
class Settings:
    # ---- Môi trường chung ----
    env: str = field(default_factory=lambda: _env("CG_ENV", "local"))
    log_level: str = field(default_factory=lambda: _env("LOG_LEVEL", "INFO"))
    pairs_file: str = field(default_factory=lambda: _env("PAIRS_FILE", str(REPO_ROOT / "config" / "pairs.yaml")))

    # ---- Kafka ----
    kafka_bootstrap: str = field(default_factory=lambda: _env("KAFKA_BOOTSTRAP", "localhost:9094"))
    kafka_client_id: str = field(default_factory=lambda: _env("KAFKA_CLIENT_ID", "cryptoguard"))

    # ---- MinIO (S3) ----
    s3_endpoint: str = field(default_factory=lambda: _env("S3_ENDPOINT", "http://localhost:9000"))
    s3_access_key: str = field(default_factory=lambda: _env("S3_ACCESS_KEY", "minioadmin"))
    s3_secret_key: str = field(default_factory=lambda: _env("S3_SECRET_KEY", "minioadmin123"))
    s3_region: str = field(default_factory=lambda: _env("S3_REGION", "us-east-1"))
    bronze_bucket: str = field(default_factory=lambda: _env("BRONZE_BUCKET", "bronze"))
    warehouse_bucket: str = field(default_factory=lambda: _env("WAREHOUSE_BUCKET", "warehouse"))

    # ---- Postgres (Iceberg JDBC catalog, Airflow, MLflow) ----
    pg_host: str = field(default_factory=lambda: _env("PG_HOST", "localhost"))
    pg_port: int = field(default_factory=lambda: _env_int("PG_PORT", 5432))
    pg_user: str = field(default_factory=lambda: _env("PG_USER", "cryptoguard"))
    pg_password: str = field(default_factory=lambda: _env("PG_PASSWORD", "cryptoguard123"))
    iceberg_catalog_db: str = field(default_factory=lambda: _env("ICEBERG_CATALOG_DB", "iceberg_catalog"))

    # ---- MongoDB ----
    mongo_uri: str = field(default_factory=lambda: _env("MONGO_URI", "mongodb://cryptoguard:cryptoguard123@localhost:27017/?authSource=admin"))
    mongo_db: str = field(default_factory=lambda: _env("MONGO_DB", "cryptoguard"))

    # ---- Redis ----
    redis_url: str = field(default_factory=lambda: _env("REDIS_URL", "redis://localhost:6379/0"))

    # ---- MLflow ----
    mlflow_tracking_uri: str = field(default_factory=lambda: _env("MLFLOW_TRACKING_URI", "http://localhost:5000"))

    # ---- Metric cho Prometheus ----
    metrics_port: int = field(default_factory=lambda: _env_int("METRICS_PORT", 9100))

    # ---- Tham số phát hiện (Detector) ----
    watermark_seconds: int = field(default_factory=lambda: _env_int("WATERMARK_SECONDS", 5))
    rule_volume_z: float = field(default_factory=lambda: _env_float("RULE_VOLUME_Z", 5.0))
    rule_price_change_pct: float = field(default_factory=lambda: _env_float("RULE_PRICE_CHANGE_PCT", 15.0))
    rule_taker_buy_ratio: float = field(default_factory=lambda: _env_float("RULE_TAKER_BUY_RATIO", 0.75))
    rule_dump_drop_pct: float = field(default_factory=lambda: _env_float("RULE_DUMP_DROP_PCT", -20.0))

    # ---- Binance: dùng endpoint dự phòng nếu IP bị chặn (VM ở Mỹ) ----
    binance_ws_url: str = field(default_factory=lambda: _env("BINANCE_WS_URL", "wss://stream.binance.com:9443/stream"))
    eth_ws_url: str = field(default_factory=lambda: _env("ETH_WS_URL", "wss://ethereum-rpc.publicnode.com"))

    # ---- Bật/tắt tính năng ----
    enable_wallet_enrichment: bool = field(default_factory=lambda: _env_bool("ENABLE_WALLET_ENRICHMENT", True))

    @property
    def iceberg_jdbc_url(self) -> str:
        return f"jdbc:postgresql://{self.pg_host}:{self.pg_port}/{self.iceberg_catalog_db}"


# Đối tượng duy nhất cả hệ thống dùng chung.
settings = Settings()
