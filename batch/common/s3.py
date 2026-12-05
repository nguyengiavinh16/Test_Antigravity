"""
FILE: batch/common/s3.py
THUỘC PHẦN: Người 4 – Batch, Lakehouse & Graph

NÓ LÀM GÌ:
    Quản lý việc đọc/ghi file ở tầng Bronze (tầng chứa dữ liệu thô nguyên bản) và
    xây dựng đường dẫn file đúng từng chữ theo `docs/data_contracts.md` mục 10.

    Hãy tưởng tượng tầng Bronze là một nhà kho lớn có các dãy kệ được đánh số
    nghiêm ngặt: kệ `binance_vision` xếp theo tên coin rồi theo ngày, kệ `ofac`
    xếp theo ngày... File này vừa là "sơ đồ kệ hàng" (các hàm `bronze_key_*`),
    vừa là "xe nâng hàng" (`BronzeStore`) biết cất file lên MinIO (S3) hoặc cất
    tạm vào một thư mục trên ổ cứng máy tính (`--local-dir`) khi chưa bật Docker.

VÌ SAO CẦN:
    1. Nếu người tải dữ liệu cất vào `bronze/binance/PEPE/...` còn job Spark lại
       tìm ở `bronze/binance_vision/trades/symbol=PEPEUSDT/...`, hai bên sẽ lệch
       nhau và job báo lỗi "File not found".
    2. Hỗ trợ `--local-dir` giúp chạy thử (spike P0) và kiểm thử đơn vị (unit test)
       mà không bắt buộc phải bật container MinIO.
    3. Hỗ trợ kiểm tra `exists()` để chạy tăng trưởng (incremental): ngày nào đã
       tải rồi thì bỏ qua, không tốn băng thông tải lại.

ĐẦU VÀO / ĐẦU RA:
    - Đầu vào: Tên nguồn, mã coin (`native_symbol`), ngày (`YYYY-MM-DD`), nội dung
      file dạng `bytes` hoặc đường dẫn file tạm.
    - Đầu ra: File được lưu tại `s3://bronze/<key>` trên MinIO (hoặc
      `<local_dir>/bronze/<key>` trên ổ cứng), trả về đường dẫn chuẩn.

CÁCH CHẠY:
    Được gọi từ các script trong `batch/ingest/*.py` và `batch/spark/jobs/*.py`:
        from batch.common.s3 import BronzeStore, bronze_key_binance_vision
        store = BronzeStore(local_dir=None)  # None = dùng MinIO
        key = bronze_key_binance_vision("trades", "PEPEUSDT", "2026-10-01", "PEPEUSDT-trades-2026-10-01.zip")
        store.put_bytes(key, data)

THUẬT NGỮ:
    - Bronze (tầng Đồng): nơi giữ nguyên vẹn file gốc tải từ bên ngoài (file .zip,
      .xml, .json, .parquet). Dữ liệu ở đây "bất biến" (không sửa đổi) để nếu code
      xử lý phía sau có lỗi, ta luôn có thể chạy lại từ file gốc.
    - Partition path (`symbol=X/date=YYYY-MM-DD`): cách đặt tên thư mục có dấu `=`
      theo chuẩn Hive/Spark. Khi Spark đọc thư mục mẹ, nó tự động hiểu `symbol`
      và `date` là hai cột dữ liệu và chỉ đọc đúng thư mục ngày cần thiết (tránh
      quét toàn bộ kho).
    - Unsigned S3 client: kết nối tới kho S3 công khai của AWS (như kho dữ liệu
      Ethereum) mà không cần tài khoản hay khóa bí mật (`--no-sign-request`).
"""

from __future__ import annotations

import logging
import re
from pathlib import Path
from typing import Iterator

import boto3
from botocore import UNSIGNED
from botocore.client import BaseClient
from botocore.config import Config
from botocore.exceptions import ClientError

from common.config import settings

log = logging.getLogger(__name__)

_DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
_BINANCE_DATASETS = ("trades", "klines_1m")


def validate_date_str(date_str: str) -> str:
    """Kiểm tra ngày đúng định dạng YYYY-MM-DD để tránh tạo nhầm thư mục rác."""
    s = date_str.strip()
    if not _DATE_RE.match(s):
        raise ValueError(f"Ngày '{date_str}' không đúng định dạng YYYY-MM-DD")
    return s


# =============================================================================
# Các hàm tạo đường dẫn Bronze khớp chính xác docs/data_contracts.md mục 10
# Mỗi hàm trả về `key` bên trong bucket `bronze` (không có tiền tố `bronze/`).
# Dùng `bronze_rel_path(key)` nếu cần dạng `bronze/<key>` như trong tài liệu.
# =============================================================================
def bronze_rel_path(key: str, bucket: str | None = None) -> str:
    """Ghép tên bucket và key thành dạng `bronze/<key>` để in báo cáo/log."""
    b = bucket or settings.bronze_bucket
    return f"{b}/{key.lstrip('/')}"


def bronze_key_binance_vision(dataset: str, native_symbol: str, date_str: str, filename: str | None = None) -> str:
    """Đường dẫn: bronze/binance_vision/{trades|klines_1m}/symbol={SYMBOL}/date={YYYY-MM-DD}/{file}.zip"""
    if dataset not in _BINANCE_DATASETS:
        raise ValueError(f"Dataset Binance không hợp lệ: '{dataset}'. Chỉ hỗ trợ {_BINANCE_DATASETS}")
    d = validate_date_str(date_str)
    sym = native_symbol.strip().upper()
    if not sym:
        raise ValueError("native_symbol không được rỗng")
    if filename is None:
        middle = "trades" if dataset == "trades" else "1m"
        filename = f"{sym}-{middle}-{d}.zip"
    return f"binance_vision/{dataset}/symbol={sym}/date={d}/{filename}"


def bronze_key_aws_eth(date_str: str, filename: str) -> str:
    """Đường dẫn: bronze/aws_eth/token_transfers/date={YYYY-MM-DD}/{file}.parquet"""
    d = validate_date_str(date_str)
    clean_name = Path(filename).name
    if not clean_name:
        raise ValueError("filename không được rỗng")
    return f"aws_eth/token_transfers/date={d}/{clean_name}"


def bronze_key_ofac(date_str: str, filename: str = "sdn_advanced.xml") -> str:
    """Đường dẫn: bronze/ofac/date={YYYY-MM-DD}/sdn_advanced.xml"""
    d = validate_date_str(date_str)
    return f"ofac/date={d}/{filename}"


def bronze_key_darklist(date_str: str, filename: str = "darklist.json") -> str:
    """Đường dẫn: bronze/darklist/date={YYYY-MM-DD}/darklist.json"""
    d = validate_date_str(date_str)
    return f"darklist/date={d}/{filename}"


def bronze_key_pump_dataset(filename: str = "pump_telegram.csv") -> str:
    """Đường dẫn: bronze/pump_dataset/{file}"""
    clean_name = Path(filename).name
    if not clean_name:
        raise ValueError("filename không được rỗng")
    return f"pump_dataset/{clean_name}"


def bronze_key_gdelt(date_str: str, filename: str) -> str:
    """Đường dẫn: bronze/gdelt/date={YYYY-MM-DD}/{file}.zip"""
    d = validate_date_str(date_str)
    clean_name = Path(filename).name
    if not clean_name:
        raise ValueError("filename không được rỗng")
    return f"gdelt/date={d}/{clean_name}"


def bronze_key_kafka(topic: str, date_str: str, hour: int | str, filename: str) -> str:
    """Đường dẫn: bronze/kafka/{topic}/date={YYYY-MM-DD}/hour={HH}/{file}.jsonl"""
    d = validate_date_str(date_str)
    hh = f"{int(hour):02d}"
    if not (0 <= int(hour) <= 23):
        raise ValueError(f"Giờ không hợp lệ: {hour}")
    return f"kafka/{topic}/date={d}/hour={hh}/{Path(filename).name}"


# =============================================================================
# Kết nối S3 (MinIO + AWS Public S3 không cần đăng nhập)
# =============================================================================
def make_minio_client(
    endpoint: str | None = None,
    access_key: str | None = None,
    secret_key: str | None = None,
    region: str | None = None,
) -> BaseClient:
    """Tạo boto3 S3 client trỏ vào MinIO với chế độ path-style (`http://minio:9000/bronze/...`).

    MinIO bắt buộc dùng `addressing_style='path'`; nếu để mặc định virtual-hosted
    thì boto3 sẽ gọi `http://bronze.minio:9000` và lỗi phân giải tên miền.
    """
    return boto3.client(
        "s3",
        endpoint_url=endpoint or settings.s3_endpoint,
        aws_access_key_id=access_key or settings.s3_access_key,
        aws_secret_access_key=secret_key or settings.s3_secret_key,
        region_name=region or settings.s3_region,
        config=Config(
            signature_version="s3v4",
            s3={"addressing_style": "path"},
            connect_timeout=15,
            read_timeout=60,
            retries={"max_attempts": 3, "mode": "standard"},
        ),
    )


def make_unsigned_s3_client(region: str = "us-east-2") -> BaseClient:
    """Tạo boto3 S3 client ẩn danh (`--no-sign-request`) cho kho công khai AWS."""
    return boto3.client(
        "s3",
        region_name=region,
        config=Config(
            signature_version=UNSIGNED,
            connect_timeout=15,
            read_timeout=120,
            retries={"max_attempts": 3, "mode": "standard"},
        ),
    )


class BronzeStore:
    """Lớp bọc thống nhất cho kho Bronze: hỗ trợ cả MinIO S3 lẫn thư mục ổ cứng (`local_dir`).

    - Khi `local_dir=None` (mặc định trong Airflow/Docker/K8s): đọc/ghi vào bucket
      `settings.bronze_bucket` trên MinIO.
    - Khi `local_dir` được truyền vào (chạy spike P0 hoặc test trên máy cá nhân):
      lưu file tại `<local_dir>/<bronze_bucket>/<key>`.
    """

    def __init__(
        self,
        local_dir: str | Path | None = None,
        bucket: str | None = None,
        s3_client: BaseClient | None = None,
    ) -> None:
        self.bucket = bucket or settings.bronze_bucket
        self.local_dir = Path(local_dir).resolve() if local_dir else None
        self._client = s3_client

    @property
    def is_local(self) -> bool:
        return self.local_dir is not None

    @property
    def client(self) -> BaseClient:
        if self._client is None:
            self._client = make_minio_client()
        return self._client

    def _local_path(self, key: str) -> Path:
        assert self.local_dir is not None
        return self.local_dir / self.bucket / Path(key.lstrip("/"))

    def uri_for(self, key: str, scheme: str = "s3a") -> str:
        """Trả về đường dẫn để Spark đọc: `s3a://bronze/<key>` hoặc đường dẫn file local."""
        clean_key = key.lstrip("/")
        if self.local_dir is not None:
            return str(self._local_path(clean_key))
        return f"{scheme}://{self.bucket}/{clean_key}"

    def ensure_bucket(self) -> None:
        """Đảm bảo bucket `bronze` đã tồn tại trước khi upload."""
        if self.local_dir is not None:
            (self.local_dir / self.bucket).mkdir(parents=True, exist_ok=True)
            return
        try:
            self.client.head_bucket(Bucket=self.bucket)
        except ClientError:
            log.info("Tạo bucket mới trên MinIO: %s", self.bucket)
            self.client.create_bucket(Bucket=self.bucket)

    def exists(self, key: str) -> bool:
        """Kiểm tra một file đã nằm trong Bronze chưa (phục vụ tải incremental)."""
        clean_key = key.lstrip("/")
        if self.local_dir is not None:
            p = self._local_path(clean_key)
            return p.is_file() and p.stat().st_size > 0
        try:
            resp = self.client.head_object(Bucket=self.bucket, Key=clean_key)
            return int(resp.get("ContentLength", 0)) > 0
        except ClientError as exc:
            code = str(exc.response.get("Error", {}).get("Code", ""))
            if code in ("404", "NoSuchKey", "NotFound"):
                return False
            raise

    def put_bytes(self, key: str, data: bytes, content_type: str = "application/octet-stream") -> str:
        """Ghi mảng bytes lên Bronze và trả về URI của file vừa ghi."""
        clean_key = key.lstrip("/")
        if self.local_dir is not None:
            target = self._local_path(clean_key)
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_bytes(data)
            return str(target)
        self.ensure_bucket()
        self.client.put_object(Bucket=self.bucket, Key=clean_key, Body=data, ContentType=content_type)
        return f"s3://{self.bucket}/{clean_key}"

    def upload_file(self, local_file: str | Path, key: str) -> str:
        """Upload một file có sẵn trên ổ cứng lên Bronze."""
        src = Path(local_file)
        clean_key = key.lstrip("/")
        if self.local_dir is not None:
            target = self._local_path(clean_key)
            target.parent.mkdir(parents=True, exist_ok=True)
            if src.resolve() != target.resolve():
                target.write_bytes(src.read_bytes())
            return str(target)
        self.ensure_bucket()
        self.client.upload_file(str(src), self.bucket, clean_key)
        return f"s3://{self.bucket}/{clean_key}"

    def get_bytes(self, key: str) -> bytes:
        """Đọc toàn bộ nội dung một file từ Bronze về dạng `bytes`."""
        clean_key = key.lstrip("/")
        if self.local_dir is not None:
            return self._local_path(clean_key).read_bytes()
        resp = self.client.get_object(Bucket=self.bucket, Key=clean_key)
        return resp["Body"].read()

    def list_keys(self, prefix: str = "") -> list[str]:
        """Liệt kê tất cả các object key bắt đầu bằng `prefix` trong bucket `bronze`."""
        clean_prefix = prefix.lstrip("/")
        if self.local_dir is not None:
            root = self.local_dir / self.bucket
            if not root.exists():
                return []
            keys: list[str] = []
            for p in sorted(root.rglob("*")):
                if p.is_file():
                    rel = p.relative_to(root).as_posix()
                    if rel.startswith(clean_prefix):
                        keys.append(rel)
            return keys

        keys = []
        paginator = self.client.get_paginator("list_objects_v2")
        for page in paginator.paginate(Bucket=self.bucket, Prefix=clean_prefix):
            for item in page.get("Contents", []):
                keys.append(item["Key"])
        return sorted(keys)

    def iter_bytes(self, prefix: str) -> Iterator[tuple[str, bytes]]:
        """Duyệt từng `(key, bytes)` dưới một `prefix`."""
        for k in self.list_keys(prefix):
            yield k, self.get_bytes(k)
