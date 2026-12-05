"""
FILE: batch/ingest/aws_eth.py
THUỘC PHẦN: Người 4 – Batch, Lakehouse & Graph

NÓ LÀM GÌ:
    Đồng bộ các file Parquet chứa lịch sử chuyển token ERC-20 trên mạng Ethereum
    của một ngày cụ thể từ kho dữ liệu công khai miễn phí của Amazon Web Services:
        `s3://aws-public-blockchain/v1.0/eth/token_transfers/date=YYYY-MM-DD/`
    (nằm tại vùng `us-east-2`, tải ẩn danh không cần tài khoản AWS) về kho Bronze
    của dự án.

    Hãy hình dung blockchain Ethereum là cuốn sổ cái khổng lồ ghi mọi cuộc chuyển
    tiền của cả thế giới. AWS đã giúp ta chụp ảnh từng ngày của cuốn sổ đó thành
    các tập hồ sơ nén gọn (file `.parquet`). Script này chỉ việc sang thư viện
    công cộng của AWS mượn bản chụp của ngày `YYYY-MM-DD` đem về kho Bronze.

VÌ SAO CẦN:
    - Đây là nguyên liệu đầu vào để xây dựng đồ thị dòng tiền (`wallet_edges`) và
      tính điểm rủi ro rửa tiền (`wallet_risk`) ở bước P3.
    - Không cần tự chạy một node Ethereum lưu trữ toàn bộ lịch sử (tốn hàng TB ổ cứng
      và nhiều tuần đồng bộ).

ĐẦU VÀO / ĐẦU RA:
    - Đầu vào: Ngày `YYYY-MM-DD` (và tùy chọn `--max-files` để tải thử vài file nhỏ
      khi chạy spike P0 trên laptop).
    - Đầu ra: Các file Parquet nguyên gốc lưu tại:
        `bronze/aws_eth/token_transfers/date={YYYY-MM-DD}/{file}.parquet`

CÁCH CHẠY:
    # Đồng bộ cả ngày vào MinIO:
    python -m batch.ingest.aws_eth --date 2026-10-01

    # Chạy thử P0: chỉ tải 1 file Parquet đầu tiên ra ổ cứng để xem schema:
    python -m batch.ingest.aws_eth --date 2026-10-01 --max-files 1 --local-dir ./tmp_bronze

THUẬT NGỮ:
    - ERC-20 `token_transfers`: sự kiện chuyển các đồng token như USDT, USDC, PEPE
      từ ví A sang ví B trên mạng Ethereum.
    - Parquet: định dạng lưu dữ liệu dạng cột, giữ sẵn kiểu dữ liệu (số nguyên, chuỗi,
      thời gian) nên đọc bằng Spark nhanh gấp nhiều lần CSV.
    - Unsigned request: truy cập kho S3 công cộng không cần chữ ký `AWS_ACCESS_KEY_ID`.
"""

from __future__ import annotations

import argparse
import logging
from pathlib import Path
from typing import Any

from botocore.client import BaseClient
from botocore.exceptions import BotoCoreError, ClientError

from batch.common.s3 import (
    BronzeStore,
    bronze_key_aws_eth,
    make_unsigned_s3_client,
    validate_date_str,
)
from common.log import setup_logging

log = logging.getLogger(__name__)

AWS_PUBLIC_BLOCKCHAIN_BUCKET = "aws-public-blockchain"
AWS_PUBLIC_BLOCKCHAIN_REGION = "us-east-2"
AWS_ETH_TOKEN_TRANSFERS_PREFIX = "v1.0/eth/token_transfers"


class AwsBlockchainIngestError(RuntimeError):
    """Lỗi mạng hoặc truy cập kho S3 công khai `aws-public-blockchain`."""


def build_aws_eth_prefix(date_str: str, base_prefix: str = AWS_ETH_TOKEN_TRANSFERS_PREFIX) -> str:
    """Tạo prefix S3 trên bucket `aws-public-blockchain` cho một ngày."""
    d = validate_date_str(date_str)
    return f"{base_prefix.strip('/')}/date={d}/"


def list_remote_parquet_keys(
    s3_client: BaseClient,
    date_str: str,
    bucket: str = AWS_PUBLIC_BLOCKCHAIN_BUCKET,
) -> list[str]:
    """Liệt kê danh sách file `.parquet` của ngày `date_str` trên kho AWS công khai."""
    prefix = build_aws_eth_prefix(date_str)
    keys: list[str] = []
    try:
        paginator = s3_client.get_paginator("list_objects_v2")
        for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
            for obj in page.get("Contents", []):
                key = obj["Key"]
                if key.lower().endswith(".parquet") and int(obj.get("Size", 0)) > 0:
                    keys.append(key)
    except (BotoCoreError, ClientError) as exc:
        raise AwsBlockchainIngestError(
            f"Không thể liệt kê s3://{bucket}/{prefix} (region={AWS_PUBLIC_BLOCKCHAIN_REGION}): {exc}"
        ) from exc
    return sorted(keys)


def ingest_aws_eth_day(
    date_str: str,
    local_dir: str | None = None,
    max_files: int | None = None,
    force: bool = False,
    allow_empty: bool = False,
    public_s3_client: BaseClient | None = None,
    store: BronzeStore | None = None,
) -> dict[str, Any]:
    """Tải các file Parquet `token_transfers` của một ngày từ AWS về kho Bronze."""
    d = validate_date_str(date_str)
    src_client = public_s3_client or make_unsigned_s3_client(region=AWS_PUBLIC_BLOCKCHAIN_REGION)
    bronze = store or BronzeStore(local_dir=local_dir)

    remote_keys = list_remote_parquet_keys(src_client, d)
    if not remote_keys and not allow_empty:
        raise AwsBlockchainIngestError(
            f"Không tìm thấy file Parquet nào cho ngày {d} tại "
            f"s3://{AWS_PUBLIC_BLOCKCHAIN_BUCKET}/{build_aws_eth_prefix(d)}"
        )

    if max_files is not None and max_files > 0:
        remote_keys = remote_keys[:max_files]

    downloaded: list[str] = []
    skipped: list[str] = []

    for remote_key in remote_keys:
        filename = Path(remote_key).name
        dest_key = bronze_key_aws_eth(d, filename)
        if not force and bronze.exists(dest_key):
            log.info("Bỏ qua (đã có trong Bronze): %s", dest_key)
            skipped.append(dest_key)
            continue

        try:
            resp = src_client.get_object(Bucket=AWS_PUBLIC_BLOCKCHAIN_BUCKET, Key=remote_key)
            body = resp["Body"].read()
        except (BotoCoreError, ClientError) as exc:
            raise AwsBlockchainIngestError(f"Lỗi khi tải s3://{AWS_PUBLIC_BLOCKCHAIN_BUCKET}/{remote_key}: {exc}") from exc

        saved_uri = bronze.put_bytes(dest_key, body, content_type="application/octet-stream")
        log.info("Đã lưu %s (%d bytes)", saved_uri, len(body))
        downloaded.append(dest_key)

    return {
        "date": d,
        "downloaded": downloaded,
        "skipped": skipped,
        "total_remote_files": len(remote_keys),
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Đồng bộ Ethereum token_transfers từ AWS Public Blockchain vào Bronze.")
    parser.add_argument("--date", required=True, help="Ngày cần tải (YYYY-MM-DD)")
    parser.add_argument("--max-files", type=int, default=None, help="Giới hạn số file Parquet (dùng khi test nhanh P0)")
    parser.add_argument("--local-dir", default=None, help="Thư mục ổ cứng thay cho MinIO")
    parser.add_argument("--force", action="store_true", help="Tải lại kể cả khi đã có trong Bronze")
    parser.add_argument("--allow-empty", action="store_true", help="Không báo lỗi nếu ngày đó chưa có dữ liệu trên AWS")
    args = parser.parse_args(argv)

    setup_logging("ingest-aws-eth")
    summary = ingest_aws_eth_day(
        date_str=args.date,
        local_dir=args.local_dir,
        max_files=args.max_files,
        force=args.force,
        allow_empty=args.allow_empty,
    )
    log.info(
        "Hoàn tất AWS ETH ngày %s: tải mới=%d, bỏ qua=%d",
        summary["date"],
        len(summary["downloaded"]),
        len(summary["skipped"]),
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
