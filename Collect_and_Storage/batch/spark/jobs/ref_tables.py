"""
FILE: batch/spark/jobs/ref_tables.py
THUỘC PHẦN: Người 4 – Batch, Lakehouse & Graph (Bảng tham chiếu E2)

NÓ LÀM GÌ:
    Khởi tạo và nạp dữ liệu cho 3 bảng tra cứu nền tảng trong ngăn `lake.ref` trên
    Apache Iceberg:
      1. `lake.ref.symbol_map`: Danh bạ ánh xạ tên cặp coin riêng của từng sàn
         (`PEPEUSDT`, `BTC-USD`, `XBT/USD`...) về mã chung `BASE-QUOTE`, sinh tự
         động từ `config/pairs.yaml` qua `common.symbols.SymbolMap`.
      2. `lake.ref.token_registry`: Danh sách hợp đồng ERC-20 theo dõi, kèm số
         chữ số thập phân (`decimals`) và cờ stablecoin (`is_stable`), đọc từ
         `batch/reference/token_registry.csv`.
      3. `lake.ref.exchange_wallets`: Danh sách ví nóng công khai của các sàn
         tập trung (ví dụ Binance 14 `0x28c6...`), đọc từ `batch/reference/exchange_wallets.csv`.

    Hãy tưởng tượng trước khi mở nhà hàng (chạy các job Silver/Gold), bạn phải dán
    bảng quy đổi đơn vị đo lường và danh bạ nhà cung cấp lên tường bếp. Job này
    chính là bước dán 3 tờ danh bạ đó vào Iceberg để mọi job phía sau và cả Trino
    đều tra cứu được bằng SQL.

VÌ SAO CẦN:
    - Nếu thiếu `token_registry`, `silver_token_transfers` không biết chia `value`
      cho `10^6` hay `10^18`.
    - Nếu thiếu `exchange_wallets`, thuật toán lan truyền vết bẩn (`gold_wallet_risk`)
      sẽ xuyên qua ví sàn và gán nhầm rủi ro cho khách hàng rút tiền hợp pháp.

ĐẦU VÀO / ĐẦU RA:
    - Đầu vào: `config/pairs.yaml`, `batch/reference/token_registry.csv`,
      `batch/reference/exchange_wallets.csv`.
    - Đầu ra: 3 bảng Iceberg `lake.ref.symbol_map`, `lake.ref.token_registry`,
      `lake.ref.exchange_wallets`.

CÁCH CHẠY:
    python -m batch.spark.jobs.ref_tables
    # Hoặc qua spark-submit trong container spark:
    spark-submit /opt/cryptoguard/batch/spark/jobs/ref_tables.py

THUẬT NGỮ:
    - Iceberg table: bảng lưu trên MinIO (`s3://warehouse/ref/...`) có schema chặt chẽ.
    - Decimals: số mũ của 10 để đổi số nguyên trên blockchain ra lượng token thực tế.
"""

from __future__ import annotations

import argparse
import csv
import logging
from pathlib import Path
from typing import Any

from batch.common.spark_session import build_spark_session
from common.config import REPO_ROOT
from common.log import setup_logging
from common.symbols import SymbolMap

log = logging.getLogger(__name__)

DEFAULT_TOKEN_CSV = REPO_ROOT / "batch" / "reference" / "token_registry.csv"
DEFAULT_EXCHANGE_WALLETS_CSV = REPO_ROOT / "batch" / "reference" / "exchange_wallets.csv"


def load_csv_ignoring_comments(path: Path) -> list[dict[str, str]]:
    """Đọc file CSV có khối giới thiệu bắt đầu bằng dấu `#` ở đầu file."""
    lines = [
        ln
        for ln in path.read_text(encoding="utf-8").splitlines()
        if ln.strip() and not ln.lstrip().startswith("#")
    ]
    return list(csv.DictReader(lines))


def build_symbol_map_rows(pairs_path: str | None = None) -> list[dict[str, Any]]:
    """Sinh dữ liệu cho `lake.ref.symbol_map` từ `SymbolMap`."""
    sm = SymbolMap.load(pairs_path)
    rows: list[dict[str, Any]] = []
    for info in sorted(sm.all_infos(), key=lambda x: (x.exchange, x.symbol, x.native_symbol)):
        rows.append(
            {
                "exchange": info.exchange,
                "native_symbol": info.native_symbol,
                "symbol": info.symbol,
                "base": info.base,
                "quote": info.quote,
            }
        )
    return rows


def build_token_registry_rows(csv_path: Path = DEFAULT_TOKEN_CSV) -> list[dict[str, Any]]:
    """Đọc và chuẩn hóa `token_registry.csv` (địa chỉ hợp đồng luôn chữ thường)."""
    rows: list[dict[str, Any]] = []
    for item in load_csv_ignoring_comments(csv_path):
        rows.append(
            {
                "token_address": item["token_address"].strip().lower(),
                "symbol": item["symbol"].strip().upper(),
                "decimals": int(item["decimals"]),
                "is_stable": item["is_stable"].strip().lower() in ("true", "1", "yes"),
            }
        )
    return rows


def build_exchange_wallet_rows(csv_path: Path = DEFAULT_EXCHANGE_WALLETS_CSV) -> list[dict[str, Any]]:
    """Đọc và chuẩn hóa `exchange_wallets.csv` (địa chỉ ví luôn chữ thường)."""
    rows: list[dict[str, Any]] = []
    for item in load_csv_ignoring_comments(csv_path):
        rows.append(
            {
                "address": item["address"].strip().lower(),
                "exchange": item["exchange"].strip().lower(),
                "label": item["label"].strip(),
                "source": item["source"].strip(),
            }
        )
    return rows


def run_ref_tables(
    pairs_path: str | None = None,
    token_csv: Path = DEFAULT_TOKEN_CSV,
    wallets_csv: Path = DEFAULT_EXCHANGE_WALLETS_CSV,
) -> dict[str, int]:
    """Tạo và ghi đè toàn bộ 3 bảng tham chiếu trong `lake.ref`."""
    from pyspark.sql.types import BooleanType, IntegerType, StringType, StructField, StructType

    spark = build_spark_session("cg-ref-tables")

    spark.sql(
        """
        CREATE TABLE IF NOT EXISTS lake.ref.symbol_map (
            exchange STRING,
            native_symbol STRING,
            symbol STRING,
            base STRING,
            quote STRING
        ) USING iceberg
        """
    )
    spark.sql(
        """
        CREATE TABLE IF NOT EXISTS lake.ref.token_registry (
            token_address STRING,
            symbol STRING,
            decimals INT,
            is_stable BOOLEAN
        ) USING iceberg
        """
    )
    spark.sql(
        """
        CREATE TABLE IF NOT EXISTS lake.ref.exchange_wallets (
            address STRING,
            exchange STRING,
            label STRING,
            source STRING
        ) USING iceberg
        """
    )

    sym_rows = build_symbol_map_rows(pairs_path)
    tok_rows = build_token_registry_rows(token_csv)
    wal_rows = build_exchange_wallet_rows(wallets_csv)

    sym_schema = StructType(
        [
            StructField("exchange", StringType(), False),
            StructField("native_symbol", StringType(), False),
            StructField("symbol", StringType(), False),
            StructField("base", StringType(), False),
            StructField("quote", StringType(), False),
        ]
    )
    tok_schema = StructType(
        [
            StructField("token_address", StringType(), False),
            StructField("symbol", StringType(), False),
            StructField("decimals", IntegerType(), False),
            StructField("is_stable", BooleanType(), False),
        ]
    )
    wal_schema = StructType(
        [
            StructField("address", StringType(), False),
            StructField("exchange", StringType(), False),
            StructField("label", StringType(), False),
            StructField("source", StringType(), False),
        ]
    )

    spark.createDataFrame(sym_rows, schema=sym_schema).writeTo("lake.ref.symbol_map").overwritePartitions()
    spark.createDataFrame(tok_rows, schema=tok_schema).writeTo("lake.ref.token_registry").overwritePartitions()
    spark.createDataFrame(wal_rows, schema=wal_schema).writeTo("lake.ref.exchange_wallets").overwritePartitions()

    counts = {
        "symbol_map": len(sym_rows),
        "token_registry": len(tok_rows),
        "exchange_wallets": len(wal_rows),
    }
    log.info("Đã nạp xong 3 bảng tham chiếu lake.ref.*: %s", counts)
    return counts


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Nạp 3 bảng tham chiếu lake.ref.* lên Iceberg.")
    parser.add_argument("--date", default=None, help="Tham số ngày tùy chọn để tương thích CLI chung của Airflow")
    parser.add_argument("--pairs-file", default=None, help="Đường dẫn tới pairs.yaml")
    args = parser.parse_args(argv)

    setup_logging("spark-ref-tables")
    run_ref_tables(pairs_path=args.pairs_file)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
