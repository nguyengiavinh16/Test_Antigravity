"""
FILE: batch/spark/jobs/silver_pump_events.py
THUỘC PHẦN: Người 4 – Batch, Lakehouse & Graph (Tầng Silver – Sự kiện Pump đã biết)

NÓ LÀM GÌ:
    Đọc các file CSV trong `bronze/pump_dataset/`, chuẩn hóa qua `parse_pump_csv()`
    và ghi vào bảng Iceberg `lake.silver.pump_events` với đúng 5 cột:
        `pump_id, exchange, symbol, announced_at, source`.

    Hãy tưởng tượng đây là "sổ biên bản các vụ bơm giá đã có hồ sơ" được làm sạch
    về cùng một múi giờ UTC và cùng cách viết tên coin `BASE-QUOTE` để ghép trực
    tiếp với bảng chỉ số phút ở tầng Gold (`gold_pump_cases.py`).

VÌ SAO CẦN:
    Cung cấp bảng chuẩn trên Iceberg cho cả job gán nhãn phút pump (`gold_pump_cases`)
    của Người 4 lẫn quy trình huấn luyện ML và đánh giá Replay của Người 5.

ĐẦU VÀO / ĐẦU RA:
    - Đầu vào: `bronze/pump_dataset/*.csv`.
    - Đầu ra: Bảng Iceberg `lake.silver.pump_events`.

CÁCH CHẠY:
    python -m batch.spark.jobs.silver_pump_events --date 2026-10-01

THUẬT NGỮ:
    - `announced_at`: thời điểm (giờ UTC chuẩn ISO-8601) nhóm tổ chức tung tên đồng
      coin mục tiêu lên kênh Telegram.
"""

from __future__ import annotations

import argparse
import logging
from typing import Any

from batch.common.s3 import BronzeStore
from batch.common.spark_session import build_spark_session
from batch.ingest.pump_dataset import parse_pump_csv
from common.log import setup_logging

log = logging.getLogger(__name__)


def ensure_silver_pump_events_table(spark: Any) -> None:
    spark.sql(
        """
        CREATE TABLE IF NOT EXISTS lake.silver.pump_events (
            pump_id STRING,
            exchange STRING,
            symbol STRING,
            announced_at STRING,
            source STRING
        )
        USING iceberg
        """
    )


def run_silver_pump_events(local_dir: str | None = None) -> int:
    """Đọc mọi file CSV trong `bronze/pump_dataset/` và ghi vào `lake.silver.pump_events`."""
    from pyspark.sql.types import StringType, StructField, StructType

    store = BronzeStore(local_dir=local_dir)
    keys = [k for k in store.list_keys("pump_dataset/") if k.lower().endswith(".csv")]

    seen: dict[str, dict[str, Any]] = {}
    for k in keys:
        for ev in parse_pump_csv(store.get_bytes(k)):
            seen[ev["pump_id"]] = ev

    spark = build_spark_session("cg-silver-pump-events")
    ensure_silver_pump_events_table(spark)

    schema = StructType(
        [
            StructField("pump_id", StringType(), False),
            StructField("exchange", StringType(), False),
            StructField("symbol", StringType(), False),
            StructField("announced_at", StringType(), False),
            StructField("source", StringType(), False),
        ]
    )

    rows = list(seen.values())
    df = spark.createDataFrame(rows, schema=schema)
    df.writeTo("lake.silver.pump_events").overwritePartitions()
    log.info("Đã ghi xong lake.silver.pump_events: %d vụ pump.", len(rows))
    return len(rows)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="ETL Bronze pump_dataset -> Iceberg lake.silver.pump_events.")
    parser.add_argument("--date", default=None, help="Tham số ngày tùy chọn để đồng bộ CLI Airflow")
    parser.add_argument("--local-dir", default=None, help="Đọc Bronze từ thư mục local nếu có")
    args = parser.parse_args(argv)

    setup_logging("spark-silver-pump-events")
    run_silver_pump_events(local_dir=args.local_dir)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
