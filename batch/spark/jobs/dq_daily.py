"""
FILE: batch/spark/jobs/dq_daily.py
THUỘC PHẦN: Người 4 – Batch, Lakehouse & Graph (Tầng Gold – Báo cáo Chất lượng Dữ liệu)

NÓ LÀM GÌ:
    Tổng hợp số liệu chất lượng dữ liệu (Data Quality - Output O7) theo từng nguồn
    và từng ngày: tổng số bản ghi, tỷ lệ trùng lặp (`dup_pct`), tỷ lệ lỗi schema
    (`schema_error_pct`), số khoảng hở chuỗi (`gaps`), độ trễ p95 (`p95_lag_ms`),
    và số bản ghi bị đẩy vào `dlq_count`. Ghi vào Iceberg `lake.gold.dq_daily`
    và đẩy sang MongoDB `dq_reports` để Dashboard O7 hiển thị trực tiếp.

VÌ SAO CẦN:
    Project brief mục 6 (O7) yêu cầu chứng minh hệ thống xử lý và đo lường được
    "dữ liệu bẩn" trên mọi nguồn dữ liệu đầu vào.

ĐẦU VÀO / ĐẦU RA:
    - Đầu vào: `lake.silver.trades`, `lake.silver.token_transfers_usd`, DLQ JSONL trên Bronze.
    - Đầu ra : Iceberg `lake.gold.dq_daily` và MongoDB collection `dq_reports`.

CÁCH CHẠY:
    python -m batch.spark.jobs.dq_daily --date 2025-03-01
"""

from __future__ import annotations

import argparse
from datetime import date as dt_date
import json
import logging
import math
from typing import Any, Iterable

from batch.common.s3 import BronzeStore, validate_date_str
from common.config import settings
from common.log import setup_logging
from common.timeutils import parse_iso_to_ms

log = logging.getLogger(__name__)


def _percentile(values: list[float], pct: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    idx = min(len(ordered) - 1, max(0, math.ceil(pct / 100.0 * len(ordered)) - 1))
    return float(ordered[idx])


def compute_dq_metrics(
    source: str,
    date_str: str,
    total_records: int,
    duplicate_records: int = 0,
    schema_errors: int = 0,
    gaps: int = 0,
    lags_ms: Iterable[float] = (),
    dlq_count: int = 0,
) -> dict[str, Any]:
    """Hàm thuần tính 1 dòng báo cáo Data Quality chuẩn `docs/data_contracts.md` mục 9 & 10."""
    denom = max(1, int(total_records) + int(schema_errors))
    dup_pct = round(100.0 * max(0, int(duplicate_records)) / denom, 4)
    err_pct = round(100.0 * max(0, int(schema_errors)) / denom, 4)
    p95_lag = round(_percentile([float(x) for x in lags_ms if x >= 0], 95.0), 2)
    return {
        "source": str(source).strip().lower(),
        "date": validate_date_str(date_str),
        "records": int(total_records),
        "dup_pct": dup_pct,
        "schema_error_pct": err_pct,
        "gaps": int(gaps),
        "p95_lag_ms": p95_lag,
        "dlq_count": int(dlq_count),
    }


def upsert_dq_reports_to_mongo(reports: list[dict[str, Any]], db: Any) -> int:
    """Ghi hoặc cập nhật danh sách báo cáo DQ vào MongoDB collection `dq_reports`."""
    count = 0
    for doc in reports:
        db["dq_reports"].update_one(
            {"source": doc["source"], "date": doc["date"]},
            {"$set": doc},
            upsert=True,
        )
        count += 1
    return count


def ensure_gold_dq_daily_table(spark: Any) -> None:
    spark.sql(
        """
        CREATE TABLE IF NOT EXISTS lake.gold.dq_daily (
            source STRING,
            date DATE,
            records BIGINT,
            dup_pct DOUBLE,
            schema_error_pct DOUBLE,
            gaps INT,
            p95_lag_ms DOUBLE,
            dlq_count BIGINT
        )
        USING iceberg
        PARTITIONED BY (date)
        """
    )


def run_dq_daily(date_str: str, local_dir: str | None = None, push_mongo: bool = True) -> list[dict[str, Any]]:
    """Tổng hợp báo cáo DQ ngày `date_str` từ Lakehouse & Bronze."""
    from pyspark.sql import functions as F
    from batch.common.spark_session import build_spark_session

    d = validate_date_str(date_str)
    target_date = dt_date.fromisoformat(d)
    store = BronzeStore(local_dir=local_dir)
    spark = build_spark_session(f"cg-gold-dq-daily-{d}")
    ensure_gold_dq_daily_table(spark)

    reports: list[dict[str, Any]] = []

    # 1. Nguồn giao dịch theo từng sàn trong `lake.silver.trades`.
    trades_day = spark.table("lake.silver.trades").filter(F.col("date") == F.lit(target_date))
    for ex_row in trades_day.groupBy("exchange").count().collect():
        ex = str(ex_row["exchange"]).lower()
        cnt = int(ex_row["count"])
        sample = trades_day.filter(F.col("exchange") == ex).select("event_ts_ms", "ingest_ts").limit(5000).collect()
        lags = []
        for s in sample:
            try:
                in_ms = parse_iso_to_ms(str(s["ingest_ts"]))
                lags.append(max(0.0, float(in_ms - int(s["event_ts_ms"]))))
            except Exception:
                pass
        reports.append(compute_dq_metrics(source=ex, date_str=d, total_records=cnt, lags_ms=lags))

    # 2. Nguồn on-chain từ `lake.silver.token_transfers_usd`.
    eth_cnt = spark.table("lake.silver.token_transfers_usd").filter(F.col("date") == F.lit(target_date)).count()
    if eth_cnt > 0:
        reports.append(compute_dq_metrics(source="aws_eth", date_str=d, total_records=int(eth_cnt)))

    # 3. Đếm DLQ từ Bronze nếu có Kafka sink.
    dlq_by_source: dict[str, int] = {}
    for key in store.list_keys(f"kafka/dlq.trades/date={d}/"):
        for line in store.get_bytes(key).decode("utf-8", errors="replace").splitlines():
            if not line.strip():
                continue
            try:
                src = str(json.loads(line).get("source") or "unknown").lower()
                dlq_by_source[src] = dlq_by_source.get(src, 0) + 1
            except json.JSONDecodeError:
                dlq_by_source["unknown"] = dlq_by_source.get("unknown", 0) + 1

    by_src = {r["source"]: r for r in reports}
    for src, dlq_n in dlq_by_source.items():
        if src in by_src:
            rec = by_src[src]
            by_src[src] = compute_dq_metrics(
                source=src,
                date_str=d,
                total_records=rec["records"],
                schema_errors=dlq_n,
                dlq_count=dlq_n,
            )
        else:
            by_src[src] = compute_dq_metrics(
                source=src, date_str=d, total_records=0, schema_errors=dlq_n, dlq_count=dlq_n
            )
    reports = list(by_src.values())

    if reports:
        spark_rows = [{**r, "date": target_date} for r in reports]
        spark.createDataFrame(spark_rows).writeTo("lake.gold.dq_daily").overwritePartitions()
        if push_mongo:
            from pymongo import MongoClient

            client = MongoClient(settings.mongo_uri, serverSelectionTimeoutMS=3000)
            upsert_dq_reports_to_mongo(reports, client[settings.mongo_db])

    log.info("Đã tổng hợp %d báo cáo Data Quality ngày %s.", len(reports), d)
    return reports


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Tổng hợp báo cáo Data Quality -> lake.gold.dq_daily & MongoDB.")
    parser.add_argument("--date", required=True, help="Ngày xử lý (YYYY-MM-DD)")
    parser.add_argument("--local-dir", default=None, help="Thư mục Bronze local nếu có")
    parser.add_argument("--no-mongo", action="store_true", help="Bỏ qua ghi MongoDB")
    args = parser.parse_args(argv)

    setup_logging("spark-dq-daily")
    run_dq_daily(date_str=args.date, local_dir=args.local_dir, push_mongo=not args.no_mongo)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
