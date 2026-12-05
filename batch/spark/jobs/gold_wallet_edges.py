"""
FILE: batch/spark/jobs/gold_wallet_edges.py
THUỘC PHẦN: Người 4 – Batch, Lakehouse & Graph (Tầng Gold – Đồ thị dòng tiền)

NÓ LÀM GÌ:
    Gom các giao dịch chuyển token ERC-20 hợp lệ trong `lake.silver.token_transfers_usd`
    thành bảng cạnh có hướng `lake.gold.wallet_edges`: mỗi cặp ví `(src, dst)` có
    tổng giá trị USD (`total_usd`), số lần giao dịch (`tx_count`), thời điểm đầu
    (`first_ts`) và thời điểm cuối (`last_ts`).

VÌ SAO CẦN:
    Mỗi ngày trên Ethereum có hàng trăm nghìn giao dịch chuyển USDT/USDC, trong đó
    hai ví thường chuyển qua lại nhiều lần. Việc gộp thành cạnh `(src, dst)` thu gọn
    kích thước đồ thị gấp nhiều lần trước khi chạy lan truyền taint và PageRank.

ĐẦU VÀO / ĐẦU RA:
    - Đầu vào: Iceberg `lake.silver.token_transfers_usd`.
    - Đầu ra : Iceberg `lake.gold.wallet_edges`.

CÁCH CHẠY:
    python -m batch.spark.jobs.gold_wallet_edges --days 30
"""

from __future__ import annotations

import argparse
from collections import defaultdict
from datetime import date as dt_date, timedelta
import logging
from typing import Any, Iterable, Mapping

from batch.common.s3 import validate_date_str
from common.log import setup_logging
from common.timeutils import now_iso

log = logging.getLogger(__name__)


def aggregate_transfers_to_edges(
    transfers: Iterable[Mapping[str, Any]],
    min_usd: float = 1.0,
) -> list[dict[str, Any]]:
    """Hàm thuần tổng hợp danh sách chuyển token thành danh sách cạnh `(src, dst)`."""
    acc: dict[tuple[str, str], list[Any]] = defaultdict(lambda: [0.0, 0, None, None])

    for tx in transfers:
        if tx.get("removed"):
            continue
        src = str(tx.get("from_address") or "").strip().lower()
        dst = str(tx.get("to_address") or "").strip().lower()
        usd_raw = tx.get("amount_usd")
        if not src or not dst or src == dst or usd_raw is None:
            continue
        usd = float(usd_raw)
        if usd <= 0.0:
            continue
        ts = str(tx.get("block_ts") or "")
        entry = acc[(src, dst)]
        entry[0] += usd
        entry[1] += 1
        if ts:
            if entry[2] is None or ts < entry[2]:
                entry[2] = ts
            if entry[3] is None or ts > entry[3]:
                entry[3] = ts

    edges: list[dict[str, Any]] = []
    for (src, dst), (tot_usd, cnt, first_ts, last_ts) in sorted(acc.items()):
        if tot_usd < min_usd:
            continue
        edges.append(
            {
                "src": src,
                "dst": dst,
                "total_usd": round(tot_usd, 4),
                "tx_count": int(cnt),
                "first_ts": first_ts or now_iso(),
                "last_ts": last_ts or now_iso(),
            }
        )
    return edges


def ensure_gold_wallet_edges_table(spark: Any) -> None:
    spark.sql(
        """
        CREATE TABLE IF NOT EXISTS lake.gold.wallet_edges (
            src STRING,
            dst STRING,
            total_usd DOUBLE,
            tx_count BIGINT,
            first_ts STRING,
            last_ts STRING
        )
        USING iceberg
        """
    )


def run_gold_wallet_edges(date_str: str | None = None, lookback_days: int = 30) -> int:
    """Chạy PySpark gộp `lake.silver.token_transfers_usd` -> `lake.gold.wallet_edges`."""
    from pyspark.sql import functions as F
    from batch.common.spark_session import build_spark_session

    spark = build_spark_session("cg-gold-wallet-edges")
    ensure_gold_wallet_edges_table(spark)

    df = spark.table("lake.silver.token_transfers_usd").filter(
        (~F.col("removed")) & F.col("amount_usd").isNotNull() & (F.col("amount_usd") > 0)
    )
    if date_str:
        end_d = dt_date.fromisoformat(validate_date_str(date_str))
        start_d = end_d - timedelta(days=max(1, int(lookback_days)) - 1)
        df = df.filter((F.col("date") >= F.lit(start_d)) & (F.col("date") <= F.lit(end_d)))

    edges_df = (
        df.filter(F.col("from_address") != F.col("to_address"))
        .groupBy(
            F.lower(F.col("from_address")).alias("src"),
            F.lower(F.col("to_address")).alias("dst"),
        )
        .agg(
            F.sum("amount_usd").alias("total_usd"),
            F.count("*").alias("tx_count"),
            F.min("block_ts").alias("first_ts"),
            F.max("block_ts").alias("last_ts"),
        )
        .filter(F.col("total_usd") >= 1.0)
    )

    edges_df.writeTo("lake.gold.wallet_edges").overwritePartitions()
    total = spark.table("lake.gold.wallet_edges").count()
    log.info("Đã ghi xong lake.gold.wallet_edges: %d cạnh.", total)
    return int(total)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="ETL Silver token transfers -> Iceberg lake.gold.wallet_edges.")
    parser.add_argument("--date", default=None, help="Ngày kết thúc (YYYY-MM-DD)")
    parser.add_argument("--days", type=int, default=30, help="Số ngày gộp cạnh")
    args = parser.parse_args(argv)

    setup_logging("spark-gold-wallet-edges")
    run_gold_wallet_edges(date_str=args.date, lookback_days=args.days)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
