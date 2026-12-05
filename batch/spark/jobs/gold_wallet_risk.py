"""
FILE: batch/spark/jobs/gold_wallet_risk.py
THUỘC PHẦN: Người 4 – Batch, Lakehouse & Graph (Tầng Gold – Chấm điểm rủi ro ví)

NÓ LÀM GÌ:
    Đọc bảng cạnh `lake.gold.wallet_edges`, bảng nhãn hợp nhất `lake.silver.labels`
    (có lọc hiệu lực theo ngày `valid_from <= date` và `valid_to >= date`) và danh
    sách ví sàn `lake.ref.exchange_wallets`, chạy thuật toán lan truyền vết bẩn
    (taint propagation) + PageRank + fan-in/fan-out + tuổi ví + tốc độ luân chuyển,
    ghi kết quả vào `lake.gold.wallet_risk` và đồng bộ lên Redis.

VÌ SAO CẦN:
    Tạo ra Output O3 (API tra cứu rủi ro ví) và dữ liệu nền cho Output O4 (Graph
    điều tra) cũng như làm giàu cảnh báo pump real-time khi tiền bẩn chảy vào sàn.

ĐẦU VÀO / ĐẦU RA:
    - Đầu vào: `lake.gold.wallet_edges`, `lake.silver.labels`, `lake.ref.exchange_wallets`.
    - Đầu ra : `lake.gold.wallet_risk` và Redis `wallet_risk:{address}`, `wallet_neighbors:{address}`.

CÁCH CHẠY:
    python -m batch.spark.jobs.gold_wallet_risk --date 2025-03-01
"""

from __future__ import annotations

import argparse
import logging
from typing import Any

from batch.common.s3 import validate_date_str
from batch.graph.taint import compute_wallet_risk, sync_wallet_risk_to_redis
from common.config import settings
from common.log import setup_logging

log = logging.getLogger(__name__)


def filter_active_labels_for_date(labels: list[dict[str, Any]], date_str: str) -> dict[str, dict[str, Any]]:
    """Lọc các nhãn còn hiệu lực tại ngày `date_str` để lập từ điển `seeds` cho `taint.py`."""
    d = validate_date_str(date_str)
    seeds: dict[str, dict[str, Any]] = {}
    for row in labels:
        addr = str(row.get("address") or "").strip().lower()
        if not addr:
            continue
        vf = str(row.get("valid_from") or "")
        vt = row.get("valid_to")
        if vf and vf[:10] > d:
            continue
        if vt and str(vt)[:10] < d:
            continue
        conf = float(row.get("confidence") or 1.0)
        src = str(row.get("source") or "seed")
        prev = seeds.get(addr)
        if prev is None:
            seeds[addr] = {"confidence": conf, "sources": [src]}
        else:
            prev["confidence"] = max(float(prev["confidence"]), conf)
            if src not in prev["sources"]:
                prev["sources"].append(src)
    return seeds


def ensure_gold_wallet_risk_table(spark: Any) -> None:
    spark.sql(
        """
        CREATE TABLE IF NOT EXISTS lake.gold.wallet_risk (
            address STRING,
            risk_score DOUBLE,
            taint_score DOUBLE,
            hops_to_bad INT,
            nearest_bad STRING,
            path STRING,
            pagerank DOUBLE,
            fan_in INT,
            fan_out INT,
            wallet_age_hours DOUBLE,
            forwarding_velocity DOUBLE,
            is_exchange BOOLEAN,
            computed_at STRING,
            sources ARRAY<STRING>
        )
        USING iceberg
        """
    )


def run_gold_wallet_risk(
    date_str: str,
    max_hops: int = 4,
    hop_decay: float = 0.5,
    push_redis: bool = True,
    use_graphframes: bool = False,
) -> int:
    """Chạy PySpark tính `lake.gold.wallet_risk` và đồng bộ lên Redis."""
    from batch.common.spark_session import build_spark_session

    d = validate_date_str(date_str)
    spark = build_spark_session(f"cg-gold-wallet-risk-{d}")
    ensure_gold_wallet_risk_table(spark)

    edges_rows = [r.asDict(recursive=True) for r in spark.table("lake.gold.wallet_edges").collect()]
    labels_rows = [r.asDict(recursive=True) for r in spark.table("lake.silver.labels").collect()]
    exch_rows = [r.asDict(recursive=True) for r in spark.table("lake.ref.exchange_wallets").collect()]

    seeds = filter_active_labels_for_date(labels_rows, d)
    exchange_wallets = [str(r["address"]).lower() for r in exch_rows if r.get("address")]

    gf_pagerank: dict[str, float] = {}
    if use_graphframes and edges_rows:
        try:
            from graphframes import GraphFrame  # type: ignore[import-not-found]

            edges_df = spark.table("lake.gold.wallet_edges").select("src", "dst", "total_usd")
            verts_df = edges_df.selectExpr("src as id").union(edges_df.selectExpr("dst as id")).distinct()
            g = GraphFrame(verts_df, edges_df)
            pr_res = g.pageRank(resetProbability=0.15, maxIter=10)
            gf_pagerank = {str(r["id"]).lower(): float(r["pagerank"]) for r in pr_res.vertices.collect()}
        except Exception as exc:
            log.warning("GraphFrames PageRank không khả dụng, dùng bộ PageRank nội bộ: %s", exc)

    risk_rows = compute_wallet_risk(
        edges=edges_rows,
        seeds=seeds,
        exchange_wallets=exchange_wallets,
        max_hops=max_hops,
        hop_decay=hop_decay,
    )
    if gf_pagerank:
        for row in risk_rows:
            if row["address"] in gf_pagerank:
                row["pagerank"] = round(gf_pagerank[row["address"]], 8)

    if risk_rows:
        out_df = spark.createDataFrame(risk_rows)
        out_df.writeTo("lake.gold.wallet_risk").overwritePartitions()

    if push_redis and risk_rows:
        import redis

        r_client = redis.Redis.from_url(settings.redis_url, decode_responses=True)
        pushed = sync_wallet_risk_to_redis(risk_rows, edges_rows, r_client)
        log.info("Đã đồng bộ %d ví rủi ro sang Redis.", pushed)

    log.info("Đã ghi %d dòng vào lake.gold.wallet_risk.", len(risk_rows))
    return len(risk_rows)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Tính rủi ro ví đồ thị -> lake.gold.wallet_risk & Redis.")
    parser.add_argument("--date", required=True, help="Ngày hiệu lực nhãn (YYYY-MM-DD)")
    parser.add_argument("--max-hops", type=int, default=4, help="Số bước lan truyền tối đa")
    parser.add_argument("--hop-decay", type=float, default=0.5, help="Hệ số suy giảm mỗi bước")
    parser.add_argument("--use-graphframes", action="store_true", help="Dùng Spark GraphFrames PageRank nếu có")
    parser.add_argument("--no-redis", action="store_true", help="Bỏ qua đồng bộ Redis")
    args = parser.parse_args(argv)

    setup_logging("spark-gold-wallet-risk")
    run_gold_wallet_risk(
        date_str=args.date,
        max_hops=args.max_hops,
        hop_decay=args.hop_decay,
        push_redis=not args.no_redis,
        use_graphframes=args.use_graphframes,
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
