"""
FILE: batch/spark/jobs/gold_symbol_features.py
THUỘC PHẦN: Người 4 – Batch, Lakehouse & Graph (Tầng Gold – Đặc trưng & Baseline)

NÓ LÀM GÌ:
    Tổng hợp dữ liệu khớp lệnh sạch từ `lake.silver.trades` thành bảng đặc trưng
    theo từng phút `lake.gold.symbol_minute_features` (OHLC, VWAP, volume_usd,
    taker_buy_ratio, qty_entropy, baseline 7 ngày cùng giờ trong tuần và volume_z).
    Sau đó đồng bộ bảng baseline `baseline:{exchange}:{symbol}:{hour_of_week}` sang
    Redis để Flink/Local Detector tra cứu với độ trễ dưới 1ms.

VÌ SAO CẦN:
    - Real-time Detector cần biết "mức volume bình thường của coin X lúc 07h thứ Hai"
      để tính `volume_z`. Không thể quét 7 ngày lịch sử mỗi giây được nên batch
      Gold phải tính sẵn và nạp sang Redis.
    - Bảng `lake.gold.symbol_minute_features` là đầu vào chính để Người 5 huấn luyện
      Isolation Forest / XGBoost và chạy đánh giá mô hình.

ĐẦU VÀO / ĐẦU RA:
    - Đầu vào: Iceberg `lake.silver.trades`.
    - Đầu ra : Iceberg `lake.gold.symbol_minute_features` (partition theo `date`)
               và Redis Hash `baseline:{exchange}:{symbol}:{hour_of_week}`.

CÁCH CHẠY:
    python -m batch.spark.jobs.gold_symbol_features --date 2025-03-01
    python -m batch.spark.jobs.gold_symbol_features --date 2025-03-01 --no-redis

THUẬT NGỮ:
    - `hour_of_week`: chỉ số giờ trong tuần UTC (0..167 = weekday * 24 + hour).
    - `qty_entropy`: entropy Shannon của phân bố khối lượng lệnh (thấp = dấu hiệu bot/wash).
"""

from __future__ import annotations

import argparse
from collections import Counter, defaultdict
from datetime import date as dt_date, timedelta
import logging
import math
import statistics
from typing import Any, Iterable, Mapping

from batch.common.s3 import validate_date_str
from common.config import settings
from common.log import setup_logging
from common.timeutils import floor_ms, hour_of_week, ms_to_iso

log = logging.getLogger(__name__)


def _compute_qty_entropy(qtys: list[float]) -> float:
    """Tính Shannon entropy trên các mức khối lượng làm tròn 4 chữ số có nghĩa."""
    if len(qtys) <= 1:
        return 0.0
    buckets: Counter[str] = Counter()
    for q in qtys:
        if q > 0:
            buckets[f"{q:.4g}"] += 1
    total = sum(buckets.values())
    if total <= 0:
        return 0.0
    ent = 0.0
    for count in buckets.values():
        p = count / total
        ent -= p * math.log2(p)
    return round(max(0.0, ent), 6)


def aggregate_trades_to_minute_features(
    trades: Iterable[Mapping[str, Any]],
    window_size_s: int = 60,
    baselines: Mapping[tuple[str, str, int], tuple[float, float, int]] | None = None,
) -> list[dict[str, Any]]:
    """Hàm thuần tổng hợp các bản ghi trade sạch thành đặc trưng 1 phút (không cần Spark)."""
    size_ms = int(window_size_s) * 1000
    grouped: dict[tuple[str, str, int], list[Mapping[str, Any]]] = defaultdict(list)

    for tr in trades:
        ex = str(tr["exchange"]).strip().lower()
        sym = str(tr["symbol"]).strip().upper()
        ts_ms = int(tr["event_ts_ms"])
        w_start = floor_ms(ts_ms, size_ms)
        grouped[(ex, sym, w_start)].append(tr)

    rows: list[dict[str, Any]] = []
    for (ex, sym, w_start), items in sorted(grouped.items()):
        items_sorted = sorted(items, key=lambda x: (int(x["event_ts_ms"]), str(x.get("trade_id", ""))))
        prices = [float(x["price"]) for x in items_sorted]
        qtys = [float(x["qty"]) for x in items_sorted]
        q_usds = [
            float(x["quote_qty_usd"])
            if x.get("quote_qty_usd") is not None
            else float(x["price"]) * float(x["qty"])
            for x in items_sorted
        ]
        vol_base = sum(qtys)
        vol_usd = sum(q_usds)
        buy_usd = sum(
            u for x, u in zip(items_sorted, q_usds) if str(x.get("taker_side", "")).lower() == "buy"
        )
        o_p, c_p = prices[0], prices[-1]
        h_p, l_p = max(prices), min(prices)
        vwap = (vol_usd / vol_base) if vol_base > 0 else c_p
        pct_chg = ((c_p - o_p) / o_p * 100.0) if o_p > 0 else 0.0
        taker_ratio = (buy_usd / vol_usd) if vol_usd > 0 else 0.0

        how = hour_of_week(w_start)
        b_mean, b_std, _n = (baselines or {}).get((ex, sym, how), (vol_usd, max(1.0, vol_usd * 0.25), 0))
        eff_std = max(float(b_std), 0.1 * abs(float(b_mean)), 1.0)
        vol_z = (vol_usd - float(b_mean)) / eff_std

        w_end = w_start + size_ms
        w_start_iso = ms_to_iso(w_start)
        rows.append(
            {
                "exchange": ex,
                "symbol": sym,
                "window_start": w_start_iso,
                "window_end": ms_to_iso(w_end),
                "window_size_s": int(window_size_s),
                "trade_count": len(items_sorted),
                "volume_base": round(vol_base, 8),
                "volume_usd": round(vol_usd, 4),
                "open": o_p,
                "high": h_p,
                "low": l_p,
                "close": c_p,
                "vwap": round(vwap, 8),
                "price_change_pct": round(pct_chg, 6),
                "taker_buy_ratio": round(taker_ratio, 6),
                "qty_entropy": _compute_qty_entropy(qtys),
                "baseline_mean_usd": round(float(b_mean), 4),
                "baseline_std_usd": round(float(b_std), 4),
                "volume_z": round(vol_z, 6),
                "incomplete": False,
                "date": w_start_iso[:10],
            }
        )
    return rows


def compute_hour_of_week_baselines(
    feature_rows: Iterable[Mapping[str, Any]],
) -> dict[tuple[str, str, int], tuple[float, float, int]]:
    """Tính trung bình và độ lệch chuẩn `volume_usd` theo `(exchange, symbol, hour_of_week)`."""
    from common.timeutils import parse_iso_to_ms

    buckets: dict[tuple[str, str, int], list[float]] = defaultdict(list)
    for row in feature_rows:
        ex = str(row["exchange"]).strip().lower()
        sym = str(row["symbol"]).strip().upper()
        ws = row["window_start"]
        ts_ms = int(ws) if isinstance(ws, (int, float)) else parse_iso_to_ms(str(ws))
        how = hour_of_week(ts_ms)
        buckets[(ex, sym, how)].append(float(row.get("volume_usd", 0.0)))

    baselines: dict[tuple[str, str, int], tuple[float, float, int]] = {}
    for key, vals in buckets.items():
        n = len(vals)
        mean_v = statistics.mean(vals) if vals else 0.0
        std_v = statistics.pstdev(vals) if n >= 2 else max(1.0, mean_v * 0.25)
        baselines[key] = (round(mean_v, 4), round(std_v, 4), n)
    return baselines


def sync_baselines_to_redis(
    baselines: Mapping[tuple[str, str, int], tuple[float, float, int]],
    redis_client: Any,
    ttl_seconds: int = 8 * 86400,
) -> int:
    """Đẩy `baseline:{exchange}:{symbol}:{hour_of_week}` lên Redis đúng hợp đồng mục 8."""
    written = 0
    for (ex, sym, how), (mean_usd, std_usd, n) in baselines.items():
        key = f"baseline:{ex}:{sym}:{how}"
        redis_client.hset(
            key,
            mapping={
                "mean_usd": f"{mean_usd:.4f}",
                "std_usd": f"{std_usd:.4f}",
                "n": str(int(n)),
            },
        )
        if ttl_seconds > 0:
            redis_client.expire(key, ttl_seconds)
        written += 1
    return written


def ensure_gold_symbol_features_table(spark: Any) -> None:
    spark.sql(
        """
        CREATE TABLE IF NOT EXISTS lake.gold.symbol_minute_features (
            exchange STRING,
            symbol STRING,
            window_start STRING,
            window_end STRING,
            window_size_s INT,
            trade_count INT,
            volume_base DOUBLE,
            volume_usd DOUBLE,
            open DOUBLE,
            high DOUBLE,
            low DOUBLE,
            close DOUBLE,
            vwap DOUBLE,
            price_change_pct DOUBLE,
            taker_buy_ratio DOUBLE,
            qty_entropy DOUBLE,
            baseline_mean_usd DOUBLE,
            baseline_std_usd DOUBLE,
            volume_z DOUBLE,
            incomplete BOOLEAN,
            date DATE
        )
        USING iceberg
        PARTITIONED BY (date)
        """
    )


def run_gold_symbol_features(
    date_str: str,
    lookback_days: int = 7,
    push_redis: bool = True,
) -> int:
    """Chạy PySpark tổng hợp `lake.silver.trades` -> `lake.gold.symbol_minute_features`."""
    from pyspark.sql import functions as F
    from batch.common.spark_session import build_spark_session

    d = validate_date_str(date_str)
    target_date = dt_date.fromisoformat(d)
    lookback_start = target_date - timedelta(days=max(1, int(lookback_days)))

    spark = build_spark_session(f"cg-gold-symbol-features-{d}")
    ensure_gold_symbol_features_table(spark)

    trades_df = spark.table("lake.silver.trades").filter(F.col("date") == F.lit(target_date))
    rows = [r.asDict(recursive=True) for r in trades_df.collect()]
    if not rows:
        log.warning("Không có giao dịch trong lake.silver.trades cho ngày %s.", d)
        return 0

    hist_rows = []
    try:
        hist_df = spark.table("lake.gold.symbol_minute_features").filter(
            (F.col("date") >= F.lit(lookback_start)) & (F.col("date") < F.lit(target_date))
        )
        hist_rows = [r.asDict(recursive=True) for r in hist_df.collect()]
    except Exception:
        hist_rows = []

    baselines = compute_hour_of_week_baselines(hist_rows) if hist_rows else {}
    feat_rows = aggregate_trades_to_minute_features(rows, window_size_s=60, baselines=baselines)
    for item in feat_rows:
        item["date"] = dt_date.fromisoformat(str(item["date"]))

    out_df = spark.createDataFrame(feat_rows)
    out_df.writeTo("lake.gold.symbol_minute_features").overwritePartitions()

    # Tính lại baseline bao gồm cả ngày vừa chạy để đẩy sang Redis cho ngày hôm sau.
    updated_baselines = compute_hour_of_week_baselines(hist_rows + feat_rows)
    if push_redis and updated_baselines:
        import redis

        r_client = redis.Redis.from_url(settings.redis_url, decode_responses=True)
        pushed = sync_baselines_to_redis(updated_baselines, r_client)
        log.info("Đã đồng bộ %d baseline keys sang Redis.", pushed)

    log.info("Đã ghi %d dòng vào lake.gold.symbol_minute_features ngày %s.", len(feat_rows), d)
    return len(feat_rows)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="ETL Silver trades -> Iceberg lake.gold.symbol_minute_features.")
    parser.add_argument("--date", required=True, help="Ngày xử lý (YYYY-MM-DD)")
    parser.add_argument("--lookback-days", type=int, default=7, help="Số ngày lịch sử tính baseline")
    parser.add_argument("--no-redis", action="store_true", help="Bỏ qua đồng bộ baseline sang Redis")
    args = parser.parse_args(argv)

    setup_logging("spark-gold-symbol-features")
    run_gold_symbol_features(
        date_str=args.date,
        lookback_days=args.lookback_days,
        push_redis=not args.no_redis,
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
