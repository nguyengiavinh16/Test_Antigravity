"""
FILE: batch/spark/jobs/silver_minute_price.py
THUỘC PHẦN: Người 4 – Batch, Lakehouse & Graph (Tầng Silver – Bảng giá USD theo phút)

NÓ LÀM GÌ:
    Đọc các file nến 1 phút (`klines_1m`) từ kho Bronze của Binance Vision
    (`bronze/binance_vision/klines_1m/symbol=*/date={YYYY-MM-DD}/*.zip`), lấy giá
    đóng cửa (`close`) cho các cặp neo theo USD (`USDT`, `USDC`, `FDUSD`, `USD`),
    kết hợp thêm giá cố định `1.0 USD` cho các đồng stablecoin (`USDT`, `USDC`,
    `DAI`, `FDUSD`) và tạo bản sao cho token bọc (`WETH = ETH`, `WBTC = BTC`),
    rồi ghi vào bảng Iceberg `lake.silver.minute_price` phân vùng theo `days(minute_ts)`.

    Hãy tưởng tượng trên blockchain Ethereum, kẻ gian có thể chuyển `50 WETH`,
    `200 triệu PEPE` hoặc `10.000 USDT`. Muốn cộng tổng dòng tiền, ta không thể
    lấy 50 quả táo cộng 200 triệu hạt gạo được — phải đổi tất cả ra USD tại đúng
    phút giao dịch đó xảy ra! Bảng `minute_price` chính là "bảng tỷ giá từng phút"
    để làm việc đó.

VÌ SAO CẦN:
    Phục vụ phép nối theo thời điểm gần nhất (**as-of join**) trong job
    `silver_token_transfers.py` nhằm quy đổi mọi giao dịch ERC-20 sang `amount_usd`.

ĐẦU VÀO / ĐẦU RA:
    - Đầu vào: `bronze/binance_vision/klines_1m/symbol=*/date={YYYY-MM-DD}/*.zip`
      và `batch/reference/token_registry.csv` (hoặc `lake.ref.token_registry`).
    - Đầu ra: Bảng Iceberg `lake.silver.minute_price (token, minute_ts, price_usd)`
      phân vùng theo `days(minute_ts)`.

CÁCH CHẠY:
    python -m batch.spark.jobs.silver_minute_price --date 2025-03-01

THUẬT NGỮ:
    - Kline (Candlestick / Nến): tóm tắt giá trong 1 phút gồm 4 mức: mở cửa (`open`),
      cao nhất (`high`), thấp nhất (`low`), đóng cửa (`close`).
    - Hidden partitioning `days(minute_ts)`: tính năng hay của Iceberg — người dùng
      chỉ cần lọc theo cột `minute_ts` bình thường, Iceberg tự hiểu cách chia ngăn
      theo ngày bên dưới mà không cần tạo thêm cột phụ.
"""

from __future__ import annotations

import argparse
import csv
from datetime import datetime, timedelta, timezone
import io
import logging
import re
from typing import Any, Iterable
import zipfile

from batch.common.s3 import BronzeStore, validate_date_str
from batch.common.spark_session import build_spark_session
from batch.spark.jobs.ref_tables import DEFAULT_TOKEN_CSV, build_token_registry_rows
from common.config import settings
from common.log import setup_logging
from common.symbols import SymbolMap
from common.timeutils import floor_ms, to_epoch_ms

log = logging.getLogger(__name__)

_SYMBOL_RE = re.compile(r"symbol=([A-Za-z0-9_-]+)/")
_WRAPPED_ALIASES = {"ETH": "WETH", "BTC": "WBTC"}


def _extract_kline_symbol(path_str: str) -> str:
    m = _SYMBOL_RE.search(path_str)
    if m:
        return m.group(1).upper()
    fname = path_str.rsplit("/", 1)[-1]
    return fname.split("-1m-", 1)[0].upper()


def parse_binance_klines_zip(
    zip_bytes: bytes,
    native_symbol: str,
    symbol_map: SymbolMap | None = None,
) -> list[dict[str, Any]]:
    """Giải nén file `.zip` nến 1m của Binance thành danh sách `(token, minute_ts, price_usd)`."""
    sm = symbol_map or SymbolMap.load()
    info = sm.resolve("binance", native_symbol)
    if not info.is_usd_quote:
        return []

    rows: list[dict[str, Any]] = []
    with zipfile.ZipFile(io.BytesIO(zip_bytes), "r") as zf:
        for name in zf.namelist():
            if not name.lower().endswith(".csv"):
                continue
            with zf.open(name, "r") as fp:
                reader = csv.reader(io.TextIOWrapper(fp, encoding="utf-8"))
                for raw in reader:
                    if not raw or not raw[0].strip() or raw[0].strip().lower().startswith("open"):
                        continue
                    if len(raw) < 5:
                        continue
                    open_ms = floor_ms(to_epoch_ms(raw[0]), 60_000)
                    close_px = float(raw[4])
                    if close_px <= 0:
                        continue
                    ts_dt = datetime.fromtimestamp(open_ms / 1000.0, tz=timezone.utc)
                    rows.append(
                        {
                            "token": info.base,
                            "minute_ts": ts_dt,
                            "price_usd": close_px,
                        }
                    )
                    # Tạo thêm dòng cho WETH (từ giá ETH) hoặc WBTC (từ giá BTC) để join ERC-20 trực tiếp.
                    wrapped = _WRAPPED_ALIASES.get(info.base)
                    if wrapped:
                        rows.append(
                            {
                                "token": wrapped,
                                "minute_ts": ts_dt,
                                "price_usd": close_px,
                            }
                        )
    return rows


def _unzip_klines_partition(items: Iterable[Any], pairs_path: str) -> Iterable[dict[str, Any]]:
    sm = SymbolMap.load(pairs_path)
    for item in items:
        sym = _extract_kline_symbol(str(item.path))
        yield from parse_binance_klines_zip(bytes(item.content), native_symbol=sym, symbol_map=sm)


def build_stablecoin_minute_rows(date_str: str, stable_symbols: Iterable[str]) -> list[dict[str, Any]]:
    """Sinh đủ 1.440 phút trong ngày với `price_usd = 1.0` cho mọi đồng stablecoin."""
    d = validate_date_str(date_str)
    day_start = datetime.fromisoformat(f"{d}T00:00:00+00:00")
    syms = sorted({s.strip().upper() for s in stable_symbols if s.strip()})
    rows: list[dict[str, Any]] = []
    for minute_idx in range(1440):
        ts = day_start + timedelta(minutes=minute_idx)
        for sym in syms:
            rows.append({"token": sym, "minute_ts": ts, "price_usd": 1.0})
    return rows


def ensure_silver_minute_price_table(spark: Any) -> None:
    spark.sql(
        """
        CREATE TABLE IF NOT EXISTS lake.silver.minute_price (
            token STRING,
            minute_ts TIMESTAMP,
            price_usd DOUBLE
        )
        USING iceberg
        PARTITIONED BY (days(minute_ts))
        """
    )


def run_silver_minute_price(date_str: str, local_dir: str | None = None) -> int:
    """Tạo bảng giá USD theo phút `lake.silver.minute_price` cho ngày `date_str`."""
    from pyspark.sql import functions as F
    from pyspark.sql.types import DoubleType, StringType, StructField, StructType, TimestampType

    d = validate_date_str(date_str)
    day_start = datetime.fromisoformat(f"{d}T00:00:00+00:00")
    day_end = day_start + timedelta(days=1)

    store = BronzeStore(local_dir=local_dir)
    spark = build_spark_session(f"cg-silver-minute-price-{d}")
    ensure_silver_minute_price_table(spark)

    schema = StructType(
        [
            StructField("token", StringType(), False),
            StructField("minute_ts", TimestampType(), False),
            StructField("price_usd", DoubleType(), False),
        ]
    )

    stable_tokens = [
        r["symbol"] for r in build_token_registry_rows(DEFAULT_TOKEN_CSV) if r["is_stable"]
    ]
    stable_df = spark.createDataFrame(build_stablecoin_minute_rows(d, stable_tokens), schema=schema)

    all_keys = store.list_keys("binance_vision/klines_1m/")
    day_keys = [k for k in all_keys if f"/date={d}/" in k and k.lower().endswith(".zip")]

    if day_keys:
        uris = [store.uri_for(k) for k in day_keys]
        pairs_path = settings.pairs_file
        bin_df = spark.read.format("binaryFile").load(uris)
        kline_rdd = bin_df.select("path", "content").rdd.mapPartitions(
            lambda part: _unzip_klines_partition(part, pairs_path)
        )
        kline_df = spark.createDataFrame(kline_rdd, schema=schema)
        combined = stable_df.unionByName(kline_df)
    else:
        log.warning("Không tìm thấy zip klines_1m ngày %s trong Bronze; chỉ ghi giá stablecoin=1.0.", d)
        combined = stable_df

    clean_df = (
        combined.filter((F.col("minute_ts") >= F.lit(day_start)) & (F.col("minute_ts") < F.lit(day_end)))
        .groupBy("token", "minute_ts")
        .agg(F.avg("price_usd").alias("price_usd"))
    )

    clean_df.writeTo("lake.silver.minute_price").overwritePartitions()
    count = (
        spark.table("lake.silver.minute_price")
        .filter((F.col("minute_ts") >= F.lit(day_start)) & (F.col("minute_ts") < F.lit(day_end)))
        .count()
    )
    log.info("Đã ghi xong lake.silver.minute_price ngày %s: %d dòng.", d, count)
    return int(count)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="ETL Bronze klines_1m -> Iceberg lake.silver.minute_price.")
    parser.add_argument("--date", required=True, help="Ngày xử lý (YYYY-MM-DD)")
    parser.add_argument("--local-dir", default=None, help="Đọc Bronze từ thư mục local nếu có")
    args = parser.parse_args(argv)

    setup_logging("spark-silver-minute-price")
    run_silver_minute_price(date_str=args.date, local_dir=args.local_dir)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
