"""
FILE: batch/spark/jobs/silver_trades.py
THUỘC PHẦN: Người 4 – Batch, Lakehouse & Graph (Tầng Silver – Lịch sử khớp lệnh)

NÓ LÀM GÌ:
    Đọc các file nén `.zip` lịch sử giao dịch không có tiêu đề cột từ kho Bronze
    (`bronze/binance_vision/trades/symbol={SYMBOL}/date={YYYY-MM-DD}/*.zip`), giải
    nén song song trên các nhân Spark, chuẩn hóa về lược đồ Canonical Trade v2,
    khử bản ghi trùng theo `(exchange, trade_id)` và ghi vào bảng Iceberg
    `lake.silver.trades` phân vùng theo `(exchange, date)`.

    Hãy tưởng tượng file zip ở tầng Bronze giống những bao tải hóa đơn viết tắt,
    lẫn lộn cả hóa đơn ghi giờ theo mili giây (trước 2025) lẫn micro giây (từ 2025),
    lại viết ngược chiều mua/bán (`is_buyer_maker`). Job này là dây chuyền rửa sạch,
    đóng dấu lại từng tờ hóa đơn theo mẫu chuẩn chung rồi xếp ngay ngắn vào tủ hồ sơ
    Silver theo từng sàn và từng ngày.

VÌ SAO CẦN:
    - Tầng Gold (`gold_symbol_features.py`) và công cụ truy vấn SQL Trino cần một
      bảng giao dịch sạch, đúng kiểu số thực/số nguyên, đã đổi đúng chiều `taker_side`
      (`True -> "sell"`, `False -> "buy"`).
    - Ghi đè theo phân vùng (`overwritePartitions` trên `(exchange, date)`) đảm bảo
      tính **idempotent**: lỡ chạy lại ngày `2025-03-01` ba lần thì số dòng vẫn
      không bao giờ bị nhân ba!

ĐẦU VÀO / ĐẦU RA:
    - Đầu vào: `bronze/binance_vision/trades/symbol=*/date={YYYY-MM-DD}/*.zip`
      (và tùy chọn `--include-kafka-sink` để đọc thêm `bronze/kafka/canonical.trades/date={YYYY-MM-DD}/...`).
    - Đầu ra: Bảng Iceberg `lake.silver.trades` phân vùng theo `(exchange, date)`.

CÁCH CHẠY:
    python -m batch.spark.jobs.silver_trades --date 2025-03-01
    spark-submit /opt/cryptoguard/batch/spark/jobs/silver_trades.py --date 2025-03-01

THUẬT NGỮ:
    - Silver (tầng Bạc): dữ liệu đã qua kiểm định, ép kiểu chuẩn và loại bỏ bản ghi trùng.
    - Partition `(exchange, date)`: chia bảng lớn thành các ngăn nhỏ theo tên sàn và
      ngày. Khi truy vấn 1 ngày, Spark/Trino chỉ mở đúng ngăn của ngày đó.
    - Idempotent: tính chất "chạy 1 lần hay chạy N lần đều cho ra đúng một trạng thái".
"""

from __future__ import annotations

import argparse
from datetime import date as dt_date
import logging
import re
from typing import Any, Iterable

from batch.common.s3 import BronzeStore, validate_date_str
from batch.common.spark_session import build_spark_session
from batch.ingest.binance_vision import parse_binance_trades_zip
from common.log import setup_logging
from common.symbols import SymbolMap

log = logging.getLogger(__name__)

_SYMBOL_FROM_PATH_RE = re.compile(r"symbol=([A-Za-z0-9_-]+)/")


def _extract_symbol_from_path(path_str: str) -> str:
    m = _SYMBOL_FROM_PATH_RE.search(path_str)
    if m:
        return m.group(1).upper()
    # Dự phòng cắt từ tên file `<SYMBOL>-trades-YYYY-MM-DD.zip`.
    fname = path_str.rsplit("/", 1)[-1]
    return fname.split("-trades-", 1)[0].upper()


def parse_kafka_canonical_jsonl(content: bytes, target_date_str: str) -> list[dict[str, Any]]:
    """Parse các dòng JSONL từ `bronze/kafka/canonical.trades/` về bản ghi Silver."""
    import json

    rows: list[dict[str, Any]] = []
    target_d = dt_date.fromisoformat(target_date_str)
    for line in content.decode("utf-8", errors="replace").splitlines():
        text = line.strip()
        if not text:
            continue
        try:
            obj = json.loads(text)
        except json.JSONDecodeError:
            continue
        ev_ts = str(obj.get("event_ts") or "")
        ev_date_str = ev_ts[:10] if len(ev_ts) >= 10 else target_date_str
        try:
            row_date = dt_date.fromisoformat(ev_date_str)
        except ValueError:
            row_date = target_d
        rows.append(
            {
                "event_id": str(obj.get("event_id") or ""),
                "exchange": str(obj.get("exchange") or "binance").lower(),
                "symbol": str(obj.get("symbol") or "").upper(),
                "base": str(obj.get("base") or "").upper(),
                "quote": str(obj.get("quote") or "").upper(),
                "trade_id": str(obj.get("trade_id") or ""),
                "price": float(obj.get("price") or 0.0),
                "qty": float(obj.get("qty") or 0.0),
                "quote_qty": float(obj.get("quote_qty") or 0.0),
                "quote_qty_usd": (
                    float(obj["quote_qty_usd"]) if obj.get("quote_qty_usd") is not None else None
                ),
                "taker_side": str(obj.get("taker_side") or "buy").lower(),
                "event_ts": ev_ts,
                "event_ts_ms": int(obj.get("event_ts_ms") or 0),
                "ingest_ts": str(obj.get("ingest_ts") or ev_ts),
                "source_mode": str(obj.get("source_mode") or "live"),
                "schema_version": int(obj.get("schema_version") or 2),
                "date": row_date,
            }
        )
    return rows


def _parse_kafka_jsonl_partition(
    rows: Iterable[Any],
    target_date_str: str,
) -> Iterable[dict[str, Any]]:
    for item in rows:
        yield from parse_kafka_canonical_jsonl(bytes(item.content), target_date_str)


def _unzip_partition_records(
    rows: Iterable[Any],
    pairs_file: str,
) -> Iterable[dict[str, Any]]:
    """Hàm chạy trên từng phân vùng Spark executor để bung nén `.zip` thành dòng Canonical."""
    sm = SymbolMap.load(pairs_file)
    for item in rows:
        native_sym = _extract_symbol_from_path(str(item.path))
        for rec in parse_binance_trades_zip(bytes(item.content), native_symbol=native_sym, symbol_map=sm):
            rec["date"] = dt_date.fromisoformat(rec["date"])
            yield rec


def ensure_silver_trades_table(spark: Any) -> None:
    """Tạo bảng `lake.silver.trades` khớp chính xác `docs/data_contracts.md` mục 3 & 10."""
    spark.sql(
        """
        CREATE TABLE IF NOT EXISTS lake.silver.trades (
            event_id STRING,
            exchange STRING,
            symbol STRING,
            base STRING,
            quote STRING,
            trade_id STRING,
            price DOUBLE,
            qty DOUBLE,
            quote_qty DOUBLE,
            quote_qty_usd DOUBLE,
            taker_side STRING,
            event_ts STRING,
            event_ts_ms BIGINT,
            ingest_ts STRING,
            source_mode STRING,
            schema_version INT,
            date DATE
        )
        USING iceberg
        PARTITIONED BY (exchange, date)
        """
    )


def run_silver_trades(
    date_str: str,
    symbols: list[str] | None = None,
    local_dir: str | None = None,
    include_kafka_sink: bool = False,
) -> int:
    """Chuyển đổi dữ liệu khớp lệnh ngày `date_str` từ Bronze sang `lake.silver.trades`."""
    from pyspark.sql import functions as F
    from pyspark.sql.types import (
        DateType,
        DoubleType,
        IntegerType,
        LongType,
        StringType,
        StructField,
        StructType,
    )
    from pyspark.sql.window import Window

    d = validate_date_str(date_str)
    target_date = dt_date.fromisoformat(d)
    store = BronzeStore(local_dir=local_dir)
    spark = build_spark_session(f"cg-silver-trades-{d}")
    ensure_silver_trades_table(spark)

    # Tìm tất cả file zip của ngày `d` trong kho Bronze.
    all_keys = store.list_keys("binance_vision/trades/")
    day_keys = [k for k in all_keys if f"/date={d}/" in k and k.lower().endswith(".zip")]
    if symbols:
        wanted = {s.strip().upper() for s in symbols if s.strip()}
        day_keys = [k for k in day_keys if _extract_symbol_from_path(k) in wanted]

    kafka_keys: list[str] = []
    if include_kafka_sink:
        kafka_prefix = f"kafka/canonical.trades/date={d}/"
        kafka_keys = [k for k in store.list_keys(kafka_prefix) if k.lower().endswith(".jsonl")]

    if not day_keys and not kafka_keys:
        log.warning("Không có file zip trades hay Kafka JSONL nào trong Bronze cho ngày %s.", d)
        return 0

    schema = StructType(
        [
            StructField("event_id", StringType(), False),
            StructField("exchange", StringType(), False),
            StructField("symbol", StringType(), False),
            StructField("base", StringType(), False),
            StructField("quote", StringType(), False),
            StructField("trade_id", StringType(), False),
            StructField("price", DoubleType(), False),
            StructField("qty", DoubleType(), False),
            StructField("quote_qty", DoubleType(), False),
            StructField("quote_qty_usd", DoubleType(), True),
            StructField("taker_side", StringType(), False),
            StructField("event_ts", StringType(), False),
            StructField("event_ts_ms", LongType(), False),
            StructField("ingest_ts", StringType(), False),
            StructField("source_mode", StringType(), False),
            StructField("schema_version", IntegerType(), False),
            StructField("date", DateType(), False),
        ]
    )

    df = None
    if day_keys:
        uris = [store.uri_for(k) for k in day_keys]
        log.info("Đọc %d file zip trades từ Bronze cho ngày %s...", len(uris), d)
        # Lưu ý quan trọng: Spark `read.csv` không tự bung nén định dạng `.zip`,
        # nên ta dùng `binaryFile` để đọc song song luồng byte rồi giải nén trong executor.
        bin_df = spark.read.format("binaryFile").load(uris)
        from common.config import settings

        pairs_path = settings.pairs_file
        rdd = bin_df.select("path", "content").rdd.mapPartitions(
            lambda part: _unzip_partition_records(part, pairs_path)
        )
        df = spark.createDataFrame(rdd, schema=schema)

    if kafka_keys:
        k_uris = [store.uri_for(k) for k in kafka_keys]
        log.info("Đọc thêm %d file JSONL từ Kafka S3 sink cho ngày %s...", len(k_uris), d)
        k_bin_df = spark.read.format("binaryFile").load(k_uris)
        k_rdd = k_bin_df.select("content").rdd.mapPartitions(
            lambda part: _parse_kafka_jsonl_partition(part, d)
        )
        k_df = spark.createDataFrame(k_rdd, schema=schema)
        df = k_df if df is None else df.unionByName(k_df)

    assert df is not None
    # Chỉ giữ các giao dịch hợp lệ thuộc đúng ngày `target_date` để ghi đè đúng phân vùng.
    df = df.filter(
        (F.col("price") > 0)
        & (F.col("qty") > 0)
        & (F.col("date") == F.lit(target_date))
    )

    # Khử bản ghi trùng theo `(exchange, symbol, trade_id)`: trên Binance, `trade_id` chỉ duy nhất
    # trong từng cặp giao dịch (symbol), nếu bỏ `symbol` sẽ làm rớt nhầm trade của các cặp khác!
    dedup_win = Window.partitionBy("exchange", "symbol", "trade_id").orderBy(F.col("event_ts_ms").desc())
    clean_df = (
        df.withColumn("_rn", F.row_number().over(dedup_win))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )

    clean_df.writeTo("lake.silver.trades").overwritePartitions()
    written = spark.table("lake.silver.trades").filter(F.col("date") == F.lit(target_date)).count()
    log.info("Đã ghi xong lake.silver.trades ngày %s: %d dòng sạch.", d, written)
    return int(written)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="ETL Bronze Binance trades -> Iceberg lake.silver.trades.")
    parser.add_argument("--date", required=True, help="Ngày xử lý (YYYY-MM-DD)")
    parser.add_argument("--symbols", default="", help="Chỉ xử lý một số symbol (cách nhau bởi dấu phẩy)")
    parser.add_argument("--local-dir", default=None, help="Đọc Bronze từ thư mục local nếu có")
    parser.add_argument(
        "--include-kafka-sink",
        action="store_true",
        help="Gộp thêm dữ liệu từ bronze/kafka/canonical.trades/date={date}/ vào Silver.",
    )
    args = parser.parse_args(argv)

    setup_logging("spark-silver-trades")
    syms = [s for s in args.symbols.split(",") if s.strip()] or None
    run_silver_trades(
        date_str=args.date,
        symbols=syms,
        local_dir=args.local_dir,
        include_kafka_sink=args.include_kafka_sink,
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
