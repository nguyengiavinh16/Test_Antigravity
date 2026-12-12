"""
FILE: batch/spark/jobs/silver_token_transfers.py
THUỘC PHẦN: Người 4 – Batch, Lakehouse & Graph (Tầng Silver – Giao dịch On-chain USD)

NÓ LÀM GÌ:
    Đọc các file Parquet `token_transfers` của mạng Ethereum từ kho Bronze
    (`bronze/aws_eth/token_transfers/date={YYYY-MM-DD}/*.parquet`), thực hiện 4 bước
    làm sạch cốt lõi rồi ghi vào bảng Iceberg `lake.silver.token_transfers_usd`:
      1. Chuyển toàn bộ địa chỉ ví và hợp đồng (`token_address`, `from_address`,
         `to_address`, `tx_hash`) về **chữ thường**.
      2. Lọc chỉ giữ các token nằm trong `lake.ref.token_registry` (loại bỏ hàng
         nghìn token rác/giả mạo tên USDT).
      3. Chia lượng nguyên thô `value` cho `10^decimals` để ra số lượng token thực
         (`amount`).
      4. Thực hiện phép nối theo thời điểm gần nhất (**as-of join**) với bảng
         `lake.silver.minute_price` để quy đổi ra giá trị đô la Mỹ (`amount_usd`).

    Hãy tưởng tượng một cuốn sổ ghi "Lúc 08:14:23, ông A chuyển cho ông B số tiền
    25.000.000.000 đơn vị nhỏ của hợp đồng 0xdac17...". Người thường nhìn vào sẽ
    hoa mắt. Job này tra danh bạ biết `0xdac17...` là đồng USDT có 6 chữ số thập phân
    -> đổi thành `25.000 USDT`, rồi tra bảng giá lúc `08:14` để ghi rõ `25.000 USD`!

VÌ SAO CẦN:
    - Thuật toán đồ thị rửa tiền ở tầng Gold (`gold_wallet_edges`, `gold_wallet_risk`)
      bắt buộc phải tính tỷ trọng dòng tiền theo một thước đo chung là **USD**.
    - Tên cột trong Parquet của AWS Public Blockchain có thể hơi khác nhau giữa các
      phiên bản (`token_address` vs `contract_address`, `transaction_hash` vs `tx_hash`,
      `value` dạng chuỗi hoặc decimal...), nên job này cho phép cấu hình linh hoạt
      kèm cơ chế tự động nhận diện cột mặc định hợp lý.

ĐẦU VÀO / ĐẦU RA:
    - Đầu vào: `bronze/aws_eth/token_transfers/date={YYYY-MM-DD}/*.parquet`,
      `lake.ref.token_registry`, `lake.silver.minute_price`.
    - Đầu ra: Bảng Iceberg `lake.silver.token_transfers_usd` phân vùng theo `date`.

CÁCH CHẠY:
    python -m batch.spark.jobs.silver_token_transfers --date 2026-10-01

THUẬT NGỮ:
    - Decimals: số mũ của 10 của đồng ERC-20 (`amount = value / 10^decimals`).
    - As-of join (nối tại thời điểm quá khứ gần nhất): khi giao dịch xảy ra lúc
      `08:14:23`, ta lấy mức giá mới nhất đã biết tại hoặc trước `08:14:00`. Nếu
      phút `08:14` bị khuyết nến giá, ta lùi về phút `08:13` hoặc `08:12` gần nhất,
      tuyệt đối KHÔNG lấy giá của tương lai (`08:15`) để tránh rò rỉ dữ liệu!
"""

from __future__ import annotations

import argparse
from datetime import date as dt_date, datetime, timedelta, timezone
import logging
import os
from typing import Any

from batch.common.s3 import BronzeStore, validate_date_str
from batch.common.spark_session import build_spark_session
from common.log import setup_logging

log = logging.getLogger(__name__)

# Tên cột mặc định trên AWS Public Blockchain `v1.0/eth/token_transfers` kèm danh sách bí danh dự phòng.
DEFAULT_AWS_COLUMN_CANDIDATES: dict[str, tuple[str, ...]] = {
    "token_address": (
        os.environ.get("AWS_ETH_COL_TOKEN_ADDRESS", "token_address"),
        "contract_address",
        "address",
    ),
    "from_address": (
        os.environ.get("AWS_ETH_COL_FROM_ADDRESS", "from_address"),
        "sender",
        "from",
    ),
    "to_address": (
        os.environ.get("AWS_ETH_COL_TO_ADDRESS", "to_address"),
        "recipient",
        "to",
    ),
    "value": (
        os.environ.get("AWS_ETH_COL_VALUE", "value"),
        "raw_value",
        "quantity",
        "value_string",
    ),
    "tx_hash": (
        os.environ.get("AWS_ETH_COL_TX_HASH", "transaction_hash"),
        "tx_hash",
        "hash",
    ),
    "log_index": (
        os.environ.get("AWS_ETH_COL_LOG_INDEX", "log_index"),
        "evt_index",
    ),
    "block_number": (
        os.environ.get("AWS_ETH_COL_BLOCK_NUMBER", "block_number"),
        "block_num",
    ),
    "block_timestamp": (
        os.environ.get("AWS_ETH_COL_BLOCK_TIMESTAMP", "block_timestamp"),
        "block_ts",
        "timestamp",
    ),
}


def resolve_aws_columns(
    actual_columns: list[str],
    overrides: dict[str, str] | None = None,
) -> dict[str, str]:
    """Ánh xạ tên cột chuẩn sang tên cột thực tế trong file Parquet của AWS."""
    lower_to_actual = {c.lower(): c for c in actual_columns}
    resolved: dict[str, str] = {}
    ovr = overrides or {}

    for canonical_key, candidates in DEFAULT_AWS_COLUMN_CANDIDATES.items():
        search_list = (ovr[canonical_key], *candidates) if canonical_key in ovr else candidates
        found = None
        for cand in search_list:
            if cand and cand.lower() in lower_to_actual:
                found = lower_to_actual[cand.lower()]
                break
        if found is None:
            raise ValueError(
                f"Không tìm thấy cột tương ứng cho '{canonical_key}' trong Parquet schema {actual_columns}. "
                f"Đã thử: {search_list}"
            )
        resolved[canonical_key] = found
    return resolved


def ensure_silver_token_transfers_table(spark: Any) -> None:
    """Tạo bảng `lake.silver.token_transfers_usd` khớp chính xác `docs/data_contracts.md` mục 4 & 10."""
    spark.sql(
        """
        CREATE TABLE IF NOT EXISTS lake.silver.token_transfers_usd (
            event_id STRING,
            block_number BIGINT,
            log_index BIGINT,
            block_ts STRING,
            tx_hash STRING,
            token_address STRING,
            token_symbol STRING,
            from_address STRING,
            to_address STRING,
            amount DOUBLE,
            amount_usd DOUBLE,
            confirmations INT,
            removed BOOLEAN,
            schema_version INT,
            date DATE
        )
        USING iceberg
        PARTITIONED BY (date)
        """
    )


def run_silver_token_transfers(
    date_str: str,
    local_dir: str | None = None,
    column_overrides: dict[str, str] | None = None,
) -> int:
    """Làm sạch và quy đổi USD cho các giao dịch ERC-20 ngày `date_str`."""
    from pyspark.sql import functions as F
    from pyspark.sql.window import Window

    d = validate_date_str(date_str)
    target_date = dt_date.fromisoformat(d)
    day_start = datetime.fromisoformat(f"{d}T00:00:00+00:00")
    lookback_start = day_start - timedelta(days=1)
    day_end = day_start + timedelta(days=1)

    store = BronzeStore(local_dir=local_dir)
    spark = build_spark_session(f"cg-silver-token-transfers-{d}")
    ensure_silver_token_transfers_table(spark)

    prefix = f"aws_eth/token_transfers/date={d}/"
    parquet_keys = [k for k in store.list_keys(prefix) if k.lower().endswith(".parquet")]
    if not parquet_keys:
        log.warning("Không tìm thấy file Parquet nào trong Bronze tại %s", prefix)
        return 0

    uris = [store.uri_for(k) for k in parquet_keys]
    raw_df = spark.read.parquet(*uris)
    col_map = resolve_aws_columns(raw_df.columns, overrides=column_overrides)

    # Đọc danh bạ token từ Iceberg `lake.ref.token_registry`.
    reg_df = spark.table("lake.ref.token_registry").select(
        F.lower(F.col("token_address")).alias("token_address"),
        F.col("symbol").alias("token_symbol"),
        F.col("decimals"),
        F.col("is_stable"),
    )

    ts_col = F.col(f"`{col_map['block_timestamp']}`").cast("timestamp")
    raw_val_str = F.trim(F.col(f"`{col_map['value']}`").cast("string"))
    # Hỗ trợ cả chuỗi số nguyên thập phân lớn lẫn chuỗi hex `0x...` khi đọc từ nhiều nguồn Parquet.
    raw_val_expr = F.when(
        raw_val_str.startswith("0x") | raw_val_str.startswith("0X"),
        F.conv(F.substring(raw_val_str, 3, 64), 16, 10).cast("double"),
    ).otherwise(raw_val_str.cast("double"))

    joined_df = (
        raw_df.select(
            F.lower(F.trim(F.col(f"`{col_map['token_address']}`").cast("string"))).alias("token_address"),
            F.lower(F.trim(F.col(f"`{col_map['from_address']}`").cast("string"))).alias("from_address"),
            F.lower(F.trim(F.col(f"`{col_map['to_address']}`").cast("string"))).alias("to_address"),
            raw_val_expr.alias("raw_value"),
            F.lower(F.trim(F.col(f"`{col_map['tx_hash']}`").cast("string"))).alias("tx_hash"),
            F.col(f"`{col_map['log_index']}`").cast("long").alias("log_index"),
            F.col(f"`{col_map['block_number']}`").cast("long").alias("block_number"),
            ts_col.alias("_block_ts_dt"),
        )
        .join(F.broadcast(reg_df), on="token_address", how="inner")
        .filter(F.col("raw_value").isNotNull() & (F.col("raw_value") > 0))
        .withColumn("amount", F.col("raw_value") / F.pow(F.lit(10.0), F.col("decimals")))
        .withColumn("event_id", F.concat_ws(":", F.col("tx_hash"), F.col("log_index").cast("string")))
        .withColumn("_transfer_minute", F.date_trunc("minute", F.col("_block_ts_dt")))
    )

    # Khử bản ghi trùng theo `event_id`.
    dedup_win = Window.partitionBy("event_id").orderBy(F.col("block_number").desc())
    joined_df = (
        joined_df.withColumn("_rn", F.row_number().over(dedup_win))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )

    # ---- As-of join tốc độ cao ở mức (token_symbol, _transfer_minute) ----
    # Thay vì nhân chéo hàng triệu dòng giao dịch với bảng giá, ta chỉ lấy tập
    # các cặp (token_symbol, _transfer_minute) duy nhất rồi tìm mức giá mới nhất <= phút đó!
    distinct_minutes = joined_df.filter(~F.col("is_stable")).select(
        F.col("token_symbol").alias("_q_token"),
        F.col("_transfer_minute"),
    ).distinct()

    price_df = (
        spark.table("lake.silver.minute_price")
        .filter((F.col("minute_ts") >= F.lit(lookback_start)) & (F.col("minute_ts") < F.lit(day_end)))
        .select(
            F.col("token").alias("_p_token"),
            F.col("minute_ts").alias("_p_minute"),
            F.col("price_usd").alias("_matched_price_usd"),
        )
    )

    asof_win = Window.partitionBy("_q_token", "_transfer_minute").orderBy(F.col("_p_minute").desc())
    asof_lookup = (
        distinct_minutes.join(
            price_df,
            on=(F.col("_q_token") == F.col("_p_token")) & (F.col("_p_minute") <= F.col("_transfer_minute")),
            how="left",
        )
        .withColumn("_asof_rn", F.row_number().over(asof_win))
        .filter(F.col("_asof_rn") == 1)
        .select(
            F.col("_q_token").alias("token_symbol"),
            F.col("_transfer_minute"),
            F.col("_matched_price_usd"),
        )
    )

    out_df = (
        joined_df.join(asof_lookup, on=["token_symbol", "_transfer_minute"], how="left")
        .withColumn(
            "amount_usd",
            F.when(F.col("is_stable"), F.col("amount"))
            .when(F.col("_matched_price_usd").isNotNull(), F.col("amount") * F.col("_matched_price_usd"))
            .otherwise(F.lit(None).cast("double")),
        )
        .select(
            F.col("event_id"),
            F.col("block_number"),
            F.col("log_index"),
            F.date_format(F.col("_block_ts_dt"), "yyyy-MM-dd'T'HH:mm:ss.SSS'Z'").alias("block_ts"),
            F.col("tx_hash"),
            F.col("token_address"),
            F.col("token_symbol"),
            F.col("from_address"),
            F.col("to_address"),
            F.col("amount"),
            F.col("amount_usd"),
            F.lit(64).cast("int").alias("confirmations"),
            F.lit(False).alias("removed"),
            F.lit(1).cast("int").alias("schema_version"),
            F.lit(target_date).cast("date").alias("date"),
        )
    )

    out_df.writeTo("lake.silver.token_transfers_usd").overwritePartitions()
    written = spark.table("lake.silver.token_transfers_usd").filter(F.col("date") == F.lit(target_date)).count()
    log.info("Đã ghi xong lake.silver.token_transfers_usd ngày %s: %d dòng.", d, written)
    return int(written)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="ETL Bronze AWS ETH Parquet -> Iceberg lake.silver.token_transfers_usd.")
    parser.add_argument("--date", required=True, help="Ngày xử lý (YYYY-MM-DD)")
    parser.add_argument("--local-dir", default=None, help="Đọc Bronze từ thư mục local nếu có")
    args = parser.parse_args(argv)

    setup_logging("spark-silver-token-transfers")
    run_silver_token_transfers(date_str=args.date, local_dir=args.local_dir)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
