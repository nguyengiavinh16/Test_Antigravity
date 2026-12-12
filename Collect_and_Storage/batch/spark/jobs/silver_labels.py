"""
FILE: batch/spark/jobs/silver_labels.py
THUỘC PHẦN: Người 4 – Batch, Lakehouse & Graph (Tầng Silver – Bảng nhãn ví hợp nhất)

NÓ LÀM GÌ:
    Đọc tất cả các bản chụp (snapshot) theo ngày của hai nguồn danh sách đen trong
    kho Bronze tính đến ngày `--date`:
      1. `bronze/ofac/date=*/sdn_advanced.xml` (độ tin cậy `confidence = 1.0`).
      2. `bronze/darklist/date=*/darklist.json` (độ tin cậy `confidence = 0.6`).
    Sau đó hợp nhất, khử trùng lặp và suy luận khoảng thời gian hiệu lực
    (`valid_from`, `valid_to`) để phát hiện cả trường hợp **một ví từng bị đưa vào
    danh sách trừng phạt rồi sau đó được gỡ tên (delisting)**, ghi ra bảng Iceberg
    `lake.silver.labels`.

    Hãy tưởng tượng hai cuốn sổ đen cập nhật hằng tuần: một của Cảnh sát Quốc tế
    (OFAC) và một của Hiệp hội Người tiêu dùng (MyEtherWallet). Nếu một địa chỉ ví
    xuất hiện ở cả hai cuốn, ta giữ mức cảnh báo cao nhất (`1.0`) và ghi nhận cả
    hai nguồn trong `details`. Nếu tuần trước ví X có mặt trong sổ OFAC mà tuần này
    biến mất (giống vụ Tornado Cash năm 2025 được nêu ở brief mục 3.4), ta tự động
    đóng dấu ngày kết thúc hiệu lực `valid_to`!

VÌ SAO CẦN:
    - Cung cấp tập hạt giống đang còn hiệu lực (`valid_to IS NULL` hoặc `valid_to >= date`)
      cho thuật toán truy vết `gold_wallet_risk.py`.
    - Cho phép phân tích lịch sử đúng thời điểm (point-in-time): khi phát lại một vụ
      từ năm ngoái, ta chỉ dùng những nhãn đã có hiệu lực tại thời điểm đó.

ĐẦU VÀO / ĐẦU RA:
    - Đầu vào: Các snapshot `bronze/ofac/date=*/sdn_advanced.xml` và
      `bronze/darklist/date=*/darklist.json`.
    - Đầu ra: Bảng Iceberg `lake.silver.labels` với các cột:
      `address, chain, label_type, source, confidence, valid_from, valid_to, details`.

CÁCH CHẠY:
    python -m batch.spark.jobs.silver_labels --date 2026-10-01

THUẬT NGỮ:
    - Delisting: việc một ví được cơ quan chức năng gỡ khỏi danh sách trừng phạt.
    - Confidence (độ tin cậy): trọng số `[0, 1]` của nguồn nhãn (OFAC = 1.0, darklist = 0.6).
"""

from __future__ import annotations

import argparse
import json
import logging
import re
from typing import Any, Mapping

from batch.common.s3 import BronzeStore, validate_date_str
from batch.common.spark_session import build_spark_session
from batch.ingest.darklist import parse_darklist_json
from batch.ingest.ofac import parse_ofac_addresses
from common.log import setup_logging

log = logging.getLogger(__name__)

_DATE_IN_KEY_RE = re.compile(r"date=(\d{4}-\d{2}-\d{2})/")

OFAC_CONFIDENCE = 1.0
DARKLIST_CONFIDENCE = 0.6


def _extract_snapshot_date(key: str) -> str | None:
    m = _DATE_IN_KEY_RE.search(key)
    return m.group(1) if m else None


def _build_source_timeline(
    snapshots_by_date: Mapping[str, list[dict[str, Any]]],
    source_name: str,
    label_type: str,
    confidence: float,
) -> dict[tuple[str, str], dict[str, Any]]:
    """Theo dõi sự xuất hiện và biến mất (delisting) của từng `(address, chain)` qua các ngày snapshot."""
    sorted_dates = sorted(snapshots_by_date.keys())
    if not sorted_dates:
        return {}

    latest_date = sorted_dates[-1]
    tracked: dict[tuple[str, str], dict[str, Any]] = {}

    for snap_date in sorted_dates:
        present_keys: set[tuple[str, str]] = set()
        for item in snapshots_by_date[snap_date]:
            addr = str(item["address"]).strip()
            chain = str(item.get("chain", "ETH")).strip().upper()
            k = (addr, chain)
            present_keys.add(k)

            explicit_from = item.get("valid_from") or item.get("date_added")
            if k not in tracked:
                v_from = explicit_from if (explicit_from and explicit_from <= snap_date) else snap_date
                tracked[k] = {
                    "address": addr,
                    "chain": chain,
                    "label_type": label_type,
                    "source": source_name,
                    "confidence": confidence,
                    "valid_from": v_from,
                    "valid_to": None,
                    "meta": item,
                    "last_seen": snap_date,
                }
            else:
                # Nếu ví từng bị gỡ rồi sau đó bị đưa lại vào danh sách, mở lại hiệu lực (`valid_to = None`).
                tracked[k]["valid_to"] = None
                tracked[k]["last_seen"] = snap_date
                tracked[k]["meta"] = item

        # Mọi ví đã từng xuất hiện trước đây nhưng VẮNG MẶT ở bản chụp `snap_date` -> đánh dấu ngày gỡ tên!
        for k, info in tracked.items():
            if k not in present_keys and info["valid_to"] is None and info["last_seen"] < snap_date:
                info["valid_to"] = snap_date

    # Loại bỏ trường tạm `last_seen`.
    for info in tracked.values():
        info.pop("last_seen", None)
    _ = latest_date
    return tracked


def reconcile_label_snapshots(
    ofac_snapshots: Mapping[str, list[dict[str, Any]]],
    darklist_snapshots: Mapping[str, list[dict[str, Any]]],
) -> list[dict[str, Any]]:
    """Hàm thuần hợp nhất các bản chụp OFAC (1.0) và darklist (0.6), khử trùng và gán `valid_from`/`valid_to`."""
    ofac_map = _build_source_timeline(
        ofac_snapshots,
        source_name="ofac",
        label_type="sanctions",
        confidence=OFAC_CONFIDENCE,
    )
    dark_map = _build_source_timeline(
        darklist_snapshots,
        source_name="mew_darklist",
        label_type="scam_phishing",
        confidence=DARKLIST_CONFIDENCE,
    )

    all_keys = sorted(set(ofac_map.keys()) | set(dark_map.keys()))
    merged_rows: list[dict[str, Any]] = []

    for key in all_keys:
        o_rec = ofac_map.get(key)
        d_rec = dark_map.get(key)

        if o_rec and d_rec:
            # Có mặt ở cả hai nguồn -> ưu tiên độ tin cậy cao nhất (OFAC = 1.0), giữ lịch sử sớm nhất.
            v_from = min(o_rec["valid_from"], d_rec["valid_from"])
            # Nhãn còn hiệu lực nếu ít nhất một trong hai nguồn vẫn đang active (`valid_to is None`).
            if o_rec["valid_to"] is None or d_rec["valid_to"] is None:
                v_to = None
            else:
                v_to = max(o_rec["valid_to"], d_rec["valid_to"])

            details = json.dumps(
                {
                    "sources": ["ofac", "mew_darklist"],
                    "sdn_name": o_rec["meta"].get("sdn_name", ""),
                    "party_id": o_rec["meta"].get("party_id", ""),
                    "comment": d_rec["meta"].get("comment", ""),
                },
                ensure_ascii=False,
            )
            merged_rows.append(
                {
                    "address": o_rec["address"],
                    "chain": o_rec["chain"],
                    "label_type": "sanctions",
                    "source": "ofac",
                    "confidence": OFAC_CONFIDENCE,
                    "valid_from": v_from,
                    "valid_to": v_to,
                    "details": details,
                }
            )
        elif o_rec:
            details = json.dumps(
                {
                    "sources": ["ofac"],
                    "sdn_name": o_rec["meta"].get("sdn_name", ""),
                    "party_id": o_rec["meta"].get("party_id", ""),
                    "feature_type": o_rec["meta"].get("feature_type", ""),
                },
                ensure_ascii=False,
            )
            merged_rows.append(
                {
                    "address": o_rec["address"],
                    "chain": o_rec["chain"],
                    "label_type": o_rec["label_type"],
                    "source": o_rec["source"],
                    "confidence": o_rec["confidence"],
                    "valid_from": o_rec["valid_from"],
                    "valid_to": o_rec["valid_to"],
                    "details": details,
                }
            )
        elif d_rec:
            details = json.dumps(
                {
                    "sources": ["mew_darklist"],
                    "comment": d_rec["meta"].get("comment", ""),
                },
                ensure_ascii=False,
            )
            merged_rows.append(
                {
                    "address": d_rec["address"],
                    "chain": d_rec["chain"],
                    "label_type": d_rec["label_type"],
                    "source": d_rec["source"],
                    "confidence": d_rec["confidence"],
                    "valid_from": d_rec["valid_from"],
                    "valid_to": d_rec["valid_to"],
                    "details": details,
                }
            )

    return merged_rows


def ensure_silver_labels_table(spark: Any) -> None:
    spark.sql(
        """
        CREATE TABLE IF NOT EXISTS lake.silver.labels (
            address STRING,
            chain STRING,
            label_type STRING,
            source STRING,
            confidence DOUBLE,
            valid_from STRING,
            valid_to STRING,
            details STRING
        )
        USING iceberg
        """
    )


def run_silver_labels(date_str: str, local_dir: str | None = None) -> int:
    """Đọc các snapshot OFAC + darklist tới ngày `date_str` và cập nhật `lake.silver.labels`."""
    from pyspark.sql.types import DoubleType, StringType, StructField, StructType

    max_date = validate_date_str(date_str)
    store = BronzeStore(local_dir=local_dir)

    ofac_snaps: dict[str, list[dict[str, Any]]] = {}
    for k in store.list_keys("ofac/"):
        s_date = _extract_snapshot_date(k)
        if s_date and s_date <= max_date and k.lower().endswith(".xml"):
            ofac_snaps[s_date] = parse_ofac_addresses(store.get_bytes(k))

    dark_snaps: dict[str, list[dict[str, Any]]] = {}
    for k in store.list_keys("darklist/"):
        s_date = _extract_snapshot_date(k)
        if s_date and s_date <= max_date and k.lower().endswith(".json"):
            dark_snaps[s_date] = parse_darklist_json(store.get_bytes(k))

    merged = reconcile_label_snapshots(ofac_snaps, dark_snaps)
    spark = build_spark_session(f"cg-silver-labels-{max_date}")
    ensure_silver_labels_table(spark)

    schema = StructType(
        [
            StructField("address", StringType(), False),
            StructField("chain", StringType(), False),
            StructField("label_type", StringType(), False),
            StructField("source", StringType(), False),
            StructField("confidence", DoubleType(), False),
            StructField("valid_from", StringType(), False),
            StructField("valid_to", StringType(), True),
            StructField("details", StringType(), False),
        ]
    )

    df = spark.createDataFrame(merged, schema=schema)
    df.writeTo("lake.silver.labels").overwritePartitions()
    log.info(
        "Đã cập nhật lake.silver.labels tính tới %s: %d nhãn (từ %d snapshot OFAC, %d snapshot darklist).",
        max_date,
        len(merged),
        len(ofac_snaps),
        len(dark_snaps),
    )
    return len(merged)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Hợp nhất OFAC + darklist -> Iceberg lake.silver.labels.")
    parser.add_argument("--date", required=True, help="Ngày tối đa xét snapshot (YYYY-MM-DD)")
    parser.add_argument("--local-dir", default=None, help="Đọc Bronze từ thư mục local nếu có")
    args = parser.parse_args(argv)

    setup_logging("spark-silver-labels")
    run_silver_labels(date_str=args.date, local_dir=args.local_dir)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
