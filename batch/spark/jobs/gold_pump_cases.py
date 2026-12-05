"""
FILE: batch/spark/jobs/gold_pump_cases.py
THUỘC PHẦN: Người 4 – Batch, Lakehouse & Graph (Tầng Gold – Đối chiếu vụ pump)

NÓ LÀM GÌ:
    Khớp các hồ sơ cảnh báo `cases` (từ MongoDB hoặc JSON) với dữ liệu nhãn chuẩn
    `lake.silver.pump_events` (Sapienza D4) theo sàn, đồng coin và cửa sổ thời gian
    dung sai (`±tolerance_minutes`), tạo bảng `lake.gold.pump_cases` để Người 5
    dùng huấn luyện XGBoost và đánh giá độ chính xác.

VÌ SAO CẦN:
    Kết nối nhãn ground-truth quá khứ (nhóm D) với các hồ sơ phát hiện của hệ thống
    để biết vụ nào là pump thật (`is_true_pump=True`) và vụ nào là báo nhầm.

ĐẦU VÀO / ĐẦU RA:
    - Đầu vào: MongoDB collection `cases` (hoặc file JSON) và `lake.silver.pump_events`.
    - Đầu ra : Iceberg `lake.gold.pump_cases`.

CÁCH CHẠY:
    python -m batch.spark.jobs.gold_pump_cases
"""

from __future__ import annotations

import argparse
import json
import logging
from pathlib import Path
from typing import Any, Iterable, Mapping

from common.config import settings
from common.log import setup_logging
from common.timeutils import parse_iso_to_ms

log = logging.getLogger(__name__)


def _to_ms_safe(val: Any) -> int | None:
    if val is None:
        return None
    if isinstance(val, (int, float)):
        v = int(val)
        return v * 1000 if v < 10_000_000_000 else v
    try:
        return parse_iso_to_ms(str(val))
    except Exception:
        return None


def match_cases_to_pump_events(
    cases: Iterable[Mapping[str, Any]],
    pump_events: Iterable[Mapping[str, Any]],
    tolerance_minutes: int = 15,
) -> list[dict[str, Any]]:
    """Hàm thuần đối chiếu từng `case` với danh sách `pump_events` (D4)."""
    tol_ms = int(tolerance_minutes) * 60 * 1000
    events_by_key: dict[tuple[str, str], list[tuple[str, int]]] = {}
    for ev in pump_events:
        ex = str(ev.get("exchange") or "binance").strip().lower()
        sym = str(ev.get("symbol") or "").strip().upper()
        ts = _to_ms_safe(ev.get("announced_at"))
        pid = str(ev.get("pump_id") or "")
        if sym and ts is not None:
            events_by_key.setdefault((ex, sym), []).append((pid, ts))

    matched_rows: list[dict[str, Any]] = []
    for case in cases:
        cid = str(case.get("case_id") or "")
        ex = str(case.get("exchange") or "").strip().lower()
        sym = str(case.get("symbol") or "").strip().upper()
        start_ts = str(case.get("first_alert_at") or case.get("start_ts") or "")
        end_ts = str(case.get("last_alert_at") or case.get("end_ts") or start_ts)
        s_ms = _to_ms_safe(start_ts)
        e_ms = _to_ms_safe(end_ts) or s_ms

        matched_pid: str | None = None
        if s_ms is not None and e_ms is not None:
            best_dist = tol_ms + 1
            for pid, ev_ms in events_by_key.get((ex, sym), []):
                if (s_ms - tol_ms) <= ev_ms <= (e_ms + tol_ms):
                    dist = abs(ev_ms - s_ms)
                    if dist < best_dist:
                        best_dist = dist
                        matched_pid = pid

        matched_rows.append(
            {
                "case_id": cid,
                "exchange": ex,
                "symbol": sym,
                "start_ts": start_ts,
                "end_ts": end_ts,
                "is_true_pump": matched_pid is not None,
                "matched_pump_id": matched_pid,
            }
        )
    return matched_rows


def ensure_gold_pump_cases_table(spark: Any) -> None:
    spark.sql(
        """
        CREATE TABLE IF NOT EXISTS lake.gold.pump_cases (
            case_id STRING,
            exchange STRING,
            symbol STRING,
            start_ts STRING,
            end_ts STRING,
            is_true_pump BOOLEAN,
            matched_pump_id STRING
        )
        USING iceberg
        """
    )


def run_gold_pump_cases(
    tolerance_minutes: int = 15,
    cases_json: str | Path | None = None,
) -> int:
    """Chạy PySpark tạo `lake.gold.pump_cases`."""
    from batch.common.spark_session import build_spark_session

    spark = build_spark_session("cg-gold-pump-cases")
    ensure_gold_pump_cases_table(spark)

    if cases_json:
        cases = json.loads(Path(cases_json).read_text(encoding="utf-8"))
    else:
        from pymongo import MongoClient

        client = MongoClient(settings.mongo_uri, serverSelectionTimeoutMS=3000)
        cases = list(client[settings.mongo_db]["cases"].find({}, {"_id": 0}))

    events = [r.asDict(recursive=True) for r in spark.table("lake.silver.pump_events").collect()]
    rows = match_cases_to_pump_events(cases, events, tolerance_minutes=tolerance_minutes)
    if not rows:
        log.info("Chưa có case nào để ghi vào lake.gold.pump_cases.")
        return 0

    spark.createDataFrame(rows).writeTo("lake.gold.pump_cases").overwritePartitions()
    log.info("Đã ghi %d dòng vào lake.gold.pump_cases.", len(rows))
    return len(rows)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Khớp case MongoDB với nhãn pump -> lake.gold.pump_cases.")
    parser.add_argument("--tolerance-minutes", type=int, default=15, help="Dung sai khớp thời gian (phút)")
    parser.add_argument("--cases-json", default=None, help="Đường dẫn file JSON cases (thay cho MongoDB)")
    args = parser.parse_args(argv)

    setup_logging("spark-gold-pump-cases")
    run_gold_pump_cases(tolerance_minutes=args.tolerance_minutes, cases_json=args.cases_json)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
