"""
FILE: ml/evaluation/evaluate_alerts.py
THUỘC PHẦN: Người 5 – ML, Serving & Evaluation (Chạy đánh giá O6: Rule vs ML)

NÓ LÀM GÌ:
    Chạy đánh giá định lượng toàn diện cho Output O6, so sánh 4 phương pháp phát hiện:
      1. Rule-based (MVP): `PumpRule` trên `volume_z > 5`, `price_change_pct > 15%`, `taker_buy_ratio > 0.75`.
      2. Isolation Forest (ML không giám sát).
      3. XGBoost (ML có giám sát).
      4. Hybrid (Rule + XGBoost): kết hợp tối ưu giảm báo nhầm và tăng độ nhạy.

    Hỗ trợ 2 chế độ:
      - `--demo`: tự sinh dữ liệu chuỗi thời gian đa ngày chuẩn xác (gồm phút bình thường,
        đợt tăng do tin thật và các vụ pump thật đã biết mốc giờ) để kiểm chứng ngay offline.
      - `--alerts-file` / `--from-mongo` + `--ground-truth`: đánh giá trực tiếp trên
        kết quả replay các vụ pump thật từ `data.binance.vision` & Sapienza D4.

VÌ SAO CẦN:
    Hoàn thiện Output O6 trong Project Brief và cung cấp số liệu cho tab Evaluation trên Dashboard.

ĐẦU VÀO / ĐẦU RA:
    - Đầu ra: `reports/evaluation_report.json` và `reports/evaluation_report.md`
              (tùy chọn đẩy lên MongoDB `eval_reports` với `--save-mongo`).

CÁCH CHẠY:
    python -m ml.evaluation.evaluate_alerts --demo
    python -m ml.evaluation.evaluate_alerts --demo --save-mongo
"""

from __future__ import annotations

import argparse
import csv
import json
import logging
from pathlib import Path
from typing import Any

import pandas as pd

from common.config import settings
from common.log import setup_logging
from common.timeutils import now_iso, parse_iso_to_ms
from ml import FEATURES
from ml.datasets import compute_normal_feature_stats, time_based_split
from ml.evaluation.metrics import compute_eval_summary, render_evaluation_markdown
from ml.registry import ARTIFACTS_DIR, load_local_pyfunc
from ml.synthetic import generate_synthetic_dataset
from ml.train_isolation_forest import train_isolation_forest_pipeline
from ml.train_xgboost import train_xgboost_pipeline
from streaming.detector.rules import PumpRule
from streaming.detector.windows import WindowFeatures

log = logging.getLogger(__name__)
REPORTS_DIR = Path(__file__).resolve().parents[2] / "reports"


def _row_to_window_features(row: pd.Series) -> WindowFeatures:
    ws_ms = parse_iso_to_ms(str(row["window_start"]))
    we_ms = parse_iso_to_ms(str(row["window_end"]))
    sym = str(row["symbol"]).upper()
    base = sym.split("-", 1)[0]
    vol_usd = float(row["volume_usd"])
    return WindowFeatures(
        exchange=str(row.get("exchange") or "binance").lower(),
        symbol=sym,
        base=base,
        window_start_ms=ws_ms,
        window_end_ms=we_ms,
        window_size_s=int(row.get("window_size_s") or 60),
        trade_count=int(row["trade_count"]),
        volume_base=vol_usd,
        volume_usd=vol_usd,
        open=1.0,
        high=1.0 + max(0.0, float(row["price_change_pct"])) / 100.0,
        low=0.98,
        close=1.0 + float(row["price_change_pct"]) / 100.0,
        vwap=1.0,
        price_change_pct=float(row["price_change_pct"]),
        taker_buy_ratio=float(row["taker_buy_ratio"]),
        first_event_ms=ws_ms + 250,
        qty_entropy=float(row.get("qty_entropy", 0.0)),
        baseline_mean_usd=max(1.0, vol_usd / max(1.0, float(row["volume_z"]) + 1.0)),
        baseline_std_usd=100.0,
        volume_z=float(row["volume_z"]),
    )


def run_demo_evaluation(
    n_samples: int = 3000,
    seed: int = 42,
    output_dir: str | Path = REPORTS_DIR,
    save_mongo: bool = False,
) -> dict[str, Any]:
    """Chạy đánh giá đầy đủ O6 trên tập kiểm thử tách theo thời gian (không rò rỉ dữ liệu train)."""
    df = generate_synthetic_dataset(n_samples=n_samples, pump_ratio=0.05, seed=seed)
    splits = time_based_split(df)
    test_df = splits.test_df.copy()

    # Huấn luyện hoặc nạp lại model mới nhất trên tập train/val của bộ dữ liệu này.
    if_res = train_isolation_forest_pipeline(
        synthetic_rows=n_samples,
        seed=seed,
        no_mlflow=True,
        promote=False,
    )
    xgb_res = train_xgboost_pipeline(
        synthetic_rows=n_samples,
        seed=seed,
        no_mlflow=True,
        promote=False,
    )
    if_model = load_local_pyfunc(ARTIFACTS_DIR / "isolation_forest")
    xgb_model = load_local_pyfunc(ARTIFACTS_DIR / "xgboost")

    if_probs = if_model.predict(None, test_df[FEATURES])
    xgb_probs = xgb_model.predict(None, test_df[FEATURES])
    if_thresh = float(if_res["metadata"]["threshold"])
    xgb_thresh = float(xgb_res["metadata"]["threshold"])

    ground_truth: list[dict[str, Any]] = []
    rule = PumpRule()

    alerts_rule: list[dict[str, Any]] = []
    alerts_if: list[dict[str, Any]] = []
    alerts_xgb: list[dict[str, Any]] = []
    alerts_hybrid: list[dict[str, Any]] = []

    for idx, (_, row) in enumerate(test_df.iterrows()):
        ws_ms = parse_iso_to_ms(str(row["window_start"]))
        we_ms = parse_iso_to_ms(str(row["window_end"]))
        sym = str(row["symbol"]).upper()
        ex = str(row["exchange"]).lower()
        # Giả lập độ trễ phát hiện thực tế: đóng cửa sổ + 5s watermark + 0.3s xử lý
        det_ms = we_ms + 5300

        if int(row["label"]) == 1:
            ground_truth.append(
                {
                    "pump_id": f"gt-{sym}-{idx}",
                    "exchange": ex,
                    "symbol": sym,
                    "announced_at_ms": ws_ms,
                }
            )

        wf = _row_to_window_features(row)
        r_match = rule.evaluate(wf, tier="small")
        p_if = float(if_probs[idx])
        p_xgb = float(xgb_probs[idx])

        if r_match is not None:
            alerts_rule.append(
                {
                    "exchange": ex,
                    "symbol": sym,
                    "risk_score": r_match.risk_score,
                    "detected_at_ms": det_ms,
                }
            )
        if p_if >= if_thresh:
            alerts_if.append(
                {
                    "exchange": ex,
                    "symbol": sym,
                    "risk_score": round(p_if, 4),
                    "detected_at_ms": det_ms,
                }
            )
        if p_xgb >= xgb_thresh:
            alerts_xgb.append(
                {
                    "exchange": ex,
                    "symbol": sym,
                    "risk_score": round(p_xgb, 4),
                    "detected_at_ms": det_ms,
                }
            )
        if r_match is not None or p_xgb >= max(0.85, xgb_thresh):
            hyb_score = max(r_match.risk_score if r_match else 0.0, p_xgb)
            alerts_hybrid.append(
                {
                    "exchange": ex,
                    "symbol": sym,
                    "risk_score": round(hyb_score, 4),
                    "detected_at_ms": det_ms,
                }
            )

    total_days = max(1.0 / 24.0, len(test_df) / 1440.0)
    detectors = [
        {"name": "Rule-based (MVP)", **compute_eval_summary(alerts_rule, ground_truth, total_days=total_days)},
        {"name": "Isolation Forest", **compute_eval_summary(alerts_if, ground_truth, total_days=total_days)},
        {"name": "XGBoost", **compute_eval_summary(alerts_xgb, ground_truth, total_days=total_days)},
        {"name": "Hybrid (Rule + XGBoost)", **compute_eval_summary(alerts_hybrid, ground_truth, total_days=total_days)},
    ]

    report = {
        "evaluated_at": now_iso(),
        "mode": "demo_time_split_test",
        "total_windows": len(test_df),
        "total_days": round(total_days, 3),
        "total_pumps": len(ground_truth),
        "detectors": detectors,
    }
    _write_and_maybe_save(report, Path(output_dir), save_mongo=save_mongo)
    return report


def run_replay_evaluation(
    alerts_file: str | Path | None,
    ground_truth_csv: str | Path,
    from_mongo: bool = False,
    total_days: float = 1.0,
    output_dir: str | Path = REPORTS_DIR,
    save_mongo: bool = False,
) -> dict[str, Any]:
    """Đánh giá trên cảnh báo sinh ra từ replay thật (`alerts.jsonl` hoặc MongoDB `alerts`)."""
    if from_mongo:
        from pymongo import MongoClient

        client = MongoClient(settings.mongo_uri, serverSelectionTimeoutMS=3000)
        alerts = list(client[settings.mongo_db]["alerts"].find({}, {"_id": 0}))
    elif alerts_file:
        alerts = [
            json.loads(line)
            for line in Path(alerts_file).read_text(encoding="utf-8").splitlines()
            if line.strip()
        ]
    else:
        raise ValueError("Cần truyền --alerts-file hoặc --from-mongo khi không dùng --demo.")

    gt_pumps: list[dict[str, Any]] = []
    with Path(ground_truth_csv).open("r", encoding="utf-8") as fh:
        for row in csv.DictReader(fh):
            gt_pumps.append(dict(row))

    by_ver: dict[str, list[dict[str, Any]]] = {}
    for al in alerts:
        ver = str(al.get("detector_version") or "rules-1.0")
        by_ver.setdefault(ver, []).append(al)

    detectors = [
        {"name": ver, **compute_eval_summary(group, gt_pumps, total_days=total_days)}
        for ver, group in sorted(by_ver.items())
    ]
    report = {
        "evaluated_at": now_iso(),
        "mode": "replay_evaluation",
        "total_days": float(total_days),
        "total_pumps": len(gt_pumps),
        "detectors": detectors,
    }
    _write_and_maybe_save(report, Path(output_dir), save_mongo=save_mongo)
    return report


def _write_and_maybe_save(report: dict[str, Any], out_dir: Path, save_mongo: bool) -> None:
    out_dir.mkdir(parents=True, exist_ok=True)
    (out_dir / "evaluation_report.json").write_text(
        json.dumps(report, indent=2, ensure_ascii=False), encoding="utf-8"
    )
    (out_dir / "evaluation_report.md").write_text(
        render_evaluation_markdown(report), encoding="utf-8"
    )
    if save_mongo:
        try:
            from pymongo import MongoClient

            client = MongoClient(settings.mongo_uri, serverSelectionTimeoutMS=3000)
            client[settings.mongo_db]["eval_reports"].insert_one(dict(report))
        except Exception as exc:  # noqa: BLE001
            log.warning("Không lưu được báo cáo O6 lên MongoDB: %s", exc)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Đánh giá bộ phát hiện Pump-and-Dump (Output O6).")
    parser.add_argument("--demo", action="store_true", help="Chạy chế độ demo offline trên tập test giả lập")
    parser.add_argument("--alerts-file", default=None, help="Đường dẫn file JSONL chứa alerts replay")
    parser.add_argument("--from-mongo", action="store_true", help="Đọc alerts từ MongoDB")
    parser.add_argument("--ground-truth", default=None, help="File CSV nhãn ground truth")
    parser.add_argument("--total-days", type=float, default=1.0, help="Số ngày dữ liệu đối chứng")
    parser.add_argument("--output-dir", default=str(REPORTS_DIR), help="Thư mục lưu báo cáo O6")
    parser.add_argument("--save-mongo", action="store_true", help="Lưu thêm kết quả vào MongoDB eval_reports")
    args = parser.parse_args(argv)

    setup_logging("ml-evaluate-alerts")
    if args.demo or (not args.alerts_file and not args.from_mongo):
        rep = run_demo_evaluation(output_dir=args.output_dir, save_mongo=args.save_mongo)
    else:
        if not args.ground_truth:
            raise SystemExit("Cần truyền --ground-truth <csv> khi đánh giá file/Mongo.")
        rep = run_replay_evaluation(
            alerts_file=args.alerts_file,
            ground_truth_csv=args.ground_truth,
            from_mongo=args.from_mongo,
            total_days=args.total_days,
            output_dir=args.output_dir,
            save_mongo=args.save_mongo,
        )

    for d in rep["detectors"]:
        log.info(
            "%-24s | Recall=%.4f | Precision=%.4f | P@10=%.4f | Delay=%.1fs | FP/day=%.2f",
            d["name"],
            d["recall"],
            d["precision"],
            d.get("precision_at_10", 0.0),
            d["detection_delay_median_s"],
            d["false_alerts_per_day"],
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
