"""
FILE: ml/evaluation/metrics.py
THUỘC PHẦN: Người 5 – ML, Serving & Evaluation (Chỉ số Đánh giá Output O6)

NÓ LÀM GÌ:
    Tính toán bộ chỉ số định lượng đúng chuẩn Project Brief mục 7 trên các vụ pump
    có thật hoặc từ dữ liệu replay:
      - Recall: tỷ lệ % vụ pump thật bị hệ thống phát hiện.
      - Precision & Precision@k (k=5, 10, 20): trong k cảnh báo điểm cao nhất,
        bao nhiêu cảnh báo là vụ pump thật.
      - Detection Delay (median & p95, đơn vị giây): độ trễ kể từ khi vụ pump
        bắt đầu (`announced_at`) tới khi cảnh báo được phát (`detected_at`).
      - False Alerts/day: số lượng cảnh báo sai trung bình mỗi ngày trên dữ liệu thường.

VÌ SAO CẦN:
    Project brief mục 6 (O6): *"Bằng chứng cho giảng viên rằng hệ thống thực sự
    hoạt động, không chỉ dựng được hạ tầng."*

ĐẦU VÀO / ĐẦU RA:
    - Đầu vào: danh sách `alerts` (`symbol`, `risk_score`, `detected_at_ms`),
               danh sách `ground_truth_pumps` (`pump_id`, `symbol`, `announced_at_ms`).
    - Đầu ra : dict chỉ số đánh giá và bảng Markdown báo cáo O6.
"""

from __future__ import annotations

import math
import statistics
from typing import Any, Iterable, Mapping

from common.timeutils import parse_iso_to_ms


def _to_ms(val: Any) -> int:
    if isinstance(val, (int, float)):
        v = int(val)
        return v * 1000 if v < 10_000_000_000 else v
    return parse_iso_to_ms(str(val))


def _percentile(values: list[float], pct: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    idx = min(len(ordered) - 1, max(0, math.ceil(pct / 100.0 * len(ordered)) - 1))
    return float(ordered[idx])


def match_alerts_to_pumps(
    alerts: Iterable[Mapping[str, Any]],
    ground_truth_pumps: Iterable[Mapping[str, Any]],
    pre_tolerance_s: int = 120,
    post_tolerance_s: int = 900,
) -> dict[str, Any]:
    """Khớp từng cảnh báo với các vụ pump thật trong cửa sổ `[announced - pre, announced + post]`."""
    pre_ms = int(pre_tolerance_s) * 1000
    post_ms = int(post_tolerance_s) * 1000

    pumps_list: list[dict[str, Any]] = []
    for p in ground_truth_pumps:
        ann_raw = p.get("announced_at_ms") if p.get("announced_at_ms") is not None else p.get("announced_at")
        if ann_raw is None:
            continue
        pumps_list.append(
            {
                "pump_id": str(p.get("pump_id") or f"{p.get('symbol')}:{ann_raw}"),
                "symbol": str(p.get("symbol") or "").strip().upper(),
                "exchange": str(p.get("exchange") or "").strip().lower(),
                "announced_ms": _to_ms(ann_raw),
            }
        )

    matched_pump_delays: dict[str, float] = {}
    tp_alerts: list[dict[str, Any]] = []
    fp_alerts: list[dict[str, Any]] = []

    for al in alerts:
        sym = str(al.get("symbol") or "").strip().upper()
        ex = str(al.get("exchange") or "").strip().lower()
        det_raw = (
            al.get("detected_at_ms")
            if al.get("detected_at_ms") is not None
            else (al.get("detected_at") or al.get("window_end") or al.get("window_start"))
        )
        if not sym or det_raw is None:
            continue
        det_ms = _to_ms(det_raw)
        score = float(al.get("risk_score") or 0.0)

        best_pump: dict[str, Any] | None = None
        best_abs_diff = float("inf")
        for p in pumps_list:
            if p["symbol"] != sym:
                continue
            if p["exchange"] and ex and p["exchange"] != ex:
                continue
            if (p["announced_ms"] - pre_ms) <= det_ms <= (p["announced_ms"] + post_ms):
                diff = abs(det_ms - p["announced_ms"])
                if diff < best_abs_diff:
                    best_abs_diff = diff
                    best_pump = p

        enriched = {
            "symbol": sym,
            "exchange": ex,
            "detected_at_ms": det_ms,
            "risk_score": score,
            "is_tp": best_pump is not None,
            "matched_pump_id": best_pump["pump_id"] if best_pump else None,
        }
        if best_pump is not None:
            tp_alerts.append(enriched)
            delay_s = max(0.0, (det_ms - best_pump["announced_ms"]) / 1000.0)
            pid = best_pump["pump_id"]
            if pid not in matched_pump_delays or delay_s < matched_pump_delays[pid]:
                matched_pump_delays[pid] = delay_s
        else:
            fp_alerts.append(enriched)

    return {
        "total_pumps": len(pumps_list),
        "matched_pumps": len(matched_pump_delays),
        "delays_s": list(matched_pump_delays.values()),
        "tp_alerts": tp_alerts,
        "fp_alerts": fp_alerts,
    }


def compute_eval_summary(
    alerts: Iterable[Mapping[str, Any]],
    ground_truth_pumps: Iterable[Mapping[str, Any]],
    total_days: float = 1.0,
    k_values: tuple[int, ...] = (5, 10, 20),
    pre_tolerance_s: int = 120,
    post_tolerance_s: int = 900,
) -> dict[str, Any]:
    """Tính toàn bộ chỉ số O6 cho một detector."""
    res = match_alerts_to_pumps(
        alerts,
        ground_truth_pumps,
        pre_tolerance_s=pre_tolerance_s,
        post_tolerance_s=post_tolerance_s,
    )
    tp = len(res["tp_alerts"])
    fp = len(res["fp_alerts"])
    tot_alerts = tp + fp
    tot_pumps = res["total_pumps"]
    matched = res["matched_pumps"]

    recall = (matched / tot_pumps) if tot_pumps > 0 else 0.0
    precision = (tp / tot_alerts) if tot_alerts > 0 else 0.0
    f1 = (2 * precision * recall / (precision + recall)) if (precision + recall) > 0 else 0.0

    all_scored = sorted(res["tp_alerts"] + res["fp_alerts"], key=lambda x: x["risk_score"], reverse=True)
    p_at_k: dict[str, float] = {}
    for k in k_values:
        top = all_scored[:k]
        p_at_k[f"precision_at_{k}"] = round(sum(1 for x in top if x["is_tp"]) / len(top), 4) if top else 0.0

    delays = res["delays_s"]
    med_delay = round(statistics.median(delays), 2) if delays else 0.0
    p95_delay = round(_percentile(delays, 95.0), 2) if delays else 0.0
    eff_days = max(1e-6, float(total_days))
    false_per_day = round(fp / eff_days, 2)

    return {
        "total_pumps": tot_pumps,
        "matched_pumps": matched,
        "total_alerts": tot_alerts,
        "tp_alerts": tp,
        "fp_alerts": fp,
        "recall": round(recall, 4),
        "precision": round(precision, 4),
        "f1": round(f1, 4),
        **p_at_k,
        "detection_delay_median_s": med_delay,
        "detection_delay_p95_s": p95_delay,
        "false_alerts_per_day": false_per_day,
    }


def render_evaluation_markdown(report: Mapping[str, Any]) -> str:
    """Sinh báo cáo Markdown so sánh các bộ phát hiện (Output O6)."""
    lines = [
        "# Báo cáo Đánh giá Hệ thống Phát hiện Pump-and-Dump (Output O6)",
        "",
        f"- Thời điểm đánh giá: `{report.get('evaluated_at', '')}`",
        f"- Nguồn dữ liệu: `{report.get('mode', 'demo')}` "
        f"(Số ngày đối chứng: **{report.get('total_days', 0)}**, số vụ pump thật: **{report.get('total_pumps', 0)}**)",
        "",
        "| Detector | Recall | Precision | F1 | P@5 | P@10 | Delay Median (s) | Delay p95 (s) | False Alerts/ngày |",
        "|---|---:|---:|---:|---:|---:|---:|---:|---:|",
    ]
    for row in report.get("detectors", []):
        lines.append(
            f"| **{row['name']}** | {row['recall']:.4f} | {row['precision']:.4f} | {row['f1']:.4f} "
            f"| {row.get('precision_at_5', 0.0):.4f} | {row.get('precision_at_10', 0.0):.4f} "
            f"| {row['detection_delay_median_s']:.1f} | {row['detection_delay_p95_s']:.1f} "
            f"| {row['false_alerts_per_day']:.2f} |"
        )
    lines.append("")
    return "\n".join(lines)
