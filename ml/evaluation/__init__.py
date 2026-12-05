"""
FILE: ml/evaluation/__init__.py
THUỘC PHẦN: Người 5 – ML, Serving & Evaluation (Khung Đánh giá Mô hình – Output O6)

NÓ LÀM GÌ:
    Cung cấp các hàm khớp cảnh báo (`alerts`) với tập nhãn sự kiện thật (`pump_events`),
    tính toán các chỉ số theo Project Brief mục 7 (Recall, Precision@k, Detection Delay,
    False Alerts/day) và sinh báo cáo so sánh giữa Rule-based, Isolation Forest,
    XGBoost và Hybrid (`evaluate_alerts.py`).
"""

from ml.evaluation.metrics import (
    compute_eval_summary,
    match_alerts_to_pumps,
    render_evaluation_markdown,
)

__all__ = [
    "compute_eval_summary",
    "match_alerts_to_pumps",
    "render_evaluation_markdown",
]
