"""
FILE: ml/__init__.py
THUỘC PHẦN: Người 5 – ML, Serving & Evaluation (mảng Học máy & Đánh giá)

NÓ LÀM GÌ:
    Đánh dấu thư mục `ml` là gói Python chứa toàn bộ quy trình học máy của dự án
    CryptoGuard: nạp dữ liệu từ tầng Gold (`datasets.py`), sinh dữ liệu giả lập
    chạy offline (`synthetic.py`), huấn luyện mô hình dò bất thường không nhãn
    (`train_isolation_forest.py`) và có nhãn (`train_xgboost.py`), giải thích lý do
    cảnh báo (`explain.py`), cùng bộ khung đánh giá độ chính xác (`ml.evaluation`).

    Hãy hình dung nếu Rule-based Detector là anh bảo vệ cầm tờ giấy "cứ thấy ai
    chạy nhanh hơn 15 km/h và la hét to gấp 5 lần bình thường thì thổi còi", thì
    gói `ml` là khóa huấn luyện giúp anh bảo vệ học từ hàng nghìn vụ thật trong
    quá khứ để phân biệt người đang tập thể dục buổi sáng với kẻ cướp giật thật.

VÌ SAO CẦN:
    Luật cứng (rule) dễ cài đặt ở MVP nhưng dễ báo nhầm khi thị trường có tin tức
    tốt tự nhiên. Lớp ML giúp giảm báo động giả và cho ra xác suất rủi ro mượt mà
    từ 0.0 đến 1.0 kèm giải thích đóng góp của từng đặc trưng (Output O6).

ĐẦU VÀO / ĐẦU RA:
    - Đầu vào : bảng đặc trưng theo phút `symbol_minute_features` và nhãn `pump_cases`.
    - Đầu ra  : mô hình lưu trên MLflow / `ml/artifacts/`, khóa Redis
                `model:pump:current` và báo cáo đánh giá tại `reports/`.

CÁCH CHẠY:
    python -m ml.train_isolation_forest --synthetic --no-mlflow
    python -m ml.train_xgboost --synthetic --no-mlflow
    python -m ml.evaluation.evaluate_alerts --demo

THUẬT NGỮ:
    - Isolation Forest: thuật toán tìm điểm dị biệt không cần nhãn sẵn.
    - XGBoost: thuật toán rừng cây quyết định tăng cường (Gradient Boosted Trees)
      học từ các phút đã biết có pump hay không.
    - SHAP: phương pháp giải thích xem mỗi con số đầu vào kéo điểm rủi ro tăng lên
      hay giảm xuống bao nhiêu phần.
    - Precision / Recall: Precision đo "báo 10 lần thì đúng mấy lần", còn Recall
      đo "có 10 vụ thật thì bắt được mấy vụ".
"""

from __future__ import annotations

FEATURES: list[str] = [
    "volume_z",
    "price_change_pct",
    "taker_buy_ratio",
    "trade_count",
    "volume_usd",
    "qty_entropy",
]

__all__ = ["FEATURES"]
