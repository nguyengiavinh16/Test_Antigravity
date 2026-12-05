"""
FILE: ml/train_xgboost.py
THUỘC PHẦN: Người 5 – ML, Serving & Evaluation (Huấn luyện XGBoost có giám sát)

NÓ LÀM GÌ:
    Huấn luyện mô hình phân loại có giám sát **XGBoost** (`XGBClassifier`) trên các
    cửa sổ giao dịch đã gắn nhãn pump-and-dump:
      1. Tự động tính hệ số cân bằng lớp `scale_pos_weight = số_phút_thường / số_phút_pump`
         để mô hình không phớt lờ lớp hiếm.
      2. Bọc vào `PumpProbabilityPyfunc` trả xác suất `[0.0, 1.0]`, chọn ngưỡng cắt
         trên tập Validation và chấm điểm khách quan trên tập Test (PR-AUC, ROC-AUC,
         Precision@k, Recall, F1).
      3. Trích xuất độ quan trọng đặc trưng (`gain`) để `ml/explain.py` tạo lý do
         cảnh báo ngay cả khi không cài `shap`.
      4. Lưu vào MLflow hoặc `ml/artifacts/xgboost/` (`--no-mlflow`), và khi bật
         `--promote` thì đăng ký `pump_detector` + cập nhật khóa Redis
         `model:pump:current = models:/pump_detector/<ver>`.

    Ví dụ đời thường: nếu một cây quyết định đơn lẻ giống một bác sĩ mới ra trường
    dễ chẩn đoán sót, thì XGBoost giống hội đồng 120 bác sĩ họp nối tiếp nhau: bác sĩ
    thứ hai chuyên nghiên cứu kỹ những ca mà bác sĩ thứ nhất đoán sai, bác sĩ thứ ba
    sửa tiếp phần sai còn sót lại... Cuối cùng cả hội đồng bỏ phiếu ra xác suất bệnh.

VÌ SAO CẦN:
    XGBoost tận dụng trực tiếp các vụ pump thật (D4) để phân biệt sóng tăng tự nhiên
    (volume lớn nhưng mua/bán cân bằng) với sóng bơm giá có tổ chức, giảm mạnh tỷ lệ
    báo động giả so với luật cứng ở MVP (Output O6).

ĐẦU VÀO / ĐẦU RA:
    - Đầu vào : dữ liệu đặc trưng + nhãn từ `data/ml/` (hoặc `--synthetic`).
    - Đầu ra  : `ml/artifacts/xgboost/{model.pkl, metadata.json}`, MLflow run,
                và tùy chọn khóa Redis `model:pump:current`.

CÁCH CHẠY:
    .\.venv\Scripts\python -m ml.train_xgboost --synthetic --no-mlflow
    .\.venv\Scripts\python -m ml.train_xgboost --promote

THUẬT NGỮ:
    - XGBoost (eXtreme Gradient Boosting): thuật toán học máy dạng bảng hàng đầu,
      ghép nối tiếp nhiều cây quyết định nông tối ưu bằng đạo hàm bậc hai.
    - `scale_pos_weight`: trọng số phạt nặng hơn khi đoán sót một vụ pump hiếm.
    - SHAP / Gain: hai cách đo xem đặc trưng nào (`volume_z`, `taker_buy_ratio`...)
      đóng góp nhiều nhất vào phán quyết của XGBoost.
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path
from typing import Any

import numpy as np
from xgboost import XGBClassifier

from common.log import setup_logging
from ml.datasets import (
    compute_normal_feature_stats,
    load_labelled_dataset,
    time_based_split,
)
from ml.explain import extract_feature_gains
from ml.registry import (
    PumpProbabilityPyfunc,
    choose_best_threshold,
    evaluate_predictions,
    save_and_maybe_register,
)


def train_xgboost_pipeline(
    data_dir: str | Path | None = None,
    allow_synthetic: bool = True,
    synthetic_rows: int = 1500,
    n_estimators: int = 120,
    max_depth: int = 4,
    learning_rate: float = 0.08,
    precision_k: int = 10,
    seed: int = 42,
    no_mlflow: bool = False,
    promote: bool = False,
    artifact_dir: str | Path | None = None,
    redis_client: Any | None = None,
) -> dict[str, Any]:
    """Chạy trọn vẹn quy trình huấn luyện & đánh giá XGBoost."""
    df = load_labelled_dataset(
        data_dir=data_dir,
        allow_synthetic=allow_synthetic,
        synthetic_rows=synthetic_rows,
        seed=seed,
    )
    splits = time_based_split(df)
    feature_stats = compute_normal_feature_stats(splits.train_df)

    pos_count = max(1, int(np.sum(splits.y_train == 1)))
    neg_count = max(1, int(np.sum(splits.y_train == 0)))
    scale_pos_weight = round(neg_count / pos_count, 3)

    clf = XGBClassifier(
        n_estimators=n_estimators,
        max_depth=max_depth,
        learning_rate=learning_rate,
        subsample=0.85,
        colsample_bytree=0.9,
        scale_pos_weight=scale_pos_weight,
        eval_metric="logloss",
        random_state=seed,
        n_jobs=1,
    )
    clf.fit(splits.X_train, splits.y_train)

    gains = extract_feature_gains(clf)
    wrapper = PumpProbabilityPyfunc(
        estimator=clf,
        model_kind="xgboost",
        threshold=0.5,
        feature_stats=feature_stats,
        feature_gains=gains,
    )

    val_probs = wrapper.predict_proba_1d(splits.val_df)
    best_thr = choose_best_threshold(splits.y_val, val_probs, min_precision=0.5)
    wrapper.threshold = best_thr

    val_metrics = evaluate_predictions(splits.y_val, val_probs, threshold=best_thr, k=precision_k)
    test_probs = wrapper.predict_proba_1d(splits.test_df)
    test_metrics = evaluate_predictions(splits.y_test, test_probs, threshold=best_thr, k=precision_k)

    params = {
        "algorithm": "XGBClassifier",
        "n_estimators": n_estimators,
        "max_depth": max_depth,
        "learning_rate": learning_rate,
        "scale_pos_weight": scale_pos_weight,
        "seed": seed,
        "train_rows": len(splits.train_df),
        "val_rows": len(splits.val_df),
        "test_rows": len(splits.test_df),
    }

    metadata = save_and_maybe_register(
        pyfunc_model=wrapper,
        model_name="xgboost",
        params=params,
        val_metrics=val_metrics,
        test_metrics=test_metrics,
        no_mlflow=no_mlflow,
        promote=promote,
        artifact_dir=artifact_dir,
        redis_client=redis_client,
    )
    return {
        "model": wrapper,
        "metadata": metadata,
        "val_metrics": val_metrics,
        "test_metrics": test_metrics,
    }


def main() -> None:
    log = setup_logging("train-xgboost")
    parser = argparse.ArgumentParser(description="Huấn luyện mô hình XGBoost phát hiện pump.")
    parser.add_argument("--data-dir", type=str, default=None, help="Thư mục chứa Parquet/CSV")
    parser.add_argument("--synthetic", action="store_true", help="Cho phép tự sinh dữ liệu mẫu")
    parser.add_argument("--synthetic-rows", type=int, default=1500)
    parser.add_argument("--n-estimators", type=int, default=120)
    parser.add_argument("--max-depth", type=int, default=4)
    parser.add_argument("--learning-rate", type=float, default=0.08)
    parser.add_argument("--k", type=int, default=10, help="Tham số k cho Precision@k")
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--no-mlflow", action="store_true", help="Chỉ lưu vào ml/artifacts/")
    parser.add_argument("--promote", action="store_true", help="Đăng ký model và ghi khóa Redis")
    parser.add_argument("--artifact-dir", type=str, default=None)
    args = parser.parse_args()

    res = train_xgboost_pipeline(
        data_dir=args.data_dir,
        allow_synthetic=True if args.synthetic or args.data_dir is None else False,
        synthetic_rows=args.synthetic_rows,
        n_estimators=args.n_estimators,
        max_depth=args.max_depth,
        learning_rate=args.learning_rate,
        precision_k=args.k,
        seed=args.seed,
        no_mlflow=args.no_mlflow,
        promote=args.promote,
        artifact_dir=args.artifact_dir,
    )
    log.info("Kết quả Test XGBoost: %s", json.dumps(res["test_metrics"]))


if __name__ == "__main__":
    main()
