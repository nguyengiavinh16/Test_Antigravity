"""
FILE: ml/train_isolation_forest.py
THUỘC PHẦN: Người 5 – ML, Serving & Evaluation (Huấn luyện Isolation Forest không giám sát)

NÓ LÀM GÌ:
    Huấn luyện mô hình **Isolation Forest** làm "máy dò bất thường tổng quát":
      1. Chỉ dùng các cửa sổ giao dịch BÌNH THƯỜNG trong tập Train để học hình dáng
         quen thuộc của thị trường (không cần dựa vào nhãn gian lận lúc fit).
      2. Quy đổi điểm dị biệt thô (`-decision_function`) sang xác suất rủi ro mượt
         mà trong đoạn `[0.0, 1.0]` thông qua lớp bọc `PumpProbabilityPyfunc`.
      3. Đánh giá PR-AUC, ROC-AUC, Precision@k và chọn ngưỡng cắt trên tập Validation,
         rồi báo cáo điểm kiểm tra độc lập trên tập Test.
      4. Lưu mô hình lên MLflow (hoặc `ml/artifacts/isolation_forest/` khi dùng cờ
         `--no-mlflow`), và nếu có `--promote` thì đăng ký `pump_detector` + cập nhật
         khóa Redis `model:pump:current`.

    Ví dụ đời thường: hãy tưởng tượng một lớp học có 40 học sinh cao khoảng 1m60–1m75
    và 1 người lạ cao 2m25 bước vào. Nếu kẻ ngẫu nhiên một vạch chiều cao (ví dụ 1m90),
    chỉ cần 1 nhát cắt là người cao 2m25 bị tách lẻ ra ngay! Isolation Forest dựng
    hàng trăm cây cắt ngẫu nhiên như thế: điểm dữ liệu nào càng nhanh bị cô lập ở
    gần gốc cây thì càng chắc chắn là giao dịch đột biến bất thường.

VÌ SAO CẦN:
    Nhãn các vụ pump đã biết (dataset D4) không bao giờ bao phủ được 100% thủ đoạn
    mới ngoài đời. Isolation Forest giúp phát hiện cả những kiểu làm giá lạ chưa từng
    có trong danh sách nhãn lịch sử.

ĐẦU VÀO / ĐẦU RA:
    - Đầu vào : dữ liệu đặc trưng từ `data/ml/` (hoặc `--synthetic`).
    - Đầu ra  : `ml/artifacts/isolation_forest/{model.pkl, metadata.json}`, MLflow run,
                và tùy chọn khóa Redis `model:pump:current`.

CÁCH CHẠY:
    .\.venv\Scripts\python -m ml.train_isolation_forest --synthetic --no-mlflow
    .\.venv\Scripts\python -m ml.train_isolation_forest --promote

THUẬT NGỮ:
    - Isolation Forest: rừng cây cô lập — thuật toán phát hiện điểm ngoại lai không
      cần nhãn (unsupervised anomaly detection).
    - Contamination: tỷ lệ điểm bất thường ước lượng trong dữ liệu để đặt mốc ranh giới.
    - Precision / Recall: độ chuẩn xác của các cảnh báo phát ra / tỷ lệ vụ thật bắt được.
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path
from typing import Any

import numpy as np
from sklearn.ensemble import IsolationForest

from common.log import setup_logging
from ml import FEATURES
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


def train_isolation_forest_pipeline(
    data_dir: str | Path | None = None,
    allow_synthetic: bool = True,
    synthetic_rows: int = 1500,
    n_estimators: int = 150,
    contamination: float = 0.06,
    precision_k: int = 10,
    seed: int = 42,
    no_mlflow: bool = False,
    promote: bool = False,
    artifact_dir: str | Path | None = None,
    redis_client: Any | None = None,
) -> dict[str, Any]:
    """Chạy trọn vẹn quy trình huấn luyện & đánh giá Isolation Forest."""
    df = load_labelled_dataset(
        data_dir=data_dir,
        allow_synthetic=allow_synthetic,
        synthetic_rows=synthetic_rows,
        seed=seed,
    )
    splits = time_based_split(df)
    feature_stats = compute_normal_feature_stats(splits.train_df)

    # Isolation Forest học phân phối "bình thường" trên phần không phải pump của tập train.
    normal_train = splits.train_df[splits.train_df["label"] == 0]
    X_fit = normal_train[FEATURES] if len(normal_train) >= 10 else splits.X_train

    clf = IsolationForest(
        n_estimators=n_estimators,
        contamination=contamination,
        random_state=seed,
        n_jobs=-1,
    )
    clf.fit(X_fit)

    # Căn chỉnh thang sigmoid trên tập train để điểm xác suất nằm gọn trong [0, 1].
    train_raw_anom = -np.asarray(clf.decision_function(splits.X_train), dtype=float)
    offset = float(np.quantile(train_raw_anom, max(0.5, 1.0 - contamination)))
    scale = max(float(np.std(train_raw_anom)), 0.05)

    wrapper = PumpProbabilityPyfunc(
        estimator=clf,
        model_kind="isolation_forest",
        threshold=0.5,
        iforest_offset=offset,
        iforest_scale=scale,
        feature_stats=feature_stats,
        feature_gains=extract_feature_gains(clf),
    )

    val_probs = wrapper.predict_proba_1d(splits.val_df)
    best_thr = choose_best_threshold(splits.y_val, val_probs)
    wrapper.threshold = best_thr

    val_metrics = evaluate_predictions(splits.y_val, val_probs, threshold=best_thr, k=precision_k)
    test_probs = wrapper.predict_proba_1d(splits.test_df)
    test_metrics = evaluate_predictions(splits.y_test, test_probs, threshold=best_thr, k=precision_k)

    params = {
        "algorithm": "IsolationForest",
        "n_estimators": n_estimators,
        "contamination": contamination,
        "seed": seed,
        "train_rows": len(splits.train_df),
        "val_rows": len(splits.val_df),
        "test_rows": len(splits.test_df),
    }

    metadata = save_and_maybe_register(
        pyfunc_model=wrapper,
        model_name="isolation_forest",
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
    log = setup_logging("train-iforest")
    parser = argparse.ArgumentParser(description="Huấn luyện mô hình Isolation Forest dò pump.")
    parser.add_argument("--data-dir", type=str, default=None, help="Thư mục chứa Parquet/CSV")
    parser.add_argument("--synthetic", action="store_true", help="Cho phép tự sinh dữ liệu mẫu")
    parser.add_argument("--synthetic-rows", type=int, default=1500)
    parser.add_argument("--n-estimators", type=int, default=150)
    parser.add_argument("--contamination", type=float, default=0.06)
    parser.add_argument("--k", type=int, default=10, help="Tham số k cho Precision@k")
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--no-mlflow", action="store_true", help="Chỉ lưu vào ml/artifacts/")
    parser.add_argument("--promote", action="store_true", help="Đăng ký model và ghi khóa Redis")
    parser.add_argument("--artifact-dir", type=str, default=None)
    args = parser.parse_args()

    res = train_isolation_forest_pipeline(
        data_dir=args.data_dir,
        allow_synthetic=True if args.synthetic or args.data_dir is None else False,
        synthetic_rows=args.synthetic_rows,
        n_estimators=args.n_estimators,
        contamination=args.contamination,
        precision_k=args.k,
        seed=args.seed,
        no_mlflow=args.no_mlflow,
        promote=args.promote,
        artifact_dir=args.artifact_dir,
    )
    log.info("Kết quả Test Isolation Forest: %s", json.dumps(res["test_metrics"]))


if __name__ == "__main__":
    main()
