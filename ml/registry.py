"""
FILE: ml/registry.py
THUỘC PHẦN: Người 5 – ML, Serving & Evaluation (Đo lường, Đóng gói PyFunc & Đăng ký Model)

NÓ LÀM GÌ:
    Gom các công cụ dùng chung cho cả hai kịch bản huấn luyện (`train_isolation_forest`
    và `train_xgboost`):
      1. Tính bộ chỉ số đánh giá phân loại mất cân bằng: **PR-AUC**, **ROC-AUC**,
         **Precision@k**, **Recall**, **Precision**, **F1**.
      2. Tự động dò ngưỡng cắt xác suất (`threshold`) tối ưu trên tập Validation
         (tuyệt đối không nhìn trộm tập Test).
      3. Bọc mô hình vào lớp `PumpProbabilityPyfunc` để hàm `predict(context, df)`
         **luôn trả về xác suất rủi ro nằm gọn trong đoạn `[0.0, 1.0]`** dù bên
         dưới là XGBoost hay Isolation Forest.
      4. Lưu kết quả ra thư mục cục bộ `ml/artifacts/` (`--no-mlflow`) hoặc đẩy lên
         MLflow Tracking Server + Model Registry (`pump_detector`), và khi có cờ
         `--promote` thì ghi khóa Redis `model:pump:current = models:/pump_detector/<ver>`
         để Detector nạp nóng mà không cần khởi động lại!

    Ví dụ đời thường: sau khi huấn luyện xong hai "chú chó nghiệp vụ" (Isolation
    Forest và XGBoost), file này tổ chức kỳ thi sát hạch, cấp chứng chỉ hành nghề
    (`ml/artifacts` hoặc MLflow) và dán thông báo lên bảng tin Redis cho đội tuần
    tra biết đang dùng chú chó phiên bản mấy.

VÌ SAO CẦN:
    Tuân thủ hợp đồng tại `docs/data_contracts.md` mục 8 (`model:pump:current` có
    giá trị dạng `models:/pump_detector/3`) và chuẩn hóa đầu ra xác suất `[0, 1]`.

ĐẦU VÀO / ĐẦU RA:
    - Đầu vào : mô hình đã fit, mảng xác suất dự đoán, nhãn thật `y_true`.
    - Đầu ra  : dict chỉ số đánh giá, file `model.pkl` + `metadata.json` và khóa Redis.

CÁCH CHẠY:
    Được gọi từ `ml/train_isolation_forest.py` và `ml/train_xgboost.py`.

THUẬT NGỮ:
    - PR-AUC (Area Under Precision-Recall Curve): diện tích dưới đường cong
      Precision-Recall; thước đo trung thực nhất khi lớp gian lận rất hiếm (~5%).
    - ROC-AUC: xác suất mô hình chấm một phút pump thật cao điểm hơn một phút thường.
    - Precision@k: lấy ra `k` cửa sổ có điểm rủi ro cao nhất, đếm xem bao nhiêu % là
      pump thật — phản ánh trực tiếp trải nghiệm của nhân viên trực sàn mỗi ca.
"""

from __future__ import annotations

import json
import logging
import os
import pickle
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd
from sklearn.metrics import (
    average_precision_score,
    f1_score,
    precision_recall_curve,
    precision_score,
    recall_score,
    roc_auc_score,
)

from common.config import REPO_ROOT, settings
from common.timeutils import now_iso
from ml import FEATURES
from ml.datasets import ensure_feature_columns

log = logging.getLogger(__name__)

ARTIFACTS_DIR = REPO_ROOT / "ml" / "artifacts"
REGISTERED_MODEL_NAME = "pump_detector"
REDIS_MODEL_KEY = "model:pump:current"

# Nạp mlflow.pyfunc an toàn để lớp bọc kế thừa chuẩn PythonModel của MLflow.
try:
    import mlflow
    import mlflow.pyfunc

    _BasePyfunc = mlflow.pyfunc.PythonModel
except Exception:  # pragma: no cover
    mlflow = None  # type: ignore[assignment]

    class _BasePyfunc:  # type: ignore[no-redef]
        pass


class PumpProbabilityPyfunc(_BasePyfunc):
    """Lớp bọc chuẩn MLflow PyFunc đảm bảo đầu ra luôn là xác suất trong [0.0, 1.0]."""

    def __init__(
        self,
        estimator: Any,
        model_kind: str,
        threshold: float = 0.5,
        iforest_offset: float = 0.0,
        iforest_scale: float = 0.1,
        feature_stats: dict[str, dict[str, float]] | None = None,
        feature_gains: dict[str, float] | None = None,
    ) -> None:
        self.estimator = estimator
        self.model_kind = model_kind
        self.threshold = float(threshold)
        self.iforest_offset = float(iforest_offset)
        self.iforest_scale = max(float(iforest_scale), 1e-4)
        self.feature_stats = feature_stats or {}
        self.feature_gains = feature_gains or {}

    def predict_proba_1d(self, data: pd.DataFrame) -> np.ndarray:
        clean_df = ensure_feature_columns(data)
        X = clean_df[FEATURES]
        if self.model_kind == "xgboost":
            probs = self.estimator.predict_proba(X)[:, 1]
        elif self.model_kind == "isolation_forest":
            # `decision_function` càng âm thì càng dị biệt -> đảo dấu rồi đưa qua hàm
            # sigmoid đã căn chỉnh trên tập train để ra xác suất mượt trong [0, 1].
            raw_anomaly = -np.asarray(self.estimator.decision_function(X), dtype=float)
            z = np.clip((raw_anomaly - self.iforest_offset) / self.iforest_scale, -30.0, 30.0)
            probs = 1.0 / (1.0 + np.exp(-z))
        else:
            raise ValueError(f"Không nhận diện được loại mô hình: {self.model_kind}")
        return np.clip(np.asarray(probs, dtype=float), 0.0, 1.0)

    def predict(self, context: Any, model_input: pd.DataFrame, params: dict[str, Any] | None = None) -> np.ndarray:
        """Hàm chuẩn được MLflow PyFunc gọi khi suy luận: trả mảng xác suất [0, 1]."""
        return self.predict_proba_1d(model_input)


def precision_at_k_array(y_true: np.ndarray, y_scores: np.ndarray, k: int = 10) -> float:
    """Tính tỷ lệ mẫu dương thật sự trong top-`k` mẫu có điểm dự đoán cao nhất."""
    if len(y_true) == 0 or k <= 0:
        return 0.0
    k_eff = min(int(k), len(y_true))
    # Sắp xếp giảm dần theo điểm; nếu bằng điểm thì giữ ổn định.
    top_idx = np.argsort(-np.asarray(y_scores, dtype=float), kind="mergesort")[:k_eff]
    return float(np.mean(np.asarray(y_true)[top_idx] == 1))


def choose_best_threshold(
    y_val: np.ndarray,
    val_probs: np.ndarray,
    min_precision: float = 0.40,
) -> float:
    """Chọn ngưỡng phân loại trên tập Validation tối đa hóa điểm F1."""
    if len(y_val) == 0 or int(np.sum(y_val)) == 0:
        return 0.5

    precisions, recalls, thresholds = precision_recall_curve(y_val, val_probs)
    if len(thresholds) == 0:
        return 0.5

    best_thr = 0.5
    best_f1 = -1.0
    for idx, thr in enumerate(thresholds):
        p = float(precisions[idx])
        r = float(recalls[idx])
        if p + r <= 0:
            continue
        f1 = 2.0 * p * r / (p + r)
        # Ưu tiên các ngưỡng đạt độ chính xác tối thiểu, nhưng nếu không ngưỡng nào
        # đạt thì vẫn lấy ngưỡng có F1 cao nhất toàn cục.
        bonus = 0.05 if p >= min_precision else 0.0
        if f1 + bonus > best_f1:
            best_f1 = f1 + bonus
            best_thr = float(thr)

    return float(np.clip(best_thr, 0.05, 0.95))


def evaluate_predictions(
    y_true: np.ndarray,
    probs: np.ndarray,
    threshold: float,
    k: int = 10,
) -> dict[str, float]:
    """Tính trọn bộ chỉ số đánh giá cho một tập dữ liệu."""
    y_arr = np.asarray(y_true, dtype=int)
    p_arr = np.clip(np.asarray(probs, dtype=float), 0.0, 1.0)
    preds = (p_arr >= threshold).astype(int)

    has_both_classes = len(np.unique(y_arr)) >= 2
    pr_auc = float(average_precision_score(y_arr, p_arr)) if has_both_classes else 0.0
    roc_auc = float(roc_auc_score(y_arr, p_arr)) if has_both_classes else 0.0

    return {
        "pr_auc": round(pr_auc, 4),
        "roc_auc": round(roc_auc, 4),
        "precision_at_k": round(precision_at_k_array(y_arr, p_arr, k=k), 4),
        "precision": round(float(precision_score(y_arr, preds, zero_division=0)), 4),
        "recall": round(float(recall_score(y_arr, preds, zero_division=0)), 4),
        "f1": round(float(f1_score(y_arr, preds, zero_division=0)), 4),
        "threshold": round(float(threshold), 4),
    }


def promote_model_in_redis(version: str | int, redis_client: Any | None = None) -> str:
    """Ghi khóa `model:pump:current` = `models:/pump_detector/<ver>` vào Redis."""
    model_uri = f"models:/{REGISTERED_MODEL_NAME}/{version}"
    if redis_client is not None:
        redis_client.set(REDIS_MODEL_KEY, model_uri)
        return model_uri

    try:
        import redis

        r = redis.Redis.from_url(
            settings.redis_url,
            decode_responses=True,
            socket_connect_timeout=2.0,
            socket_timeout=2.0,
        )
        r.set(REDIS_MODEL_KEY, model_uri)
        log.info("Đã cập nhật Redis %s = %s", REDIS_MODEL_KEY, model_uri)
    except Exception as exc:
        log.warning(
            "Không kết nối được Redis để ghi %s=%s (chạy offline vẫn hợp lệ): %s",
            REDIS_MODEL_KEY,
            model_uri,
            exc,
        )
    return model_uri


def save_and_maybe_register(
    pyfunc_model: PumpProbabilityPyfunc,
    model_name: str,
    params: dict[str, Any],
    val_metrics: dict[str, float],
    test_metrics: dict[str, float],
    no_mlflow: bool = False,
    promote: bool = False,
    artifact_dir: str | Path | None = None,
    redis_client: Any | None = None,
) -> dict[str, Any]:
    """Lưu artifact cục bộ và (nếu bật) ghi lên MLflow + promote sang Redis."""
    out_dir = Path(artifact_dir) if artifact_dir else (ARTIFACTS_DIR / model_name)
    out_dir.mkdir(parents=True, exist_ok=True)

    model_pkl_path = out_dir / "model.pkl"
    with model_pkl_path.open("wb") as fh:
        pickle.dump(pyfunc_model, fh)

    metadata: dict[str, Any] = {
        "model_name": model_name,
        "trained_at": now_iso(),
        "features": FEATURES,
        "threshold": pyfunc_model.threshold,
        "params": params,
        "val_metrics": val_metrics,
        "test_metrics": test_metrics,
        "feature_stats": pyfunc_model.feature_stats,
        "feature_gains": pyfunc_model.feature_gains,
        "artifact_path": str(model_pkl_path),
        "mlflow_run_id": None,
        "promoted_uri": None,
    }

    registered_version: str | None = None
    if not no_mlflow and mlflow is not None:
        # Cấu hình thông tin S3/MinIO cho MLflow nếu chưa có sẵn trong môi trường.
        os.environ.setdefault("MLFLOW_S3_ENDPOINT_URL", settings.s3_endpoint)
        os.environ.setdefault("AWS_ACCESS_KEY_ID", settings.s3_access_key)
        os.environ.setdefault("AWS_SECRET_ACCESS_KEY", settings.s3_secret_key)
        try:
            mlflow.set_tracking_uri(settings.mlflow_tracking_uri)
            mlflow.set_experiment("cryptoguard-pump-detection")
            with mlflow.start_run(run_name=model_name) as run:
                metadata["mlflow_run_id"] = run.info.run_id
                mlflow.log_params({k: str(v) for k, v in params.items()})
                mlflow.log_metrics({f"val_{k}": float(v) for k, v in val_metrics.items()})
                mlflow.log_metrics({f"test_{k}": float(v) for k, v in test_metrics.items()})
                mlflow.log_dict(metadata, "training_metadata.json")
                mlflow.pyfunc.log_model(
                    artifact_path="model",
                    python_model=pyfunc_model,
                )
                if promote:
                    run_model_uri = f"runs:/{run.info.run_id}/model"
                    mv = mlflow.register_model(run_model_uri, REGISTERED_MODEL_NAME)
                    registered_version = str(mv.version)
        except Exception as exc:
            log.warning(
                "Không ghi được lên MLflow server (%s), đã giữ an toàn bản lưu tại %s: %s",
                settings.mlflow_tracking_uri,
                out_dir,
                exc,
            )

    if promote and registered_version is not None:
        metadata["promoted_uri"] = promote_model_in_redis(
            registered_version, redis_client=redis_client
        )
    elif promote and registered_version is None:
        log.warning("Bỏ qua promote lên Redis vì chưa đăng ký được phiên bản model lên MLflow.")

    meta_path = out_dir / "metadata.json"
    meta_path.write_text(json.dumps(metadata, indent=2, ensure_ascii=False), encoding="utf-8")
    return metadata


def load_local_pyfunc(model_dir_or_pkl: str | Path) -> PumpProbabilityPyfunc:
    """Đọc lại đối tượng `PumpProbabilityPyfunc` đã lưu trong `ml/artifacts/`."""
    p = Path(model_dir_or_pkl)
    if p.is_dir():
        p = p / "model.pkl"
    with p.open("rb") as fh:
        obj = pickle.load(fh)
    return obj
