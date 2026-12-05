"""
FILE: ml/tests/test_ml_and_eval.py
THUỘC PHẦN: Người 5 – Kiểm thử ML Pipeline, Explainability & Output O6 Evaluation

NÓ LÀM GÌ:
    Kiểm thử offline bộ máy học và khung đánh giá O6:
      - `generate_synthetic_dataset` & `time_based_split` không rò rỉ tương lai.
      - Huấn luyện Isolation Forest & XGBoost với `--no-mlflow` trên thư mục tạm.
      - Kiểm chứng sửa lỗi `ml/registry.py`: không ghi giả vào Redis khi `--no-mlflow` + `promote=True`.
      - `explain_prediction` tạo đúng định dạng `Reason`.
      - `ml.evaluation.evaluate_alerts --demo` tạo báo cáo JSON/MD đầy đủ chỉ số O6.
"""

from __future__ import annotations

from pathlib import Path

from ml.datasets import time_based_split
from ml.evaluation.evaluate_alerts import run_demo_evaluation
from ml.evaluation.metrics import compute_eval_summary
from ml.explain import explain_prediction
from ml.registry import load_local_pyfunc
from ml.synthetic import generate_synthetic_dataset
from ml.train_isolation_forest import train_isolation_forest_pipeline
from ml.train_xgboost import train_xgboost_pipeline


class _StubRedis:
    def __init__(self):
        self.store = {}

    def set(self, k, v):
        self.store[k] = v


def test_synthetic_and_time_split_no_leakage():
    df = generate_synthetic_dataset(n_samples=200, pump_ratio=0.1, seed=42)
    assert len(df) == 200
    splits = time_based_split(df)
    assert splits.train_df["window_start"].max() < splits.val_df["window_start"].min()
    assert splits.val_df["window_start"].max() < splits.test_df["window_start"].min()


def test_train_iforest_xgboost_and_no_fake_redis_promote(tmp_path: Path):
    stub_redis = _StubRedis()
    if_res = train_isolation_forest_pipeline(
        synthetic_rows=300,
        no_mlflow=True,
        promote=True,
        artifact_dir=tmp_path / "if",
        redis_client=stub_redis,
    )
    assert if_res["metadata"]["promoted_uri"] is None
    assert "model:pump:current" not in stub_redis.store
    assert (tmp_path / "if" / "model.pkl").exists()

    xgb_res = train_xgboost_pipeline(
        synthetic_rows=300,
        n_estimators=30,
        no_mlflow=True,
        promote=True,
        artifact_dir=tmp_path / "xgb",
        redis_client=stub_redis,
    )
    assert xgb_res["test_metrics"]["pr_auc"] > 0.8
    assert "model:pump:current" not in stub_redis.store

    pyfunc = load_local_pyfunc(tmp_path / "xgb")
    reasons = explain_prediction(
        pyfunc.estimator,
        {"volume_z": 14.2, "price_change_pct": 55.0, "taker_buy_ratio": 0.92, "trade_count": 1200, "volume_usd": 200000, "qty_entropy": 1.8},
        feature_stats=pyfunc.feature_stats,
        feature_gains=pyfunc.feature_gains,
        top_k=3,
    )
    assert len(reasons) == 3
    assert reasons[0]["code"].startswith("ML_")


def test_evaluation_metrics_and_demo_o6(tmp_path: Path):
    alerts = [
        {"symbol": "PEPE-USDT", "exchange": "binance", "risk_score": 0.92, "detected_at_ms": 1_731_740_465_000},
        {"symbol": "BTC-USDT", "exchange": "binance", "risk_score": 0.65, "detected_at_ms": 1_731_745_000_000},
    ]
    gt = [
        {"pump_id": "p1", "symbol": "PEPE-USDT", "exchange": "binance", "announced_at_ms": 1_731_740_400_000},
    ]
    summary = compute_eval_summary(alerts, gt, total_days=2.0)
    assert summary["recall"] == 1.0
    assert summary["precision"] == 0.5
    assert summary["detection_delay_median_s"] == 65.0
    assert summary["false_alerts_per_day"] == 0.5

    rep = run_demo_evaluation(n_samples=600, output_dir=tmp_path)
    assert len(rep["detectors"]) == 4
    assert (tmp_path / "evaluation_report.json").exists()
    assert (tmp_path / "evaluation_report.md").exists()
