"""
FILE: ml/datasets.py
THUỘC PHẦN: Người 5 – ML, Serving & Evaluation (Nạp dữ liệu & Chia tập theo thời gian)

NÓ LÀM GÌ:
    Chuẩn bị nguyên liệu sạch sẽ trước khi đưa vào lò huấn luyện mô hình ML:
      1. Đọc bảng đặc trưng theo phút (`symbol_minute_features`) và bảng vụ việc có
         nhãn (`pump_cases`) từ thư mục `data/ml/` (Parquet hoặc CSV), hoặc đọc
         trực tiếp từ bảng Iceberg tầng Gold qua Spark nếu chạy trên cụm, hoặc
         dùng tập dữ liệu giả lập khi bật cờ `allow_synthetic`.
      2. Gắn nhãn `label = 1` cho những cửa sổ rơi vào khung thời gian của một vụ
         pump thật (`is_true_pump == True`), còn lại gắn `label = 0`.
      3. Điền giá trị mặc định `qty_entropy = 0.0` nếu bảng Gold ở giai đoạn MVP
         chưa tính cột entropy khối lượng lệnh.
      4. Chia dữ liệu thành 3 khúc Train / Validation / Test **theo đúng trình tự
         thời gian** (quá khứ học, hiện tại chọn ngưỡng, tương lai chấm thi).

    Ví dụ đời thường: ôn thi đại học thì phải làm đề các năm 2022–2024 rồi lấy đề
    2025 ra thi thử. Nếu trộn lẫn câu hỏi của năm 2025 vào tài liệu ôn tập thì gọi
    là "lộ đề" (data leakage) — điểm thi thử cao chót vót nhưng đi thi thật trượt!

VÌ SAO CẦN:
    Đảm bảo cả Isolation Forest và XGBoost dùng chung một danh sách 6 cột `FEATURES`
    chuẩn xác và tuyệt đối không bị rò rỉ dữ liệu tương lai sang quá khứ.

ĐẦU VÀO / ĐẦU RA:
    - Đầu vào : đường dẫn file Parquet/CSV trong `data/ml/` (hoặc Spark session).
    - Đầu ra  : bộ `DatasetSplits(train, val, test)` chứa `X` và `y` sẵn sàng train.

CÁCH CHẠY:
    Được gọi từ `ml/train_isolation_forest.py` và `ml/train_xgboost.py`.

THUẬT NGỮ:
    - Data leakage (rò rỉ dữ liệu): lỗi nghiêm trọng khi thông tin của tương lai vô
      tình lọt vào tập huấn luyện quá khứ.
    - `qty_entropy`: độ đa dạng của kích thước các lệnh mua/bán. Nếu bot wash-trading
      cứ lặp đi lặp lại đúng một con số 100 coin thì entropy rất thấp (gần 0).
"""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd

from common.config import REPO_ROOT
from ml import FEATURES
from ml.synthetic import generate_synthetic_dataset

DEFAULT_DATA_DIR = REPO_ROOT / "data" / "ml"


@dataclass
class DatasetSplits:
    train_df: pd.DataFrame
    val_df: pd.DataFrame
    test_df: pd.DataFrame

    @property
    def X_train(self) -> pd.DataFrame:
        return self.train_df[FEATURES]

    @property
    def y_train(self) -> np.ndarray:
        return self.train_df["label"].to_numpy(dtype=int)

    @property
    def X_val(self) -> pd.DataFrame:
        return self.val_df[FEATURES]

    @property
    def y_val(self) -> np.ndarray:
        return self.val_df["label"].to_numpy(dtype=int)

    @property
    def X_test(self) -> pd.DataFrame:
        return self.test_df[FEATURES]

    @property
    def y_test(self) -> np.ndarray:
        return self.test_df["label"].to_numpy(dtype=int)


def _read_table_file(path: Path) -> pd.DataFrame:
    suffix = path.suffix.lower()
    if suffix == ".parquet":
        return pd.read_parquet(path)
    if suffix == ".csv":
        return pd.read_csv(path)
    raise ValueError(f"Định dạng file không hỗ trợ (chỉ nhận .parquet hoặc .csv): {path}")


def _find_first_existing(base_dir: Path, candidates: tuple[str, ...]) -> Path | None:
    for name in candidates:
        p = base_dir / name
        if p.exists():
            return p
    return None


def ensure_feature_columns(df: pd.DataFrame) -> pd.DataFrame:
    """Chuẩn hóa kiểu số cho 6 cột `FEATURES`; nếu thiếu `qty_entropy` thì điền 0.0."""
    out = df.copy()
    if "qty_entropy" not in out.columns:
        out["qty_entropy"] = 0.0
    else:
        out["qty_entropy"] = pd.to_numeric(out["qty_entropy"], errors="coerce").fillna(0.0)

    missing = [col for col in FEATURES if col not in out.columns]
    if missing:
        raise ValueError(f"Bảng dữ liệu thiếu các cột đặc trưng bắt buộc: {missing}")

    for col in FEATURES:
        out[col] = (
            pd.to_numeric(out[col], errors="coerce")
            .replace([np.inf, -np.inf], np.nan)
            .fillna(0.0)
            .astype(float)
        )
    return out


def attach_pump_labels(
    features_df: pd.DataFrame,
    pump_cases_df: pd.DataFrame | None,
) -> pd.DataFrame:
    """Gắn cột `label` (0/1) bằng cách đối chiếu khung thời gian với `pump_cases`."""
    out = features_df.copy()
    if "label" in out.columns and pump_cases_df is None:
        out["label"] = pd.to_numeric(out["label"], errors="coerce").fillna(0).astype(int)
        return out

    out["label"] = 0
    if pump_cases_df is None or pump_cases_df.empty:
        return out

    cases = pump_cases_df.copy()
    if "is_true_pump" in cases.columns:
        cases = cases[cases["is_true_pump"].astype(bool)]
    if cases.empty:
        return out

    ws_ts = pd.to_datetime(out["window_start"], utc=True, errors="coerce")
    ex_series = out["exchange"].astype(str).str.lower()
    sym_series = out["symbol"].astype(str).str.upper()

    for _, case_row in cases.iterrows():
        c_ex = str(case_row.get("exchange") or "").lower()
        c_sym = str(case_row.get("symbol") or "").upper()
        c_start = pd.to_datetime(case_row.get("start_ts"), utc=True, errors="coerce")
        c_end = pd.to_datetime(case_row.get("end_ts"), utc=True, errors="coerce")
        if pd.isna(c_start) or pd.isna(c_end):
            continue
        mask = (ex_series == c_ex) & (sym_series == c_sym) & (ws_ts >= c_start) & (ws_ts <= c_end)
        out.loc[mask, "label"] = 1

    return out


def load_from_spark_gold(spark: Any | None = None) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Đọc bảng `lake.gold.symbol_minute_features` và `lake.gold.pump_cases` từ PySpark."""
    if spark is None:
        from pyspark.sql import SparkSession
        from batch.common.spark_session import build_spark_session

        spark = SparkSession.getActiveSession() or build_spark_session("cryptoguard-ml-loader")
    feat_df = spark.table("lake.gold.symbol_minute_features").toPandas()
    cases_df = spark.table("lake.gold.pump_cases").toPandas()
    return feat_df, cases_df


def load_labelled_dataset(
    data_dir: str | Path | None = None,
    features_path: str | Path | None = None,
    cases_path: str | Path | None = None,
    use_spark: bool = False,
    allow_synthetic: bool = True,
    synthetic_rows: int = 1500,
    seed: int = 42,
) -> pd.DataFrame:
    """Nạp tập dữ liệu đã chuẩn hóa 6 đặc trưng + cột `label` theo thứ tự ưu tiên."""
    if use_spark:
        raw_feat, raw_cases = load_from_spark_gold()
        df = attach_pump_labels(raw_feat, raw_cases)
        return ensure_feature_columns(df)

    base = Path(data_dir) if data_dir else DEFAULT_DATA_DIR
    f_path = Path(features_path) if features_path else _find_first_existing(
        base,
        (
            "symbol_minute_features.parquet",
            "symbol_minute_features.csv",
            "features.parquet",
            "features.csv",
            "synthetic_features.parquet",
            "synthetic_features.csv",
        ),
    )
    c_path = Path(cases_path) if cases_path else _find_first_existing(
        base,
        ("pump_cases.parquet", "pump_cases.csv"),
    )

    if f_path is not None and f_path.exists():
        raw_feat = _read_table_file(f_path)
        raw_cases = _read_table_file(c_path) if (c_path is not None and c_path.exists()) else None
        df = attach_pump_labels(raw_feat, raw_cases)
        return ensure_feature_columns(df)

    if allow_synthetic:
        df = generate_synthetic_dataset(n_samples=synthetic_rows, seed=seed)
        return ensure_feature_columns(df)

    raise FileNotFoundError(
        f"Không tìm thấy dữ liệu đặc trưng tại {base}. Hãy đặt file Parquet/CSV vào "
        "`data/ml/` hoặc chạy với cờ `--synthetic`."
    )


def time_based_split(
    df: pd.DataFrame,
    train_frac: float = 0.70,
    val_frac: float = 0.15,
    time_col: str = "window_start",
) -> DatasetSplits:
    """Chia tập dữ liệu theo trục thời gian nghiêm ngặt (không xáo trộn ngẫu nhiên).

    Mọi dòng trong `train_df` đều có `window_start` <= mọi dòng trong `val_df`,
    và mọi dòng trong `val_df` đều <= mọi dòng trong `test_df`.
    """
    if not (0.4 <= train_frac <= 0.85) or not (0.05 <= val_frac <= 0.35):
        raise ValueError("Tỷ lệ train_frac / val_frac không hợp lệ.")
    if train_frac + val_frac >= 0.98:
        raise ValueError("Tổng train_frac + val_frac phải nhỏ hơn 0.98 để chừa phần cho test.")

    cleaned = ensure_feature_columns(df)
    if time_col in cleaned.columns:
        parsed_ts = pd.to_datetime(cleaned[time_col], utc=True, errors="coerce")
        cleaned = cleaned.assign(_sort_ts=parsed_ts).sort_values(
            "_sort_ts", kind="mergesort"
        ).drop(columns=["_sort_ts"])
    cleaned = cleaned.reset_index(drop=True)

    n = len(cleaned)
    if n < 10:
        raise ValueError(f"Cần ít nhất 10 dòng để chia train/val/test, hiện chỉ có {n}.")

    n_train = max(1, int(n * train_frac))
    n_val = max(1, int(n * val_frac))
    if n_train + n_val >= n:
        n_train = max(1, n - 2)
        n_val = 1

    train_df = cleaned.iloc[:n_train].reset_index(drop=True)
    val_df = cleaned.iloc[n_train : n_train + n_val].reset_index(drop=True)
    test_df = cleaned.iloc[n_train + n_val :].reset_index(drop=True)
    return DatasetSplits(train_df=train_df, val_df=val_df, test_df=test_df)


def compute_normal_feature_stats(train_df: pd.DataFrame) -> dict[str, dict[str, float]]:
    """Tính trung bình và độ lệch chuẩn trên các dòng BÌNH THƯỜNG của tập train.

    Dùng để `ml/explain.py` tính xem cửa sổ đang xét lệch bao nhiêu z-score so với
    trạng thái thị trường êm ả (chỉ tính trên train để không bị leakage!).
    """
    normal_part = train_df[train_df["label"] == 0] if "label" in train_df.columns else train_df
    if normal_part.empty:
        normal_part = train_df

    stats: dict[str, dict[str, float]] = {}
    for col in FEATURES:
        vals = normal_part[col].to_numpy(dtype=float)
        mean_val = float(np.mean(vals)) if len(vals) else 0.0
        std_val = float(np.std(vals)) if len(vals) else 1.0
        if std_val < 1e-6:
            std_val = 1.0
        stats[col] = {"mean": round(mean_val, 6), "std": round(std_val, 6)}
    return stats
