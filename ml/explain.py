"""
FILE: ml/explain.py
THUỘC PHẦN: Người 5 – ML, Serving & Evaluation (Giải thích mô hình AI / XAI)

NÓ LÀM GÌ:
    Trả lời câu hỏi quan trọng nhất của thanh tra sàn: "Vì sao mô hình ML lại chấm
    phút giao dịch này điểm rủi ro 0.94?".
    File này chọn ra các đặc trưng đóng góp mạnh nhất và biến chúng thành danh sách
    `reasons` đúng chuẩn `docs/data_contracts.md` mục 6:
      - Chế độ 1 (ưu tiên khi có cài thư viện `shap`): dùng **SHAP** (`TreeExplainer`
        hoặc `Explainer`) tính giá trị đóng góp chính xác của từng cột đặc trưng.
      - Chế độ 2 (dự phòng tự động khi máy không cài `shap`): dùng công thức trực
        quan **Trọng số quan trọng (gain) × Độ lệch chuẩn (z-deviation)** — tức là
        cột nào vừa được mô hình coi trọng, vừa có giá trị vọt xa mức bình thường
        thì đứng đầu bảng lý do.

    Ví dụ đời thường: bác sĩ kết luận bệnh nhân bị sốt xuất huyết không thể chỉ nói
    "máy tính bảo thế", mà phải ghi rõ vào bệnh án: "Nhiệt độ 39.8°C (ngưỡng 37.5°C)
    và tiểu cầu giảm mạnh". File này viết chính những dòng bệnh án đó cho mỗi alert.

VÌ SAO CẦN:
    Project brief mục 5 nhấn mạnh: *"Mỗi alert phải kèm lý do (top feature hoặc SHAP).
    Một alert không có lý do thì vô dụng với người điều tra."*

ĐẦU VÀO / ĐẦU RA:
    - Đầu vào : mô hình đã train, dòng đặc trưng `row`, thống kê nền `feature_stats`.
    - Đầu ra  : danh sách dict lý do `[{"code", "value", "threshold", "text"}, ...]`.

CÁCH CHẠY:
    Được gọi bởi Detector hoặc script đánh giá khi sinh cảnh báo từ mô hình ML.

THUẬT NGỮ:
    - SHAP (SHapley Additive exPlanations): mượn ý tưởng chia thưởng công bằng trong
      Lý thuyết Trò chơi để tính xem mỗi đặc trưng góp bao nhiêu điểm vào kết quả.
    - Gain (độ lợi thông tin): tổng mức giảm độ hỗn loạn mà một đặc trưng mang lại
      qua các nhánh rẽ trong cây quyết định XGBoost.
"""

from __future__ import annotations

from typing import Any

import numpy as np
import pandas as pd

from ml import FEATURES

# Thử nạp SHAP tùy chọn; không bắt buộc cài đặt trong mọi môi trường.
try:
    import shap as _shap  # type: ignore[import-not-found]
except Exception:  # pragma: no cover - nhánh dự phòng khi không cài shap
    _shap = None

_FEATURE_META: dict[str, tuple[str, float, str]] = {
    "volume_z": ("ML_VOLUME_Z", 5.0, "Khối lượng giao dịch gấp {val:.2f} độ lệch chuẩn so với nền"),
    "price_change_pct": ("ML_PRICE_CHANGE", 15.0, "Biến động giá {val:+.2f}% trong cửa sổ 1 phút"),
    "taker_buy_ratio": ("ML_TAKER_BUY_RATIO", 0.75, "Tỷ lệ mua chủ động (taker buy) đạt {val:.2f}"),
    "trade_count": ("ML_TRADE_COUNT", 300.0, "Số lệnh khớp tăng lên {val:.0f} lệnh/phút"),
    "volume_usd": ("ML_VOLUME_USD", 50000.0, "Giá trị giao dịch đạt ${val:,.0f} USD"),
    "qty_entropy": ("ML_QTY_ENTROPY", 2.5, "Entropy khối lượng lệnh ở mức {val:.2f}"),
}


def extract_feature_gains(model: Any) -> dict[str, float]:
    """Lấy độ quan trọng `gain` từ XGBoost/sklearn hoặc trả về trọng số đều nhau."""
    # Trường hợp model là XGBClassifier có hàm get_booster()
    if hasattr(model, "get_booster"):
        try:
            raw_scores = model.get_booster().get_score(importance_type="gain")
            if raw_scores:
                gains = {
                    f: float(raw_scores.get(f, raw_scores.get(f"f{idx}", 0.0)))
                    for idx, f in enumerate(FEATURES)
                }
                total = sum(gains.values())
                if total > 0:
                    return {k: v / total for k, v in gains.items()}
        except Exception:
            pass

    if hasattr(model, "feature_importances_"):
        arr = np.asarray(model.feature_importances_, dtype=float)
        if len(arr) == len(FEATURES) and float(arr.sum()) > 0:
            normed = arr / float(arr.sum())
            return {f: float(normed[i]) for i, f in enumerate(FEATURES)}

    uniform = 1.0 / len(FEATURES)
    return {f: uniform for f in FEATURES}


def _compute_shap_contributions(model: Any, row_df: pd.DataFrame) -> dict[str, float] | None:
    """Tính độ lớn đóng góp bằng SHAP nếu gói `shap` có mặt và tương thích với model."""
    if _shap is None:
        return None
    try:
        explainer = _shap.TreeExplainer(model)
        shap_vals = explainer.shap_values(row_df[FEATURES])
        arr = np.asarray(shap_vals)
        if arr.ndim == 3:
            # Phân loại nhị phân trả về (n_samples, n_features, 2) -> lấy lớp dương (1).
            vec = arr[0, :, 1]
        elif arr.ndim == 2:
            vec = arr[0]
        else:
            vec = arr.reshape(-1)
        return {FEATURES[i]: abs(float(vec[i])) for i in range(len(FEATURES))}
    except Exception:
        return None


def explain_prediction(
    model: Any,
    feature_row: dict[str, Any] | pd.Series,
    feature_stats: dict[str, dict[str, float]] | None = None,
    feature_gains: dict[str, float] | None = None,
    top_k: int = 3,
    force_heuristic: bool = False,
) -> list[dict[str, Any]]:
    """Sinh danh sách `top_k` lý do giải thích điểm rủi ro cho một cửa sổ giao dịch.

    Nếu `shap` đã cài đặt và `force_heuristic=False`, dùng trị tuyệt đối SHAP value.
    Ngược lại dùng công thức `gain * |x - mean| / std`.
    """
    values = {f: float(feature_row.get(f, 0.0) or 0.0) for f in FEATURES}
    row_df = pd.DataFrame([values], columns=FEATURES)

    contributions: dict[str, float] | None = None
    method = "shap"
    if not force_heuristic:
        contributions = _compute_shap_contributions(model, row_df)

    if contributions is None:
        method = "gain_x_zdev"
        gains = feature_gains or extract_feature_gains(model)
        contributions = {}
        for f in FEATURES:
            stat = (feature_stats or {}).get(f, {"mean": 0.0, "std": 1.0})
            std = max(float(stat.get("std", 1.0)), 1e-6)
            z_dev = abs(values[f] - float(stat.get("mean", 0.0))) / std
            # Cộng thêm 0.05 vào gain để đặc trưng có z-score cực lớn không bị nhân với 0.
            contributions[f] = (float(gains.get(f, 1.0 / len(FEATURES))) + 0.05) * z_dev

    ranked = sorted(FEATURES, key=lambda f: contributions.get(f, 0.0), reverse=True)[
        : max(1, top_k)
    ]

    reasons: list[dict[str, Any]] = []
    for feat_name in ranked:
        code, default_thresh, template = _FEATURE_META[feat_name]
        val = values[feat_name]
        score_contrib = contributions.get(feat_name, 0.0)
        explanation_text = (
            f"{template.format(val=val)} (đóng góp {method}={score_contrib:.3f})"
        )
        reasons.append(
            {
                "code": code,
                "value": round(val, 4),
                "threshold": default_thresh,
                "text": explanation_text,
            }
        )
    return reasons
