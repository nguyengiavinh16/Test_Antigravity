"""
FILE: serving/api/routers/evaluation.py
THUỘC PHẦN: Người 5 – ML, Serving & Evaluation (Output O6 – Báo cáo Đánh giá Mô hình)

NÓ LÀM GÌ:
    Cung cấp API `GET /evaluation/report` trả về bảng so sánh Recall, Precision@k,
    Detection Delay và False Alerts/ngày giữa Rule-based, Isolation Forest, XGBoost
    và Hybrid từ MongoDB `eval_reports` hoặc `reports/evaluation_report.json`.
"""

from __future__ import annotations

from fastapi import APIRouter, Depends

from serving.api.deps import MongoRedisRepository, get_repo
from serving.api.models import EvaluationReportResponse

router = APIRouter(tags=["evaluation"])


@router.get("/evaluation/report", response_model=EvaluationReportResponse)
def get_evaluation_report(
    repo: MongoRedisRepository = Depends(get_repo),
) -> EvaluationReportResponse:
    return EvaluationReportResponse.model_validate(repo.get_latest_evaluation_report())
