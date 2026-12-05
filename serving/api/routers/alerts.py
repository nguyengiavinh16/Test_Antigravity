"""
FILE: serving/api/routers/alerts.py
THUỘC PHẦN: Người 5 – ML, Serving & Evaluation (Output O1 – Feed cảnh báo)

NÓ LÀM GÌ:
    Cung cấp hai đường dẫn REST để xem các cảnh báo gian lận đã phát hiện:
      - `GET /alerts`: lọc danh sách cảnh báo theo mã coin (`symbol`), loại hành vi
        (`type`), mốc thời gian (`since`), ngưỡng điểm rủi ro tối thiểu (`min_risk`)
        và số lượng trả về (`limit`).
      - `GET /alerts/{alert_id}`: xem chi tiết trọn vẹn một cảnh báo cụ thể kèm
        danh sách lý do giải thích (`reasons`) và bản chụp chỉ số (`features`).

    Giống như bảng tin trực ban của đội bảo vệ sàn giao dịch: có thể lọc xem riêng
    "những vụ nghi bơm giá PEPE-USDT có mức nguy hiểm từ 0.8 trở lên trong 1 giờ qua".

VÌ SAO CẦN:
    Phục vụ Output O1 (Feed cảnh báo real-time khi mới mở trang dashboard) và cho
    phép công cụ đánh giá (`evaluate_alerts.py`) tải kết quả cảnh báo về chấm điểm.

ĐẦU VÀO / ĐẦU RA:
    - Đầu vào : tham số lọc trên thanh địa chỉ URL (query string) hoặc `alert_id`.
    - Đầu ra  : `AlertListResponse` hoặc `AlertModel` dạng JSON.

CÁCH CHẠY:
    Gắn vào FastAPI app tại `serving.api.main:app`.

THUẬT NGỮ:
    - REST Query Parameters: các cặp `tên=giá_trị` sau dấu `?` trên URL.
    - Risk score: con số từ 0.0 (an toàn) đến 1.0 (cực kỳ đáng ngờ).
"""

from __future__ import annotations

from fastapi import APIRouter, Depends, HTTPException, Query

from serving.api.deps import MongoRedisRepository, get_repo
from serving.api.models import AlertListResponse, AlertModel

router = APIRouter(tags=["alerts"])


@router.get("/alerts", response_model=AlertListResponse)
def list_alerts(
    symbol: str | None = Query(default=None, description="Mã cặp chuẩn, ví dụ PEPE-USDT"),
    type: str | None = Query(default=None, description="Loại cảnh báo, ví dụ PUMP_SUSPECTED"),
    since: str | None = Query(default=None, description="Mốc thời gian ISO-8601 UTC hoặc epoch ms"),
    min_risk: float | None = Query(default=None, ge=0.0, le=1.0, description="Điểm rủi ro tối thiểu"),
    limit: int = Query(default=50, ge=1, le=500, description="Số bản ghi tối đa"),
    repo: MongoRedisRepository = Depends(get_repo),
) -> AlertListResponse:
    items = repo.list_alerts(
        symbol=symbol,
        alert_type=type,
        since=since,
        min_risk=min_risk,
        limit=limit,
    )
    return AlertListResponse(count=len(items), items=items)


@router.get("/alerts/{alert_id}", response_model=AlertModel)
def get_alert(
    alert_id: str,
    repo: MongoRedisRepository = Depends(get_repo),
) -> AlertModel:
    doc = repo.get_alert(alert_id)
    if doc is None:
        raise HTTPException(status_code=404, detail=f"Không tìm thấy alert_id='{alert_id}'")
    return AlertModel.model_validate(doc)
