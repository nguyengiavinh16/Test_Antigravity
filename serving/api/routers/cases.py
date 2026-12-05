"""
FILE: serving/api/routers/cases.py
THUỘC PHẦN: Người 5 – ML, Serving & Evaluation (Output O2 – Hồ sơ điều tra)

NÓ LÀM GÌ:
    Phục vụ việc tra cứu "hồ sơ vụ việc" (`cases`):
      - `GET /cases`: liệt kê các hồ sơ đang mở (`open`) hoặc đã đóng, sắp xếp theo
        vụ mới có biến động gần nhất.
      - `GET /cases/{case_id}`: mở trọn bộ hồ sơ một vụ gồm thông tin tổng hợp,
        toàn bộ chuỗi cảnh báo con (ví dụ lúc 07:01 báo `PUMP_SUSPECTED`, lúc 07:06
        báo tiếp `DUMP_PHASE`) và chuỗi chỉ số giá/khối lượng trước & sau sự kiện.

    Giống như mở một tập hồ sơ thám tử: bìa ngoài ghi tóm tắt mức độ nghiêm trọng,
    bên trong kẹp đầy đủ biên bản theo trình tự thời gian và biểu đồ hiện trường.

VÌ SAO CẦN:
    Một đợt thao túng giá thường sinh ra nhiều cảnh báo liên tiếp. Gom thành `case`
    giúp nhân viên giám sát không bị "ngập" trong hàng chục thông báo lẻ và nhìn
    thấy toàn cảnh chu kỳ bơm lên rồi xả xuống (Output O2).

ĐẦU VÀO / ĐẦU RA:
    - Đầu vào : `status`, `limit` hoặc mã hồ sơ `case_id`.
    - Đầu ra  : `CaseListResponse` hoặc `CaseDetailResponse` (case + alerts + features).

CÁCH CHẠY:
    Gắn vào FastAPI app tại `serving.api.main:app`.

THUẬT NGỮ:
    - Case (hồ sơ vụ việc): đơn vị gom nhóm các cảnh báo liên quan trên cùng một
      cặp giao dịch và khung sự kiện để con người điều tra.
"""

from __future__ import annotations

from fastapi import APIRouter, Depends, HTTPException, Query

from serving.api.deps import MongoRedisRepository, get_repo
from serving.api.models import (
    CaseDetailResponse,
    CaseListResponse,
    CaseModel,
    CaseStatusUpdateRequest,
)

router = APIRouter(tags=["cases"])


@router.get("/cases", response_model=CaseListResponse)
def list_cases(
    status: str | None = Query(default=None, description="Trạng thái case, ví dụ open"),
    limit: int = Query(default=50, ge=1, le=500, description="Số case tối đa"),
    repo: MongoRedisRepository = Depends(get_repo),
) -> CaseListResponse:
    items = repo.list_cases(status=status, limit=limit)
    return CaseListResponse(count=len(items), items=items)


@router.get("/cases/{case_id:path}", response_model=CaseDetailResponse)
def get_case(
    case_id: str,
    repo: MongoRedisRepository = Depends(get_repo),
) -> CaseDetailResponse:
    # Lưu ý `:path` trong route: `case_id` chứa dấu hai chấm (ví dụ
    # `binance:ABC-USDT:2026-11-16T07:01`), `:path` đảm bảo mọi ký tự đều được giữ nguyên.
    detail = repo.get_case_detail(case_id)
    if detail is None:
        raise HTTPException(status_code=404, detail=f"Không tìm thấy case_id='{case_id}'")
    return CaseDetailResponse.model_validate(detail)


@router.patch("/cases/{case_id:path}", response_model=CaseModel)
def update_case_status(
    case_id: str,
    body: CaseStatusUpdateRequest,
    repo: MongoRedisRepository = Depends(get_repo),
) -> CaseModel:
    updated = repo.update_case_status(case_id, body.status)
    if updated is None:
        raise HTTPException(status_code=404, detail=f"Không tìm thấy case_id='{case_id}'")
    return CaseModel.model_validate(updated)
