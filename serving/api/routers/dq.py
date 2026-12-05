"""
FILE: serving/api/routers/dq.py
THUỘC PHẦN: Người 5 – ML, Serving & Evaluation (Output O7 – Báo cáo chất lượng dữ liệu)

NÓ LÀM GÌ:
    Cung cấp API `GET /dq/reports?source=&date=` đọc từ ngăn tủ `dq_reports` của
    MongoDB để trả về số liệu sức khỏe dữ liệu theo từng nguồn thu thập và ngày:
    tổng số bản ghi, tỷ lệ trùng lặp (`dup_pct`), tỷ lệ sai khuôn mẫu (`schema_error_pct`),
    số khoảng đứt quãng (`gaps`), độ trễ phân vị 95 (`p95_lag_ms`) và số bản ghi rơi
    vào thùng thư lỗi (`dlq_count`).

    Giống như phiếu kiểm định vệ sinh thực phẩm mỗi ngày ở bếp ăn: nhập từ chợ
    Binance bao nhiêu cân rau, phải nhặt bỏ bao nhiêu lá sâu (bản ghi trùng/hỏng).

VÌ SAO CẦN:
    Chứng minh tiêu chí "Veracity" (xử lý dữ liệu bẩn ngoài đời thực) trong Output O7
    và hiển thị trực tiếp trên tab "Chất lượng dữ liệu" của dashboard.

ĐẦU VÀO / ĐẦU RA:
    - Đầu vào : tham số lọc tùy chọn `source` (ví dụ `binance`, `okx`) và `date` (`YYYY-MM-DD`).
    - Đầu ra  : `DqReportListResponse`.

CÁCH CHẠY:
    Gắn vào FastAPI app tại `serving.api.main:app`.

THUẬT NGỮ:
    - DLQ (Dead-Letter Queue): nơi cất riêng các bản ghi lỗi để kỹ sư kiểm tra lại
      mà không làm nghẽn luồng xử lý chính.
    - p95 lag: mức độ trễ mà 95% số bản ghi đều nhanh hơn con số này.
"""

from __future__ import annotations

from fastapi import APIRouter, Depends, Query

from serving.api.deps import MongoRedisRepository, get_repo
from serving.api.models import DqReportListResponse

router = APIRouter(tags=["data-quality"])


@router.get("/dq/reports", response_model=DqReportListResponse)
def get_dq_reports(
    source: str | None = Query(default=None, description="Nguồn dữ liệu, ví dụ binance"),
    date: str | None = Query(default=None, description="Ngày YYYY-MM-DD"),
    limit: int = Query(default=100, ge=1, le=500, description="Số báo cáo tối đa"),
    repo: MongoRedisRepository = Depends(get_repo),
) -> DqReportListResponse:
    items = repo.list_dq_reports(source=source, date=date, limit=limit)
    return DqReportListResponse(count=len(items), items=items)
