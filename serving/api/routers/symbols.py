"""
FILE: serving/api/routers/symbols.py
THUỘC PHẦN: Người 5 – ML, Serving & Evaluation (mảng FastAPI REST)

NÓ LÀM GÌ:
    Cung cấp đường dẫn `GET /symbols/{symbol}/features?exchange=&limit=` trả về
    chỉ số cửa sổ mới nhất (từ Redis `features:last:{exchange}:{symbol}`) cùng lịch
    sử các cửa sổ gần đây (từ MongoDB `features_recent`) của một cặp giao dịch.

    Giống như xem bảng điện tử theo phút của một mã cổ phiếu: giá đóng cửa, khối
    lượng USD, tỷ lệ mua chủ động (`taker_buy_ratio`) và độ đột biến `volume_z`.

VÌ SAO CẦN:
    Đáp ứng hợp đồng API tại `docs/data_contracts.md` mục 11 để dashboard vẽ biểu đồ
    diễn biến trực tiếp của từng đồng coin ngay cả khi coin đó chưa phát sinh case.

ĐẦU VÀO / ĐẦU RA:
    - Đầu vào : `symbol` (ví dụ `PEPE-USDT`), tùy chọn `exchange` và `limit`.
    - Đầu ra  : `SymbolFeaturesResponse` chứa `latest` và mảng `items`.

CÁCH CHẠY:
    Gắn vào FastAPI app tại `serving.api.main:app`.

THUẬT NGỮ:
    - `volume_z` (z-score khối lượng): cho biết khối lượng phút hiện tại lệch bao
      nhiêu lần độ lệch chuẩn so với mức trung bình cùng giờ 7 ngày trước.
"""

from __future__ import annotations

from fastapi import APIRouter, Depends, Query

from serving.api.deps import MongoRedisRepository, get_repo
from serving.api.models import SymbolFeaturesResponse

router = APIRouter(tags=["symbols"])


@router.get("/symbols/{symbol}/features", response_model=SymbolFeaturesResponse)
def get_symbol_features(
    symbol: str,
    exchange: str | None = Query(default=None, description="Tên sàn, ví dụ binance"),
    limit: int = Query(default=60, ge=1, le=500, description="Số cửa sổ gần nhất"),
    repo: MongoRedisRepository = Depends(get_repo),
) -> SymbolFeaturesResponse:
    result = repo.get_symbol_features(symbol=symbol, exchange=exchange, limit=limit)
    return SymbolFeaturesResponse.model_validate(result)
