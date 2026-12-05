"""
FILE: serving/api/routers/market.py
THUỘC PHẦN: Người 5 – ML, Serving & Evaluation (Output O5 – Tổng quan Thị trường)

NÓ LÀM GÌ:
    Cung cấp API cho Dashboard Thị trường (Output O5):
      - `GET /market/overview`: top các cặp coin có `volume_z` bất thường nhất và dữ liệu heatmap.
      - `GET /market/cross-venue`: bảng so sánh khối lượng, thị phần và độ lệch giá giữa các sàn.
"""

from __future__ import annotations

from fastapi import APIRouter, Depends, Query

from serving.api.deps import MongoRedisRepository, get_repo
from serving.api.models import CrossVenueComparisonResponse, MarketOverviewResponse

router = APIRouter(tags=["market"])


@router.get("/market/overview", response_model=MarketOverviewResponse)
def market_overview(
    limit: int = Query(default=20, ge=1, le=100),
    repo: MongoRedisRepository = Depends(get_repo),
) -> MarketOverviewResponse:
    return MarketOverviewResponse.model_validate(repo.get_market_overview(limit=limit))


@router.get("/market/cross-venue", response_model=CrossVenueComparisonResponse)
def cross_venue_comparison(
    limit: int = Query(default=20, ge=1, le=100),
    repo: MongoRedisRepository = Depends(get_repo),
) -> CrossVenueComparisonResponse:
    items = repo.get_cross_venue_comparison(limit=limit)
    return CrossVenueComparisonResponse(count=len(items), items=items)
