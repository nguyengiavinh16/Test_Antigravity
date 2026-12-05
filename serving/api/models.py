"""
FILE: serving/api/models.py
THUỘC PHẦN: Người 5 – ML, Serving & Evaluation (mảng FastAPI REST + WebSocket)

NÓ LÀM GÌ:
    Định nghĩa các "khuôn mẫu dữ liệu" (Pydantic models) cho mọi câu trả lời của
    FastAPI: cảnh báo (`AlertModel`), hồ sơ điều tra (`CaseModel`), điểm rủi ro
    ví (`WalletRiskResponse`), chỉ số coin (`FeatureWindowModel`), báo cáo chất
    lượng dữ liệu (`DqReportModel`) và tình trạng sức khỏe hệ thống (`HealthResponse`).

    Hãy hình dung đây là thực đơn có ảnh minh họa của nhà hàng: khách nhìn vào biết
    chắc chắn món bưng ra gồm những thành phần nào, kiểu chữ hay kiểu số, đồng thời
    FastAPI tự động sinh trang tài liệu tương tác `/docs` (Swagger UI).

VÌ SAO CẦN:
    - Đảm bảo API trả về đúng tên trường đã ký kết trong `docs/data_contracts.md`
      mục 5, 6, 8, 9, 11.
    - Tự động lọc bỏ trường nội bộ `_id` kiểu `ObjectId` của MongoDB (vốn làm lỗi
      khi đổi sang JSON).

ĐẦU VÀO / ĐẦU RA:
    - Đầu vào : dict đọc từ MongoDB hoặc Redis.
    - Đầu ra  : JSON sạch sẽ gửi về trình duyệt / client.

CÁCH CHẠY:
    Được import bởi các router trong `serving/api/routers/*.py`.

THUẬT NGỮ:
    - Pydantic: thư viện kiểm tra kiểu dữ liệu tự động của FastAPI.
    - REST: kiến trúc giao tiếp hỏi - đáp qua HTTP dùng định dạng JSON.
"""

from __future__ import annotations

from typing import Any

from pydantic import BaseModel, ConfigDict, Field


class ServiceCheck(BaseModel):
    ok: bool
    detail: str = ""


class HealthResponse(BaseModel):
    status: str = Field(description="ok nếu mọi kho lưu trữ chính sống, degraded nếu có thành phần lỗi")
    env: str
    services: dict[str, ServiceCheck]
    ws_mode: str = Field(default="idle", description="kafka | mongo_poll | idle")
    current_model: str | None = Field(default=None, description="Giá trị khóa Redis model:pump:current")


class ReasonModel(BaseModel):
    model_config = ConfigDict(extra="allow")

    code: str
    value: float | str | None = None
    threshold: float | str | None = None
    text: str


class AlertModel(BaseModel):
    model_config = ConfigDict(extra="allow")

    alert_id: str
    case_id: str = ""
    alert_type: str
    exchange: str
    symbol: str
    risk_score: float
    severity: str
    reasons: list[ReasonModel] = Field(default_factory=list)
    features: dict[str, Any] = Field(default_factory=dict)
    window_start: str | None = None
    window_end: str | None = None
    detected_at: str
    event_to_alert_ms: int | None = None
    detector_version: str = "rules-1.0"
    model_version: str | None = None
    source_mode: str = "live"
    schema_version: int = 1


class AlertListResponse(BaseModel):
    count: int
    items: list[AlertModel]


class CaseModel(BaseModel):
    model_config = ConfigDict(extra="allow")

    case_id: str
    exchange: str
    symbol: str
    status: str = "open"
    alert_ids: list[str] = Field(default_factory=list)
    first_alert_at: str
    last_alert_at: str
    max_risk: float
    types: list[str] = Field(default_factory=list)


class CaseListResponse(BaseModel):
    count: int
    items: list[CaseModel]


class FeatureWindowModel(BaseModel):
    model_config = ConfigDict(extra="allow")

    exchange: str
    symbol: str
    window_start: str
    window_end: str | None = None
    window_size_s: int = 60
    trade_count: int | None = None
    volume_base: float | None = None
    volume_usd: float | None = None
    open: float | None = None
    high: float | None = None
    low: float | None = None
    close: float | None = None
    vwap: float | None = None
    price_change_pct: float | None = None
    taker_buy_ratio: float | None = None
    baseline_mean_usd: float | None = None
    baseline_std_usd: float | None = None
    volume_z: float | None = None
    incomplete: bool = False


class CaseDetailResponse(BaseModel):
    case: CaseModel
    alerts: list[AlertModel]
    features: list[FeatureWindowModel]


class WalletRiskResponse(BaseModel):
    address: str
    score: float = Field(ge=0.0, le=1.0)
    status: str = Field(description="scored nếu tìm thấy trong bảng rủi ro, unknown nếu chưa có")
    severity: str = "low"
    hops: int | None = None
    nearest_bad: str | None = None
    path: list[str] = Field(default_factory=list)
    sources: list[str] = Field(default_factory=list)
    updated_at: str | None = None


class SymbolFeaturesResponse(BaseModel):
    symbol: str
    exchange: str | None = None
    latest: FeatureWindowModel | None = None
    count: int
    items: list[FeatureWindowModel]


class DqReportModel(BaseModel):
    model_config = ConfigDict(extra="allow")

    source: str
    date: str
    records: int = 0
    dup_pct: float = 0.0
    schema_error_pct: float = 0.0
    gaps: int = 0
    p95_lag_ms: float | None = None
    dlq_count: int = 0


class DqReportListResponse(BaseModel):
    count: int
    items: list[DqReportModel]


class CaseStatusUpdateRequest(BaseModel):
    status: str = Field(pattern="^(open|investigating|closed)$")


class SubgraphNodeModel(BaseModel):
    address: str
    risk_score: float = 0.0
    role: str = "neighbor"
    hop_from_center: int = 0
    is_exchange: bool = False
    hops_to_bad: int | None = None


class SubgraphEdgeModel(BaseModel):
    src: str
    dst: str
    total_usd: float = 0.0
    tx_count: int = 1


class WalletSubgraphResponse(BaseModel):
    center: str
    nodes: list[SubgraphNodeModel] = Field(default_factory=list)
    edges: list[SubgraphEdgeModel] = Field(default_factory=list)
    related_wallets: list[str] = Field(default_factory=list)


class MarketOverviewResponse(BaseModel):
    active_pairs: int = 0
    top_anomalies: list[dict[str, Any]] = Field(default_factory=list)
    heatmap: list[dict[str, Any]] = Field(default_factory=list)


class CrossVenueComparisonResponse(BaseModel):
    count: int
    items: list[dict[str, Any]] = Field(default_factory=list)


class EvaluationReportResponse(BaseModel):
    model_config = ConfigDict(extra="allow")

    evaluated_at: str = ""
    mode: str = "unavailable"
    total_days: float = 0.0
    total_pumps: int = 0
    detectors: list[dict[str, Any]] = Field(default_factory=list)
