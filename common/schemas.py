"""
FILE: common/schemas.py
THUỘC PHẦN: Thư viện dùng chung (data contract)

NÓ LÀM GÌ:
    Định nghĩa "hình dạng" của các bản ghi chạy trong hệ thống:
      - RawEnvelope   : phong bì bọc dữ liệu gốc từ sàn (topic raw.*)
      - CanonicalTrade: một giao dịch đã chuẩn hóa (topic canonical.trades)
      - Reason, Alert : một cảnh báo kèm lý do (topic alerts)
      - DlqRecord     : bản ghi lỗi (topic dlq.*)

    Hãy hình dung đây là các mẫu đơn in sẵn. Ai cũng phải điền đúng mẫu: ô
    "giá" phải là số, ô "chiều giao dịch" chỉ được ghi "buy" hoặc "sell". Mỗi
    class có hàm `validate()` để kiểm tra đơn điền đúng chưa, và `to_dict()` /
    `from_dict()` để đổi qua lại với JSON.

VÌ SAO CẦN:
    Kafka không kiểm tra nội dung message, nhận gì cũng được. Nếu Normalizer
    lỡ ghi giá dạng chuỗi "0.00002011" thay vì số, Detector sẽ lỗi khi cộng
    trừ. Kiểm tra ngay khi tạo bản ghi giúp bắt lỗi sớm và đưa bản ghi hỏng
    vào DLQ thay vì làm sập cả hệ thống.

LIÊN QUAN:
    - docs/data_contracts.md (mô tả bằng lời)
    - common/avro/*.avsc (cùng schema viết theo chuẩn Avro, dùng nếu nhóm
      bật Schema Registry ở giai đoạn nâng cao)

THUẬT NGỮ:
    schema = bản mô tả bản ghi có những trường nào, mỗi trường kiểu gì.
    DLQ    = dead-letter queue, "thùng thư lỗi" chứa bản ghi không xử lý được.
"""

from __future__ import annotations

import json
import uuid
from dataclasses import asdict, dataclass, field
from typing import Any

from common.timeutils import ms_to_iso, now_iso, now_ms

CANONICAL_TRADE_VERSION = 2
ALERT_VERSION = 1

ALERT_TYPES = (
    "PUMP_SUSPECTED",
    "DUMP_PHASE",
    "WASH_TRADING_SUSPECTED",
    "CROSS_VENUE_DIVERGENCE",
    "SPOOFING_SUSPECTED",
)


class SchemaError(ValueError):
    """Lỗi khi bản ghi không đúng mẫu. Thông điệp lỗi được dùng làm `reason` trong DLQ."""


def dumps(obj: Any) -> bytes:
    """Đổi dict/dataclass thành bytes JSON để gửi vào Kafka."""
    if hasattr(obj, "to_dict"):
        obj = obj.to_dict()
    return json.dumps(obj, ensure_ascii=False, separators=(",", ":")).encode("utf-8")


def loads(data: bytes | str) -> dict:
    return json.loads(data)


# ======================================================================
# Raw envelope
# ======================================================================
@dataclass
class RawEnvelope:
    source: str
    payload: dict
    channel: str = "trade"
    ingest_ts_ms: int = field(default_factory=now_ms)
    collector_id: str = ""

    def to_dict(self) -> dict:
        return {
            "source": self.source,
            "channel": self.channel,
            "ingest_ts": ms_to_iso(self.ingest_ts_ms),
            "ingest_ts_ms": self.ingest_ts_ms,
            "collector_id": self.collector_id,
            "payload": self.payload,
        }

    @classmethod
    def from_dict(cls, d: dict) -> "RawEnvelope":
        try:
            return cls(
                source=d["source"],
                payload=d["payload"],
                channel=d.get("channel", "trade"),
                ingest_ts_ms=int(d["ingest_ts_ms"]),
                collector_id=d.get("collector_id", ""),
            )
        except (KeyError, TypeError, ValueError) as exc:
            raise SchemaError(f"BAD_ENVELOPE:{exc}") from exc


# ======================================================================
# Canonical trade v2
# ======================================================================
@dataclass
class CanonicalTrade:
    exchange: str
    symbol: str
    base: str
    quote: str
    trade_id: str
    price: float
    qty: float
    taker_side: str
    event_ts_ms: int
    ingest_ts_ms: int
    native_symbol: str = ""
    quote_qty_usd: float | None = None
    source_mode: str = "live"

    @property
    def event_id(self) -> str:
        return f"{self.exchange}:{self.native_symbol or self.symbol}:{self.trade_id}"

    @property
    def quote_qty(self) -> float:
        return self.price * self.qty

    def validate(self) -> "CanonicalTrade":
        if self.taker_side not in ("buy", "sell"):
            raise SchemaError(f"BAD_SIDE:{self.taker_side}")
        if not (self.price > 0):
            raise SchemaError(f"BAD_PRICE:{self.price}")
        if not (self.qty > 0):
            raise SchemaError(f"BAD_QTY:{self.qty}")
        if "-" not in self.symbol:
            raise SchemaError(f"BAD_SYMBOL:{self.symbol}")
        # Thời gian phải nằm trong khoảng 2017 tới 2100, nếu không thì sai đơn vị.
        if not (1_483_228_800_000 <= self.event_ts_ms <= 4_102_444_800_000):
            raise SchemaError(f"BAD_EVENT_TS:{self.event_ts_ms}")
        if self.source_mode not in ("live", "replay"):
            raise SchemaError(f"BAD_SOURCE_MODE:{self.source_mode}")
        return self

    def to_dict(self) -> dict:
        return {
            "event_id": self.event_id,
            "exchange": self.exchange,
            "symbol": self.symbol,
            "base": self.base,
            "quote": self.quote,
            "trade_id": self.trade_id,
            "price": self.price,
            "qty": self.qty,
            "quote_qty": self.quote_qty,
            "quote_qty_usd": self.quote_qty_usd,
            "taker_side": self.taker_side,
            "event_ts": ms_to_iso(self.event_ts_ms),
            "event_ts_ms": self.event_ts_ms,
            "ingest_ts": ms_to_iso(self.ingest_ts_ms),
            "source_mode": self.source_mode,
            "schema_version": CANONICAL_TRADE_VERSION,
        }

    @classmethod
    def from_dict(cls, d: dict) -> "CanonicalTrade":
        try:
            native = d.get("event_id", "").split(":")[1] if d.get("event_id", "").count(":") >= 2 else ""
            from common.timeutils import parse_iso_to_ms

            return cls(
                exchange=d["exchange"],
                symbol=d["symbol"],
                base=d["base"],
                quote=d["quote"],
                trade_id=str(d["trade_id"]),
                price=float(d["price"]),
                qty=float(d["qty"]),
                taker_side=d["taker_side"],
                event_ts_ms=int(d["event_ts_ms"]),
                ingest_ts_ms=parse_iso_to_ms(d["ingest_ts"]) if d.get("ingest_ts") else int(d["event_ts_ms"]),
                native_symbol=native,
                quote_qty_usd=None if d.get("quote_qty_usd") is None else float(d["quote_qty_usd"]),
                source_mode=d.get("source_mode", "live"),
            )
        except (KeyError, TypeError, ValueError) as exc:
            raise SchemaError(f"BAD_CANONICAL:{exc}") from exc


# ======================================================================
# Alert
# ======================================================================
@dataclass
class Reason:
    code: str            # mã ngắn, ví dụ "VOLUME_Z"
    value: float | str | None
    threshold: float | str | None
    text: str            # câu giải thích cho con người đọc

    def to_dict(self) -> dict:
        return asdict(self)


def severity_of(risk: float) -> str:
    if risk >= 0.8:
        return "high"
    if risk >= 0.5:
        return "medium"
    return "low"


@dataclass
class Alert:
    alert_type: str
    exchange: str
    symbol: str
    risk_score: float
    reasons: list[Reason]
    window_start_ms: int
    window_end_ms: int
    features: dict = field(default_factory=dict)
    case_id: str = ""
    detector_version: str = "rules-1.0"
    model_version: str | None = None
    source_mode: str = "live"
    detected_at_ms: int = field(default_factory=now_ms)
    first_event_ms: int | None = None   # event_ts nhỏ nhất trong cửa sổ, dùng để đo độ trễ
    alert_id: str = field(default_factory=lambda: uuid.uuid4().hex)

    def validate(self) -> "Alert":
        if self.alert_type not in ALERT_TYPES:
            raise SchemaError(f"BAD_ALERT_TYPE:{self.alert_type}")
        if not (0.0 <= self.risk_score <= 1.0):
            raise SchemaError(f"BAD_RISK:{self.risk_score}")
        if not self.reasons:
            # Brief mục 5: "Một alert không có lý do thì vô dụng với người điều tra".
            raise SchemaError("NO_REASONS")
        return self

    def to_dict(self) -> dict:
        latency = None
        if self.first_event_ms is not None:
            latency = self.detected_at_ms - self.first_event_ms
        return {
            "alert_id": self.alert_id,
            "case_id": self.case_id,
            "alert_type": self.alert_type,
            "exchange": self.exchange,
            "symbol": self.symbol,
            "risk_score": round(self.risk_score, 4),
            "severity": severity_of(self.risk_score),
            "reasons": [r.to_dict() for r in self.reasons],
            "features": self.features,
            "window_start": ms_to_iso(self.window_start_ms),
            "window_end": ms_to_iso(self.window_end_ms),
            "detected_at": ms_to_iso(self.detected_at_ms),
            "event_to_alert_ms": latency,
            "detector_version": self.detector_version,
            "model_version": self.model_version,
            "source_mode": self.source_mode,
            "schema_version": ALERT_VERSION,
        }


# ======================================================================
# DLQ
# ======================================================================
def dlq_record(source: str, reason: str, raw: Any, stage: str = "normalizer") -> dict:
    """Tạo bản ghi cho topic dlq.*. `raw` là nguyên bản dữ liệu bị lỗi để có thể xem lại."""
    return {"source": source, "reason": reason, "stage": stage, "failed_at": now_iso(), "raw": raw}
