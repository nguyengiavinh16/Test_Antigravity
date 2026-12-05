"""
FILE: streaming/detector/spoofing.py
THUỘC PHẦN: Người 3 – Phát hiện bất thường thời gian thực (Nâng cao – Spoofing / Layering)

NÓ LÀM GÌ:
    Phân tích chuỗi snapshot sổ lệnh (order book depth từ `raw.depth.binance`) để
    phát hiện hành vi **Spoofing**: đặt một "tường lệnh" mua hoặc bán có giá trị USD
    rất lớn (ví dụ >= 50,000 USD) cách xa mức giá trung tâm không quá xa, rồi đột ngột
    rút/hủy sạch trong vòng vài giây mà không có giao dịch khớp tương ứng.

VÌ SAO CẦN:
    Project brief mục 1.2 & 2 (Nâng cao): phát hiện spoofing/layering từ dữ liệu depth.

ĐẦU VÀO / ĐẦU RA:
    - Đầu vào: chuỗi snapshot order book `{symbol, exchange, ts_ms, bids, asks, recent_traded_usd}`.
    - Đầu ra : `Alert(alert_type="SPOOFING_SUSPECTED", ...)`.

CÁCH CHẠY:
    Được gọi trong pipeline kiểm tra depth hoặc test qua `pytest streaming/tests/`.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from common.schemas import Alert, Reason
from common.timeutils import now_ms


@dataclass
class _TrackedWall:
    side: str  # "bid" | "ask"
    price: float
    peak_usd: float
    appeared_ms: int
    last_seen_ms: int


class SpoofingDetector:
    """Bộ phát hiện tường lệnh ảo biến mất nhanh trên order book."""

    def __init__(
        self,
        wall_usd_threshold: float = 50_000.0,
        max_lifetime_ms: int = 10_000,
        min_cancel_ratio: float = 0.8,
    ) -> None:
        self.wall_usd_threshold = float(wall_usd_threshold)
        self.max_lifetime_ms = int(max_lifetime_ms)
        self.min_cancel_ratio = float(min_cancel_ratio)
        # (exchange, symbol, side, price) -> _TrackedWall
        self._active_walls: dict[tuple[str, str, str, float], _TrackedWall] = {}

    def process_depth_snapshot(
        self,
        exchange: str,
        symbol: str,
        ts_ms: int,
        bids: list[tuple[float, float] | list[Any]],
        asks: list[tuple[float, float] | list[Any]],
        recent_traded_usd: float = 0.0,
        source_mode: str = "live",
    ) -> list[Alert]:
        """Nhận 1 snapshot depth mới nhất và trả về các cảnh báo `SPOOFING_SUSPECTED` (nếu có)."""
        ex = exchange.strip().lower()
        sym = symbol.strip().upper()
        alerts: list[Alert] = []

        current_levels: dict[tuple[str, float], float] = {}
        for side_name, raw_levels in (("bid", bids), ("ask", asks)):
            for lvl in raw_levels:
                px = float(lvl[0])
                qty = float(lvl[1])
                usd = px * qty
                if px > 0 and usd > 0:
                    current_levels[(side_name, px)] = usd

        # 1. Ghi nhận hoặc cập nhật các tường lệnh lớn đang hiện diện.
        for (side_name, px), usd in current_levels.items():
            key = (ex, sym, side_name, px)
            if usd >= self.wall_usd_threshold:
                existing = self._active_walls.get(key)
                if existing is None:
                    self._active_walls[key] = _TrackedWall(
                        side=side_name,
                        price=px,
                        peak_usd=usd,
                        appeared_ms=ts_ms,
                        last_seen_ms=ts_ms,
                    )
                else:
                    existing.peak_usd = max(existing.peak_usd, usd)
                    existing.last_seen_ms = ts_ms

        # 2. Kiểm tra các tường lệnh đã biến mất hoặc sụt giảm > 80% khối lượng.
        to_remove: list[tuple[str, str, str, float]] = []
        for key, wall in self._active_walls.items():
            if key[0] != ex or key[1] != sym:
                continue
            cur_usd = current_levels.get((wall.side, wall.price), 0.0)
            drop_ratio = 1.0 - (cur_usd / max(wall.peak_usd, 1.0))
            if drop_ratio >= self.min_cancel_ratio:
                lifetime_ms = ts_ms - wall.appeared_ms
                to_remove.append(key)
                # Nếu tường biến mất trong thời gian ngắn mà khối lượng khớp thật thấp hơn nhiều -> Spoofing!
                if 0 < lifetime_ms <= self.max_lifetime_ms and recent_traded_usd < (wall.peak_usd * 0.25):
                    risk = min(0.95, 0.62 + 0.25 * min(1.0, wall.peak_usd / (self.wall_usd_threshold * 4.0)))
                    det_ms = ts_ms if source_mode == "replay" else now_ms()
                    alerts.append(
                        Alert(
                            alert_type="SPOOFING_SUSPECTED",
                            exchange=ex,
                            symbol=sym,
                            risk_score=round(risk, 4),
                            reasons=[
                                Reason(
                                    code="LARGE_ORDER_WALL_CANCELLED",
                                    value=round(wall.peak_usd, 2),
                                    threshold=round(self.wall_usd_threshold, 2),
                                    text=(
                                        f"Tường lệnh {wall.side.upper()} trị giá ${wall.peak_usd:,.0f} tại giá "
                                        f"{wall.price} biến mất sau {lifetime_ms}ms (chỉ khớp ${recent_traded_usd:,.0f})"
                                    ),
                                )
                            ],
                            window_start_ms=wall.appeared_ms,
                            window_end_ms=ts_ms,
                            features={
                                "side": wall.side,
                                "wall_price": wall.price,
                                "peak_usd": round(wall.peak_usd, 2),
                                "lifetime_ms": lifetime_ms,
                                "recent_traded_usd": round(recent_traded_usd, 2),
                            },
                            detector_version="spoof-1.0",
                            model_version=None,
                            source_mode=source_mode,
                            detected_at_ms=det_ms,
                            first_event_ms=wall.appeared_ms,
                        )
                    )
            elif (ts_ms - wall.appeared_ms) > self.max_lifetime_ms * 3:
                # Lệnh tồn tại lâu thực sự: không còn coi là spoofing chớp nhoáng.
                to_remove.append(key)

        for key in to_remove:
            self._active_walls.pop(key, None)

        return alerts
