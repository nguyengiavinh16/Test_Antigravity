"""
FILE: ingest/collectors/binance_depth.py
THUỘC PHẦN: Người 2 – Thu thập dữ liệu real-time (Nâng cao – Order Book Depth)

NÓ LÀM GÌ:
    Kết nối Binance WebSocket kênh `@depth20@1000ms` (20 mức giá bid/ask tốt nhất
    mỗi giây) cho danh sách cặp theo dõi và đẩy nguyên bản tin vào Kafka topic
    `raw.depth.binance` để phục vụ bộ phát hiện Spoofing / Layering.

VÌ SAO CẦN:
    Giao dịch khớp lệnh (`@trade`) chỉ cho biết lệnh đã khớp, không thấy các "tường
    lệnh" khổng lồ được đặt vào sổ lệnh rồi hủy trước khi khớp (Spoofing).

ĐẦU VÀO / ĐẦU RA:
    - Đầu vào: Binance WebSocket `@depth20@1000ms`.
    - Đầu ra : Kafka topic `raw.depth.binance` (key = symbol gốc).

CÁCH CHẠY:
    python -m ingest.collectors.binance_depth
"""

from __future__ import annotations

import json
from typing import Any

from common import topics
from common.config import settings
from common.symbols import SymbolMap
from ingest.collectors.base import BaseCollector, run_collector_cli


class BinanceDepthCollector(BaseCollector):
    """Collector thu thập order-book snapshot 20 mức giá mỗi giây từ Binance."""

    source = "binance"
    channel = "depth"
    topic = topics.RAW_DEPTH_BINANCE

    def __init__(self, symbol_map: SymbolMap | None = None, ws_url: str | None = None) -> None:
        self._symbol_map = symbol_map or SymbolMap.load()
        self._ws_base = (ws_url or settings.binance_ws_url).rstrip("/")
        self._natives = self._symbol_map.natives_for("binance")
        super().__init__()

    def ws_url(self) -> str:
        streams = "/".join(f"{sym.lower()}@depth20@1000ms" for sym in self._natives)
        return f"{self._ws_base}?streams={streams}"

    def extract_records(self, raw_text: str) -> list[tuple[str, Any, int | None]]:
        msg = json.loads(raw_text)
        stream_name = str(msg.get("stream") or "")
        payload = msg.get("data") if "data" in msg else msg
        if not isinstance(payload, dict):
            return []
        if "bids" not in payload and "b" not in payload:
            return []
        native_sym = stream_name.split("@", 1)[0].upper() if "@" in stream_name else str(payload.get("s") or "")
        if not native_sym:
            return []
        payload_with_sym = {"s": native_sym, **payload}
        seq = payload.get("lastUpdateId") or payload.get("u")
        seq_int = int(seq) if seq is not None else None
        return [(native_sym, payload_with_sym, seq_int)]


def main(argv: list[str] | None = None) -> int:
    return run_collector_cli(BinanceDepthCollector, argv=argv)


if __name__ == "__main__":
    raise SystemExit(main())
