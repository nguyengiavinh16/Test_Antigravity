"""
FILE: ingest/collectors/kraken.py
THUỘC PHẦN: Người 2 – Thu thập dữ liệu thời gian thực (Collectors)

NÓ LÀM GÌ:
    Kết nối tới cổng WebSocket thế hệ v2 của sàn Kraken (`wss://ws.kraken.com/v2`),
    đăng ký kênh `trade` và tách từng giao dịch trong mảng `data` thành một phong bì
    `RawEnvelope` riêng lẻ để gửi vào topic `raw.trades.kraken`.

VÌ SAO CẦN:
    Kraken là sàn lâu đời ở châu Âu/Mỹ, nổi tiếng với định dạng riêng (dấu gạch chéo
    `BTC/USD`, đôi khi dùng mã cổ `XBT/USD`, giá trả về kiểu số thay vì chuỗi).
    Thu thập Kraken giúp tăng độ đa dạng dữ liệu (Variety) và so sánh chéo 4 sàn.

ĐẦU VÀO / ĐẦU RA:
    - Đầu vào: `wss://ws.kraken.com/v2`, kênh `trade` (`snapshot: false` để chỉ nhận
      các giao dịch mới phát sinh từ lúc kết nối).
    - Đầu ra : `RawEnvelope` vào topic `raw.trades.kraken`, key = mã cặp của Kraken
      (ví dụ `BTC/USD`).

CÁCH CHẠY:
    python -m ingest.collectors.kraken --stdout --symbols BTC/USD,PEPE/USD --duration-seconds 15
    python -m ingest.collectors.kraken

THUẬT NGỮ & BẪY CẦN NHỚ:
    Bẫy mảng `data`:
        Khác với Binance/Coinbase (mỗi tin nhắn là 1 giao dịch), một khung tin của
        Kraken v2 chứa `"data": [trade_1, trade_2, ...]` khi có một lệnh lớn quét
        qua nhiều mức giá cùng lúc. Collector tách mảng này ra để MỖI giao dịch có
        một phong bì `RawEnvelope` riêng, giúp đếm bản ghi và xử lý thống nhất.
    Trường `side` của Kraken v2:
        Đã là chiều của TAKER (người chủ động khớp lệnh), không bị ngược như Coinbase.
"""

from __future__ import annotations

import json
import os
from typing import Any

from ingest.collectors.base import BaseCollector, run_collector_cli

DEFAULT_KRAKEN_WS_URL = "wss://ws.kraken.com/v2"


class KrakenCollector(BaseCollector):
    """Collector thu thập kênh `trade` từ Kraken WebSocket API v2."""

    source = "kraken"
    channel = "trade"

    def ws_url(self) -> str:
        return os.environ.get("KRAKEN_WS_URL", DEFAULT_KRAKEN_WS_URL)

    def subscribe_messages(self) -> list[dict[str, Any] | str]:
        return [
            {
                "method": "subscribe",
                "params": {
                    "channel": "trade",
                    "symbol": [s.upper() for s in self.symbols],
                    "snapshot": False,
                },
            }
        ]

    def extract_records(self, raw_text: str) -> list[tuple[str, dict[str, Any], int | None]]:
        msg = json.loads(raw_text)
        if not isinstance(msg, dict):
            return []

        if msg.get("method") == "subscribe" and msg.get("success") is False:
            self.log.error("Kraken từ chối đăng ký kênh: %s", msg.get("error") or msg)
            return []

        # Bỏ qua heartbeat, status, phản hồi subscribe.
        if msg.get("channel") != "trade":
            return []
        if msg.get("type") not in ("update", "snapshot"):
            return []

        items = msg.get("data")
        if not isinstance(items, list):
            return []

        # Tách mỗi phần tử trong mảng `data` thành một RawEnvelope độc lập.
        out: list[tuple[str, dict[str, Any], int | None]] = []
        for item in items:
            if not isinstance(item, dict):
                continue
            symbol = str(item.get("symbol", "")).upper()
            if not symbol:
                continue
            raw_tid = item.get("trade_id")
            seq_id = int(raw_tid) if isinstance(raw_tid, int) or (isinstance(raw_tid, str) and raw_tid.isdigit()) else None
            out.append((symbol, item, seq_id))
        return out


if __name__ == "__main__":
    run_collector_cli(
        KrakenCollector,
        description="Thu thập giao dịch thời gian thực từ Kraken v2 vào Kafka (raw.trades.kraken).",
    )
