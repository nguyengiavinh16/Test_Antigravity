"""
FILE: ingest/collectors/coinbase.py
THUỘC PHẦN: Người 2 – Thu thập dữ liệu thời gian thực (Collectors)

NÓ LÀM GÌ:
    Mở kết nối WebSocket tới sàn Coinbase Exchange, gửi phiếu đăng ký kênh `matches`
    (các lệnh vừa khớp nhau) cho danh sách cặp coin trong `config/pairs.yaml`, rồi
    bọc từng giao dịch vào phong bì `RawEnvelope` gửi sang topic `raw.trades.coinbase`.

VÌ SAO CẦN:
    Coinbase là sàn lớn chuẩn Mỹ dùng đồng USD thật (`BTC-USD`, `PEPE-USD`). Đặt
    dữ liệu Coinbase cạnh Binance giúp hệ thống đối chiếu chéo: nếu một đồng coin
    tăng dựng đứng trên một sàn mà trên Coinbase vẫn phẳng lặng thì khả năng cao
    đó là thao túng cục bộ chứ không phải tin tức toàn thị trường.

ĐẦU VÀO / ĐẦU RA:
    - Đầu vào: `wss://ws-feed.exchange.coinbase.com`, kênh `matches`.
    - Đầu ra : `RawEnvelope` gửi tới topic `raw.trades.coinbase`, key = `product_id`
      (ví dụ `BTC-USD`).

CÁCH CHẠY:
    python -m ingest.collectors.coinbase --stdout --symbols BTC-USD,ETH-USD --duration-seconds 15
    python -m ingest.collectors.coinbase

THUẬT NGỮ & BẪY CẦN NHỚ:
    matches / last_match = khi vừa đăng ký xong, Coinbase gửi 1 bản tin `last_match`
                           (lệnh khớp gần nhất) rồi sau đó gửi các bản tin `match`.
                           Cả hai đều là giao dịch thật nên ta giữ cả hai, còn các
                           bản tin `subscriptions` hay `heartbeat` thì bỏ qua.
    Bẫy sequence vs trade_id:
        Coinbase có cả trường `sequence` (tăng mỗi khi sổ lệnh nhúc nhích, kể cả đặt
        rồi hủy lệnh) lẫn `trade_id` (chỉ tăng thêm 1 mỗi khi có giao dịch khớp).
        Ta phải dùng `trade_id` để dò gap, nếu dùng `sequence` sẽ báo gap giả liên tục!
    Bẫy trường `side`:
        Trên Coinbase, `side` là chiều của MAKER (người đặt lệnh chờ), NGƯỢC với taker!
        Collector giữ nguyên dữ liệu gốc; Normalizer sẽ lật chiều lại chuẩn xác.
"""

from __future__ import annotations

import json
import os
from typing import Any

from ingest.collectors.base import BaseCollector, run_collector_cli

DEFAULT_COINBASE_WS_URL = "wss://ws-feed.exchange.coinbase.com"


class CoinbaseCollector(BaseCollector):
    """Collector thu thập kênh `matches` từ Coinbase Exchange WebSocket."""

    source = "coinbase"
    channel = "matches"

    def ws_url(self) -> str:
        return os.environ.get("COINBASE_WS_URL", DEFAULT_COINBASE_WS_URL)

    def subscribe_messages(self) -> list[dict[str, Any] | str]:
        return [
            {
                "type": "subscribe",
                "product_ids": [s.upper() for s in self.symbols],
                "channels": ["matches"],
            }
        ]

    def extract_records(self, raw_text: str) -> list[tuple[str, dict[str, Any], int | None]]:
        msg = json.loads(raw_text)
        if not isinstance(msg, dict):
            return []

        msg_type = msg.get("type")
        if msg_type == "error":
            self.log.error("Coinbase trả về thông báo lỗi: %s", msg.get("message") or msg)
            return []

        # Chỉ giữ sự kiện khớp lệnh thật (`match` hoặc `last_match`).
        if msg_type not in ("match", "last_match"):
            return []

        product_id = str(msg.get("product_id", "")).upper()
        if not product_id:
            return []

        # BẪY: Dùng `trade_id` (liên tiếp theo từng lệnh khớp) thay vì `sequence` của sổ lệnh L3.
        raw_tid = msg.get("trade_id")
        seq_id = int(raw_tid) if raw_tid is not None else None
        return [(product_id, msg, seq_id)]


if __name__ == "__main__":
    run_collector_cli(
        CoinbaseCollector,
        description="Thu thập giao dịch thời gian thực từ Coinbase Exchange vào Kafka (raw.trades.coinbase).",
    )
