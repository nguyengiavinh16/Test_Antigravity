"""
FILE: ingest/collectors/okx.py
THUỘC PHẦN: Người 2 – Thu thập dữ liệu thời gian thực (Collectors)

NÓ LÀM GÌ:
    Mở kết nối WebSocket tới cổng công khai v5 của sàn OKX, đăng ký kênh `trades`
    cho từng cặp coin (ví dụ `PEPE-USDT`, `BTC-USDT`), tự động gửi chữ `"ping"` mỗi
    20 giây để giữ đường truyền sống, và đẩy từng giao dịch vào `raw.trades.okx`.

VÌ SAO CẦN:
    OKX niêm yết rất nhiều đồng meme/coin vốn hóa nhỏ cùng tệp với Binance (`FLOKI`,
    `TURBO`, `MEME`, `NEIRO`, `BOME`...). Có thêm OKX giúp so sánh trực tiếp những
    đồng coin nhỏ vốn không có mặt trên Coinbase hay Kraken.

ĐẦU VÀO / ĐẦU RA:
    - Đầu vào: `wss://ws.okx.com:8443/ws/v5/public`, kênh `trades`.
    - Đầu ra : `RawEnvelope` gửi tới topic `raw.trades.okx`, key = `instId` (`PEPE-USDT`).

CÁCH CHẠY:
    python -m ingest.collectors.okx --stdout --symbols BTC-USDT,PEPE-USDT --duration-seconds 15
    python -m ingest.collectors.okx

THUẬT NGỮ & BẪY CẦN NHỚ:
    Bẫy nhịp tim (ping/pong) của OKX:
        Nếu trong 30 giây không có tin nhắn qua lại, máy chủ OKX sẽ thẳng tay cắt kết nối.
        Đặc biệt, OKX yêu cầu gửi một khung văn bản chứa đúng 4 chữ cái `"ping"` và sẽ
        trả lời lại bằng chữ `"pong"` (chứ không phải JSON!). Nhờ thiết lập
        `app_ping_interval_s = 20.0`, `BaseCollector` tự gửi `"ping"` đều đặn, còn hàm
        `extract_records` ở đây nhớ bỏ qua chuỗi `"pong"` để không báo lỗi đọc JSON.
    Trường `side` của OKX:
        Là chiều của TAKER (bên chủ động khớp lệnh).
"""

from __future__ import annotations

import json
import os
from typing import Any

from ingest.collectors.base import BaseCollector, run_collector_cli

DEFAULT_OKX_WS_URL = "wss://ws.okx.com:8443/ws/v5/public"


class OkxCollector(BaseCollector):
    """Collector thu thập kênh `trades` từ OKX v5 Public WebSocket."""

    source = "okx"
    channel = "trades"
    # BẪY OKX: Phải gửi khung chữ "ping" mỗi <30s để không bị sàn ngắt kết nối.
    app_ping_interval_s = 20.0
    app_ping_payload = "ping"

    def ws_url(self) -> str:
        return os.environ.get("OKX_WS_URL", DEFAULT_OKX_WS_URL)

    def subscribe_messages(self) -> list[dict[str, Any] | str]:
        return [
            {
                "op": "subscribe",
                "args": [{"channel": "trades", "instId": s.upper()} for s in self.symbols],
            }
        ]

    def extract_records(self, raw_text: str) -> list[tuple[str, dict[str, Any], int | None]]:
        stripped = raw_text.strip()
        # OKX phản hồi nhịp tim bằng chuỗi trần "pong" thay vì JSON.
        if stripped == "pong":
            return []

        msg = json.loads(stripped)
        if not isinstance(msg, dict):
            return []

        if msg.get("event") == "error":
            self.log.error("OKX trả về lỗi đăng ký: code=%s msg=%s", msg.get("code"), msg.get("msg"))
            return []

        arg = msg.get("arg")
        if not isinstance(arg, dict) or arg.get("channel") != "trades":
            return []

        items = msg.get("data")
        if not isinstance(items, list):
            return []

        out: list[tuple[str, dict[str, Any], int | None]] = []
        for item in items:
            if not isinstance(item, dict):
                continue
            inst_id = str(item.get("instId") or arg.get("instId") or "").upper()
            if not inst_id:
                continue
            raw_tid = item.get("tradeId")
            seq_id = int(raw_tid) if isinstance(raw_tid, int) or (isinstance(raw_tid, str) and raw_tid.isdigit()) else None
            out.append((inst_id, item, seq_id))
        return out


if __name__ == "__main__":
    run_collector_cli(
        OkxCollector,
        description="Thu thập giao dịch thời gian thực từ OKX v5 vào Kafka (raw.trades.okx).",
    )
