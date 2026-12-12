"""
FILE: ingest/collectors/binance.py
THUỘC PHẦN: Người 2 – Thu thập dữ liệu thời gian thực (Collectors)

NÓ LÀM GÌ:
    Hãy tưởng tượng sàn Binance là một cái loa phát thanh khổng lồ liên tục đọc to
    từng khớp lệnh vừa diễn ra trên sàn ("vừa có người mua 5 triệu PEPE giá 0.00002011").
    File này là chiếc đài radio chuyên bắt sóng Binance: nó ghép tất cả các cặp coin
    cần nghe vào chung một đường truyền (combined stream), nhận từng bản tin, giữ
    nguyên nội dung gốc trong phong bì `RawEnvelope` và gửi vào topic `raw.trades.binance`.

VÌ SAO CẦN:
    Binance là sàn có thanh khoản lớn nhất thế giới và là nguồn dữ liệu chính ở MVP
    để phát hiện các đợt bơm xả (pump-and-dump) ngay trong vài giây đầu tiên.

ĐẦU VÀO / ĐẦU RA:
    - Đầu vào: WebSocket công khai của Binance (mặc định từ `settings.binance_ws_url`,
      ví dụ `wss://stream.binance.com:9443/stream?streams=btcusdt@trade/pepeusdt@trade`).
    - Đầu ra : các phong bì `RawEnvelope` gửi tới topic `raw.trades.binance` với
      message key là tên cặp gốc viết hoa (`PEPEUSDT`).

CÁCH CHẠY:
    # Chạy thử 15 giây in ra màn hình (không cần bật Kafka):
    python -m ingest.collectors.binance --stdout --symbols BTCUSDT,PEPEUSDT --duration-seconds 15

    # Chạy bài spike P0 trong 1 giờ ghi vào Kafka:
    python -m ingest.collectors.binance --duration-seconds 3600

THUẬT NGỮ & BẪY CẦN NHỚ:
    Combined stream = gộp nhiều kênh `symbol@trade` vào chung một kết nối WebSocket.
    Bẫy chữ thường  = trên đường dẫn URL của Binance, tên kênh BẮT BUỘC viết chữ thường
                      (`pepeusdt@trade`), nếu viết hoa sàn sẽ im lặng không gửi dữ liệu!
    Bẫy IP Mỹ       = nếu máy chủ đặt ở Mỹ bị chặn, chỉ cần đổi biến môi trường
                      `BINANCE_WS_URL=wss://data-stream.binance.vision/stream`.
    Bẫy trường `m`  = trong payload gốc, `m=true` nghĩa là người mua là maker (tức bên
                      chủ động khớp là người BÁN). Collector giữ nguyên không sửa; việc
                      đổi sang `taker_side="sell"` được xử lý tập trung ở Normalizer.
"""

from __future__ import annotations

import json
from typing import Any

from common.config import settings
from ingest.collectors.base import BaseCollector, run_collector_cli


class BinanceCollector(BaseCollector):
    """Collector thu thập luồng khớp lệnh (`@trade`) từ Binance Spot WebSocket."""

    source = "binance"
    channel = "trade"

    def ws_url(self) -> str:
        # BẪY BINANCE: Tên stream trên URL bắt buộc phải viết chữ thường hoàn toàn!
        streams = "/".join(f"{sym.lower()}@trade" for sym in self.symbols)
        base = settings.binance_ws_url.rstrip("/")
        sep = "&" if "?" in base else "?"
        return f"{base}{sep}streams={streams}"

    def extract_records(self, raw_text: str) -> list[tuple[str, dict[str, Any], int | None]]:
        msg = json.loads(raw_text)
        if not isinstance(msg, dict):
            return []

        # Combined stream bọc bản tin trong `{"stream": "pepeusdt@trade", "data": {...}}`.
        # Nếu ai cấu hình URL đơn lẻ `/ws/pepeusdt@trade` thì bản tin nằm ngay ở cấp ngoài.
        payload = msg.get("data") if isinstance(msg.get("data"), dict) else msg

        # Bỏ qua các bản tin không phải sự kiện khớp lệnh `trade` (ví dụ phản hồi đăng ký).
        if payload.get("e") != "trade":
            return []

        symbol = str(payload.get("s", "")).upper()
        if not symbol:
            return []

        raw_tid = payload.get("t")
        seq_id = int(raw_tid) if raw_tid is not None else None
        return [(symbol, payload, seq_id)]


if __name__ == "__main__":
    run_collector_cli(
        BinanceCollector,
        description="Thu thập giao dịch thời gian thực từ Binance WebSocket vào Kafka (raw.trades.binance).",
    )
