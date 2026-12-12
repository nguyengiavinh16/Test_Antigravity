"""
FILE: common/metrics.py
THUỘC PHẦN: Thư viện dùng chung (giám sát, liên quan Người 1)

NÓ LÀM GÌ:
    Mở một "cửa sổ nhỏ" (cổng HTTP, mặc định 9100) để Prometheus ghé vào đọc
    các con số đo đạc của chương trình: đã nhận bao nhiêu message, đã kết nối
    lại mấy lần, độ trễ bao nhiêu...

    Prometheus giống người đi ghi số điện: cứ 15 giây lại tới đọc đồng hồ của
    từng chương trình một lần. Grafana sau đó vẽ các con số đó thành biểu đồ.

VÌ SAO CẦN:
    Output O8 (dashboard hệ thống) và O7 (data quality) cần những con số này.
    Nếu collector chết hoặc bị sàn chặn, biểu đồ msg/s sẽ rơi về 0 và ta biết
    ngay.

CÁCH DÙNG:
    from common.metrics import start_metrics_server, Counter
    MSG = Counter("cg_messages_total", "Số message", ["source"])
    start_metrics_server()
    MSG.labels(source="binance").inc()

THUẬT NGỮ:
    Counter   = bộ đếm chỉ tăng (tổng số message).
    Gauge     = đồng hồ lên xuống được (số kết nối đang mở).
    Histogram = đếm theo khoảng (bao nhiêu message có độ trễ < 100ms, < 1s...).
"""

from __future__ import annotations

import logging

from prometheus_client import Counter, Gauge, Histogram, start_http_server

from common.config import settings

__all__ = ["Counter", "Gauge", "Histogram", "start_metrics_server"]

log = logging.getLogger(__name__)
_started = False


def start_metrics_server(port: int | None = None) -> None:
    """Mở cổng metric. Gọi nhiều lần cũng chỉ mở một lần."""
    global _started
    if _started:
        return
    p = port or settings.metrics_port
    try:
        start_http_server(p)
        _started = True
        log.info("Metric Prometheus tại http://0.0.0.0:%d/metrics", p)
    except OSError as exc:
        # Cổng đã bị chiếm (thường do chạy 2 chương trình trên cùng máy).
        log.warning("Không mở được cổng metric %d: %s. Đặt METRICS_PORT khác.", p, exc)
