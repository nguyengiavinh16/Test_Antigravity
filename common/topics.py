"""
FILE: common/topics.py
THUỘC PHẦN: Thư viện dùng chung (cả nhóm)

NÓ LÀM GÌ:
    Ghi tên tất cả các Kafka topic vào một chỗ.

    Kafka giống một bưu điện có nhiều "hòm thư" (topic). Collector bỏ thư vào
    hòm "raw.trades.binance", Normalizer mở hòm đó lấy thư ra, sửa lại rồi bỏ
    vào hòm "canonical.trades". Nếu một người viết sai tên hòm thì thư sẽ nằm
    ở hòm khác và không ai nhận được. Vì vậy mọi người phải dùng tên từ file này.

VÌ SAO CẦN:
    Tránh lỗi gõ sai tên topic, thứ lỗi rất khó phát hiện vì Kafka có thể tự tạo
    topic mới mà không báo gì.

CÁCH DÙNG:
    from common import topics
    producer.produce(topics.raw_trades("binance"), ...)

LIÊN QUAN:
    docs/data_contracts.md mục 1. Hai nơi phải luôn khớp nhau.
"""

from __future__ import annotations

EXCHANGES = ("binance", "coinbase", "kraken", "okx")

RAW_TRADES_PREFIX = "raw.trades."
RAW_DEPTH_BINANCE = "raw.depth.binance"
RAW_ETH_TRANSFERS = "raw.eth.transfers"

CANONICAL_TRADES = "canonical.trades"
CANONICAL_ETH_TRANSFERS = "canonical.eth.transfers"

FEATURES_SYMBOL_1M = "features.symbol_1m"
ALERTS = "alerts"

DLQ_TRADES = "dlq.trades"
DLQ_ETH = "dlq.eth"
LATE_TRADES = "late.trades"


def raw_trades(exchange: str) -> str:
    """Tên topic dữ liệu thô của một sàn, ví dụ raw_trades('okx') -> 'raw.trades.okx'."""
    if exchange not in EXCHANGES:
        raise ValueError(f"Sàn không được hỗ trợ: {exchange}. Chỉ có {EXCHANGES}")
    return RAW_TRADES_PREFIX + exchange


ALL_RAW_TRADES = tuple(raw_trades(e) for e in EXCHANGES)

# Cấu hình khi tạo topic: (số partition, số ngày giữ dữ liệu).
# Được dùng bởi scripts/create_topics.py (local) và infra/k8s/kafka/topics.yaml (K8s).
TOPIC_SPECS: dict[str, tuple[int, int]] = {
    **{t: (6, 7) for t in ALL_RAW_TRADES},
    RAW_DEPTH_BINANCE: (6, 3),
    RAW_ETH_TRANSFERS: (3, 7),
    CANONICAL_TRADES: (6, 7),
    CANONICAL_ETH_TRANSFERS: (3, 7),
    FEATURES_SYMBOL_1M: (3, 7),
    ALERTS: (3, 30),
    DLQ_TRADES: (3, 14),
    DLQ_ETH: (3, 14),
    LATE_TRADES: (3, 7),
}
