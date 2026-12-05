"""
FILE: ingest/collectors/__init__.py
THUỘC PHẦN: Người 2 – Thu thập dữ liệu thời gian thực (Collectors)

NÓ LÀM GÌ:
    Gom tất cả các bộ thu thập WebSocket (`BaseCollector` và 5 collector cụ thể:
    Binance, Coinbase, Kraken, OKX, Ethereum) vào chung một gói Python để dễ
    import khi chạy chương trình hoặc viết unit test.

VÌ SAO CẦN:
    Cho phép gọi `python -m ingest.collectors.<tên_sàn>` thống nhất từ gốc repo
    và dùng lại khung sườn kết nối/metric chung ở `base.py`.

ĐẦU VÀO / ĐẦU RA:
    - Đầu vào: dòng sự kiện JSON trực tiếp từ WebSocket của sàn/blockchain.
    - Đầu ra : các bản ghi `RawEnvelope` gửi vào Kafka (`raw.*`) hoặc in ra màn hình.

CÁCH CHẠY:
    python -m ingest.collectors.binance --stdout
    python -m ingest.collectors.coinbase --stdout
    python -m ingest.collectors.kraken --stdout
    python -m ingest.collectors.okx --stdout
    python -m ingest.collectors.eth --stdout

THUẬT NGỮ:
    Collector   = chương trình chuyên đứng trực ở cửa sàn để ghi nhận giao dịch mới.
    RawEnvelope = "phong bì" bọc nguyên bản tin gốc kèm dấu thời gian nhận được.
"""

from ingest.collectors.base import BaseCollector

__all__ = ["BaseCollector"]
