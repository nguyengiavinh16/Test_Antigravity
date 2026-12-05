"""
FILE: ingest/__init__.py
THUỘC PHẦN: Người 2 – Thu thập dữ liệu & Phát lại (Ingestion)

NÓ LÀM GÌ:
    Đánh dấu thư mục `ingest/` là một gói (package) của Python. Bên trong gói này
    chứa toàn bộ "cửa ngõ đầu vào" đưa dữ liệu chảy vào hệ thống CryptoGuard:
      - `ingest/collectors/`   : các đầu thu WebSocket nghe trực tiếp 4 sàn CEX
                                 (Binance, Coinbase, Kraken, OKX) và mạng Ethereum.
      - `ingest/replay/`       : bộ công cụ tải lịch sử Binance Vision, phát lại
                                 (replay) vào Kafka theo tốc độ tuỳ chỉnh và tạo
                                 kịch bản bơm giá giả lập (synthetic pump).
      - `ingest/kafka_connect/`: cấu hình Kafka Connect S3 Sink và chương trình
                                 Python thay thế để lưu dữ liệu thô xuống tầng Bronze.

VÌ SAO CẦN:
    Tách riêng tầng thu thập ra khỏi tầng xử lý giúp hệ thống chịu lỗi tốt: nếu
    phần tính toán phía sau (Normalizer/Detector) đang bảo trì, các collector vẫn
    âm thầm gom dữ liệu thô cất vào Kafka mà không rơi mất giao dịch nào.

ĐẦU VÀO / ĐẦU RA:
    - Đầu vào: WebSocket công khai của các sàn / node ETH, hoặc file CSV lịch sử.
    - Đầu ra : Kafka các topic `raw.trades.*`, `raw.eth.transfers`, và kho MinIO Bronze.

CÁCH CHẠY:
    Chạy từng mô-đun con từ thư mục gốc repo, ví dụ:
        python -m ingest.collectors.binance --stdout --duration-seconds 10

THUẬT NGỮ:
    Ingestion = quá trình hút dữ liệu từ thế giới bên ngoài đưa vào hệ thống.
    Bronze    = tầng lưu trữ dữ liệu thô nguyên bản (chưa chỉnh sửa).
"""
