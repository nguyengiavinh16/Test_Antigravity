"""
FILE: streaming/__init__.py
THUỘC PHẦN: Người 2 & Người 3 – Xử lý luồng thời gian thực (Streaming)

NÓ LÀM GÌ:
    Biến thư mục `streaming/` thành một gói (package) của Python, chứa hai chặng
    xử lý nối tiếp nhau trên đường ống nóng (Hot Path):
      1. `streaming/normalizer/` (Người 2): đọc dữ liệu thô lộn xộn từ 4 sàn + ETH,
         dịch sang ngôn ngữ chuẩn `CanonicalTrade`, lọc trùng lặp, gắn mốc thời gian
         (event-time / watermark) và đẩy bản ghi hỏng sang thùng thư lỗi `dlq.*`.
      2. `streaming/detector/`   (Người 3): đọc `canonical.trades`, gom cửa sổ 1m/5m,
         tính các đặc trưng (volume z-score, % đổi giá, tỷ lệ mua taker) và phát cảnh báo.

VÌ SAO CẦN:
    Mỗi chặng đều có 2 cách chạy dùng CHUNG một bộ não logic thuần Python:
      - `local_runner.py`: chạy trực tiếp bằng Python + Kafka trên laptop (nhẹ RAM).
      - `flink_job.py`   : chạy phân tán chịu lỗi trên cụm Apache Flink (Docker / K8s).

ĐẦU VÀO / ĐẦU RA:
    - Đầu vào: Kafka các topic `raw.trades.*`, `raw.eth.transfers`.
    - Đầu ra : Kafka các topic `canonical.trades`, `dlq.trades`, `features.symbol_1m`, `alerts`.

CÁCH CHẠY:
    python -m streaming.normalizer.local_runner
    python -m streaming.detector.local_runner

THUẬT NGỮ:
    Hot Path  = luồng xử lý tức thời tính bằng mili-giây tới vài giây.
    Stateful  = chương trình có "trí nhớ" (nhớ những ID vừa gặp, nhớ tổng volume trong phút).
"""
