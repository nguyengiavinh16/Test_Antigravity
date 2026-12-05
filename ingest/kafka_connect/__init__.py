"""
FILE: ingest/kafka_connect/__init__.py
THUỘC PHẦN: Người 2 – Sao lưu luồng nóng xuống kho Bronze (Kafka -> MinIO)

NÓ LÀM GÌ:
    Chứa cấu hình Kafka Connect S3 Sink chuẩn công nghiệp (`s3_sink.json`) và một
    chương trình Python gọn nhẹ thay thế (`bronze_sink.py`) để tự động gom các bản tin
    đang chảy trên Kafka (`raw.trades.*` và `canonical.trades`) cất xuống kho MinIO
    tầng Bronze dưới dạng từng file `.jsonl` chia ngăn theo ngày và giờ.

VÌ SAO CẦN:
    Kafka chỉ giữ dữ liệu tạm thời vài ngày (retention 7 ngày) như băng chuyền nhà máy.
    Muốn 1 tháng sau vẫn mở lại được toàn bộ dữ liệu để huấn luyện mô hình ML (Người 5)
    hoặc chạy Spark ETL (Người 4), ta phải có người đứng cuối băng chuyền đóng thùng
    cất vào nhà kho lâu dài (MinIO Bronze).

ĐẦU VÀO / ĐẦU RA:
    - Đầu vào: Kafka các topic `raw.trades.*`, `canonical.trades`.
    - Đầu ra : các file JSON Lines trên MinIO bucket `bronze` tại đường dẫn
               `s3://bronze/kafka/{topic}/date=YYYY-MM-DD/hour=HH/{ts}-{partition}.jsonl`.

CÁCH CHẠY:
    python -m ingest.kafka_connect.bronze_sink

THUẬT NGỮ:
    Sink   = đầu xả dữ liệu từ Kafka sang một hệ thống lưu trữ bên ngoài.
    JSONL  = JSON Lines, định dạng mỗi dòng là một đối tượng JSON độc lập, rất dễ đọc bằng Spark.
"""
