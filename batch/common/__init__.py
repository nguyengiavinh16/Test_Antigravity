"""
FILE: batch/common/__init__.py
THUỘC PHẦN: Người 4 – Batch, Lakehouse & Graph

NÓ LÀM GÌ:
    Gom các công cụ dùng chung nội bộ của mảng Batch vào một chỗ:
      - `s3.py`: Kết nối MinIO (kho Bronze), tạo đường dẫn chuẩn theo hợp đồng dữ
        liệu, hỗ trợ song song chế độ lưu ổ cứng (`--local-dir`) khi chạy thử P0.
      - `spark_session.py`: Khởi tạo `SparkSession` đã gắn sẵn cấu hình Iceberg
        JDBC catalog `lake`, MinIO S3FileIO và Hadoop S3A.

VÌ SAO CẦN:
    Nếu 12 job Spark và 6 script tải dữ liệu mỗi file tự viết lại 30 dòng cấu hình
    S3/Iceberg, chỉ cần đổi một thông số là phải sửa 18 nơi và rất dễ sót. Gom vào
    `batch.common` giúp mọi job dùng chung đúng một chuẩn kết nối.

ĐẦU VÀO / ĐẦU RA:
    - Đầu vào: `common.config.settings` (đọc từ biến môi trường / `.env`).
    - Đầu ra: Client S3 (`BronzeStore`) và phiên làm việc Spark (`SparkSession`).

CÁCH CHẠY:
    Được import bởi các module trong `batch.ingest` và `batch.spark.jobs`.

THUẬT NGỮ:
    - S3 / MinIO: chuẩn lưu trữ đối tượng (object storage) giống ổ đĩa đám mây;
      MinIO là phần mềm giả lập AWS S3 ngay trên máy cá nhân hoặc cụm Kubernetes.
    - JDBC Catalog: sổ mục lục lưu trong PostgreSQL ghi nhớ "bảng `lake.silver.trades`
      hiện đang gồm những file Parquet nào trên MinIO".
"""
