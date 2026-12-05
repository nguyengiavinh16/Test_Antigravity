"""
FILE: batch/__init__.py
THUỘC PHẦN: Người 4 – Batch, Lakehouse & Graph

NÓ LÀM GÌ:
    Đánh dấu thư mục `batch/` là một package Python chứa toàn bộ "dây chuyền xử lý
    nguội" (Cold Path) của CryptoGuard:
      1. `batch.ingest`: Tải dữ liệu lịch sử (Binance Vision, Ethereum trên AWS,
         danh sách trừng phạt OFAC, darklist, các vụ pump-and-dump, tin GDELT)
         lưu nguyên bản vào tầng Bronze trên MinIO.
      2. `batch.spark.jobs`: Các công việc PySpark biến dữ liệu thô (Bronze) thành
         bảng sạch (Silver) và bảng chỉ số/đồ thị sẵn sàng phân tích (Gold) trên
         định dạng bảng Apache Iceberg.
      3. `batch.graph`: Thuật toán truy vết dòng tiền bẩn (taint propagation) trên
         mạng lưới ví blockchain.
      4. `batch.airflow.dags`: Lịch chạy tự động hằng ngày / mỗi 15 phút trên Airflow.

VÌ SAO CẦN:
    Luồng thời gian thực (Hot Path của Người 2 & 3) cần biết "mức giao dịch bình
    thường của coin này vào 7 giờ sáng thứ Hai là bao nhiêu?" (baseline) và "ví
    này có dây mơ rễ má với tội phạm rửa tiền không?" (wallet_risk). Không thể
    tính lại hàng trăm GB lịch sử trên từng giây được — package `batch` đảm nhận
    phần tính toán nặng nề đó theo lô rồi đẩy kết quả gọn nhẹ sang Redis/MongoDB.

ĐẦU VÀO / ĐẦU RA:
    - Đầu vào: Nguồn công khai trên Internet/AWS S3 và cấu hình từ `common.config`.
    - Đầu ra: File gốc trên MinIO (`bronze`), các bảng Iceberg (`lake.ref.*`,
      `lake.silver.*`, `lake.gold.*`), khóa tra cứu trên Redis và báo cáo chất
      lượng dữ liệu trên MongoDB.

CÁCH CHẠY:
    Chạy từng module từ thư mục gốc của repo, ví dụ:
        python -m batch.ingest.ofac --date 2026-10-01 --local-dir ./tmp_bronze
        python -m batch.spark.jobs.ref_tables

THUẬT NGỮ:
    - Bronze / Silver / Gold: ba tầng của nhà kho dữ liệu (Lakehouse) — Đồng (thô
      nguyên trạng), Bạc (đã rửa sạch và chuẩn hóa), Vàng (đã chế biến thành món ăn).
    - Iceberg: công nghệ quản lý bảng trên kho file S3/MinIO có hỗ trợ giao dịch
      an toàn (ACID), phân vùng theo ngày (partition) và du hành thời gian (time travel).
"""

__version__ = "1.0.0"
