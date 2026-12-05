"""
FILE: batch/ingest/__init__.py
THUỘC PHẦN: Người 4 – Batch, Lakehouse & Graph

NÓ LÀM GÌ:
    Chứa các công cụ Python thuần (không cần Spark) chuyên đi tải dữ liệu lịch sử
    từ 6 nguồn bên ngoài về cất nguyên bản vào tầng Bronze trên MinIO (hoặc thư
    mục ổ cứng khi truyền `--local-dir`):
      - `binance_vision.py`: Lịch sử khớp lệnh (`trades`) và nến 1 phút (`klines_1m`)
        từ `data.binance.vision`, kèm kiểm tra mã băm SHA-256 (`.CHECKSUM`).
      - `aws_eth.py`: Lịch sử chuyển token ERC-20 (`token_transfers`) từ kho S3
        công khai của AWS (`us-east-2`, không cần tài khoản AWS).
      - `ofac.py`: Danh sách ví bị Bộ Tài chính Mỹ trừng phạt (`SDN_ADVANCED.XML`).
      - `darklist.py`: Danh sách ví lừa đảo/phishing từ cộng đồng MyEtherWallet.
      - `pump_dataset.py`: Các vụ tổ chức bơm thổi giá (pump-and-dump) trên Telegram.
      - `gdelt.py`: Tin tức báo chí toàn cầu cập nhật mỗi 15 phút (GDELT 2.0).

VÌ SAO CẦN:
    Tách bước "tải file thô về kho Bronze" bằng Python nhẹ thay vì bắt Spark tải
    trực tiếp qua HTTP giúp:
      1. Không ngốn RAM của cụm Spark trong lúc chờ mạng tải file.
      2. Kiểm tra được chữ ký SHA-256/MD5 và lưu bằng chứng gốc bất biến trước khi
         chế biến.
      3. Tách riêng các hàm đọc/bóc tách (parser) thành hàm thuần để kiểm thử tự
         động bằng `pytest` mà không cần mạng Internet.

CÁCH CHẠY:
    Mọi module đều chạy được từ dòng lệnh hoặc gọi từ Airflow PythonOperator:
        python -m batch.ingest.binance_vision --date 2026-10-01 --local-dir ./tmp_bronze
        python -m batch.ingest.ofac --date 2026-10-01 --local-dir ./tmp_bronze

THUẬT NGỮ:
    - Incremental ingest: cơ chế "chỉ tải phần còn thiếu" — nếu file của ngày hôm
      đó đã nằm ngay ngắn trong kho Bronze thì bỏ qua, không tải lại.
    - Checksum (SHA-256 / MD5): "dấu vân tay số" của một file. Nếu file tải về bị
      đứt mạng giữa chừng mất vài byte, dấu vân tay sẽ khác ngay và chương trình
      báo lỗi chứ không đưa dữ liệu hỏng vào kho.
"""
