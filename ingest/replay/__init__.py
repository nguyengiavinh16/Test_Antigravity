"""
FILE: ingest/replay/__init__.py
THUỘC PHẦN: Người 2 – Phát lại lịch sử & Tạo dữ liệu giả lập (Replay)

NÓ LÀM GÌ:
    Gói chứa bộ ba công cụ phục vụ kiểm thử, đánh giá mô hình và trình diễn (demo)
    mà không phải ngồi chờ một vụ bơm giá (pump-and-dump) thật xảy ra ngay lúc thuyết trình:
      1. `download_binance_vision.py`: tải file zip lịch sử giao dịch từ kho công khai
         `data.binance.vision` kèm kiểm tra chữ ký SHA-256 (`.CHECKSUM`).
      2. `replay_binance_vision.py`  : đọc file CSV/zip lịch sử (từ ổ cứng hoặc MinIO Bronze),
         biến từng dòng thành bản tin giống hệt WebSocket sống và bơm vào Kafka theo
         đúng trật tự thời gian (có thể tua nhanh x10, x100 hoặc chạy hết tốc lực).
      3. `synthetic_pump.py`         : tự sinh ra một kịch bản giao dịch gồm giai đoạn
         bình lặng -> 5 phút bơm giá (volume x30, giá +60%, 90% mua chủ động) -> xả hàng
         (dump) dưới dạng CSV chuẩn Binance để cả nhóm test toàn bộ đường ống offline.

VÌ SAO CẦN:
    Pump-and-dump ngoài đời xảy ra bất chợt vài ngày một lần. Muốn đo độ chính xác
    (Precision/Recall - mục 7 của brief) và demo ổn định trước giảng viên, hệ thống
    bắt buộc phải có khả năng "tua lại băng ghi hình lịch sử" như thể đang trực tiếp.

ĐẦU VÀO / ĐẦU RA:
    - Đầu vào: kho `data.binance.vision`, kho MinIO `bronze/binance_vision/...`, hoặc tham số sinh mẫu.
    - Đầu ra : file `.zip`/`.csv` trên đĩa và luồng `RawEnvelope` (`collector_id="replay"`)
               vào Kafka topic `raw.trades.binance`.

CÁCH CHẠY:
    python -m ingest.replay.download_binance_vision --symbols PEPEUSDT --date 2024-11-14
    python -m ingest.replay.synthetic_pump --symbol PEPEUSDT --out data/synthetic/pepe_pump.csv
    python -m ingest.replay.replay_binance_vision --input data/synthetic/pepe_pump.csv --speed 10

THUẬT NGỮ:
    Replay      = phát lại dữ liệu quá khứ vào đường ống thời gian thực.
    Determinism = tính tất định: truyền cùng một `--seed` sẽ sinh ra đúng từng con số y hệt nhau.
"""
