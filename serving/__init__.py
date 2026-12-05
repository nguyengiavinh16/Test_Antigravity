"""
FILE: serving/__init__.py
THUỘC PHẦN: Người 5 – ML, Serving & Evaluation (tầng Phục vụ & Hiển thị)

NÓ LÀM GÌ:
    Đánh dấu thư mục `serving` là một gói Python (package) chính thức của dự án
    CryptoGuard. Bên trong gói này gồm ba mảnh ghép:
      - `serving.sinks`: "người thủ kho" hứng cảnh báo từ Kafka cất vào MongoDB/Redis.
      - `serving.api`  : "quầy giao dịch" FastAPI trả lời câu hỏi qua REST và WebSocket.
      - `serving.dashboard`: giao diện web trực quan cho nhân viên giám sát sàn.

VÌ SAO CẦN:
    Nhờ file này, Python mới hiểu các lệnh chạy từ thư mục gốc như
    `python -m serving.sinks.alerts_to_mongo` hay `uvicorn serving.api.main:app`.

ĐẦU VÀO / ĐẦU RA:
    - Đầu vào: không nhận dữ liệu trực tiếp.
    - Đầu ra: cung cấp namespace `serving` cho toàn bộ ứng dụng.

CÁCH CHẠY:
    Được Python tự động nạp khi import bất kỳ module con nào trong `serving.*`.

THUẬT NGỮ:
    - Serving layer (tầng phục vụ): nơi cất dữ liệu đã tính sẵn vào kho tra cứu
      nhanh (MongoDB, Redis) để người dùng bấm xem thấy ngay dưới 1–2 giây.
    - REST: giao thức hỏi - đáp từng lượt qua HTTP.
    - WebSocket: kênh kết nối hai chiều giữ liên tục để đẩy cảnh báo tức thời.
"""

from __future__ import annotations

__all__ = ["__version__"]
__version__ = "0.1.0"
