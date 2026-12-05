"""
FILE: serving/api/__init__.py
THUỘC PHẦN: Người 5 – ML, Serving & Evaluation (mảng FastAPI REST + WebSocket)

NÓ LÀM GÌ:
    Đánh dấu thư mục `serving/api` là gói chứa dịch vụ API trung tâm của hệ thống
    CryptoGuard, mở tại cổng 8000 để cung cấp dữ liệu cho dashboard web, người
    điều tra và các công cụ tự động khác.

VÌ SAO CẦN:
    Cho phép Uvicorn và bộ test nạp ứng dụng qua đường dẫn `serving.api.main:app`.

ĐẦU VÀO / ĐẦU RA:
    - Đầu vào : các request HTTP (REST) và kết nối WebSocket từ người dùng.
    - Đầu ra  : phản hồi JSON chuẩn hóa và trang giao diện web tại `/ui`.

CÁCH CHẠY:
    uvicorn serving.api.main:app --host 0.0.0.0 --port 8000

THUẬT NGỮ:
    - REST API : tập hợp các đường dẫn HTTP (như `/alerts`, `/cases`) trả về JSON.
    - WebSocket: kênh truyền trực tiếp giữ kết nối mở để nhận cảnh báo ngay khi có.
"""

from __future__ import annotations
