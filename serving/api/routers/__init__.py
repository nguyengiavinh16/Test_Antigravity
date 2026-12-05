"""
FILE: serving/api/routers/__init__.py
THUỘC PHẦN: Người 5 – ML, Serving & Evaluation (mảng FastAPI REST)

NÓ LÀM GÌ:
    Gom các bộ định tuyến (routers) theo từng chủ đề nghiệp vụ: `alerts`, `cases`,
    `wallets`, `symbols`, `dq`. Mỗi file con giống một quầy chuyên trách trong
    ngân hàng (quầy tra cứu ví, quầy hồ sơ vụ việc, quầy kiểm định dữ liệu...).

VÌ SAO CẦN:
    Chia nhỏ thay vì nhét hàng trăm dòng vào `main.py` giúp code dễ đọc, dễ bảo trì
    và dễ kiểm thử từng nhóm đường dẫn riêng biệt.

ĐẦU VÀO / ĐẦU RA:
    - Đầu vào : HTTP request từ người dùng / dashboard.
    - Đầu ra  : các đối tượng `APIRouter` gắn vào ứng dụng chính `serving/api/main.py`.

CÁCH CHẠY:
    Được import tự động bởi `serving/api/main.py`.

THUẬT NGỮ:
    - Router: bộ phân luồng URL trong FastAPI, gắn đường dẫn (ví dụ `/cases`) với
      hàm Python xử lý tương ứng.
"""

from __future__ import annotations
