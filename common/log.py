"""
FILE: common/log.py
THUỘC PHẦN: Thư viện dùng chung (cả nhóm)

NÓ LÀM GÌ:
    Cấu hình cách chương trình in "nhật ký" (log) ra màn hình, ví dụ:
        2026-11-16 07:00:00 INFO  binance-collector | Đã kết nối, 20 cặp

    Mọi service gọi `setup_logging("tên-service")` một lần lúc khởi động, nhờ
    vậy log của mọi phần có cùng định dạng, dễ đọc và dễ tìm trên Loki/Grafana.

VÌ SAO CẦN:
    Khi có lỗi lúc 3 giờ sáng, log là thứ duy nhất cho biết chuyện gì đã xảy ra.
    Log lộn xộn mỗi chỗ một kiểu thì rất khó lần ra nguyên nhân.
"""

from __future__ import annotations

import logging
import sys

from common.config import settings


def setup_logging(service: str) -> logging.Logger:
    fmt = f"%(asctime)s %(levelname)-5s {service} | %(name)s | %(message)s"
    logging.basicConfig(level=settings.log_level.upper(), format=fmt, stream=sys.stdout, force=True)
    # Thư viện websockets in quá nhiều log ở mức DEBUG nên hạ xuống.
    logging.getLogger("websockets").setLevel(logging.WARNING)
    return logging.getLogger(service)
