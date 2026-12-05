"""
FILE: common/__init__.py
THUỘC PHẦN: Thư viện dùng chung (cả nhóm)

NÓ LÀM GÌ:
    Biến thư mục `common/` thành một "package" của Python, tức một hộp đồ nghề
    mà mọi phần khác (collector, detector, API...) đều mở ra lấy dụng cụ được.
    Ví dụ: `from common.config import settings`.

VÌ SAO CẦN:
    Nếu mỗi người tự viết hàm đọc cấu hình, tự đặt tên topic, tự định nghĩa
    bản ghi thì sớm muộn sẽ lệch nhau: người ghi "canonical.trade", người đọc
    "canonical.trades", và dữ liệu "biến mất" mà không ai hiểu vì sao.
    Gom tất cả vào một chỗ giúp mọi người dùng chung một định nghĩa.

CÁC FILE TRONG HỘP:
    config.py   - đọc cấu hình từ biến môi trường (.env)
    topics.py   - tên các Kafka topic
    schemas.py  - hình dạng các bản ghi (canonical trade, alert...) và hàm kiểm tra
    symbols.py  - đổi tên cặp coin của từng sàn về tên chung
    timeutils.py- chuyển đổi thời gian (ms, µs, ISO-8601)
    kafka_io.py - hàm tạo producer/consumer Kafka
    metrics.py  - hàm mở cổng metric cho Prometheus
    log.py      - cấu hình in log cho đẹp và thống nhất
"""

__version__ = "1.0.0"
