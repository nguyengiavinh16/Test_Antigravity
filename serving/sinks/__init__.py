"""
FILE: serving/sinks/__init__.py
THUỘC PHẦN: Người 5 – ML, Serving & Evaluation (mảng Sink lưu trữ)

NÓ LÀM GÌ:
    Gói con chứa các "phễu hứng dữ liệu" (sink): đọc dòng sự kiện chảy liên tục
    trên Kafka (`alerts`, `features.symbol_1m`) rồi ghi gọn gàng vào cơ sở dữ liệu
    MongoDB và bộ nhớ đệm Redis.
    Giống như nhân viên văn thư ngồi cạnh băng chuyền thư (Kafka): cứ có tờ giấy
    báo động chạy qua là đóng dấu, kẹp vào hồ sơ vụ việc (case) và xếp lên kệ tủ
    có đánh mục lục (index).

VÌ SAO CẦN:
    Kafka giỏi truyền tin nhanh nhưng không có chức năng tìm kiếm kiểu "lấy cho tôi
    các cảnh báo của PEPE-USDT có điểm rủi ro > 0.8 trong 2 giờ qua". MongoDB và
    Redis sinh ra để trả lời những câu hỏi đó trong vài mili-giây.

ĐẦU VÀO / ĐẦU RA:
    - Đầu vào: message JSON từ Kafka (`alerts`, `features.symbol_1m`).
    - Đầu ra: bản ghi trong MongoDB (`alerts`, `cases`, `features_recent`) và Redis.

CÁCH CHẠY:
    python -m serving.sinks.alerts_to_mongo
    python -m serving.sinks.features_to_mongo

THUẬT NGỮ:
    - Sink (điểm đích): chặng cuối của đường ống streaming, nơi dữ liệu hạ cánh.
    - Upsert (Update + Insert): nếu hồ sơ đã có thì cập nhật, chưa có thì tạo mới,
      giúp chạy lại nhiều lần cũng không bị nhân đôi bản ghi.
    - Index (chỉ mục): bảng mục lục giúp MongoDB nhảy thẳng tới bản ghi cần tìm.
"""

from __future__ import annotations
