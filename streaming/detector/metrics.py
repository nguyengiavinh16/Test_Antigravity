"""
FILE: streaming/detector/metrics.py
THUỘC PHẦN: Người 3 – Phát hiện bất thường thời gian thực (Real-time Detection)

NÓ LÀM GÌ:
    Khai báo các "đồng hồ đo" (metric Prometheus) riêng cho bộ Detector.
    Hãy tưởng tượng Detector là một trạm kiểm soát giao thông trên cao tốc:
      - Một đồng hồ đếm tổng số xe (trade) đã chạy qua trạm.
      - Một đồng hồ đếm số khung giờ 1 phút / 5 phút (window) đã tổng kết xong.
      - Một đồng hồ đếm số lần còi báo động (alert) hú lên theo từng loại gian lận.
      - Một đồng hồ đếm số xe đến quá trễ khi sổ đã khóa (late event).
      - Một thước đo thời gian phản ứng: từ lúc giao dịch đầu tiên xuất hiện trong
        cửa sổ tới lúc phát cảnh báo mất bao nhiêu mili-giây.

VÌ SAO CẦN:
    - Cung cấp số liệu trực tiếp cho Grafana (Output O8 – Dashboard hệ thống) và
      báo cáo Data Quality (Output O7 – tỷ lệ dữ liệu trễ).
    - Định nghĩa tập trung một lần ở đây để cả `engine.py`, `local_runner.py`,
      `flink_job.py` và bộ `pytest` dùng chung mà không bị lỗi đăng ký trùng tên
      metric trong `prometheus_client`.

ĐẦU VÀO / ĐẦU RA:
    - Đầu vào: các lời gọi `.inc()` và `.observe(ms)` từ `DetectorEngine`.
    - Đầu ra: văn bản chuẩn Prometheus tại cổng HTTP `/metrics` (mặc định 9100).

CÁCH CHẠY:
    Được import tự động bởi `streaming.detector.engine` và `local_runner`.

THUẬT NGỮ:
    - Counter (Bộ đếm tích lũy): con số chỉ tăng lên (như công-tơ điện), dùng để
      Prometheus tính tốc độ mỗi giây bằng hàm `rate(...)`.
    - Histogram (Biểu đồ phân phối): chia độ trễ thành nhiều "ngăn" (bucket) từ
      50 ms tới 60.000 ms (1 phút) để tính p50, p95, p99.
    - Label (Nhãn phân loại): thẻ gắn thêm cho bộ đếm, ví dụ `window="60s"` hoặc
      `alert_type="PUMP_SUSPECTED"`.
"""

from __future__ import annotations

from common.metrics import Counter, Histogram, start_metrics_server

__all__ = [
    "TRADES_TOTAL",
    "WINDOWS_TOTAL",
    "ALERTS_TOTAL",
    "LATE_EVENTS_TOTAL",
    "EVENT_TO_ALERT_MS",
    "LATENCY_BUCKETS_MS",
    "start_metrics_server",
]

# Các mốc chia ngăn độ trễ (mili-giây), trải từ 50 ms tới đúng 60.000 ms (60 giây)
# theo hợp đồng metric để đo cả phát hiện tức thời lẫn trễ hết một cửa sổ 1 phút.
LATENCY_BUCKETS_MS: tuple[float, ...] = (
    50.0,
    100.0,
    250.0,
    500.0,
    1_000.0,
    2_500.0,
    5_000.0,
    7_500.0,
    10_000.0,
    15_000.0,
    30_000.0,
    60_000.0,
)

TRADES_TOTAL = Counter(
    "cg_detector_trades_total",
    "Tong so canonical trade ma Detector da tiep nhan xu ly",
)

WINDOWS_TOTAL = Counter(
    "cg_detector_windows_total",
    "Tong so cua so thoi gian da dong va xuat feature",
    ["window"],
)

ALERTS_TOTAL = Counter(
    "cg_detector_alerts_total",
    "Tong so canh bao phat hien bat thuong theo loai",
    ["alert_type"],
)

LATE_EVENTS_TOTAL = Counter(
    "cg_detector_late_events_total",
    "Tong so giao dich den muon hon watermark cua cua so da dong",
)

EVENT_TO_ALERT_MS = Histogram(
    "cg_detector_event_to_alert_ms",
    "Do tre tu giao dich dau tien trong cua so toi luc phat canh bao (ms)",
    buckets=LATENCY_BUCKETS_MS,
)
