"""
FILE: streaming/detector/__init__.py
THUỘC PHẦN: Người 3 – Phát hiện bất thường thời gian thực (Real-time Detection)

NÓ LÀM GÌ:
    Đóng gói toàn bộ mảng phát hiện gian lận thời gian thực của Người 3 thành
    package Python `streaming.detector`.

    Bên trong hộp gồm 2 lớp rõ rệt:
      1. Các khối logic thuần (test được ngay bằng `pytest` mà không cần bật
         Kafka, Flink, hay Redis):
         - `windows.py`  : gom giao dịch vào cửa sổ lật 60s/300s theo event-time & watermark.
         - `baseline.py` : tính mức bình thường từ Redis (7 ngày) hoặc tự học EWMA trực tuyến.
         - `rules.py`    : bộ luật bắt Pump, Dump, Wash Trading và Lệch liên sàn.
         - `cases.py`    : gom các cảnh báo trong 30 phút thành hồ sơ điều tra (`case_id`).
         - `enrich.py`   : tra cứu dòng tiền ví bẩn từ Redis và nạp mô hình MLflow nóng.
         - `engine.py`   : bộ não điều phối tất định nối tất cả các khối trên.
      2. Hai động cơ thực thi dùng chung bộ não đó:
         - `local_runner.py` : chạy trực tiếp bằng Python + Kafka cho máy cá nhân/Docker nhẹ.
         - `flink_job.py`    : chạy phân tán có trạng thái và chịu lỗi trên cụm PyFlink.

VÌ SAO CẦN:
    Giúp các phần khác hoặc bộ kiểm thử import ngắn gọn và nhất quán:
    `from streaming.detector import DetectorEngine, WindowFeatures`.

ĐẦU VÀO / ĐẦU RA:
    - Đầu vào của mảng: luồng `canonical.trades` (cùng dữ liệu làm giàu trong Redis).
    - Đầu ra của mảng: `features.symbol_1m`, `alerts`, `late.trades` và metric Prometheus.

CÁCH CHẠY:
    - Kiểm thử đơn vị: `python -m pytest streaming/detector -q`
    - Chạy bản local : `python -m streaming.detector.local_runner`
    - Chạy bản Flink : xem hướng dẫn trong `streaming/detector/README.md`

THUẬT NGỮ:
    Xem giải thích chi tiết từng khái niệm (window, watermark, z-score, entropy,
    EWMA, case) ở phần đầu mỗi file tương ứng.
"""

from __future__ import annotations

from streaming.detector.baseline import (
    BaselineProvider,
    BaselineStats,
    CombinedBaselineProvider,
    OnlineBaseline,
    RedisBaseline,
    compute_volume_z,
)
from streaming.detector.cases import CaseManager, CaseState, format_case_id
from streaming.detector.engine import DetectorEngine, DetectorOutput
from streaming.detector.enrich import (
    InMemoryWalletRiskLookup,
    ModelScorer,
    RedisWalletRiskLookup,
    RiskyInflow,
    WalletRiskInfo,
    WalletRiskLookup,
)
from streaming.detector.rules import (
    CrossVenueRule,
    DumpRule,
    PumpRule,
    RuleMatch,
    WashTradingRule,
)
from streaming.detector.windows import TumblingWindowAggregator, WindowFeatures

__all__ = [
    "BaselineProvider",
    "BaselineStats",
    "CaseManager",
    "CaseState",
    "CombinedBaselineProvider",
    "CrossVenueRule",
    "DetectorEngine",
    "DetectorOutput",
    "DumpRule",
    "InMemoryWalletRiskLookup",
    "ModelScorer",
    "OnlineBaseline",
    "PumpRule",
    "RedisBaseline",
    "RedisWalletRiskLookup",
    "RiskyInflow",
    "RuleMatch",
    "TumblingWindowAggregator",
    "WalletRiskInfo",
    "WalletRiskLookup",
    "WashTradingRule",
    "WindowFeatures",
    "compute_volume_z",
    "format_case_id",
]
