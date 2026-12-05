"""
FILE: streaming/detector/cases.py
THUỘC PHẦN: Người 3 – Phát hiện bất thường thời gian thực (Real-time Detection)

NÓ LÀM GÌ:
    Gom các cảnh báo lẻ tẻ xảy ra liên tiếp trên cùng một đồng coin thành một
    "hồ sơ vụ việc" (case) duy nhất.

    Hãy hình dung công việc của cảnh sát điều tra:
      - Lúc 07:01, chuông báo cháy kêu ở kho hàng ABC (`PUMP_SUSPECTED`). Cảnh sát
        mở một hồ sơ mã số `binance:ABC-USDT:2026-11-16T07:00`.
      - Lúc 07:02, camera thấy khói bốc lệch hẳn so với kho bên cạnh
        (`CROSS_VENUE_DIVERGENCE`).
      - Lúc 07:06, mái kho sập xuống (`DUMP_PHASE` – giá rơi 70% từ đỉnh).
    Thay vì tạo 3 hồ sơ rời rạc bắt điều tra viên tự đoán xem chúng có liên quan
    không, `CaseManager` tự động gắn cả 3 cảnh báo vào chung `case_id` đầu tiên
    nếu chúng xảy ra trong vòng 30 phút, đồng thời ghi nhớ mức giá đỉnh cao nhất
    (`peak_price`) kể từ lúc mở hồ sơ để phát hiện cú xả hàng (dump).

VÌ SAO CẦN:
    - Phục vụ trực tiếp Output O2 (Case điều tra) trên MongoDB và Dashboard của
      Người 5.
    - Giúp `DumpRule` biết coin nào vừa bị bơm giá trong 30 phút gần nhất và đỉnh
      giá đạt tới đâu để tính mức sụt giảm từ đỉnh (drawdown).
    - Tránh bắn trùng cảnh báo cùng loại khi cửa sổ 5 phút đóng sau cửa sổ 1 phút
      cho cùng một đợt biến động.

ĐẦU VÀO / ĐẦU RA:
    - Đầu vào: `Alert`, `WindowFeatures` (giá cao nhất `high`, mốc thời gian cửa sổ).
    - Đầu ra: chuỗi mã hồ sơ `case_id` dạng `"{exchange}:{symbol}:{YYYY-MM-DDTHH:MM}"`
      và trạng thái `CaseState` đang mở.

CÁCH CHẠY:
    Được quản lý bên trong `DetectorEngine`. Chạy test:
    `python -m pytest streaming/detector -q`

THUẬT NGỮ:
    - Case (Hồ sơ vụ việc): tập hợp các cảnh báo của cùng một cặp `(exchange, symbol)`
      trong khoảng thời gian sống `ttl_minutes` (mặc định 30 phút).
    - Peak price (Giá đỉnh của case): mức giá khớp cao nhất kể từ khi hồ sơ mở,
      dùng để tính tỷ lệ sập giá `drawdown = (peak - close) / peak * 100%`.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timezone

from common.schemas import Alert


def format_case_id(exchange: str, symbol: str, window_start_ms: int) -> str:
    """Tạo mã hồ sơ chuẩn `"{exchange}:{symbol}:{YYYY-MM-DDTHH:MM}"` theo giờ UTC."""
    dt = datetime.fromtimestamp(window_start_ms / 1000.0, tz=timezone.utc)
    minute_iso = dt.strftime("%Y-%m-%dT%H:%M")
    return f"{exchange}:{symbol}:{minute_iso}"


@dataclass
class CaseState:
    """Trạng thái đang theo dõi của một hồ sơ nghi vấn trên một cặp `(exchange, symbol)`."""

    case_id: str
    exchange: str
    symbol: str
    opened_at_ms: int
    last_alert_ms: int
    peak_price: float
    has_pump: bool = False
    has_dump: bool = False
    # Lưu (alert_type, window_start_ms, window_end_ms) để ngăn cửa sổ 300s báo lặp lại
    # cùng một đợt pump/dump đã được cửa sổ 60s bên trong nó phát cảnh báo trước đó.
    alert_windows: list[tuple[str, int, int]] = field(default_factory=list)


class CaseManager:
    """Quản lý vòng đời các hồ sơ cảnh báo theo từng cặp `(exchange, symbol)`."""

    def __init__(self, ttl_minutes: float = 30.0) -> None:
        if ttl_minutes <= 0:
            raise ValueError(f"ttl_minutes phải > 0, nhận: {ttl_minutes}")
        self.ttl_ms: int = int(ttl_minutes * 60 * 1000)
        self._cases: dict[tuple[str, str], CaseState] = {}

    def get_active_case(self, exchange: str, symbol: str, window_start_ms: int) -> CaseState | None:
        """Lấy hồ sơ đang mở nếu `window_start_ms` còn nằm trong thời hạn 30 phút của case.

        Cho phép độ lệch âm tối đa 5 phút (-300.000 ms) cho trường hợp cửa sổ 300s
        [07:00, 07:05) đóng SAU cửa sổ 60s [07:02, 07:03): cửa sổ 300s có `window_start_ms`
        là 07:00 nhỏ hơn `opened_at_ms` 07:02 nhưng thực chất bao trùm cùng một sự kiện.
        """
        case = self._cases.get((exchange, symbol))
        if case is None:
            return None
        elapsed = window_start_ms - case.opened_at_ms
        if -300_000 <= elapsed <= self.ttl_ms:
            return case
        return None

    def get_open_pump_case(
        self,
        exchange: str,
        symbol: str,
        window_start_ms: int,
    ) -> CaseState | None:
        """Trả về hồ sơ đã có cảnh báo `PUMP_SUSPECTED` trong vòng 30 phút trước `window_start_ms`.

        Chỉ trả về khi `window_start_ms >= case.opened_at_ms` vì pha xả hàng (dump)
        phải diễn ra sau (hoặc ngay tiếp nối) thời điểm bắt đầu bơm giá, không thể ở quá khứ.
        """
        case = self._cases.get((exchange, symbol))
        if case is None or not case.has_pump:
            return None
        elapsed = window_start_ms - case.opened_at_ms
        if 0 <= elapsed <= self.ttl_ms:
            return case
        return None

    def has_subwindow_alert(
        self,
        exchange: str,
        symbol: str,
        alert_type: str,
        window_start_ms: int,
        window_end_ms: int,
    ) -> bool:
        """Kiểm tra xem bên trong khoảng `[window_start_ms, window_end_ms]` đã có cửa sổ con
        nào phát cảnh báo cùng `alert_type` hay chưa.
        """
        case = self.get_active_case(exchange, symbol, window_start_ms)
        if case is None:
            return False
        for prev_type, prev_start, prev_end in case.alert_windows:
            if (
                prev_type == alert_type
                and prev_start >= window_start_ms
                and prev_end <= window_end_ms
            ):
                return True
        return False

    def observe_window(
        self,
        exchange: str,
        symbol: str,
        window_start_ms: int,
        high_price: float,
    ) -> None:
        """Cập nhật đỉnh giá (`peak_price`) của hồ sơ đang mở qua từng cây nến mới."""
        case = self._cases.get((exchange, symbol))
        if case is None:
            return
        elapsed = window_start_ms - case.opened_at_ms
        if 0 <= elapsed <= self.ttl_ms and high_price > case.peak_price:
            case.peak_price = float(high_price)

    def assign_case(self, alert: Alert, high_price: float) -> str:
        """Gắn `case_id` cho `alert` (dùng lại hồ sơ trong 30 phút hoặc mở hồ sơ mới)."""
        key = (alert.exchange, alert.symbol)
        case = self.get_active_case(alert.exchange, alert.symbol, alert.window_start_ms)

        if case is None:
            cid = format_case_id(alert.exchange, alert.symbol, alert.window_start_ms)
            case = CaseState(
                case_id=cid,
                exchange=alert.exchange,
                symbol=alert.symbol,
                opened_at_ms=alert.window_start_ms,
                last_alert_ms=alert.window_start_ms,
                peak_price=float(high_price),
            )
            self._cases[key] = case
        else:
            if alert.window_start_ms > case.last_alert_ms:
                case.last_alert_ms = alert.window_start_ms
            if high_price > case.peak_price:
                case.peak_price = float(high_price)

        if alert.alert_type == "PUMP_SUSPECTED":
            case.has_pump = True
        elif alert.alert_type == "DUMP_PHASE":
            case.has_dump = True

        case.alert_windows.append((alert.alert_type, alert.window_start_ms, alert.window_end_ms))
        alert.case_id = case.case_id
        return case.case_id
