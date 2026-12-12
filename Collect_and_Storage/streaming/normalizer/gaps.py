"""
FILE: streaming/normalizer/gaps.py
THUỘC PHẦN: Người 2 – Chuẩn hóa luồng dữ liệu (Phát hiện thiếu hụt bản ghi - Gap Detection)

NÓ LÀM GÌ:
    Theo dõi số thứ tự `trade_id` gần nhất của từng cặp `(exchange, native_symbol)`.
    Giống như cô giáo điểm danh học sinh theo số thứ tự 1, 2, 3...: nếu vừa đọc tới
    số 10 mà người tiếp theo là số 14 thì cô biết ngay vắng mất 3 bạn (số 11, 12, 13),
    tức `gap_size = 3`.

VÌ SAO CẦN:
    Trên cả 4 sàn Binance, Coinbase, Kraken và OKX, `trade_id` của mỗi cặp giao dịch
    đều là con số nguyên tăng dần. Phát hiện gap ở tầng Normalizer giúp báo cáo chất
    lượng dữ liệu (Output O7 – Data Quality) biết chính xác luồng của sàn nào bị hụt
    bản ghi do rớt mạng hoặc quá tải.

ĐẦU VÀO / ĐẦU RA:
    - Đầu vào: `(exchange, native_symbol, trade_id)`.
    - Đầu ra : số nguyên `gap_size >= 0` (`0` nghĩa là liên tục bình thường hoặc là bản ghi
               đầu tiên / bản ghi đến trễ; `> 0` là số lượng `trade_id` bị nhảy cóc).

CÁCH CHẠY:
    from streaming.normalizer.gaps import TradeGapTracker
    tracker = TradeGapTracker()
    gap = tracker.observe("binance", "PEPEUSDT", "512334901")

THUẬT NGỮ:
    Monotonic ID = mã số chỉ đi lên theo thời gian (100 -> 101 -> 102...).
    Out-of-order = bản tin số 101 đến sau bản tin số 102 do đi khác đường mạng.
"""

from __future__ import annotations


class TradeGapTracker:
    """Bộ theo dõi khoảng trống số thứ tự `trade_id` cho từng `(exchange, native_symbol)`."""

    def __init__(self) -> None:
        self._last_id: dict[tuple[str, str], int] = {}

    @staticmethod
    def _to_numeric_id(trade_id: str | int) -> int | None:
        """Đổi `trade_id` sang `int` nếu là chuỗi số hợp lệ; trả về `None` nếu là UUID chữ."""
        if isinstance(trade_id, bool):
            return None
        if isinstance(trade_id, int):
            return trade_id
        s = str(trade_id).strip()
        if s.isdigit():
            return int(s)
        return None

    def observe(self, exchange: str, native_symbol: str, trade_id: str | int) -> int:
        """Ghi nhận `trade_id` mới và trả về số lượng giao dịch bị khuyết giữa chừng (`0` nếu đủ)."""
        tid = self._to_numeric_id(trade_id)
        if tid is None:
            return 0

        key = (exchange.strip().lower(), native_symbol.strip().upper())
        prev = self._last_id.get(key)
        if prev is None:
            self._last_id[key] = tid
            return 0

        if tid > prev + 1:
            gap = tid - prev - 1
            self._last_id[key] = tid
            return gap

        if tid > prev:
            self._last_id[key] = tid

        # Nếu `tid <= prev` (bản ghi trùng hoặc đến muộn sai thứ tự), giữ nguyên mốc cao nhất `prev`.
        return 0

    def last_seen(self, exchange: str, native_symbol: str) -> int | None:
        """Tra cứu `trade_id` lớn nhất đã ghi nhận cho cặp `(exchange, native_symbol)`."""
        return self._last_id.get((exchange.strip().lower(), native_symbol.strip().upper()))
