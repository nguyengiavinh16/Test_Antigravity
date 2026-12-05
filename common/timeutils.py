"""
FILE: common/timeutils.py
THUỘC PHẦN: Thư viện dùng chung (cả nhóm)

NÓ LÀM GÌ:
    Các hàm nhỏ để chuyển đổi thời gian giữa nhiều kiểu viết khác nhau.

    Mỗi nguồn dữ liệu ghi giờ theo một kiểu:
      - Binance: số mili giây tính từ 01/01/1970 (ví dụ 1731740400121)
      - Binance lịch sử từ 2025: số MICRO giây (thêm 3 chữ số: 1731740400121000)
      - Coinbase, Kraken: chuỗi chữ "2026-11-16T07:00:00.121456Z"
      - OKX: số mili giây nhưng lại viết dưới dạng chuỗi "1731740400121"
    File này đưa tất cả về hai dạng chuẩn: số mili giây (int) và chuỗi ISO UTC.

VÌ SAO CẦN:
    Nếu so sánh 1731740400121 (ms) với 1731740400121000 (µs) mà không đổi đơn vị,
    máy sẽ nghĩ hai sự kiện cách nhau... 54 nghìn năm. Đây là một trong những
    lỗi "dữ liệu bẩn" được nêu trong brief (mục 3.6).

THUẬT NGỮ:
    epoch     = mốc 00:00:00 ngày 01/01/1970 giờ UTC, máy tính đếm thời gian từ đây.
    UTC       = giờ quốc tế, Việt Nam là UTC+7.
    ISO-8601  = cách viết ngày giờ chuẩn quốc tế, ví dụ 2026-11-16T07:00:00Z
                (chữ Z ở cuối nghĩa là giờ UTC).
"""

from __future__ import annotations

from datetime import datetime, timezone

# Mốc để đoán đơn vị: một số epoch có
#   khoảng 10 chữ số -> giây, 13 -> mili giây, 16 -> micro giây, 19 -> nano giây.
_MS_THRESHOLD = 10**11   # nhỏ hơn mốc này thì là giây
_US_THRESHOLD = 10**14   # lớn hơn mốc này thì là micro giây
_NS_THRESHOLD = 10**17   # lớn hơn mốc này thì là nano giây


def to_epoch_ms(value: int | float | str) -> int:
    """Đổi một con số epoch (giây/ms/µs/ns, dạng số hoặc chuỗi) về mili giây.

    >>> to_epoch_ms(1731740400121)       # đã là ms
    1731740400121
    >>> to_epoch_ms("1731740400121000")  # µs dạng chuỗi
    1731740400121
    """
    v = int(float(value))
    if v >= _NS_THRESHOLD:
        return v // 1_000_000
    if v >= _US_THRESHOLD:
        return v // 1_000
    if v < _MS_THRESHOLD:
        return v * 1_000
    return v


def parse_iso_to_ms(text: str) -> int:
    """Đổi chuỗi ISO-8601 (có thể có tới 9 chữ số lẻ của giây) về epoch ms.

    Python chỉ hiểu tối đa 6 chữ số lẻ, nên phần thừa bị cắt bớt.
    >>> parse_iso_to_ms("2026-11-16T07:00:00.121456Z")
    1794812400121
    """
    s = text.strip().replace("Z", "+00:00")
    if "." in s:
        head, rest = s.split(".", 1)
        # Tách phần lẻ của giây và phần múi giờ (+00:00).
        frac = ""
        tz = ""
        for i, ch in enumerate(rest):
            if ch in "+-":
                frac, tz = rest[:i], rest[i:]
                break
        else:
            frac = rest
        s = f"{head}.{frac[:6].ljust(6, '0')}{tz}"
    dt = datetime.fromisoformat(s)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return int(dt.timestamp() * 1000)


def ms_to_iso(ms: int) -> str:
    """Đổi epoch ms thành chuỗi ISO UTC có 3 chữ số mili giây, ví dụ '2026-11-16T07:00:00.121Z'."""
    dt = datetime.fromtimestamp(ms / 1000, tz=timezone.utc)
    return dt.strftime("%Y-%m-%dT%H:%M:%S.") + f"{ms % 1000:03d}Z"


def now_ms() -> int:
    """Thời điểm hiện tại theo epoch ms."""
    return int(datetime.now(tz=timezone.utc).timestamp() * 1000)


def now_iso() -> str:
    return ms_to_iso(now_ms())


def hour_of_week(ms: int) -> int:
    """Giờ trong tuần (0..167) theo UTC, thứ Hai 00h = 0. Dùng làm khóa baseline."""
    dt = datetime.fromtimestamp(ms / 1000, tz=timezone.utc)
    return dt.weekday() * 24 + dt.hour


def floor_ms(ms: int, size_ms: int) -> int:
    """Làm tròn xuống đầu cửa sổ. floor_ms(07:00:42, 60s) -> 07:00:00."""
    return ms - (ms % size_ms)
