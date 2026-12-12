"""
FILE: streaming/normalizer/dedup.py
THUỘC PHẦN: Người 2 – Chuẩn hóa luồng dữ liệu (Khử trùng lặp - Deduplication)

NÓ LÀM GÌ:
    Hãy tưởng tượng bạn đứng soát vé ở cổng rạp chiếu phim: mỗi chiếc vé có một mã số
    duy nhất (`event_id`, ví dụ `binance:PEPEUSDT:512334901`). Đôi khi khách mạng lag
    bấm gửi vé 2 lần, hoặc collector vừa rớt mạng nối lại nên nhận trùng vài giao dịch
    cuối. Bộ `TtlDedupSet` này là cuốn sổ ghi những mã vé vừa đi qua trong `ttl_ms`
    mili-giây gần nhất (mặc định 10 phút) và chỉ giữ tối đa `max_size` mã để không
    bao giờ làm tràn bộ nhớ RAM!

VÌ SAO CẦN:
    Nếu không lọc bỏ giao dịch trùng, một lệnh mua lớn bị đếm 2 lần sẽ làm khối lượng
    (`volume_usd`) bị nhân đôi giả tạo và kích hoạt cảnh báo bơm giá nhầm (false positive).

ĐẦU VÀO / ĐẦU RA:
    - Đầu vào: chuỗi khóa định danh `event_id` và thời điểm hiện tại `current_ms` (tùy chọn).
    - Đầu ra : `True` nếu `event_id` đã xuất hiện và chưa hết hạn (bản ghi trùng -> cần bỏ qua),
               `False` nếu đây là bản ghi mới (đồng thời tự động ghi vào sổ).

CÁCH CHẠY:
    Được gọi bên trong `streaming/normalizer/local_runner.py` và kiểm thử bởi `pytest`:
        from streaming.normalizer.dedup import TtlDedupSet
        dedup = TtlDedupSet(ttl_ms=60_000, max_size=100_000)
        if dedup.is_duplicate(trade.event_id):
            ...

THUẬT NGỮ:
    TTL (Time-To-Live) = thời gian sống của một mục nhớ; quá hạn đó mục nhớ tự bị xóa.
    OrderedDict        = bảng băm giữ nguyên thứ tự chèn vào, giúp dọn các mục cũ nhất
                         ở đầu hàng đợi chỉ với chi phí O(1).
"""

from __future__ import annotations

from collections import OrderedDict

from common.timeutils import now_ms


class TtlDedupSet:
    """Tập hợp khử trùng có thời hạn (TTL) và giới hạn trần bộ nhớ (`max_size`)."""

    def __init__(self, ttl_ms: int = 600_000, max_size: int = 500_000) -> None:
        if ttl_ms <= 0:
            raise ValueError("ttl_ms phải là số dương.")
        if max_size <= 0:
            raise ValueError("max_size phải là số dương.")
        self.ttl_ms = ttl_ms
        self.max_size = max_size
        # Lưu `event_id -> thời điểm hết hạn (epoch ms)` theo thứ tự thời gian thêm vào.
        self._store: OrderedDict[str, int] = OrderedDict()

    def __len__(self) -> int:
        return len(self._store)

    def evict_expired(self, current_ms: int | None = None) -> int:
        """Dọn tất cả các khóa đã quá hạn tính tới `current_ms`. Trả về số khóa vừa xóa."""
        now = current_ms if current_ms is not None else now_ms()
        removed = 0
        # Vì mọi mục mới đều được đẩy xuống cuối (`move_to_end`), các mục hết hạn sớm nhất
        # luôn nằm ngay ở đầu `OrderedDict`, nên vòng lặp dừng ngay khi gặp mục còn hạn!
        while self._store:
            oldest_key, expiry_ms = next(iter(self._store.items()))
            if expiry_ms <= now:
                self._store.popitem(last=False)
                removed += 1
            else:
                break
        return removed

    def is_duplicate(self, event_id: str, current_ms: int | None = None) -> bool:
        """Kiểm tra `event_id` có bị trùng không; nếu chưa có thì ghi nhận luôn với hạn mới."""
        now = current_ms if current_ms is not None else now_ms()
        self.evict_expired(now)

        existing_expiry = self._store.get(event_id)
        if existing_expiry is not None and existing_expiry > now:
            return True

        # Ghi nhận mã mới (hoặc làm mới mục đã hết hạn) và đưa xuống cuối hàng đợi.
        self._store[event_id] = now + self.ttl_ms
        self._store.move_to_end(event_id)

        while len(self._store) > self.max_size:
            self._store.popitem(last=False)

        return False
