"""
FILE: streaming/detector/windows.py
THUỘC PHẦN: Người 3 – Phát hiện bất thường thời gian thực (Real-time Detection)

NÓ LÀM GÌ:
    Gom hàng trăm giao dịch lẻ tẻ của từng cặp coin thành các "cây nến" thống kê
    theo từng khung 1 phút (60 giây) và 5 phút (300 giây), dựa trên thời điểm
    khớp lệnh thật sự trên sàn (event-time).

    Hãy tưởng tượng bạn đứng trước cổng trường đếm học sinh vào lớp theo từng phút:
      - Khung 07:00–07:01 là một "chiếc hộp 1 phút" (tumbling window).
      - Vì có bạn chạy chậm hoặc đồng hồ lệch nhẹ, bạn không đóng hộp ngay lúc
        07:01:00 mà chờ thêm 5 giây (watermark = 5s). Khi thấy một bạn có giờ
        07:01:05 đi qua, bạn biết chắc thời gian thực tế đã qua 07:01:00 nên
        khóa sổ hộp 07:00–07:01 và tính tổng kết.
      - Nếu mãi sau đó mới có một phiếu ghi giờ 07:00:40 nộp lên (khi hộp 07:00–07:01
        đã khóa), phiếu đó bị đánh dấu là "đến muộn" (late event) và đưa sang
        hòm thư riêng `late.trades` để không làm sai lệch số liệu đã chốt.

VÌ SAO CẦN:
    Một giao dịch lẻ (mua 100 USD PEPE) không nói lên được coin có đang bị làm giá
    hay không. Chỉ khi gom theo cửa sổ 1 phút và 5 phút, ta mới thấy bức tranh
    toàn cảnh: tổng volume tăng vọt bao nhiêu, giá nhảy bao nhiêu %, phe mua chủ động
    chiếm bao nhiêu %, hay các lệnh có lặp lại đều như robot (wash trading) không.

ĐẦU VÀO / ĐẦU RA:
    - Đầu vào: đối tượng `CanonicalTrade` (từ `common.schemas`).
    - Đầu ra: danh sách `WindowFeatures` của các cửa sổ vừa đóng, cùng cờ `is_late`
      báo giao dịch có bị trễ so với watermark của cửa sổ đã đóng hay không.

CÁCH CHẠY:
    Module logic thuần Python (không phụ thuộc Kafka/Flink/Redis), được gọi bởi
    `DetectorEngine` và kiểm thử bằng `pytest streaming/detector -q`.

THUẬT NGỮ:
    - Tumbling window (Cửa sổ lật không chồng lấp): chia trục thời gian thành các
      đoạn nối tiếp nhau [07:00, 07:01), [07:01, 07:02)... Mỗi giao dịch chỉ nằm
      trong đúng một cửa sổ của mỗi độ dài (1 cửa sổ 60s và 1 cửa sổ 300s).
    - Event-time: thời điểm lệnh khớp trên sàn (`event_ts_ms`), khác với thời điểm
      máy chủ đọc được tin nhắn. Nhờ vậy phát lại dữ liệu năm ngoái (replay) với
      tốc độ tua nhanh x100 vẫn ra đúng từng cây nến 1 phút.
    - Watermark (Mốc khóa sổ): bằng `max_event_ts_seen - watermark_seconds`. Cửa sổ
      kết thúc tại `window_end` sẽ đóng ngay khi `watermark >= window_end`.
    - VWAP (Volume-Weighted Average Price): giá trung bình có trọng số theo khối lượng,
      tính bằng `tổng(giá * khối lượng) / tổng(khối lượng)`.
    - Shannon Entropy (`qty_entropy`): đo "độ đa dạng" của khối lượng các lệnh.
      Người thật mua bán nhiều mức lẻ khác nhau -> entropy cao. Robot tự khớp lặp đi
      lặp lại đúng 1 con số (ví dụ toàn lệnh 1.000 coin) -> entropy tiến về 0.
    - Alternation (`buy_sell_alternation`): tỷ lệ hai lệnh liên tiếp đổi chiều
      (mua -> bán -> mua -> bán). Robot tự khớp qua lại thường có tỷ lệ này rất cao.
"""

from __future__ import annotations

import math
from collections import Counter as PyCounter
from dataclasses import dataclass
from typing import Iterable

from common.config import settings
from common.schemas import CanonicalTrade
from common.timeutils import floor_ms, ms_to_iso

# Giới hạn số mẫu (timestamp, chiều lệnh) giữ trong một cửa sổ để tính thống kê
# wash trading mà không tốn bộ nhớ nếu một cặp lớn như BTC có hàng chục nghìn lệnh/phút.
_MAX_MICRO_SAMPLES = 4096


@dataclass
class WindowFeatures:
    """Bản tổng kết chỉ số của một cặp coin trên một sàn trong một cửa sổ thời gian.

    Các trường trong `to_dict()` tuân thủ đúng hợp đồng `docs/data_contracts.md` mục 5,
    đồng thời bổ sung 3 chỉ số thống kê vi mô (`qty_entropy`, `buy_sell_alternation`,
    `interval_cv`) phục vụ phát hiện wash trading và chấm điểm mô hình ML.
    """

    exchange: str
    symbol: str
    base: str
    window_start_ms: int
    window_end_ms: int
    window_size_s: int
    trade_count: int
    volume_base: float
    volume_usd: float
    open: float
    high: float
    low: float
    close: float
    vwap: float
    price_change_pct: float
    taker_buy_ratio: float
    first_event_ms: int
    incomplete: bool = False
    qty_entropy: float = 0.0
    buy_sell_alternation: float = 0.0
    interval_cv: float = 1.0
    baseline_mean_usd: float = 0.0
    baseline_std_usd: float = 0.0
    volume_z: float = 0.0

    def attach_baseline(self, mean_usd: float, std_usd: float, volume_z: float) -> "WindowFeatures":
        """Gắn thông tin baseline và z-score sau khi cửa sổ đóng."""
        self.baseline_mean_usd = float(mean_usd)
        self.baseline_std_usd = float(std_usd)
        self.volume_z = float(volume_z)
        return self

    def to_dict(self) -> dict:
        """Xuất dict chuẩn JSON cho topic `features.symbol_1m` và trường `Alert.features`."""
        return {
            "exchange": self.exchange,
            "symbol": self.symbol,
            "window_start": ms_to_iso(self.window_start_ms),
            "window_end": ms_to_iso(self.window_end_ms),
            "window_size_s": self.window_size_s,
            "trade_count": self.trade_count,
            "volume_base": round(self.volume_base, 8),
            "volume_usd": round(self.volume_usd, 4),
            "open": self.open,
            "high": self.high,
            "low": self.low,
            "close": self.close,
            "vwap": round(self.vwap, 8),
            "price_change_pct": round(self.price_change_pct, 4),
            "taker_buy_ratio": round(self.taker_buy_ratio, 6),
            "baseline_mean_usd": round(self.baseline_mean_usd, 4),
            "baseline_std_usd": round(self.baseline_std_usd, 4),
            "volume_z": round(self.volume_z, 4),
            "incomplete": self.incomplete,
            "qty_entropy": round(self.qty_entropy, 6),
            "buy_sell_alternation": round(self.buy_sell_alternation, 6),
            "interval_cv": round(self.interval_cv, 6),
        }


def _qty_bucket(qty: float) -> str:
    """Làm tròn khối lượng về 4 chữ số có nghĩa để gom các lệnh robot gần hệt nhau.

    Ví dụ robot đặt 1000.0001 và 1000.0002 nhằm lách kiểm tra trùng khít tuyệt đối
    sẽ cùng rơi vào nhóm '1000', giúp entropy phát hiện được khối lượng lặp lại.
    """
    return f"{qty:.4g}"


class _WindowAccumulator:
    """Bộ tích lũy nội bộ cho một cửa sổ đang mở của `(exchange, symbol, window_size_s)`."""

    __slots__ = (
        "exchange",
        "symbol",
        "base",
        "window_start_ms",
        "window_end_ms",
        "window_size_s",
        "trade_count",
        "volume_base",
        "quote_volume_raw",
        "volume_usd",
        "taker_buy_usd",
        "taker_buy_base",
        "first_event_ms",
        "last_event_ms",
        "open_price",
        "high_price",
        "low_price",
        "close_price",
        "incomplete",
        "qty_counts",
        "micro_events",
        "_seq",
    )

    def __init__(
        self,
        exchange: str,
        symbol: str,
        base: str,
        window_start_ms: int,
        window_size_s: int,
        incomplete: bool = False,
    ) -> None:
        self.exchange = exchange
        self.symbol = symbol
        self.base = base
        self.window_start_ms = window_start_ms
        self.window_end_ms = window_start_ms + window_size_s * 1000
        self.window_size_s = window_size_s

        self.trade_count = 0
        self.volume_base = 0.0
        self.quote_volume_raw = 0.0
        self.volume_usd = 0.0
        self.taker_buy_usd = 0.0
        self.taker_buy_base = 0.0

        self.first_event_ms = 0
        self.last_event_ms = 0
        self.open_price = 0.0
        self.high_price = 0.0
        self.low_price = 0.0
        self.close_price = 0.0
        self.incomplete = incomplete

        self.qty_counts: PyCounter[str] = PyCounter()
        # Lưu (event_ts_ms, seq, is_buy) để sắp lại theo đúng event-time khi tính
        # xen kẽ mua/bán và độ đều khoảng cách thời gian, kể cả khi mạng làm lệch thứ tự.
        self.micro_events: list[tuple[int, int, bool]] = []
        self._seq = 0

    def add(self, trade: CanonicalTrade) -> None:
        ts = trade.event_ts_ms
        price = trade.price
        qty = trade.qty
        is_buy = trade.taker_side == "buy"

        if self.trade_count == 0:
            self.first_event_ms = ts
            self.last_event_ms = ts
            self.open_price = price
            self.high_price = price
            self.low_price = price
            self.close_price = price
        else:
            # Sắp OHLC theo đúng thứ tự event-time:
            # - Nếu một bản ghi đến trễ nhẹ (trong giới hạn watermark) có timestamp nhỏ hơn
            #   giao dịch đầu tiên đã thấy, nó mới chính là giá mở cửa thật sự.
            # - Nếu hai giao dịch có cùng mili-giây, giữ bản ghi đến trước làm open và bản ghi
            #   đến sau làm close (`ts >= self.last_event_ms`).
            if ts < self.first_event_ms:
                self.first_event_ms = ts
                self.open_price = price
            if ts >= self.last_event_ms:
                self.last_event_ms = ts
                self.close_price = price
            if price > self.high_price:
                self.high_price = price
            if price < self.low_price:
                self.low_price = price

        self.trade_count += 1
        self.volume_base += qty
        self.quote_volume_raw += price * qty
        if is_buy:
            self.taker_buy_base += qty

        # Hợp đồng mục 3 & 5: nếu `quote_qty_usd` là None (ví dụ cặp coin/BTC ở MVP
        # chưa quy đổi sang USD), ta bỏ qua phần cộng USD nhưng vẫn đếm trade và tính OHLC/VWAP.
        if trade.quote_qty_usd is not None:
            usd = float(trade.quote_qty_usd)
            self.volume_usd += usd
            if is_buy:
                self.taker_buy_usd += usd

        if getattr(trade, "incomplete", False):
            self.incomplete = True

        self.qty_counts[_qty_bucket(qty)] += 1
        if len(self.micro_events) < _MAX_MICRO_SAMPLES:
            self.micro_events.append((ts, self._seq, is_buy))
            self._seq += 1

    def finalize(self) -> WindowFeatures:
        vwap = self.quote_volume_raw / self.volume_base if self.volume_base > 0 else self.close_price
        price_change_pct = (
            ((self.close_price - self.open_price) / self.open_price) * 100.0
            if self.open_price > 0
            else 0.0
        )

        # Ưu tiên tỷ lệ taker buy tính theo trọng số USD; nếu cả cửa sổ không có giá trị USD
        # thì rơi về tỷ lệ theo khối lượng base để chỉ số vẫn hợp lệ trong [0, 1].
        if self.volume_usd > 0:
            raw_ratio = self.taker_buy_usd / self.volume_usd
        elif self.volume_base > 0:
            raw_ratio = self.taker_buy_base / self.volume_base
        else:
            raw_ratio = 0.0
        taker_buy_ratio = min(1.0, max(0.0, raw_ratio))

        qty_entropy = self._compute_qty_entropy()
        alternation, interval_cv = self._compute_micro_timing()

        return WindowFeatures(
            exchange=self.exchange,
            symbol=self.symbol,
            base=self.base,
            window_start_ms=self.window_start_ms,
            window_end_ms=self.window_end_ms,
            window_size_s=self.window_size_s,
            trade_count=self.trade_count,
            volume_base=self.volume_base,
            volume_usd=self.volume_usd,
            open=self.open_price,
            high=self.high_price,
            low=self.low_price,
            close=self.close_price,
            vwap=vwap,
            price_change_pct=price_change_pct,
            taker_buy_ratio=taker_buy_ratio,
            first_event_ms=self.first_event_ms,
            incomplete=self.incomplete,
            qty_entropy=qty_entropy,
            buy_sell_alternation=alternation,
            interval_cv=interval_cv,
        )

    def _compute_qty_entropy(self) -> float:
        if self.trade_count <= 1:
            return 0.0
        total = float(self.trade_count)
        entropy = 0.0
        for count in self.qty_counts.values():
            if count > 0:
                p = count / total
                entropy -= p * math.log2(p)
        return max(0.0, entropy)

    def _compute_micro_timing(self) -> tuple[float, float]:
        n = len(self.micro_events)
        if n < 2:
            return 0.0, 1.0

        ordered = sorted(self.micro_events, key=lambda item: (item[0], item[1]))

        flips = 0
        intervals: list[float] = []
        for idx in range(1, n):
            if ordered[idx][2] != ordered[idx - 1][2]:
                flips += 1
            intervals.append(float(ordered[idx][0] - ordered[idx - 1][0]))

        alternation = flips / float(n - 1)

        # Hệ số biến thiên CV = std / mean của khoảng cách thời gian giữa các lệnh:
        # - Giao dịch người thật (ngẫu nhiên kiểu Poisson) thường có CV ~ 1.0 hoặc lớn hơn.
        # - Robot đặt hẹn giờ đều tăm tắp (mỗi 2000ms một lệnh) có std ~ 0 => CV tiến về 0.
        mean_dt = sum(intervals) / len(intervals)
        if mean_dt <= 0.0:
            interval_cv = 0.0
        else:
            variance_dt = sum((dt - mean_dt) ** 2 for dt in intervals) / len(intervals)
            interval_cv = math.sqrt(variance_dt) / mean_dt

        return alternation, interval_cv


class TumblingWindowAggregator:
    """Bộ gom cửa sổ lật theo event-time cho nhiều độ rộng cửa sổ cùng lúc (mặc định 60s, 300s).

    Theo dõi `max_event_ts_seen` riêng cho từng cặp `(exchange, symbol)` để tránh bẫy:
    trong Kafka, mỗi cặp coin nằm trên partition khác nhau; nếu BTC chạy nhanh hơn PEPE
    vài phút lúc phát lại lịch sử, dùng chung một đồng hồ toàn cục sẽ vô tình đánh dấu
    dữ liệu hợp lệ của PEPE là đến muộn!
    """

    def __init__(
        self,
        window_sizes_s: Iterable[int] = (60, 300),
        watermark_seconds: int | None = None,
    ) -> None:
        sizes = tuple(sorted({int(s) for s in window_sizes_s}))
        if not sizes or any(s <= 0 for s in sizes):
            raise ValueError(f"window_sizes_s không hợp lệ: {window_sizes_s}")
        self.window_sizes_s: tuple[int, ...] = sizes
        self.watermark_seconds: int = (
            settings.watermark_seconds if watermark_seconds is None else int(watermark_seconds)
        )
        self.watermark_ms: int = max(0, self.watermark_seconds * 1000)

        # max_event_ts đã thấy cho từng (exchange, symbol)
        self._max_ts_by_key: dict[tuple[str, str], int] = {}
        # Các cửa sổ đang mở: (exchange, symbol) -> {(window_size_s, window_start_ms): _WindowAccumulator}
        self._open_windows: dict[tuple[str, str], dict[tuple[int, int], _WindowAccumulator]] = {}
        # Ghi nhận khoảng thời gian bị báo thiếu dữ liệu (gap trade_id) trước hoặc trong khi mở cửa sổ
        self._pending_gaps: dict[tuple[str, str], set[tuple[int, int]]] = {}

    def current_watermark_ms(self, exchange: str, symbol: str) -> int | None:
        """Trả về watermark hiện tại của `(exchange, symbol)`, hoặc `None` nếu chưa có sự kiện nào."""
        max_ts = self._max_ts_by_key.get((exchange, symbol))
        if max_ts is None:
            return None
        return max_ts - self.watermark_ms

    def max_event_ts_ms(self, exchange: str, symbol: str) -> int | None:
        return self._max_ts_by_key.get((exchange, symbol))

    def active_keys(self) -> list[tuple[str, str]]:
        return [key for key, buckets in self._open_windows.items() if buckets]

    def mark_gap(self, exchange: str, symbol: str, event_ts_ms: int) -> None:
        """Đánh dấu các cửa sổ chứa `event_ts_ms` là không đầy đủ (`incomplete=True`) do mất bản ghi."""
        key = (exchange, symbol)
        buckets = self._open_windows.get(key, {})
        gap_set = self._pending_gaps.setdefault(key, set())
        for size_s in self.window_sizes_s:
            w_start = floor_ms(event_ts_ms, size_s * 1000)
            acc = buckets.get((size_s, w_start))
            if acc is not None:
                acc.incomplete = True
            else:
                gap_set.add((size_s, w_start))

    def add_trade(self, trade: CanonicalTrade) -> tuple[list[WindowFeatures], bool]:
        """Đưa một giao dịch vào bộ gom cửa sổ.

        Trả về `(closed_windows, is_late)`:
        - Nếu giao dịch rơi vào ít nhất một cửa sổ đã khóa sổ (`window_end <= current_watermark`,
          đồng nghĩa `event_ts_ms < window_end <= current_watermark`), cờ `is_late` bật `True`
          để engine đẩy bản ghi sang `late.trades` và tăng bộ đếm trễ.
        - Những cửa sổ dài hơn (ví dụ 300s) nếu vẫn chưa khóa sổ thì vẫn nhận giao dịch bình thường.
        - Cuối cùng cập nhật `max_event_ts_seen` và đóng mọi cửa sổ có `window_end <= new_watermark`.
        """
        key = (trade.exchange, trade.symbol)
        ts = trade.event_ts_ms
        prev_watermark = self.current_watermark_ms(trade.exchange, trade.symbol)

        is_late = False
        buckets = self._open_windows.setdefault(key, {})
        gap_set = self._pending_gaps.get(key)

        for size_s in self.window_sizes_s:
            size_ms = size_s * 1000
            w_start = floor_ms(ts, size_ms)
            w_end = w_start + size_ms

            # Cửa sổ đã đóng khi watermark trước đó đã vượt qua (hoặc chạm) điểm kết thúc cửa sổ.
            if prev_watermark is not None and w_end <= prev_watermark:
                is_late = True
                continue

            w_key = (size_s, w_start)
            acc = buckets.get(w_key)
            if acc is None:
                had_gap = False
                if gap_set and w_key in gap_set:
                    had_gap = True
                    gap_set.discard(w_key)
                acc = _WindowAccumulator(
                    exchange=trade.exchange,
                    symbol=trade.symbol,
                    base=trade.base,
                    window_start_ms=w_start,
                    window_size_s=size_s,
                    incomplete=had_gap,
                )
                buckets[w_key] = acc
            acc.add(trade)

        prev_max = self._max_ts_by_key.get(key)
        if prev_max is None or ts > prev_max:
            self._max_ts_by_key[key] = ts

        new_watermark = self.current_watermark_ms(trade.exchange, trade.symbol)
        closed = self._close_ready_for_key(key, new_watermark) if new_watermark is not None else []
        return closed, is_late

    def advance_watermark(
        self,
        watermark_ms: int,
        exchange: str | None = None,
        symbol: str | None = None,
    ) -> list[WindowFeatures]:
        """Chủ động đẩy watermark lên mốc `watermark_ms` (dùng cho timer Flink hoặc khi luồng rảnh).

        Watermark chỉ tiến lên chứ không bao giờ lùi lại.
        """
        target_max_ts = watermark_ms + self.watermark_ms
        if exchange is not None and symbol is not None:
            keys = [(exchange, symbol)]
        else:
            keys = list(self._open_windows.keys())

        closed: list[WindowFeatures] = []
        for key in keys:
            prev_max = self._max_ts_by_key.get(key)
            if prev_max is None or target_max_ts > prev_max:
                self._max_ts_by_key[key] = target_max_ts
            eff_wm = self._max_ts_by_key[key] - self.watermark_ms
            closed.extend(self._close_ready_for_key(key, eff_wm))

        closed.sort(key=lambda wf: (wf.window_end_ms, wf.window_size_s, wf.exchange, wf.symbol))
        return closed

    def flush_all(self) -> list[WindowFeatures]:
        """Đóng toàn bộ các cửa sổ đang mở (dùng khi kết thúc file replay hoặc tắt tiến trình)."""
        closed: list[WindowFeatures] = []
        for key in list(self._open_windows.keys()):
            buckets = self._open_windows.get(key)
            if not buckets:
                continue
            max_end = max(acc.window_end_ms for acc in buckets.values())
            closed.extend(self.advance_watermark(max_end, exchange=key[0], symbol=key[1]))
        closed.sort(key=lambda wf: (wf.window_end_ms, wf.window_size_s, wf.exchange, wf.symbol))
        return closed

    def _close_ready_for_key(
        self,
        key: tuple[str, str],
        watermark_ms: int,
    ) -> list[WindowFeatures]:
        buckets = self._open_windows.get(key)
        if not buckets:
            return []

        ready_keys = [
            w_key for w_key, acc in buckets.items() if acc.window_end_ms <= watermark_ms
        ]
        if not ready_keys:
            return []

        # Sắp xếp theo thời điểm đóng và độ rộng cửa sổ để cửa sổ 60s luôn được xử lý
        # trước cửa sổ 300s kết thúc cùng thời điểm.
        ready_keys.sort(key=lambda wk: (buckets[wk].window_end_ms, wk[0]))
        closed = [buckets.pop(wk).finalize() for wk in ready_keys]
        return closed
