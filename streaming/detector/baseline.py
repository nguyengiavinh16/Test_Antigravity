"""
FILE: streaming/detector/baseline.py
THUỘC PHẦN: Người 3 – Phát hiện bất thường thời gian thực (Real-time Detection)

NÓ LÀM GÌ:
    Trả lời câu hỏi: "Mức giao dịch BÌNH THƯỜNG của đồng coin này vào khung giờ
    này là bao nhiêu USD, để biết hôm nay nó có tăng đột biến (z-score cao) hay không?"

    Hãy tưởng tượng việc đo lượng người vào siêu thị:
      - 100 người vào siêu thị lớn lúc 19h tối Chủ nhật là rất vắng.
      - Nhưng 100 người ùa vào một tiệm tạp hóa nhỏ lúc 3h sáng thứ Ba lại là
        chuyện cực kỳ bất thường!
    Vì vậy không thể đặt ngưỡng cứng "cứ trên 100.000 USD là pump", mà phải so
    với mức trung bình (`mean_usd`) và độ dao động bình thường (`std_usd`) của
    chính đồng coin đó. File này cung cấp 2 nguồn lấy "mức bình thường" (baseline):
      1. `RedisBaseline`: đọc kết quả thống kê 7 ngày cùng khung giờ trong tuần
         (`baseline:{exchange}:{symbol}:{hour_of_week}`) do job Batch Spark của
         Người 4 tính sẵn và ghi vào Redis, có bộ nhớ đệm (cache TTL) trong RAM.
      2. `OnlineBaseline`: phương án dự phòng tự học trực tuyến ngay trên luồng
         bằng trung bình trượt hàm mũ (EWMA) từ các cửa sổ vừa đi qua (KHÔNG tính
         cửa sổ hiện tại đang xét!), có giai đoạn khởi động tối thiểu N cửa sổ.
      3. `CombinedBaselineProvider`: ưu tiên dùng Redis nếu có; nếu Redis chưa có
         dữ liệu hoặc mất kết nối thì tự động chuyển sang `OnlineBaseline`.

VÌ SAO CẦN:
    - Tách biệt logic tra cứu để Detector vừa tận dụng được lịch sử 7 ngày từ
      Lakehouse (Cold path -> Hot path), vừa chạy độc lập ngon lành ở giai đoạn
      MVP hoặc trong môi trường test chưa bật Spark/Redis.
    - Chống lỗi chia cho 0 hoặc chia cho độ lệch chuẩn quá bé (`std floor`) khi
      một đồng coin nhỏ đi ngang suốt nhiều phút trước khi bị bơm giá.

ĐẦU VÀO / ĐẦU RA:
    - Đầu vào: `WindowFeatures` (chứa `exchange`, `symbol`, `window_start_ms`,
      `window_size_s`, `volume_usd`).
    - Đầu ra: `BaselineStats` và cập nhật trực tiếp `baseline_mean_usd`,
      `baseline_std_usd`, `volume_z` vào `WindowFeatures`.

CÁCH CHẠY:
    Được khởi tạo bên trong `DetectorEngine`. Chạy kiểm thử:
    `python -m pytest streaming/detector -q`

THUẬT NGỮ:
    - z-score (`volume_z`): đo xem volume hiện tại cao hơn trung bình bao nhiêu lần
      "độ lệch chuẩn": `(volume_usd - mean_usd) / effective_std`.
      Ví dụ trung bình 10.000 USD, độ lệch chuẩn 2.000 USD, hôm nay vọt lên
      38.000 USD => z-score = (38.000 - 10.000) / 2.000 = 14.0 (rất bất thường!).
    - Std floor (Sàn độ lệch chuẩn): quy ước `effective_std = max(std, 0.1 * mean, 1.0)`.
      Nếu 5 phút trước phút nào cũng khớp đúng 100 USD (`std = 0`), sàn sẽ giữ
      mẫu số ở `10 USD` thay vì `0`, tránh làm z-score nổ ra vô cùng vì nhiễu nhỏ.
    - EWMA (Exponentially Weighted Moving Average): trung bình trượt ưu tiên các
      phút gần đây hơn các phút đã xa, chỉ tốn đúng 3 con số bộ nhớ cho mỗi coin.
    - Hour of week (`0..167`): giờ thứ mấy trong tuần tính từ 00h thứ Hai UTC,
      giúp so sánh tối Chủ nhật tuần này với tối Chủ nhật tuần trước.
"""

from __future__ import annotations

import logging
import math
import time
from abc import ABC, abstractmethod
from dataclasses import dataclass
from typing import Any, Callable

from common.config import settings
from common.timeutils import hour_of_week
from streaming.detector.windows import WindowFeatures

log = logging.getLogger(__name__)


@dataclass(frozen=True)
class BaselineStats:
    """Thông số mức bình thường của một cặp coin tại một thời điểm."""

    mean_usd: float
    std_usd: float
    n: int
    source: str  # "redis" | "online" | "cold_start"


def compute_volume_z(volume_usd: float, mean_usd: float, std_usd: float) -> float:
    """Tính z-score của `volume_usd` với sàn bảo vệ mẫu số `max(std, 0.1*mean, 1 USD)`.

    Vì sao cần sàn `0.1 * mean` và `1.0 USD`:
    Một đồng coin ít thanh khoản có thể khớp đều đặn quanh 50 USD/phút làm `std`
    gần bằng 0. Nếu không đặt sàn, chỉ cần lên 55 USD (+5 USD) là z-score đã vọt
    lên hàng chục và báo động giả. Sàn `max(std, 0.1*mean, 1.0)` đảm bảo mức biến
    động phải thực sự đáng kể cả về tương đối lẫn tuyệt đối (tối thiểu vài USD).
    """
    effective_std = max(float(std_usd), 0.1 * abs(float(mean_usd)), 1.0)
    return (float(volume_usd) - float(mean_usd)) / effective_std


class BaselineProvider(ABC):
    """Giao diện chung cho mọi bộ cung cấp baseline."""

    @abstractmethod
    def get_baseline(
        self,
        exchange: str,
        symbol: str,
        window_start_ms: int,
        window_size_s: int = 60,
    ) -> BaselineStats | None:
        """Lấy thống kê baseline hiện có (KHÔNG tính cửa sổ hiện tại). Trả `None` nếu chưa đủ dữ liệu."""

    def observe(
        self,
        exchange: str,
        symbol: str,
        window_size_s: int,
        volume_usd: float,
    ) -> None:
        """Ghi nhận volume của cửa sổ vừa kiểm tra xong để cập nhật bộ nhớ trực tuyến (nếu có)."""

    def evaluate_and_update(self, wf: WindowFeatures) -> BaselineStats:
        """Tra baseline cho `wf`, tính `volume_z`, gắn vào `wf`, rồi mới cập nhật lịch sử trực tuyến."""
        stats = self.get_baseline(
            exchange=wf.exchange,
            symbol=wf.symbol,
            window_start_ms=wf.window_start_ms,
            window_size_s=wf.window_size_s,
        )
        if stats is None:
            wf.attach_baseline(mean_usd=0.0, std_usd=0.0, volume_z=0.0)
            result = BaselineStats(mean_usd=0.0, std_usd=0.0, n=0, source="cold_start")
        else:
            z = compute_volume_z(wf.volume_usd, stats.mean_usd, stats.std_usd)
            wf.attach_baseline(mean_usd=stats.mean_usd, std_usd=stats.std_usd, volume_z=z)
            result = stats

        # Bẫy quan trọng: chỉ cập nhật lịch sử SAU KHI đã tính z-score cho cửa sổ hiện tại,
        # và bỏ qua cửa sổ không có quy đổi USD (`volume_usd == 0` dù có giao dịch) để không
        # kéo tụt trung bình USD của coin đó về 0.
        if wf.volume_usd > 0.0:
            self.observe(wf.exchange, wf.symbol, wf.window_size_s, wf.volume_usd)
        return result


class RedisBaseline(BaselineProvider):
    """Đọc baseline lịch sử 7 ngày từ Redis key `baseline:{exchange}:{symbol}:{hour_of_week}`.

    Có cache trong RAM (mặc định TTL 300 giây cho kết quả tìm thấy và 30 giây cho
    key chưa tồn tại) để không phải hỏi mạng Redis ở từng cây nến đóng.
    """

    def __init__(
        self,
        redis_client: Any | None = None,
        redis_url: str | None = None,
        cache_ttl_s: float = 300.0,
        miss_ttl_s: float = 30.0,
        error_backoff_s: float = 15.0,
        min_samples: int = 1,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._client = redis_client
        self._redis_url = redis_url or settings.redis_url
        self._cache_ttl_s = float(cache_ttl_s)
        self._miss_ttl_s = float(miss_ttl_s)
        self._error_backoff_s = float(error_backoff_s)
        self._min_samples = max(1, int(min_samples))
        self._clock = clock

        # key -> (expire_monotonic, BaselineStats | None)
        self._cache: dict[str, tuple[float, BaselineStats | None]] = {}
        self._next_retry_at: float = 0.0

    def _get_client(self) -> Any | None:
        if self._client is not None:
            return self._client
        now = self._clock()
        if now < self._next_retry_at:
            return None
        try:
            import redis

            self._client = redis.Redis.from_url(
                self._redis_url,
                decode_responses=True,
                socket_connect_timeout=1.0,
                socket_timeout=1.0,
            )
            return self._client
        except Exception as exc:
            self._next_retry_at = now + self._error_backoff_s
            log.warning("Không khởi tạo được kết nối Redis cho baseline: %s", exc)
            return None

    def get_baseline(
        self,
        exchange: str,
        symbol: str,
        window_start_ms: int,
        window_size_s: int = 60,
    ) -> BaselineStats | None:
        how = hour_of_week(window_start_ms)
        redis_key = f"baseline:{exchange}:{symbol}:{how}"
        now = self._clock()

        cached = self._cache.get(redis_key)
        if cached is not None and now < cached[0]:
            base_1m = cached[1]
            return self._scale_for_window(base_1m, window_size_s) if base_1m is not None else None

        if now < self._next_retry_at:
            return None

        client = self._get_client()
        if client is None:
            return None

        try:
            raw = client.hgetall(redis_key)
        except Exception as exc:
            self._next_retry_at = now + self._error_backoff_s
            log.warning("Lỗi đọc Redis key %s (tạm ngưng thử lại %.0fs): %s", redis_key, self._error_backoff_s, exc)
            return None

        if not raw:
            self._cache[redis_key] = (now + self._miss_ttl_s, None)
            return None

        # Hỗ trợ cả trường hợp client trả bytes lẫn str.
        decoded = {
            (k.decode("utf-8") if isinstance(k, bytes) else str(k)): (
                v.decode("utf-8") if isinstance(v, bytes) else v
            )
            for k, v in raw.items()
        }

        try:
            mean_1m = float(decoded["mean_usd"])
            std_1m = float(decoded["std_usd"])
            n = int(float(decoded.get("n", self._min_samples)))
        except (KeyError, TypeError, ValueError) as exc:
            log.warning("Dữ liệu Redis baseline hỏng tại key %s: %s", redis_key, exc)
            self._cache[redis_key] = (now + self._miss_ttl_s, None)
            return None

        if n < self._min_samples or mean_1m < 0 or std_1m < 0:
            self._cache[redis_key] = (now + self._miss_ttl_s, None)
            return None

        stats_1m = BaselineStats(mean_usd=mean_1m, std_usd=std_1m, n=n, source="redis")
        self._cache[redis_key] = (now + self._cache_ttl_s, stats_1m)
        return self._scale_for_window(stats_1m, window_size_s)

    @staticmethod
    def _scale_for_window(stats_1m: BaselineStats, window_size_s: int) -> BaselineStats:
        """Quy đổi baseline 1 phút từ Spark sang độ rộng cửa sổ bất kỳ (ví dụ 300s = 5 phút).

        Tổng của k phút độc lập có kỳ vọng gấp `k` lần và độ lệch chuẩn gấp `sqrt(k)` lần.
        """
        if window_size_s == 60:
            return stats_1m
        scale = max(window_size_s / 60.0, 1e-6)
        return BaselineStats(
            mean_usd=stats_1m.mean_usd * scale,
            std_usd=stats_1m.std_usd * math.sqrt(scale),
            n=stats_1m.n,
            source=stats_1m.source,
        )


@dataclass
class _EwmaState:
    mean: float = 0.0
    var: float = 0.0
    m2: float = 0.0  # tổng bình phương độ lệch cho thuật toán Welford trong pha khởi động
    n: int = 0


class OnlineBaseline(BaselineProvider):
    """Baseline tự học trực tuyến theo từng `(exchange, symbol, window_size_s)`.

    Cách hoạt động:
    - Trong `min_windows` cửa sổ đầu tiên (pha khởi động / warm-up): tích lũy trung bình
      và phương sai chính xác theo công thức Welford để không bị lệch về giá trị đầu tiên.
      Khi số cửa sổ đã quan sát `< min_windows`, `get_baseline()` trả `None` (chưa đủ tự tin
      để bắt lỗi bất thường).
    - Từ sau `min_windows`: cập nhật theo trung bình/phương sai trượt hàm mũ (EWMA với hệ số
      làm mượt `alpha`), giúp baseline tự thích nghi khi thị trường sôi động dần lên theo giờ.
    """

    def __init__(self, alpha: float = 0.2, min_windows: int = 5) -> None:
        if not (0.0 < alpha <= 1.0):
            raise ValueError(f"alpha phải nằm trong (0, 1], nhận: {alpha}")
        if min_windows < 1:
            raise ValueError(f"min_windows phải >= 1, nhận: {min_windows}")
        self.alpha = float(alpha)
        self.min_windows = int(min_windows)
        self._states: dict[tuple[str, str, int], _EwmaState] = {}

    def get_baseline(
        self,
        exchange: str,
        symbol: str,
        window_start_ms: int,
        window_size_s: int = 60,
    ) -> BaselineStats | None:
        state = self._states.get((exchange, symbol, window_size_s))
        if state is None or state.n < self.min_windows:
            return None
        return BaselineStats(
            mean_usd=state.mean,
            std_usd=math.sqrt(max(0.0, state.var)),
            n=state.n,
            source="online",
        )

    def observe(
        self,
        exchange: str,
        symbol: str,
        window_size_s: int,
        volume_usd: float,
    ) -> None:
        x = float(volume_usd)
        if x < 0.0:
            return
        key = (exchange, symbol, window_size_s)
        state = self._states.get(key)
        if state is None:
            self._states[key] = _EwmaState(mean=x, var=0.0, m2=0.0, n=1)
            return

        if state.n < self.min_windows:
            # Pha warm-up: cập nhật Welford để ngay khi chạm ngưỡng `min_windows`,
            # trung bình và phương sai phản ánh đúng toàn bộ N cửa sổ khởi động.
            state.n += 1
            delta = x - state.mean
            state.mean += delta / state.n
            delta2 = x - state.mean
            state.m2 += delta * delta2
            state.var = state.m2 / state.n
        else:
            # Pha ổn định: cập nhật EWMA (công thức Finch 2009 cho phương sai trượt hàm mũ).
            state.n += 1
            diff = x - state.mean
            state.mean = (1.0 - self.alpha) * state.mean + self.alpha * x
            state.var = (1.0 - self.alpha) * (state.var + self.alpha * diff * diff)


class CombinedBaselineProvider(BaselineProvider):
    """Kết hợp `RedisBaseline` (ưu tiên) và `OnlineBaseline` (dự phòng khi thiếu/mất Redis).

    Dù Redis đang có dữ liệu, bộ `OnlineBaseline` bên dưới vẫn âm thầm học theo từng cửa sổ
    đóng (`observe`) để nếu Redis bỗng nhiên chập chờn hoặc sang giờ mới chưa kịp chạy batch,
    phương án dự phòng đã "nóng máy" sẵn, không bị rơi về trạng thái mù thông tin.
    """

    def __init__(
        self,
        redis_baseline: RedisBaseline | None = None,
        online_baseline: OnlineBaseline | None = None,
    ) -> None:
        self.redis_baseline = redis_baseline or RedisBaseline()
        self.online_baseline = online_baseline or OnlineBaseline()

    def get_baseline(
        self,
        exchange: str,
        symbol: str,
        window_start_ms: int,
        window_size_s: int = 60,
    ) -> BaselineStats | None:
        redis_stats = self.redis_baseline.get_baseline(
            exchange=exchange,
            symbol=symbol,
            window_start_ms=window_start_ms,
            window_size_s=window_size_s,
        )
        if redis_stats is not None:
            return redis_stats
        return self.online_baseline.get_baseline(
            exchange=exchange,
            symbol=symbol,
            window_start_ms=window_start_ms,
            window_size_s=window_size_s,
        )

    def observe(
        self,
        exchange: str,
        symbol: str,
        window_size_s: int,
        volume_usd: float,
    ) -> None:
        self.online_baseline.observe(exchange, symbol, window_size_s, volume_usd)
