"""
FILE: streaming/detector/rules.py
THUỘC PHẦN: Người 3 – Phát hiện bất thường thời gian thực (Real-time Detection)

NÓ LÀM GÌ:
    Bộ "luật giám sát" chấm điểm từng cửa sổ giao dịch để bắt 4 mẫu thao túng:
      1. `PumpRule` (MVP – Bơm giá): bắt thời điểm một nhóm đồng loạt mua vét làm
         khối lượng nổ vọt (`volume_z` cao), giá dựng đứng (`price_change_pct` lớn),
         đa số là lệnh mua chủ động khớp thẳng vào bảng giá (`taker_buy_ratio` cao).
      2. `DumpRule` (MVP – Xả hàng): sau khi coin vừa bị nghi bơm giá trong vòng
         30 phút, bắt khoảnh khắc nhóm tổ chức bán tháo làm giá sập mạnh trong 1 nến
         hoặc bốc hơi hơn 30% so với đỉnh của hồ sơ (`DUMP_PHASE`).
      3. `WashTradingRule` (Nâng cao – Giao dịch tự khớp tạo thanh khoản giả):
         khối lượng tăng đột biến nhưng giá gần như đứng im (`|price_change| < 0.5%`),
         kích thước lệnh lặp đi lặp lại (`qty_entropy` thấp) và nhịp gõ lệnh đều
         như máy đếm nhịp (`interval_cv` thấp).
      4. `CrossVenueRule` (Nâng cao – Lệch liên sàn): đặt các sàn cạnh nhau trong
         cùng một khung giờ cho cùng một đồng coin (`base`); nếu một sàn tự nhiên
         chiếm trọn tỷ trọng volume bất thường so với thói quen của chính nó, hoặc
         % thay đổi giá lệch quá 10 điểm % so với sàn khác -> báo `CROSS_VENUE_DIVERGENCE`.

    Mỗi điều kiện thỏa mãn đều sinh ra một đối tượng `Reason` viết bằng tiếng Việt
    dễ đọc cho điều tra viên (ví dụ: "Volume gấp 14.2 độ lệch chuẩn...").

VÌ SAO CẦN:
    - Brief mục 5 nhấn mạnh: "Một alert không có lý do thì vô dụng với người điều tra".
      Luật tường minh giúp giải thích chính xác vì sao hệ thống báo động, đồng thời
      làm nền tảng vững chắc trước khi ghép thêm mô hình học máy (ML).
    - Xử lý riêng nhóm vốn hóa lớn (`tier == "large"` như BTC, ETH): thay vì bỏ qua
      hoàn toàn (có thể lọt các vụ flash-pump cục bộ trên sàn phụ), ta siết ngưỡng
      gấp đôi (`×2`) để tránh báo nhầm các nhịp biến động vĩ mô bình thường.

ĐẦU VÀO / ĐẦU RA:
    - Đầu vào: `WindowFeatures`, nhóm vốn hóa `tier`, trạng thái `CaseState`, cùng
      bằng chứng bổ sung (ví rủi ro nạp tiền vào sàn, lệch liên sàn).
    - Đầu ra: `RuleMatch` (chứa `alert_type`, `risk_score` trong đoạn `[0, 1]`,
      danh sách `Reason` tiếng Việt, và cửa sổ đích gây ra cảnh báo).

CÁCH CHẠY:
    Được gọi bởi `DetectorEngine`. Chạy test:
    `python -m pytest streaming/detector -q`

THUẬT NGỮ:
    - Taker buy ratio: tỷ trọng USD của người mua chủ động (chấp nhận mua ngay giá
      đang chào bán) trên tổng volume USD. Khi nhóm pump hô hào mua gấp, chỉ số
      này thường vọt lên trên 75%–95%.
    - Normalized margin (Biên độ vượt ngưỡng chuẩn hóa): đổi mức vượt ngưỡng thô
      về thang `[0, 1)` theo công thức bão hòa `du / (du + nguong)` để điểm rủi ro
      tăng mượt, không bao giờ vượt quá 1.0 dù coin tăng 500%.
    - Drawdown (Mức sụt giảm từ đỉnh): `(peak_price - close) / peak_price * 100%`.
"""

from __future__ import annotations

import statistics
from collections import OrderedDict
from dataclasses import dataclass
from typing import TYPE_CHECKING

from common.config import settings
from common.schemas import Reason
from streaming.detector.cases import CaseState
from streaming.detector.windows import WindowFeatures

if TYPE_CHECKING:
    from streaming.detector.enrich import RiskyInflow


def _clamp01(value: float) -> float:
    return min(1.0, max(0.0, float(value)))


def _saturating_margin(value: float, threshold: float) -> float:
    """Đổi phần vượt ngưỡng `value - threshold` sang thang `[0, 1)` một cách mượt mà."""
    excess = max(0.0, value - threshold)
    scale = max(abs(threshold), 1e-6)
    return excess / (excess + scale)


@dataclass
class RuleMatch:
    """Kết quả khi một luật phát hiện mẫu đáng ngờ."""

    alert_type: str
    risk_score: float
    reasons: list[Reason]
    target_wf: WindowFeatures | None = None


class PumpRule:
    """Luật phát hiện bơm giá (Pump) theo mục 5.1 của Project Brief.

    Quy ước xử lý nhóm vốn hóa lớn (`tier == "large"` như BTC, ETH, SOL):
    - Với coin `small`, `mid` hoặc `unknown`: áp dụng trực tiếp ngưỡng chuẩn từ cấu hình
      (`volume_z > 5.0`, `price_change_pct > 15.0%`, `taker_buy_ratio > 0.75`).
    - Với coin `large`: KHÔNG bỏ qua hoàn toàn mà yêu cầu ngưỡng khắt khe gấp đôi (`×2`):
      `volume_z > 10.0`, `price_change_pct > 30.0%`. Riêng `taker_buy_ratio` là tỷ lệ nằm
      trong `[0, 1]` (nếu nhân đôi `0.75 * 2 = 1.5` sẽ vô nghiệm!), nên "khắt khe gấp đôi"
      được tính bằng cách cắt một nửa phần phe bán còn lại:
      `1 - (1 - 0.75) / 2 = 0.875` (tức phe mua chủ động phải chiếm trên 87.5%).
    """

    def __init__(
        self,
        volume_z_threshold: float | None = None,
        price_change_pct_threshold: float | None = None,
        taker_buy_ratio_threshold: float | None = None,
        large_cap_multiplier: float = 2.0,
    ) -> None:
        self.volume_z_threshold = (
            settings.rule_volume_z if volume_z_threshold is None else float(volume_z_threshold)
        )
        self.price_change_pct_threshold = (
            settings.rule_price_change_pct
            if price_change_pct_threshold is None
            else float(price_change_pct_threshold)
        )
        self.taker_buy_ratio_threshold = (
            settings.rule_taker_buy_ratio
            if taker_buy_ratio_threshold is None
            else float(taker_buy_ratio_threshold)
        )
        self.large_cap_multiplier = max(1.0, float(large_cap_multiplier))

    def effective_thresholds(self, tier: str) -> tuple[float, float, float]:
        """Trả về bộ 3 ngưỡng `(vol_z, price_pct, taker_ratio)` áp cho `tier`."""
        if tier == "large":
            mult = self.large_cap_multiplier
            eff_vol_z = self.volume_z_threshold * mult
            eff_price = self.price_change_pct_threshold * mult
            # Chia nhỏ phần bù (1 - ratio) cho mult để ngưỡng luôn nằm gọn trong (0, 1).
            eff_taker = 1.0 - (1.0 - self.taker_buy_ratio_threshold) / mult
            return eff_vol_z, eff_price, min(0.98, eff_taker)
        return (
            self.volume_z_threshold,
            self.price_change_pct_threshold,
            self.taker_buy_ratio_threshold,
        )

    def is_candidate(self, wf: WindowFeatures, tier: str = "unknown") -> bool:
        """Kiểm tra nhanh 3 điều kiện cốt lõi trước khi tra cứu thêm bằng chứng từ Redis."""
        eff_vol_z, eff_price, eff_taker = self.effective_thresholds(tier)
        return (
            wf.volume_z > eff_vol_z
            and wf.price_change_pct > eff_price
            and wf.taker_buy_ratio > eff_taker
        )

    def evaluate(
        self,
        wf: WindowFeatures,
        tier: str = "unknown",
        risky_inflows: list["RiskyInflow"] | None = None,
        cross_venue_reason: Reason | None = None,
        has_recent_news: bool | None = None,
    ) -> RuleMatch | None:
        eff_vol_z, eff_price, eff_taker = self.effective_thresholds(tier)
        if not (
            wf.volume_z > eff_vol_z
            and wf.price_change_pct > eff_price
            and wf.taker_buy_ratio > eff_taker
        ):
            return None

        reasons: list[Reason] = [
            Reason(
                code="VOLUME_Z",
                value=round(wf.volume_z, 2),
                threshold=round(eff_vol_z, 2),
                text=(
                    f"Volume gấp {wf.volume_z:.1f} độ lệch chuẩn so với bình thường "
                    f"(ngưỡng {eff_vol_z:.1f})"
                ),
            ),
            Reason(
                code="PRICE_CHANGE",
                value=round(wf.price_change_pct, 2),
                threshold=round(eff_price, 2),
                text=(
                    f"Giá tăng {wf.price_change_pct:.1f}% trong {wf.window_size_s}s "
                    f"(ngưỡng {eff_price:.1f}%)"
                ),
            ),
            Reason(
                code="TAKER_BUY_RATIO",
                value=round(wf.taker_buy_ratio, 4),
                threshold=round(eff_taker, 4),
                text=(
                    f"Tỷ lệ mua chủ động (taker buy) đạt {wf.taker_buy_ratio * 100:.1f}% "
                    f"(ngưỡng {eff_taker * 100:.1f}%)"
                ),
            ),
        ]

        if tier in ("small", "mid", "unknown"):
            reasons.append(
                Reason(
                    code="COIN_TIER",
                    value=tier,
                    threshold="small/mid",
                    text=f"Coin thuộc nhóm vốn hóa '{tier}', thanh khoản mỏng dễ bị bơm giá",
                )
            )
        else:
            reasons.append(
                Reason(
                    code="LARGE_CAP_STRICT_MATCH",
                    value=tier,
                    threshold=f"x{self.large_cap_multiplier:.1f}",
                    text="Coin vốn hóa lớn vẫn vượt qua bộ ngưỡng khắt khe gấp đôi",
                )
            )

        # Kết hợp các biên độ vượt ngưỡng đã chuẩn hóa về [0, 1].
        m_vol = _saturating_margin(wf.volume_z, eff_vol_z)
        m_price = _saturating_margin(wf.price_change_pct, eff_price)
        m_taker = _clamp01((wf.taker_buy_ratio - eff_taker) / max(1.0 - eff_taker, 1e-6))

        weighted_margin = 0.40 * m_vol + 0.40 * m_price + 0.20 * m_taker
        tier_bonus = 0.03 if tier == "small" else (0.015 if tier in ("mid", "unknown") else 0.0)
        score = 0.52 + 0.34 * weighted_margin + tier_bonus

        # Điểm cộng bằng chứng on-chain: dòng tiền từ ví rủi ro vừa chảy vào sàn trước đợt pump.
        if risky_inflows:
            max_wallet_risk = max(item.risk for item in risky_inflows)
            total_inflow_usd = sum(item.usd for item in risky_inflows)
            score += min(0.08, 0.08 * _clamp01(max_wallet_risk))
            reasons.append(
                Reason(
                    code="FUNDING_FROM_RISKY_WALLETS",
                    value=round(max_wallet_risk, 4),
                    threshold=0.5,
                    text=(
                        f"Phát hiện {len(risky_inflows)} khoản nạp đáng ngờ (tổng "
                        f"{total_inflow_usd:,.0f} USD, rủi ro ví tối đa {max_wallet_risk:.2f}) "
                        f"vào sàn {wf.exchange} ngay trước đợt tăng giá"
                    ),
                )
            )

        # Điểm cộng bằng chứng lệch liên sàn (nếu cửa sổ cùng thời điểm ở sàn khác đã đóng).
        if cross_venue_reason is not None:
            score += 0.05
            reasons.append(cross_venue_reason)

        # Ngữ cảnh tin tức GDELT: không có tin tức đi kèm làm tăng nghi vấn thao túng;
        # ngược lại nếu có tin thật thì giảm nhẹ điểm rủi ro để tránh báo nhầm.
        if has_recent_news is False:
            score += 0.04
            reasons.append(
                Reason(
                    code="NO_NEWS",
                    value=0,
                    threshold=1,
                    text=f"Không ghi nhận tin tức GDELT liên quan tới {wf.base} quanh thời điểm tăng giá",
                )
            )
        elif has_recent_news is True:
            score = max(0.0, score - 0.06)
            reasons.append(
                Reason(
                    code="NEWS_CONTEXT",
                    value=1,
                    threshold=1,
                    text=f"Có tin tức GDELT nhắc tới {wf.base} (có thể là biến động theo tin thật)",
                )
            )

        return RuleMatch(
            alert_type="PUMP_SUSPECTED",
            risk_score=_clamp01(score),
            reasons=reasons,
            target_wf=wf,
        )


class DumpRule:
    """Luật phát hiện pha xả hàng (`DUMP_PHASE`) nối tiếp một hồ sơ `PUMP_SUSPECTED`.

    Kích hoạt khi hồ sơ pump của cặp đó vẫn mở (trong vòng 30 phút) VÀ thỏa ít nhất
    một trong hai dấu hiệu sập giá:
      - Giá trong cửa sổ rơi mạnh hơn `dump_drop_pct_threshold` (mặc định `< -20%`).
      - Hoặc giá đóng cửa đã bốc hơi hơn `drawdown_pct_threshold` (mặc định `> 30%`)
        so với đỉnh giá cao nhất của case (kèm nến đang giảm `price_change_pct < 0`).
    """

    def __init__(
        self,
        dump_drop_pct_threshold: float | None = None,
        drawdown_pct_threshold: float = 30.0,
    ) -> None:
        self.dump_drop_pct_threshold = (
            settings.rule_dump_drop_pct
            if dump_drop_pct_threshold is None
            else float(dump_drop_pct_threshold)
        )
        self.drawdown_pct_threshold = abs(float(drawdown_pct_threshold))

    def evaluate(
        self,
        wf: WindowFeatures,
        open_case: CaseState | None,
    ) -> RuleMatch | None:
        if open_case is None or not open_case.has_pump:
            return None

        effective_peak = max(open_case.peak_price, wf.high)
        drawdown_pct = (
            ((effective_peak - wf.close) / effective_peak) * 100.0
            if effective_peak > 0
            else 0.0
        )

        sharp_candle_drop = wf.price_change_pct < self.dump_drop_pct_threshold
        deep_drawdown = drawdown_pct > self.drawdown_pct_threshold and wf.price_change_pct < 0.0

        # Tránh báo lặp `DUMP_PHASE` ở mọi phút đi ngang sau khi giá đã sập xong:
        # nếu case đã từng báo DUMP_PHASE, chỉ báo thêm khi có một cú sập nến mới thật mạnh.
        if open_case.has_dump and not sharp_candle_drop:
            return None

        if not (sharp_candle_drop or deep_drawdown):
            return None

        reasons: list[Reason] = []
        m_drop = 0.0
        m_dd = 0.0

        if sharp_candle_drop:
            abs_drop = abs(wf.price_change_pct)
            abs_thresh = abs(self.dump_drop_pct_threshold)
            m_drop = _saturating_margin(abs_drop, abs_thresh)
            reasons.append(
                Reason(
                    code="DUMP_PRICE_DROP",
                    value=round(wf.price_change_pct, 2),
                    threshold=round(self.dump_drop_pct_threshold, 2),
                    text=(
                        f"Giá sập {abs_drop:.1f}% trong {wf.window_size_s}s sau khi bơm giá "
                        f"(ngưỡng {self.dump_drop_pct_threshold:.1f}%)"
                    ),
                )
            )

        if deep_drawdown or (sharp_candle_drop and drawdown_pct > 10.0):
            m_dd = _saturating_margin(drawdown_pct, self.drawdown_pct_threshold)
            reasons.append(
                Reason(
                    code="DRAWDOWN_FROM_PEAK",
                    value=round(drawdown_pct, 2),
                    threshold=round(self.drawdown_pct_threshold, 2),
                    text=(
                        f"Giá giảm {drawdown_pct:.1f}% so với đỉnh hồ sơ "
                        f"({effective_peak:.6g} -> {wf.close:.6g})"
                    ),
                )
            )

        score = 0.62 + 0.34 * max(m_drop, m_dd)
        return RuleMatch(
            alert_type="DUMP_PHASE",
            risk_score=_clamp01(score),
            reasons=reasons,
            target_wf=wf,
        )


class WashTradingRule:
    """Luật phát hiện giao dịch tự khớp tạo volume ảo (`WASH_TRADING_SUSPECTED`).

    Dấu hiệu kết hợp:
      1. `trade_count >= min_trade_count` (đủ mẫu thống kê trong cửa sổ).
      2. `volume_z > volume_z_threshold` (khối lượng vọt cao bất thường).
      3. `|price_change_pct| < max_abs_price_change_pct` (mặc định `< 0.5%`, giá đứng im).
      4. `qty_entropy < max_qty_entropy` (khối lượng lệnh lặp lại ít giá trị).
      5. `interval_cv < max_interval_cv` (khoảng cách giữa các lệnh đều đặn như hẹn giờ).
    """

    def __init__(
        self,
        volume_z_threshold: float | None = None,
        max_abs_price_change_pct: float = 0.5,
        max_qty_entropy: float = 1.5,
        max_interval_cv: float = 0.5,
        min_trade_count: int = 10,
        alternation_bonus_threshold: float = 0.70,
    ) -> None:
        self.volume_z_threshold = (
            settings.rule_volume_z if volume_z_threshold is None else float(volume_z_threshold)
        )
        self.max_abs_price_change_pct = abs(float(max_abs_price_change_pct))
        self.max_qty_entropy = float(max_qty_entropy)
        self.max_interval_cv = float(max_interval_cv)
        self.min_trade_count = max(2, int(min_trade_count))
        self.alternation_bonus_threshold = float(alternation_bonus_threshold)

    def evaluate(self, wf: WindowFeatures) -> RuleMatch | None:
        abs_price_chg = abs(wf.price_change_pct)
        if wf.trade_count < self.min_trade_count:
            return None
        if not (
            wf.volume_z > self.volume_z_threshold
            and abs_price_chg < self.max_abs_price_change_pct
            and wf.qty_entropy < self.max_qty_entropy
            and wf.interval_cv < self.max_interval_cv
        ):
            return None

        reasons: list[Reason] = [
            Reason(
                code="VOLUME_Z",
                value=round(wf.volume_z, 2),
                threshold=round(self.volume_z_threshold, 2),
                text=(
                    f"Volume tăng đột biến ({wf.volume_z:.1f} độ lệch chuẩn) "
                    f"nhưng không tạo chuyển động giá thực"
                ),
            ),
            Reason(
                code="FLAT_PRICE",
                value=round(wf.price_change_pct, 4),
                threshold=round(self.max_abs_price_change_pct, 4),
                text=(
                    f"Biến động giá gần như bằng không ({wf.price_change_pct:+.2f}%, "
                    f"biên cho phép ±{self.max_abs_price_change_pct:.2f}%)"
                ),
            ),
            Reason(
                code="LOW_QTY_ENTROPY",
                value=round(wf.qty_entropy, 4),
                threshold=round(self.max_qty_entropy, 4),
                text=(
                    f"Khối lượng lệnh lặp lại bất thường (entropy = {wf.qty_entropy:.2f} bit < "
                    f"{self.max_qty_entropy:.2f} bit trên {wf.trade_count} lệnh)"
                ),
            ),
            Reason(
                code="REGULAR_TRADE_INTERVALS",
                value=round(wf.interval_cv, 4),
                threshold=round(self.max_interval_cv, 4),
                text=(
                    f"Khoảng cách thời gian giữa các lệnh đều như máy "
                    f"(CV = {wf.interval_cv:.2f} < {self.max_interval_cv:.2f})"
                ),
            ),
        ]

        m_vol = _saturating_margin(wf.volume_z, self.volume_z_threshold)
        m_ent = _clamp01((self.max_qty_entropy - wf.qty_entropy) / max(self.max_qty_entropy, 1e-6))
        m_cv = _clamp01((self.max_interval_cv - wf.interval_cv) / max(self.max_interval_cv, 1e-6))
        score = 0.55 + 0.32 * (0.4 * m_vol + 0.35 * m_ent + 0.25 * m_cv)

        if wf.buy_sell_alternation >= self.alternation_bonus_threshold:
            score += 0.08
            reasons.append(
                Reason(
                    code="BUY_SELL_ALTERNATION",
                    value=round(wf.buy_sell_alternation, 4),
                    threshold=round(self.alternation_bonus_threshold, 4),
                    text=(
                        f"Lệnh mua và bán đảo chiều luân phiên liên tục "
                        f"({wf.buy_sell_alternation * 100:.1f}% cặp lệnh liên tiếp)"
                    ),
                )
            )

        return RuleMatch(
            alert_type="WASH_TRADING_SUSPECTED",
            risk_score=_clamp01(score),
            reasons=reasons,
            target_wf=wf,
        )


class CrossVenueRule:
    """Luật so sánh chéo cùng một đồng coin (`base`) giữa nhiều sàn trong cùng cửa sổ.

    Phát hiện hai dạng bất thường liên sàn:
      1. Lệch biến động giá: `% thay đổi giá` của một sàn lệch quá `price_divergence_pct_pts`
         (mặc định 10 điểm %) so với trung vị các sàn còn lại trong cùng phút.
      2. Đột biến thị phần volume: tỷ trọng USD của một sàn trong cửa sổ cao vượt trội
         so với mức thị phần quen thuộc (EWMA) của chính sàn đó (tăng thêm tối thiểu
         `share_jump_threshold` và gấp ít nhất `min_share_ratio` lần bình thường).
    """

    def __init__(
        self,
        price_divergence_pct_pts: float = 10.0,
        share_jump_threshold: float = 0.35,
        min_share_ratio: float = 2.0,
        min_history_windows: int = 5,
        alpha: float = 0.2,
        min_total_usd: float = 100.0,
        max_cached_windows: int = 256,
    ) -> None:
        self.price_divergence_pct_pts = float(price_divergence_pct_pts)
        self.share_jump_threshold = float(share_jump_threshold)
        self.min_share_ratio = float(min_share_ratio)
        self.min_history_windows = max(2, int(min_history_windows))
        self.alpha = float(alpha)
        self.min_total_usd = float(min_total_usd)
        self.max_cached_windows = max(32, int(max_cached_windows))

        # (base, window_start_ms, window_size_s) -> {exchange: WindowFeatures}
        self._windows: OrderedDict[tuple[str, int, int], dict[str, WindowFeatures]] = OrderedDict()
        # Đánh dấu các cửa sổ đã cập nhật lịch sử tỷ trọng và các sàn đã phát alert để không lặp
        self._share_recorded: set[tuple[str, int, int, frozenset[str]]] = set()
        self._alerted: set[tuple[str, str, int, int]] = set()
        # (base, window_size_s, frozenset_venues) -> (count, {exchange: usual_share})
        self._usual_shares: dict[tuple[str, int, frozenset[str]], tuple[int, dict[str, float]]] = {}

    def record_window(self, wf: WindowFeatures) -> None:
        """Lưu kết quả cửa sổ của một sàn để sẵn sàng đối chiếu với các sàn khác."""
        w_key = (wf.base, wf.window_start_ms, wf.window_size_s)
        venues = self._windows.get(w_key)
        if venues is None:
            venues = {}
            self._windows[w_key] = venues
            while len(self._windows) > self.max_cached_windows:
                ev_key, _ = self._windows.popitem(last=False)
                self._evict_state_for_window(ev_key)
        venues[wf.exchange] = wf

    def _evict_state_for_window(self, w_key: tuple[str, int, int]) -> None:
        """Dọn dẹp `_share_recorded` và `_alerted` tương ứng cửa sổ bị đẩy khỏi cache để tránh rò rỉ RAM."""
        ev_base, ev_ts, ev_size = w_key
        self._share_recorded = {
            item for item in self._share_recorded if not (item[0] == ev_base and item[1] == ev_ts and item[2] == ev_size)
        }
        self._alerted = {
            item for item in self._alerted if not (item[2] == ev_ts and item[3] == ev_size and item[1].startswith(f"{ev_base}-"))
        }
        max_aux = self.max_cached_windows * 8
        if len(self._share_recorded) > max_aux:
            self._share_recorded = set(list(self._share_recorded)[-self.max_cached_windows :])
        if len(self._alerted) > max_aux:
            self._alerted = set(list(self._alerted)[-self.max_cached_windows :])

    def check_bonus_reason(self, wf: WindowFeatures) -> Reason | None:
        """Kiểm tra nhanh xem `wf` có đang lệch mạnh với các sàn khác đã chốt cùng cửa sổ không
        (dùng làm bằng chứng cộng điểm ngay trong `PumpRule`).
        """
        venues = self._windows.get((wf.base, wf.window_start_ms, wf.window_size_s))
        if not venues or len(venues) < 2:
            return None
        peers = [peer for ex, peer in venues.items() if ex != wf.exchange]
        if not peers:
            return None
        peer_median_chg = statistics.median(p.price_change_pct for p in peers)
        diff_pts = abs(wf.price_change_pct - peer_median_chg)
        if diff_pts > self.price_divergence_pct_pts:
            return Reason(
                code="CROSS_VENUE_DIVERGENCE",
                value=round(diff_pts, 2),
                threshold=round(self.price_divergence_pct_pts, 2),
                text=(
                    f"Giá {wf.base} trên {wf.exchange} ({wf.price_change_pct:+.1f}%) lệch "
                    f"{diff_pts:.1f} điểm % so với sàn khác ({peer_median_chg:+.1f}%)"
                ),
            )
        return None

    def evaluate_window_group(
        self,
        base: str,
        window_start_ms: int,
        window_size_s: int,
    ) -> list[RuleMatch]:
        """Đánh giá nhóm các sàn của `base` tại `(window_start_ms, window_size_s)`."""
        w_key = (base, window_start_ms, window_size_s)
        venues = self._windows.get(w_key)
        if not venues or len(venues) < 2:
            return []

        venue_set = frozenset(venues.keys())
        total_usd = sum(v.volume_usd for v in venues.values())
        shares: dict[str, float] = (
            {ex: v.volume_usd / total_usd for ex, v in venues.items()}
            if total_usd >= self.min_total_usd
            else {}
        )

        hist_key = (base, window_size_s, venue_set)
        hist_count, usual_map = self._usual_shares.get(hist_key, (0, {}))

        # Xác định sàn bất thường nhất (outlier) trong nhóm để quy trách nhiệm cảnh báo đúng chỗ:
        # nếu chỉ có 2 sàn (ví dụ Binance +64%, Coinbase +1%), sàn có biên độ biến động giá
        # hoặc volume_z lớn hơn chính là nơi xảy ra biến động cục bộ.
        candidates = self._find_outlier_candidates(venues)

        matches: list[RuleMatch] = []
        for ex in candidates:
            target = venues[ex]
            alert_key = (target.exchange, target.symbol, window_start_ms, window_size_s)
            if alert_key in self._alerted:
                continue

            peers = [v for other_ex, v in venues.items() if other_ex != ex]
            if not peers:
                continue

            reasons: list[Reason] = []
            m_price = 0.0
            m_share = 0.0

            peer_median_chg = statistics.median(p.price_change_pct for p in peers)
            diff_pts = abs(target.price_change_pct - peer_median_chg)
            if diff_pts > self.price_divergence_pct_pts:
                m_price = _saturating_margin(diff_pts, self.price_divergence_pct_pts)
                peer_names = ", ".join(f"{p.exchange} ({p.price_change_pct:+.1f}%)" for p in peers)
                reasons.append(
                    Reason(
                        code="CROSS_VENUE_PRICE_GAP",
                        value=round(diff_pts, 2),
                        threshold=round(self.price_divergence_pct_pts, 2),
                        text=(
                            f"Biến động giá trên {target.exchange} ({target.price_change_pct:+.1f}%) "
                            f"lệch {diff_pts:.1f} điểm % so với {peer_names}"
                        ),
                    )
                )

            if shares and hist_count >= self.min_history_windows:
                cur_share = shares[ex]
                usual_share = usual_map.get(ex, 1.0 / len(venues))
                share_jump = cur_share - usual_share
                share_ratio = cur_share / max(usual_share, 0.01)
                if share_jump > self.share_jump_threshold and share_ratio >= self.min_share_ratio:
                    m_share = _saturating_margin(share_jump, self.share_jump_threshold)
                    reasons.append(
                        Reason(
                            code="CROSS_VENUE_VOLUME_SHARE",
                            value=round(cur_share, 4),
                            threshold=round(usual_share + self.share_jump_threshold, 4),
                            text=(
                                f"Thị phần volume của {target.exchange} vọt lên "
                                f"{cur_share * 100:.1f}% (mức quen thuộc {usual_share * 100:.1f}%)"
                            ),
                        )
                    )

            if reasons:
                score = 0.56 + 0.36 * max(m_price, m_share)
                matches.append(
                    RuleMatch(
                        alert_type="CROSS_VENUE_DIVERGENCE",
                        risk_score=_clamp01(score),
                        reasons=reasons,
                        target_wf=target,
                    )
                )
                self._alerted.add(alert_key)

        # Cập nhật EWMA thị phần quen thuộc SAU KHI đã kiểm tra bất thường cho tổ hợp sàn này.
        rec_key = (base, window_start_ms, window_size_s, venue_set)
        if shares and rec_key not in self._share_recorded:
            self._share_recorded.add(rec_key)
            if hist_count == 0:
                self._usual_shares[hist_key] = (1, dict(shares))
            else:
                updated = {
                    ex: (1.0 - self.alpha) * usual_map.get(ex, shares[ex]) + self.alpha * shares[ex]
                    for ex in venue_set
                }
                self._usual_shares[hist_key] = (hist_count + 1, updated)

        return matches

    @staticmethod
    def _find_outlier_candidates(venues: dict[str, WindowFeatures]) -> list[str]:
        if len(venues) == 2:
            ex_a, ex_b = list(venues.keys())
            wf_a, wf_b = venues[ex_a], venues[ex_b]
            # Với đúng 2 sàn, khoảng cách giá đối xứng |chg_A - chg_B|: ưu tiên quy về sàn có
            # biến động giá tuyệt đối lớn hơn (hoặc volume_z lớn hơn khi giá ngang nhau).
            score_a = (round(abs(wf_a.price_change_pct), 4), wf_a.volume_z, wf_a.volume_usd)
            score_b = (round(abs(wf_b.price_change_pct), 4), wf_b.volume_z, wf_b.volume_usd)
            return [ex_a] if score_a >= score_b else [ex_b]
        # Với >= 3 sàn, mỗi sàn tự so với trung vị của phần còn lại nên xét hết theo thứ tự giảm dần độ lệch.
        return sorted(
            venues.keys(),
            key=lambda k: (abs(venues[k].price_change_pct), venues[k].volume_z),
            reverse=True,
        )
