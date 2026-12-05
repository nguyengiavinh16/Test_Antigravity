"""
FILE: streaming/detector/engine.py
THUỘC PHẦN: Người 3 – Phát hiện bất thường thời gian thực (Real-time Detection)

NÓ LÀM GÌ:
    "Bộ não trung tâm" nối toàn bộ dây chuyền phát hiện lại với nhau theo một hàm
    xử lý tất định (deterministic): nhận vào từng giao dịch `CanonicalTrade`, trả ra
    danh sách các kết quả `("features", dict)`, `("alert", Alert)`, hoặc `("late", dict)`.

    Hãy hình dung `DetectorEngine` như dây chuyền kiểm định trong nhà máy đóng chai:
      1. Chai nước (`CanonicalTrade`) đi vào băng chuyền -> đếm metric, đưa vào
         bộ gom cửa sổ 1 phút và 5 phút (`windows.py`).
      2. Nếu chai nước thuộc lô hàng đã niêm phong từ trước (muộn hơn watermark)
         -> tách ngay sang khay phế phẩm trễ (`("late", dict)`).
      3. Khi đủ thời gian khóa một lô hàng (`WindowFeatures` đóng) -> đem cân đo
         với mức bình thường (`baseline.py`) để gắn `volume_z`, rồi xuất phiếu
         thống kê `("features", dict)`.
      4. Đưa phiếu thống kê qua bàn kiểm tra của 4 giám thị (`PumpRule`, `DumpRule`,
         `WashTradingRule`, `CrossVenueRule`), hỏi thêm thông tin ví bẩn và mô hình
         AI (`enrich.py`), gom vào hồ sơ vụ việc (`cases.py`) -> nếu vi phạm thì
         bấm còi xuất biên bản `("alert", Alert)`.

VÌ SAO CẦN:
    - Tách rời 100% thuật toán khỏi hạ tầng truyền tin: nhờ `DetectorEngine` không
      gọi trực tiếp Kafka hay Flink, ta dùng lại y nguyên một bộ não cho cả 3 nơi:
      `pytest` (chạy dưới 1 giây không cần Docker), `local_runner.py` (Python + Kafka),
      và `flink_job.py` (PyFlink phân tán trên Kubernetes).
    - Xử lý chuẩn xác độ trễ `event_to_alert_ms` cho cả 2 chế độ:
      + Chế độ `"live"`: dùng đồng hồ thời gian thực `clock_ms()` (có thể tiêm đồng hồ
        giả lập trong unit test để kết quả lặp lại tuyệt đối).
      + Chế độ `"replay"`: dữ liệu lịch sử có thể từ năm 2024 nhưng chạy vào năm 2026;
        nếu lấy giờ máy tính trừ giờ sự kiện sẽ ra độ trễ... hàng năm trời! Do đó ở
        chế độ `"replay"`, thời điểm phát hiện hợp lý (logical detection time) được
        tính bằng `window_end_ms + watermark_ms`, phản ánh đúng độ trễ thuật toán
        từ giao dịch đầu tiên trong cửa sổ tới lúc watermark khóa sổ.

ĐẦU VÀO / ĐẦU RA:
    - Đầu vào: `CanonicalTrade` (từ `common.schemas`).
    - Đầu ra: `list[DetectorOutput]`, mỗi phần tử là một bộ đôi `(loại, dữ_liệu)`:
      + `("features", dict)` -> gửi vào topic `features.symbol_1m` & Redis `features:last:*`
      + `("alert", Alert)`   -> gửi vào topic `alerts`
      + `("late", dict)`     -> gửi vào topic `late.trades`

CÁCH CHẠY:
    Được gọi từ `local_runner.py`, `flink_job.py`, hoặc trực tiếp trong Python:
    `python -m pytest streaming/detector -q`

THUẬT NGỮ:
    - Deterministic (Tất định): cùng một chuỗi dữ liệu đầu vào luôn cho ra đúng
      một chuỗi kết quả đầu ra (không phụ thuộc may rủi hay giờ hệ thống trôi đi).
    - Logical delay (Độ trễ logic khi replay): `(window_end + watermark) - first_event`,
      đo thời gian hệ thống cần chờ để gom đủ cửa sổ và chốt cảnh báo.
"""

from __future__ import annotations

import os
from typing import Callable, Iterable, Literal

from common.config import settings
from common.schemas import Alert, CanonicalTrade
from common.symbols import SymbolMap
from common.timeutils import now_ms
from streaming.detector.baseline import (
    BaselineProvider,
    CombinedBaselineProvider,
    OnlineBaseline,
    RedisBaseline,
)
from streaming.detector.cases import CaseManager
from streaming.detector.enrich import (
    ModelScorer,
    NewsLookup,
    RedisNewsLookup,
    RedisWalletRiskLookup,
    WalletRiskLookup,
)
from streaming.detector.metrics import (
    ALERTS_TOTAL,
    EVENT_TO_ALERT_MS,
    LATE_EVENTS_TOTAL,
    TRADES_TOTAL,
    WINDOWS_TOTAL,
)
from streaming.detector.rules import (
    CrossVenueRule,
    DumpRule,
    PumpRule,
    RuleMatch,
    WashTradingRule,
)
from streaming.detector.windows import TumblingWindowAggregator, WindowFeatures

OutputKind = Literal["features", "alert", "late"]
DetectorOutput = tuple[OutputKind, dict | Alert]


def _env_bool(name: str, default: bool) -> bool:
    raw = os.environ.get(name)
    if raw is None:
        return default
    return raw.strip().lower() in {"1", "true", "yes", "on"}


def _env_float(name: str, default: float) -> float:
    raw = os.environ.get(name)
    return default if raw is None else float(raw)


def _env_int(name: str, default: int) -> int:
    raw = os.environ.get(name)
    return default if raw is None else int(raw)


class DetectorEngine:
    """Bộ điều phối trung tâm kết nối Window -> Baseline -> Rules -> Enrich -> Case."""

    def __init__(
        self,
        window_aggregator: TumblingWindowAggregator | None = None,
        baseline_provider: BaselineProvider | None = None,
        symbol_map: SymbolMap | None = None,
        pump_rule: PumpRule | None = None,
        dump_rule: DumpRule | None = None,
        wash_rule: WashTradingRule | None = None,
        cross_venue_rule: CrossVenueRule | None = None,
        case_manager: CaseManager | None = None,
        wallet_lookup: WalletRiskLookup | None = None,
        news_lookup: NewsLookup | None = None,
        model_scorer: ModelScorer | None = None,
        clock_ms: Callable[[], int] = now_ms,
        watermark_seconds: int | None = None,
        window_sizes_s: Iterable[int] = (60, 300),
        use_external_services: bool = False,
        enable_wash_rule: bool | None = None,
        enable_cross_venue_rule: bool | None = None,
        inflow_lookback_ms: int = 30 * 60 * 1000,
    ) -> None:
        wm_sec = settings.watermark_seconds if watermark_seconds is None else int(watermark_seconds)
        self.window_aggregator = window_aggregator or TumblingWindowAggregator(
            window_sizes_s=window_sizes_s,
            watermark_seconds=wm_sec,
        )

        min_win = _env_int("BASELINE_MIN_WINDOWS", 5)
        alpha = _env_float("BASELINE_ALPHA", 0.2)
        if baseline_provider is not None:
            self.baseline_provider = baseline_provider
        elif use_external_services:
            self.baseline_provider = CombinedBaselineProvider(
                redis_baseline=RedisBaseline(),
                online_baseline=OnlineBaseline(alpha=alpha, min_windows=min_win),
            )
        else:
            # Khi chạy unit test độc lập (`use_external_services=False`), mặc định dùng
            # OnlineBaseline thuần RAM để không bao giờ mở kết nối mạng ngầm tới Redis.
            self.baseline_provider = OnlineBaseline(alpha=alpha, min_windows=min_win)

        self.symbol_map = symbol_map or SymbolMap.load()
        self.pump_rule = pump_rule or PumpRule()
        self.dump_rule = dump_rule or DumpRule(
            drawdown_pct_threshold=_env_float("RULE_DRAWDOWN_PCT", 30.0)
        )
        self.wash_rule = wash_rule or WashTradingRule(
            max_abs_price_change_pct=_env_float("RULE_WASH_MAX_PRICE_PCT", 0.5),
            max_qty_entropy=_env_float("RULE_WASH_MAX_ENTROPY", 1.5),
            max_interval_cv=_env_float("RULE_WASH_MAX_INTERVAL_CV", 0.5),
        )
        self.cross_venue_rule = cross_venue_rule or CrossVenueRule(
            price_divergence_pct_pts=_env_float("RULE_CROSS_VENUE_PRICE_PTS", 10.0)
        )
        self.case_manager = case_manager or CaseManager(
            ttl_minutes=_env_float("CASE_TTL_MINUTES", 30.0)
        )

        if wallet_lookup is not None:
            self.wallet_lookup: WalletRiskLookup | None = wallet_lookup
        elif use_external_services and settings.enable_wallet_enrichment:
            self.wallet_lookup = RedisWalletRiskLookup()
        else:
            self.wallet_lookup = None

        if news_lookup is not None:
            self.news_lookup: NewsLookup | None = news_lookup
        elif use_external_services and _env_bool("ENABLE_NEWS_ENRICHMENT", True):
            self.news_lookup = RedisNewsLookup()
        else:
            self.news_lookup = None

        if model_scorer is not None:
            self.model_scorer: ModelScorer | None = model_scorer
        elif use_external_services and _env_bool("ENABLE_MODEL_SCORER", True):
            self.model_scorer = ModelScorer(
                standalone_threshold=_env_float("MODEL_STANDALONE_THRESHOLD", 0.9)
            )
        else:
            self.model_scorer = None

        self._clock_ms = clock_ms
        self.enable_wash_rule = (
            _env_bool("ENABLE_WASH_RULE", True) if enable_wash_rule is None else bool(enable_wash_rule)
        )
        self.enable_cross_venue_rule = (
            _env_bool("ENABLE_CROSS_VENUE_RULE", True)
            if enable_cross_venue_rule is None
            else bool(enable_cross_venue_rule)
        )
        self.inflow_lookback_ms = max(0, int(inflow_lookback_ms))

        # Nhớ chế độ nguồn ("live" / "replay") gần nhất của từng cặp (exchange, symbol).
        self._source_modes: dict[tuple[str, str], str] = {}

    def source_mode_of(self, exchange: str, symbol: str) -> str:
        return self._source_modes.get((exchange, symbol), "live")

    def live_keys(self) -> list[tuple[str, str]]:
        """Danh sách các cặp đang có cửa sổ mở ở chế độ `live` (dùng để flush khi rảnh)."""
        return [
            key
            for key in self.window_aggregator.active_keys()
            if self.source_mode_of(key[0], key[1]) == "live"
        ]

    def process_trade(self, trade: CanonicalTrade) -> list[DetectorOutput]:
        """Xử lý một giao dịch chuẩn hóa và trả về các feature / alert / late phát sinh."""
        trade.validate()
        TRADES_TOTAL.inc()

        self._source_modes[(trade.exchange, trade.symbol)] = trade.source_mode
        outputs: list[DetectorOutput] = []

        closed_windows, is_late = self.window_aggregator.add_trade(trade)
        if is_late:
            LATE_EVENTS_TOTAL.inc()
            outputs.append(("late", trade.to_dict()))

        for wf in closed_windows:
            mode = self.source_mode_of(wf.exchange, wf.symbol)
            self._handle_closed_window(wf, source_mode=mode, outputs=outputs)

        return outputs

    def advance_watermark(
        self,
        watermark_ms: int,
        exchange: str | None = None,
        symbol: str | None = None,
    ) -> list[DetectorOutput]:
        """Đẩy watermark lên `watermark_ms` và xử lý mọi cửa sổ vừa đóng."""
        closed_windows = self.window_aggregator.advance_watermark(
            watermark_ms=watermark_ms,
            exchange=exchange,
            symbol=symbol,
        )
        outputs: list[DetectorOutput] = []
        for wf in closed_windows:
            mode = self.source_mode_of(wf.exchange, wf.symbol)
            self._handle_closed_window(wf, source_mode=mode, outputs=outputs)
        return outputs

    def flush_all(self) -> list[DetectorOutput]:
        """Chốt toàn bộ các cửa sổ còn đang mở (dùng cuối phiên replay hoặc lúc tắt app)."""
        closed_windows = self.window_aggregator.flush_all()
        outputs: list[DetectorOutput] = []
        for wf in closed_windows:
            mode = self.source_mode_of(wf.exchange, wf.symbol)
            self._handle_closed_window(wf, source_mode=mode, outputs=outputs)
        return outputs

    def _compute_detected_at_ms(self, wf: WindowFeatures, source_mode: str) -> int:
        """Tính mốc thời gian phát hiện `detected_at_ms`:

        - Với `"replay"`: dùng mốc logic `window_end_ms + watermark_ms` để `event_to_alert_ms`
          trong `Alert.to_dict()` bằng đúng `(window_end + watermark) - first_event`, không bị
          cộng chênh lệch hàng năm giữa ngày lịch sử và ngày chạy máy hiện tại.
        - Với `"live"`: dùng đồng hồ thời gian thực `self._clock_ms()`.
        """
        if source_mode == "replay":
            return wf.window_end_ms + self.window_aggregator.watermark_ms
        return int(self._clock_ms())

    def _handle_closed_window(
        self,
        wf: WindowFeatures,
        source_mode: str,
        outputs: list[DetectorOutput],
    ) -> None:
        # 1. Tính baseline & z-score rồi xuất bản ghi feature.
        self.baseline_provider.evaluate_and_update(wf)
        WINDOWS_TOTAL.labels(window=f"{wf.window_size_s}s").inc()
        outputs.append(("features", wf.to_dict()))

        tier = self.symbol_map.tier_of(wf.base)
        detected_at_ms = self._compute_detected_at_ms(wf, source_mode)

        # 2. Ghi nhận cửa sổ vào bảng so sánh chéo liên sàn (nếu bật).
        cv_bonus = None
        if self.enable_cross_venue_rule and self.cross_venue_rule is not None:
            self.cross_venue_rule.record_window(wf)
            cv_bonus = self.cross_venue_rule.check_bonus_reason(wf)

        # 3. Kiểm tra PumpRule + ModelScorer (bỏ qua nếu cửa sổ 60s bên trong đã báo rồi).
        if not self.case_manager.has_subwindow_alert(
            wf.exchange, wf.symbol, "PUMP_SUSPECTED", wf.window_start_ms, wf.window_end_ms
        ):
            is_pump_cand = self.pump_rule.is_candidate(wf, tier=tier)
            inflows = (
                self.wallet_lookup.recent_risky_inflows(
                    exchange=wf.exchange,
                    since_ms=wf.window_end_ms - self.inflow_lookback_ms,
                    until_ms=wf.window_end_ms,
                )
                if (is_pump_cand and self.wallet_lookup is not None)
                else []
            )
            has_news = (
                self.news_lookup.has_recent_news(wf.base, wf.window_end_ms)
                if (is_pump_cand and self.news_lookup is not None)
                else None
            )
            pump_match = self.pump_rule.evaluate(
                wf,
                tier=tier,
                risky_inflows=inflows,
                cross_venue_reason=cv_bonus,
                has_recent_news=has_news,
            )
            pump_alert = (
                self._build_alert(pump_match, wf, detected_at_ms, source_mode)
                if pump_match is not None
                else None
            )

            if self.model_scorer is not None:
                pump_alert = self.model_scorer.combine_with_rule(
                    wf=wf,
                    rule_alert=pump_alert,
                    detected_at_ms=detected_at_ms,
                    source_mode=source_mode,
                )

            if pump_alert is not None:
                self._emit_alert(pump_alert, wf, outputs)

        # 4. Kiểm tra DumpRule nếu đồng coin đang có hồ sơ pump mở trong 30 phút.
        if not self.case_manager.has_subwindow_alert(
            wf.exchange, wf.symbol, "DUMP_PHASE", wf.window_start_ms, wf.window_end_ms
        ):
            open_case = self.case_manager.get_open_pump_case(
                wf.exchange, wf.symbol, wf.window_start_ms
            )
            dump_match = self.dump_rule.evaluate(wf, open_case=open_case)
            if dump_match is not None:
                dump_alert = self._build_alert(dump_match, wf, detected_at_ms, source_mode)
                self._emit_alert(dump_alert, wf, outputs)

        # Cập nhật đỉnh giá của hồ sơ (nếu đang mở) qua từng cây nến.
        self.case_manager.observe_window(wf.exchange, wf.symbol, wf.window_start_ms, wf.high)

        # 5. Kiểm tra WashTradingRule (nâng cao).
        if self.enable_wash_rule and self.wash_rule is not None:
            if not self.case_manager.has_subwindow_alert(
                wf.exchange,
                wf.symbol,
                "WASH_TRADING_SUSPECTED",
                wf.window_start_ms,
                wf.window_end_ms,
            ):
                wash_match = self.wash_rule.evaluate(wf)
                if wash_match is not None:
                    wash_alert = self._build_alert(wash_match, wf, detected_at_ms, source_mode)
                    self._emit_alert(wash_alert, wf, outputs)

        # 6. Kiểm tra cảnh báo độc lập CrossVenueRule khi >= 2 sàn cùng hoàn tất cửa sổ.
        if self.enable_cross_venue_rule and self.cross_venue_rule is not None:
            cv_matches = self.cross_venue_rule.evaluate_window_group(
                base=wf.base,
                window_start_ms=wf.window_start_ms,
                window_size_s=wf.window_size_s,
            )
            for cv_match in cv_matches:
                target_wf = cv_match.target_wf or wf
                if self.case_manager.has_subwindow_alert(
                    target_wf.exchange,
                    target_wf.symbol,
                    "CROSS_VENUE_DIVERGENCE",
                    target_wf.window_start_ms,
                    target_wf.window_end_ms,
                ):
                    continue
                target_mode = self.source_mode_of(target_wf.exchange, target_wf.symbol)
                target_det_ms = self._compute_detected_at_ms(target_wf, target_mode)
                cv_alert = self._build_alert(cv_match, target_wf, target_det_ms, target_mode)
                self._emit_alert(cv_alert, target_wf, outputs)

    @staticmethod
    def _build_alert(
        match: RuleMatch,
        wf: WindowFeatures,
        detected_at_ms: int,
        source_mode: str,
    ) -> Alert:
        return Alert(
            alert_type=match.alert_type,
            exchange=wf.exchange,
            symbol=wf.symbol,
            risk_score=match.risk_score,
            reasons=list(match.reasons),
            window_start_ms=wf.window_start_ms,
            window_end_ms=wf.window_end_ms,
            features=wf.to_dict(),
            detector_version="rules-1.0",
            model_version=None,
            source_mode=source_mode,
            detected_at_ms=detected_at_ms,
            first_event_ms=wf.first_event_ms,
        )

    def _emit_alert(
        self,
        alert: Alert,
        wf: WindowFeatures,
        outputs: list[DetectorOutput],
    ) -> None:
        # Làm mới bản chụp feature trong alert phòng trường hợp baseline/model vừa bổ sung.
        alert.features = wf.to_dict()
        self.case_manager.assign_case(alert, high_price=wf.high)
        alert.validate()

        ALERTS_TOTAL.labels(alert_type=alert.alert_type).inc()
        if alert.first_event_ms is not None:
            latency_ms = max(0.0, float(alert.detected_at_ms - alert.first_event_ms))
            EVENT_TO_ALERT_MS.observe(latency_ms)

        outputs.append(("alert", alert))
