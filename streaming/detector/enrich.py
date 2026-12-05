"""
FILE: streaming/detector/enrich.py
THUỘC PHẦN: Người 3 – Phát hiện bất thường thời gian thực (Real-time Detection)

NÓ LÀM GÌ:
    Nối "luồng giao dịch trên sàn" (off-chain) với hai nguồn tri thức nâng cao
    từ vòng phản hồi Batch & ML:
      1. Bằng chứng dòng tiền bẩn on-chain (`WalletRiskLookup`):
         - Tra cứu điểm rủi ro của từng ví Ethereum từ Redis key `wallet_risk:{address}`
           (do job GraphFrames của Người 4 tính từ OFAC/darklist).
         - Đọc danh sách các khoản tiền đáng ngờ vừa nạp vào sàn từ Redis Sorted Set
           `inflow:risky:{exchange}` (score = thời điểm mili-giây, member = JSON
           `{"address": ..., "usd": ..., "risk": ...}`) để cộng điểm rủi ro khi
           "tiền bẩn vừa vào sàn X thì 15 phút sau coin Y trên sàn X bị bơm giá".
      2. Chấm điểm bằng mô hình học máy (`ModelScorer`):
         - Đọc địa chỉ phiên bản model hiện hành từ Redis key `model:pump:current`
           (ví dụ `"models:/pump_detector/3"`, do Người 5 đăng ký lên MLflow).
         - Tự động tải lười (lazy load) bằng `mlflow.pyfunc.load_model` và kiểm tra
           phiên bản mới mỗi 60 giây để nâng cấp nóng không cần tắt hệ thống.
         - Kết hợp điểm: lấy `max(rule_risk, model_prob)` khi luật đã bắt được, hoặc
           tự phát cảnh báo `PUMP_SUSPECTED` kèm lý do `MODEL_SCORE` nếu riêng
           mô hình chấm xác suất `> 0.9`.

VÌ SAO CẦN:
    - Hiện thực hóa ý tưởng cốt lõi của đề tài CryptoGuard (mục 1.1 Project Brief):
      nối dữ liệu blockchain với dữ liệu sàn tập trung.
    - Thiết kế "suy giảm êm ái" (graceful degradation): nếu máy cá nhân chưa bật
      Redis, chưa cài `mlflow`, hoặc chưa train xong model, mọi hàm ở đây đều lặng lẽ
      trả về rỗng / `None` để luồng phát hiện chính không bao giờ bị sập.

ĐẦU VÀO / ĐẦU RA:
    - Đầu vào: tên sàn `exchange`, mốc thời gian `since_ms`, hoặc `WindowFeatures`.
    - Đầu ra: danh sách `RiskyInflow`, `WalletRiskInfo`, hoặc cặp `(model_prob, model_version)`.

CÁCH CHẠY:
    Được tích hợp tùy chọn vào `DetectorEngine`. Chạy test không cần Redis/MLflow thật:
    `python -m pytest streaming/detector -q`

THUẬT NGỮ:
    - Redis Sorted Set (`ZSET`): danh sách có sắp thứ tự theo một con số gọi là `score`.
      Đặt `score = timestamp_ms` giúp hỏi cực nhanh "từ 06:30 tới 07:01 có những ví
      đáng ngờ nào nạp tiền vào Binance?" bằng lệnh `ZRANGEBYSCORE`.
    - Hot-reload model: thay đổi phiên bản mô hình AI đang chạy ngay trên RAM mà không
      phải khởi động lại tiến trình xử lý luồng.
"""

from __future__ import annotations

import json
import logging
import time
from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from typing import Any, Callable

from common.config import settings
from common.schemas import Alert, Reason
from streaming.detector.windows import WindowFeatures

log = logging.getLogger(__name__)

# Thứ tự cột chuẩn đưa vào mô hình MLflow (khớp hợp đồng giữa Người 3 và Người 5).
MODEL_FEATURE_COLUMNS: tuple[str, ...] = (
    "volume_z",
    "price_change_pct",
    "taker_buy_ratio",
    "trade_count",
    "volume_usd",
    "qty_entropy",
)


@dataclass(frozen=True)
class WalletRiskInfo:
    """Thông tin rủi ro của một địa chỉ ví on-chain lưu tại `wallet_risk:{address}`."""

    address: str
    score: float
    hops: int | None = None
    nearest_bad: str | None = None
    path: list[str] = field(default_factory=list)
    sources: str | None = None
    updated_at: str | None = None


@dataclass(frozen=True)
class RiskyInflow:
    """Một giao dịch nạp tiền từ ví có điểm rủi ro vào ví nạp của sàn."""

    address: str
    usd: float
    risk: float
    ts_ms: int


class WalletRiskLookup(ABC):
    """Giao diện tra cứu rủi ro ví và dòng tiền đáng ngờ chảy vào sàn."""

    @abstractmethod
    def get_wallet_risk(self, address: str) -> WalletRiskInfo | None:
        """Tra cứu điểm rủi ro của một địa chỉ ví (luôn chuẩn hóa chữ thường)."""

    @abstractmethod
    def recent_risky_inflows(
        self,
        exchange: str,
        since_ms: int,
        until_ms: int | None = None,
        min_risk: float = 0.5,
    ) -> list[RiskyInflow]:
        """Lấy các khoản nạp đáng ngờ vào `exchange` trong khoảng `[since_ms, until_ms]`."""


class InMemoryWalletRiskLookup(WalletRiskLookup):
    """Bản lưu trên RAM phục vụ kiểm thử đơn vị (unit test) không cần Redis."""

    def __init__(
        self,
        wallets: dict[str, WalletRiskInfo] | None = None,
        inflows_by_exchange: dict[str, list[RiskyInflow]] | None = None,
    ) -> None:
        self._wallets = {k.lower(): v for k, v in (wallets or {}).items()}
        self._inflows = {k: list(v) for k, v in (inflows_by_exchange or {}).items()}

    def get_wallet_risk(self, address: str) -> WalletRiskInfo | None:
        return self._wallets.get(address.strip().lower())

    def recent_risky_inflows(
        self,
        exchange: str,
        since_ms: int,
        until_ms: int | None = None,
        min_risk: float = 0.5,
    ) -> list[RiskyInflow]:
        items = self._inflows.get(exchange, [])
        upper = float("inf") if until_ms is None else float(until_ms)
        return [
            item
            for item in items
            if since_ms <= item.ts_ms <= upper and item.risk >= min_risk
        ]


class RedisWalletRiskLookup(WalletRiskLookup):
    """Đọc điểm rủi ro ví (`wallet_risk:{address}`) và dòng tiền nạp đáng ngờ
    (`inflow:risky:{exchange}`) từ Redis với cơ chế tự ngắt tạm thời khi mất kết nối.
    """

    def __init__(
        self,
        redis_client: Any | None = None,
        redis_url: str | None = None,
        enabled: bool | None = None,
        error_backoff_s: float = 15.0,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._client = redis_client
        self._redis_url = redis_url or settings.redis_url
        self.enabled = settings.enable_wallet_enrichment if enabled is None else bool(enabled)
        self._error_backoff_s = float(error_backoff_s)
        self._clock = clock
        self._next_retry_at: float = 0.0

    def _get_client(self) -> Any | None:
        if not self.enabled:
            return None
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
            log.warning("Không kết nối được Redis cho WalletRiskLookup: %s", exc)
            return None

    def get_wallet_risk(self, address: str) -> WalletRiskInfo | None:
        if not self.enabled or not address:
            return None
        now = self._clock()
        if now < self._next_retry_at:
            return None
        client = self._get_client()
        if client is None:
            return None

        addr = address.strip().lower()
        key = f"wallet_risk:{addr}"
        try:
            raw = client.hgetall(key)
        except Exception as exc:
            self._next_retry_at = now + self._error_backoff_s
            log.warning("Lỗi đọc Redis key %s: %s", key, exc)
            return None

        if not raw:
            return None

        decoded = {
            (k.decode("utf-8") if isinstance(k, bytes) else str(k)): (
                v.decode("utf-8") if isinstance(v, bytes) else v
            )
            for k, v in raw.items()
        }
        try:
            score = float(decoded["score"])
            hops = int(decoded["hops"]) if decoded.get("hops") not in (None, "") else None
            raw_path = decoded.get("path")
            path_list = json.loads(raw_path) if isinstance(raw_path, str) and raw_path else []
            if not isinstance(path_list, list):
                path_list = []
            return WalletRiskInfo(
                address=addr,
                score=min(1.0, max(0.0, score)),
                hops=hops,
                nearest_bad=decoded.get("nearest_bad") or None,
                path=[str(p) for p in path_list],
                sources=decoded.get("sources") or None,
                updated_at=decoded.get("updated_at") or None,
            )
        except (KeyError, TypeError, ValueError) as exc:
            log.warning("Bản ghi wallet_risk hỏng tại %s: %s", key, exc)
            return None

    def recent_risky_inflows(
        self,
        exchange: str,
        since_ms: int,
        until_ms: int | None = None,
        min_risk: float = 0.5,
    ) -> list[RiskyInflow]:
        if not self.enabled:
            return []
        now = self._clock()
        if now < self._next_retry_at:
            return []
        client = self._get_client()
        if client is None:
            return []

        zset_key = f"inflow:risky:{exchange}"
        max_score: int | str = "+inf" if until_ms is None else int(until_ms)
        try:
            entries = client.zrangebyscore(zset_key, int(since_ms), max_score, withscores=True)
        except Exception as exc:
            self._next_retry_at = now + self._error_backoff_s
            log.warning("Lỗi đọc Redis sorted set %s: %s", zset_key, exc)
            return []

        results: list[RiskyInflow] = []
        for member, score_ts in entries or []:
            text = member.decode("utf-8") if isinstance(member, bytes) else str(member)
            try:
                payload = json.loads(text)
                addr = str(payload.get("address", "")).strip().lower()
                usd = float(payload.get("usd", 0.0))
                risk_val = payload.get("risk")
                if risk_val is None and addr:
                    info = self.get_wallet_risk(addr)
                    risk = info.score if info is not None else 0.0
                else:
                    risk = float(risk_val or 0.0)
                if risk >= min_risk and usd > 0.0:
                    results.append(
                        RiskyInflow(
                            address=addr,
                            usd=usd,
                            risk=min(1.0, max(0.0, risk)),
                            ts_ms=int(float(score_ts)),
                        )
                    )
            except (TypeError, ValueError, json.JSONDecodeError) as exc:
                log.debug("Bỏ qua phần tử inflow:risky lỗi định dạng (%s): %s", text, exc)
        return results


class NewsLookup(ABC):
    """Giao diện tra cứu tin tức GDELT gần nhất của một đồng coin (`base`)."""

    @abstractmethod
    def has_recent_news(self, base: str, now_ms: int, lookback_ms: int = 6 * 3600 * 1000) -> bool | None:
        """Trả `True` nếu có tin, `False` nếu không có tin (và nguồn sẵn sàng), `None` nếu nguồn tắt."""


class InMemoryNewsLookup(NewsLookup):
    """Bản lưu tin tức trên RAM phục vụ kiểm thử đơn vị."""

    def __init__(self, news_ts_by_base: dict[str, list[int]] | None = None) -> None:
        self._news = {k.strip().upper(): sorted(v) for k, v in (news_ts_by_base or {}).items()}

    def has_recent_news(self, base: str, now_ms: int, lookback_ms: int = 6 * 3600 * 1000) -> bool | None:
        items = self._news.get(base.strip().upper(), [])
        since = now_ms - lookback_ms
        return any(since <= ts <= now_ms for ts in items)


class RedisNewsLookup(NewsLookup):
    """Đọc tin GDELT gần nhất từ Redis key `news:recent:{base}` (JSON list timestamp/mentions)."""

    def __init__(
        self,
        redis_client: Any | None = None,
        redis_url: str | None = None,
        error_backoff_s: float = 30.0,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._client = redis_client
        self._redis_url = redis_url or settings.redis_url
        self._error_backoff_s = float(error_backoff_s)
        self._clock = clock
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
        except Exception:
            self._next_retry_at = now + self._error_backoff_s
            return None

    def has_recent_news(self, base: str, now_ms: int, lookback_ms: int = 6 * 3600 * 1000) -> bool | None:
        client = self._get_client()
        if client is None:
            return None
        key = f"news:recent:{base.strip().upper()}"
        try:
            raw = client.get(key)
        except Exception:
            self._next_retry_at = self._clock() + self._error_backoff_s
            return None
        if not raw:
            # Chỉ trả False khi có key đánh dấu hệ thống GDELT đang hoạt động (`news:gdelt:last_sync`).
            try:
                if client.get("news:gdelt:last_sync"):
                    return False
            except Exception:
                pass
            return None
        try:
            items = json.loads(raw) if isinstance(raw, str) else []
            since = now_ms - lookback_ms
            for item in items:
                ts = int(item.get("ts_ms", 0)) if isinstance(item, dict) else int(item)
                if since <= ts <= now_ms:
                    return True
            return False
        except Exception:
            return None


class ModelScorer:
    """Bộ chấm điểm mô hình ML tải lười từ MLflow, theo dõi phiên bản qua Redis `model:pump:current`.

    - Kiểm tra key `model:pump:current` tối đa mỗi `reload_interval_s` (60 giây).
    - Nếu URI thay đổi (ví dụ từ `models:/pump_detector/1` sang `models:/pump_detector/2`),
      tự động tải lại mô hình mới.
    - Nếu môi trường chưa cài `mlflow` hoặc server MLflow/Redis chưa bật, tự động giảm cấp
      êm ái (trả `(None, None)`), không ném ngoại lệ ra luồng chính.
    """

    REDIS_MODEL_KEY = "model:pump:current"

    def __init__(
        self,
        redis_client: Any | None = None,
        redis_url: str | None = None,
        mlflow_tracking_uri: str | None = None,
        reload_interval_s: float = 60.0,
        standalone_threshold: float = 0.9,
        model_loader: Callable[[str], Any] | None = None,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._client = redis_client
        self._redis_url = redis_url or settings.redis_url
        self._tracking_uri = mlflow_tracking_uri or settings.mlflow_tracking_uri
        self.reload_interval_s = max(1.0, float(reload_interval_s))
        self.standalone_threshold = float(standalone_threshold)
        self._custom_loader = model_loader
        self._clock = clock

        self._last_check_at: float = -1e12
        self._current_uri: str | None = None
        self._model: Any | None = None
        self._mlflow_missing_logged = False

    @property
    def current_version(self) -> str | None:
        return self._current_uri if self._model is not None else None

    def _get_redis_client(self) -> Any | None:
        if self._client is not None:
            return self._client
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
            log.debug("Không khởi tạo được Redis cho ModelScorer: %s", exc)
            return None

    def _default_load_model(self, uri: str) -> Any | None:
        try:
            import mlflow  # type: ignore[import-not-found]
            import mlflow.pyfunc  # type: ignore[import-not-found]
        except ImportError:
            if not self._mlflow_missing_logged:
                log.info("Chưa cài đặt gói 'mlflow'; ModelScorer tạm tắt và chỉ dùng rule.")
                self._mlflow_missing_logged = True
            return None

        if self._tracking_uri:
            mlflow.set_tracking_uri(self._tracking_uri)
        return mlflow.pyfunc.load_model(uri)

    def _refresh_if_due(self) -> None:
        now = self._clock()
        if (now - self._last_check_at) < self.reload_interval_s:
            return
        self._last_check_at = now

        client = self._get_redis_client()
        if client is None:
            return

        try:
            raw_uri = client.get(self.REDIS_MODEL_KEY)
        except Exception as exc:
            log.debug("Không đọc được Redis key %s: %s", self.REDIS_MODEL_KEY, exc)
            return

        if raw_uri is None:
            self._current_uri = None
            self._model = None
            return

        uri = (raw_uri.decode("utf-8") if isinstance(raw_uri, bytes) else str(raw_uri)).strip()
        if not uri:
            self._current_uri = None
            self._model = None
            return

        if uri == self._current_uri and self._model is not None:
            return

        loader = self._custom_loader or self._default_load_model
        try:
            loaded = loader(uri)
            if loaded is not None:
                self._model = loaded
                self._current_uri = uri
                log.info("Đã nạp mô hình phát hiện pump phiên bản: %s", uri)
        except Exception as exc:
            log.warning("Nạp mô hình MLflow '%s' thất bại (giữ nguyên trạng thái cũ): %s", uri, exc)

    def score(self, wf: WindowFeatures) -> tuple[float | None, str | None]:
        """Chấm xác suất pump `0..1` cho `wf`. Trả `(None, None)` nếu không có model."""
        self._refresh_if_due()
        if self._model is None or self._current_uri is None:
            return None, None

        row = {
            "volume_z": float(wf.volume_z),
            "price_change_pct": float(wf.price_change_pct),
            "taker_buy_ratio": float(wf.taker_buy_ratio),
            "trade_count": float(wf.trade_count),
            "volume_usd": float(wf.volume_usd),
            "qty_entropy": float(wf.qty_entropy),
        }

        try:
            model_input = self._prepare_input(row)
            raw_pred = self._model.predict(model_input)
            prob = self._extract_prob(raw_pred)
            return min(1.0, max(0.0, prob)), self._current_uri
        except Exception as exc:
            log.warning("Lỗi khi chạy predict trên model '%s': %s", self._current_uri, exc)
            return None, None

    @staticmethod
    def _prepare_input(row: dict[str, float]) -> Any:
        """Ưu tiên đóng gói thành `pandas.DataFrame` đúng thứ tự cột cho `mlflow.pyfunc`,
        rơi về `list[dict]` nếu môi trường nhẹ không cài `pandas`.
        """
        ordered = {col: row[col] for col in MODEL_FEATURE_COLUMNS}
        try:
            import pandas as pd  # type: ignore[import-not-found]

            return pd.DataFrame([ordered], columns=list(MODEL_FEATURE_COLUMNS))
        except ImportError:
            return [ordered]

    @staticmethod
    def _extract_prob(pred: Any) -> float:
        """Rút xác suất lớp dương dạng `float` từ nhiều kiểu trả về khác nhau của sklearn/mlflow."""
        if isinstance(pred, (int, float)):
            return float(pred)
        if hasattr(pred, "tolist"):
            pred = pred.tolist()
        if isinstance(pred, (list, tuple)) and pred:
            first = pred[0]
            if isinstance(first, (list, tuple)) and first:
                # Nếu trả ma trận xác suất [[p_normal, p_pump]] thì lấy cột lớp 1 (p_pump).
                return float(first[-1])
            if isinstance(first, dict):
                return float(first.get("prob", first.get(1, 0.0)))
            return float(first)
        return float(pred)

    def _explain_reasons(self, wf: WindowFeatures, top_k: int = 2) -> list[Reason]:
        """Sinh lý do top-feature (SHAP hoặc gain * z-dev) từ `ml.explain` nếu khả dụng."""
        try:
            from ml.explain import explain_prediction
        except Exception:
            return []

        raw_model = self._model
        stats = None
        gains = None
        if hasattr(raw_model, "unwrap_python_model"):
            try:
                py_model = raw_model.unwrap_python_model()
                stats = getattr(py_model, "feature_stats", None)
                gains = getattr(py_model, "feature_gains", None)
                raw_model = getattr(py_model, "estimator", raw_model)
            except Exception:
                pass
        elif hasattr(raw_model, "estimator"):
            stats = getattr(raw_model, "feature_stats", None)
            gains = getattr(raw_model, "feature_gains", None)
            raw_model = getattr(raw_model, "estimator", raw_model)

        row = {
            "volume_z": float(wf.volume_z),
            "price_change_pct": float(wf.price_change_pct),
            "taker_buy_ratio": float(wf.taker_buy_ratio),
            "trade_count": float(wf.trade_count),
            "volume_usd": float(wf.volume_usd),
            "qty_entropy": float(wf.qty_entropy),
        }
        try:
            raw_reasons = explain_prediction(
                model=raw_model,
                feature_row=row,
                feature_stats=stats,
                feature_gains=gains,
                top_k=top_k,
            )
            return [
                Reason(
                    code=str(item["code"]),
                    value=item["value"],
                    threshold=item["threshold"],
                    text=str(item["text"]),
                )
                for item in raw_reasons
            ]
        except Exception as exc:
            log.debug("Không giải thích được dự đoán ML: %s", exc)
            return []

    def combine_with_rule(
        self,
        wf: WindowFeatures,
        rule_alert: Alert | None,
        detected_at_ms: int,
        source_mode: str,
    ) -> Alert | None:
        """Hợp nhất điểm của `PumpRule` và `ModelScorer` theo đúng thiết kế vòng phản hồi:

        - Nếu `PumpRule` đã bắn cảnh báo: `final_risk = max(rule_risk, model_prob)`,
          lưu `model_version` vào alert và đính kèm thêm lý do `MODEL_SCORE` + top feature.
        - Nếu `PumpRule` không bắn nhưng riêng `model_prob > standalone_threshold` (0.9):
          phát cảnh báo `PUMP_SUSPECTED` độc lập với lý do `MODEL_SCORE` + giải thích đặc trưng.
        """
        model_prob, version = self.score(wf)
        if model_prob is None or version is None:
            return rule_alert

        if rule_alert is not None:
            rule_alert.risk_score = max(rule_alert.risk_score, model_prob)
            rule_alert.model_version = version
            rule_alert.detector_version = "hybrid-1.0"
            if model_prob >= 0.5:
                rule_alert.reasons.append(
                    Reason(
                        code="MODEL_SCORE",
                        value=round(model_prob, 4),
                        threshold=round(self.standalone_threshold, 4),
                        text=(
                            f"Mô hình ML ({version}) chấm xác suất thao túng "
                            f"{model_prob * 100:.1f}%"
                        ),
                    )
                )
                existing_codes = {r.code for r in rule_alert.reasons}
                for exp_reason in self._explain_reasons(wf, top_k=2):
                    if exp_reason.code not in existing_codes:
                        rule_alert.reasons.append(exp_reason)
            return rule_alert

        if model_prob > self.standalone_threshold:
            reasons: list[Reason] = [
                Reason(
                    code="MODEL_SCORE",
                    value=round(model_prob, 4),
                    threshold=round(self.standalone_threshold, 4),
                    text=(
                        f"Mô hình ML ({version}) phát hiện mẫu bơm giá với xác suất "
                        f"{model_prob * 100:.1f}% (ngưỡng độc lập "
                        f"{self.standalone_threshold * 100:.1f}%)"
                    ),
                )
            ]
            reasons.extend(self._explain_reasons(wf, top_k=2))
            return Alert(
                alert_type="PUMP_SUSPECTED",
                exchange=wf.exchange,
                symbol=wf.symbol,
                risk_score=model_prob,
                reasons=reasons,
                window_start_ms=wf.window_start_ms,
                window_end_ms=wf.window_end_ms,
                features=wf.to_dict(),
                detector_version="ml-1.0",
                model_version=version,
                source_mode=source_mode,
                detected_at_ms=detected_at_ms,
                first_event_ms=wf.first_event_ms,
            )

        return None
