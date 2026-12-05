"""
FILE: streaming/normalizer/local_runner.py
THUỘC PHẦN: Người 2 – Chuẩn hóa luồng dữ liệu (Bản chạy Python thuần trên máy cá nhân)

NÓ LÀM GÌ:
    Đóng vai "nhà máy lọc nước mini" chạy trực tiếp bằng Python (thay cho cụm Apache Flink
    khi chạy trên laptop ít RAM hoặc profile `apps` của `docker-compose.yml`):
      1. Đọc toàn bộ các topic dữ liệu thô `raw.trades.binance`, `raw.trades.coinbase`,
         `raw.trades.kraken`, `raw.trades.okx` (consumer group `normalizer`).
         Nếu truyền thêm `--with-eth`, đọc luôn cả `raw.eth.transfers`.
      2. Đưa từng bản tin qua `adapters.adapt()` (hoặc `adapt_eth_transfer()`).
      3. Nếu bản tin bị hỏng / thiếu trường -> gói vào `dlq_record` gửi sang `dlq.trades`
         (hoặc `dlq.eth`) và tăng bộ đếm `cg_normalizer_dlq_total{source, reason}`.
      4. Nếu bản tin hợp lệ -> kiểm tra khử trùng `TtlDedupSet` theo `event_id` và kiểm tra
         khoảng trống `TradeGapTracker`, sau đó đẩy bản sạch sang `canonical.trades` với
         message key = mã chung `symbol` (ví dụ `PEPE-USDT`) để mọi giao dịch cùng một coin
         trên mọi sàn đi vào cùng một partition cho Detector!
      5. Đo độ trễ từ lúc collector nhận (`ingest_ts_ms`) tới lúc chuẩn hóa xong bằng
         Histogram `cg_normalizer_lag_ms` và commit offset theo lô an toàn.

VÌ SAO CẦN:
    Bật cả cụm Flink JobManager + TaskManager ngốn thêm ~2.5 GB RAM. Bản `local_runner.py`
    dùng chung 100% logic `adapters.py` với `flink_job.py` nhưng chỉ tốn ~40 MB RAM, giúp
    mọi thành viên trong nhóm bật cả hệ thống end-to-end mượt mà trên máy cá nhân.

ĐẦU VÀO / ĐẦU RA:
    - Đầu vào: Kafka `raw.trades.*` (và tùy chọn `raw.eth.transfers`).
    - Đầu ra :
        + Kafka `canonical.trades` (key = `symbol` chung, ví dụ `PEPE-USDT`).
        + Kafka `dlq.trades`       (key = `source`, ví dụ `okx`).
        + Tùy chọn `--with-eth`: `canonical.eth.transfers` và `dlq.eth`.
        + 5 chỉ số Prometheus `cg_normalizer_*` tại cổng `METRICS_PORT`.

CÁCH CHẠY:
    python -m streaming.normalizer.local_runner
    python -m streaming.normalizer.local_runner --from-beginning --with-eth

THUẬT NGỮ & BẪY METRIC:
    Cardinality (độ phình nhãn Prometheus):
        Chuỗi lỗi gốc có thể là `"BAD_PRICE:-0.0001234"` — nếu đưa nguyên cả con số giá
        vào nhãn `reason` của Prometheus, hàng vạn con số khác nhau sẽ làm nổ bộ nhớ
        Prometheus! Vì vậy hàm `reason_prefix()` luôn cắt lấy phần chữ TRƯỚC dấu `':'`
        (ví dụ `"BAD_PRICE"`, `"MISSING_FIELD"`), giữ số lượng nhãn luôn nhỏ gọn cố định.
"""

from __future__ import annotations

import argparse
import signal
import time
from typing import Any

from common import topics
from common.kafka_io import is_real_error, make_consumer, make_producer, produce_json
from common.log import setup_logging
from common.metrics import Counter, Histogram, start_metrics_server
from common.schemas import CanonicalTrade, RawEnvelope, SchemaError, dlq_record, loads
from common.symbols import SymbolMap
from common.timeutils import now_ms
from streaming.normalizer.adapters import adapt, adapt_eth_transfer
from streaming.normalizer.dedup import TtlDedupSet
from streaming.normalizer.gaps import TradeGapTracker

# ==============================================================================
# Bộ chỉ số Prometheus đúng theo hợp đồng metric của Người 2 (khai báo 1 lần ở cấp module)
# ==============================================================================
NORMALIZER_IN = Counter(
    "cg_normalizer_in_total",
    "Tổng số bản tin thô Normalizer nhận vào",
    ["source"],
)
NORMALIZER_OUT = Counter(
    "cg_normalizer_out_total",
    "Tổng số bản ghi chuẩn hóa sạch Normalizer phát ra",
    ["source"],
)
NORMALIZER_DLQ = Counter(
    "cg_normalizer_dlq_total",
    "Tổng số bản ghi lỗi bị đẩy sang hàng đợi DLQ",
    ["source", "reason"],
)
NORMALIZER_DUPLICATES = Counter(
    "cg_normalizer_duplicates_total",
    "Tổng số bản ghi bị loại bỏ do trùng event_id trong cửa sổ TTL",
    ["source"],
)
NORMALIZER_LAG_MS = Histogram(
    "cg_normalizer_lag_ms",
    "Độ trễ từ lúc collector nhận (ingest_ts_ms) tới lúc Normalizer xử lý xong (mili-giây)",
    buckets=(1.0, 5.0, 10.0, 25.0, 50.0, 100.0, 250.0, 500.0, 1000.0, 2500.0, 5000.0, 10000.0),
)


def reason_prefix(reason: str) -> str:
    """Lấy phần mã lỗi trước dấu `':'` để giữ cardinality của nhãn Prometheus luôn thấp."""
    head = reason.split(":", 1)[0].strip().upper()
    return head if head else "UNKNOWN_ERROR"


def infer_source_from_topic(topic_name: str) -> str:
    """Đoán tên nguồn (`binance`, `okx`, `eth`...) từ tên topic phòng khi JSON gốc bị vỡ hoàn toàn."""
    if topic_name.startswith(topics.RAW_TRADES_PREFIX):
        return topic_name[len(topics.RAW_TRADES_PREFIX) :]
    if topic_name == topics.RAW_ETH_TRANSFERS:
        return "eth"
    return "unknown"


class NormalizerEngine:
    """Bộ máy chuẩn hóa có trạng thái (khử trùng + theo dõi gap + đo metric), độc lập với vòng lặp mạng."""

    def __init__(
        self,
        *,
        dedup_ttl_ms: int = 600_000,
        dedup_max_size: int = 500_000,
        symbol_map: SymbolMap | None = None,
    ) -> None:
        self.log = setup_logging("normalizer")
        self.symbol_map = symbol_map or SymbolMap.load()
        self.dedup = TtlDedupSet(ttl_ms=dedup_ttl_ms, max_size=dedup_max_size)
        self.gaps = TradeGapTracker()

    def process_trade_bytes(
        self,
        raw_bytes: bytes | str,
        *,
        fallback_source: str = "unknown",
        current_ms: int | None = None,
    ) -> tuple[list[CanonicalTrade], dict[str, Any] | None]:
        """Xử lý 1 message từ `raw.trades.*`. Trả về `(danh_sách_canonical, bản_ghi_dlq_nếu_lỗi)`."""
        raw_preview: Any = None
        source = fallback_source
        try:
            raw_obj = loads(raw_bytes)
            raw_preview = raw_obj
            if isinstance(raw_obj, dict) and raw_obj.get("source"):
                source = str(raw_obj["source"]).strip().lower()
            NORMALIZER_IN.labels(source=source).inc()

            env = RawEnvelope.from_dict(raw_obj) if isinstance(raw_obj, dict) else None
            if env is None:
                raise SchemaError("BAD_ENVELOPE:not_a_json_object")

            candidates = adapt(env, symbol_map=self.symbol_map)
        except Exception as exc:  # noqa: BLE001
            if raw_preview is None:
                NORMALIZER_IN.labels(source=source).inc()
                raw_preview = raw_bytes.decode("utf-8", errors="replace") if isinstance(raw_bytes, bytes) else raw_bytes
            reason = str(exc) if isinstance(exc, SchemaError) else f"PARSE_ERROR:{type(exc).__name__}"
            NORMALIZER_DLQ.labels(source=source, reason=reason_prefix(reason)).inc()
            return [], dlq_record(source=source, reason=reason, raw=raw_preview, stage="normalizer")

        proc_ms = current_ms if current_ms is not None else now_ms()
        lag_ms = max(0.0, float(proc_ms - env.ingest_ts_ms))
        NORMALIZER_LAG_MS.observe(lag_ms)

        accepted: list[CanonicalTrade] = []
        for trade in candidates:
            if self.dedup.is_duplicate(trade.event_id, current_ms=proc_ms):
                NORMALIZER_DUPLICATES.labels(source=source).inc()
                continue
            gap = self.gaps.observe(trade.exchange, trade.native_symbol or trade.symbol, trade.trade_id)
            if gap > 0:
                self.log.warning(
                    "Normalizer ghi nhận gap=%d trên %s [%s] tới trade_id=%s",
                    gap,
                    trade.exchange,
                    trade.native_symbol or trade.symbol,
                    trade.trade_id,
                )
            accepted.append(trade)

        if accepted:
            NORMALIZER_OUT.labels(source=source).inc(len(accepted))
        return accepted, None

    def process_eth_bytes(
        self,
        raw_bytes: bytes | str,
        *,
        current_ms: int | None = None,
    ) -> tuple[dict[str, Any] | None, dict[str, Any] | None]:
        """Xử lý 1 message từ `raw.eth.transfers`. Trả về `(canonical_eth_dict, dlq_dict_nếu_lỗi)`."""
        source = "eth"
        raw_preview: Any = None
        try:
            raw_obj = loads(raw_bytes)
            raw_preview = raw_obj
            NORMALIZER_IN.labels(source=source).inc()
            env = RawEnvelope.from_dict(raw_obj) if isinstance(raw_obj, dict) else None
            if env is None:
                raise SchemaError("BAD_ENVELOPE:not_a_json_object")
            transfer = adapt_eth_transfer(env)
        except Exception as exc:  # noqa: BLE001
            if raw_preview is None:
                NORMALIZER_IN.labels(source=source).inc()
                raw_preview = raw_bytes.decode("utf-8", errors="replace") if isinstance(raw_bytes, bytes) else raw_bytes
            reason = str(exc) if isinstance(exc, SchemaError) else f"PARSE_ERROR:{type(exc).__name__}"
            NORMALIZER_DLQ.labels(source=source, reason=reason_prefix(reason)).inc()
            return None, dlq_record(source=source, reason=reason, raw=raw_preview, stage="normalizer")

        proc_ms = current_ms if current_ms is not None else now_ms()
        NORMALIZER_LAG_MS.observe(max(0.0, float(proc_ms - env.ingest_ts_ms)))

        # Với reorg (`removed=True`), khóa khử trùng kèm thêm cờ `:retract` để không bị chặn bởi bản gốc!
        dedup_key = f"eth:{transfer['event_id']}:{'retract' if transfer['removed'] else 'add'}"
        if self.dedup.is_duplicate(dedup_key, current_ms=proc_ms):
            NORMALIZER_DUPLICATES.labels(source=source).inc()
            return None, None

        NORMALIZER_OUT.labels(source=source).inc()
        return transfer, None


class LocalNormalizerRunner:
    """Vòng lặp Kafka consumer -> `NormalizerEngine` -> Kafka producer với commit theo lô."""

    def __init__(
        self,
        *,
        group_id: str = "normalizer",
        from_beginning: bool = False,
        with_eth: bool = False,
        commit_batch_size: int = 500,
        commit_interval_s: float = 5.0,
    ) -> None:
        self.engine = NormalizerEngine()
        self.log = self.engine.log
        self.group_id = group_id
        self.from_beginning = from_beginning
        self.with_eth = with_eth
        self.commit_batch_size = commit_batch_size
        self.commit_interval_s = commit_interval_s
        self._running = True

    def stop(self) -> None:
        self._running = False

    def run(self) -> None:
        for sig_name in ("SIGINT", "SIGTERM"):
            sig = getattr(signal, sig_name, None)
            if sig is not None:
                signal.signal(sig, lambda _s, _f: self.stop())

        start_metrics_server()

        sub_topics = list(topics.ALL_RAW_TRADES)
        if self.with_eth:
            sub_topics.append(topics.RAW_ETH_TRANSFERS)

        consumer = make_consumer(
            self.group_id,
            sub_topics,
            from_beginning=self.from_beginning,
            **{"enable.auto.commit": False},
        )
        producer = make_producer()

        self.log.info(
            "Local Normalizer đã khởi động: group=%s from_beginning=%s topics=%s",
            self.group_id,
            self.from_beginning,
            sub_topics,
        )

        pending_commits = 0
        last_commit_ts = time.monotonic()

        try:
            while self._running:
                msg = consumer.poll(0.5)
                if msg is not None:
                    if msg.error():
                        if is_real_error(msg.error()):
                            self.log.error("Lỗi đọc Kafka tại Normalizer: %s", msg.error())
                    else:
                        in_topic = msg.topic()
                        if in_topic == topics.RAW_ETH_TRANSFERS:
                            eth_rec, dlq = self.engine.process_eth_bytes(msg.value())
                            if eth_rec is not None:
                                produce_json(
                                    producer,
                                    topics.CANONICAL_ETH_TRANSFERS,
                                    value=eth_rec,
                                    key=eth_rec["token_address"],
                                )
                            if dlq is not None:
                                produce_json(producer, topics.DLQ_ETH, value=dlq, key="eth")
                        else:
                            fb_src = infer_source_from_topic(in_topic)
                            trades, dlq = self.engine.process_trade_bytes(msg.value(), fallback_source=fb_src)
                            for trade in trades:
                                produce_json(
                                    producer,
                                    topics.CANONICAL_TRADES,
                                    value=trade,
                                    key=trade.symbol,
                                )
                            if dlq is not None:
                                produce_json(producer, topics.DLQ_TRADES, value=dlq, key=dlq["source"])

                        pending_commits += 1

                now_mono = time.monotonic()
                if pending_commits >= self.commit_batch_size or (
                    pending_commits > 0 and (now_mono - last_commit_ts) >= self.commit_interval_s
                ):
                    producer.flush(5.0)
                    consumer.commit(asynchronous=False)
                    pending_commits = 0
                    last_commit_ts = now_mono
        finally:
            self.log.info("Đang lưu nốt các bản ghi còn lại trước khi tắt Local Normalizer...")
            producer.flush(10.0)
            if pending_commits > 0:
                try:
                    consumer.commit(asynchronous=False)
                except Exception as exc:  # noqa: BLE001
                    self.log.warning("Không thể commit lô cuối khi tắt: %s", exc)
            consumer.close()
            self.log.info("Local Normalizer đã dừng hoàn toàn.")


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Chạy bộ chuẩn hóa dữ liệu (Normalizer) bằng Python thuần trên máy cá nhân / Docker apps."
    )
    parser.add_argument(
        "--from-beginning",
        action="store_true",
        help="Đọc từ đầu các topic raw.trades.* nếu consumer group chưa có offset.",
    )
    parser.add_argument(
        "--with-eth",
        action="store_true",
        help="Bật chuẩn hóa thêm cả topic raw.eth.transfers sang canonical.eth.transfers.",
    )
    parser.add_argument("--group-id", type=str, default="normalizer", help="Tên consumer group Kafka.")
    parser.add_argument("--batch-size", type=int, default=500, help="Số message mỗi lần commit offset.")
    args = parser.parse_args()

    runner = LocalNormalizerRunner(
        group_id=args.group_id,
        from_beginning=args.from_beginning,
        with_eth=args.with_eth,
        commit_batch_size=args.batch_size,
    )
    runner.run()


if __name__ == "__main__":
    main()
