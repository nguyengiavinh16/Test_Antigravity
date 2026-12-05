"""
FILE: streaming/detector/local_runner.py
THUỘC PHẦN: Người 3 – Phát hiện bất thường thời gian thực (Real-time Detection)

NÓ LÀM GÌ:
    Chương trình chạy Detector trực tiếp bằng Python thuần trên máy cá nhân hoặc
    container Docker nhẹ (`profile: apps`), không cần bật cụm Apache Flink nặng nề.

    Hãy hình dung đây là người nhân viên trực tổng đài:
      1. Ngồi nghe hòm thư Kafka `canonical.trades` (consumer group `detector`).
      2. Đưa từng giao dịch cho bộ não `DetectorEngine` phân tích.
      3. Phân phát kết quả đầu ra về đúng nơi quy định:
         - Feature cửa sổ -> gửi vào topic `features.symbol_1m` (key `exchange:symbol`)
           đồng thời ghi bản mới nhất vào Redis `features:last:{exchange}:{symbol}`
           để API của Người 5 đọc siêu nhanh.
         - Cảnh báo -> gửi vào topic `alerts` (key `symbol`).
         - Giao dịch đến trễ -> gửi vào topic `late.trades` (key `symbol`).
         - Bản ghi hỏng không đúng schema -> gửi vào `dlq.trades`.
      4. Khi thị trường vắng khách (idle), định kỳ mỗi giây tự động nhích đồng hồ
         watermark cho các luồng `live` để cửa sổ vẫn chốt đúng hạn.

VÌ SAO CẦN:
    Một cụm Flink đầy đủ tốn thêm 2–3 GB RAM. Nhờ có `local_runner.py` dùng chung
    100% logic của `DetectorEngine`, cả nhóm có thể bật Docker Compose gọn nhẹ trên
    laptop 16 GB RAM mà vẫn chạy xuyên suốt từ WebSocket -> Kafka -> Alert -> Dashboard.

ĐẦU VÀO / ĐẦU RA:
    - Đầu vào: Kafka topic `canonical.trades` (+ Redis `baseline:*`, `wallet_risk:*`,
      `inflow:risky:*`, `model:pump:current` nếu có).
    - Đầu ra: Kafka topics `features.symbol_1m`, `alerts`, `late.trades`, `dlq.trades`;
      Redis key `features:last:{exchange}:{symbol}`; Prometheus `/metrics` cổng 9100.

CÁCH CHẠY:
    Từ thư mục gốc repo:
        python -m streaming.detector.local_runner
        python -m streaming.detector.local_runner --from-beginning

THUẬT NGỮ:
    - Consumer group (`detector`): nhóm người đọc chung một topic. Nếu mở 2 tiến trình
      cùng group `detector`, Kafka tự chia đôi số partition cho 2 bên cùng gánh tải.
    - Best-effort Redis write: cố gắng ghi vào Redis nếu Redis sống; nếu Redis tắt thì
      chỉ ghi chú cảnh báo nhẹ và tiếp tục chạy Kafka bình thường, không dừng hệ thống.
"""

from __future__ import annotations

import argparse
import json
import logging
import signal
import time
from typing import Any

from common import topics
from common.config import settings
from common.kafka_io import is_real_error, make_consumer, make_producer, produce_json
from common.log import setup_logging
from common.schemas import Alert, CanonicalTrade, SchemaError, dlq_record, loads
from common.timeutils import now_ms
from streaming.detector.engine import DetectorEngine, DetectorOutput
from streaming.detector.metrics import start_metrics_server

log = logging.getLogger(__name__)


class _BestEffortRedisWriter:
    """Ghi `features:last:{exchange}:{symbol}` vào Redis mà không bao giờ làm gãy luồng chính."""

    def __init__(self, redis_url: str | None = None, backoff_s: float = 15.0) -> None:
        self._redis_url = redis_url or settings.redis_url
        self._backoff_s = float(backoff_s)
        self._client: Any | None = None
        self._next_retry_at: float = 0.0

    def write_latest_feature(self, feat_dict: dict) -> None:
        now = time.monotonic()
        if now < self._next_retry_at:
            return
        if self._client is None:
            try:
                import redis

                self._client = redis.Redis.from_url(
                    self._redis_url,
                    decode_responses=True,
                    socket_connect_timeout=1.0,
                    socket_timeout=1.0,
                )
            except Exception as exc:
                self._next_retry_at = now + self._backoff_s
                log.warning("Không kết nối được Redis để lưu features:last (thử lại sau): %s", exc)
                return

        key = f"features:last:{feat_dict['exchange']}:{feat_dict['symbol']}"
        try:
            payload = json.dumps(feat_dict, ensure_ascii=False, separators=(",", ":"))
            self._client.set(key, payload)
        except Exception as exc:
            self._next_retry_at = now + self._backoff_s
            log.warning("Ghi Redis key %s thất bại (tạm ngưng %.0fs): %s", key, self._backoff_s, exc)


def dispatch_outputs(
    outputs: list[DetectorOutput],
    producer: Any,
    redis_writer: _BestEffortRedisWriter | None = None,
) -> None:
    """Đẩy danh sách kết quả từ `DetectorEngine` ra các Kafka topic và Redis tương ứng."""
    for kind, item in outputs:
        if kind == "features":
            assert isinstance(item, dict)
            msg_key = f"{item['exchange']}:{item['symbol']}"
            produce_json(producer, topics.FEATURES_SYMBOL_1M, value=item, key=msg_key)
            # Chỉ lưu cửa sổ 1 phút (60s) vào `features:last:*` để API luôn nhận đúng
            # cây nến 1 phút gần nhất thay vì bị cửa sổ 5 phút ghi đè xen kẽ.
            if redis_writer is not None and item.get("window_size_s") == 60:
                redis_writer.write_latest_feature(item)
        elif kind == "alert":
            assert isinstance(item, Alert)
            alert_dict = item.to_dict()
            produce_json(producer, topics.ALERTS, value=alert_dict, key=item.symbol)
            log.info(
                "ALERT [%s] %s %s risk=%.3f severity=%s case=%s",
                item.alert_type,
                item.exchange,
                item.symbol,
                item.risk_score,
                alert_dict["severity"],
                item.case_id,
            )
        elif kind == "late":
            assert isinstance(item, dict)
            produce_json(producer, topics.LATE_TRADES, value=item, key=item["symbol"])


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="CryptoGuard Real-time Detector – bản chạy local Python trên Kafka."
    )
    parser.add_argument(
        "--from-beginning",
        action="store_true",
        help="Đọc lại topic canonical.trades từ offset đầu tiên nếu consumer group chưa có offset.",
    )
    parser.add_argument(
        "--group-id",
        default="detector",
        help="Tên Kafka consumer group (mặc định: detector).",
    )
    parser.add_argument(
        "--flush-interval-s",
        type=float,
        default=1.0,
        help="Chu kỳ (giây) tự động đẩy watermark đóng cửa sổ khi luồng live rảnh.",
    )
    parser.add_argument(
        "--replay-idle-flush-s",
        type=float,
        default=5.0,
        help="Sau bao nhiêu giây không còn bản ghi mới thì tự chốt nốt cửa sổ cuối của phiên replay.",
    )
    return parser.parse_args(argv)


def run(argv: list[str] | None = None) -> None:
    args = parse_args(argv)
    setup_logging("detector")
    start_metrics_server()

    engine = DetectorEngine(use_external_services=True)
    redis_writer = _BestEffortRedisWriter()
    consumer = make_consumer(
        group_id=args.group_id,
        topics=[topics.CANONICAL_TRADES],
        from_beginning=args.from_beginning,
    )
    producer = make_producer()

    running = True

    def _handle_stop(signum: int, _frame: Any) -> None:
        nonlocal running
        log.info("Nhận tín hiệu dừng (%s), đang chốt cửa sổ cuối và flush Kafka...", signum)
        running = False

    signal.signal(signal.SIGINT, _handle_stop)
    signal.signal(signal.SIGTERM, _handle_stop)

    log.info(
        "Detector local_runner khởi động | kafka=%s | group=%s | from_beginning=%s | watermark=%ds",
        settings.kafka_bootstrap,
        args.group_id,
        args.from_beginning,
        settings.watermark_seconds,
    )

    last_live_flush = time.monotonic()
    last_msg_seen_at: float | None = None
    replay_flushed_after_idle = False

    try:
        while running:
            msg = consumer.poll(timeout=0.5)
            now_mono = time.monotonic()

            if msg is not None:
                if is_real_error(msg.error()):
                    log.error("Lỗi đọc Kafka: %s", msg.error())
                elif msg.error() is None:
                    last_msg_seen_at = now_mono
                    replay_flushed_after_idle = False
                    raw_bytes = msg.value()
                    try:
                        payload = loads(raw_bytes)
                        trade = CanonicalTrade.from_dict(payload)
                        outputs = engine.process_trade(trade)
                        dispatch_outputs(outputs, producer, redis_writer)
                    except (SchemaError, ValueError, KeyError, json.JSONDecodeError) as exc:
                        raw_preview = (
                            raw_bytes.decode("utf-8", errors="replace")
                            if isinstance(raw_bytes, (bytes, bytearray))
                            else str(raw_bytes)
                        )
                        log.warning("Bản ghi canonical.trades lỗi schema (%s) -> chuyển DLQ", exc)
                        dlq = dlq_record(
                            source=topics.CANONICAL_TRADES,
                            reason=str(exc),
                            raw=raw_preview,
                            stage="detector",
                        )
                        produce_json(
                            producer,
                            topics.DLQ_TRADES,
                            value=dlq,
                            key="canonical.trades",
                        )

            # Bẫy cực kỳ quan trọng khi trộn cả dữ liệu live và dữ liệu replay lịch sử:
            # - Chỉ dùng giờ đồng hồ thật (`now_ms()`) để đẩy watermark cho những cặp coin
            #   đang chạy ở chế độ `live`. Nếu đẩy giờ năm 2026 vào một cặp đang replay dữ liệu
            #   năm 2024 lúc mạng khựng 1 giây, mọi giao dịch còn lại của năm 2024 sẽ bị coi là trễ!
            if (now_mono - last_live_flush) >= args.flush_interval_s:
                last_live_flush = now_mono
                live_wm = now_ms() - settings.watermark_seconds * 1000
                for ex, sym in engine.live_keys():
                    flushed = engine.advance_watermark(live_wm, exchange=ex, symbol=sym)
                    if flushed:
                        dispatch_outputs(flushed, producer, redis_writer)

                # Nếu phiên replay đã đọc hết sạch message và đứng yên quá `replay_idle_flush_s`,
                # chốt nốt cửa sổ cuối cùng đang mở của các cặp replay để bài đánh giá không sót phút cuối.
                if (
                    last_msg_seen_at is not None
                    and not replay_flushed_after_idle
                    and (now_mono - last_msg_seen_at) >= args.replay_idle_flush_s
                ):
                    for ex, sym in list(engine.window_aggregator.active_keys()):
                        if engine.source_mode_of(ex, sym) == "replay":
                            max_ts = engine.window_aggregator.max_event_ts_ms(ex, sym)
                            if max_ts is not None:
                                # Đẩy đủ thêm 300s để đóng cả cửa sổ 1m và 5m cuối cùng của đợt replay.
                                flushed = engine.advance_watermark(
                                    max_ts + 300_000, exchange=ex, symbol=sym
                                )
                                if flushed:
                                    dispatch_outputs(flushed, producer, redis_writer)
                    replay_flushed_after_idle = True

    finally:
        final_outputs = engine.flush_all()
        if final_outputs:
            dispatch_outputs(final_outputs, producer, redis_writer)
        producer.flush(10.0)
        consumer.close()
        log.info("Detector local_runner đã dừng an toàn.")


if __name__ == "__main__":
    run()
