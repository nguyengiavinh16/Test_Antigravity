"""
FILE: ingest/kafka_connect/bronze_sink.py
THUỘC PHẦN: Người 2 – Sao lưu luồng nóng xuống kho Bronze (Kafka -> MinIO)

NÓ LÀM GÌ:
    Đóng vai "nhân viên thủ kho" viết bằng Python thuần (thay thế nhẹ nhàng cho cụm
    Java Kafka Connect trên máy cá nhân 16 GB RAM):
      1. Đứng nghe đồng thời các topic `raw.trades.binance`, `raw.trades.coinbase`,
         `raw.trades.kraken`, `raw.trades.okx` và `canonical.trades`.
      2. Gom các message vào từng rổ theo `(topic, ngày UTC, giờ UTC, partition)`.
      3. Cứ mỗi khi rổ đầy `batch_size` bản ghi HOẶC đã trôi qua `flush_interval_seconds`
         giây (hoặc khi người dùng bấm Ctrl+C tắt máy), chương trình ghép các dòng JSON
         thành một file `.jsonl` và tải lên kho MinIO bucket `bronze` tại đường dẫn:
             `kafka/{topic}/date=YYYY-MM-DD/hour=HH/{ts}-{partition}.jsonl`
         (tức `s3://bronze/kafka/{topic}/date=YYYY-MM-DD/hour=HH/{ts}-{partition}.jsonl`).
      4. CHỈ SAU KHI MinIO xác nhận đã cất file an toàn thì mới báo cho Kafka đánh dấu
         "đã đọc xong" (`commit`), đảm bảo tắt máy đột ngột không bao giờ mất dữ liệu!

VÌ SAO CẦN:
    Chạy thêm một cụm Kafka Connect JVM tốn ~1–2 GB RAM chỉ để chép JSON sang MinIO.
    Có `bronze_sink.py` giúp cả nhóm lưu luồng hot-path xuống tầng Bronze ngay trên
    laptop cá nhân mà chỉ tốn vài chục MB RAM, đầu ra khớp 100% với `s3_sink.json`.

ĐẦU VÀO / ĐẦU RA:
    - Đầu vào: Kafka các topic `raw.trades.*` và `canonical.trades` (nhóm consumer `bronze-sink`).
    - Đầu ra : các đối tượng `.jsonl` trên MinIO bucket `bronze` (mặc định từ `settings.bronze_bucket`).

CÁCH CHẠY:
    python -m ingest.kafka_connect.bronze_sink
    python -m ingest.kafka_connect.bronze_sink --from-beginning --batch-size 1000 --flush-interval-seconds 15

THUẬT NGỮ & BẪY CẦN NHỚ:
    At-least-once delivery:
        Tắt `enable.auto.commit` và chỉ `commit()` sau khi `s3.put_object` thành công.
        Nếu chương trình sập trước khi tải lên MinIO, lần bật tới nó đọc lại đúng lô đó
        từ Kafka thay vì bị hụt dữ liệu.
    JSON Lines (`.jsonl`):
        Mỗi bản tin nằm trọn trên MỘT dòng duy nhất cách nhau bởi ký tự xuống dòng `\n`,
        không bọc mảng `[...]` bao ngoài — chuẩn ưa thích của Spark `spark.read.json(...)`.
"""

from __future__ import annotations

import argparse
import json
import signal
import time
from collections import defaultdict
from datetime import datetime, timezone
from typing import Any, Sequence

import boto3

from common import topics
from common.config import settings
from common.kafka_io import is_real_error, make_consumer
from common.log import setup_logging
from common.timeutils import now_ms, parse_iso_to_ms

DEFAULT_SINK_TOPICS: tuple[str, ...] = (*topics.ALL_RAW_TRADES, topics.CANONICAL_TRADES)


def extract_record_ts_ms(raw_bytes: bytes, fallback_ms: int) -> int:
    """Lấy thời điểm UTC (ms) từ bản tin (`event_ts_ms`, `ingest_ts_ms`, `event_ts`, `ingest_ts`) để xếp ngăn ngày/giờ."""
    try:
        obj = json.loads(raw_bytes)
        if isinstance(obj, dict):
            if obj.get("event_ts_ms") is not None:
                return int(obj["event_ts_ms"])
            if obj.get("ingest_ts_ms") is not None:
                return int(obj["ingest_ts_ms"])
            if obj.get("event_ts"):
                return parse_iso_to_ms(str(obj["event_ts"]))
            if obj.get("ingest_ts"):
                return parse_iso_to_ms(str(obj["ingest_ts"]))
    except Exception:  # noqa: BLE001
        pass
    return fallback_ms


def build_bronze_s3_key(topic: str, record_ts_ms: int, partition: int, flush_ts_ms: int) -> str:
    """Tạo đường dẫn khóa S3 bên trong bucket `bronze` đúng chuẩn `docs/data_contracts.md` mục 10.

    Ví dụ kết quả (trong bucket `bronze`):
        `kafka/raw.trades.binance/date=2026-11-16/hour=07/1794812460000-0.jsonl`
    => Đường dẫn đầy đủ: `bronze/kafka/raw.trades.binance/date=2026-11-16/hour=07/1794812460000-0.jsonl`.
    """
    dt = datetime.fromtimestamp(record_ts_ms / 1000.0, tz=timezone.utc)
    date_part = dt.strftime("%Y-%m-%d")
    hour_part = dt.strftime("%H")
    return f"kafka/{topic}/date={date_part}/hour={hour_part}/{flush_ts_ms}-{partition}.jsonl"


def format_jsonl_payload(lines: Sequence[bytes | str]) -> bytes:
    """Ghép danh sách các bản tin JSON thành khối bytes định dạng JSON Lines (mỗi bản ghi đúng 1 dòng)."""
    cleaned: list[str] = []
    for item in lines:
        text = item.decode("utf-8") if isinstance(item, bytes) else item
        # Thu gọn trên 1 dòng nếu chuỗi gốc lỡ chứa ký tự xuống dòng bên trong.
        one_line = text.strip()
        if "\n" in one_line or "\r" in one_line:
            try:
                one_line = json.dumps(json.loads(one_line), ensure_ascii=False, separators=(",", ":"))
            except json.JSONDecodeError:
                one_line = " ".join(one_line.splitlines())
        if one_line:
            cleaned.append(one_line)
    return ("\n".join(cleaned) + "\n").encode("utf-8") if cleaned else b""


def make_s3_client() -> Any:
    """Tạo client `boto3` trỏ vào MinIO/S3 theo cấu hình `common.config.settings`."""
    return boto3.client(
        "s3",
        endpoint_url=settings.s3_endpoint,
        aws_access_key_id=settings.s3_access_key,
        aws_secret_access_key=settings.s3_secret_key,
        region_name=settings.s3_region,
    )


class BronzeSinkRunner:
    """Bộ gom bản tin từ Kafka và đẩy định kỳ thành file `.jsonl` lên MinIO Bronze."""

    def __init__(
        self,
        sink_topics: Sequence[str] = DEFAULT_SINK_TOPICS,
        *,
        group_id: str = "bronze-sink",
        batch_size: int = 5_000,
        flush_interval_s: float = 30.0,
        from_beginning: bool = False,
        max_batches: int | None = None,
        s3_client: Any | None = None,
    ) -> None:
        self.log = setup_logging("bronze-sink")
        self.sink_topics = list(sink_topics)
        self.group_id = group_id
        self.batch_size = batch_size
        self.flush_interval_s = flush_interval_s
        self.from_beginning = from_beginning
        self.max_batches = max_batches
        self.s3 = s3_client or make_s3_client()
        self._running = True

        # Khóa gom nhóm: (topic, anchor_hour_ms, partition) -> danh sách bytes JSON
        self._buffers: dict[tuple[str, int, int], list[bytes]] = defaultdict(list)
        self._buffered_count = 0

    def stop(self) -> None:
        self._running = False

    def ingest_record(self, topic: str, partition: int, raw_value: bytes, fallback_ms: int | None = None) -> None:
        """Đưa 1 bản tin vào rổ tương ứng với giờ UTC của bản tin đó."""
        fb = fallback_ms if fallback_ms is not None else now_ms()
        ts_ms = extract_record_ts_ms(raw_value, fb)
        hour_anchor_ms = ts_ms - (ts_ms % 3_600_000)
        self._buffers[(topic, hour_anchor_ms, partition)].append(raw_value)
        self._buffered_count += 1

    def flush_all(self) -> int:
        """Đẩy toàn bộ các rổ đang có dữ liệu lên MinIO. Trả về số file `.jsonl` đã tạo."""
        if not self._buffers:
            return 0

        uploaded_files = 0
        flush_ms = now_ms()
        for (topic, hour_anchor_ms, partition), records in list(self._buffers.items()):
            if not records:
                continue
            body = format_jsonl_payload(records)
            if not body:
                continue
            key = build_bronze_s3_key(topic, hour_anchor_ms, partition, flush_ms)
            self.s3.put_object(
                Bucket=settings.bronze_bucket,
                Key=key,
                Body=body,
                ContentType="application/x-ndjson",
            )
            uploaded_files += 1
            self.log.info(
                "Đã lưu %d bản ghi -> s3://%s/%s (%d bytes)",
                len(records),
                settings.bronze_bucket,
                key,
                len(body),
            )

        self._buffers.clear()
        self._buffered_count = 0
        return uploaded_files

    def run(self) -> None:
        """Vòng lặp chính tiêu thụ Kafka -> gom lô -> tải lên MinIO -> commit offset."""
        for sig_name in ("SIGINT", "SIGTERM"):
            sig = getattr(signal, sig_name, None)
            if sig is not None:
                signal.signal(sig, lambda _s, _f: self.stop())

        consumer = make_consumer(
            self.group_id,
            self.sink_topics,
            from_beginning=self.from_beginning,
            **{"enable.auto.commit": False},
        )
        self.log.info(
            "Bronze sink khởi động: topics=%s batch_size=%d flush_interval=%.1fs bucket=%s",
            self.sink_topics,
            self.batch_size,
            self.flush_interval_s,
            settings.bronze_bucket,
        )

        last_flush = time.monotonic()
        batches_done = 0

        try:
            while self._running:
                msg = consumer.poll(1.0)
                if msg is not None:
                    if msg.error():
                        if is_real_error(msg.error()):
                            self.log.error("Lỗi đọc Kafka: %s", msg.error())
                    else:
                        _, kafka_ts = msg.timestamp()
                        fb_ms = kafka_ts if kafka_ts and kafka_ts > 0 else now_ms()
                        self.ingest_record(msg.topic(), msg.partition(), msg.value(), fallback_ms=fb_ms)

                elapsed = time.monotonic() - last_flush
                if self._buffered_count >= self.batch_size or (
                    self._buffered_count > 0 and elapsed >= self.flush_interval_s
                ):
                    files = self.flush_all()
                    consumer.commit(asynchronous=False)
                    last_flush = time.monotonic()
                    if files > 0:
                        batches_done += 1
                        if self.max_batches is not None and batches_done >= self.max_batches:
                            break
        finally:
            if self._buffered_count > 0:
                try:
                    self.flush_all()
                    consumer.commit(asynchronous=False)
                except Exception as exc:  # noqa: BLE001
                    self.log.error("Lỗi khi đẩy lô cuối cùng lúc tắt Bronze sink: %s", exc)
            consumer.close()
            self.log.info("Bronze sink đã dừng an toàn.")


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Gom các bản tin từ Kafka (raw.trades.*, canonical.trades) và lưu file .jsonl vào MinIO Bronze."
    )
    parser.add_argument(
        "--topics",
        type=str,
        default=",".join(DEFAULT_SINK_TOPICS),
        help="Danh sách topic cần lưu cách nhau bởi dấu phẩy.",
    )
    parser.add_argument("--group-id", type=str, default="bronze-sink", help="Tên consumer group Kafka.")
    parser.add_argument("--batch-size", type=int, default=5_000, help="Số bản ghi tối đa trước khi đóng file tải lên.")
    parser.add_argument(
        "--flush-interval-seconds",
        type=float,
        default=30.0,
        help="Thời gian tối đa (giây) giữ dữ liệu trong bộ nhớ trước khi tải lên MinIO.",
    )
    parser.add_argument("--from-beginning", action="store_true", help="Đọc lại từ đầu topic nếu group chưa có offset.")
    parser.add_argument("--max-batches", type=int, default=None, help="Tự dừng sau N lần tải lên (dùng khi test).")
    args = parser.parse_args()

    topic_list = [t.strip() for t in args.topics.split(",") if t.strip()]
    runner = BronzeSinkRunner(
        topic_list,
        group_id=args.group_id,
        batch_size=args.batch_size,
        flush_interval_s=args.flush_interval_seconds,
        from_beginning=args.from_beginning,
        max_batches=args.max_batches,
    )
    runner.run()


if __name__ == "__main__":
    main()
