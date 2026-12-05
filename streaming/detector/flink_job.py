"""
FILE: streaming/detector/flink_job.py
THUỘC PHẦN: Người 3 – Phát hiện bất thường thời gian thực (Real-time Detection)

NÓ LÀM GÌ:
    Phiên bản xử lý luồng phân tán trên cụm **Apache Flink 1.20 (PyFlink DataStream)**
    của bộ Detector, dùng lại trọn vẹn các module logic thuần (`windows.py`,
    `baseline.py`, `rules.py`, `cases.py`, `enrich.py`, `engine.py`).

    Hãy hình dung sự khác biệt giữa `local_runner.py` và `flink_job.py`:
      - `local_runner.py` giống một đầu bếp giỏi đứng nấu trong một căn bếp nhỏ.
      - `flink_job.py` là một dây chuyền bếp công nghiệp gồm nhiều TaskManager chạy
        song song trên Kubernetes: Flink chia các cặp coin theo khóa `(exchange, symbol)`
        (`key_by`), tự động quản lý đồng hồ `WatermarkStrategy`, hẹn giờ đóng cửa sổ
        bằng `Event-Time Timer`, tách bản ghi trễ sang luồng phụ (`OutputTag`), và tự
        chụp ảnh trạng thái định kỳ (checkpoint RocksDB) để nếu một máy chủ sập thì máy
        khác khôi phục chạy tiếp không mất dữ liệu.

VÌ SAO CẦN:
    - Đáp ứng yêu cầu cốt lõi của môn Big Data về xử lý luồng có trạng thái (stateful
      stream processing), khả năng mở rộng ngang (tăng `parallelism`) và chịu lỗi
      (fault tolerance) khi demo tắt pod TaskManager trên Kubernetes.
    - Được thiết kế **an toàn khi import** (`import-safe`): máy cá nhân Windows chạy
      Python 3.13 chưa cài `apache-flink` vẫn import và kiểm thử file này bình thường.

ĐẦU VÀO / ĐẦU RA:
    - Đầu vào: `KafkaSource` đọc topic `canonical.trades` với `BoundedOutOfOrderness`
      watermark `settings.watermark_seconds` trích xuất từ `event_ts_ms`.
    - Đầu ra:
      + Luồng chính -> `KafkaSink` ghi topic `features.symbol_1m` (+ ghi best-effort
        Redis `features:last:{exchange}:{symbol}`).
      + Side output `alerts` -> `KafkaSink` ghi topic `alerts`.
      + Side output `late_trades` -> `KafkaSink` ghi topic `late.trades`.

CÁCH CHẠY (SUBMIT JOB LÊN CỤM FLINK):
    1. Trên Docker Compose (bật profile `flink`, nhớ dừng container `detector` local):
        docker compose --profile flink up -d --build
        docker compose stop detector
        docker compose exec flink-jobmanager flink run -d \
            -py /opt/cryptoguard/streaming/detector/flink_job.py \
            --pyFiles /opt/cryptoguard

    2. Trên cụm Kubernetes (qua JobManager deployment):
        kubectl exec -n cryptoguard deploy/flink-jobmanager -- flink run -d \
            -py /opt/cryptoguard/streaming/detector/flink_job.py \
            --pyFiles /opt/cryptoguard \
            -- --parallelism 4

THUẬT NGỮ:
    - `WatermarkStrategy.for_bounded_out_of_orderness`: báo cho Flink biết các bản ghi
      có thể đến lệch thứ tự tối đa bao nhiêu giây (`WATERMARK_SECONDS`, mặc định 5s).
    - `key_by`: gom mọi giao dịch của cùng `(exchange, symbol)` về đúng một worker xử lý
      để cửa sổ 1m/5m và hồ sơ case của coin đó luôn nhất quán.
    - `KeyedProcessFunction` & `Event-Time Timer`: đặt chuông hẹn giờ theo thời gian sự
      kiện (ví dụ hẹn đúng mốc 07:01:00). Khi watermark của Flink vượt qua mốc đó, hàm
      `on_timer` tự nổ để chốt cửa sổ dù không còn giao dịch mới nào chảy tới.
    - `Side Output` (`OutputTag`): "cửa ngách" để một toán tử Flink phát ra nhiều luồng
      dữ liệu khác kiểu nhau (luồng chính là `features`, cửa ngách 1 là `alerts`, cửa
      ngách 2 là `late.trades`).
"""

from __future__ import annotations

import argparse
import json
import logging
from typing import Any

from common import topics
from common.config import settings
from common.log import setup_logging
from common.metrics import start_metrics_server
from common.schemas import Alert, CanonicalTrade, SchemaError, dlq_record, loads
from common.timeutils import floor_ms
from streaming.detector.engine import DetectorEngine, DetectorOutput
from streaming.detector.local_runner import _BestEffortRedisWriter

log = logging.getLogger(__name__)

# Bảo vệ toàn bộ câu lệnh import của PyFlink để môi trường dev nhẹ (.venv Python 3.13)
# không cài `apache-flink` vẫn import, kiểm tra cú pháp và test logic lõi bình thường.
try:
    from pyflink.common import Duration, SimpleStringSchema, Types, WatermarkStrategy
    from pyflink.common.watermark_strategy import TimestampAssigner
    from pyflink.datastream import (
        KeyedProcessFunction,
        OutputTag,
        RuntimeContext,
        StreamExecutionEnvironment,
    )
    from pyflink.datastream.connectors.base import DeliveryGuarantee
    from pyflink.datastream.connectors.kafka import (
        KafkaOffsetsInitializer,
        KafkaRecordSerializationSchema,
        KafkaSink,
        KafkaSource,
    )
    from pyflink.table import DataTypes, Schema, StreamTableEnvironment

    PYFLINK_AVAILABLE = True
except ImportError:  # pragma: no cover - chạy trên máy dev không cài apache-flink
    PYFLINK_AVAILABLE = False
    Duration = Any  # type: ignore[assignment,misc]
    SimpleStringSchema = Any  # type: ignore[assignment,misc]
    Types = Any  # type: ignore[assignment,misc]
    WatermarkStrategy = Any  # type: ignore[assignment,misc]
    TimestampAssigner = object  # type: ignore[assignment,misc]
    KeyedProcessFunction = object  # type: ignore[assignment,misc]
    OutputTag = Any  # type: ignore[assignment,misc]
    RuntimeContext = Any  # type: ignore[assignment,misc]
    StreamExecutionEnvironment = Any  # type: ignore[assignment,misc]
    DeliveryGuarantee = Any  # type: ignore[assignment,misc]
    KafkaOffsetsInitializer = Any  # type: ignore[assignment,misc]
    KafkaRecordSerializationSchema = Any  # type: ignore[assignment,misc]
    KafkaSink = Any  # type: ignore[assignment,misc]
    KafkaSource = Any  # type: ignore[assignment,misc]
    DataTypes = Any  # type: ignore[assignment,misc]
    Schema = Any  # type: ignore[assignment,misc]
    StreamTableEnvironment = Any  # type: ignore[assignment,misc]


def extract_event_ts_ms(raw_json: str) -> int:
    """Rút `event_ts_ms` từ chuỗi JSON của `canonical.trades` cho WatermarkAssigner."""
    try:
        data = json.loads(raw_json)
        return int(data["event_ts_ms"])
    except Exception:
        return 0


def extract_stream_key(raw_json: str) -> str:
    """Tạo khóa phân hoạch theo `base` (vd `PEPE`, `BTC`) để `CrossVenueRule` gom đủ
    mọi sàn của cùng đồng coin vào cùng một subtask ngay cả khi `parallelism > 1`.
    """
    try:
        data = json.loads(raw_json)
        base = str(data.get("base") or "").strip().upper()
        if base:
            return base
        sym = str(data.get("symbol") or "").strip().upper()
        return sym.split("-", 1)[0] if sym else "UNKNOWN"
    except Exception:
        return "UNKNOWN"


def serialize_json(data: dict) -> str:
    return json.dumps(data, ensure_ascii=False, separators=(",", ":"))


class FlinkDetectorAdapter:
    """Lớp cầu nối thuần Python bọc quanh `DetectorEngine` cho toán tử `KeyedProcessFunction`.

    Tách riêng lớp này giúp kiểm thử toàn bộ chu trình `process_json` và `on_timer`
    trong `pytest` mà không cần khởi chạy JVM của Flink!
    """

    def __init__(
        self,
        engine: DetectorEngine | None = None,
        redis_writer: _BestEffortRedisWriter | None = None,
    ) -> None:
        self.engine = engine or DetectorEngine(use_external_services=True)
        self.redis_writer = redis_writer

    def process_raw_element(
        self,
        raw_json: str,
    ) -> tuple[list[int], list[tuple[str, str]]]:
        """Xử lý một chuỗi JSON giao dịch.

        Trả về `(timers_to_register_ms, tagged_json_records)` trong đó mỗi bản ghi đầu ra
        mang nhãn `"features"`, `"alerts"`, `"late_trades"`, hoặc `"dlq_trades"`.
        """
        try:
            trade = CanonicalTrade.from_dict(loads(raw_json))
        except (SchemaError, ValueError, KeyError, json.JSONDecodeError) as exc:
            log.warning("Đẩy bản ghi canonical.trades hỏng sang dlq.trades trong Flink job: %s", exc)
            dlq_rec = dlq_record(
                source="canonical",
                reason=f"DETECTOR_PARSE_ERROR:{type(exc).__name__}",
                raw=raw_json,
                stage="detector",
            )
            return [], [("dlq_trades", serialize_json(dlq_rec))]

        timers = [
            floor_ms(trade.event_ts_ms, size_s * 1000) + size_s * 1000
            for size_s in self.engine.window_aggregator.window_sizes_s
        ]
        outputs = self.engine.process_trade(trade)
        return timers, self._encode_outputs(outputs)

    def trigger_timer(
        self,
        key_str: str,
        timestamp_ms: int,
    ) -> list[tuple[str, str]]:
        """Khi chuông event-time tại `timestamp_ms` nổ, đóng các cửa sổ kết thúc `<= timestamp_ms`."""
        if ":" in key_str:
            exchange, symbol = key_str.split(":", 1)
            outputs = self.engine.advance_watermark(
                watermark_ms=timestamp_ms,
                exchange=exchange,
                symbol=symbol,
            )
        else:
            outputs = self.engine.advance_watermark(watermark_ms=timestamp_ms)
        return self._encode_outputs(outputs)

    def _encode_outputs(self, outputs: list[DetectorOutput]) -> list[tuple[str, str]]:
        encoded: list[tuple[str, str]] = []
        for kind, item in outputs:
            if kind == "features":
                assert isinstance(item, dict)
                if self.redis_writer is not None and item.get("window_size_s") == 60:
                    self.redis_writer.write_latest_feature(item)
                encoded.append(("features", serialize_json(item)))
            elif kind == "alert":
                assert isinstance(item, Alert)
                encoded.append(("alerts", serialize_json(item.to_dict())))
            elif kind == "late":
                assert isinstance(item, dict)
                encoded.append(("late_trades", serialize_json(item)))
        return encoded


if PYFLINK_AVAILABLE:

    class CanonicalTimestampAssigner(TimestampAssigner):
        """Gán timestamp event-time (`event_ts_ms`) cho từng bản ghi đọc từ Kafka."""

        def extract_timestamp(self, value: Any, record_timestamp: int) -> int:
            ts = extract_event_ts_ms(str(value))
            return ts if ts > 0 else record_timestamp

    class DetectorKeyedProcessFunction(KeyedProcessFunction):
        """Toán tử stateful xử lý từng luồng `base` bằng `DetectorEngine`."""

        def __init__(self, alerts_tag: OutputTag, late_tag: OutputTag, dlq_tag: OutputTag) -> None:
            self._alerts_tag = alerts_tag
            self._late_tag = late_tag
            self._dlq_tag = dlq_tag
            self._adapter: FlinkDetectorAdapter | None = None

        def open(self, runtime_context: RuntimeContext) -> None:
            setup_logging("detector-flink")
            try:
                start_metrics_server()
            except OSError:
                pass
            self._adapter = FlinkDetectorAdapter(
                engine=DetectorEngine(use_external_services=True),
                redis_writer=_BestEffortRedisWriter(),
            )

        def process_element(self, value: str, ctx: KeyedProcessFunction.Context):
            assert self._adapter is not None
            timers, records = self._adapter.process_raw_element(value)
            timer_service = ctx.timer_service()
            for t_ms in timers:
                timer_service.register_event_time_timer(t_ms)

            for stream_name, json_str in records:
                if stream_name == "features":
                    yield json_str
                elif stream_name == "alerts":
                    yield self._alerts_tag, json_str
                elif stream_name == "late_trades":
                    yield self._late_tag, json_str
                elif stream_name == "dlq_trades":
                    yield self._dlq_tag, json_str

        def on_timer(self, timestamp: int, ctx: KeyedProcessFunction.OnTimerContext):
            assert self._adapter is not None
            current_key = str(ctx.get_current_key())
            records = self._adapter.trigger_timer(current_key, timestamp)
            for stream_name, json_str in records:
                if stream_name == "features":
                    yield json_str
                elif stream_name == "alerts":
                    yield self._alerts_tag, json_str
                elif stream_name == "late_trades":
                    yield self._late_tag, json_str


def _extract_feature_key(json_str: str) -> str:
    try:
        obj = json.loads(json_str)
        return f"{obj.get('exchange', 'unknown')}:{obj.get('symbol', 'UNKNOWN')}"
    except Exception:
        return "unknown:UNKNOWN"


def _extract_symbol_key(json_str: str) -> str:
    try:
        return str(json.loads(json_str).get("symbol") or "UNKNOWN")
    except Exception:
        return "UNKNOWN"


def _extract_dlq_key(json_str: str) -> str:
    try:
        return str(json.loads(json_str).get("source") or "canonical")
    except Exception:
        return "canonical"


def _register_kafka_keyed_sink(t_env: Any, table_name: str, topic_name: str, bootstrap: str) -> None:
    t_env.execute_sql(
        f"""
        CREATE TEMPORARY TABLE {table_name} (
            msg_key STRING,
            msg_val STRING
        ) WITH (
            'connector' = 'kafka',
            'topic' = '{topic_name}',
            'properties.bootstrap.servers' = '{bootstrap}',
            'key.format' = 'raw',
            'key.fields' = 'msg_key',
            'value.format' = 'raw',
            'value.fields-include' = 'EXCEPT_KEY'
        )
        """
    )


def build_flink_job(
    from_beginning: bool = False,
    group_id: str = "detector-flink",
    parallelism: int | None = None,
) -> tuple[Any, Any]:
    """Lắp ráp đồ thị luồng PyFlink DataStream + Table StatementSet hoàn chỉnh cho Detector."""
    if not PYFLINK_AVAILABLE:
        raise RuntimeError(
            "Không tìm thấy gói 'apache-flink' (pyflink). Hãy chạy job bên trong container "
            "cryptoguard/flink:dev hoặc dùng `python -m streaming.detector.local_runner` trên máy cá nhân."
        )

    env = StreamExecutionEnvironment.get_execution_environment()
    if parallelism is not None and parallelism > 0:
        env.set_parallelism(int(parallelism))
    # Bật checkpoint mỗi 30 giây để đảm bảo khôi phục offset và trạng thái khi TaskManager sập.
    env.enable_checkpointing(30_000)

    offsets = (
        KafkaOffsetsInitializer.earliest()
        if from_beginning
        else KafkaOffsetsInitializer.latest()
    )
    source = (
        KafkaSource.builder()
        .set_bootstrap_servers(settings.kafka_bootstrap)
        .set_topics(topics.CANONICAL_TRADES)
        .set_group_id(group_id)
        .set_starting_offsets(offsets)
        .set_value_only_deserializer(SimpleStringSchema())
        .build()
    )

    watermark_strategy = (
        WatermarkStrategy.for_bounded_out_of_orderness(
            Duration.of_seconds(settings.watermark_seconds)
        )
        .with_timestamp_assigner(CanonicalTimestampAssigner())
        .with_idleness(Duration.of_seconds(30))
    )

    alerts_tag = OutputTag("alerts", Types.STRING())
    late_tag = OutputTag("late_trades", Types.STRING())
    dlq_tag = OutputTag("dlq_trades", Types.STRING())

    raw_stream = env.from_source(source, watermark_strategy, "canonical-trades-source")
    keyed_stream = raw_stream.key_by(extract_stream_key, key_type=Types.STRING())

    features_stream = keyed_stream.process(
        DetectorKeyedProcessFunction(alerts_tag=alerts_tag, late_tag=late_tag, dlq_tag=dlq_tag),
        output_type=Types.STRING(),
    ).name("cryptoguard-realtime-detector")

    alerts_stream = features_stream.get_side_output(alerts_tag)
    late_stream = features_stream.get_side_output(late_tag)
    dlq_stream = features_stream.get_side_output(dlq_tag)

    t_env = StreamTableEnvironment.create(env)
    _register_kafka_keyed_sink(t_env, "features_sink", topics.FEATURES_SYMBOL_1M, settings.kafka_bootstrap)
    _register_kafka_keyed_sink(t_env, "alerts_sink", topics.ALERTS, settings.kafka_bootstrap)
    _register_kafka_keyed_sink(t_env, "late_sink", topics.LATE_TRADES, settings.kafka_bootstrap)
    _register_kafka_keyed_sink(t_env, "dlq_sink", topics.DLQ_TRADES, settings.kafka_bootstrap)

    row_type = Types.ROW_NAMED(["msg_key", "msg_val"], [Types.STRING(), Types.STRING()])
    row_schema = (
        Schema.new_builder()
        .column("msg_key", DataTypes.STRING())
        .column("msg_val", DataTypes.STRING())
        .build()
    )

    stmt_set = t_env.create_statement_set()
    stmt_set.add_insert(
        "features_sink",
        t_env.from_data_stream(features_stream.map(lambda s: (_extract_feature_key(s), s), output_type=row_type), row_schema),
    )
    stmt_set.add_insert(
        "alerts_sink",
        t_env.from_data_stream(alerts_stream.map(lambda s: (_extract_symbol_key(s), s), output_type=row_type), row_schema),
    )
    stmt_set.add_insert(
        "late_sink",
        t_env.from_data_stream(late_stream.map(lambda s: (_extract_symbol_key(s), s), output_type=row_type), row_schema),
    )
    stmt_set.add_insert(
        "dlq_sink",
        t_env.from_data_stream(dlq_stream.map(lambda s: (_extract_dlq_key(s), s), output_type=row_type), row_schema),
    )
    return env, stmt_set


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="CryptoGuard PyFlink Real-time Detector Job")
    parser.add_argument(
        "--from-beginning",
        action="store_true",
        help="Đọc topic canonical.trades từ offset đầu tiên.",
    )
    parser.add_argument(
        "--group-id",
        default="detector-flink",
        help="Kafka consumer group cho job Flink (mặc định: detector-flink).",
    )
    parser.add_argument(
        "--parallelism",
        type=int,
        default=None,
        help="Độ song song của job Flink (mặc định theo cấu hình cụm).",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> None:
    args = parse_args(argv)
    setup_logging("detector-flink")
    try:
        start_metrics_server()
    except OSError:
        pass
    _env, stmt_set = build_flink_job(
        from_beginning=args.from_beginning,
        group_id=args.group_id,
        parallelism=args.parallelism,
    )
    stmt_set.execute().wait()


if __name__ == "__main__":
    main()
