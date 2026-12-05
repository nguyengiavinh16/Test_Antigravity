"""
FILE: streaming/normalizer/flink_job.py
THUỘC PHẦN: Người 2 – Chuẩn hóa luồng dữ liệu phân tán với Apache PyFlink

NÓ LÀM GÌ:
    Đây là phiên bản "nhà máy công nghiệp" của bộ chuẩn hóa chạy trên cụm Apache Flink
    (song hành cùng bản gọn nhẹ `local_runner.py`). Nó dùng ĐÚNG CÙNG MỘT hàm dịch thuật
    `streaming.normalizer.adapters.adapt()` nhưng tận dụng sức mạnh phân tán của Flink:
      1. `KafkaSource` tự động quét mọi topic khớp mẫu biểu thức chính quy `raw\\.trades\\..*`
         (Binance, Coinbase, Kraken, OKX).
      2. Bước `ProcessFunction` gọi `adapt()`: bản ghi sạch đi theo đường chính, bản ghi
         lỗi đi rẽ sang ngõ phụ (`OutputTag("dlq")`) mà không làm dừng băng chuyền.
      3. Chia nhánh theo `event_id` (`key_by`) và dùng bộ nhớ trạng thái chịu lỗi của Flink
         (`ValueState` gắn `StateTtlConfig` 10 phút trên RocksDB) để khử trùng lặp ngay cả
         khi một máy chủ TaskManager bị sập rồi sống dậy từ checkpoint!
      4. Gắn dấu thời gian sự kiện (`event_ts_ms`) và đường giới hạn trễ `Watermark`
         (`settings.watermark_seconds`, mặc định 5 giây) cho dòng chảy.
      5. Ghi luồng chính vào `canonical.trades` (message key = `symbol` chung, ví dụ `PEPE-USDT`)
         và luồng ngõ phụ vào `dlq.trades` (message key = `source`).

VÌ SAO CẦN:
    Khi mở rộng lên 4 sàn × hàng chục cặp coin hoặc bắn replay tốc độ x100 để kiểm tra
    chịu tải (mục 7 của brief), 1 tiến trình Python đơn lẻ sẽ bị nghẽn CPU. PyFlink cho
    phép chia tải ra nhiều slot song song và lưu checkpoint định kỳ 30 giây.

    LƯU Ý QUAN TRỌNG VỀ IMPORT:
    Trên máy cá nhân Windows dùng Python 3.13 (`.venv`), gói `apache-flink==1.20.0` KHÔNG
    được cài đặt (nó nằm trong Docker image Flink chạy Python 3.10). Vì vậy mọi lệnh
    `import pyflink...` đều được đặt gọn bên trong hàm thực thi để file này luôn import
    an toàn 100% khi chạy `pytest` trên máy cá nhân!

ĐẦU VÀO / ĐẦU RA:
    - Đầu vào: Kafka các topic khớp `raw\\.trades\\..*` (địa chỉ lấy từ `KAFKA_BOOTSTRAP`).
    - Đầu ra :
        + Kafka `canonical.trades` (key = `symbol`, value = JSON `CanonicalTrade`).
        + Kafka `dlq.trades`       (key = `source`, value = JSON `DlqRecord`).

CÁCH CHẠY (SUBMIT JOB LÊN CỤM FLINK):
    1. Trên Docker Compose (máy cá nhân):
        # Tắt bản local normalizer để không tranh nhau xử lý, rồi bật cụm Flink:
        docker compose --profile flink up -d --build
        # Gửi job PyFlink vào JobManager (xem giao diện tại http://localhost:8081):
        docker compose exec flink-jobmanager flink run -d \
            -py /opt/cryptoguard/streaming/normalizer/flink_job.py

    2. Trên cụm Kubernetes (do Người 1 quản lý qua Flink Kubernetes Operator):
        kubectl apply -f infra/k8s/30-processing/flink-normalizer.yaml

THUẬT NGỮ:
    ValueState + TTL = ô nhớ gắn riêng cho từng `event_id` trên Flink, tự xóa sau 10 phút.
    Side Output      = "cửa ngách" tách riêng hàng lỗi sang `dlq.trades` không trộn lẫn hàng tốt.
    Watermark        = mốc đồng hồ báo cho các cửa sổ phía sau biết dữ liệu tới giây T đã về đủ.
    Checkpoint       = ảnh chụp trạng thái định kỳ xuống ổ đĩa/S3 để Flink chết bật lại không mất trí nhớ.
"""

from __future__ import annotations

import argparse
import json
from typing import Any

from common import topics
from common.config import settings
from common.log import setup_logging
from common.metrics import start_metrics_server
from common.schemas import RawEnvelope, SchemaError, dlq_record, dumps, loads
from streaming.normalizer.adapters import adapt

# Biểu thức chính quy bắt toàn bộ topic `raw.trades.binance`, `.coinbase`, `.kraken`, `.okx`.
RAW_TRADES_TOPIC_PATTERN = r"raw\.trades\..*"
DEDUP_TTL_MINUTES = 10


def parse_and_adapt_raw_json(raw_json: str) -> tuple[list[dict[str, Any]], dict[str, Any] | None]:
    """Hàm thuần dùng bên trong toán tử PyFlink (và có thể gọi trực tiếp từ `pytest` không cần Flink).

    Trả về `(danh_sách_dict_canonical_trade, dict_dlq_nếu_lỗi)`.
    """
    source = "unknown"
    raw_preview: Any = raw_json
    try:
        raw_obj = loads(raw_json)
        raw_preview = raw_obj
        if isinstance(raw_obj, dict) and raw_obj.get("source"):
            source = str(raw_obj["source"]).strip().lower()
        if not isinstance(raw_obj, dict):
            raise SchemaError("BAD_ENVELOPE:not_a_json_object")
        env = RawEnvelope.from_dict(raw_obj)
        trades = adapt(env)
        return [t.to_dict() for t in trades], None
    except Exception as exc:  # noqa: BLE001
        reason = str(exc) if isinstance(exc, SchemaError) else f"PARSE_ERROR:{type(exc).__name__}"
        return [], dlq_record(source=source, reason=reason, raw=raw_preview, stage="normalizer")


def build_and_execute_flink_job(*, from_beginning: bool = False, parallelism: int | None = None) -> None:
    """Khởi tạo đồ thị luồng PyFlink DataStream và gửi chạy trên cụm Flink."""
    setup_logging("normalizer-flink")
    try:
        start_metrics_server()
    except OSError:
        pass

    # Chỉ import PyFlink khi thực sự chạy trong môi trường Flink (Python 3.10 container).
    from pyflink.common import Duration, SimpleStringSchema, Time, Types, WatermarkStrategy
    from pyflink.common.watermark_strategy import TimestampAssigner
    from pyflink.datastream import (
        KeyedProcessFunction,
        OutputTag,
        ProcessFunction,
        RuntimeContext,
        StreamExecutionEnvironment,
    )
    from pyflink.datastream.connectors.kafka import (
        DeliveryGuarantee,
        KafkaOffsetsInitializer,
        KafkaRecordSerializationSchema,
        KafkaSink,
        KafkaSource,
    )
    from pyflink.datastream.state import StateTtlConfig, ValueStateDescriptor
    from pyflink.table import DataTypes, Schema, StreamTableEnvironment

    env = StreamExecutionEnvironment.get_execution_environment()
    if parallelism is not None and parallelism > 0:
        env.set_parallelism(parallelism)

    # Bật checkpoint mỗi 30 giây để trạng thái khử trùng & offset Kafka tự phục hồi khi pod sập.
    env.enable_checkpointing(30_000)

    offsets = (
        KafkaOffsetsInitializer.earliest()
        if from_beginning
        else KafkaOffsetsInitializer.latest()
    )

    kafka_source = (
        KafkaSource.builder()
        .set_bootstrap_servers(settings.kafka_bootstrap)
        .set_topic_pattern(RAW_TRADES_TOPIC_PATTERN)
        .set_group_id("flink-normalizer")
        .set_starting_offsets(offsets)
        .set_value_only_deserializer(SimpleStringSchema())
        .build()
    )

    dlq_tag = OutputTag("dlq-trades", Types.STRING())

    class AdaptProcessFunction(ProcessFunction):
        """Biến chuỗi JSON `RawEnvelope` thành chuỗi JSON `CanonicalTrade`; đẩy lỗi sang `dlq_tag`."""

        def process_element(self, value: str, ctx: ProcessFunction.Context):  # type: ignore[override]
            canonical_dicts, dlq_dict = parse_and_adapt_raw_json(value)
            if dlq_dict is not None:
                yield dlq_tag, dumps(dlq_dict).decode("utf-8")
                return
            for item in canonical_dicts:
                yield dumps(item).decode("utf-8")

    class EventIdDedupFunction(KeyedProcessFunction):
        """Khử trùng lặp theo `event_id` bằng `ValueState` có gắn TTL tự dọn dẹp bộ nhớ."""

        def __init__(self) -> None:
            self._seen_state = None

        def open(self, runtime_context: RuntimeContext) -> None:
            ttl_cfg = (
                StateTtlConfig.new_builder(Time.minutes(DEDUP_TTL_MINUTES))
                .set_update_type(StateTtlConfig.UpdateType.OnCreateAndWrite)
                .set_state_visibility(StateTtlConfig.StateVisibility.NeverReturnExpired)
                .build()
            )
            desc = ValueStateDescriptor("seen_event_id", Types.BOOLEAN())
            desc.enable_time_to_live(ttl_cfg)
            self._seen_state = runtime_context.get_state(desc)

        def process_element(self, value: str, ctx: KeyedProcessFunction.Context):  # type: ignore[override]
            assert self._seen_state is not None
            if self._seen_state.value():
                return
            self._seen_state.update(True)
            yield value

    class TradeTimestampAssigner(TimestampAssigner):
        """Trích xuất `event_ts_ms` làm đồng hồ sự kiện (event-time) cho Flink."""

        def extract_timestamp(self, value: str, record_timestamp: int) -> int:
            try:
                return int(json.loads(value)["event_ts_ms"])
            except Exception:  # noqa: BLE001
                return record_timestamp

    raw_stream = env.from_source(
        kafka_source,
        WatermarkStrategy.no_watermarks(),
        "kafka-raw-trades-source",
    )

    adapted_stream = raw_stream.process(
        AdaptProcessFunction(),
        output_type=Types.STRING(),
    ).name("adapt-raw-envelope")

    dlq_stream = adapted_stream.get_side_output(dlq_tag)

    deduped_stream = (
        adapted_stream.key_by(lambda s: json.loads(s)["event_id"], key_type=Types.STRING())
        .process(EventIdDedupFunction(), output_type=Types.STRING())
        .name("dedup-by-event-id")
    )

    watermark_strategy = WatermarkStrategy.for_bounded_out_of_orderness(
        Duration.of_seconds(settings.watermark_seconds)
    ).with_timestamp_assigner(TradeTimestampAssigner())

    watermarked_stream = deduped_stream.assign_timestamps_and_watermarks(watermark_strategy).name(
        "assign-event-time-watermarks"
    )

    # Dùng Table connector `kafka` cho CẢ `canonical.trades` lẫn `dlq.trades` trong cùng
    # một `StatementSet`, đảm bảo key UTF-8 đúng hợp đồng dữ liệu và cả 2 nhánh đều thực thi.
    keyed_rows = watermarked_stream.map(
        lambda s: (json.loads(s)["symbol"], s),
        output_type=Types.ROW_NAMED(["msg_key", "msg_val"], [Types.STRING(), Types.STRING()]),
    ).name("attach-symbol-key")

    dlq_rows = dlq_stream.map(
        lambda s: (str(json.loads(s).get("source", "unknown")), s),
        output_type=Types.ROW_NAMED(["msg_key", "msg_val"], [Types.STRING(), Types.STRING()]),
    ).name("attach-dlq-source-key")

    t_env = StreamTableEnvironment.create(env)
    t_env.execute_sql(
        f"""
        CREATE TEMPORARY TABLE canonical_trades_sink (
            msg_key STRING,
            msg_val STRING
        ) WITH (
            'connector' = 'kafka',
            'topic' = '{topics.CANONICAL_TRADES}',
            'properties.bootstrap.servers' = '{settings.kafka_bootstrap}',
            'key.format' = 'raw',
            'key.fields' = 'msg_key',
            'value.format' = 'raw',
            'value.fields-include' = 'EXCEPT_KEY'
        )
        """
    )
    t_env.execute_sql(
        f"""
        CREATE TEMPORARY TABLE dlq_trades_sink (
            msg_key STRING,
            msg_val STRING
        ) WITH (
            'connector' = 'kafka',
            'topic' = '{topics.DLQ_TRADES}',
            'properties.bootstrap.servers' = '{settings.kafka_bootstrap}',
            'key.format' = 'raw',
            'key.fields' = 'msg_key',
            'value.format' = 'raw',
            'value.fields-include' = 'EXCEPT_KEY'
        )
        """
    )

    canonical_table = t_env.from_data_stream(
        keyed_rows,
        Schema.new_builder()
        .column("msg_key", DataTypes.STRING())
        .column("msg_val", DataTypes.STRING())
        .build(),
    )
    dlq_table = t_env.from_data_stream(
        dlq_rows,
        Schema.new_builder()
        .column("msg_key", DataTypes.STRING())
        .column("msg_val", DataTypes.STRING())
        .build(),
    )
    stmt_set = t_env.create_statement_set()
    stmt_set.add_insert("canonical_trades_sink", canonical_table)
    stmt_set.add_insert("dlq_trades_sink", dlq_table)
    stmt_set.execute().wait()


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Job PyFlink chuẩn hóa luồng giao dịch từ raw.trades.* sang canonical.trades và dlq.trades."
    )
    parser.add_argument(
        "--from-beginning",
        action="store_true",
        help="Đọc từ offset đầu tiên của các topic raw.trades.*.",
    )
    parser.add_argument(
        "--parallelism",
        type=int,
        default=None,
        help="Độ song song của Flink job (mặc định theo cấu hình cụm Flink).",
    )
    args = parser.parse_args()
    build_and_execute_flink_job(from_beginning=args.from_beginning, parallelism=args.parallelism)


if __name__ == "__main__":
    main()
