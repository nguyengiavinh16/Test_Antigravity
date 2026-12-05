"""
FILE: serving/sinks/alerts_to_mongo.py
THUỘC PHẦN: Người 5 – ML, Serving & Evaluation (mảng Sink lưu trữ)

NÓ LÀM GÌ:
    Đây là "người trực tổng đài" ngồi ở cuối đường ống phát hiện gian lận:
      1. Đọc từng cảnh báo mới trên Kafka topic `alerts` (consumer group `alert-sink`).
      2. Lưu nguyên vẹn cảnh báo vào ngăn tủ `alerts` của MongoDB (theo `alert_id`).
      3. Gom các cảnh báo có cùng `case_id` vào một "hồ sơ vụ việc" trong ngăn tủ
         `cases` (tự động cập nhật thời điểm đầu tiên, thời điểm mới nhất, điểm rủi ro
         cao nhất và danh sách loại vi phạm như `PUMP_SUSPECTED` rồi `DUMP_PHASE`).
      4. Đồng thời (mặc định bật) nghe luôn topic `features.symbol_1m` để lưu chuỗi
         nến giá/khối lượng gần đây vào `features_recent` và Redis, giúp trang điều
         tra vụ việc có sẵn biểu đồ trước & sau đợt bơm giá mà không phải mở thêm
         service riêng trong `docker-compose.yml`.

    Ví dụ đời thường: mỗi `alert` giống một biên bản sự việc lẻ ("07:01 giá tăng vọt",
    "07:06 giá sập mạnh"). Còn `case` là bìa hồ sơ kẹp tất cả biên bản của cùng vụ
    đó lại để thanh tra mở ra đọc một mạch từ đầu đến cuối.

VÌ SAO CẦN:
    - Biến các tín hiệu rời rạc trên Kafka thành hồ sơ điều tra hoàn chỉnh (Output O1, O2).
    - Đảm bảo tính "lũy đẳng" (idempotent): nếu mạng chập chờn khiến Kafka gửi lại
      cùng một cảnh báo hai lần, hồ sơ trong MongoDB vẫn không bị nhân đôi nhờ
      `$set`, `$addToSet`, `$min` và `$max`.

ĐẦU VÀO / ĐẦU RA:
    - Đầu vào : Kafka topic `alerts` (và tùy chọn `features.symbol_1m`).
    - Đầu ra  : MongoDB collections `alerts`, `cases`, `features_recent`; Redis
                `features:last:{exchange}:{symbol}`; Prometheus counter
                `cg_sink_written_total{sink="alerts"|"cases"|...}`.

CÁCH CHẠY:
    python -m serving.sinks.alerts_to_mongo

THUẬT NGỮ:
    - Consumer Group (`alert-sink`): tên nhóm người đọc trên Kafka. Kafka ghi nhớ
      nhóm `alert-sink` đã đọc tới trang (offset) nào để tắt đi bật lại đọc tiếp.
    - Upsert: viết tắt của Update + Insert; chưa có khóa thì thêm mới, có rồi thì sửa.
    - Index (chỉ mục): mục lục được đánh trên `alert_id`, `case_id`, `detected_at`
      để tra cứu hàng triệu cảnh báo trong chớp mắt.
"""

from __future__ import annotations

import os
import signal
from typing import Any

from pymongo import ASCENDING, DESCENDING
from pymongo.database import Database

from common import topics
from common.config import settings
from common.kafka_io import is_real_error, make_consumer
from common.log import setup_logging
from common.metrics import start_metrics_server
from common.schemas import loads, severity_of
from serving.sinks.features_to_mongo import (
    SINK_WRITTEN,
    ensure_feature_indexes,
    write_feature_window,
)

CONSUMER_GROUP = "alert-sink"


def derive_case_id(alert_doc: dict[str, Any]) -> str:
    """Lấy `case_id` có sẵn hoặc tự sinh theo chuẩn `{exchange}:{symbol}:{YYYY-MM-DDTHH:MM}`."""
    raw_case = str(alert_doc.get("case_id") or "").strip()
    if raw_case:
        return raw_case
    exchange = str(alert_doc.get("exchange") or "unknown").lower()
    symbol = str(alert_doc.get("symbol") or "UNKNOWN").upper()
    ts = str(alert_doc.get("window_start") or alert_doc.get("detected_at") or "")
    minute_prefix = ts[:16] if len(ts) >= 16 else "unknown"
    return f"{exchange}:{symbol}:{minute_prefix}"


def prepare_alert_doc(raw_alert: dict[str, Any]) -> dict[str, Any]:
    """Chuẩn hóa bản ghi alert trước khi lưu xuống MongoDB.

    Tách riêng thành hàm thuần (pure function) để unit test kiểm tra mọi trường hợp
    dữ liệu thiếu/thừa mà không cần bật MongoDB hay Kafka.
    """
    alert_id = str(raw_alert.get("alert_id") or "").strip()
    if not alert_id:
        raise ValueError("Alert thiếu trường bắt buộc `alert_id`")
    exchange = str(raw_alert.get("exchange") or "").strip().lower()
    symbol = str(raw_alert.get("symbol") or "").strip().upper()
    alert_type = str(raw_alert.get("alert_type") or "").strip()
    if not exchange or not symbol or not alert_type:
        raise ValueError("Alert thiếu `exchange`, `symbol` hoặc `alert_type`")

    risk_score = float(raw_alert.get("risk_score", 0.0))
    detected_at = str(raw_alert.get("detected_at") or raw_alert.get("window_end") or "").strip()
    if not detected_at:
        raise ValueError("Alert thiếu mốc thời gian `detected_at`")

    doc = {k: v for k, v in raw_alert.items() if k != "_id"}
    doc["alert_id"] = alert_id
    doc["exchange"] = exchange
    doc["symbol"] = symbol
    doc["alert_type"] = alert_type
    doc["risk_score"] = round(risk_score, 4)
    doc["severity"] = str(raw_alert.get("severity") or severity_of(risk_score))
    doc["detected_at"] = detected_at
    doc["case_id"] = derive_case_id(doc)
    doc.setdefault("reasons", [])
    doc.setdefault("features", {})
    return doc


def build_case_update_ops(alert_doc: dict[str, Any]) -> tuple[dict[str, Any], dict[str, Any]]:
    """Tạo bộ lọc và toán tử cập nhật nguyên tử (atomic) cho collection `cases`.

    Vì sao dùng `$min`, `$max`, `$addToSet` của MongoDB thay vì đọc ra rồi ghi đè?
      - Nếu 2 cảnh báo cùng vụ đến gần như đồng thời hoặc đến LỆCH THỨ TỰ thời gian,
        MongoDB tự giữ `first_alert_at` nhỏ nhất, `last_alert_at` lớn nhất và
        `max_risk` cao nhất mà không bao giờ bị ghi đè mất dữ liệu (race condition).
      - Chuỗi ISO-8601 UTC dạng `YYYY-MM-DDTHH:MM:SS.sssZ` có thứ tự từ điển trùng
        khít với thứ tự thời gian nên `$min`/`$max` so sánh chính xác.
    """
    filt = {"case_id": alert_doc["case_id"]}
    update = {
        "$setOnInsert": {
            "case_id": alert_doc["case_id"],
            "exchange": alert_doc["exchange"],
            "symbol": alert_doc["symbol"],
            "status": "open",
        },
        "$addToSet": {
            "alert_ids": alert_doc["alert_id"],
            "types": alert_doc["alert_type"],
        },
        "$min": {
            "first_alert_at": alert_doc["detected_at"],
        },
        "$max": {
            "last_alert_at": alert_doc["detected_at"],
            "max_risk": float(alert_doc["risk_score"]),
        },
    }
    return filt, update


def merge_alert_into_case_in_memory(
    existing_case: dict[str, Any] | None,
    alert_doc: dict[str, Any],
) -> dict[str, Any]:
    """Mô phỏng chính xác phép gộp `cases` của MongoDB ngay trong bộ nhớ RAM.

    Dùng cho bộ kiểm thử (unit test) và FakeRepository khi không chạy MongoDB.
    """
    clean = prepare_alert_doc(alert_doc)
    if existing_case is None:
        return {
            "case_id": clean["case_id"],
            "exchange": clean["exchange"],
            "symbol": clean["symbol"],
            "status": "open",
            "alert_ids": [clean["alert_id"]],
            "first_alert_at": clean["detected_at"],
            "last_alert_at": clean["detected_at"],
            "max_risk": float(clean["risk_score"]),
            "types": [clean["alert_type"]],
        }

    merged = dict(existing_case)
    alert_ids = list(merged.get("alert_ids", []))
    if clean["alert_id"] not in alert_ids:
        alert_ids.append(clean["alert_id"])
    types = list(merged.get("types", []))
    if clean["alert_type"] not in types:
        types.append(clean["alert_type"])

    first_at = merged.get("first_alert_at")
    last_at = merged.get("last_alert_at")
    merged["alert_ids"] = alert_ids
    merged["types"] = types
    merged["first_alert_at"] = (
        min(first_at, clean["detected_at"]) if first_at else clean["detected_at"]
    )
    merged["last_alert_at"] = (
        max(last_at, clean["detected_at"]) if last_at else clean["detected_at"]
    )
    merged["max_risk"] = max(float(merged.get("max_risk", 0.0)), float(clean["risk_score"]))
    merged.setdefault("status", "open")
    return merged


def ensure_alert_and_case_indexes(db: Database) -> None:
    """Đảm bảo các index trong `docs/data_contracts.md` mục 9 luôn tồn tại."""
    db["alerts"].create_index([("alert_id", ASCENDING)], unique=True)
    db["alerts"].create_index([("detected_at", DESCENDING)])
    db["alerts"].create_index([("symbol", ASCENDING), ("detected_at", DESCENDING)])
    db["alerts"].create_index([("case_id", ASCENDING)])
    db["alerts"].create_index([("alert_type", ASCENDING), ("detected_at", DESCENDING)])

    db["cases"].create_index([("case_id", ASCENDING)], unique=True)
    db["cases"].create_index([("last_alert_at", DESCENDING)])


def process_alert_message(
    db: Database,
    raw_alert: dict[str, Any],
    redis_client: Any | None = None,
) -> dict[str, Any]:
    """Lưu một alert vào `alerts`, gộp vào `cases` và trích lưu feature nếu có."""
    doc = prepare_alert_doc(raw_alert)

    db["alerts"].update_one(
        {"alert_id": doc["alert_id"]},
        {"$set": doc},
        upsert=True,
    )
    SINK_WRITTEN.labels(sink="alerts").inc()

    case_filter, case_update = build_case_update_ops(doc)
    db["cases"].update_one(case_filter, case_update, upsert=True)
    SINK_WRITTEN.labels(sink="cases").inc()

    # Nếu bản thân alert có đính kèm snapshot `features`, lưu luôn vào `features_recent`
    # để kể cả khi chưa chạy feature stream riêng thì trang chi tiết case vẫn có điểm vẽ.
    feat = doc.get("features")
    if isinstance(feat, dict) and feat:
        enriched_feat = {
            "exchange": doc["exchange"],
            "symbol": doc["symbol"],
            "window_start": feat.get("window_start") or doc.get("window_start") or doc["detected_at"],
            "window_end": feat.get("window_end") or doc.get("window_end") or doc["detected_at"],
            "window_size_s": feat.get("window_size_s", 60),
            **feat,
        }
        try:
            write_feature_window(db, redis_client, enriched_feat)
        except Exception:
            # Không để lỗi phụ ở feature snapshot làm hỏng luồng ghi cảnh báo chính.
            pass

    return doc


def run_alert_sink() -> None:
    """Vòng lặp chạy nền của service `alert-sink` trong Docker / Kubernetes."""
    from pymongo import MongoClient
    import redis

    log = setup_logging("alert-sink")
    start_metrics_server()

    include_features = os.environ.get("SINK_INCLUDE_FEATURES", "true").strip().lower() in {
        "1",
        "true",
        "yes",
        "on",
    }

    mongo_client: MongoClient = MongoClient(settings.mongo_uri)
    db = mongo_client[settings.mongo_db]
    ensure_alert_and_case_indexes(db)
    ensure_feature_indexes(db)

    redis_client: Any | None = None
    try:
        redis_client = redis.Redis.from_url(settings.redis_url, decode_responses=True)
    except Exception as exc:
        log.warning("Không khởi tạo được Redis client (vẫn tiếp tục ghi Mongo): %s", exc)

    subscribed_topics = [topics.ALERTS]
    if include_features:
        subscribed_topics.append(topics.FEATURES_SYMBOL_1M)

    consumer = make_consumer(
        group_id=CONSUMER_GROUP,
        topics=subscribed_topics,
        from_beginning=True,
    )

    running = True

    def _stop(signum: int, _frame: Any) -> None:
        nonlocal running
        log.info("Nhận tín hiệu dừng (%s), đang đóng alert-sink...", signum)
        running = False

    signal.signal(signal.SIGINT, _stop)
    signal.signal(signal.SIGTERM, _stop)

    log.info("Alert sink đã khởi động: group=%s topics=%s", CONSUMER_GROUP, subscribed_topics)
    try:
        while running:
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if is_real_error(msg.error()):
                log.error("Lỗi đọc Kafka: %s", msg.error())
                continue
            if msg.error():
                continue

            topic_name = msg.topic()
            try:
                payload = loads(msg.value())
                if topic_name == topics.ALERTS:
                    saved = process_alert_message(db, payload, redis_client=redis_client)
                    log.info(
                        "Đã lưu alert=%s symbol=%s type=%s risk=%.2f case=%s",
                        saved["alert_id"],
                        saved["symbol"],
                        saved["alert_type"],
                        saved["risk_score"],
                        saved["case_id"],
                    )
                elif topic_name == topics.FEATURES_SYMBOL_1M:
                    write_feature_window(db, redis_client, payload)
            except Exception as exc:
                log.exception("Lỗi xử lý message từ topic %s: %s", topic_name, exc)
    finally:
        consumer.close()
        mongo_client.close()
        log.info("Alert sink đã dừng an toàn.")


if __name__ == "__main__":
    run_alert_sink()
