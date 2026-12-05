"""
FILE: serving/sinks/features_to_mongo.py
THUỘC PHẦN: Người 5 – ML, Serving & Evaluation (mảng Sink lưu trữ)

NÓ LÀM GÌ:
    Đọc các bản ghi chỉ số theo phút (`features.symbol_1m`) từ Kafka rồi lưu vào:
      1. Collection `features_recent` trong MongoDB (giữ 7 ngày bằng TTL index)
         để khi người điều tra mở một hồ sơ vụ việc (`case`), trang chi tiết vẽ
         được biểu đồ giá & khối lượng TRƯỚC và SAU thời điểm bơm giá (Output O2).
      2. Khóa `features:last:{exchange}:{symbol}` trong Redis để API trả về chỉ
         số mới nhất của một đồng coin gần như tức thì.

    Hãy tưởng tượng cảnh sát giao thông không chỉ chụp tấm ảnh lúc xe vượt đèn đỏ,
    mà còn giữ lại đoạn băng camera hành trình 15 phút trước và 15 phút sau đó để
    hiểu toàn bộ diễn biến. Collection `features_recent` chính là cuộn băng đó, và
    tự động xóa băng cũ quá 7 ngày để không đầy ổ cứng.

VÌ SAO CẦN:
    Trong `docs/data_contracts.md` mục 11, API `GET /cases/{case_id}` cần trả về
    "Case cùng các alert và feature trước/sau", còn `GET /symbols/{symbol}/features`
    cần lịch sử cửa sổ gần nhất. Nếu chỉ lưu mỗi bản ghi alert lẻ loi thì biểu đồ
    chỉ có 1 chấm duy nhất, không thấy được pha đẩy giá lên rồi xả hàng sập xuống.

ĐẦU VÀO / ĐẦU RA:
    - Đầu vào : Kafka topic `features.symbol_1m` (JSON theo mục 5 data contract).
    - Đầu ra  : MongoDB collection `cryptoguard.features_recent` + Redis key
                `features:last:{exchange}:{symbol}` + metric `cg_sink_written_total`.

CÁCH CHẠY:
    - Chạy độc lập: `python -m serving.sinks.features_to_mongo`
    - Hoặc chạy gộp chung trong `serving.sinks.alerts_to_mongo` (mặc định bật để
      không cần thêm container mới trong `docker-compose.yml`).

THUẬT NGỮ:
    - TTL Index (Time-To-Live Index): loại mục lục đặc biệt của MongoDB tự động
      quét và xóa các bản ghi đã quá hạn (ở đây là sau 7 ngày = 604.800 giây).
    - Upsert: ghi đè theo khóa `(exchange, symbol, window_start, window_size_s)`
      để nếu Kafka gửi lại cùng một cửa sổ thì dữ liệu không bị trùng.
"""

from __future__ import annotations

import json
import signal
from datetime import datetime, timezone
from typing import Any

from pymongo import ASCENDING, DESCENDING
from pymongo.database import Database

from common import topics
from common.config import settings
from common.kafka_io import is_real_error, make_consumer
from common.log import setup_logging
from common.metrics import Counter, start_metrics_server
from common.schemas import loads

TTL_SEVEN_DAYS_SECONDS = 7 * 24 * 3600
COLLECTION_NAME = "features_recent"

# Dùng hàm lấy/tạo Counter an toàn để hai module sink có thể dùng chung một metric
# `cg_sink_written_total{sink}` mà không bị lỗi đăng ký trùng trong Prometheus.
from prometheus_client import REGISTRY


def get_sink_counter() -> Counter:
    existing = REGISTRY._names_to_collectors.get("cg_sink_written_total")
    if existing is not None:
        return existing  # type: ignore[return-value]
    return Counter(
        "cg_sink_written_total",
        "Tổng số bản ghi đã được sink ghi thành công vào kho phục vụ",
        ["sink"],
    )


SINK_WRITTEN = get_sink_counter()


def ensure_feature_indexes(db: Database) -> None:
    """Tạo index tìm kiếm nhanh và TTL index tự xóa sau 7 ngày.

    BẪY QUAN TRỌNG: TTL index của MongoDB CHỈ hoạt động trên trường kiểu `Date`
    (tức `datetime.datetime` của Python), KHÔNG hoạt động nếu lưu chuỗi ISO!
    Vì vậy khi ghi bản ghi ta luôn gắn thêm trường `created_at` kiểu `datetime`.
    """
    coll = db[COLLECTION_NAME]
    coll.create_index(
        [
            ("exchange", ASCENDING),
            ("symbol", ASCENDING),
            ("window_start", ASCENDING),
            ("window_size_s", ASCENDING),
        ],
        unique=True,
        name="uniq_exchange_symbol_window",
    )
    coll.create_index(
        [("exchange", ASCENDING), ("symbol", ASCENDING), ("window_start", DESCENDING)],
        name="idx_symbol_window_desc",
    )
    coll.create_index(
        [("created_at", ASCENDING)],
        expireAfterSeconds=TTL_SEVEN_DAYS_SECONDS,
        name="ttl_created_at_7d",
    )


def normalize_feature_doc(raw: dict[str, Any]) -> dict[str, Any]:
    """Làm sạch và kiểm tra các trường bắt buộc của một cửa sổ feature."""
    exchange = str(raw.get("exchange") or "").strip().lower()
    symbol = str(raw.get("symbol") or "").strip().upper()
    window_start = str(raw.get("window_start") or "").strip()
    if not exchange or not symbol or not window_start:
        raise ValueError("Bản ghi feature thiếu exchange, symbol hoặc window_start")

    doc = {k: v for k, v in raw.items() if k != "_id"}
    doc["exchange"] = exchange
    doc["symbol"] = symbol
    doc["window_start"] = window_start
    doc["window_size_s"] = int(raw.get("window_size_s") or 60)
    return doc


def write_feature_window(
    db: Database | None,
    redis_client: Any | None,
    feature_raw: dict[str, Any],
) -> dict[str, Any]:
    """Ghi một cửa sổ feature vào MongoDB (`features_recent`) và Redis (`features:last:...`)."""
    doc = normalize_feature_doc(feature_raw)
    redis_payload = json.dumps(doc, ensure_ascii=False, separators=(",", ":"))

    if db is not None:
        mongo_doc = {**doc, "created_at": datetime.now(tz=timezone.utc)}
        db[COLLECTION_NAME].update_one(
            {
                "exchange": doc["exchange"],
                "symbol": doc["symbol"],
                "window_start": doc["window_start"],
                "window_size_s": doc["window_size_s"],
            },
            {"$set": mongo_doc},
            upsert=True,
        )
        SINK_WRITTEN.labels(sink="features_recent").inc()

    if redis_client is not None:
        key = f"features:last:{doc['exchange']}:{doc['symbol']}"
        try:
            redis_client.set(key, redis_payload, ex=86400)
            SINK_WRITTEN.labels(sink="features_redis").inc()
        except Exception as exc:  # noqa: BLE001
            logging.getLogger(__name__).warning("Lỗi ghi Redis %s: %s", key, exc)

    return doc


def run_feature_sink() -> None:
    """Vòng lặp chính khi chạy độc lập `python -m serving.sinks.features_to_mongo`."""
    from pymongo import MongoClient
    import redis

    log = setup_logging("feature-sink")
    start_metrics_server()

    mongo_client: MongoClient = MongoClient(settings.mongo_uri)
    db = mongo_client[settings.mongo_db]
    ensure_feature_indexes(db)

    redis_client = redis.Redis.from_url(settings.redis_url, decode_responses=True)
    consumer = make_consumer(
        group_id="feature-sink",
        topics=[topics.FEATURES_SYMBOL_1M],
        from_beginning=True,
    )

    running = True

    def _stop(signum: int, _frame: Any) -> None:
        nonlocal running
        log.info("Nhận tín hiệu dừng (%s), đang đóng feature-sink...", signum)
        running = False

    signal.signal(signal.SIGINT, _stop)
    signal.signal(signal.SIGTERM, _stop)

    log.info("Feature sink đã sẵn sàng, đang nghe topic=%s", topics.FEATURES_SYMBOL_1M)
    try:
        while running:
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if is_real_error(msg.error()):
                log.error("Lỗi Kafka consumer: %s", msg.error())
                continue
            if msg.error():
                continue
            try:
                payload = loads(msg.value())
                write_feature_window(db, redis_client, payload)
            except Exception as exc:
                log.warning("Bỏ qua bản ghi feature lỗi: %s", exc)
    finally:
        consumer.close()
        mongo_client.close()
        log.info("Feature sink đã dừng an toàn.")


if __name__ == "__main__":
    run_feature_sink()
