"""
FILE: common/kafka_io.py
THUỘC PHẦN: Thư viện dùng chung (cả nhóm)

NÓ LÀM GÌ:
    Cung cấp hàm tạo "người gửi thư" (producer) và "người nhận thư" (consumer)
    cho Kafka, đã cài sẵn các thông số an toàn.

    - Producer: gửi message vào một topic. Ta bật `acks=all` và
      `enable.idempotence=true`, nghĩa là Kafka chỉ báo "đã nhận" khi mọi bản
      sao đã ghi xong, và nếu phải gửi lại do mạng chập chờn thì cũng không bị
      ghi trùng.
    - Consumer: đọc message từ topic. Mỗi consumer thuộc một "group". Kafka
      nhớ group đã đọc tới đâu (offset), nên nếu chương trình bị tắt rồi bật
      lại thì nó đọc tiếp đúng chỗ cũ, không mất và không đọc lại từ đầu.

VÌ SAO CẦN:
    Ai cũng cần nói chuyện với Kafka. Gom về một chỗ để cấu hình giống nhau
    và chỉ phải sửa một nơi khi đổi địa chỉ Kafka.

CÁCH DÙNG:
    from common.kafka_io import make_producer, make_consumer, produce_json
    p = make_producer()
    produce_json(p, "canonical.trades", key="PEPE-USDT", value={...})
    p.flush()

THUẬT NGỮ:
    bootstrap = địa chỉ "cửa vào" của cụm Kafka.
    offset    = số thứ tự của message trong một partition, như số trang sách.
    flush     = chờ cho tới khi mọi message đang chờ gửi đã gửi xong.
"""

from __future__ import annotations

import logging
from typing import Any, Iterable

from confluent_kafka import Consumer, KafkaError, Producer

from common.config import settings
from common.schemas import dumps

log = logging.getLogger(__name__)


def make_producer(**overrides: Any) -> Producer:
    conf = {
        "bootstrap.servers": settings.kafka_bootstrap,
        "client.id": settings.kafka_client_id,
        "acks": "all",
        "enable.idempotence": True,
        "linger.ms": 20,            # gom message trong 20 ms rồi gửi một lần cho đỡ tốn
        "compression.type": "lz4",
        "queue.buffering.max.messages": 200_000,
    }
    conf.update(overrides)
    return Producer(conf)


def make_consumer(group_id: str, topics: Iterable[str], from_beginning: bool = False, **overrides: Any) -> Consumer:
    conf = {
        "bootstrap.servers": settings.kafka_bootstrap,
        "group.id": group_id,
        "client.id": f"{settings.kafka_client_id}-{group_id}",
        # Nếu group chưa từng đọc topic này thì bắt đầu từ đâu.
        "auto.offset.reset": "earliest" if from_beginning else "latest",
        "enable.auto.commit": True,
    }
    conf.update(overrides)
    c = Consumer(conf)
    c.subscribe(list(topics))
    return c


def _delivery_report(err, msg) -> None:
    if err is not None:
        log.error("Gửi Kafka thất bại topic=%s: %s", msg.topic(), err)


def produce_json(producer: Producer, topic: str, value: Any, key: str | None = None) -> None:
    """Gửi một dict/dataclass dưới dạng JSON. Tự chờ khi hàng đợi nội bộ đầy."""
    data = dumps(value)
    while True:
        try:
            producer.produce(topic, value=data, key=key.encode("utf-8") if key else None, on_delivery=_delivery_report)
            break
        except BufferError:
            # Hàng đợi đầy: cho producer thời gian gửi bớt rồi thử lại.
            producer.poll(0.5)
    producer.poll(0)


def is_real_error(err: KafkaError | None) -> bool:
    """Bỏ qua lỗi 'đã đọc hết partition', vốn không phải lỗi thật."""
    return err is not None and err.code() != KafkaError._PARTITION_EOF
