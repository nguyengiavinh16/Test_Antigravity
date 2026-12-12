"""
FILE: scripts/create_topics.py
THUỘC PHẦN: Người 2 – Thiết kế Kafka topic (Người 1 vận hành)

NÓ LÀM GÌ:
    Tạo tất cả Kafka topic mà hệ thống cần, với đúng số partition và thời gian
    lưu trữ ghi trong common/topics.py (TOPIC_SPECS). Topic nào có rồi thì bỏ qua.

    Partition giống số làn đường của một con đường: nhiều làn thì nhiều xe
    (consumer) chạy song song được. Retention là số ngày Kafka giữ thư trước
    khi tự xóa.

VÌ SAO CẦN:
    docker-compose.yml đã tắt chế độ "tự tạo topic" của Kafka để tránh gõ sai
    tên. Vì vậy phải tạo topic trước khi chạy collector.

CÁCH CHẠY:
    python -m scripts.create_topics          # trên máy (Kafka ở localhost:9094)
    (Trong docker-compose, service kafka-init tự chạy lệnh này.)
    Trên K8s, topic được tạo bằng file infra/k8s/kafka/topics.yaml.
"""

from __future__ import annotations

import sys
import time

from confluent_kafka.admin import AdminClient, NewTopic

from common.config import settings
from common.log import setup_logging
from common.topics import TOPIC_SPECS

log = setup_logging("create-topics")
DAY_MS = 24 * 3600 * 1000


def main(replication: int = 1) -> int:
    admin = AdminClient({"bootstrap.servers": settings.kafka_bootstrap})

    # Chờ Kafka sẵn sàng (tối đa ~60 giây).
    for attempt in range(30):
        try:
            existing = set(admin.list_topics(timeout=5).topics)
            break
        except Exception as exc:  # noqa: BLE001
            log.info("Chờ Kafka (%d/30): %s", attempt + 1, exc)
            time.sleep(2)
    else:
        log.error("Không kết nối được Kafka tại %s", settings.kafka_bootstrap)
        return 1

    new = [
        NewTopic(name, num_partitions=parts, replication_factor=replication,
                 config={"retention.ms": str(days * DAY_MS)})
        for name, (parts, days) in TOPIC_SPECS.items()
        if name not in existing
    ]
    if not new:
        log.info("Tất cả %d topic đã tồn tại.", len(TOPIC_SPECS))
        return 0

    for name, fut in admin.create_topics(new).items():
        try:
            fut.result()
            log.info("Đã tạo topic %s", name)
        except Exception as exc:  # noqa: BLE001
            log.error("Lỗi tạo topic %s: %s", name, exc)
            return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
