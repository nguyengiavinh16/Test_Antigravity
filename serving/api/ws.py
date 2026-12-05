"""
FILE: serving/api/ws.py
THUỘC PHẦN: Người 5 – ML, Serving & Evaluation (Output O1 – WebSocket real-time)

NÓ LÀM GÌ:
    Vận hành đường dây nóng `/ws/alerts` đẩy cảnh báo mới tới mọi trình duyệt đang
    mở trang Dashboard ngay trong tích tắc:
      1. Khi trình duyệt kết nối vào `/ws/alerts`, hệ thống thêm kết nối vào danh
         sách và tăng đồng hồ đo `cg_api_ws_clients` lên 1 (ngắt kết nối thì giảm 1).
      2. Một luồng chạy nền (`threading.Thread`) tạo Kafka consumer với mã nhóm
         RIÊNG BIỆT (`api-ws-<ngẫu_nhiên>`) nghe topic `alerts` và phát loa (broadcast)
         tới tất cả trình duyệt đang mở.
      3. Cơ chế dự phòng tự động (graceful fallback): nếu Kafka tạm thời chưa chạy
         hoặc đứt kết nối, luồng nền tự chuyển sang hỏi thăm MongoDB mỗi 2 giây một
         lần để lấy cảnh báo mới, đảm bảo demo vẫn nhảy số mượt mà.

    Ví dụ đời thường: thay vì người trực sàn phải bấm F5 liên tục mỗi giây hỏi
    "có trộm chưa?", WebSocket giống chiếc chuông báo cháy nối thẳng vào phòng trực:
    có khói là chuông tự reo ngay lập tức.

VÌ SAO CẦN:
    Đáp ứng yêu cầu độ trễ hiển thị của Output O1 và hợp đồng metric
    `cg_api_ws_clients` cho Grafana (Output O8).

ĐẦU VÀO / ĐẦU RA:
    - Đầu vào : Kafka topic `alerts` (hoặc bản ghi mới trong MongoDB `alerts`).
    - Đầu ra  : các gói tin JSON đẩy qua WebSocket `/ws/alerts` tới trình duyệt.

CÁCH CHẠY:
    Tự động khởi động cùng lifespan của `serving.api.main:app`.

THUẬT NGỮ:
    - WebSocket: giao thức giữ một đường ống TCP mở hai chiều giữa client và server,
      khác với REST đóng lại ngay sau mỗi câu trả lời.
    - Unique Consumer Group: vì sao ở đây KHÔNG dùng chung group `alert-sink`?
      Vì nếu chạy 2 pod API trên Kubernetes mà dùng chung 1 group, Kafka sẽ chia đôi
      cảnh báo cho mỗi pod một nửa! Đặt group riêng giúp mọi pod API đều nhận đủ
      100% cảnh báo để phát cho khách đang nối vào pod đó.
"""

from __future__ import annotations

import asyncio
from collections import deque
import logging
import threading
import time
import uuid
from typing import Any, Callable

from fastapi import APIRouter, WebSocket, WebSocketDisconnect
from prometheus_client import REGISTRY

from common import topics
from common.kafka_io import is_real_error, make_consumer
from common.metrics import Gauge
from common.schemas import loads
from common.timeutils import now_iso

log = logging.getLogger(__name__)


def get_ws_clients_gauge() -> Gauge:
    existing = REGISTRY._names_to_collectors.get("cg_api_ws_clients")
    if existing is not None:
        return existing  # type: ignore[return-value]
    return Gauge(
        "cg_api_ws_clients",
        "Số lượng trình duyệt / client đang kết nối WebSocket /ws/alerts",
    )


WS_CLIENTS = get_ws_clients_gauge()


class AlertBroadcaster:
    """Quản lý danh sách WebSocket client và luồng nền nghe Kafka / poll MongoDB."""

    def __init__(self, repo_provider: Callable[[], Any], poll_interval_s: float = 2.0) -> None:
        self._repo_provider = repo_provider
        self._poll_interval_s = poll_interval_s
        self._clients: set[WebSocket] = set()
        self._loop: asyncio.AbstractEventLoop | None = None
        self._stop_event = threading.Event()
        self._thread: threading.Thread | None = None
        self._seen_ids: deque[str] = deque(maxlen=1000)

        self.mode: str = "idle"
        self.kafka_ok: bool = False
        self.kafka_detail: str = "not checked"

    @property
    def client_count(self) -> int:
        return len(self._clients)

    async def connect(self, ws: WebSocket) -> None:
        await ws.accept()
        self._clients.add(ws)
        WS_CLIENTS.set(len(self._clients))

    def disconnect(self, ws: WebSocket) -> None:
        self._clients.discard(ws)
        WS_CLIENTS.set(len(self._clients))

    async def broadcast(self, alert_doc: dict[str, Any]) -> None:
        """Gửi một cảnh báo JSON tới mọi client đang mở; tự dọn các kết nối đã rớt."""
        if not self._clients:
            return
        dead: list[WebSocket] = []
        for ws in list(self._clients):
            try:
                await ws.send_json(alert_doc)
            except Exception:
                dead.append(ws)
        for ws in dead:
            self.disconnect(ws)

    def _emit_from_thread(self, alert_doc: dict[str, Any]) -> None:
        alert_id = str(alert_doc.get("alert_id") or "")
        if alert_id:
            if alert_id in self._seen_ids:
                return
            self._seen_ids.append(alert_id)
        loop = self._loop
        if loop is not None and not loop.is_closed():
            asyncio.run_coroutine_threadsafe(self.broadcast(alert_doc), loop)

    def start(self, loop: asyncio.AbstractEventLoop) -> None:
        if self._thread is not None and self._thread.is_alive():
            return
        self._loop = loop
        self._stop_event.clear()
        self._thread = threading.Thread(
            target=self._run_worker,
            name="alert-ws-broadcaster",
            daemon=True,
        )
        self._thread.start()

    def stop(self) -> None:
        self._stop_event.set()
        if self._thread is not None and self._thread.is_alive():
            self._thread.join(timeout=2.5)
        self._thread = None
        self.mode = "idle"

    def _try_open_kafka(self):
        """Thử kết nối Kafka và kiểm tra metadata thực tế (tránh treo ngầm của librdkafka)."""
        group_id = f"api-ws-{uuid.uuid4().hex[:10]}"
        consumer = make_consumer(
            group_id=group_id,
            topics=[topics.ALERTS],
            from_beginning=False,
            **{
                "session.timeout.ms": 6000,
                "socket.timeout.ms": 2500,
                "reconnect.backoff.max.ms": 3000,
            },
        )
        try:
            consumer.list_topics(topic=topics.ALERTS, timeout=2.0)
            self.kafka_ok = True
            self.kafka_detail = f"connected (group={group_id})"
            return consumer
        except Exception as exc:
            self.kafka_ok = False
            self.kafka_detail = str(exc)
            try:
                consumer.close()
            except Exception:
                pass
            return None

    def _run_worker(self) -> None:
        consumer = self._try_open_kafka()
        last_kafka_retry = time.monotonic()
        last_poll_since = now_iso()

        try:
            while not self._stop_event.is_set():
                if consumer is not None:
                    self.mode = "kafka"
                    msg = consumer.poll(0.5)
                    if msg is None:
                        continue
                    if is_real_error(msg.error()):
                        err_text = str(msg.error())
                        log.warning("WS Kafka consumer gặp lỗi, chuyển sang poll Mongo: %s", err_text)
                        self.kafka_ok = False
                        self.kafka_detail = err_text
                        try:
                            consumer.close()
                        except Exception:
                            pass
                        consumer = None
                        last_kafka_retry = time.monotonic()
                        continue
                    if msg.error():
                        continue
                    try:
                        payload = loads(msg.value())
                        if isinstance(payload, dict):
                            self._emit_from_thread(payload)
                    except Exception as exc:
                        log.warning("Bỏ qua message alert không hợp lệ trên WS: %s", exc)
                else:
                    # Chế độ dự phòng: hỏi MongoDB mỗi 2 giây để phát hiện alert mới.
                    self.mode = "mongo_poll"
                    try:
                        repo = self._repo_provider()
                        recent = repo.list_alerts(since=last_poll_since, limit=50)
                        # `list_alerts` trả mới nhất trước -> đảo ngược để gửi đúng thứ tự thời gian.
                        for doc in reversed(recent):
                            self._emit_from_thread(doc)
                            ts = str(doc.get("detected_at") or "")
                            if ts and ts > last_poll_since:
                                last_poll_since = ts
                    except Exception as exc:
                        log.debug("Poll Mongo dự phòng cho WS tạm lỗi: %s", exc)

                    # Thử nối lại Kafka định kỳ mỗi 30 giây nếu trước đó Kafka chưa bật.
                    if time.monotonic() - last_kafka_retry >= 30.0:
                        consumer = self._try_open_kafka()
                        last_kafka_retry = time.monotonic()
                        if consumer is not None:
                            continue

                    self._stop_event.wait(self._poll_interval_s)
        finally:
            if consumer is not None:
                try:
                    consumer.close()
                except Exception:
                    pass


def create_ws_router(broadcaster: AlertBroadcaster) -> APIRouter:
    router = APIRouter(tags=["websocket"])

    @router.websocket("/ws/alerts")
    async def ws_alerts_endpoint(websocket: WebSocket) -> None:
        await broadcaster.connect(websocket)
        try:
            while True:
                # Chờ gói tin ping/text từ trình duyệt để phát hiện khi tab bị đóng.
                msg = await websocket.receive_text()
                if msg.strip().lower() == "ping":
                    await websocket.send_json({"type": "pong", "ts": now_iso()})
        except WebSocketDisconnect:
            pass
        except Exception:
            pass
        finally:
            broadcaster.disconnect(websocket)

    return router
