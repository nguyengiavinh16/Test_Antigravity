"""
FILE: ingest/collectors/base.py
THUỘC PHẦN: Người 2 – Thu thập dữ liệu thời gian thực (Collectors)

NÓ LÀM GÌ:
    Đây là "bộ khung máy thu thanh dùng chung" cho mọi sàn giao dịch.
    Hãy tưởng tượng mỗi sàn (Binance, Coinbase, Kraken, OKX) là một đài phát thanh
    nói bằng một giọng khác nhau, nhưng đài nào cũng cần những việc giống hệt nhau:
      1. Cắm điện, dò sóng (mở kết nối WebSocket) và gửi phiếu đăng ký kênh.
      2. Giữ liên lạc (trả lời ping/pong để sàn biết mình còn thức).
      3. Nếu đứt dây mạng thì tự nối lại, chờ lâu dần (1s -> 2s -> 4s... cộng thêm
         vài phần lẻ ngẫu nhiên để hàng chục máy không ập vào sàn cùng một tích tắc).
      4. Chủ động ngắt rồi nối mới trước mốc 24 giờ (vì Binance cứ đúng 24h là cắt).
      5. Bỏ bản tin gốc vào "phong bì" `RawEnvelope` (ghi rõ nhận từ đâu, lúc mấy giờ)
         rồi thả vào hòm thư Kafka (hoặc in ra màn hình nếu chạy thử `--stdout`).
      6. Đếm số thứ tự `trade_id`: nếu đang từ 100 nhảy vọt lên 105 thì biết ngay
         vừa bị rơi mất 4 giao dịch (gap) để báo động lên bảng theo dõi Prometheus.

VÌ SAO CẦN:
    Nếu viết lặp lại logic nối mạng, đếm lỗi, tắt máy an toàn ở cả 5 file collector
    thì khi sửa một lỗi nhỏ sẽ phải sửa 5 nơi. Gom hết vào `BaseCollector` giúp
    mỗi file sàn con chỉ dài vài chục dòng, tập trung đúng vào định dạng riêng của sàn.

ĐẦU VÀO / ĐẦU RA:
    - Đầu vào: chuỗi JSON nhận qua WebSocket từ sàn hoặc node Ethereum.
    - Đầu ra :
        + Bản ghi JSON theo mẫu `RawEnvelope` đẩy vào topic `raw.trades.<sàn>`
          (hoặc `raw.eth.transfers` với Ethereum), message key = mã cặp gốc.
        + 5 chỉ số Prometheus (`cg_collector_*`) tại cổng HTTP `METRICS_PORT`.

CÁCH CHẠY:
    File này không chạy một mình mà được kế thừa bởi `binance.py`, `coinbase.py`,
    `kraken.py`, `okx.py`, `eth.py`. Ví dụ:
        python -m ingest.collectors.binance --stdout --duration-seconds 30

THUẬT NGỮ:
    Exponential backoff = chờ 1s, thất bại thì chờ 2s, rồi 4s, 8s... tối đa 60s.
    Jitter              = cộng thêm độ trễ ngẫu nhiên nhỏ để tránh "hiệu ứng bầy đàn".
    Gap                 = khoảng trống số thứ tự giao dịch (báo hiệu rớt dữ liệu).
    Graceful shutdown   = khi bấm Ctrl+C, chương trình gửi nốt thư còn tồn trong
                          bộ nhớ sang Kafka rồi mới tắt hẳn, không làm mất nửa chừng.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import random
import signal
import socket
import time
import uuid
from abc import ABC, abstractmethod
from typing import Any, Sequence

import websockets

from common import topics
from common.kafka_io import make_producer, produce_json
from common.log import setup_logging
from common.metrics import Counter, Gauge, start_metrics_server
from common.schemas import RawEnvelope
from common.symbols import SymbolMap
from common.timeutils import now_ms

# ==============================================================================
# Khai báo các đồng hồ đo Prometheus ở cấp module (chỉ tạo ĐÚNG MỘT LẦN).
# BẪY QUAN TRỌNG: Nếu tạo Counter/Gauge bên trong `__init__`, mỗi lần unit test
# khởi tạo collector thứ hai thì `prometheus_client` sẽ ném lỗi trùng tên metric!
# ==============================================================================
COLLECTOR_MESSAGES = Counter(
    "cg_collector_messages_total",
    "Tổng số bản ghi hợp lệ collector đã thu thập và đóng phong bì",
    ["source"],
)
COLLECTOR_RECONNECTS = Counter(
    "cg_collector_reconnects_total",
    "Tổng số lần collector phải kết nối lại WebSocket",
    ["source"],
)
COLLECTOR_CONNECTED = Gauge(
    "cg_collector_connected",
    "Trạng thái kết nối WebSocket hiện tại (1 = đang kết nối, 0 = mất kết nối)",
    ["source"],
)
COLLECTOR_GAPS = Counter(
    "cg_collector_gaps_total",
    "Tổng số lần phát hiện nhảy cóc (thiếu hụt) số thứ tự giao dịch",
    ["source"],
)
COLLECTOR_LAST_MSG_TS = Gauge(
    "cg_collector_last_message_ts",
    "Thời điểm nhận bản ghi gần nhất (tính bằng giây epoch Unix)",
    ["source"],
)

# Mặc định chủ động nối lại ở mốc ~23 giờ 30 phút để tránh bị Binance cắt đột ngột ở 24 giờ.
DEFAULT_MAX_CONNECTION_AGE_S = 23.5 * 3600


class GapTracker:
    """Bộ theo dõi số thứ tự `trade_id` tăng dần cho từng cặp coin trên một nguồn.

    Ví dụ: nếu cặp `PEPEUSDT` vừa nhận `trade_id = 100`, bản ghi kế tiếp phải là `101`.
    Nếu nhảy thẳng lên `105` thì `105 - 100 - 1 = 4` giao dịch đã bị rơi trên đường truyền.
    """

    def __init__(self) -> None:
        self._last_seq: dict[str, int] = {}

    def observe(self, key: str, seq_id: int | None) -> int:
        """Ghi nhận `seq_id` mới cho khóa `key` và trả về kích thước khoảng trống (0 nếu bình thường)."""
        if seq_id is None:
            return 0
        prev = self._last_seq.get(key)
        if prev is None:
            self._last_seq[key] = seq_id
            return 0
        if seq_id > prev + 1:
            gap = seq_id - prev - 1
            self._last_seq[key] = seq_id
            return gap
        if seq_id > prev:
            self._last_seq[key] = seq_id
        # Nếu seq_id <= prev (bản tin đến trễ hoặc trùng lặp khi vừa reconnect),
        # ta KHÔNG lùi mốc `_last_seq` xuống để tránh báo gap giả ở bản tin kế tiếp.
        return 0


class BaseCollector(ABC):
    """Lớp cha trừu tượng cho mọi WebSocket collector (4 sàn CEX + Ethereum RPC)."""

    source: str = ""
    channel: str = "trade"
    # Một số sàn (như OKX) đòi gửi chuỗi chữ `"ping"` định kỳ ngoài khung ping chuẩn của WS.
    app_ping_interval_s: float | None = None
    app_ping_payload: str = "ping"

    def __init__(
        self,
        symbols: Sequence[str] | None = None,
        *,
        stdout_mode: bool = False,
        duration_seconds: float | None = None,
        max_connection_age_s: float = DEFAULT_MAX_CONNECTION_AGE_S,
        collector_id: str | None = None,
    ) -> None:
        if not self.source:
            raise ValueError("Lớp con của BaseCollector bắt buộc phải đặt thuộc tính `source`.")

        self.log = setup_logging(f"collector-{self.source}")
        self.stdout_mode = stdout_mode
        self.duration_seconds = duration_seconds
        self.max_connection_age_s = max_connection_age_s

        host_short = socket.gethostname()[:12].lower()
        self.collector_id = collector_id or f"{self.source}-{host_short}-{uuid.uuid4().hex[:4]}"

        if symbols is not None:
            self.symbols = [s.strip() for s in symbols if s.strip()]
        else:
            self.symbols = self.default_symbols()

        if not self.symbols:
            raise ValueError(f"Không có danh sách symbol/contract nào để theo dõi cho nguồn '{self.source}'.")

        self._stop_event = asyncio.Event()
        self._gap_tracker = GapTracker()
        self._producer = None if self.stdout_mode else make_producer()

        # Khởi tạo trước nhãn metric bằng 0 để Grafana thấy ngay series dù chưa có lỗi/gap nào.
        COLLECTOR_CONNECTED.labels(source=self.source).set(0)
        COLLECTOR_MESSAGES.labels(source=self.source)
        COLLECTOR_RECONNECTS.labels(source=self.source)
        COLLECTOR_GAPS.labels(source=self.source)

    # ------------------------------------------------------------------ #
    # Các hàm lớp con cần (hoặc có thể) định nghĩa lại
    # ------------------------------------------------------------------ #
    def default_symbols(self) -> list[str]:
        """Lấy danh sách mã cặp riêng từ `config/pairs.yaml` thông qua `SymbolMap`."""
        return SymbolMap.load().natives_for(self.source)

    def target_topic(self) -> str:
        """Tên Kafka topic đầu ra. Mặc định là `raw.trades.<source>`."""
        return topics.raw_trades(self.source)

    @abstractmethod
    def ws_url(self) -> str:
        """Địa chỉ WebSocket cần kết nối."""

    def subscribe_messages(self) -> list[dict[str, Any] | str]:
        """Danh sách bản tin đăng ký kênh cần gửi ngay sau khi mở WebSocket."""
        return []

    @abstractmethod
    def extract_records(self, raw_text: str) -> list[tuple[str, dict[str, Any], int | None]]:
        """Bóc tách một khung tin WebSocket thành danh sách `(kafka_key, payload_dict, seq_id)`.

        - Trả về `[]` nếu khung tin chỉ là lời chào, xác nhận đăng ký hoặc nhịp tim (pong/heartbeat).
        - Có thể trả về nhiều phần tử nếu sàn gộp nhiều giao dịch trong một mảng (ví dụ Kraken, OKX).
        """

    # ------------------------------------------------------------------ #
    # Xử lý từng khung tin, đóng phong bì và kiểm tra gap
    # ------------------------------------------------------------------ #
    def check_gap(self, key: str, seq_id: int | None) -> int:
        """Kiểm tra nhảy số thứ tự cho `key`; nếu phát hiện gap thì tăng metric và ghi cảnh báo."""
        gap = self._gap_tracker.observe(key, seq_id)
        if gap > 0:
            COLLECTOR_GAPS.labels(source=self.source).inc()
            self.log.warning(
                "Phát hiện GAP dữ liệu trên %s [%s]: bị thiếu %d bản ghi liên tiếp (tới seq=%s)",
                self.source,
                key,
                gap,
                seq_id,
            )
        return gap

    def handle_raw_message(self, raw_text: str | bytes) -> int:
        """Xử lý trọn vẹn 1 khung tin WebSocket: bóc tách -> kiểm tra gap -> gửi Kafka / in stdout.

        Trả về số lượng phong bì `RawEnvelope` đã phát ra từ khung tin này.
        """
        text = raw_text.decode("utf-8") if isinstance(raw_text, bytes) else raw_text
        try:
            records = self.extract_records(text)
        except Exception as exc:  # noqa: BLE001
            self.log.warning("Không đọc được khung tin từ %s (%s): %s", self.source, exc, text[:200])
            return 0

        if not records:
            return 0

        topic = self.target_topic()
        ingest_ms = now_ms()
        emitted = 0

        for key, payload, seq_id in records:
            self.check_gap(key, seq_id)
            envelope = RawEnvelope(
                source=self.source,
                payload=payload,
                channel=self.channel,
                ingest_ts_ms=ingest_ms,
                collector_id=self.collector_id,
            )
            if self.stdout_mode:
                print(json.dumps(envelope.to_dict(), ensure_ascii=False), flush=True)
            else:
                produce_json(self._producer, topic, value=envelope, key=key)
            emitted += 1

        COLLECTOR_MESSAGES.labels(source=self.source).inc(emitted)
        COLLECTOR_LAST_MSG_TS.labels(source=self.source).set(ingest_ms / 1000.0)
        return emitted

    # ------------------------------------------------------------------ #
    # Vòng lặp mạng WebSocket, tự động reconnect & tắt an toàn
    # ------------------------------------------------------------------ #
    def request_stop(self) -> None:
        """Đặt cờ dừng để vòng lặp bất đồng bộ thoát êm ái."""
        if not self._stop_event.is_set():
            self.log.info("Nhận tín hiệu dừng cho collector %s, đang thu dọn...", self.source)
            self._stop_event.set()

    def _install_signal_handlers(self, loop: asyncio.AbstractEventLoop) -> None:
        """Đăng ký bắt Ctrl+C (SIGINT) và lệnh dừng của Docker/K8s (SIGTERM).

        BẪY WINDOWS: Trên Windows, `loop.add_signal_handler` ném lỗi `NotImplementedError`.
        Khi đó ta chuyển về `signal.signal` truyền thống của Python để chạy mượt trên cả Windows lẫn Linux.
        """
        for sig_name in ("SIGINT", "SIGTERM"):
            sig = getattr(signal, sig_name, None)
            if sig is None:
                continue
            try:
                loop.add_signal_handler(sig, self.request_stop)
            except NotImplementedError:
                signal.signal(sig, lambda _s, _f: loop.call_soon_threadsafe(self.request_stop))

    async def _app_ping_loop(self, ws: Any) -> None:
        """Gửi chuỗi ping mức ứng dụng (dành cho sàn như OKX yêu cầu chuỗi 'ping' mỗi <30 giây)."""
        assert self.app_ping_interval_s is not None
        while not self._stop_event.is_set():
            await asyncio.sleep(self.app_ping_interval_s)
            if self._stop_event.is_set():
                break
            await ws.send(self.app_ping_payload)

    async def _consume_once(self, overall_deadline: float | None) -> None:
        """Thực hiện một phiên kết nối WebSocket cho tới khi bị ngắt, hết hạn 24h hoặc hết giờ chạy."""
        url = self.ws_url()
        # Cộng trừ tối đa 5% tuổi thọ kết nối để nhiều pod không tự reconnect cùng một giây.
        max_age = self.max_connection_age_s * random.uniform(0.95, 1.0)
        session_deadline = time.monotonic() + max_age

        self.log.info(
            "Đang kết nối tới %s (%d mã theo dõi, chế độ=%s)...",
            url,
            len(self.symbols),
            "stdout" if self.stdout_mode else f"kafka->{self.target_topic()}",
        )

        async with websockets.connect(
            url,
            ping_interval=20,
            ping_timeout=20,
            close_timeout=5,
            max_size=4 * 1024 * 1024,
        ) as ws:
            COLLECTOR_CONNECTED.labels(source=self.source).set(1)
            for sub in self.subscribe_messages():
                payload = sub if isinstance(sub, str) else json.dumps(sub)
                await ws.send(payload)
            self.log.info("Đã kết nối và đăng ký thành công nguồn %s (collector_id=%s).", self.source, self.collector_id)

            ping_task: asyncio.Task[None] | None = None
            if self.app_ping_interval_s is not None:
                ping_task = asyncio.create_task(self._app_ping_loop(ws))

            try:
                while not self._stop_event.is_set():
                    now = time.monotonic()
                    if overall_deadline is not None and now >= overall_deadline:
                        self.log.info("Đã chạy đủ thời lượng yêu cầu (%.1fs), kết thúc.", self.duration_seconds)
                        self._stop_event.set()
                        break
                    if now >= session_deadline:
                        self.log.info(
                            "Kết nối %s sắp chạm ngưỡng 24h (%.0fs), chủ động ngắt để tạo phiên mới sạch sẽ.",
                            self.source,
                            max_age,
                        )
                        break

                    # Tính thời gian chờ tối đa cho lần đọc tiếp theo để không bị treo nếu sàn im lặng.
                    wait_candidates = [session_deadline - now, 30.0]
                    if overall_deadline is not None:
                        wait_candidates.append(max(0.05, overall_deadline - now))
                    timeout_s = max(0.05, min(wait_candidates))

                    try:
                        raw_msg = await asyncio.wait_for(ws.recv(), timeout=timeout_s)
                    except asyncio.TimeoutError:
                        continue

                    self.handle_raw_message(raw_msg)
            finally:
                COLLECTOR_CONNECTED.labels(source=self.source).set(0)
                if ping_task is not None:
                    ping_task.cancel()
                    try:
                        await ping_task
                    except asyncio.CancelledError:
                        pass

    async def run(self) -> None:
        """Vòng lặp chính: tự kết nối lại với exponential backoff + jitter cho tới khi dừng."""
        loop = asyncio.get_running_loop()
        self._install_signal_handlers(loop)

        if not self.stdout_mode:
            start_metrics_server()

        overall_deadline = (
            time.monotonic() + self.duration_seconds if self.duration_seconds is not None else None
        )
        backoff_s = 1.0
        attempt = 0

        try:
            while not self._stop_event.is_set():
                if overall_deadline is not None and time.monotonic() >= overall_deadline:
                    break
                if attempt > 0:
                    COLLECTOR_RECONNECTS.labels(source=self.source).inc()

                connected_started = time.monotonic()
                try:
                    await self._consume_once(overall_deadline)
                    # Nếu thoát bình thường do chạm ngưỡng 24h (chưa bấm stop), nối lại ngay không cần phạt chờ.
                    backoff_s = 1.0
                    attempt += 1
                except asyncio.CancelledError:
                    break
                except Exception as exc:  # noqa: BLE001
                    attempt += 1
                    # Nếu phiên vừa rồi sống khỏe trên 60 giây mới đứt thì trả mức phạt chờ về 1 giây.
                    if time.monotonic() - connected_started > 60.0:
                        backoff_s = 1.0
                    jitter = random.uniform(0.0, backoff_s * 0.3)
                    sleep_s = backoff_s + jitter
                    if overall_deadline is not None:
                        remaining = overall_deadline - time.monotonic()
                        if remaining <= 0:
                            break
                        sleep_s = min(sleep_s, remaining)
                    self.log.warning(
                        "Mất kết nối %s (%s). Sẽ thử nối lại sau %.2fs (lần thử #%d)...",
                        self.source,
                        exc,
                        sleep_s,
                        attempt,
                    )
                    try:
                        await asyncio.wait_for(self._stop_event.wait(), timeout=sleep_s)
                    except asyncio.TimeoutError:
                        pass
                    backoff_s = min(backoff_s * 2.0, 60.0)
        finally:
            COLLECTOR_CONNECTED.labels(source=self.source).set(0)
            if self._producer is not None:
                self.log.info("Đang đẩy nốt các bản ghi còn đọng trong bộ đệm sang Kafka...")
                self._producer.flush(10.0)
            self.log.info("Collector %s đã dừng hoàn toàn.", self.source)


def build_cli_parser(description: str) -> argparse.ArgumentParser:
    """Tạo bộ đọc tham số dòng lệnh thống nhất cho mọi collector."""
    parser = argparse.ArgumentParser(description=description)
    parser.add_argument(
        "--symbols",
        type=str,
        default="",
        help="Danh sách mã riêng cách nhau bởi dấu phẩy (ví dụ BTCUSDT,PEPEUSDT). Bỏ trống sẽ lấy từ config/pairs.yaml.",
    )
    parser.add_argument(
        "--duration-seconds",
        type=float,
        default=None,
        help="Chạy trong bao nhiêu giây rồi tự dừng (ví dụ 3600 cho bài thử nghiệm P0 1 giờ). Mặc định: chạy mãi mãi.",
    )
    parser.add_argument(
        "--stdout",
        action="store_true",
        help="In thẳng JSON RawEnvelope ra màn hình thay vì gửi vào Kafka (tiện thử nhanh không cần bật Docker).",
    )
    parser.add_argument(
        "--metrics-port",
        type=int,
        default=None,
        help="Ghi đè cổng HTTP Prometheus (mặc định đọc từ biến môi trường METRICS_PORT=9100).",
    )
    return parser


def run_collector_cli(collector_cls: type[BaseCollector], description: str) -> None:
    """Hàm điểm vào (entrypoint) dùng chung cho `if __name__ == '__main__'` của các collector."""
    args = build_cli_parser(description).parse_args()
    if args.metrics_port is not None:
        os.environ["METRICS_PORT"] = str(args.metrics_port)
        if not args.stdout:
            start_metrics_server(args.metrics_port)

    symbols = [s.strip() for s in args.symbols.split(",") if s.strip()] if args.symbols else None
    collector = collector_cls(
        symbols=symbols,
        stdout_mode=args.stdout,
        duration_seconds=args.duration_seconds,
    )
    asyncio.run(collector.run())
