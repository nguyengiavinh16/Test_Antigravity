"""
FILE: streaming/eth_inflow_tracker.py
THUỘC PHẦN: Người 3 & Người 4 – Cầu nối On-chain -> Off-chain (Core Innovation)

NÓ LÀM GÌ:
    Đọc luồng giao dịch Ethereum đã chuẩn hóa từ Kafka topic `canonical.eth.transfers`.
    Khi phát hiện một ví có `wallet_risk:{from_address}` cao chuyển lượng token
    có giá trị lớn vào một ví nạp của sàn (`exchange_wallets.csv`), service này
    ghi ngay sự kiện đó vào Redis Sorted Set `inflow:risky:{exchange}` (với score
    là `event_ts_ms`). Nếu block bị Ethereum reorg (`removed=True`), service tự động
    gỡ bỏ bản ghi đã ghi trước đó.

VÌ SAO CẦN:
    Đây là cầu nối trực tiếp hiện thực hóa ý tưởng sáng tạo cốt lõi của CryptoGuard:
    "Dòng tiền từ ví bẩn chảy vào sàn Binance lúc 06:59 -> 15 phút sau coin trên sàn
    Binance bị pump". `streaming/detector/enrich.py` đọc trực tiếp từ `inflow:risky:{exchange}`.

ĐẦU VÀO / ĐẦU RA:
    - Đầu vào: Kafka `canonical.eth.transfers`, `batch/reference/exchange_wallets.csv`, Redis `wallet_risk:*`.
    - Đầu ra : Redis ZSET `inflow:risky:{exchange}`.

CÁCH CHẠY:
    python -m streaming.eth_inflow_tracker
"""

from __future__ import annotations

import argparse
import csv
import json
import logging
from pathlib import Path
import time
from typing import Any, Mapping

from common import topics
from common.config import settings
from common.kafka_io import is_real_error, make_consumer
from common.log import setup_logging
from common.metrics import Counter, start_metrics_server
from common.timeutils import now_ms, parse_iso_to_ms

log = logging.getLogger(__name__)

INFLOW_EVENTS_TOTAL = Counter(
    "cg_eth_inflow_risky_total",
    "Số giao dịch nạp từ ví rủi ro vào ví sàn được ghi nhận",
    ["exchange", "action"],
)

DEFAULT_EXCHANGE_WALLETS_CSV = (
    Path(__file__).resolve().parents[1] / "batch" / "reference" / "exchange_wallets.csv"
)


def load_exchange_wallet_map(csv_path: str | Path | None = None) -> dict[str, str]:
    """Đọc `batch/reference/exchange_wallets.csv` thành `{address_lower: exchange}`."""
    path = Path(csv_path) if csv_path else DEFAULT_EXCHANGE_WALLETS_CSV
    mapping: dict[str, str] = {}
    if not path.exists():
        return mapping
    with path.open("r", encoding="utf-8") as fh:
        for row in csv.DictReader(fh):
            addr = str(row.get("address") or "").strip().lower()
            ex = str(row.get("exchange") or "").strip().lower()
            if addr and ex:
                mapping[addr] = ex
    return mapping


class EthInflowTracker:
    """Bộ xử lý thuần tách rời I/O để nối `canonical.eth.transfers` với `inflow:risky:{exchange}`."""

    def __init__(
        self,
        exchange_wallets: Mapping[str, str],
        redis_client: Any,
        min_risk_score: float = 0.3,
        min_usd: float = 100.0,
        retention_ms: int = 2 * 3600 * 1000,
    ) -> None:
        self.exchange_wallets = {k.lower(): v.lower() for k, v in exchange_wallets.items()}
        self.redis = redis_client
        self.min_risk_score = float(min_risk_score)
        self.min_usd = float(min_usd)
        self.retention_ms = int(retention_ms)

    def _lookup_wallet_risk(self, address: str) -> float:
        raw = self.redis.hget(f"wallet_risk:{address}", "score")
        if raw is None:
            return 0.0
        try:
            text = raw.decode("utf-8") if isinstance(raw, bytes) else str(raw)
            return float(text)
        except (TypeError, ValueError):
            return 0.0

    def process_transfer(self, transfer: Mapping[str, Any]) -> str | None:
        """Kiểm tra 1 bản ghi `canonical.eth.transfers`. Trả về tên sàn nếu có cập nhật Redis."""
        to_addr = str(transfer.get("to_address") or "").strip().lower()
        from_addr = str(transfer.get("from_address") or "").strip().lower()
        exchange = self.exchange_wallets.get(to_addr)
        if not exchange or not from_addr:
            return None

        tx_hash = str(transfer.get("tx_hash") or transfer.get("event_id") or "").strip().lower()
        zset_key = f"inflow:risky:{exchange}"

        # Nếu là sự kiện hủy do chain reorg (`removed=True`), xóa phần tử khớp `tx_hash`.
        if transfer.get("removed"):
            existing = self.redis.zrange(zset_key, 0, -1) or []
            for raw_member in existing:
                text = raw_member.decode("utf-8") if isinstance(raw_member, bytes) else str(raw_member)
                try:
                    obj = json.loads(text)
                except json.JSONDecodeError:
                    continue
                if str(obj.get("tx_hash") or "").lower() == tx_hash:
                    self.redis.zrem(zset_key, raw_member)
                    INFLOW_EVENTS_TOTAL.labels(exchange=exchange, action="retract").inc()
            return exchange

        amount_usd_raw = transfer.get("amount_usd")
        if amount_usd_raw is None:
            # Nếu là stablecoin (USDT/USDC/DAI/FDUSD) thì amount == USD.
            tok = str(transfer.get("token_symbol") or "").upper()
            if tok in {"USDT", "USDC", "DAI", "FDUSD"}:
                amount_usd_raw = transfer.get("amount")
        usd = float(amount_usd_raw or 0.0)
        if usd < self.min_usd:
            return None

        risk = self._lookup_wallet_risk(from_addr)
        if risk < self.min_risk_score:
            return None

        raw_ts = transfer.get("block_ts")
        ts_ms = parse_iso_to_ms(str(raw_ts)) if raw_ts else now_ms()
        member = json.dumps(
            {
                "address": from_addr,
                "to_address": to_addr,
                "usd": round(usd, 2),
                "risk": round(risk, 4),
                "tx_hash": tx_hash,
                "token_symbol": str(transfer.get("token_symbol") or ""),
            },
            ensure_ascii=False,
            separators=(",", ":"),
        )
        self.redis.zadd(zset_key, {member: ts_ms})
        # Dọn các giao dịch cũ hơn `retention_ms` để giữ ZSET gọn nhẹ.
        self.redis.zremrangebyscore(zset_key, "-inf", ts_ms - self.retention_ms)
        self.redis.expire(zset_key, max(3600, self.retention_ms // 1000))
        INFLOW_EVENTS_TOTAL.labels(exchange=exchange, action="add").inc()
        return exchange


def run_tracker(from_beginning: bool = False) -> None:
    import redis

    setup_logging("eth-inflow-tracker")
    start_metrics_server()

    ex_map = load_exchange_wallet_map()
    r_client = redis.Redis.from_url(settings.redis_url, decode_responses=True)
    tracker = EthInflowTracker(exchange_wallets=ex_map, redis_client=r_client)
    consumer = make_consumer(
        group_id="eth-inflow-tracker",
        topics=[topics.CANONICAL_ETH_TRANSFERS],
        from_beginning=from_beginning,
    )
    log.info("EthInflowTracker đang chạy (theo dõi %d ví sàn)...", len(ex_map))
    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                if is_real_error(msg.error()):
                    log.error("Lỗi Kafka consumer: %s", msg.error())
                continue
            try:
                payload = json.loads(msg.value().decode("utf-8"))
                tracker.process_transfer(payload)
            except Exception as exc:  # noqa: BLE001
                log.warning("Bỏ qua bản ghi canonical.eth.transfers lỗi: %s", exc)
            time.sleep(0)
    except KeyboardInterrupt:
        pass
    finally:
        consumer.close()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Theo dõi dòng tiền từ ví rủi ro nạp vào ví sàn.")
    parser.add_argument("--from-beginning", action="store_true")
    args = parser.parse_args(argv)
    run_tracker(from_beginning=args.from_beginning)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
