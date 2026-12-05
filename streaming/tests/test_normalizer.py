"""
FILE: streaming/tests/test_normalizer.py
THUỘC PHẦN: Người 2 – Kiểm thử Bộ chuẩn hóa luồng (Normalizer)

NÓ LÀM GÌ:
    Kiểm tra offline toàn bộ adapter 4 sàn (Binance, Coinbase, Kraken v2, OKX v5),
    đặc biệt bẫy đảo chiều `taker_side`, bộ chuẩn hóa ETH ERC-20 & reorg retract,
    `TtlDedupSet`, `TradeGapTracker`, và `parse_and_adapt_raw_json` (DLQ).
"""

from __future__ import annotations

import json

import pytest

from common.schemas import RawEnvelope, SchemaError
from streaming.normalizer.adapters import adapt, adapt_eth_transfer
from streaming.normalizer.dedup import TtlDedupSet
from streaming.normalizer.flink_job import parse_and_adapt_raw_json
from streaming.normalizer.gaps import TradeGapTracker


def _env(source: str, payload: dict, channel: str = "trade") -> RawEnvelope:
    return RawEnvelope(
        source=source,
        channel=channel,
        ingest_ts_ms=1_731_740_400_500,
        payload=payload,
        collector_id="test",
    )


def test_binance_buyer_maker_inversion():
    # m=False -> người mua là taker -> taker_side="buy"
    buy_tr = adapt(
        _env("binance", {"e": "trade", "s": "PEPEUSDT", "t": 100, "p": "0.00002", "q": "1000", "T": 1731740400121, "m": False})
    )[0]
    assert buy_tr.taker_side == "buy"
    assert buy_tr.symbol == "PEPE-USDT"
    assert buy_tr.event_id == "binance:PEPEUSDT:100"

    # m=True -> người mua là maker -> taker_side="sell"
    sell_tr = adapt(
        _env("binance", {"e": "trade", "s": "PEPEUSDT", "t": 101, "p": "0.00002", "q": "1000", "T": 1731740400221, "m": True})
    )[0]
    assert sell_tr.taker_side == "sell"


def test_coinbase_maker_side_inversion():
    # Coinbase "side" là chiều của MAKER -> "buy" thành taker "sell"
    tr = adapt(
        _env(
            "coinbase",
            {
                "type": "match",
                "trade_id": 42,
                "product_id": "BTC-USD",
                "price": "90000.5",
                "size": "0.1",
                "side": "buy",
                "time": "2026-11-16T07:00:00.123456Z",
            },
        )
    )[0]
    assert tr.taker_side == "sell"
    assert tr.symbol == "BTC-USD"
    assert tr.quote_qty_usd == pytest.approx(9000.05)


def test_kraken_xbt_alias_and_taker_side():
    tr = adapt(
        _env(
            "kraken",
            {
                "channel": "trade",
                "data": [
                    {
                        "symbol": "XBT/USD",
                        "trade_id": 991,
                        "price": 91000.0,
                        "qty": 0.5,
                        "side": "buy",
                        "timestamp": "2026-11-16T07:00:01.000Z",
                    }
                ],
            },
        )
    )[0]
    assert tr.base == "BTC"
    assert tr.symbol == "BTC-USD"
    assert tr.taker_side == "buy"
    assert tr.event_id == "kraken:XBT/USD:991"


def test_okx_string_ms_and_taker_side():
    tr = adapt(
        _env(
            "okx",
            {
                "arg": {"channel": "trades", "instId": "ETH-USDT"},
                "data": [{"instId": "ETH-USDT", "tradeId": "777", "px": "3100.0", "sz": "2.0", "side": "sell", "ts": "1731740400121"}],
            },
        )
    )[0]
    assert tr.symbol == "ETH-USDT"
    assert tr.taker_side == "sell"
    assert tr.event_ts_ms == 1_731_740_400_121


def test_eth_transfer_decode_and_reorg_retract():
    usdt = "0xdac17f958d2ee523a2206206994597c13d831ec7"
    from_topic = "0x" + "0" * 24 + "1" * 40
    to_topic = "0x" + "0" * 24 + "2" * 40
    amount_hex = hex(25_000 * 10**6)  # 25,000 USDT (6 decimals)
    ev = _env(
        "eth",
        {
            "address": usdt,
            "topics": [
                "0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef",
                from_topic,
                to_topic,
            ],
            "data": amount_hex,
            "blockNumber": hex(21_000_000),
            "logIndex": hex(3),
            "transactionHash": "0x" + "a" * 64,
            "removed": True,
        },
        channel="logs",
    )
    out = adapt_eth_transfer(ev)
    assert out["token_symbol"] == "USDT"
    assert out["amount"] == pytest.approx(25_000.0)
    assert out["amount_usd"] == pytest.approx(25_000.0)
    assert out["removed"] is True
    assert out["confirmations"] == 0


def test_ttl_dedup_and_gap_tracker_and_dlq():
    dedup = TtlDedupSet(ttl_ms=1000)
    assert dedup.is_duplicate("id1", 100) is False
    assert dedup.is_duplicate("id1", 500) is True
    assert dedup.is_duplicate("id1", 1200) is False  # hết hạn TTL 1000ms

    gt = TradeGapTracker()
    assert gt.observe("binance", "PEPEUSDT", 10) == 0
    assert gt.observe("binance", "PEPEUSDT", 11) == 0
    assert gt.observe("binance", "PEPEUSDT", 15) == 3  # thiếu 12, 13, 14

    bad_raw = json.dumps({"source": "okx", "ingest_ts_ms": 1731740400000, "payload": {"side": "buy"}})
    canon, dlq = parse_and_adapt_raw_json(bad_raw)
    assert canon == []
    assert dlq is not None and dlq["source"] == "okx"
    with pytest.raises(SchemaError):
        adapt(_env("binance", {"s": "BTCUSDT"}))
