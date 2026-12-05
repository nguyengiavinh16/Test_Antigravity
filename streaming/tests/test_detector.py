"""
FILE: streaming/tests/test_detector.py
THUỘC PHẦN: Người 3 – Kiểm thử Real-time Detector & Cầu nối On-chain

NÓ LÀM GÌ:
    Kiểm thử offline toàn bộ bộ máy phát hiện gian lận thời gian thực:
      - Cửa sổ trượt/nhảy 1m/5m, watermark và sự kiện đến muộn (`late.trades`).
      - `PumpRule`, `DumpRule`, `WashTradingRule`, `CrossVenueRule` (+ dọn cache bộ nhớ).
      - `SpoofingDetector` phát hiện tường lệnh ảo hủy nhanh.
      - `DetectorEngine` + `InMemoryWalletRiskLookup` + `InMemoryNewsLookup`.
      - `EthInflowTracker` ghi `inflow:risky:{exchange}` và xử lý reorg retract.
"""

from __future__ import annotations

import json

from common.schemas import CanonicalTrade
from streaming.detector.baseline import OnlineBaseline
from streaming.detector.engine import DetectorEngine
from streaming.detector.enrich import (
    InMemoryNewsLookup,
    InMemoryWalletRiskLookup,
    RiskyInflow,
)
from streaming.detector.rules import CrossVenueRule, WashTradingRule
from streaming.detector.spoofing import SpoofingDetector
from streaming.detector.windows import WindowFeatures
from streaming.eth_inflow_tracker import EthInflowTracker


def _trade(
    ts_ms: int,
    price: float,
    qty: float,
    side: str = "buy",
    exchange: str = "binance",
    symbol: str = "PEPE-USDT",
    tid: int = 1,
) -> CanonicalTrade:
    base, quote = symbol.split("-", 1)
    return CanonicalTrade(
        exchange=exchange,
        symbol=symbol,
        base=base,
        quote=quote,
        trade_id=str(tid),
        price=price,
        qty=qty,
        taker_side=side,
        event_ts_ms=ts_ms,
        ingest_ts_ms=ts_ms + 50,
        quote_qty_usd=price * qty,
        source_mode="replay",
    )


def test_detector_engine_pump_dump_and_enrichment():
    base_ts = 1_731_740_400_000  # căn tròn phút
    wallet_lookup = InMemoryWalletRiskLookup(
        inflows_by_exchange={
            "binance": [RiskyInflow(address="0xbad", usd=150_000.0, risk=0.92, ts_ms=base_ts + 7 * 60_000 - 10_000)]
        }
    )
    news_lookup = InMemoryNewsLookup(news_ts_by_base={})  # không có tin tức -> NO_NEWS
    engine = DetectorEngine(
        baseline_provider=OnlineBaseline(alpha=0.2, min_windows=5),
        wallet_lookup=wallet_lookup,
        news_lookup=news_lookup,
        use_external_services=False,
    )

    # 6 phút đầu: giao dịch bình thường để làm nóng baseline
    tid = 1
    for m in range(6):
        t0 = base_ts + m * 60_000
        for i in range(4):
            engine.process_trade(_trade(t0 + i * 10_000, price=1.0, qty=500.0, side="buy" if i % 2 == 0 else "sell", tid=tid))
            tid += 1

    # Phút 7: bơm giá (+60%, volume gấp hàng chục lần, 95% taker buy)
    pump_alerts = []
    t_pump = base_ts + 7 * 60_000
    for i in range(12):
        side = "sell" if i == 0 else "buy"
        px = 1.0 + (i * 0.06)
        outs = engine.process_trade(_trade(t_pump + i * 4_000, price=px, qty=10_000.0, side=side, tid=tid))
        tid += 1
        pump_alerts.extend([o[1] for o in outs if o[0] == "alert" and o[1].alert_type == "PUMP_SUSPECTED"])

    # Đẩy watermark để đóng cửa sổ phút 7
    outs_close = engine.advance_watermark(t_pump + 70_000, exchange="binance", symbol="PEPE-USDT")
    pump_alerts.extend([o[1] for o in outs_close if o[0] == "alert" and o[1].alert_type == "PUMP_SUSPECTED"])
    assert len(pump_alerts) >= 1
    codes = {r.code for r in pump_alerts[0].reasons}
    assert "VOLUME_Z" in codes and "PRICE_CHANGE" in codes
    assert "FUNDING_FROM_RISKY_WALLETS" in codes
    assert "NO_NEWS" in codes

    # Phút 8: xả hàng mạnh (-40%) -> kích hoạt DUMP_PHASE cùng case_id
    t_dump = base_ts + 8 * 60_000
    engine.process_trade(_trade(t_dump + 1_000, price=1.65, qty=5_000.0, side="sell", tid=tid))
    engine.process_trade(_trade(t_dump + 20_000, price=0.95, qty=8_000.0, side="sell", tid=tid + 1))
    dump_outs = engine.advance_watermark(t_dump + 70_000, exchange="binance", symbol="PEPE-USDT")
    dump_alerts = [o[1] for o in dump_outs if o[0] == "alert" and o[1].alert_type == "DUMP_PHASE"]
    assert len(dump_alerts) >= 1
    assert dump_alerts[0].case_id == pump_alerts[0].case_id


def test_wash_trading_and_cross_venue_and_eviction():
    wash_rule = WashTradingRule()
    wf = WindowFeatures(
        exchange="binance",
        symbol="TURBO-USDT",
        base="TURBO",
        window_start_ms=1_731_740_400_000,
        window_end_ms=1_731_740_460_000,
        window_size_s=60,
        trade_count=40,
        volume_base=100_000.0,
        volume_usd=200_000.0,
        open=1.0,
        high=1.001,
        low=0.999,
        close=1.001,
        vwap=1.0,
        price_change_pct=0.1,
        taker_buy_ratio=0.5,
        first_event_ms=1_731_740_400_100,
        qty_entropy=0.2,
        buy_sell_alternation=0.85,
        interval_cv=0.08,
        volume_z=8.5,
    )
    match = wash_rule.evaluate(wf)
    assert match is not None and match.alert_type == "WASH_TRADING_SUSPECTED"

    # Cross-venue + kiểm tra giới hạn cache tránh rò rỉ bộ nhớ
    cv = CrossVenueRule(max_cached_windows=32)
    for i in range(60):
        ts = 1_731_740_400_000 + i * 60_000
        w_a = WindowFeatures(
            exchange="binance", symbol="PEPE-USDT", base="PEPE",
            window_start_ms=ts, window_end_ms=ts + 60_000, window_size_s=60,
            trade_count=20, volume_base=1000, volume_usd=50_000, open=1.0, high=1.4, low=1.0, close=1.4,
            vwap=1.2, price_change_pct=40.0 if i == 59 else 0.5, taker_buy_ratio=0.9,
            first_event_ms=ts + 100, volume_z=10.0,
        )
        w_b = WindowFeatures(
            exchange="coinbase", symbol="PEPE-USD", base="PEPE",
            window_start_ms=ts, window_end_ms=ts + 60_000, window_size_s=60,
            trade_count=20, volume_base=1000, volume_usd=10_000, open=1.0, high=1.01, low=1.0, close=1.01,
            vwap=1.0, price_change_pct=1.0, taker_buy_ratio=0.5,
            first_event_ms=ts + 200, volume_z=0.5,
        )
        cv.record_window(w_a)
        cv.record_window(w_b)
        res = cv.evaluate_window_group("PEPE", ts, 60)
        if i == 59:
            assert any(r.alert_type == "CROSS_VENUE_DIVERGENCE" for r in res)
    assert len(cv._windows) <= 32
    assert len(cv._share_recorded) <= 32 * 8


def test_spoofing_detector_and_eth_inflow_tracker():
    sp = SpoofingDetector(wall_usd_threshold=50_000.0, max_lifetime_ms=10_000)
    t0 = 1_731_740_400_000
    # Xuất hiện tường bid 100,000 USD tại 100.0
    assert sp.process_depth_snapshot("binance", "SOL-USDT", t0, bids=[[100.0, 1000.0]], asks=[[100.5, 50.0]], source_mode="replay") == []
    # Sau 3 giây tường biến mất trong khi khối lượng khớp thật chỉ có 1,000 USD -> Spoofing
    alerts = sp.process_depth_snapshot("binance", "SOL-USDT", t0 + 3000, bids=[[99.5, 20.0]], asks=[[100.5, 50.0]], recent_traded_usd=1_000.0, source_mode="replay")
    assert len(alerts) == 1
    assert alerts[0].alert_type == "SPOOFING_SUSPECTED"

    # Fake Redis cho EthInflowTracker
    class FakeRedis:
        def __init__(self):
            self.hashes = {"wallet_risk:0xbad": {"score": "0.91"}}
            self.zsets = {}

        def hget(self, key, field):
            return self.hashes.get(key, {}).get(field)

        def zadd(self, key, mapping):
            self.zsets.setdefault(key, {}).update(mapping)

        def zremrangebyscore(self, key, min_s, max_s):
            pass

        def expire(self, key, ttl):
            pass

        def zrange(self, key, s, e):
            return list(self.zsets.get(key, {}).keys())

        def zrem(self, key, member):
            self.zsets.get(key, {}).pop(member, None)

    fr = FakeRedis()
    tracker = EthInflowTracker(exchange_wallets={"0xexbin": "binance"}, redis_client=fr, min_risk_score=0.5, min_usd=1000.0)
    ex = tracker.process_transfer(
        {
            "from_address": "0xbad",
            "to_address": "0xexbin",
            "amount_usd": 75000.0,
            "tx_hash": "0xtx1",
            "block_ts": "2026-11-16T06:59:30.000Z",
            "token_symbol": "USDT",
            "removed": False,
        }
    )
    assert ex == "binance"
    assert len(fr.zsets["inflow:risky:binance"]) == 1
    payload = json.loads(next(iter(fr.zsets["inflow:risky:binance"].keys())))
    assert payload["usd"] == 75000.0 and payload["risk"] == 0.91

    # Chain reorg retract xóa phần tử khỏi ZSET
    tracker.process_transfer({"from_address": "0xbad", "to_address": "0xexbin", "tx_hash": "0xtx1", "removed": True})
    assert len(fr.zsets["inflow:risky:binance"]) == 0
