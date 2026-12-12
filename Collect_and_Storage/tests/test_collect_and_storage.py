"""
FILE: tests/test_collect_and_storage.py
MỤC ĐÍCH:
    Kiểm thử độc lập toàn bộ phần Thu thập, Tiền xử lý & Lưu trữ trong `Collect_and_Storage`
    (chạy hoàn toàn offline, không cần Docker, Kafka, MinIO hay Spark).
"""

from __future__ import annotations

import ast
import hashlib
import io
import json
from pathlib import Path
import zipfile

import pytest

from batch.common.s3 import (
    BronzeStore,
    bronze_key_aws_eth,
    bronze_key_binance_vision,
    bronze_key_darklist,
    bronze_key_gdelt,
    bronze_key_kafka,
    bronze_key_ofac,
    bronze_key_pump_dataset,
)
from batch.ingest.binance_vision import parse_binance_trades_zip, verify_sha256
from batch.ingest.darklist import parse_darklist_json
from batch.ingest.gdelt import filter_gdelt_gkg_rows
from batch.ingest.ofac import parse_ofac_addresses
from batch.ingest.pump_dataset import parse_pump_csv
from batch.spark.jobs.ref_tables import (
    build_exchange_wallet_rows,
    build_symbol_map_rows,
    build_token_registry_rows,
)
from batch.spark.jobs.silver_labels import reconcile_label_snapshots
from batch.spark.jobs.silver_minute_price import parse_binance_klines_zip
from batch.spark.jobs.silver_trades import parse_kafka_canonical_jsonl
from common.schemas import RawEnvelope, SchemaError, dumps
from ingest.collectors.binance import BinanceCollector
from ingest.collectors.binance_depth import BinanceDepthCollector
from ingest.collectors.coinbase import CoinbaseCollector
from ingest.collectors.eth import EthTransferCollector
from ingest.collectors.kraken import KrakenCollector
from ingest.collectors.okx import OkxCollector
from ingest.kafka_connect.bronze_sink import BronzeSinkRunner, build_bronze_s3_key, format_jsonl_payload
from streaming.normalizer.adapters import adapt, adapt_eth_transfer
from streaming.normalizer.dedup import TtlDedupSet
from streaming.normalizer.flink_job import parse_and_adapt_raw_json
from streaming.normalizer.gaps import TradeGapTracker
from streaming.normalizer.local_runner import NormalizerEngine


def _env(source: str, payload: dict, channel: str = "trade") -> RawEnvelope:
    return RawEnvelope(
        source=source,
        channel=channel,
        ingest_ts_ms=1_731_740_400_500,
        payload=payload,
        collector_id="test",
    )


def test_collectors_extract_records():
    b_rec = BinanceCollector(stdout_mode=True).extract_records(
        json.dumps({"stream": "pepeusdt@trade", "data": {"e": "trade", "s": "PEPEUSDT", "t": 10, "p": "0.00002", "q": "100", "T": 1731740400121, "m": False}})
    )
    assert b_rec[0][0] == "PEPEUSDT" and b_rec[0][2] == 10

    d_rec = BinanceDepthCollector(symbol_map=None).extract_records(
        json.dumps({"stream": "pepeusdt@depth20@1000ms", "data": {"lastUpdateId": 55, "bids": [["0.00002", "1000"]], "asks": []}})
    )
    assert d_rec[0][0] == "PEPEUSDT" and d_rec[0][2] == 55

    c_rec = CoinbaseCollector(stdout_mode=True).extract_records(
        json.dumps({"type": "match", "trade_id": 42, "product_id": "BTC-USD", "price": "90000", "size": "0.1", "side": "buy", "time": "2026-11-16T07:00:00Z"})
    )
    assert c_rec[0][0] == "BTC-USD" and c_rec[0][2] == 42

    k_rec = KrakenCollector(stdout_mode=True).extract_records(
        json.dumps({"channel": "trade", "type": "update", "data": [{"symbol": "XBT/USD", "trade_id": 99, "price": 91000, "qty": 0.5, "side": "buy", "timestamp": "2026-11-16T07:00:01Z"}]})
    )
    assert k_rec[0][0] == "XBT/USD" and k_rec[0][2] == 99

    o_rec = OkxCollector(stdout_mode=True).extract_records(
        json.dumps({"arg": {"channel": "trades", "instId": "PEPE-USDT"}, "data": [{"instId": "PEPE-USDT", "tradeId": "777", "px": "0.00002", "sz": "10", "side": "sell", "ts": "1731740400121"}]})
    )
    assert o_rec[0][0] == "PEPE-USDT" and o_rec[0][2] == 777
    assert OkxCollector(stdout_mode=True).extract_records("pong") == []

    e_rec = EthTransferCollector(stdout_mode=True).extract_records(
        json.dumps({"jsonrpc": "2.0", "method": "eth_subscription", "params": {"result": {"address": "0xDAC17F958D2EE523A2206206994597C13D831EC7", "removed": False}}})
    )
    assert e_rec[0][0] == "0xdac17f958d2ee523a2206206994597c13d831ec7"


def test_cex_adapters_and_taker_side_inversion():
    buy_tr = adapt(
        _env("binance", {"e": "trade", "s": "PEPEUSDT", "t": 100, "p": "0.00002", "q": "1000", "T": 1731740400121, "m": False})
    )[0]
    assert buy_tr.taker_side == "buy" and buy_tr.symbol == "PEPE-USDT"

    sell_tr = adapt(
        _env("binance", {"e": "trade", "s": "PEPEUSDT", "t": 101, "p": "0.00002", "q": "1000", "T": 1731740400221, "m": True})
    )[0]
    assert sell_tr.taker_side == "sell"

    cb_tr = adapt(
        _env("coinbase", {"type": "match", "trade_id": 42, "product_id": "BTC-USD", "price": "90000.5", "size": "0.1", "side": "buy", "time": "2026-11-16T07:00:00.123456Z"})
    )[0]
    assert cb_tr.taker_side == "sell" and cb_tr.quote_qty_usd == pytest.approx(9000.05)

    kr_tr = adapt(
        _env("kraken", {"channel": "trade", "data": [{"symbol": "XBT/USD", "trade_id": 991, "price": 91000.0, "qty": 0.5, "side": "buy", "timestamp": "2026-11-16T07:00:01.000Z"}]})
    )[0]
    assert kr_tr.base == "BTC" and kr_tr.symbol == "BTC-USD" and kr_tr.event_id == "kraken:XBT/USD:991"

    okx_tr = adapt(
        _env("okx", {"arg": {"channel": "trades", "instId": "ETH-USDT"}, "data": [{"instId": "ETH-USDT", "tradeId": "777", "px": "3100.0", "sz": "2.0", "side": "sell", "ts": "1731740400121"}]})
    )[0]
    assert okx_tr.symbol == "ETH-USDT" and okx_tr.taker_side == "sell"


def test_eth_adapter_reorg_dedup_gap_and_dlq():
    usdt = "0xdac17f958d2ee523a2206206994597c13d831ec7"
    topic0 = "0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef"
    from_topic = "0x" + "0" * 24 + "1" * 40
    to_topic = "0x" + "0" * 24 + "2" * 40
    amount_hex = hex(25_000 * 10**6)

    ev_add = _env(
        "eth",
        {"address": usdt, "topics": [topic0, from_topic, to_topic], "data": amount_hex, "blockNumber": hex(21_000_000), "logIndex": hex(3), "transactionHash": "0x" + "a" * 64, "removed": False},
        channel="logs",
    )
    ev_retract = _env(
        "eth",
        {"address": usdt, "topics": [topic0, from_topic, to_topic], "data": amount_hex, "blockNumber": hex(21_000_000), "logIndex": hex(3), "transactionHash": "0x" + "a" * 64, "removed": True},
        channel="logs",
    )

    out_retract = adapt_eth_transfer(ev_retract)
    assert out_retract["token_symbol"] == "USDT"
    assert out_retract["amount_usd"] == pytest.approx(25_000.0)
    assert out_retract["removed"] is True and out_retract["confirmations"] == 0

    engine = NormalizerEngine()
    t1, dlq1 = engine.process_eth_bytes(dumps(ev_add), current_ms=1000)
    t2, dlq2 = engine.process_eth_bytes(dumps(ev_retract), current_ms=2000)
    assert t1 is not None and dlq1 is None
    assert t2 is not None and t2["removed"] is True and dlq2 is None

    dedup = TtlDedupSet(ttl_ms=1000)
    assert dedup.is_duplicate("id1", 100) is False
    assert dedup.is_duplicate("id1", 500) is True
    assert dedup.is_duplicate("id1", 1200) is False

    gt = TradeGapTracker()
    assert gt.observe("binance", "PEPEUSDT", 10) == 0
    assert gt.observe("binance", "PEPEUSDT", 15) == 4

    bad_raw = json.dumps({"source": "okx", "ingest_ts_ms": 1731740400000, "payload": {"side": "buy"}})
    canon, dlq = parse_and_adapt_raw_json(bad_raw)
    assert canon == [] and dlq is not None and dlq["source"] == "okx"
    with pytest.raises(SchemaError):
        adapt(_env("binance", {"s": "BTCUSDT"}))


def test_bronze_store_and_bronze_sink_helpers(tmp_path: Path):
    store = BronzeStore(local_dir=tmp_path)
    key = bronze_key_kafka("raw.trades.binance", "2026-11-16", 7, "1794812460000-0.jsonl")
    assert key == "kafka/raw.trades.binance/date=2026-11-16/hour=07/1794812460000-0.jsonl"
    assert bronze_key_aws_eth("2026-10-01", "part-000.parquet") == "aws_eth/token_transfers/date=2026-10-01/part-000.parquet"
    assert bronze_key_ofac("2026-10-01") == "ofac/date=2026-10-01/sdn_advanced.xml"
    assert bronze_key_darklist("2026-10-01") == "darklist/date=2026-10-01/darklist.json"
    assert bronze_key_pump_dataset() == "pump_dataset/pump_telegram.csv"
    assert bronze_key_gdelt("2026-10-01", "20261001.gkg.csv.zip") == "gdelt/date=2026-10-01/20261001.gkg.csv.zip"

    payload = format_jsonl_payload([b'{"a": 1}\n', b'{\n "b": 2 \n}'])
    assert payload == b'{"a": 1}\n{"b":2}\n'
    store.put_bytes(key, payload)
    assert store.exists(key) is True
    assert store.get_bytes(key) == payload
    assert store.list_keys("kafka/") == [key]

    s3_key = build_bronze_s3_key("raw.trades.binance", 1731740400000, 0, 1731740460000)
    assert s3_key.startswith("kafka/raw.trades.binance/date=")

    class _FakeS3:
        def __init__(self) -> None:
            self.puts: list[tuple[str, str, bytes]] = []

        def put_object(self, Bucket: str, Key: str, Body: bytes, **_kw) -> None:
            self.puts.append((Bucket, Key, Body))

    fake_s3 = _FakeS3()
    sink = BronzeSinkRunner(s3_client=fake_s3)
    sink.ingest_record("raw.trades.binance", 0, b'{"ingest_ts_ms":1731740400000,"payload":{}}')
    assert sink.flush_all() == 1 and len(fake_s3.puts) == 1


def test_batch_ingest_and_silver_pure_transforms():
    # Binance Vision trades (microseconds 2025) & klines (ETH + WETH)
    csv_body = "101,0.00002,5000000,100.0,1736000000123456,False,True\n"
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        zf.writestr("PEPEUSDT-trades-2025-01-04.csv", csv_body)
    zip_bytes = buf.getvalue()
    digest = hashlib.sha256(zip_bytes).hexdigest()
    assert verify_sha256(zip_bytes, f"{digest}  PEPEUSDT-trades-2025-01-04.zip")
    t_rows = parse_binance_trades_zip(zip_bytes, native_symbol="PEPEUSDT")
    assert len(t_rows) == 1 and t_rows[0]["taker_side"] == "buy" and t_rows[0]["event_ts_ms"] == 1_736_000_000_123

    kline_csv = "1740787200000000,2240.0,2260.0,2235.0,2250.4,1500.0,1740787259999999,0,0,0,0,0\n"
    k_buf = io.BytesIO()
    with zipfile.ZipFile(k_buf, "w") as zf:
        zf.writestr("ETHUSDT-1m-2025-03-01.csv", kline_csv)
    k_rows = parse_binance_klines_zip(k_buf.getvalue(), native_symbol="ETHUSDT")
    assert {r["token"] for r in k_rows} == {"ETH", "WETH"}

    # OFAC + Darklist + Silver Labels reconciliation
    ofac_xml = b"""<?xml version="1.0" encoding="utf-8"?>
    <Sanctions><ReferenceValueSets><FeatureTypeValues>
      <FeatureType ID="900">Digital Currency Address - ETH</FeatureType>
    </FeatureTypeValues></ReferenceValueSets>
    <DistinctParties><DistinctParty FixedRef="123"><Profile><Feature FeatureTypeID="900">
      <FeatureVersion><DatePeriod><Start><Year>2022</Year><Month>08</Month><Day>08</Day></Start></DatePeriod>
      <VersionDetail>0xAbCdEf0123456789012345678901234567890123</VersionDetail></FeatureVersion>
    </Feature></Profile></DistinctParty></DistinctParties></Sanctions>"""
    ofac_parsed = parse_ofac_addresses(ofac_xml)
    dl_parsed = parse_darklist_json(b'[{"address":"0x1111111111111111111111111111111111111111","comment":"phishing","date":"2025-01-01"}]')
    labels = reconcile_label_snapshots(
        ofac_snapshots={"2025-03-01": ofac_parsed, "2025-03-02": []},
        darklist_snapshots={"2025-03-01": dl_parsed, "2025-03-02": dl_parsed},
    )
    by_addr = {r["address"]: r for r in labels}
    assert by_addr["0xabcdef0123456789012345678901234567890123"]["valid_to"] == "2025-03-02"
    assert by_addr["0x1111111111111111111111111111111111111111"]["confidence"] == 0.6

    # Pump CSV & GDELT ambiguous ticker filter
    p_rows = parse_pump_csv(b"symbol,date,hour,exchange,group\nPEPE,2024-11-14,07:00:00,binance,TestGroup\n")
    assert p_rows[0]["symbol"] == "PEPE-USDT"
    g_rows = filter_gdelt_gkg_rows(
        [
            "1\t20250301\t1\ta.com\thttps://a.com/meme-funny\t\tFUN\t\t0.0",
            "2\t20250301\t1\tb.com\thttps://b.com/crypto-meme-surge\t\tCRYPTOCURRENCY\t\t2.5",
        ],
        symbols=["MEME"],
    )
    assert len(g_rows) == 1 and g_rows[0]["url"] == "https://b.com/crypto-meme-surge"

    # Reference tables & Kafka JSONL silver parser
    assert len(build_symbol_map_rows()) > 0
    assert len(build_token_registry_rows()) >= 13
    assert len(build_exchange_wallet_rows()) >= 12
    s_rows = parse_kafka_canonical_jsonl(
        b'{"event_id":"binance:PEPE-USDT:1","exchange":"binance","symbol":"PEPE-USDT","base":"PEPE","quote":"USDT","trade_id":"1","price":0.00002,"qty":1000,"quote_qty":0.02,"quote_qty_usd":0.02,"taker_side":"buy","event_ts":"2026-11-16T07:00:01Z","event_ts_ms":1794812401000,"ingest_ts":"2026-11-16T07:00:01Z","source_mode":"live","schema_version":2}\n',
        "2026-11-16",
    )
    assert len(s_rows) == 1 and s_rows[0]["symbol"] == "PEPE-USDT"


def test_airflow_dags_syntax_and_imports():
    dags_dir = Path(__file__).resolve().parents[1] / "batch" / "airflow" / "dags"
    for fname in ("daily_bronze_ingest.py", "daily_silver_etl.py", "gdelt_15m_ingest.py"):
        src = (dags_dir / fname).read_text(encoding="utf-8")
        ast.parse(src, filename=fname)

    from batch.airflow.dags import daily_bronze_ingest, daily_silver_etl, gdelt_15m_ingest

    assert daily_bronze_ingest.dag.dag_id == "cryptoguard_daily_bronze_ingest"
    assert len(daily_bronze_ingest.dag.tasks) == 6
    assert daily_silver_etl.dag.dag_id == "cryptoguard_daily_silver_etl"
    assert set(daily_silver_etl.dag.tasks) == {
        "ref_tables",
        "silver_trades",
        "silver_minute_price",
        "silver_labels",
        "silver_pump_events",
        "silver_token_transfers",
    }
    assert gdelt_15m_ingest.dag.dag_id == "cryptoguard_gdelt_15m_ingest"
