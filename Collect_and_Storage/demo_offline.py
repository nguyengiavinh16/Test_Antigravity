"""
FILE: demo_offline.py
MỤC ĐÍCH:
    Chạy mô phỏng toàn bộ quy trình Thu thập -> Tiền xử lý -> Lưu trữ (Bronze & Silver)
    hoàn toàn offline trên máy cá nhân (không cần Docker, Kafka, MinIO hay Internet).

    Mỗi bước đều in rõ ràng:
      [THÔ]  Dữ liệu gốc nhận được từ nguồn
      [HÀM]  Tên file + tên hàm xử lý tương ứng
      [SẠCH] Dữ liệu sau khi chuẩn hóa
      [LƯU]  Đường dẫn / Topic / Bảng lưu trữ

CÁCH CHẠY:
    python demo_offline.py
    python demo_offline.py --keep-dir ./demo_bronze
"""

from __future__ import annotations

import argparse
import hashlib
import io
import json
import tempfile
import zipfile
from pathlib import Path
from typing import Any

from batch.common.s3 import (
    BronzeStore,
    bronze_key_binance_vision,
    bronze_key_darklist,
    bronze_key_gdelt,
    bronze_key_kafka,
    bronze_key_ofac,
    bronze_key_pump_dataset,
)
from batch.ingest.binance_vision import (
    parse_binance_trades_zip,
    verify_sha256,
)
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
from common import topics
from common.schemas import RawEnvelope, dumps
from ingest.collectors.binance import BinanceCollector
from ingest.collectors.coinbase import CoinbaseCollector
from ingest.collectors.eth import EthTransferCollector
from ingest.collectors.kraken import KrakenCollector
from ingest.collectors.okx import OkxCollector
from ingest.kafka_connect.bronze_sink import build_bronze_s3_key, format_jsonl_payload
from streaming.normalizer.local_runner import NormalizerEngine


def _banner(title: str) -> None:
    print("\n" + "=" * 78)
    print(f"  {title}")
    print("=" * 78)


def _pretty(obj: Any) -> str:
    return json.dumps(obj, ensure_ascii=False, indent=2, default=str)


def demo_streaming_cex(bronze: BronzeStore) -> None:
    _banner("PHẦN 1: LUỒNG TRỰC TIẾP (STREAMING) — 4 SÀN GIAO DỊCH CEX")

    engine = NormalizerEngine()

    samples = [
        (
            "Binance (@trade, m=False -> taker MUA)",
            BinanceCollector(stdout_mode=True),
            topics.raw_trades("binance"),
            json.dumps(
                {
                    "stream": "pepeusdt@trade",
                    "data": {
                        "e": "trade",
                        "s": "PEPEUSDT",
                        "t": 512334901,
                        "p": "0.00002011",
                        "q": "5000000",
                        "T": 1731740400121,
                        "m": False,
                    },
                }
            ),
        ),
        (
            "Binance (@trade, m=True -> taker BÁN, nhảy trade_id để minh họa Gap)",
            BinanceCollector(stdout_mode=True),
            topics.raw_trades("binance"),
            json.dumps(
                {
                    "stream": "pepeusdt@trade",
                    "data": {
                        "e": "trade",
                        "s": "PEPEUSDT",
                        "t": 512334905,
                        "p": "0.00002008",
                        "q": "2000000",
                        "T": 1731740401500,
                        "m": True,
                    },
                }
            ),
        ),
        (
            "Coinbase (matches, side='buy' là MAKER -> đảo thành taker='sell')",
            CoinbaseCollector(stdout_mode=True),
            topics.raw_trades("coinbase"),
            json.dumps(
                {
                    "type": "match",
                    "trade_id": 8821041,
                    "product_id": "BTC-USD",
                    "price": "91250.50",
                    "size": "0.015",
                    "side": "buy",
                    "time": "2026-11-16T07:00:00.121000Z",
                }
            ),
        ),
        (
            "Kraken v2 (trade, mã cổ XBT/USD -> đổi thành BTC-USD)",
            KrakenCollector(stdout_mode=True),
            topics.raw_trades("kraken"),
            json.dumps(
                {
                    "channel": "trade",
                    "type": "update",
                    "data": [
                        {
                            "symbol": "XBT/USD",
                            "side": "buy",
                            "price": 91250.5,
                            "qty": 0.02,
                            "trade_id": 44512,
                            "timestamp": "2026-11-16T07:00:01.000Z",
                        }
                    ],
                }
            ),
        ),
        (
            "OKX v5 (trades, cột ts là chuỗi mili-giây)",
            OkxCollector(stdout_mode=True),
            topics.raw_trades("okx"),
            json.dumps(
                {
                    "arg": {"channel": "trades", "instId": "PEPE-USDT"},
                    "data": [
                        {
                            "instId": "PEPE-USDT",
                            "tradeId": "7719201",
                            "px": "0.00002011",
                            "sz": "3000000",
                            "side": "sell",
                            "ts": "1731740402121",
                        }
                    ],
                }
            ),
        ),
    ]

    raw_envelopes_for_bronze: list[bytes] = []
    canonical_for_bronze: list[bytes] = []

    for label, collector, raw_topic, raw_text in samples:
        print(f"\n--- {label} ---")
        print("[THÔ từ WebSocket]:", raw_text)
        records = collector.extract_records(raw_text)
        for key, payload, seq_id in records:
            env = RawEnvelope(
                source=collector.source,
                payload=payload,
                channel=collector.channel,
                ingest_ts_ms=1731740403000,
                collector_id=collector.collector_id,
            )
            env_bytes = dumps(env)
            raw_envelopes_for_bronze.append(env_bytes)

            accepted, dlq = engine.process_trade_bytes(env_bytes, current_ms=1731740403500)
            print(f"[HÀM] {collector.__class__.__name__}.extract_records() -> RawEnvelope -> {raw_topic} (key={key}, seq={seq_id})")
            print("[HÀM] NormalizerEngine.process_trade_bytes() -> adapt() + TtlDedupSet + TradeGapTracker")
            if accepted:
                print("[SẠCH -> Kafka topic `canonical.trades`]:")
                print(_pretty(accepted[0].to_dict()))
                canonical_for_bronze.append(dumps(accepted[0]))
            if dlq:
                print("[DLQ]:", _pretty(dlq))

    # Minh họa khử trùng lặp (Deduplication)
    print("\n--- Minh họa khử trùng lặp (nhận lại bản tin Binance cũ) ---")
    dup_accepted, _ = engine.process_trade_bytes(raw_envelopes_for_bronze[0], current_ms=1731740404000)
    print(f"[KẾT QUẢ] Số bản ghi đi tiếp sau TtlDedupSet: {len(dup_accepted)} (đã chặn bản trùng!)")

    # Minh họa dữ liệu lỗi đi vào DLQ
    print("\n--- Minh họa dữ liệu bẩn (thiếu trường giá `px` của OKX) -> DLQ ---")
    bad_raw = dumps(
        RawEnvelope(
            source="okx",
            payload={"instId": "PEPE-USDT", "tradeId": "999", "sz": "10", "side": "buy", "ts": "1731740402121"},
            ingest_ts_ms=1731740403000,
            collector_id="demo",
        )
    )
    bad_accepted, bad_dlq = engine.process_trade_bytes(bad_raw, current_ms=1731740404500)
    print(f"[HÀM] NormalizerEngine.process_trade_bytes() -> accepted={len(bad_accepted)}, chuyển sang `{topics.DLQ_TRADES}`:")
    print(_pretty(bad_dlq))

    # Lưu bản sao Bronze giống bronze_sink.py
    s3_key_raw = build_bronze_s3_key("raw.trades.binance", 1731740400000, partition=0, flush_ts_ms=1731740460000)
    s3_key_canon = bronze_key_kafka("canonical.trades", "2024-11-16", 7, "1731740460000-0.jsonl")
    uri_raw = bronze.put_bytes(s3_key_raw, format_jsonl_payload(raw_envelopes_for_bronze), content_type="application/x-ndjson")
    uri_canon = bronze.put_bytes(s3_key_canon, format_jsonl_payload(canonical_for_bronze), content_type="application/x-ndjson")
    print(f"\n[LƯU BRONZE JSONL] Raw envelopes -> {uri_raw}")
    print(f"[LƯU BRONZE JSONL] Canonical trades -> {uri_canon}")


def demo_streaming_eth() -> None:
    _banner("PHẦN 2: LUỒNG ON-CHAIN ETHEREUM (ERC-20 TRANSFER + CHAIN REORG)")

    eth_collector = EthTransferCollector(stdout_mode=True)
    engine = NormalizerEngine()

    usdt_addr = "0xdac17f958d2ee523a2206206994597c13d831ec7"
    transfer_topic0 = "0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef"
    from_topic = "0x" + "0" * 24 + "bad0000000000000000000000000000000000001"
    to_topic = "0x" + "0" * 24 + "28c6c06298d514db089934071355e5743bf21d60"
    amount_hex = hex(25_000 * 10**6)  # 25,000 USDT (6 chữ số thập phân)

    for is_removed in (False, True):
        raw_rpc = json.dumps(
            {
                "jsonrpc": "2.0",
                "method": "eth_subscription",
                "params": {
                    "subscription": "0x9ce59a",
                    "result": {
                        "address": usdt_addr,
                        "topics": [transfer_topic0, from_topic, to_topic],
                        "data": amount_hex,
                        "blockNumber": hex(21_384_027),
                        "transactionHash": "0x" + "a" * 64,
                        "logIndex": hex(42),
                        "removed": is_removed,
                    },
                },
            }
        )
        label = "Sự kiện Reorg bị hủy (removed=True)" if is_removed else "Chuyển 25,000 USDT hợp lệ (hex -> thập phân)"
        print(f"\n--- {label} ---")
        print("[THÔ từ Ethereum RPC]:", raw_rpc)
        records = eth_collector.extract_records(raw_rpc)
        key, payload, _ = records[0]
        env = RawEnvelope(
            source="eth",
            payload=payload,
            channel="logs",
            ingest_ts_ms=1731740403000,
            collector_id=eth_collector.collector_id,
        )
        canonical_eth, _ = engine.process_eth_bytes(dumps(env), current_ms=1731740403500)
        print(f"[HÀM] EthTransferCollector.extract_records() -> `{topics.RAW_ETH_TRANSFERS}` (key={key}) -> NormalizerEngine.process_eth_bytes()")
        print(f"[SẠCH -> Kafka topic `{topics.CANONICAL_ETH_TRANSFERS}`]:")
        print(_pretty(canonical_eth))


def demo_batch_bronze_and_silver(bronze: BronzeStore) -> None:
    _banner("PHẦN 3: LUỒNG THEO LÔ (BATCH) — BRONZE -> SILVER & BẢNG THAM CHIẾU")

    # 3.1 Binance Vision Trades & Klines (bẫy không header + timestamp 16 chữ số µs năm 2025)
    print("\n--- 3.1 Binance Vision: CSV không header + Timestamp 16 chữ số (micro giây năm 2025) ---")
    raw_trades_csv = "512334901,0.00002011,5000000.0,100.55,1740787200121000,False,True\n"
    buf_t = io.BytesIO()
    with zipfile.ZipFile(buf_t, "w") as zf:
        zf.writestr("PEPEUSDT-trades-2025-03-01.csv", raw_trades_csv)
    zip_trades_bytes = buf_t.getvalue()
    checksum_line = f"{hashlib.sha256(zip_trades_bytes).hexdigest()}  PEPEUSDT-trades-2025-03-01.zip"

    verify_sha256(zip_trades_bytes, checksum_line)
    uri_bv_t = bronze.put_bytes(
        bronze_key_binance_vision("trades", "PEPEUSDT", "2025-03-01"),
        zip_trades_bytes,
        content_type="application/zip",
    )
    silver_trades_rows = parse_binance_trades_zip(zip_trades_bytes, native_symbol="PEPEUSDT")
    print("[THÔ trong .zip]:", raw_trades_csv.strip())
    print(f"[LƯU BRONZE] {uri_bv_t} (đã kiểm SHA-256)")
    print("[SẠCH -> Iceberg `lake.silver.trades`]:")
    print(_pretty(silver_trades_rows[0]))

    raw_kline_csv = "1740787200000000,2240.0,2260.0,2235.0,2250.4,1500.0,1740787259999999,3375600.0,910,800.0,1800000.0,0\n"
    buf_k = io.BytesIO()
    with zipfile.ZipFile(buf_k, "w") as zf:
        zf.writestr("ETHUSDT-1m-2025-03-01.csv", raw_kline_csv)
    zip_klines_bytes = buf_k.getvalue()
    uri_bv_k = bronze.put_bytes(
        bronze_key_binance_vision("klines_1m", "ETHUSDT", "2025-03-01"),
        zip_klines_bytes,
        content_type="application/zip",
    )
    minute_prices = parse_binance_klines_zip(zip_klines_bytes, native_symbol="ETHUSDT")
    print(f"\n[LƯU BRONZE klines] {uri_bv_k}")
    print("[SẠCH -> Iceberg `lake.silver.minute_price` (tự tạo thêm dòng WETH = ETH)]:")
    print(_pretty(minute_prices))

    # 3.2 OFAC XML + MEW Darklist JSON -> Hợp nhất nhãn Silver (xử lý gỡ tên delisting)
    print("\n--- 3.2 OFAC XML + MEW Darklist JSON -> Hợp nhất nhãn `lake.silver.labels` ---")
    ofac_day1 = b"""<?xml version="1.0" encoding="utf-8"?>
    <Sanctions>
      <ReferenceValueSets><FeatureTypeValues>
        <FeatureType ID="344">Digital Currency Address - ETH</FeatureType>
      </FeatureTypeValues></ReferenceValueSets>
      <DistinctParties>
        <DistinctParty FixedRef="36721">
          <Profile>
            <Identity><Alias Primary="true"><DocumentedName><DocumentedNamePart>
              <NamePartValue>LAZARUS GROUP</NamePartValue>
            </DocumentedNamePart></DocumentedName></Alias></Identity>
            <Feature FeatureTypeID="344">
              <FeatureVersion>
                <DatePeriod><Start><Year>2022</Year><Month>04</Month><Day>14</Day></Start></DatePeriod>
                <VersionDetail>0x098B716B8Aaf21512996dC57EB0615e2383E2f96</VersionDetail>
              </FeatureVersion>
            </Feature>
          </Profile>
        </DistinctParty>
        <DistinctParty FixedRef="99999">
          <Profile>
            <Identity><Alias Primary="true"><DocumentedName><DocumentedNamePart>
              <NamePartValue>TEMP SANCTIONED</NamePartValue>
            </DocumentedNamePart></DocumentedName></Alias></Identity>
            <Feature FeatureTypeID="344">
              <FeatureVersion>
                <VersionDetail>0x1111111111111111111111111111111111111111</VersionDetail>
              </FeatureVersion>
            </Feature>
          </Profile>
        </DistinctParty>
      </DistinctParties>
    </Sanctions>"""
    ofac_day2 = ofac_day1.replace(b"0x1111111111111111111111111111111111111111", b"")
    darklist_raw = json.dumps(
        [
            {
                "address": "0x002f0c8119c16d310342d869ca8bf6ace34d9c39",
                "comment": "Fake airdrop phishing site",
                "date": "2024-05-12",
            }
        ]
    ).encode("utf-8")

    uri_ofac = bronze.put_bytes(bronze_key_ofac("2025-03-01"), ofac_day1, content_type="application/xml")
    uri_dark = bronze.put_bytes(bronze_key_darklist("2025-03-01"), darklist_raw, content_type="application/json")
    labels_silver = reconcile_label_snapshots(
        ofac_snapshots={"2025-03-01": parse_ofac_addresses(ofac_day1), "2025-03-02": parse_ofac_addresses(ofac_day2)},
        darklist_snapshots={"2025-03-01": parse_darklist_json(darklist_raw), "2025-03-02": parse_darklist_json(darklist_raw)},
    )
    print(f"[LƯU BRONZE] {uri_ofac}")
    print(f"[LƯU BRONZE] {uri_dark}")
    print("[SẠCH -> Iceberg `lake.silver.labels` (ví bị gỡ ngày 2025-03-02 có valid_to='2025-03-02')]:")
    print(_pretty(labels_silver))

    # 3.3 Sapienza Pump-and-Dump CSV
    print("\n--- 3.3 Sapienza Pump-and-Dump CSV -> `lake.silver.pump_events` ---")
    pump_csv = b"symbol,date,hour,exchange,group\nPEPE,2024-11-14,07:00:00,binance,BigPumpSignal\n"
    uri_pump = bronze.put_bytes(bronze_key_pump_dataset("pump_telegram.csv"), pump_csv, content_type="text/csv")
    pump_rows = parse_pump_csv(pump_csv)
    print(f"[LƯU BRONZE] {uri_pump}")
    print("[SẠCH -> Iceberg `lake.silver.pump_events`]:")
    print(_pretty(pump_rows))

    # 3.4 GDELT GKG News TSV (lọc từ khóa + bẫy trùng từ tiếng Anh)
    print("\n--- 3.4 GDELT 2.0 GKG News -> Lọc coin & tránh bẫy từ tiếng Anh (`MEME`) ---")
    gdelt_lines = [
        "20250301120000-1\t20250301120000\t1\texample.com\thttps://example.com/funny-meme-cats\t\tENTERTAINMENT\t\t1.0,2.0,1.0",
        "20250301120000-2\t20250301120000\t1\tcoindesk.com\thttps://coindesk.com/markets/pepe-meme-token-surge\t\tCRYPTOCURRENCY;BINANCE\t\t3.5,5.0,1.5",
    ]
    uri_gdelt = bronze.put_bytes(bronze_key_gdelt("2025-03-01", "20250301120000.gkg.csv.zip"), b"demo-zip-placeholder")
    mentions = filter_gdelt_gkg_rows(gdelt_lines, symbols=["PEPE", "MEME"])
    print(f"[LƯU BRONZE] {uri_gdelt}")
    print("[SẠCH -> Redis `news:recent:{base}` (dòng 1 có chữ 'meme' nhưng không có ngữ cảnh crypto nên bị loại!)]:")
    print(_pretty(mentions))

    # 3.5 Bảng tham chiếu tĩnh
    print("\n--- 3.5 Bảng tham chiếu (`config/pairs.yaml` & `batch/reference/*.csv`) -> `lake.ref.*` ---")
    sym_rows = build_symbol_map_rows()
    tok_rows = build_token_registry_rows()
    ex_rows = build_exchange_wallet_rows()
    print(f"[SẠCH] `lake.ref.symbol_map`: {len(sym_rows)} dòng (ví dụ: {sym_rows[0]})")
    print(f"[SẠCH] `lake.ref.token_registry`: {len(tok_rows)} dòng (ví dụ: {tok_rows[0]})")
    print(f"[SẠCH] `lake.ref.exchange_wallets`: {len(ex_rows)} dòng (ví dụ: {ex_rows[0]})")


def main() -> int:
    parser = argparse.ArgumentParser(description="Demo offline luồng Thu thập -> Tiền xử lý -> Lưu trữ (Bronze & Silver).")
    parser.add_argument("--keep-dir", default="", help="Giữ lại thư mục Bronze mẫu trên ổ cứng để tự mở xem.")
    args = parser.parse_args()

    if args.keep_dir:
        base_dir = Path(args.keep_dir).resolve()
        base_dir.mkdir(parents=True, exist_ok=True)
        bronze = BronzeStore(local_dir=base_dir)
        demo_streaming_cex(bronze)
        demo_streaming_eth()
        demo_batch_bronze_and_silver(bronze)
        _banner(f"HOÀN TẤT! Các file Bronze mẫu được giữ tại: {base_dir / 'bronze'}")
    else:
        with tempfile.TemporaryDirectory(prefix="cg_collect_demo_") as tmp:
            bronze = BronzeStore(local_dir=tmp)
            demo_streaming_cex(bronze)
            demo_streaming_eth()
            demo_batch_bronze_and_silver(bronze)
            saved = bronze.list_keys()
            _banner(f"HOÀN TẤT DEMO OFFLINE (đã tạo & kiểm tra {len(saved)} file trong Bronze tạm)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
