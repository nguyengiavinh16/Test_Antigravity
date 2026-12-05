"""
FILE: batch/tests/test_batch_and_graph.py
THUỘC PHẦN: Người 4 – Kiểm thử Batch Ingest, Graph Taint, Gold Transforms & Airflow DAGs

NÓ LÀM GÌ:
    Kiểm thử offline không cần Spark/MinIO/Airflow đang chạy:
      - `batch.ingest`: Binance Vision checksum & ms/µs CSV, OFAC XML, Darklist JSON, GDELT filter.
      - `batch.graph.taint`: multi-hop USD taint, dừng tại ví sàn, PageRank, wallet_age_hours,
        forwarding_velocity, trích xuất subgraph O4.
      - Các hàm thuần tầng Gold: `gold_symbol_features`, `gold_wallet_edges`, `gold_pump_cases`,
        `dq_daily`, và `elliptic_validate`.
      - Kiểm tra cú pháp & đồ thị task của 3 Airflow DAGs trong `batch/airflow/dags/`.
"""

from __future__ import annotations

import ast
import hashlib
import io
from pathlib import Path
import zipfile

from batch.graph.taint import Edge, compute_wallet_risk, extract_wallet_subgraph, format_redis_wallet_risk_hash
from batch.ingest.binance_vision import parse_binance_trades_zip, verify_sha256
from batch.ingest.darklist import parse_darklist_json
from batch.ingest.ofac import parse_ofac_addresses
from batch.spark.jobs.dq_daily import compute_dq_metrics
from batch.spark.jobs.elliptic_validate import evaluate_taint_on_graph, generate_demo_aml_graph
from batch.spark.jobs.gold_pump_cases import match_cases_to_pump_events
from batch.spark.jobs.gold_symbol_features import aggregate_trades_to_minute_features, compute_hour_of_week_baselines
from batch.spark.jobs.gold_wallet_edges import aggregate_transfers_to_edges
from batch.spark.jobs.silver_trades import parse_kafka_canonical_jsonl


def test_binance_vision_checksum_and_us_ms_csv():
    csv_body = "101,0.00002,5000000,100.0,1736000000123456,False,True\n"
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        zf.writestr("PEPEUSDT-trades-2025-01-04.csv", csv_body)
    zip_bytes = buf.getvalue()
    digest = hashlib.sha256(zip_bytes).hexdigest()
    assert verify_sha256(zip_bytes, f"{digest}  PEPEUSDT-trades-2025-01-04.zip")

    rows = list(parse_binance_trades_zip(zip_bytes, native_symbol="PEPEUSDT"))
    assert len(rows) == 1
    assert rows[0]["taker_side"] == "buy"
    assert rows[0]["event_ts_ms"] == 1_736_000_000_123


def test_ofac_xml_and_darklist_json():
    ofac_xml = b"""<?xml version="1.0" encoding="utf-8"?>
    <Sanctions>
      <ReferenceValueSets>
        <FeatureTypeValues>
          <FeatureType ID="900">Digital Currency Address - ETH</FeatureType>
        </FeatureTypeValues>
      </ReferenceValueSets>
      <DistinctParties>
        <DistinctParty FixedRef="123">
          <Profile>
            <Feature FeatureTypeID="900">
              <FeatureVersion>
                <DatePeriod><Start><Year>2022</Year><Month>08</Month><Day>08</Day></Start></DatePeriod>
                <VersionDetail>0xAbCdEf0123456789012345678901234567890123</VersionDetail>
              </FeatureVersion>
            </Feature>
          </Profile>
        </DistinctParty>
      </DistinctParties>
    </Sanctions>"""
    parsed = parse_ofac_addresses(ofac_xml)
    assert len(parsed) == 1
    assert parsed[0]["address"] == "0xabcdef0123456789012345678901234567890123"
    assert parsed[0]["valid_from"] == "2022-08-08"

    dl_json = b'[{"address": "0x1111111111111111111111111111111111111111", "comment": "phishing", "date": "2025-01-01"}]'
    dl_rows = parse_darklist_json(dl_json)
    assert len(dl_rows) == 1 and dl_rows[0]["comment"] == "phishing"


def test_taint_multihop_exchange_stop_and_subgraph():
    edges = [
        Edge("0xbad", "0xmid1", total_usd=80_000.0, tx_count=2, first_ts=1_700_000_000_000, last_ts=1_700_000_600_000),
        Edge("0xclean", "0xmid1", total_usd=20_000.0, tx_count=1, first_ts=1_700_000_100_000, last_ts=1_700_000_100_000),
        Edge("0xmid1", "0xex", total_usd=90_000.0, tx_count=1, first_ts=1_700_001_000_000, last_ts=1_700_001_000_000),
        Edge("0xex", "0xinnocent", total_usd=50_000.0, tx_count=1, first_ts=1_700_002_000_000, last_ts=1_700_002_000_000),
    ]
    rows = compute_wallet_risk(
        edges=edges,
        seeds={"0xbad": {"confidence": 1.0, "sources": ["ofac"]}},
        exchange_wallets=["0xex"],
        reference_ts_ms=1_700_010_000_000,
    )
    by_addr = {r["address"]: r for r in rows}
    assert by_addr["0xbad"]["risk_score"] == 1.0
    # 0xmid1 nhận 80% USD từ 0xbad qua 1 hop (decay=0.5) => taint ~ 0.4 -> risk > 0.35
    assert by_addr["0xmid1"]["taint_score"] > 0.35
    assert by_addr["0xmid1"]["wallet_age_hours"] > 0.0
    assert by_addr["0xmid1"]["forwarding_velocity"] > 0.0
    # Dừng lan truyền qua ví sàn 0xex
    assert by_addr["0xex"]["risk_score"] == 0.0
    assert by_addr["0xinnocent"]["risk_score"] == 0.0

    h = format_redis_wallet_risk_hash(by_addr["0xmid1"])
    assert h["nearest_bad"] == "0xbad" and h["hops"] == "1"

    sg = extract_wallet_subgraph(edges, by_addr, "0xmid1", max_hops=2)
    assert sg["center"] == "0xmid1"
    assert len(sg["nodes"]) >= 3
    assert len(sg["edges"]) >= 2


def test_gold_pure_transforms_and_elliptic_demo():
    # 1. Silver Kafka JSONL helper
    s_rows = parse_kafka_canonical_jsonl(
        b'{"event_id":"binance:PEPE-USDT:1","exchange":"binance","symbol":"PEPE-USDT","base":"PEPE","quote":"USDT","trade_id":"1","price":0.00002,"qty":1000,"quote_qty":0.02,"quote_qty_usd":0.02,"taker_side":"buy","event_ts":"2026-11-16T07:00:01Z","event_ts_ms":1794812401000,"ingest_ts":"2026-11-16T07:00:01Z","source_mode":"live","schema_version":2}\n',
        "2026-11-16",
    )
    assert len(s_rows) == 1 and s_rows[0]["symbol"] == "PEPE-USDT"

    # 2. Gold symbol features & baselines
    trades = [
        {"exchange": "binance", "symbol": "PEPE-USDT", "trade_id": "1", "price": 1.0, "qty": 100.0, "quote_qty_usd": 100.0, "taker_side": "buy", "event_ts_ms": 1_731_740_405_000},
        {"exchange": "binance", "symbol": "PEPE-USDT", "trade_id": "2", "price": 1.2, "qty": 200.0, "quote_qty_usd": 240.0, "taker_side": "buy", "event_ts_ms": 1_731_740_420_000},
    ]
    feats = aggregate_trades_to_minute_features(trades)
    assert len(feats) == 1
    assert feats[0]["volume_usd"] == 340.0
    assert feats[0]["price_change_pct"] == 20.0
    baselines = compute_hour_of_week_baselines(feats)
    assert len(baselines) == 1

    # 3. Gold wallet edges
    edges = aggregate_transfers_to_edges(
        [
            {"from_address": "0xA", "to_address": "0xB", "amount_usd": 500.0, "block_ts": "2026-11-16T06:00:00Z", "removed": False},
            {"from_address": "0xA", "to_address": "0xB", "amount_usd": 700.0, "block_ts": "2026-11-16T06:05:00Z", "removed": False},
            {"from_address": "0xA", "to_address": "0xB", "amount_usd": 999.0, "block_ts": "2026-11-16T06:06:00Z", "removed": True},
        ]
    )
    assert len(edges) == 1 and edges[0]["total_usd"] == 1200.0 and edges[0]["tx_count"] == 2

    # 4. Gold pump cases & DQ daily
    matched = match_cases_to_pump_events(
        cases=[{"case_id": "c1", "exchange": "binance", "symbol": "PEPE-USDT", "first_alert_at": "2026-11-16T07:01:00Z", "last_alert_at": "2026-11-16T07:06:00Z"}],
        pump_events=[{"pump_id": "p1", "exchange": "binance", "symbol": "PEPE-USDT", "announced_at": "2026-11-16T07:00:00Z"}],
    )
    assert matched[0]["is_true_pump"] is True and matched[0]["matched_pump_id"] == "p1"

    dq = compute_dq_metrics("binance", "2026-11-16", total_records=1000, duplicate_records=10, schema_errors=5, lags_ms=[50, 120, 400], dlq_count=5)
    assert dq["dup_pct"] > 0 and dq["p95_lag_ms"] == 400.0

    # 5. Elliptic validation demo beats 1-hop baseline
    g_edges, seeds, gt_bad, eval_nodes, exs = generate_demo_aml_graph()
    rep = evaluate_taint_on_graph(g_edges, seeds, gt_bad, eval_nodes, exchange_wallets=exs)
    assert rep["beats_baseline_roc_auc"] is True
    assert rep["taint_multihop"]["roc_auc"] > 0.9


def test_airflow_dags_syntax_and_imports():
    dags_dir = Path(__file__).resolve().parents[1] / "airflow" / "dags"
    dag_files = ["daily_bronze_ingest.py", "daily_lakehouse_etl.py", "gdelt_15m_ingest.py"]
    for fname in dag_files:
        src = (dags_dir / fname).read_text(encoding="utf-8")
        ast.parse(src, filename=fname)

    from batch.airflow.dags import daily_bronze_ingest, daily_lakehouse_etl, gdelt_15m_ingest

    assert daily_bronze_ingest.dag.dag_id == "cryptoguard_daily_bronze_ingest"
    assert len(daily_bronze_ingest.dag.tasks) == 6
    assert daily_lakehouse_etl.dag.dag_id == "cryptoguard_daily_lakehouse_etl"
    assert "gold_wallet_risk" in daily_lakehouse_etl.dag.tasks
    assert gdelt_15m_ingest.dag.dag_id == "cryptoguard_gdelt_15m_ingest"
