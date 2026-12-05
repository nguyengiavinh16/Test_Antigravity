"""
FILE: serving/tests/test_api.py
THUỘC PHẦN: Người 5 – Kiểm thử FastAPI Serving & Dashboard (O1–O7)

NÓ LÀM GÌ:
    Kiểm tra toàn bộ endpoint REST và trang `/ui` bằng FastAPI `TestClient` kết hợp
    repository giả lập trên RAM (không cần MongoDB, Redis hay Kafka đang chạy).
"""

from __future__ import annotations

from fastapi.testclient import TestClient

from serving.api.deps import get_repo
from serving.api.main import create_app


class _FakeRepo:
    def __init__(self) -> None:
        self.case_status = "open"

    def check_health(self):
        return {
            "mongo": {"ok": True, "detail": "fake"},
            "redis": {"ok": True, "detail": "fake"},
            "current_model": "models:/pump_detector/1",
        }

    def list_alerts(self, symbol=None, alert_type=None, since=None, min_risk=None, limit=50):
        items = [
            {
                "alert_id": "a-1",
                "case_id": "binance:PEPE-USDT:2026-11-16T07:01",
                "alert_type": "PUMP_SUSPECTED",
                "exchange": "binance",
                "symbol": "PEPE-USDT",
                "risk_score": 0.93,
                "severity": "high",
                "reasons": [{"code": "VOLUME_Z", "value": 14.2, "threshold": 5.0, "text": "Volume spike"}],
                "features": {"volume_z": 14.2, "price_change_pct": 64.0},
                "window_start": "2026-11-16T07:00:00Z",
                "window_end": "2026-11-16T07:01:00Z",
                "detected_at": "2026-11-16T07:01:05Z",
                "event_to_alert_ms": 5000,
                "detector_version": "hybrid-1.0",
                "model_version": "models:/pump_detector/1",
                "source_mode": "replay",
                "schema_version": 1,
            }
        ]
        if symbol:
            items = [x for x in items if symbol.upper() in x["symbol"].upper()]
        return items[:limit]

    def get_alert(self, alert_id):
        return self.list_alerts()[0] if alert_id == "a-1" else None

    def list_cases(self, status=None, limit=50):
        c = {
            "case_id": "binance:PEPE-USDT:2026-11-16T07:01",
            "exchange": "binance",
            "symbol": "PEPE-USDT",
            "status": self.case_status,
            "alert_ids": ["a-1"],
            "first_alert_at": "2026-11-16T07:01:05Z",
            "last_alert_at": "2026-11-16T07:01:05Z",
            "max_risk": 0.93,
            "types": ["PUMP_SUSPECTED"],
        }
        if status and c["status"] != status:
            return []
        return [c]

    def get_case_detail(self, case_id, padding_minutes=15):
        if case_id != "binance:PEPE-USDT:2026-11-16T07:01":
            return None
        return {
            "case": self.list_cases()[0],
            "alerts": self.list_alerts(),
            "features": [
                {
                    "exchange": "binance",
                    "symbol": "PEPE-USDT",
                    "window_start": "2026-11-16T07:00:00Z",
                    "volume_usd": 250000.0,
                    "volume_z": 14.2,
                    "close": 0.000025,
                }
            ],
        }

    def update_case_status(self, case_id, status):
        if case_id != "binance:PEPE-USDT:2026-11-16T07:01":
            return None
        self.case_status = status
        return self.list_cases()[0]

    def get_wallet_risk(self, address_lower):
        return {
            "address": address_lower,
            "score": 0.88,
            "status": "scored",
            "severity": "high",
            "hops": 1,
            "nearest_bad": "0x" + "b" * 40,
            "path": ["0x" + "b" * 40, address_lower],
            "sources": ["ofac"],
            "updated_at": "2026-11-16T07:00:00Z",
        }

    def get_wallet_subgraph(self, address_lower, max_hops=2):
        return {
            "center": address_lower,
            "nodes": [
                {"address": "0x" + "b" * 40, "risk_score": 1.0, "role": "bad_seed", "hop_from_center": 1, "is_exchange": False, "hops_to_bad": 0},
                {"address": address_lower, "risk_score": 0.88, "role": "target", "hop_from_center": 0, "is_exchange": False, "hops_to_bad": 1},
            ],
            "edges": [{"src": "0x" + "b" * 40, "dst": address_lower, "total_usd": 50000.0, "tx_count": 2}],
            "related_wallets": ["0x" + "b" * 40],
        }

    def get_symbol_features(self, symbol, exchange=None, limit=60):
        return {"symbol": symbol, "exchange": exchange, "latest": None, "count": 0, "items": []}

    def get_market_overview(self, limit=20):
        return {
            "active_pairs": 1,
            "top_anomalies": [{"exchange": "binance", "symbol": "PEPE-USDT", "volume_z": 14.2, "volume_usd": 250000.0}],
            "heatmap": [{"symbol": "PEPE-USDT", "exchange": "binance", "hour": "07:00", "volume_z": 14.2, "volume_usd": 250000.0}],
        }

    def get_cross_venue_comparison(self, limit=20):
        return [{"base": "PEPE", "total_volume_usd": 300000.0, "price_change_spread_pct": 38.0, "venues": []}]

    def get_latest_evaluation_report(self):
        return {
            "evaluated_at": "2026-12-05T00:00:00Z",
            "mode": "demo",
            "total_days": 1.0,
            "total_pumps": 10,
            "detectors": [{"name": "Hybrid (Rule + XGBoost)", "recall": 0.95, "precision": 0.90, "f1": 0.92}],
        }

    def list_dq_reports(self, source=None, date=None, limit=100):
        return [{"source": "binance", "date": "2026-11-16", "records": 10000, "dup_pct": 0.1, "schema_error_pct": 0.0, "gaps": 0, "p95_lag_ms": 120.0, "dlq_count": 0}]


def test_all_api_endpoints_and_ui():
    app = create_app(start_background_ws=False)
    fake = _FakeRepo()
    app.dependency_overrides[get_repo] = lambda: fake
    client = TestClient(app)

    assert client.get("/health").json()["status"] == "ok"
    assert client.get("/alerts?symbol=PEPE").json()["count"] == 1
    assert client.get("/alerts/a-1").json()["symbol"] == "PEPE-USDT"
    assert client.get("/cases").json()["count"] == 1

    cid = "binance:PEPE-USDT:2026-11-16T07:01"
    assert client.get(f"/cases/{cid}").json()["case"]["symbol"] == "PEPE-USDT"
    assert client.patch(f"/cases/{cid}", json={"status": "closed"}).json()["status"] == "closed"

    addr = "0x" + "a" * 40
    assert client.get(f"/wallets/{addr}/risk").json()["score"] == 0.88
    assert len(client.get(f"/wallets/{addr}/subgraph").json()["nodes"]) == 2
    assert client.get("/wallets/bad-addr/risk").status_code == 422

    assert client.get("/market/overview").json()["active_pairs"] == 1
    assert client.get("/market/cross-venue").json()["count"] == 1
    assert client.get("/evaluation/report").json()["total_pumps"] == 10
    assert client.get("/dq/reports").json()["count"] == 1

    ui_resp = client.get("/ui")
    assert ui_resp.status_code == 200
    assert "CryptoGuard" in ui_resp.text


def test_mongo_repo_symbol_regex_query():
    from serving.api.deps import MongoRedisRepository

    captured = {}

    class _FakeCursor:
        def sort(self, *_a, **_kw):
            return self

        def limit(self, *_a, **_kw):
            return self

        def __iter__(self):
            return iter([])

    class _FakeCollection:
        def find(self, query):
            captured["query"] = query
            return _FakeCursor()

    class _FakeDb(dict):
        def __getitem__(self, name):
            return _FakeCollection()

    repo = MongoRedisRepository()
    repo._db = lambda: _FakeDb()  # type: ignore[method-assign]
    repo.list_alerts(symbol="PEPE")
    assert captured["query"]["symbol"] == {"$regex": "PEPE", "$options": "i"}
