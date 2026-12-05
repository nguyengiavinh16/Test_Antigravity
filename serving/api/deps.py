"""
FILE: serving/api/deps.py
THUỘC PHẦN: Người 5 – ML, Serving & Evaluation (mảng FastAPI REST + WebSocket)

NÓ LÀM GÌ:
    Quản lý kết nối "khởi tạo lười" (lazy initialization) tới MongoDB và Redis,
    đồng thời gói mọi thao tác đọc dữ liệu vào một lớp `MongoRedisRepository`.

    Ví dụ đời thường: thay vì bắt nhân viên quầy lễ tân (API) phải tự mở két sắt
    ngay từ giây đầu tiên đi làm (nếu két kẹt là ngất xỉu luôn), file này chỉ mở
    két khi có khách hỏi tới, và nếu két tạm kẹt thì lịch sự báo "Hệ thống lưu trữ
    đang bảo trì (503)" chứ không làm sập cả quầy lễ tân.

VÌ SAO CẦN:
    1. Tránh crash lúc khởi động khi MongoDB/Redis trên Kubernetes khởi động chậm hơn API.
    2. Tách bạch hoàn toàn logic truy vấn để bộ kiểm thử `serving/tests/` có thể
       cắm một kho dữ liệu giả trên RAM (`InMemoryRepository`) qua cơ chế
       `app.dependency_overrides[get_repo]` mà không cần cài MongoDB hay Redis.

ĐẦU VÀO / ĐẦU RA:
    - Đầu vào : cấu hình `MONGO_URI`, `MONGO_DB`, `REDIS_URL` từ `common.config.settings`.
    - Đầu ra  : đối tượng repository cung cấp các hàm đọc alerts, cases, wallets,
                features, dq_reports và kiểm tra sức khỏe (health).

CÁCH CHẠY:
    Được FastAPI tiêm tự động qua `Depends(get_repo)` trong các router.

THUẬT NGỮ:
    - Lazy init (khởi tạo lười): chỉ tạo kết nối mạng ở lần gọi đầu tiên, giúp
      import file khi chạy pytest cực nhanh và không chạm mạng thật.
    - Dependency Injection (`Depends`): cơ chế "cắm phích" của FastAPI cho phép
      đổi kho thật sang kho giả chỉ bằng một dòng lệnh trong test.
    - Index (chỉ mục): các truy vấn trong file này bám đúng các trường đã đánh
      index (`alert_id`, `case_id`, `symbol + detected_at`, `source + date`).
"""

from __future__ import annotations

import json
import logging
import re
from datetime import datetime, timedelta, timezone
from typing import Any

from fastapi import HTTPException
from pymongo import ASCENDING, DESCENDING, MongoClient
from pymongo.errors import PyMongoError
import redis
from redis.exceptions import RedisError

from common.config import settings
from common.schemas import severity_of
from common.timeutils import ms_to_iso, parse_iso_to_ms, to_epoch_ms

log = logging.getLogger(__name__)


def _strip_mongo_id(doc: dict[str, Any] | None) -> dict[str, Any] | None:
    """Loại bỏ `_id` và đổi `datetime` sang chuỗi ISO để Pydantic/JSON đọc an toàn."""
    if doc is None:
        return None
    clean: dict[str, Any] = {}
    for k, v in doc.items():
        if k in ("_id", "created_at"):
            continue
        if isinstance(v, datetime):
            clean[k] = v.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"
        else:
            clean[k] = v
    return clean


def normalize_since_iso(since: str | None) -> str | None:
    """Chấp nhận cả chuỗi ISO-8601 lẫn con số epoch (giây/ms/µs) cho tham số `since`."""
    if since is None or not str(since).strip():
        return None
    raw = str(since).strip()
    # Nếu toàn chữ số thì coi là epoch timestamp.
    if raw.lstrip("-").replace(".", "", 1).isdigit():
        return ms_to_iso(to_epoch_ms(raw))
    try:
        return ms_to_iso(parse_iso_to_ms(raw))
    except Exception as exc:
        raise HTTPException(
            status_code=422,
            detail=f"Tham số `since` không đúng định dạng thời gian ISO-8601 hoặc epoch: {raw}",
        ) from exc


def parse_json_list(raw: Any) -> list[str]:
    """Giải mã danh sách chuỗi lưu trong Redis hash (có thể là JSON list hoặc chuỗi phẩy)."""
    if raw is None:
        return []
    if isinstance(raw, list):
        return [str(x) for x in raw]
    text = str(raw).strip()
    if not text:
        return []
    if text.startswith("["):
        try:
            parsed = json.loads(text)
            if isinstance(parsed, list):
                return [str(x) for x in parsed]
        except json.JSONDecodeError:
            pass
    return [part.strip() for part in text.split(",") if part.strip()]


class MongoRedisRepository:
    """Kho dữ liệu thật kết nối tới MongoDB và Redis với xử lý lỗi êm ái."""

    def __init__(
        self,
        mongo_uri: str | None = None,
        mongo_db: str | None = None,
        redis_url: str | None = None,
    ) -> None:
        self._mongo_uri = mongo_uri or settings.mongo_uri
        self._mongo_db_name = mongo_db or settings.mongo_db
        self._redis_url = redis_url or settings.redis_url
        self._mongo_client: MongoClient | None = None
        self._redis_client: redis.Redis | None = None

    def _db(self):
        if self._mongo_client is None:
            # Timeout ngắn (2.5 giây) để nếu Mongo chết thì API trả 503 nhanh chứ không treo 30s.
            self._mongo_client = MongoClient(
                self._mongo_uri,
                serverSelectionTimeoutMS=2500,
                connectTimeoutMS=2500,
                socketTimeoutMS=4000,
            )
        return self._mongo_client[self._mongo_db_name]

    def _redis(self) -> redis.Redis:
        if self._redis_client is None:
            self._redis_client = redis.Redis.from_url(
                self._redis_url,
                decode_responses=True,
                socket_connect_timeout=2.0,
                socket_timeout=2.5,
            )
        return self._redis_client

    # ------------------------------------------------------------------ #
    # Kiểm tra sức khỏe (KHÔNG BAO GIỜ tung ngoại lệ làm sập /health)
    # ------------------------------------------------------------------ #
    def check_health(self) -> dict[str, Any]:
        mongo_ok, mongo_detail = False, "chưa kết nối"
        redis_ok, redis_detail = False, "chưa kết nối"
        current_model: str | None = None

        try:
            self._db().command("ping")
            mongo_ok, mongo_detail = True, "connected"
        except Exception as exc:
            mongo_detail = str(exc)

        try:
            r = self._redis()
            r.ping()
            redis_ok, redis_detail = True, "connected"
            current_model = r.get("model:pump:current")
        except Exception as exc:
            redis_detail = str(exc)

        return {
            "mongo": {"ok": mongo_ok, "detail": mongo_detail},
            "redis": {"ok": redis_ok, "detail": redis_detail},
            "current_model": current_model,
        }

    # ------------------------------------------------------------------ #
    # Alerts
    # ------------------------------------------------------------------ #
    def list_alerts(
        self,
        symbol: str | None = None,
        alert_type: str | None = None,
        since: str | None = None,
        min_risk: float | None = None,
        limit: int = 50,
    ) -> list[dict[str, Any]]:
        query: dict[str, Any] = {}
        if symbol:
            clean_sym = symbol.strip().upper()
            query["symbol"] = {"$regex": re.escape(clean_sym), "$options": "i"}
        if alert_type:
            query["alert_type"] = alert_type.strip().upper()
        since_iso = normalize_since_iso(since)
        if since_iso:
            query["detected_at"] = {"$gte": since_iso}
        if min_risk is not None:
            query["risk_score"] = {"$gte": float(min_risk)}

        try:
            cursor = (
                self._db()["alerts"]
                .find(query)
                .sort("detected_at", DESCENDING)
                .limit(int(limit))
            )
            return [_strip_mongo_id(doc) for doc in cursor if doc is not None]  # type: ignore[misc]
        except PyMongoError as exc:
            log.warning("Lỗi truy vấn MongoDB (list_alerts): %s", exc)
            raise HTTPException(status_code=503, detail=f"MongoDB tạm thời không phản hồi: {exc}") from exc

    def get_alert(self, alert_id: str) -> dict[str, Any] | None:
        try:
            doc = self._db()["alerts"].find_one({"alert_id": alert_id})
            return _strip_mongo_id(doc)
        except PyMongoError as exc:
            log.warning("Lỗi truy vấn MongoDB (get_alert): %s", exc)
            raise HTTPException(status_code=503, detail=f"MongoDB tạm thời không phản hồi: {exc}") from exc

    # ------------------------------------------------------------------ #
    # Cases
    # ------------------------------------------------------------------ #
    def list_cases(self, status: str | None = None, limit: int = 50) -> list[dict[str, Any]]:
        query: dict[str, Any] = {}
        if status:
            query["status"] = status.strip().lower()
        try:
            cursor = (
                self._db()["cases"]
                .find(query)
                .sort("last_alert_at", DESCENDING)
                .limit(int(limit))
            )
            return [_strip_mongo_id(doc) for doc in cursor if doc is not None]  # type: ignore[misc]
        except PyMongoError as exc:
            log.warning("Lỗi truy vấn MongoDB (list_cases): %s", exc)
            raise HTTPException(status_code=503, detail=f"MongoDB tạm thời không phản hồi: {exc}") from exc

    def get_case_detail(
        self,
        case_id: str,
        padding_minutes: int = 15,
    ) -> dict[str, Any] | None:
        try:
            db = self._db()
            case_doc = _strip_mongo_id(db["cases"].find_one({"case_id": case_id}))
            if case_doc is None:
                return None

            alerts = [
                _strip_mongo_id(a)
                for a in db["alerts"]
                .find({"case_id": case_id})
                .sort("detected_at", ASCENDING)
                if a is not None
            ]

            # Lấy cửa sổ feature từ 15 phút TRƯỚC alert đầu tới 15 phút SAU alert cuối
            # để vẽ biểu đồ diễn biến giá & khối lượng quanh vụ việc.
            features: list[dict[str, Any]] = []
            try:
                start_ms = parse_iso_to_ms(case_doc["first_alert_at"]) - padding_minutes * 60_000
                end_ms = parse_iso_to_ms(case_doc["last_alert_at"]) + padding_minutes * 60_000
                feat_cursor = (
                    db["features_recent"]
                    .find(
                        {
                            "exchange": case_doc["exchange"],
                            "symbol": case_doc["symbol"],
                            "window_start": {
                                "$gte": ms_to_iso(start_ms),
                                "$lte": ms_to_iso(end_ms),
                            },
                        }
                    )
                    .sort("window_start", ASCENDING)
                    .limit(240)
                )
                features = [_strip_mongo_id(f) for f in feat_cursor if f is not None]  # type: ignore[misc]
            except Exception:
                features = []

            # Dự phòng: nếu collection `features_recent` chưa có bản ghi thì rút các
            # snapshot `features` đính kèm bên trong từng alert của case ra để vẽ.
            if not features:
                seen_starts: set[str] = set()
                for a in alerts:
                    if not a:
                        continue
                    f_snap = a.get("features")
                    if isinstance(f_snap, dict) and f_snap:
                        ws = str(f_snap.get("window_start") or a.get("window_start") or a["detected_at"])
                        if ws in seen_starts:
                            continue
                        seen_starts.add(ws)
                        features.append(
                            {
                                "exchange": a["exchange"],
                                "symbol": a["symbol"],
                                "window_start": ws,
                                "window_end": f_snap.get("window_end") or a.get("window_end"),
                                **f_snap,
                            }
                        )

            return {"case": case_doc, "alerts": alerts, "features": features}
        except PyMongoError as exc:
            log.warning("Lỗi truy vấn MongoDB (get_case_detail): %s", exc)
            raise HTTPException(status_code=503, detail=f"MongoDB tạm thời không phản hồi: {exc}") from exc

    def update_case_status(self, case_id: str, status: str) -> dict[str, Any] | None:
        clean_status = status.strip().lower()
        try:
            db = self._db()
            res = db["cases"].update_one({"case_id": case_id}, {"$set": {"status": clean_status}})
            if res.matched_count == 0:
                return None
            return _strip_mongo_id(db["cases"].find_one({"case_id": case_id}))
        except PyMongoError as exc:
            log.warning("Lỗi cập nhật MongoDB (update_case_status): %s", exc)
            raise HTTPException(status_code=503, detail=f"MongoDB tạm thời không phản hồi: {exc}") from exc

    # ------------------------------------------------------------------ #
    # Wallet Risk (Redis `wallet_risk:{address}`)
    # ------------------------------------------------------------------ #
    def get_wallet_risk(self, address_lower: str) -> dict[str, Any]:
        key = f"wallet_risk:{address_lower}"
        try:
            raw = self._redis().hgetall(key)
        except RedisError as exc:
            log.warning("Lỗi truy vấn Redis (get_wallet_risk): %s", exc)
            raise HTTPException(status_code=503, detail=f"Redis tạm thời không phản hồi: {exc}") from exc

        if not raw:
            return {
                "address": address_lower,
                "score": 0.0,
                "status": "unknown",
                "severity": "low",
                "hops": None,
                "nearest_bad": None,
                "path": [],
                "sources": [],
                "updated_at": None,
            }

        score = max(0.0, min(1.0, float(raw.get("score", 0.0))))
        hops_raw = raw.get("hops")
        hops = int(float(hops_raw)) if hops_raw not in (None, "", "None", "null") else None
        nearest_bad = raw.get("nearest_bad") or None
        if nearest_bad:
            nearest_bad = str(nearest_bad).lower()
        path = [addr.lower() for addr in parse_json_list(raw.get("path"))]
        sources = parse_json_list(raw.get("sources"))

        return {
            "address": address_lower,
            "score": round(score, 4),
            "status": "scored",
            "severity": severity_of(score),
            "hops": hops,
            "nearest_bad": nearest_bad,
            "path": path,
            "sources": sources,
            "updated_at": raw.get("updated_at") or None,
        }

    # ------------------------------------------------------------------ #
    # Wallet Subgraph (Output O4: `wallet_neighbors:{address}` hoặc fallback path)
    # ------------------------------------------------------------------ #
    def get_wallet_subgraph(self, address_lower: str, max_hops: int = 2) -> dict[str, Any]:
        n_key = f"wallet_neighbors:{address_lower}"
        try:
            raw_json = self._redis().get(n_key)
            if raw_json:
                data = json.loads(raw_json)
                if isinstance(data, dict) and "nodes" in data and "edges" in data:
                    return data
        except RedisError as exc:
            log.warning("Lỗi truy vấn Redis (get_wallet_subgraph): %s", exc)
            raise HTTPException(status_code=503, detail=f"Redis tạm thời không phản hồi: {exc}") from exc
        except Exception:
            pass

        # Fallback từ `wallet_risk:{address}`: dựng subgraph từ đường đi ngắn nhất tới ví bẩn.
        risk_info = self.get_wallet_risk(address_lower)
        path = list(risk_info.get("path") or [])
        if not path:
            if risk_info.get("nearest_bad") and risk_info["nearest_bad"] != address_lower:
                path = [risk_info["nearest_bad"], address_lower]
            else:
                path = [address_lower]

        nodes: list[dict[str, Any]] = []
        edges: list[dict[str, Any]] = []
        for idx, addr in enumerate(path):
            is_origin = idx == 0 and risk_info.get("status") == "scored"
            role = "target" if addr == address_lower else ("bad_seed" if is_origin else "risky_hop")
            nodes.append(
                {
                    "address": addr,
                    "risk_score": 1.0 if is_origin else (risk_info["score"] if addr == address_lower else round(risk_info["score"] * 0.85, 4)),
                    "role": role,
                    "hop_from_center": abs(len(path) - 1 - idx),
                    "is_exchange": False,
                    "hops_to_bad": idx if risk_info.get("status") == "scored" else None,
                }
            )
            if idx > 0:
                edges.append(
                    {
                        "src": path[idx - 1],
                        "dst": addr,
                        "total_usd": 10000.0,
                        "tx_count": 1,
                    }
                )
        return {
            "center": address_lower,
            "nodes": nodes,
            "edges": edges,
            "related_wallets": [n["address"] for n in nodes if n["address"] != address_lower],
        }

    # ------------------------------------------------------------------ #
    # Market Overview & Cross-Venue Comparison (Output O5)
    # ------------------------------------------------------------------ #
    def _collect_recent_features(self, limit: int = 300) -> list[dict[str, Any]]:
        items: list[dict[str, Any]] = []
        try:
            cursor = (
                self._db()["features_recent"]
                .find({"window_size_s": 60})
                .sort("window_start", DESCENDING)
                .limit(int(limit))
            )
            items = [_strip_mongo_id(doc) for doc in cursor if doc is not None]  # type: ignore[misc]
        except Exception as exc:
            log.debug("Không đọc được features_recent từ MongoDB: %s", exc)

        if not items:
            try:
                r = self._redis()
                for key in r.keys("features:last:*"):
                    raw = r.get(key)
                    if raw:
                        items.append(json.loads(raw))
            except Exception as exc:
                log.debug("Không đọc được features:last từ Redis: %s", exc)
        return items

    def get_market_overview(self, limit: int = 20) -> dict[str, Any]:
        items = self._collect_recent_features(limit=500)
        latest_by_pair: dict[tuple[str, str], dict[str, Any]] = {}
        heatmap: list[dict[str, Any]] = []

        for doc in items:
            ex = str(doc.get("exchange") or "").lower()
            sym = str(doc.get("symbol") or "").upper()
            if not ex or not sym:
                continue
            key = (ex, sym)
            prev = latest_by_pair.get(key)
            if prev is None or str(doc.get("window_start", "")) > str(prev.get("window_start", "")):
                latest_by_pair[key] = doc

            ws = str(doc.get("window_start") or "")
            hour_label = ws[11:13] + ":00" if len(ws) >= 13 else "00:00"
            heatmap.append(
                {
                    "symbol": sym,
                    "exchange": ex,
                    "hour": hour_label,
                    "volume_z": round(float(doc.get("volume_z") or 0.0), 2),
                    "volume_usd": round(float(doc.get("volume_usd") or 0.0), 2),
                }
            )

        top_anomalies = sorted(
            latest_by_pair.values(),
            key=lambda d: abs(float(d.get("volume_z") or 0.0)),
            reverse=True,
        )[:limit]

        return {
            "active_pairs": len(latest_by_pair),
            "top_anomalies": top_anomalies,
            "heatmap": heatmap[:120],
        }

    def get_cross_venue_comparison(self, limit: int = 20) -> list[dict[str, Any]]:
        items = self._collect_recent_features(limit=400)
        latest_by_pair: dict[tuple[str, str], dict[str, Any]] = {}
        for doc in items:
            ex = str(doc.get("exchange") or "").lower()
            sym = str(doc.get("symbol") or "").upper()
            if not ex or not sym:
                continue
            key = (ex, sym)
            prev = latest_by_pair.get(key)
            if prev is None or str(doc.get("window_start", "")) > str(prev.get("window_start", "")):
                latest_by_pair[key] = doc

        by_base: dict[str, list[dict[str, Any]]] = {}
        for doc in latest_by_pair.values():
            sym = str(doc.get("symbol") or "").upper()
            base = str(doc.get("base") or sym.split("-", 1)[0]).upper()
            by_base.setdefault(base, []).append(doc)

        rows: list[dict[str, Any]] = []
        for base, docs in sorted(by_base.items()):
            tot_vol = sum(float(d.get("volume_usd") or 0.0) for d in docs)
            venues = []
            chgs = []
            for d in sorted(docs, key=lambda x: str(x.get("exchange", ""))):
                v_usd = float(d.get("volume_usd") or 0.0)
                chg = float(d.get("price_change_pct") or 0.0)
                chgs.append(chg)
                venues.append(
                    {
                        "exchange": str(d.get("exchange") or ""),
                        "symbol": str(d.get("symbol") or ""),
                        "volume_usd": round(v_usd, 2),
                        "volume_share": round(v_usd / tot_vol, 4) if tot_vol > 0 else 0.0,
                        "price_change_pct": round(chg, 3),
                        "volume_z": round(float(d.get("volume_z") or 0.0), 2),
                    }
                )
            spread = round(max(chgs) - min(chgs), 3) if len(chgs) >= 2 else 0.0
            rows.append(
                {
                    "base": base,
                    "total_volume_usd": round(tot_vol, 2),
                    "price_change_spread_pct": spread,
                    "venues": venues,
                }
            )

        rows.sort(key=lambda r: (r["price_change_spread_pct"], r["total_volume_usd"]), reverse=True)
        return rows[:limit]

    # ------------------------------------------------------------------ #
    # Model Evaluation Report (Output O6)
    # ------------------------------------------------------------------ #
    def get_latest_evaluation_report(self) -> dict[str, Any]:
        try:
            doc = self._db()["eval_reports"].find_one({}, sort=[("evaluated_at", DESCENDING)])
            clean = _strip_mongo_id(doc)
            if clean:
                return clean
        except Exception as exc:
            log.debug("Không đọc được eval_reports từ MongoDB (thử file local): %s", exc)

        from pathlib import Path

        local_report = Path(__file__).resolve().parents[2] / "reports" / "evaluation_report.json"
        if local_report.exists():
            try:
                return json.loads(local_report.read_text(encoding="utf-8"))
            except Exception:
                pass

        return {
            "evaluated_at": "",
            "mode": "unavailable",
            "total_days": 0.0,
            "total_pumps": 0,
            "detectors": [],
        }

    # ------------------------------------------------------------------ #
    # Symbol Features (Redis `features:last:{exchange}:{symbol}` + Mongo `features_recent`)
    # ------------------------------------------------------------------ #
    def get_symbol_features(
        self,
        symbol: str,
        exchange: str | None = None,
        limit: int = 60,
    ) -> dict[str, Any]:
        sym = symbol.strip().upper()
        ex = exchange.strip().lower() if exchange else None

        latest: dict[str, Any] | None = None
        try:
            r = self._redis()
            target_exchanges = [ex] if ex else ["binance", "coinbase", "kraken", "okx"]
            for candidate_ex in target_exchanges:
                raw_json = r.get(f"features:last:{candidate_ex}:{sym}")
                if raw_json:
                    latest = json.loads(raw_json)
                    break
        except Exception as exc:
            log.debug("Không lấy được features:last từ Redis (chuyển sang Mongo): %s", exc)

        items: list[dict[str, Any]] = []
        try:
            query: dict[str, Any] = {"symbol": sym}
            if ex:
                query["exchange"] = ex
            cursor = (
                self._db()["features_recent"]
                .find(query)
                .sort("window_start", DESCENDING)
                .limit(int(limit))
            )
            items = [_strip_mongo_id(doc) for doc in cursor if doc is not None]  # type: ignore[misc]
            items.reverse()  # Sắp xếp tăng dần theo thời gian để UI vẽ biểu đồ từ trái sang phải.
        except PyMongoError as exc:
            if latest is None:
                raise HTTPException(
                    status_code=503,
                    detail=f"Không đọc được chỉ số coin từ cả Redis lẫn MongoDB: {exc}",
                ) from exc

        if latest is None and items:
            latest = items[-1]
        elif latest is not None and not items:
            items = [latest]

        return {
            "symbol": sym,
            "exchange": ex,
            "latest": latest,
            "count": len(items),
            "items": items,
        }

    # ------------------------------------------------------------------ #
    # Data Quality Reports (Mongo `dq_reports`)
    # ------------------------------------------------------------------ #
    def list_dq_reports(
        self,
        source: str | None = None,
        date: str | None = None,
        limit: int = 100,
    ) -> list[dict[str, Any]]:
        query: dict[str, Any] = {}
        if source:
            query["source"] = source.strip().lower()
        if date:
            query["date"] = date.strip()
        try:
            cursor = (
                self._db()["dq_reports"]
                .find(query)
                .sort([("date", DESCENDING), ("source", ASCENDING)])
                .limit(int(limit))
            )
            return [_strip_mongo_id(doc) for doc in cursor if doc is not None]  # type: ignore[misc]
        except PyMongoError as exc:
            log.warning("Lỗi truy vấn MongoDB (list_dq_reports): %s", exc)
            raise HTTPException(status_code=503, detail=f"MongoDB tạm thời không phản hồi: {exc}") from exc

    def close(self) -> None:
        if self._mongo_client is not None:
            self._mongo_client.close()
            self._mongo_client = None
        if self._redis_client is not None:
            self._redis_client.close()
            self._redis_client = None


_default_repo: MongoRedisRepository | None = None


def get_repo() -> MongoRedisRepository:
    """Hàm phụ thuộc (dependency) cho FastAPI; tạo singleton lười khi được gọi."""
    global _default_repo
    if _default_repo is None:
        _default_repo = MongoRedisRepository()
    return _default_repo
