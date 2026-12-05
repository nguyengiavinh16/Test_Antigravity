# CryptoGuard — Hệ thống Big Data Giám sát Thao túng Thị trường & Rửa tiền Crypto

**CryptoGuard** phát hiện hành vi thao túng thị trường tiền mã hóa (**Pump-and-Dump**, **Wash Trading**, **Cross-Venue Divergence**, **Spoofing**) trên các sàn tập trung (CEX) và kết nối với dòng tiền rửa tiền trên blockchain **Ethereum (AML/KYT)** theo kiến trúc **Lambda / Lakehouse + Real-time Feedback Loop**.

---

## 1. Kiến trúc tổng thể

```
[Binance / Coinbase / Kraken / OKX WS + ETH RPC]
        │
        ▼ (ingest/collectors)
[Kafka: raw.trades.*, raw.depth.binance, raw.eth.transfers]
        │
        ├──► [Flink / Local Normalizer] ──► [canonical.trades] ──► [Flink / Local Detector] ──► [alerts] ──► [MongoDB + FastAPI + Dashboard /ui]
        │                                          ▲                         ▲                                      ▲
        │                                          │ (replay)                │ (Redis: wallet_risk,                 │
        ▼ (Kafka Connect S3 / bronze_sink)         │                         │  inflow:risky, baseline,             │
[MinIO Bronze] ◄── [Airflow DAGs: Binance Vision, AWS ETH, OFAC, Darklist, P&D, GDELT]                            │
        │                                                                                                           │
        ▼ (Spark + Iceberg)                                                                                         │
[Silver Tables] ──► [Gold Features, Wallet Edges, Taint Graph, Pump Cases, DQ Daily] ──► [MLflow (IF / XGBoost)] ─┘
```

### Ý tưởng cốt lõi (On-chain + Off-chain)
1. **Batch Graph (`batch/graph/taint.py`, `gold_wallet_risk.py`):** Lan truyền vết bẩn (taint) đa bước theo tỷ trọng USD từ danh sách trừng phạt OFAC & MEW Darklist, dừng tại ví sàn, kết hợp PageRank, tuổi ví (`wallet_age_hours`) và tốc độ luân chuyển (`forwarding_velocity`).
2. **Cầu nối thời gian thực (`streaming/eth_inflow_tracker.py`):** Theo dõi `canonical.eth.transfers`, khi ví rủi ro nạp tiền vào ví sàn thì ghi ngay vào Redis `inflow:risky:{exchange}` (và tự gỡ bỏ nếu chain reorg).
3. **Real-time Detector (`streaming/detector/`):** Phát hiện pump/dump/wash/cross-venue trong vài giây, tự động cộng bằng chứng `FUNDING_FROM_RISKY_WALLETS`, kiểm tra tin tức GDELT (`NO_NEWS`) và chấm điểm kết hợp MLflow (`Hybrid`).

---

## 2. Cấu trúc thư mục

- `common/`: Cấu hình (`config.py`), danh sách 13 Kafka topic (`topics.py`), schema chuẩn (`schemas.py`, `avro/`), ánh xạ cặp giao dịch (`symbols.py`), tiện ích thời gian & Prometheus metrics.
- `config/pairs.yaml`: Danh sách 20 cặp giao dịch (large/mid/small) trên Binance, Coinbase, Kraken, OKX.
- `ingest/`: 6 collectors (`binance`, `binance_depth`, `coinbase`, `kraken`, `okx`, `eth`), Kafka Connect S3 sink (`bronze_sink.py`, `s3_sink.json`), công cụ replay & sinh dữ liệu pump (`ingest/replay/`).
- `streaming/`: Normalizer (`adapters.py`, `dedup.py`, `gaps.py`, `local_runner.py`, `flink_job.py`), Detector (`windows.py`, `baseline.py`, `rules.py`, `spoofing.py`, `cases.py`, `enrich.py`, `engine.py`, `local_runner.py`, `flink_job.py`), và `eth_inflow_tracker.py`.
- `batch/`: Bronze ingesters (`batch/ingest/`), Spark Reference/Silver/Gold jobs (`batch/spark/jobs/`), thuật toán graph (`batch/graph/taint.py`), và 3 Airflow DAGs (`batch/airflow/dags/`).
- `ml/`: Dữ liệu giả lập (`synthetic.py`), train Isolation Forest & XGBoost, giải thích dự đoán (`explain.py`), MLflow registry (`registry.py`), và khung đánh giá O6 (`ml/evaluation/evaluate_alerts.py`).
- `serving/`: Mongo/Redis sinks (`serving/sinks/`), FastAPI REST + WebSocket (`serving/api/`), và Dashboard web `/ui` (`serving/dashboard/`).
- `infra/`: Docker Compose, Dockerfiles, manifests Kubernetes k3s (`infra/k8s/`), cấu hình Trino Iceberg (`infra/trino/`), Prometheus/Grafana O7 & O8 (`infra/monitoring/`).
- `scripts/`: Tạo Kafka topics (`create_topics.py`), kiểm tra Avro schemas (`register_schemas.py`), kiểm tra kết nối (`check_connectivity.py`).

---

## 3. Chạy kiểm thử & Demo offline nhanh (không cần Docker)

```powershell
# 1. Chạy toàn bộ unit & integration tests (19 tests)
.\.venv\Scripts\pytest.exe -v

# 2. Huấn luyện Isolation Forest & XGBoost (offline)
.\.venv\Scripts\python.exe -m ml.train_isolation_forest --synthetic --no-mlflow
.\.venv\Scripts\python.exe -m ml.train_xgboost --synthetic --no-mlflow

# 3. Sinh báo cáo đánh giá mô hình Output O6 (reports/evaluation_report.*)
.\.venv\Scripts\python.exe -m ml.evaluation.evaluate_alerts --demo

# 4. Kiểm chứng thuật toán đồ thị dòng tiền trên benchmark AML/Elliptic (reports/elliptic_validation.*)
.\.venv\Scripts\python.exe -m batch.spark.jobs.elliptic_validate --demo

# 5. Kiểm tra tính hợp lệ các Avro schemas
.\.venv\Scripts\python.exe -m scripts.register_schemas --dry-run
```

---

## 4. Chạy cụm Docker Compose (trên máy cá nhân)

```powershell
Copy-Item .env.example .env
# Bật hạ tầng lõi (Kafka, MinIO, Postgres, MongoDB, Redis)
docker compose up -d
# Bật thêm ứng dụng, giám sát, MLflow (hoặc thêm --profile flink / spark / airflow / trino)
docker compose --profile apps --profile monitoring up -d --build
```

### Bảng cổng dịch vụ
| Dịch vụ | Cổng | Đường dẫn |
|---|---|---|
| FastAPI + Dashboard (O1–O7) | `8000` | `http://localhost:8000/ui` & `/docs` |
| Grafana (O7, O8) | `3000` | `http://localhost:3000` |
| Prometheus | `9090` | `http://localhost:9090` |
| Kafka UI | `8080` | `http://localhost:8080` |
| MinIO Console | `9001` | `http://localhost:9001` |
| Flink Web UI | `8081` | `http://localhost:8081` |
| Airflow UI | `8082` | `http://localhost:8082` |
| Trino SQL | `8083` | `http://localhost:8083` |
| MLflow UI | `5000` | `http://localhost:5000` |
