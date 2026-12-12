<!--
FILE: streaming/normalizer/README.md
THUỘC PHẦN: Người 2 – Chuẩn hóa luồng dữ liệu (Stream Normalization)

NÓ LÀM GÌ:
    Hướng dẫn kiến trúc, quy tắc ánh xạ dữ liệu giữa 4 sàn CEX + Ethereum, cách
    chạy bộ chuẩn hóa ở cả hai chế độ (`local_runner.py` và `flink_job.py`), và
    cách kiểm thử đơn vị bằng `pytest`.

VÌ SAO CẦN:
    Giúp Người 1 (triển khai Flink K8s), Người 3 (đọc đầu ra `canonical.trades`)
    và Người 5 (đọc báo cáo lỗi `dlq.*`) nắm rõ cách tầng chuẩn hóa vận hành.

ĐẦU VÀO / ĐẦU RA:
    - Đầu vào: `raw.trades.{binance,coinbase,kraken,okx}`, `raw.eth.transfers`.
    - Đầu ra : `canonical.trades`, `canonical.eth.transfers`, `dlq.trades`, `dlq.eth`.

CÁCH CHẠY:
    Xem mục 3 bên dưới.

THUẬT NGỮ:
    Canonical Schema = một khuôn mẫu bản ghi duy nhất dùng chung cho mọi sàn.
    DLQ              = Dead-Letter Queue, hàng đợi chứa bản ghi hỏng kèm lý do lỗi.
-->

# Tầng Chuẩn Hóa Luồng Dữ Liệu (`streaming/normalizer`)

## 1. Cấu trúc thư mục

| File | Vai trò |
|---|---|
| [`adapters.py`](./adapters.py) | Hàm thuần (`adapt`, `adapt_eth_transfer`) đổi `RawEnvelope` sang `CanonicalTrade` v2 hoặc bản ghi chuyển khoản ETH chuẩn. Không phụ thuộc Kafka/Flink. |
| [`dedup.py`](./dedup.py) | `TtlDedupSet`: bộ lọc trùng theo `event_id` có thời gian sống (TTL 10 phút) và giới hạn trần bộ nhớ. |
| [`gaps.py`](./gaps.py) | `TradeGapTracker`: phát hiện bị nhảy cóc `trade_id` theo từng cặp `(exchange, native_symbol)`. |
| [`local_runner.py`](./local_runner.py) | Bộ chạy bằng Python thuần + `confluent-kafka` (nhóm consumer `normalizer`), xuất đầy đủ 5 chỉ số Prometheus `cg_normalizer_*`. |
| [`flink_job.py`](./flink_job.py) | Job PyFlink 1.20 DataStream (`KafkaSource` -> `AdaptProcessFunction` + Side Output DLQ -> `KeyedProcessFunction` ValueState TTL -> `WatermarkStrategy` -> `canonical.trades` & `dlq.trades`). |
| [`tests/`](./tests/) | Bộ unit test chạy độc lập không cần bật Kafka hay Flink, kèm dữ liệu mẫu thực tế trong `tests/samples/*.json`. |

---

## 2. Bảng đối chiếu "Bẫy dữ liệu" giữa 4 sàn

| Sàn | Mã gốc -> Mã chung | Trường giá / KL | Thời gian gốc | Ngữ nghĩa chiều giao dịch -> `taker_side` |
|---|---|---|---|---|
| **Binance** | `PEPEUSDT` -> `PEPE-USDT` | chuỗi `p`, `q` | số `T` (epoch ms; hỗ trợ cả µs) | **BẪY**: `m=true` nghĩa là người mua là maker -> `taker_side = "sell"`; `m=false` -> `"buy"` |
| **Coinbase** | `BTC-USD` -> `BTC-USD` | chuỗi `price`, `size` | chuỗi ISO `time` (có µs) | **BẪY**: `side` là chiều của **maker** -> `side="buy"` đổi thành `"sell"`, `side="sell"` đổi thành `"buy"` |
| **Kraken v2** | `XBT/USD` -> `BTC-USD` (`event_id` giữ `XBT/USD`) | số `price`, `qty` | chuỗi ISO `timestamp` | `side` đã là chiều của **taker** (`"buy"` / `"sell"`) |
| **OKX v5** | `PEPE-USDT` -> `PEPE-USDT` | chuỗi `px`, `sz` | chuỗi số `ts` (epoch ms) | `side` đã là chiều của **taker** (`"buy"` / `"sell"`) |

---

## 3. Cách chạy

### 3.1 Chạy bản Python thuần trên máy cá nhân (`local_runner`)

```powershell
# Bật hạ tầng lõi (Kafka, Kafka UI, MinIO...):
docker compose up -d

# Chạy Normalizer đọc từ đầu các topic raw.trades.* (và thêm cả ETH nếu muốn):
.\.venv\Scripts\python -m streaming.normalizer.local_runner --from-beginning --with-eth
```

### 3.2 Chạy bằng Docker Compose (profile `apps`)

```powershell
docker compose --profile apps up -d normalizer
docker compose logs -f normalizer
```

### 3.3 Chạy bản phân tán trên cụm Apache Flink (`flink_job.py`)

Trên Docker Compose (lưu ý dừng service `normalizer` bản Python thuần nếu đang bật để tránh chạy song song 2 bản):

```powershell
docker compose stop normalizer
docker compose --profile flink up -d --build
docker compose exec flink-jobmanager flink run -d -py /opt/cryptoguard/streaming/normalizer/flink_job.py
```

Mở Flink Web UI tại `http://localhost:8081` để quan sát đồ thị toán tử, watermark và checkpoint.

Trên cụm Kubernetes (do **Người 1** vận hành qua Flink Kubernetes Operator):

```powershell
kubectl apply -f infra/k8s/30-processing/flink-normalizer.yaml
```

---

## 4. Chỉ số Prometheus xuất ra

- `cg_normalizer_in_total{source}`: tổng số phong bì thô nhận vào.
- `cg_normalizer_out_total{source}`: tổng số bản ghi sạch ghi ra `canonical.*`.
- `cg_normalizer_dlq_total{source,reason}`: tổng số bản ghi lỗi (nhãn `reason` lấy tiền tố trước dấu `':'` như `MISSING_FIELD`, `BAD_PRICE`, `BAD_SIDE`, `BAD_EVENT_TS` để giữ cardinality thấp).
- `cg_normalizer_duplicates_total{source}`: tổng số bản ghi trùng `event_id` bị chặn lại.
- `cg_normalizer_lag_ms`: histogram độ trễ từ `ingest_ts_ms` tới thời điểm chuẩn hóa xong.
