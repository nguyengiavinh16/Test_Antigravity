# Collect_and_Storage — Hướng dẫn Thu thập, Tiền xử lý & Lưu trữ Dữ liệu (Từ A đến Z)

Chào bạn! Thư mục `Collect_and_Storage` này được tách ra từ dự án **CryptoGuard** và **chỉ giữ lại đúng 3 bước đầu tiên** của một hệ thống Big Data:
1. **Thu thập (Collect):** Lấy dữ liệu thô từ thế giới bên ngoài (các sàn giao dịch tiền số, blockchain Ethereum, tin tức, danh sách cảnh báo...).
2. **Tiền xử lý (Preprocess / Normalize):** "Rửa sạch", dịch các kiểu viết khác nhau về **một mẫu chung duy nhất**, lọc trùng lặp, và nhặt riêng dữ liệu lỗi.
3. **Lưu trữ (Storage):** Cất dữ liệu gốc vào kho thô (**tầng Đồng / Bronze**) và cất dữ liệu đã làm sạch vào kho sạch (**tầng Bạc / Silver**).

> Tài liệu này không giữ phần phát hiện gian lận, Machine Learning hay giao diện Dashboard để bạn tập trung hiểu trọn vẹn **dữ liệu từ lúc mới sinh ra cho tới khi nằm gọn gàng trong kho** như thế nào.

---

## 1. Hình dung bằng ví dụ đời thường: "Nhà máy phân loại nông sản"

Hãy tưởng tượng bạn mở một **nhà máy thu mua trái cây từ nhiều tỉnh**:

1. **Ngoài vườn (Nguồn dữ liệu bên ngoài):**
   * Vườn A (Binance) đóng gói kiểu khác, cân theo gam.
   * Vườn B (Coinbase) cân theo kilôgam, ghi ngày tháng kiểu Mỹ.
   * Vườn C (Kraken) gọi quả cam là tên địa phương (`XBT`).
   * Vườn D (Ethereum) viết phiếu giao hàng bằng... mã mật mã hệ 16 (`0x...`)!
2. **Xe tải chở về & Bưu cục trung chuyển (`Collectors` + `Apache Kafka`):**
   * Xe tải chạy ra vườn nghe ngóng từng giây (`WebSocket`) và bỏ nguyên trạng thùng hàng vào một "phong bì" có dán tem: *"Nhận từ vườn nào, lúc mấy giờ"* (`RawEnvelope`).
   * Tài xế **tuyệt đối không tự ý bóc sửa hàng** mà thả thẳng vào hòm thư tương ứng ở bưu cục `Kafka` (`raw.trades.binance`, `raw.trades.coinbase`, `raw.eth.transfers`...).
3. **Kho chứa thô — Tầng Đồng / `Bronze` (`MinIO s3://bronze/`):**
   * Một thủ kho (`bronze_sink.py`) sao lưu nguyên vẹn mọi thùng hàng từ `Kafka` cất vào kho lạnh `MinIO Bronze`.
   * Ngoài ra, cuối ngày còn có xe tải đi chở nguyên thùng lịch sử `.zip`, `.parquet`, `.xml`, `.json` từ Internet về cất thẳng vào đây.
   * **Quy tắc vàng của Bronze:** *Giữ nguyên bản gốc 100%, không sửa, không xóa.* Nhờ vậy nếu sau này công thức rửa bị lỗi, ta luôn có hàng gốc để làm lại!
4. **Dây chuyền rửa sạch & dán nhãn — Tiền xử lý (`Normalizer` & `Spark Silver`):**
   * Bóc từng gói hàng, dịch tên gọi về chuẩn chung (`XBT/USD` → `BTC-USD`), đổi giờ về cùng một múi giờ quốc tế UTC, sửa các trường bị viết ngược, loại bỏ phiếu gửi trùng 2 lần (`TtlDedupSet`), đếm xem có rớt thùng hàng nào dọc đường không (`TradeGapTracker`), và nếu gặp hàng thối/thiếu thông tin thì hất sang **thùng hàng lỗi (`DLQ`)**.
5. **Kho sạch — Tầng Bạc / `Silver` (`Kafka canonical.*` & `Apache Iceberg lake.silver.*`):**
   * Lúc này mọi dữ liệu đã sạch bong, cùng một đơn vị đo, cùng một định dạng — sẵn sàng để các bộ phận phía sau lấy ra phân tích hoặc vẽ biểu đồ.

```mermaid
flowchart LR
    subgraph SRC["1. Nguồn bên ngoài"]
        CEX["4 Sàn: Binance, Coinbase, Kraken, OKX<br/>(WebSocket thời gian thực)"]
        ETH["Mạng Ethereum<br/>(WebSocket logs ERC-20)"]
        HIST["Kho lịch sử & Danh sách<br/>(Binance Vision, AWS ETH, OFAC,<br/>Darklist, Pump CSV, GDELT)"]
    end

    subgraph STREAM["2A. Đường ống Trực tiếp (Streaming)"]
        COL["Collectors<br/>ingest/collectors/*"]
        KRAW["Kafka: raw.*<br/>(Bọc phong bì RawEnvelope)"]
        BSINK["Bronze Sink<br/>ingest/kafka_connect/bronze_sink.py"]
        NORM["Normalizer<br/>streaming/normalizer/*<br/>(Dịch + Khử trùng + Dò hở)"]
        KCAN["Kafka: canonical.*<br/>(Dữ liệu sạch)"]
        KDLQ["Kafka: dlq.*<br/>(Hàng lỗi)"]
    end

    subgraph BATCH["2B. Đường ống Theo ngày (Batch)"]
        BING["Batch Ingest<br/>batch/ingest/*"]
        SPK["Spark Silver + Ref<br/>batch/spark/jobs/*"]
    end

    subgraph STORE["3. Kho Lưu Trữ"]
        BRONZE[("MinIO: s3://bronze/<br/>(Kho thô nguyên bản)")]
        ICE[("Apache Iceberg: s3://warehouse/<br/>lake.ref.* & lake.silver.*")]
        RED[("Redis<br/>news:recent:{coin}")]
    end

    CEX --> COL
    ETH --> COL
    COL --> KRAW
    KRAW --> BSINK --> BRONZE
    KRAW --> NORM
    NORM --> KCAN
    NORM --> KDLQ
    KCAN --> BSINK
    HIST --> BING --> BRONZE
    BRONZE --> SPK --> ICE
    BING -.->|"Tin tức GDELT"| RED
```

---

## 2. Hai con đường chạy của dữ liệu

Hệ thống chạy song song **2 đường ống** vì dữ liệu vừa có loại chảy liên tục từng mili-giây, vừa có loại đóng gói theo ngày:

### Đường ống 1: Luồng trực tiếp (Streaming — "Chợ đang họp từng giây")
1. **Thu thập (`ingest/collectors/`):**
   * `binance.py`, `coinbase.py`, `kraken.py`, `okx.py` mở kết nối **WebSocket** (giống như gọi điện giữ máy liên tục 24/24) tới 4 sàn để nhận từng giao dịch vừa khớp lệnh.
   * `binance_depth.py` chụp bảng 20 mức giá mua/bán đang chờ mỗi giây.
   * `eth.py` nối tới máy chủ Ethereum (`eth_subscribe`) để nghe mỗi khi có ai chuyển đồng `USDT` hoặc `USDC`.
   * Lớp cha `base.py` lo những việc chung: tự nối lại nếu rớt mạng, đếm số thứ tự xem có rơi mất giao dịch nào không (`GapTracker`), rồi bỏ bản tin gốc vào phong bì `RawEnvelope` gửi vào **Kafka topic `raw.*`**.
2. **Cất bản sao thô (`ingest/kafka_connect/bronze_sink.py`):**
   * Đọc từ `raw.trades.*` và `canonical.trades`, gom lại mỗi 5.000 dòng hoặc 30 giây thành 1 file `.jsonl` (mỗi dòng là 1 JSON) cất lên **MinIO Bronze**: `kafka/{topic}/date=YYYY-MM-DD/hour=HH/{ts}-{partition}.jsonl`.
3. **Tiền xử lý luồng (`streaming/normalizer/`):**
   * `local_runner.py` (chạy Python nhẹ trên laptop) hoặc `flink_job.py` (chạy phân tán trên cụm Flink) đọc từng tin từ `raw.trades.*` và `raw.eth.transfers`.
   * Gọi hàm dịch thuật thuần `adapt()` hoặc `adapt_eth_transfer()` trong `adapters.py`.
   * Kiểm tra xem tin này có bị gửi trùng trong 10 phút qua không bằng `TtlDedupSet` (`dedup.py`).
   * Kiểm tra xem `trade_id` có bị nhảy cóc (rớt mạng mất tin) không bằng `TradeGapTracker` (`gaps.py`).
   * Tin sạch → đẩy vào **Kafka `canonical.trades`** hoặc **`canonical.eth.transfers`**.
   * Tin bị hỏng/thiếu trường → ném lỗi `SchemaError`, bọc nguyên bản tin hỏng gửi sang **Kafka `dlq.trades`** hoặc **`dlq.eth`**.

### Đường ống 2: Luồng theo lô (Batch — "Cuối ngày tổng kết sổ")
Airflow (`batch/airflow/dags/`) tự động chạy theo lịch:
1. **Tải về kho Bronze (`batch/ingest/` + `daily_bronze_ingest.py`):**
   * `binance_vision.py`: Tải lịch sử giao dịch (`trades`) và nến 1 phút (`klines_1m`) dạng `.zip`, kiểm tra mã vân tay **SHA-256** (`.CHECKSUM`) rồi cất vào `bronze/binance_vision/...`.
   * `aws_eth.py`: Tải lịch sử chuyển token trên Ethereum dạng `.parquet` từ kho công cộng của Amazon S3 (`aws-public-blockchain`, không cần tài khoản) về `bronze/aws_eth/token_transfers/date=.../`.
   * `ofac.py`: Tải danh sách ví tội phạm/trừng phạt của Bộ Tài chính Mỹ (`SDN_ADVANCED.XML`) về `bronze/ofac/date=.../`.
   * `darklist.py`: Tải danh sách ví lừa đảo do cộng đồng MyEtherWallet báo cáo (`darklist.json`) về `bronze/darklist/date=.../`.
   * `pump_dataset.py`: Tải bảng ghi lại các vụ bơm-xả giá thực tế (`pump_telegram.csv`) về `bronze/pump_dataset/`.
   * `gdelt.py` (chạy mỗi 15 phút bởi `gdelt_15m_ingest.py`): Tải gói tin tức thế giới GDELT 2.0 (`.gkg.csv.zip`), kiểm tra **MD5**, cất vào `bronze/gdelt/`, lọc các bài báo nhắc tới coin và đẩy sang **Redis** (`news:recent:{base}`).
2. **Làm sạch & lưu bảng Silver (`batch/spark/jobs/` + `daily_silver_etl.py`):**
   * `ref_tables.py`: Đọc `config/pairs.yaml` và 2 file `.csv` trong `batch/reference/` để tạo 3 bảng danh bạ gốc `lake.ref.symbol_map`, `lake.ref.token_registry`, `lake.ref.exchange_wallets`.
   * `silver_trades.py`: Giải nén file `.zip` từ Binance Vision (cộng thêm file `.jsonl` từ Kafka sink nếu cần), chuẩn hóa thành `CanonicalTrade`, khử trùng và ghi vào **`lake.silver.trades`**.
   * `silver_minute_price.py`: Đọc nến 1 phút từ `klines_1m`, lấy giá đóng cửa từng phút của các đồng coin (và gắn thêm `WETH = ETH`, `WBTC = BTC`, stablecoin = `1.0 USD`) ghi vào **`lake.silver.minute_price`**.
   * `silver_token_transfers.py`: Đọc file `.parquet` Ethereum từ `bronze/aws_eth/`, đổi địa chỉ ví về **chữ thường**, lọc bỏ token giả mạo bằng cách đối chiếu với `token_registry`, chia số lượng thô cho `10^decimals`, rồi ghép với bảng giá `minute_price` tại đúng phút đó (hoặc phút gần nhất trước đó — *as-of join*) để tính ra tiền USD (`amount_usd`), ghi vào **`lake.silver.token_transfers_usd`**.
   * `silver_labels.py`: Đọc ảnh chụp nhiều ngày của OFAC (`confidence=1.0`) và Darklist (`confidence=0.6`), gộp lại và tự động phát hiện ngày ví được gỡ khỏi danh sách (`valid_to`), ghi vào **`lake.silver.labels`**.
   * `silver_pump_events.py`: Đọc CSV các vụ bơm giá, chuẩn hóa giờ UTC và tên cặp coin `BASE-USDT`, ghi vào **`lake.silver.pump_events`**.

---

## 3. Giải thích 5 "cái bẫy dữ liệu bẩn" (Ví dụ TRƯỚC → SAU)

Dữ liệu thực tế ngoài đời rất lộn xộn. Đây là 5 cái bẫy mà phần code tiền xử lý phải giải quyết:

### Bẫy 1: Mua hay Bán bị viết ngược! (`taker_side`)
Khi có một giao dịch khớp lệnh, luôn có 2 người:
* **Maker:** Người đặt lệnh chờ sẵn trên bảng giá (người bị động).
* **Taker:** Người lao vào khớp ngay vào lệnh đang chờ (người chủ động đẩy giá lên/xuống).

Ta cần biết **Taker** đang **mua (`"buy"`)** hay **bán (`"sell"`)**, nhưng các sàn lại ghi khác nhau:
* **Binance** gửi cờ `m` (*isBuyerMaker*):
  * `m: false` (người mua KHÔNG phải maker) → **TRƯỚC:** `"m": false` → **SAU:** `"taker_side": "buy"`
  * `m: true` (người mua là maker) → **TRƯỚC:** `"m": true` → **SAU:** `"taker_side": "sell"`
* **Coinbase** gửi `"side"` là chiều của **Maker** (ngược hẳn với Taker!):
  * **TRƯỚC:** `"side": "buy"` (maker đặt chờ mua, taker bán úp vào) → **SAU:** `"taker_side": "sell"`
* **Kraken v2 & OKX v5** gửi `"side"` đã là chiều của Taker → giữ nguyên.

### Bẫy 2: Cùng một đồng coin nhưng mỗi sàn gọi một tên
* **TRƯỚC:**
  * Binance gọi là `PEPEUSDT` (viết dính liền)
  * Coinbase gọi là `BTC-USD` (dấu gạch ngang)
  * Kraken gọi Bitcoin là `XBT/USD` (tên cổ `XBT` và dấu gạch chéo `/`)
  * OKX gọi là `PEPE-USDT`
* **SAU** (qua `common/symbols.py` + `config/pairs.yaml`):
  * Mọi sàn đều chuẩn hóa về dạng **`BASE-QUOTE`**: `PEPE-USDT`, `BTC-USD` (đổi `XBT` → `BTC`, `XDG` → `DOGE`).

### Bẫy 3: File CSV không tiêu đề & đồng hồ nhảy từ 13 số lên 16 số (năm 2025)
* File `.zip` tải từ Binance Vision **không có dòng tiêu đề cột** ở dòng đầu tiên — nhảy thẳng vào số liệu:
  ```csv
  512334901,0.00002011,5000000.0,100.55,1740787200121000,False,True
  ```
* Từ ngày **01/01/2025**, cột thời gian của Binance đổi từ **mili-giây (13 chữ số)** sang **micro-giây (16 chữ số)**. Nếu không kiểm tra độ lớn (`to_epoch_ms()` trong `common/timeutils.py`), con số `1740787200121000` sẽ bị hiểu nhầm thành... năm **56.000 sau Công nguyên**!
* **SAU:** Mọi mốc thời gian đều về chuẩn **mili-giây (13 chữ số)** và chuỗi UTC ISO-8601 (`"2025-03-01T00:00:00.121Z"`).

### Bẫy 4: Số hệ 16 trên Ethereum, token giả mạo, và "lịch sử bị viết lại" (`Chain Reorg`)
* **TRƯỚC** (Ethereum gửi log hệ 16 khó đọc):
  * Địa chỉ ví gửi nằm ở 40 ký tự cuối của `topics[1]`: `"0x000000000000000000000000bad0...0001"`
  * Số tiền nằm ở `data`: `"0x00000000000000000000000000000000000000000000000000000005d21dba00"`
  * Trên Ethereum ai cũng tạo được đồng tiền giả đặt tên `"USDT"`, nên phải đối chiếu đúng địa chỉ hợp đồng trong `batch/reference/token_registry.csv` và chia đúng cho `10^decimals` (USDT/USDC chia `10^6`, còn PEPE/DAI/WETH chia `10^18` — chia nhầm là tiền lệch 1.000 tỷ lần!).
  * Khi hai nhánh block cạnh tranh nhau trên Ethereum, một block vừa nhận có thể bị hủy bỏ (**Chain Reorg**): Ethereum gửi lại log đó với cờ `"removed": true`. Hệ thống **giữ nguyên cờ `removed: true`** và dùng khóa khử trùng riêng (`:retract`) để không chặn nhầm lệnh thu hồi.
* **SAU** (`adapt_eth_transfer()`):
  * `"from_address": "0xbad0...0001"`, `"token_symbol": "USDT"`, `"amount": 25000.0`, `"amount_usd": 25000.0`, `"removed": false`.

### Bẫy 5: Tin trùng, rớt tin, tin hỏng & bẫy từ tiếng Anh trong tin tức
* **Tin trùng (`TtlDedupSet`):** Collector mất mạng nối lại có thể gửi 1 giao dịch 2 lần → hệ thống nhớ `event_id` trong 10 phút (`600.000 ms`) để chặn bản trùng.
* **Rớt tin (`TradeGapTracker`):** `trade_id` đang `10` nhảy lên `15` → ghi nhận bị khuyết `4` giao dịch.
* **Tin hỏng (`DLQ`):** Thiếu giá hoặc giá `<= 0` / `NaN` → đẩy nguyên bản tin gốc sang topic `dlq.trades` hoặc `dlq.eth` kèm lý do (ví dụ `MISSING_FIELD:px`), không làm sập chương trình.
* **Tin tức GDELT (`AMBIGUOUS_TICKERS`):** Đồng coin tên `MEME`, `ONE`, `LINK`, `PEOPLE` trùng với từ tiếng Anh bình thường. Nếu bài báo chỉ nói *"funny meme cats"* mà không có từ khóa crypto (`bitcoin`, `binance`, `crypto`, `blockchain`...), hàm `filter_gdelt_gkg_rows()` sẽ **bỏ qua** để không hiểu nhầm!

---

## 4. Bản đồ thư mục & file trong `Collect_and_Storage`

| Thư mục / File | Vai trò ngắn gọn |
|---|---|
| `demo_offline.py` | Script chạy thử toàn bộ quy trình Thu thập → Tiền xử lý → Lưu trữ ngay trên máy không cần Docker |
| `tests/test_collect_and_storage.py` | Bộ kiểm thử tự động (`pytest`) kiểm tra toàn bộ hàm thu thập, tiền xử lý, lưu kho |
| `config/pairs.yaml` | Danh bạ 20 đồng coin, tên gọi trên từng sàn và bí danh (`XBT` → `BTC`) |
| `common/` | Thư viện dùng chung: đọc cấu hình (`config.py`), tên topic Kafka (`topics.py`), mẫu bản ghi (`schemas.py`), đổi tên coin (`symbols.py`), đổi múi giờ (`timeutils.py`), schema Avro (`avro/`) |
| `ingest/collectors/` | 6 bộ thu thập WebSocket thời gian thực: `binance.py`, `binance_depth.py`, `coinbase.py`, `kraken.py`, `okx.py`, `eth.py` và lớp khung chung `base.py` |
| `ingest/kafka_connect/` | `bronze_sink.py` đọc dữ liệu JSON từ Kafka và cất thành từng file `.jsonl` vào MinIO Bronze |
| `ingest/replay/` | `download_binance_vision.py` (tải lịch sử Binance) & `replay_binance_vision.py` (phát lại file lịch sử vào Kafka) |
| `streaming/normalizer/` | `adapters.py` (dịch 4 sàn + ETH), `dedup.py` (lọc trùng), `gaps.py` (dò hở), `local_runner.py` (chạy Python thuần), `flink_job.py` (chạy trên Apache Flink) |
| `batch/common/` | `s3.py` (đọc/ghi MinIO Bronze hoặc thư mục ổ cứng `--local-dir`), `spark_session.py` (kết nối Spark với Iceberg & MinIO) |
| `batch/reference/` | Danh sách hợp đồng token thật (`token_registry.csv`) và ví nóng của các sàn (`exchange_wallets.csv`) |
| `batch/ingest/` | 6 script tải dữ liệu thô theo lô: `binance_vision.py`, `aws_eth.py`, `ofac.py`, `darklist.py`, `pump_dataset.py`, `gdelt.py` |
| `batch/spark/jobs/` | 6 job PySpark làm sạch sang bảng Iceberg: `ref_tables.py`, `silver_trades.py`, `silver_minute_price.py`, `silver_token_transfers.py`, `silver_labels.py`, `silver_pump_events.py` |
| `batch/airflow/dags/` | 3 lịch chạy tự động Airflow: `daily_bronze_ingest.py`, `daily_silver_etl.py`, `gdelt_15m_ingest.py` |
| `scripts/` | `create_topics.py` (tạo sẵn 13 Kafka topics) và `register_schemas.py` (kiểm tra schema Avro) |
| `docker-compose.yml` & `infra/` | Cấu hình bật nhanh Kafka, MinIO, Postgres, Redis, Collectors, Normalizer, Bronze Sink và Spark |

---

## 5. Hướng dẫn thực hành từng bước

### Cách 1: Chạy ngay trên máy cá nhân (Không cần Docker — mất 5 giây)

Mở PowerShell tại thư mục `Collect_and_Storage`:

```powershell
cd c:\Users\NCPC\Pictures\Test_Antigravity\Collect_and_Storage

# 1. Chạy mô phỏng toàn bộ quy trình Thu thập -> Tiền xử lý -> Lưu trữ
..\.venv\Scripts\python.exe demo_offline.py

# Hoặc giữ lại các file Bronze mẫu ra thư mục ./demo_bronze để tự mở xem bằng Notepad / VS Code:
..\.venv\Scripts\python.exe demo_offline.py --keep-dir ./demo_bronze

# 2. Chạy bộ kiểm thử tự động để xác minh mọi hàm xử lý chạy đúng:
..\.venv\Scripts\pytest.exe -v

# 3. Kiểm tra tính hợp lệ của mẫu dữ liệu Avro:
..\.venv\Scripts\python.exe -m scripts.register_schemas --dry-run

# 4. (Tùy chọn, cần Internet) Nghe thử dữ liệu THẬT từ sàn Binance trong 10 giây và in ra màn hình:
..\.venv\Scripts\python.exe -m ingest.collectors.binance --stdout --symbols BTCUSDT,PEPEUSDT --duration-seconds 10
```

### Cách 2: Chạy đầy đủ với Docker Compose (Kafka + MinIO + Normalizer + Bronze Sink)

```powershell
cd c:\Users\NCPC\Pictures\Test_Antigravity\Collect_and_Storage
Copy-Item .env.example .env

# 1. Bật hạ tầng lưu trữ & truyền tin (Kafka, Kafka UI, MinIO, Postgres, Redis)
docker compose up -d

# 2. Bật thêm các bộ thu thập (Binance, Coinbase), Normalizer và Bronze Sink
docker compose --profile apps up -d --build

# Xem trạng thái và log dữ liệu chạy trực tiếp:
docker compose ps
docker compose logs -f collector-binance normalizer bronze-sink
```

Sau khi chạy Cách 2, bạn có thể mở trình duyệt xem dữ liệu đang chảy và được cất giữ:
* **Kafka UI:** `http://localhost:8080` (xem các topic `raw.trades.*`, `canonical.trades`, `dlq.trades`)
* **MinIO Console:** `http://localhost:9001` (đăng nhập `minioadmin` / `minioadmin123`, mở bucket `bronze` để xem các file `.jsonl` được tự động lưu theo ngày/giờ)

Khi muốn tắt Docker:
```powershell
docker compose --profile apps down
```
