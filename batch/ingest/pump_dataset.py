"""
FILE: batch/ingest/pump_dataset.py
THUỘC PHẦN: Người 4 – Batch, Lakehouse & Graph

NÓ LÀM GÌ:
    Tải bộ dữ liệu học thuật ghi nhận các vụ "bơm thổi giá" (pump-and-dump) thật
    từng được tổ chức qua Telegram/Discord từ nhóm nghiên cứu Đại học Sapienza
    (`SystemsLab-Sapienza/pump-and-dump-dataset`) về tầng Bronze, đồng thời cung
    cấp hàm chuẩn hóa `parse_pump_csv()` sang đúng cấu trúc bảng `lake.silver.pump_events`.

    Hãy hình dung đây là "đáp án đề thi" lấy từ các vụ án có thật trong quá khứ:
    "Đúng 18:00:00 UTC ngày X, nhóm Telegram Y đã hô hào mua đồng coin Z trên sàn
    Binance". Nhờ có đáp án này, Người 5 có thể phát lại (replay) dữ liệu ngày X
    xem hệ thống CryptoGuard có hú còi báo động kịp lúc hay không.

VÌ SAO CẦN:
    - Làm nhãn sự thật nền (ground truth — nguồn D4 trong brief) để huấn luyện mô
      hình ML và chấm điểm Precision / Recall cho toàn bộ hệ thống.
    - Chuẩn hóa các cách ghi tên cột khác nhau (`symbol`/`coin`, `date`+`hour` hoặc
      `timestamp`) về đúng 5 cột chuẩn: `pump_id`, `exchange`, `symbol`,
      `announced_at` (ISO-8601 UTC), `source`.

ĐẦU VÀO / ĐẦU RA:
    - Đầu vào: File CSV từ GitHub raw `SystemsLab-Sapienza/pump-and-dump-dataset`.
    - Đầu ra:
        * File gốc tại `bronze/pump_dataset/pump_telegram.csv`.
        * Hàm `parse_pump_csv()` trả về danh sách dict khớp `lake.silver.pump_events`.

CÁCH CHẠY:
    python -m batch.ingest.pump_dataset --date 2026-10-01
    python -m batch.ingest.pump_dataset --date 2026-10-01 --local-dir ./tmp_bronze

THUẬT NGỮ:
    - Pump-and-dump: chiêu trò một nhóm hẹn giờ cùng mua gom một đồng coin nhỏ làm
      giá dựng đứng trong vài phút để dụ người ngoài mua theo, rồi xả hàng chốt lời.
    - Ground truth: đáp án chuẩn đã biết chắc chắn đúng, dùng để đo độ chính xác.
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import io
import logging
from typing import Any

import requests

from batch.common.s3 import BronzeStore, bronze_key_pump_dataset
from common.log import setup_logging
from common.symbols import SymbolMap
from common.timeutils import ms_to_iso, parse_iso_to_ms, to_epoch_ms

log = logging.getLogger(__name__)

SAPIENZA_PUMP_CSV_URLS = (
    "https://raw.githubusercontent.com/SystemsLab-Sapienza/pump-and-dump-dataset/master/pump_telegram.csv",
    "https://raw.githubusercontent.com/SystemsLab-Sapienza/pump-and-dump-dataset/main/pump_telegram.csv",
)


class PumpDatasetIngestError(RuntimeError):
    """Lỗi khi tải hoặc phân tích file CSV pump-and-dump."""


def _normalize_pump_symbol(
    raw_symbol: str,
    exchange: str,
    raw_quote: str | None = None,
    symbol_map: SymbolMap | None = None,
) -> str:
    """Đưa mã coin trong dataset pump về dạng chuẩn `BASE-QUOTE` (ví dụ `PEPE-USDT`).

    Trong dataset Sapienza, cột `symbol` thường chỉ ghi tên đồng base (ví dụ `VIB`,
    `PEPE`) mà không ghi đồng quote, hoặc ghi liền `VIBBTC`. Hàm này xử lý cả hai:
      1. Nếu đã có dấu phân cách (`PEPE-USDT`, `PEPE/BTC`) -> tách chuẩn qua `SymbolMap`.
      2. Nếu có cột `quote`/`pair` đi kèm -> ghép `BASE-QUOTE`.
      3. Nếu là một mã coin trần (như `PEPE`) -> ưu tiên cặp trên sàn đó trong
         `pairs.yaml`, nếu không có thì mặc định ghép `-USDT`.
    """
    sm = symbol_map or SymbolMap.load()
    sym = raw_symbol.strip().upper().lstrip("$")
    if not sym:
        raise ValueError("Thiếu tên symbol")

    if any(sep in sym for sep in ("-", "/", "_")):
        return sm.resolve(exchange, sym).symbol

    if raw_quote and raw_quote.strip():
        q = raw_quote.strip().upper()
        return f"{sym}-{q}"

    # Kiểm tra xem bản thân chuỗi viết liền (vd PEPEUSDT) có khớp danh bạ sàn không.
    for info in sm.all_infos():
        if info.exchange == exchange and info.native_symbol == sym:
            return info.symbol

    # Kiểm tra xem `sym` có phải tên base đã biết trong `pairs.yaml` không.
    for info in sm.all_infos():
        if info.exchange == exchange and info.base == sym:
            return info.symbol

    # Nếu chuỗi dài và kết thúc bằng USDT/BTC/USDC/FDUSD/BUSD (vd "VIBBTC"), tách ra.
    for known_quote in ("FDUSD", "USDT", "USDC", "BUSD", "BTC", "ETH"):
        if sym.endswith(known_quote) and len(sym) >= len(known_quote) + 2:
            return f"{sym[:-len(known_quote)]}-{known_quote}"

    return f"{sym}-USDT"


def _parse_announced_at_iso(row: dict[str, str]) -> str:
    """Chuẩn hóa thời điểm phát tín hiệu pump sang chuỗi ISO-8601 UTC."""
    for col in ("announced_at", "timestamp", "datetime", "event_ts", "date_time"):
        val = (row.get(col) or "").strip()
        if not val:
            continue
        if val.replace(".", "", 1).isdigit():
            return ms_to_iso(to_epoch_ms(val))
        return ms_to_iso(parse_iso_to_ms(val))

    date_part = (row.get("date") or "").strip()
    time_part = (row.get("hour") or row.get("time") or "00:00:00").strip()
    if not date_part:
        raise ValueError(f"Không tìm thấy cột thời gian trong dòng pump CSV: {row}")
    if len(time_part) == 5 and time_part[2] == ":":
        time_part = f"{time_part}:00"
    iso_candidate = f"{date_part}T{time_part}Z"
    return ms_to_iso(parse_iso_to_ms(iso_candidate))


def parse_pump_csv(
    csv_data: bytes | str,
    default_source: str = "sapienza_telegram",
    symbol_map: SymbolMap | None = None,
) -> list[dict[str, Any]]:
    """Đọc nội dung CSV pump-and-dump và chuẩn hóa về lược đồ `lake.silver.pump_events`:
    `(pump_id, exchange, symbol, announced_at, source)`.
    """
    text = csv_data.decode("utf-8-sig") if isinstance(csv_data, bytes) else csv_data
    sm = symbol_map or SymbolMap.load()

    # Loại bỏ các dòng comment bắt đầu bằng `#` nếu có.
    clean_lines = [ln for ln in text.splitlines() if ln.strip() and not ln.lstrip().startswith("#")]
    if not clean_lines:
        return []

    reader = csv.DictReader(io.StringIO("\n".join(clean_lines)))
    events: list[dict[str, Any]] = []
    seen_ids: set[str] = set()

    for raw_row in reader:
        # Chuẩn hóa tên cột về chữ thường để chịu được cả `Symbol` lẫn `symbol`.
        row = {(k or "").strip().lower(): (v or "").strip() for k, v in raw_row.items()}
        raw_sym = row.get("symbol") or row.get("coin") or row.get("asset") or ""
        exchange = (row.get("exchange") or "binance").lower()
        if not raw_sym:
            continue

        try:
            announced_at = _parse_announced_at_iso(row)
            symbol = _normalize_pump_symbol(
                raw_sym,
                exchange=exchange,
                raw_quote=row.get("quote") or row.get("pair_quote"),
                symbol_map=sm,
            )
        except ValueError as exc:
            log.warning("Bỏ qua dòng pump CSV không hợp lệ (%s): %s", exc, raw_row)
            continue

        source = row.get("source") or row.get("group") or row.get("channel") or default_source
        explicit_id = row.get("pump_id") or row.get("id")
        if explicit_id:
            pump_id = explicit_id
        else:
            short_hash = hashlib.sha1(f"{exchange}:{symbol}:{announced_at}:{source}".encode("utf-8")).hexdigest()[:12]
            pump_id = f"pump-{short_hash}"

        if pump_id in seen_ids:
            continue
        seen_ids.add(pump_id)

        events.append(
            {
                "pump_id": pump_id,
                "exchange": exchange,
                "symbol": symbol,
                "announced_at": announced_at,
                "source": source,
            }
        )

    return events


def ingest_pump_dataset(
    local_dir: str | None = None,
    force: bool = False,
    filename: str = "pump_telegram.csv",
    urls: tuple[str, ...] = SAPIENZA_PUMP_CSV_URLS,
    session: requests.Session | None = None,
    store: BronzeStore | None = None,
) -> dict[str, Any]:
    """Tải file CSV pump-and-dump về `bronze/pump_dataset/{filename}`."""
    bronze = store or BronzeStore(local_dir=local_dir)
    key = bronze_key_pump_dataset(filename)

    if not force and bronze.exists(key):
        raw = bronze.get_bytes(key)
        parsed = parse_pump_csv(raw)
        log.info("Đã có sẵn pump dataset tại %s (%d sự kiện).", key, len(parsed))
        return {"key": key, "skipped": True, "event_count": len(parsed)}

    http = session or requests.Session()
    last_err: Exception | None = None
    content: bytes | None = None

    for url in urls:
        try:
            resp = http.get(url, timeout=60)
            if resp.status_code == 404:
                last_err = PumpDatasetIngestError(f"404 tại {url}")
                continue
            resp.raise_for_status()
            content = resp.content
            break
        except requests.RequestException as exc:
            last_err = exc

    if content is None:
        raise PumpDatasetIngestError(f"Không tải được pump dataset từ các URL {urls}: {last_err}") from last_err

    parsed = parse_pump_csv(content)
    saved_uri = bronze.put_bytes(key, content, content_type="text/csv")
    log.info("Đã lưu pump dataset vào %s (%d bytes, %d sự kiện pump)", saved_uri, len(content), len(parsed))
    return {"key": key, "skipped": False, "event_count": len(parsed)}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Tải dataset pump-and-dump vào Bronze.")
    parser.add_argument("--date", default=None, help="Ngày chạy Airflow (tùy chọn để đồng nhất giao diện CLI)")
    parser.add_argument("--url", default="", help="Ghi đè URL tải file CSV nếu muốn")
    parser.add_argument("--filename", default="pump_telegram.csv", help="Tên file lưu trong bronze/pump_dataset/")
    parser.add_argument("--local-dir", default=None, help="Thư mục ổ cứng thay cho MinIO")
    parser.add_argument("--force", action="store_true", help="Tải đè nếu đã tồn tại")
    args = parser.parse_args(argv)

    setup_logging("ingest-pump-dataset")
    urls = (args.url,) if args.url else SAPIENZA_PUMP_CSV_URLS
    ingest_pump_dataset(local_dir=args.local_dir, force=args.force, filename=args.filename, urls=urls)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
