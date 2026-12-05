"""
FILE: batch/ingest/binance_vision.py
THUỘC PHẦN: Người 4 – Batch, Lakehouse & Graph

NÓ LÀM GÌ:
    Tải dữ liệu lịch sử giao dịch theo ngày của sàn Binance từ kho công khai
    `https://data.binance.vision` cho toàn bộ các cặp coin trong `config/pairs.yaml`,
    gồm 2 loại file nén `.zip`:
      1. `trades`: từng giao dịch khớp lệnh chi tiết trong ngày.
      2. `klines_1m`: nến giá 1 phút (dùng để xây bảng `minute_price` quy đổi USD).

    Hãy tưởng tượng cuối mỗi ngày, siêu thị Binance đóng gói toàn bộ hóa đơn mua
    bán trong ngày vào một thùng carton dán niêm phong (file `.zip`) kèm tờ giấy
    ghi "trọng lượng chuẩn" (file `.CHECKSUM`). Script này lái xe đi nhận thùng,
    đặt lên cân kiểm tra đúng trọng lượng niêm phong (SHA-256), rồi xếp lên kệ
    tầng Bronze theo đúng ngăn coin và ngăn ngày.

VÌ SAO CẦN:
    - Cung cấp dữ liệu lịch sử để tính mức giao dịch bình thường (`baseline` 7 ngày)
      cho Detector của Người 3.
    - Cho phép phát lại (replay) các ngày từng có vụ pump-and-dump thật để đo độ
      chính xác của hệ thống mà không phải ngồi chờ tội phạm hành động lúc thuyết trình.
    - Xử lý hai "bẫy dữ liệu bẩn" nổi tiếng của Binance (brief mục 3.2 & 3.6):
        * File CSV bên trong `.zip` KHÔNG có dòng tiêu đề cột (no header).
        * Từ ngày 01/01/2025, cột thời gian của Binance Spot đổi từ mili giây (13 chữ số)
          sang micro giây (16 chữ số). Nếu không chuẩn hóa, thời gian sẽ nhảy vọt tới
          năm 56.000!

ĐẦU VÀO / ĐẦU RA:
    - Đầu vào: Ngày `YYYY-MM-DD`, danh sách cặp Binance từ `config/pairs.yaml`.
    - Đầu ra:
        * `bronze/binance_vision/trades/symbol={SYMBOL}/date={YYYY-MM-DD}/{SYMBOL}-trades-{YYYY-MM-DD}.zip`
        * `bronze/binance_vision/klines_1m/symbol={SYMBOL}/date={YYYY-MM-DD}/{SYMBOL}-1m-{YYYY-MM-DD}.zip`
        * Danh sách các cặp bị thiếu file ngày hôm đó (`missing`, khi Binance trả 404).

CÁCH CHẠY:
    # Chạy thật đẩy vào MinIO:
    python -m batch.ingest.binance_vision --date 2025-03-01

    # Chạy thử P0 lưu ra ổ cứng, chỉ lấy 2 cặp:
    python -m batch.ingest.binance_vision --date 2025-03-01 --symbols BTCUSDT,PEPEUSDT --local-dir ./tmp_bronze

THUẬT NGỮ:
    - Bronze: tầng lưu nguyên bản file `.zip` tải về từ Binance, tuyệt đối không bung
      nén hay chỉnh sửa tại bước này.
    - Checksum SHA-256: chuỗi 64 ký tự thập lục phân đại diện duy nhất cho nội dung
      file `.zip`; lệch 1 bit cũng tạo ra chuỗi khác hoàn toàn.
    - is_buyer_maker: cột thứ 6 trong CSV trades của Binance. Giá trị `True` nghĩa là
      người mua đặt lệnh chờ sẵn (maker), tức người chủ động khớp lệnh (taker) là
      bên BÁN (`taker_side = "sell"`). Đây là bẫy rất dễ nhầm chiều mua/bán!
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import io
import logging
import zipfile
from typing import Any

import requests

from batch.common.s3 import BronzeStore, bronze_key_binance_vision, validate_date_str
from common.log import setup_logging
from common.symbols import SymbolMap
from common.timeutils import ms_to_iso, to_epoch_ms

log = logging.getLogger(__name__)

BINANCE_VISION_BASE_URL = "https://data.binance.vision/data/spot/daily"

# Thứ tự cột chuẩn của Binance Vision CSV (vì file gốc KHÔNG có dòng header).
BINANCE_TRADE_COLUMNS = (
    "trade_id",
    "price",
    "qty",
    "quote_qty",
    "time",
    "is_buyer_maker",
    "is_best_match",
)

BINANCE_KLINE_COLUMNS = (
    "open_time",
    "open",
    "high",
    "low",
    "close",
    "volume",
    "close_time",
    "quote_asset_volume",
    "number_of_trades",
    "taker_buy_base_volume",
    "taker_buy_quote_volume",
    "ignore",
)


class ChecksumMismatchError(RuntimeError):
    """Báo lỗi khi mã băm SHA-256 của file tải về không khớp file .CHECKSUM."""


class IngestNetworkError(RuntimeError):
    """Báo lỗi rõ ràng khi đứt mạng, timeout hoặc bị máy chủ chặn (403/5xx)."""


def build_binance_vision_url(
    dataset: str,
    native_symbol: str,
    date_str: str,
    base_url: str = BINANCE_VISION_BASE_URL,
) -> str:
    """Tạo URL tải file .zip trên `data.binance.vision`."""
    d = validate_date_str(date_str)
    sym = native_symbol.strip().upper()
    root = base_url.rstrip("/")
    if dataset == "trades":
        return f"{root}/trades/{sym}/{sym}-trades-{d}.zip"
    if dataset == "klines_1m":
        return f"{root}/klines/{sym}/1m/{sym}-1m-{d}.zip"
    raise ValueError(f"Dataset không được hỗ trợ: {dataset}")


def parse_checksum_text(checksum_text: str) -> str:
    """Tách chuỗi SHA-256 (64 ký tự hex) từ nội dung file `.CHECKSUM` của Binance.

    Ví dụ nội dung file:
        `a3f5c8...91b2  PEPEUSDT-trades-2025-03-01.zip`
    """
    tokens = checksum_text.strip().split()
    if not tokens:
        raise ChecksumMismatchError("File .CHECKSUM rỗng")
    digest = tokens[0].strip().lower()
    if len(digest) != 64 or any(c not in "0123456789abcdef" for c in digest):
        raise ChecksumMismatchError(f"Mã SHA-256 trong .CHECKSUM không hợp lệ: '{digest}'")
    return digest


def verify_sha256(payload: bytes, checksum_text: str) -> str:
    """Tính SHA-256 của `payload` và đối chiếu với `checksum_text`. Trả về digest nếu khớp."""
    expected = parse_checksum_text(checksum_text)
    actual = hashlib.sha256(payload).hexdigest().lower()
    if actual != expected:
        raise ChecksumMismatchError(f"Sai lệch SHA-256: mong đợi {expected}, thực tế nhận {actual}")
    return actual


def normalize_binance_timestamp_ms(raw_ts: str | int | float) -> int:
    """Chuẩn hóa cột thời gian của Binance CSV (mili giây trước 2025, micro giây từ 2025) về epoch ms."""
    return to_epoch_ms(raw_ts)


def normalize_binance_timestamp_us(raw_ts: str | int | float) -> int:
    """Chuẩn hóa cột thời gian của Binance CSV về epoch micro giây (µs UTC).

    - Nếu con số có ~13 chữ số (ms): nhân 1.000 để ra µs.
    - Nếu con số có ~16 chữ số (µs, dữ liệu Binance từ 01/01/2025): giữ nguyên.
    - Nếu con số có ~19 chữ số (ns): chia 1.000.
    - Nếu con số có ~10 chữ số (giây): nhân 1.000.000.
    """
    v = int(float(raw_ts))
    if v >= 10**17:
        return v // 1_000
    if v >= 10**14:
        return v
    if v < 10**11:
        return v * 1_000_000
    return v * 1_000


def parse_buyer_maker_to_taker_side(is_buyer_maker_raw: str | bool) -> str:
    """Đổi cột `is_buyer_maker` sang `taker_side` chuẩn của CryptoGuard.

    CẢNH BÁO BẪY NGỮ NGHĨA (brief mục 3.1 & 3.2):
      - `is_buyer_maker = True`  -> người MUA là maker (đặt lệnh chờ), nghĩa là
        người chủ động khớp lệnh (taker) đang BÁN -> trả về `"sell"`.
      - `is_buyer_maker = False` -> người MUA là taker chủ động -> trả về `"buy"`.
    """
    if isinstance(is_buyer_maker_raw, bool):
        is_bm = is_buyer_maker_raw
    else:
        val = str(is_buyer_maker_raw).strip().lower()
        if val in ("true", "1"):
            is_bm = True
        elif val in ("false", "0"):
            is_bm = False
        else:
            raise ValueError(f"Giá trị is_buyer_maker không hợp lệ: {is_buyer_maker_raw!r}")
    return "sell" if is_bm else "buy"


def parse_binance_trade_row(
    row: list[str],
    native_symbol: str,
    symbol_map: SymbolMap | None = None,
    ingest_ts_ms: int | None = None,
) -> dict[str, Any]:
    """Chuyển 1 dòng CSV thô (không header) của Binance Vision thành bản ghi Canonical Trade v2."""
    if len(row) < 6:
        raise ValueError(f"Dòng CSV trades thiếu cột (cần >=6, có {len(row)}): {row}")

    sm = symbol_map or SymbolMap.load()
    info = sm.resolve("binance", native_symbol)

    trade_id = str(row[0]).strip()
    price = float(row[1])
    qty = float(row[2])
    quote_qty = float(row[3]) if row[3] != "" else price * qty
    event_ts_ms = normalize_binance_timestamp_ms(row[4])
    taker_side = parse_buyer_maker_to_taker_side(row[5])
    ing_ms = ingest_ts_ms if ingest_ts_ms is not None else event_ts_ms
    event_iso = ms_to_iso(event_ts_ms)

    return {
        "event_id": f"binance:{info.native_symbol}:{trade_id}",
        "exchange": "binance",
        "symbol": info.symbol,
        "base": info.base,
        "quote": info.quote,
        "trade_id": trade_id,
        "price": price,
        "qty": qty,
        "quote_qty": quote_qty,
        "quote_qty_usd": quote_qty if info.is_usd_quote else None,
        "taker_side": taker_side,
        "event_ts": event_iso,
        "event_ts_ms": event_ts_ms,
        "ingest_ts": ms_to_iso(ing_ms),
        "source_mode": "replay",
        "schema_version": 2,
        "date": event_iso[:10],
    }


def parse_binance_trades_zip(
    zip_bytes: bytes,
    native_symbol: str,
    symbol_map: SymbolMap | None = None,
) -> list[dict[str, Any]]:
    """Đọc toàn bộ dòng CSV trong file `.zip` trades của Binance (phục vụ spike P0 & unit test)."""
    sm = symbol_map or SymbolMap.load()
    records: list[dict[str, Any]] = []
    with zipfile.ZipFile(io.BytesIO(zip_bytes), "r") as zf:
        csv_names = [n for n in zf.namelist() if n.lower().endswith(".csv")]
        for name in csv_names:
            with zf.open(name, "r") as raw_fp:
                reader = csv.reader(io.TextIOWrapper(raw_fp, encoding="utf-8"))
                for row in reader:
                    if not row or row[0].strip().lower() in ("id", "trade_id"):
                        # Phòng trường hợp Binance bất ngờ thêm dòng tiêu đề ở một số file mới.
                        continue
                    records.append(parse_binance_trade_row(row, native_symbol, symbol_map=sm))
    return records


def _http_get(session: requests.Session, url: str, timeout: int = 60) -> requests.Response:
    try:
        resp = session.get(url, timeout=timeout)
    except requests.RequestException as exc:
        raise IngestNetworkError(f"Lỗi kết nối mạng khi tải {url}: {exc}") from exc

    if resp.status_code == 404:
        return resp
    if resp.status_code >= 400:
        raise IngestNetworkError(f"Máy chủ Binance trả mã lỗi HTTP {resp.status_code} cho {url}")
    return resp


def ingest_binance_vision_day(
    date_str: str,
    symbols: list[str] | None = None,
    datasets: tuple[str, ...] = ("trades", "klines_1m"),
    local_dir: str | None = None,
    force: bool = False,
    base_url: str = BINANCE_VISION_BASE_URL,
    session: requests.Session | None = None,
    store: BronzeStore | None = None,
) -> dict[str, Any]:
    """Tải dữ liệu `trades` và `klines_1m` của một ngày cho các cặp Binance vào Bronze.

    Trả về báo cáo gồm: `downloaded`, `skipped` (đã có trong Bronze), `missing` (HTTP 404).
    """
    d = validate_date_str(date_str)
    sm = SymbolMap.load()
    target_symbols = [s.strip().upper() for s in symbols] if symbols else sm.natives_for("binance")
    bronze = store or BronzeStore(local_dir=local_dir)
    http = session or requests.Session()

    downloaded: list[str] = []
    skipped: list[str] = []
    missing: list[dict[str, str]] = []

    for dataset in datasets:
        for sym in target_symbols:
            key = bronze_key_binance_vision(dataset, sym, d)
            if not force and bronze.exists(key):
                log.info("Bỏ qua (đã có trong Bronze): %s", key)
                skipped.append(key)
                continue

            zip_url = build_binance_vision_url(dataset, sym, d, base_url=base_url)
            checksum_url = f"{zip_url}.CHECKSUM"

            zip_resp = _http_get(http, zip_url)
            if zip_resp.status_code == 404:
                log.warning("Thiếu file trên Binance Vision (404): dataset=%s symbol=%s date=%s", dataset, sym, d)
                missing.append({"dataset": dataset, "symbol": sym, "date": d, "url": zip_url})
                continue

            chk_resp = _http_get(http, checksum_url)
            if chk_resp.status_code == 404:
                raise ChecksumMismatchError(f"Tìm thấy file zip nhưng thiếu file .CHECKSUM tại {checksum_url}")

            digest = verify_sha256(zip_resp.content, chk_resp.text)
            saved_uri = bronze.put_bytes(key, zip_resp.content, content_type="application/zip")
            log.info("Đã lưu %s (%d bytes, sha256=%s...)", saved_uri, len(zip_resp.content), digest[:12])
            downloaded.append(key)

    return {
        "date": d,
        "downloaded": downloaded,
        "skipped": skipped,
        "missing": missing,
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Tải lịch sử trades & klines_1m từ data.binance.vision vào Bronze.")
    parser.add_argument("--date", required=True, help="Ngày cần tải (YYYY-MM-DD)")
    parser.add_argument("--symbols", default="", help="Danh sách symbol cách nhau bởi dấu phẩy (mặc định: tất cả trong pairs.yaml)")
    parser.add_argument("--datasets", default="trades,klines_1m", help="Loại dữ liệu cần tải (trades,klines_1m)")
    parser.add_argument("--local-dir", default=None, help="Thư mục ổ cứng thay cho MinIO khi chạy spike P0")
    parser.add_argument("--force", action="store_true", help="Tải đè kể cả khi file đã có trong Bronze")
    args = parser.parse_args(argv)

    setup_logging("ingest-binance-vision")
    syms = [s for s in args.symbols.split(",") if s.strip()] or None
    dsets = tuple(d.strip() for d in args.datasets.split(",") if d.strip())

    summary = ingest_binance_vision_day(
        date_str=args.date,
        symbols=syms,
        datasets=dsets,
        local_dir=args.local_dir,
        force=args.force,
    )
    log.info(
        "Hoàn tất Binance Vision ngày %s: tải mới=%d, bỏ qua=%d, thiếu(404)=%d",
        summary["date"],
        len(summary["downloaded"]),
        len(summary["skipped"]),
        len(summary["missing"]),
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
