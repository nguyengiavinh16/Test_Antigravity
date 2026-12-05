"""
FILE: batch/ingest/gdelt.py
THUỘC PHẦN: Người 4 – Batch, Lakehouse & Graph (Phần nâng cao – mục 3.5 E1)

NÓ LÀM GÌ:
    Cứ mỗi 15 phút, dự án GDELT 2.0 tổng hợp toàn bộ tin tức báo chí thế giới và
    cập nhật đường link mới nhất tại `http://data.gdeltproject.org/gdeltv2/lastupdate.txt`.
    Script này:
      1. Đọc `lastupdate.txt` để lấy URL và mã kiểm tra MD5 của gói GKG (`gkg.csv.zip`)
         hoặc Mentions (`mentions.CSV.zip`) mới nhất.
      2. Tải file `.zip`, đối chiếu MD5 và lưu vào `bronze/gdelt/date={YYYY-MM-DD}/{file}.zip`.
      3. Cung cấp hàm lọc từ khóa thông minh `filter_gdelt_gkg_rows()` để kiểm tra
         xem đồng coin đang tăng giá có tin tức thật đi kèm hay không.

    Hãy tưởng tượng một đồng coin đột nhiên tăng giá 80%. Có hai khả năng:
      - Khả năng 1: Bị nhóm Telegram bơm thổi (pump-and-dump) không hề có lý do gì.
      - Khả năng 2: Báo chí vừa đăng tin đồng coin đó được quỹ lớn đầu tư hoặc lên sàn.
    GDELT chính là "tờ báo điện tử" giúp hệ thống phân biệt hai trường hợp này để
    giảm báo động giả!

VÌ SAO CẦN:
    Xử lý đúng "bẫy trùng tên từ thông thường" nêu ở brief mục 3.5: các đồng coin
    như `ONE`, `MEME`, `PEOPLE`, `LINK` trùng với từ tiếng Anh hằng ngày. Hàm lọc
    từ khóa ở đây bắt buộc bài báo phải chứa thêm ngữ cảnh tiền mã hóa (`crypto`,
    `blockchain`, `token`, `binance`...) đối với những mã coin dễ gây nhầm lẫn đó.

ĐẦU VÀO / ĐẦU RA:
    - Đầu vào: `http://data.gdeltproject.org/gdeltv2/lastupdate.txt` (hoặc `--date` cho CLI).
    - Đầu ra: File `.zip` tại `bronze/gdelt/date={YYYY-MM-DD}/{file}.zip`.

CÁCH CHẠY:
    python -m batch.ingest.gdelt --date 2026-10-01 --local-dir ./tmp_bronze

THUẬT NGỮ:
    - GDELT GKG (Global Knowledge Graph): bảng tóm tắt nội dung từng bài báo trên
      thế giới, gồm URL bài viết, chủ đề (Themes), tổ chức/nhân vật và sắc thái
      cảm xúc (Tone).
    - Ambiguous ticker: mã coin trùng với từ vựng thông thường trong ngôn ngữ tự nhiên.
"""

from __future__ import annotations

import argparse
import hashlib
import io
import logging
import re
import zipfile
from pathlib import Path
from typing import Any, Iterable

import requests

from batch.common.s3 import BronzeStore, bronze_key_gdelt, validate_date_str
from common.log import setup_logging

log = logging.getLogger(__name__)

GDELT_LASTUPDATE_URL = "http://data.gdeltproject.org/gdeltv2/lastupdate.txt"

# Các mã coin trùng với từ tiếng Anh phổ biến -> bắt buộc đi kèm từ khóa ngữ cảnh crypto.
AMBIGUOUS_TICKERS = {"ONE", "MEME", "PEOPLE", "LINK", "SUI", "SUN", "NEAR", "GAS", "WIN"}
_CRYPTO_CONTEXT_RE = re.compile(
    r"\b(crypto|cryptocurrency|blockchain|bitcoin|ethereum|binance|coinbase|token|altcoin|defi|web3)\b",
    re.IGNORECASE,
)


class GdeltIngestError(RuntimeError):
    """Lỗi khi tải hoặc kiểm tra file GDELT 2.0."""


def parse_lastupdate_txt(text: str, feed: str = "gkg") -> dict[str, Any]:
    """Đọc 3 dòng của `lastupdate.txt` và trả về thông tin file của luồng `gkg` | `mentions` | `export`.

    Mỗi dòng của GDELT có dạng:
        `<kích_thước_byte> <mã_md5> <url_zip>`
    Ví dụ:
        `12485910 8a9f2d... http://data.gdeltproject.org/gdeltv2/20261001121500.gkg.csv.zip`
    """
    feed_suffix_map = {
        "gkg": ".gkg.csv.zip",
        "mentions": ".mentions.csv.zip",
        "export": ".export.csv.zip",
    }
    target_suffix = feed_suffix_map.get(feed.lower())
    if target_suffix is None:
        raise ValueError(f"Loại feed GDELT không hợp lệ: '{feed}'. Chọn trong {tuple(feed_suffix_map)}")

    for raw_line in text.splitlines():
        parts = raw_line.strip().split()
        if len(parts) != 3:
            continue
        size_str, md5_hex, url = parts
        filename = Path(url).name
        if filename.lower().endswith(target_suffix):
            m = re.match(r"^(\d{4})(\d{2})(\d{2})\d{6}\.", filename)
            inferred_date = f"{m.group(1)}-{m.group(2)}-{m.group(3)}" if m else None
            return {
                "size": int(size_str),
                "md5": md5_hex.lower(),
                "url": url,
                "filename": filename,
                "date": inferred_date,
            }

    raise GdeltIngestError(f"Không tìm thấy dòng '{feed}' trong nội dung lastupdate.txt")


def filter_gdelt_gkg_rows(
    lines: Iterable[str],
    symbols: Iterable[str],
) -> list[dict[str, Any]]:
    """Lọc các dòng GKG TSV có nhắc tới các đồng coin trong `symbols`.

    Cấu trúc GKG v2.1 chuẩn (phân cách bằng phím Tab `\\t`):
      - cột 0: GKGRECORDID (`20261001121500-1`)
      - cột 1: DATE (`20261001121500`)
      - cột 4: DocumentIdentifier (URL bài báo)
      - cột 7: Themes (danh sách chủ đề cách nhau bằng `;`)
      - cột 15: V2Tone (`tone,pos,neg,...`)
    """
    clean_syms = [s.strip().upper() for s in symbols if s.strip()]
    patterns = {sym: re.compile(rf"\b{re.escape(sym)}\b", re.IGNORECASE) for sym in clean_syms}

    matched: list[dict[str, Any]] = []
    seen_urls: set[str] = set()

    for raw_line in lines:
        if not raw_line.strip():
            continue
        cols = raw_line.rstrip("\r\n").split("\t")
        if len(cols) < 5:
            continue

        record_id = cols[0]
        pub_ts = cols[1]
        doc_url = cols[4].strip()
        if not doc_url or doc_url in seen_urls:
            continue

        themes = cols[7] if len(cols) > 7 else ""
        tone_raw = cols[15] if len(cols) > 15 else ""
        tone = float(tone_raw.split(",")[0]) if tone_raw and tone_raw.split(",")[0].lstrip("+-").replace(".", "", 1).isdigit() else 0.0

        haystack = f"{doc_url} {themes} {' '.join(cols[7:15])}"
        has_crypto_ctx = bool(_CRYPTO_CONTEXT_RE.search(haystack))

        hit_symbols: list[str] = []
        for sym, pat in patterns.items():
            if not pat.search(haystack):
                continue
            if sym in AMBIGUOUS_TICKERS and not has_crypto_ctx:
                continue
            hit_symbols.append(sym)

        if hit_symbols:
            seen_urls.add(doc_url)
            matched.append(
                {
                    "record_id": record_id,
                    "published_raw": pub_ts,
                    "url": doc_url,
                    "matched_symbols": hit_symbols,
                    "tone": tone,
                }
            )

    return matched


def extract_mentions_from_gkg_zip(zip_bytes: bytes, symbols: Iterable[str]) -> list[dict[str, Any]]:
    """Giải nén file `.gkg.csv.zip` trong bộ nhớ và lọc bài báo nhắc tới danh sách coin."""
    with zipfile.ZipFile(io.BytesIO(zip_bytes), "r") as zf:
        for name in zf.namelist():
            with zf.open(name, "r") as fp:
                wrapper = io.TextIOWrapper(fp, encoding="utf-8", errors="replace")
                return filter_gdelt_gkg_rows(wrapper, symbols)
    return []


def ingest_gdelt_latest(
    date_override: str | None = None,
    feed: str = "gkg",
    local_dir: str | None = None,
    force: bool = False,
    lastupdate_url: str = GDELT_LASTUPDATE_URL,
    session: requests.Session | None = None,
    store: BronzeStore | None = None,
) -> dict[str, Any]:
    """Lấy bản tin GDELT mới nhất từ `lastupdate.txt`, kiểm tra MD5 và lưu vào Bronze."""
    http = session or requests.Session()
    bronze = store or BronzeStore(local_dir=local_dir)

    try:
        meta_resp = http.get(lastupdate_url, timeout=30)
        meta_resp.raise_for_status()
    except requests.RequestException as exc:
        raise GdeltIngestError(f"Không đọc được {lastupdate_url}: {exc}") from exc

    info = parse_lastupdate_txt(meta_resp.text, feed=feed)
    target_date = validate_date_str(date_override or info["date"] or "1970-01-01")
    key = bronze_key_gdelt(target_date, info["filename"])

    if not force and bronze.exists(key):
        log.info("Bỏ qua GDELT (đã có trong Bronze): %s", key)
        return {"date": target_date, "key": key, "skipped": True, "url": info["url"]}

    try:
        zip_resp = http.get(info["url"], timeout=120)
        zip_resp.raise_for_status()
    except requests.RequestException as exc:
        raise GdeltIngestError(f"Không tải được gói GDELT {info['url']}: {exc}") from exc

    actual_md5 = hashlib.md5(zip_resp.content).hexdigest().lower()
    if actual_md5 != info["md5"]:
        raise GdeltIngestError(f"Sai lệch MD5 cho {info['filename']}: mong đợi {info['md5']}, thực tế {actual_md5}")

    saved_uri = bronze.put_bytes(key, zip_resp.content, content_type="application/zip")
    log.info("Đã lưu GDELT vào %s (%d bytes)", saved_uri, len(zip_resp.content))
    return {"date": target_date, "key": key, "skipped": False, "url": info["url"]}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Tải gói tin tức GDELT 2.0 mới nhất vào Bronze.")
    parser.add_argument("--date", default=None, help="Ghi đè ngày phân vùng YYYY-MM-DD (mặc định lấy từ tên file GDELT)")
    parser.add_argument("--feed", default="gkg", choices=("gkg", "mentions", "export"), help="Luồng dữ liệu GDELT")
    parser.add_argument("--local-dir", default=None, help="Thư mục ổ cứng thay cho MinIO")
    parser.add_argument("--force", action="store_true", help="Tải đè nếu đã tồn tại")
    args = parser.parse_args(argv)

    setup_logging("ingest-gdelt")
    ingest_gdelt_latest(date_override=args.date, feed=args.feed, local_dir=args.local_dir, force=args.force)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
