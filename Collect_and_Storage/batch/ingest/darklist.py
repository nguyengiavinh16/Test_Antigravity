"""
FILE: batch/ingest/darklist.py
THUỘC PHẦN: Người 4 – Batch, Lakehouse & Graph

NÓ LÀM GÌ:
    Tải danh sách các địa chỉ ví Ethereum bị cộng đồng báo cáo lừa đảo / giả mạo
    (phishing, scam, rug-pull) từ kho GitHub chính thức của MyEtherWallet:
        `MyEtherWallet/ethereum-lists` (`src/addresses/addresses-darklist.json`)
    lưu nguyên bản vào tầng Bronze, kèm hàm parser thuần `parse_darklist_json()`.

    Nếu danh sách OFAC giống "lệnh truy nã chính thức của cảnh sát quốc tế" (ít
    nhưng chắc chắn 100%), thì `darklist` giống "sổ cảnh báo lừa đảo của khu phố"
    (nhiều ví mới hơn, nhưng do cộng đồng báo cáo nên độ tin cậy gán ở mức `0.6`).

VÌ SAO CẦN:
    - Mở rộng độ phủ nhãn ví xấu sang các vụ scam/phishing trên Ethereum mà OFAC
      chưa kịp đưa vào danh sách trừng phạt cấp nhà nước.
    - Cung cấp dữ liệu để job `silver_labels.py` thực hiện hợp nhất đa nguồn
      (multi-source label fusion), xử lý trùng lặp và theo dõi ngày thêm/gỡ.

ĐẦU VÀO / ĐẦU RA:
    - Đầu vào: JSON từ GitHub raw URL của `MyEtherWallet/ethereum-lists`.
    - Đầu ra:
        * File gốc tại `bronze/darklist/date={YYYY-MM-DD}/darklist.json`.
        * Hàm `parse_darklist_json()` trả về danh sách dict đã chuẩn hóa chữ thường:
          `address`, `chain` (`"ETH"`), `comment`, `date_added`.

CÁCH CHẠY:
    python -m batch.ingest.darklist --date 2026-10-01
    python -m batch.ingest.darklist --date 2026-10-01 --local-dir ./tmp_bronze

THUẬT NGỮ:
    - Phishing / Scam wallet: ví của kẻ gian lập trang web giả mạo sàn/ví để lừa
      người dùng ký chuyển hết token.
    - Confidence score (độ tin cậy): con số từ 0 đến 1 phản ánh mức độ chắc chắn
      của nguồn nhãn (OFAC = 1.0, MyEtherWallet darklist = 0.6).
"""

from __future__ import annotations

import argparse
import json
import logging
import re
from typing import Any

import requests

from batch.common.s3 import BronzeStore, bronze_key_darklist, validate_date_str
from common.log import setup_logging

log = logging.getLogger(__name__)

MEW_DARKLIST_URL = (
    "https://raw.githubusercontent.com/MyEtherWallet/ethereum-lists/master/"
    "src/addresses/addresses-darklist.json"
)

_ETH_ADDR_RE = re.compile(r"^0x[0-9a-f]{40}$")
_ISO_DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")


class DarklistIngestError(RuntimeError):
    """Lỗi khi tải hoặc đọc file JSON darklist."""


def _normalize_date(raw_date: Any) -> str | None:
    if not raw_date:
        return None
    s = str(raw_date).strip()[:10]
    if _ISO_DATE_RE.match(s):
        return s
    return None


def parse_darklist_json(raw_data: bytes | str) -> list[dict[str, Any]]:
    """Bóc tách và làm sạch danh sách ví xấu từ nội dung JSON của MyEtherWallet.

    - Mọi địa chỉ được chuyển về chữ thường (`0x...`) theo đúng hợp đồng dữ liệu mục 8.
    - Bỏ qua các mục hỏng không đúng khuôn dạng địa chỉ Ethereum 42 ký tự.
    - Khử trùng lặp theo `address` (giữ bản ghi đầu tiên).
    """
    text = raw_data.decode("utf-8") if isinstance(raw_data, bytes) else raw_data
    try:
        items = json.loads(text)
    except json.JSONDecodeError as exc:
        raise DarklistIngestError(f"Nội dung darklist không phải JSON hợp lệ: {exc}") from exc

    if not isinstance(items, list):
        raise DarklistIngestError("Cấu trúc darklist JSON phải là một danh sách (JSON array)")

    results: list[dict[str, Any]] = []
    seen: set[str] = set()

    for entry in items:
        if not isinstance(entry, dict):
            continue
        addr = str(entry.get("address", "")).strip().lower()
        if not _ETH_ADDR_RE.match(addr):
            continue
        if addr in seen:
            continue
        seen.add(addr)
        results.append(
            {
                "address": addr,
                "chain": "ETH",
                "comment": str(entry.get("comment", "")).strip(),
                "date_added": _normalize_date(entry.get("date")),
            }
        )

    return results


def ingest_darklist(
    date_str: str,
    local_dir: str | None = None,
    force: bool = False,
    url: str = MEW_DARKLIST_URL,
    session: requests.Session | None = None,
    store: BronzeStore | None = None,
) -> dict[str, Any]:
    """Tải file `addresses-darklist.json` lưu vào Bronze theo ngày `date_str`."""
    d = validate_date_str(date_str)
    bronze = store or BronzeStore(local_dir=local_dir)
    key = bronze_key_darklist(d)

    if not force and bronze.exists(key):
        raw = bronze.get_bytes(key)
        parsed = parse_darklist_json(raw)
        log.info("Đã có sẵn darklist ngày %s trong Bronze (%d ví).", d, len(parsed))
        return {"date": d, "key": key, "skipped": True, "address_count": len(parsed)}

    http = session or requests.Session()
    try:
        resp = http.get(url, timeout=60)
        resp.raise_for_status()
    except requests.RequestException as exc:
        raise DarklistIngestError(f"Không tải được MyEtherWallet darklist từ {url}: {exc}") from exc

    parsed = parse_darklist_json(resp.content)
    saved_uri = bronze.put_bytes(key, resp.content, content_type="application/json")
    log.info("Đã lưu darklist vào %s (%d bytes, %d địa chỉ hợp lệ)", saved_uri, len(resp.content), len(parsed))
    return {"date": d, "key": key, "skipped": False, "address_count": len(parsed)}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Tải MyEtherWallet addresses-darklist.json vào Bronze.")
    parser.add_argument("--date", required=True, help="Ngày snapshot (YYYY-MM-DD)")
    parser.add_argument("--url", default=MEW_DARKLIST_URL, help="URL tải file JSON darklist")
    parser.add_argument("--local-dir", default=None, help="Thư mục ổ cứng thay cho MinIO")
    parser.add_argument("--force", action="store_true", help="Tải đè nếu đã tồn tại")
    args = parser.parse_args(argv)

    setup_logging("ingest-darklist")
    ingest_darklist(date_str=args.date, local_dir=args.local_dir, force=args.force, url=args.url)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
