"""
FILE: batch/ingest/ofac.py
THUỘC PHẦN: Người 4 – Batch, Lakehouse & Graph

NÓ LÀM GÌ:
    Tải danh sách trừng phạt quốc tế SDN Advanced XML từ Bộ Tài chính Hoa Kỳ (OFAC)
    lưu vào tầng Bronze theo từng ngày, đồng thời cung cấp hàm bóc tách thuần
    `parse_ofac_addresses(xml_bytes)` để rút ra tất cả các địa chỉ ví tiền mã hóa
    (`Digital Currency Address - ETH`, `XBT`, `USDT`, `USDC`, `TRX`...).

    Hãy tưởng tượng file XML của OFAC giống một cuốn danh bạ truy nã dày hàng chục
    nghìn trang: bên trong có cả tên tàu biển, số hộ chiếu, địa chỉ nhà, và lẫn ở
    tầng lồng thứ 5–6 mới có vài dòng ghi "Địa chỉ ví tiền số". Hàm parser trong
    file này đóng vai trò một chiếc kính lúp chỉ lọc đúng các địa chỉ ví số cùng
    tên đối tượng bị trừng phạt và ngày hiệu lực.

VÌ SAO CẦN:
    - Đây là nguồn nhãn "chắc chắn 100%" (`confidence = 1.0`) làm hạt giống (seed)
      cho thuật toán truy vết dòng tiền bẩn (taint propagation).
    - Brief mục 3.4 cảnh báo: danh sách OFAC THAY ĐỔI THEO THỜI GIAN (ví dụ các ví
      Tornado Cash từng bị đưa vào năm 2022 rồi được gỡ năm 2025). Lưu bản chụp
      theo ngày `bronze/ofac/date={YYYY-MM-DD}/sdn_advanced.xml` giúp job Silver
      so sánh các ngày để điền `valid_from` và `valid_to` chính xác.

ĐẦU VÀO / ĐẦU RA:
    - Đầu vào: File XML từ `https://sanctionslistservice.ofac.treas.gov/api/PublicationPreview/exports/SDN_ADVANCED.XML`.
    - Đầu ra:
        * File gốc tại `bronze/ofac/date={YYYY-MM-DD}/sdn_advanced.xml`.
        * Hàm `parse_ofac_addresses(xml_bytes)` trả về `list[dict]` gồm:
          `address`, `chain`, `sdn_name`, `party_id`, `feature_type`, `valid_from`.

CÁCH CHẠY:
    python -m batch.ingest.ofac --date 2026-10-01
    python -m batch.ingest.ofac --date 2026-10-01 --local-dir ./tmp_bronze

THUẬT NGỮ:
    - OFAC SDN (Specially Designated Nationals): danh sách cá nhân/tổ chức bị Mỹ
      cấm giao dịch (hacker Triều Tiên Lazarus, trùm rửa tiền, chợ đen...).
    - XML Namespace: phần tiền tố tên miền gắn trước mỗi thẻ XML (ví dụ
      `{http://www.un.org/sanctions/1.0}Feature`). Nếu viết code phụ thuộc cứng
      vào chuỗi namespace này, chỉ cần OFAC đổi URL phiên bản là parser hỏng ngay;
      vì vậy ta xử lý "không phụ thuộc namespace" (`_local_name`).
"""

from __future__ import annotations

import argparse
import logging
import re
from typing import Any
from xml.etree.ElementTree import Element

from defusedxml import ElementTree as DefusedET
import requests

from batch.common.s3 import BronzeStore, bronze_key_ofac, validate_date_str
from common.log import setup_logging

log = logging.getLogger(__name__)

OFAC_SDN_ADVANCED_URL = "https://sanctionslistservice.ofac.treas.gov/api/PublicationPreview/exports/SDN_ADVANCED.XML"
_DIGITAL_CURRENCY_PREFIX = "digital currency address"
_EVM_CHAINS = {"ETH", "USDT", "USDC", "ARB", "BSC", "MATIC", "DAI", "ERC20", "BASE", "OP"}


class OfacIngestError(RuntimeError):
    """Lỗi mạng hoặc lỗi định dạng khi tải danh sách OFAC."""


def _local_name(tag: str) -> str:
    """Lấy tên thẻ XML bỏ qua phần `{namespace}` ở đầu."""
    if "}" in tag:
        return tag.rsplit("}", 1)[1]
    return tag


def _normalize_address(address: str, chain: str) -> str:
    """Chuẩn hóa địa chỉ ví: địa chỉ `0x...` (EVM) hoặc `bc1...` luôn đưa về chữ thường."""
    addr = address.strip()
    if addr.lower().startswith("0x") or addr.lower().startswith("bc1") or chain.upper() in _EVM_CHAINS:
        return addr.lower()
    return addr


def _extract_chain_from_label(label: str) -> str | None:
    """Tách mã mạng lưới từ chuỗi kiểu `'Digital Currency Address - ETH'` -> `'ETH'`."""
    cleaned = " ".join(label.strip().split())
    if not cleaned.lower().startswith(_DIGITAL_CURRENCY_PREFIX):
        return None
    # Hỗ trợ cả dấu gạch ngang thường `-` và dấu gạch dài `–` / `—`.
    parts = re.split(r"[-–—:]", cleaned, maxsplit=1)
    if len(parts) == 2 and parts[1].strip():
        return parts[1].strip().upper()
    return "UNKNOWN"


def _extract_date_from_element(elem: Element) -> str | None:
    """Tìm ngày hiệu lực (`YYYY-MM-DD`) bên trong thẻ `<DatePeriod>` / `<Start>` / `<From>` nếu có."""
    years: list[str] = []
    months: list[str] = []
    days: list[str] = []
    for sub in elem.iter():
        lname = _local_name(sub.tag)
        txt = (sub.text or "").strip()
        if not txt:
            continue
        if lname == "Year" and txt.isdigit():
            years.append(txt.zfill(4))
        elif lname == "Month" and txt.isdigit():
            months.append(txt.zfill(2))
        elif lname == "Day" and txt.isdigit():
            days.append(txt.zfill(2))
    if years and months and days:
        return f"{years[0]}-{months[0]}-{days[0]}"
    return None


def _extract_party_name(party_elem: Element) -> str:
    """Ghép tên đối tượng bị trừng phạt từ các thẻ `<NamePartValue>` của `SDN_ADVANCED.XML`."""
    primary_parts: list[str] = []
    for alias in party_elem.iter():
        if _local_name(alias.tag) == "Alias":
            is_primary = alias.attrib.get("Primary", "true").lower() == "true"
            parts: list[str] = []
            for sub in alias.iter():
                if _local_name(sub.tag) == "NamePartValue" and (sub.text or "").strip():
                    parts.append((sub.text or "").strip())
            if parts:
                if is_primary:
                    return " ".join(parts)
                if not primary_parts:
                    primary_parts = parts

    if primary_parts:
        return " ".join(primary_parts)

    # Dự phòng nếu cấu trúc đặt trực tiếp <NamePartValue> bên dưới <DistinctParty>.
    fallback = [(s.text or "").strip() for s in party_elem.iter() if _local_name(s.tag) == "NamePartValue" and (s.text or "").strip()]
    return " ".join(fallback) if fallback else "UNKNOWN_SDN"


def parse_ofac_addresses(xml_bytes: bytes | str) -> list[dict[str, Any]]:
    """Bóc tách danh sách địa chỉ ví bị trừng phạt từ nội dung XML của OFAC.

    Hỗ trợ không phụ thuộc namespace cho cả 2 định dạng của Bộ Tài chính Mỹ:
      1. `SDN_ADVANCED.XML`: ánh xạ `FeatureType[@ID]` -> `DistinctParty/Profile/Feature/FeatureVersion/VersionDetail`.
      2. `sdn.xml` (cổ điển): `sdnEntry/idList/id/(idType, idNumber)`.
    """
    if isinstance(xml_bytes, str):
        raw = xml_bytes.encode("utf-8")
    else:
        raw = xml_bytes

    root: Element = DefusedET.fromstring(raw)

    # Bước 1: Quét bảng định nghĩa FeatureType để biết ID nào ứng với "Digital Currency Address - XXX".
    feature_type_map: dict[str, tuple[str, str]] = {}
    for elem in root.iter():
        if _local_name(elem.tag) == "FeatureType":
            ft_id = elem.attrib.get("ID") or elem.attrib.get("Id") or elem.attrib.get("id")
            label = (elem.text or "").strip()
            chain = _extract_chain_from_label(label)
            if ft_id and chain:
                feature_type_map[str(ft_id)] = (chain, label)

    results: list[dict[str, Any]] = []
    seen: set[tuple[str, str]] = set()

    # Bước 2: Quét các <DistinctParty> trong SDN_ADVANCED.XML.
    for party in root.iter():
        if _local_name(party.tag) != "DistinctParty":
            continue
        party_id = (
            party.attrib.get("FixedRef")
            or party.attrib.get("ID")
            or party.attrib.get("Id")
            or ""
        )
        sdn_name = _extract_party_name(party)

        for feat in party.iter():
            if _local_name(feat.tag) != "Feature":
                continue
            ft_id = feat.attrib.get("FeatureTypeID") or feat.attrib.get("FeatureTypeId") or ""
            chain_info = feature_type_map.get(str(ft_id))

            # Cho phép trường hợp thẻ Feature tự ghi thuộc tính hoặc thẻ con mô tả loại địa chỉ.
            if chain_info is None:
                inline_type = feat.attrib.get("FeatureType", "")
                parsed_chain = _extract_chain_from_label(inline_type)
                if parsed_chain:
                    chain_info = (parsed_chain, inline_type)

            if chain_info is None:
                continue

            chain, feature_label = chain_info
            valid_from = _extract_date_from_element(feat)

            for sub in feat.iter():
                if _local_name(sub.tag) == "VersionDetail":
                    raw_addr = (sub.text or "").strip()
                    if not raw_addr:
                        continue
                    norm_addr = _normalize_address(raw_addr, chain)
                    dedup_key = (norm_addr, chain)
                    if dedup_key in seen:
                        continue
                    seen.add(dedup_key)
                    results.append(
                        {
                            "address": norm_addr,
                            "chain": chain,
                            "sdn_name": sdn_name,
                            "party_id": str(party_id),
                            "feature_type": feature_label,
                            "valid_from": valid_from,
                        }
                    )

    # Bước 3: Hỗ trợ thêm định dạng `sdnEntry` (`sdn.xml`) nếu người dùng truyền file SDN thường.
    for entry in root.iter():
        if _local_name(entry.tag) != "sdnEntry":
            continue
        uid = ""
        first_name = ""
        last_name = ""
        for child in entry:
            cname = _local_name(child.tag)
            if cname == "uid":
                uid = (child.text or "").strip()
            elif cname == "firstName":
                first_name = (child.text or "").strip()
            elif cname == "lastName":
                last_name = (child.text or "").strip()
        sdn_name = " ".join(p for p in (first_name, last_name) if p) or "UNKNOWN_SDN"

        for id_elem in entry.iter():
            if _local_name(id_elem.tag) != "id":
                continue
            id_type = ""
            id_num = ""
            for sub in id_elem:
                sname = _local_name(sub.tag)
                if sname == "idType":
                    id_type = (sub.text or "").strip()
                elif sname == "idNumber":
                    id_num = (sub.text or "").strip()
            chain = _extract_chain_from_label(id_type)
            if chain and id_num:
                norm_addr = _normalize_address(id_num, chain)
                dedup_key = (norm_addr, chain)
                if dedup_key not in seen:
                    seen.add(dedup_key)
                    results.append(
                        {
                            "address": norm_addr,
                            "chain": chain,
                            "sdn_name": sdn_name,
                            "party_id": uid,
                            "feature_type": id_type,
                            "valid_from": None,
                        }
                    )

    return results


def ingest_ofac(
    date_str: str,
    local_dir: str | None = None,
    force: bool = False,
    url: str = OFAC_SDN_ADVANCED_URL,
    session: requests.Session | None = None,
    store: BronzeStore | None = None,
) -> dict[str, Any]:
    """Tải file `SDN_ADVANCED.XML` của ngày `date_str` lưu vào Bronze và kiểm tra parse."""
    d = validate_date_str(date_str)
    bronze = store or BronzeStore(local_dir=local_dir)
    key = bronze_key_ofac(d)

    if not force and bronze.exists(key):
        xml_bytes = bronze.get_bytes(key)
        parsed = parse_ofac_addresses(xml_bytes)
        log.info("Đã có sẵn OFAC ngày %s trong Bronze (%d địa chỉ ví).", d, len(parsed))
        return {"date": d, "key": key, "skipped": True, "address_count": len(parsed)}

    http = session or requests.Session()
    try:
        resp = http.get(url, timeout=180)
        resp.raise_for_status()
    except requests.RequestException as exc:
        raise OfacIngestError(f"Không tải được danh sách OFAC từ {url}: {exc}") from exc

    xml_bytes = resp.content
    parsed = parse_ofac_addresses(xml_bytes)
    saved_uri = bronze.put_bytes(key, xml_bytes, content_type="application/xml")
    log.info("Đã lưu OFAC vào %s (%d bytes, trích xuất %d địa chỉ ví crypto)", saved_uri, len(xml_bytes), len(parsed))
    return {"date": d, "key": key, "skipped": False, "address_count": len(parsed)}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Tải danh sách ví bị trừng phạt OFAC SDN_ADVANCED.XML vào Bronze.")
    parser.add_argument("--date", required=True, help="Ngày snapshot (YYYY-MM-DD)")
    parser.add_argument("--url", default=OFAC_SDN_ADVANCED_URL, help="URL tải SDN_ADVANCED.XML")
    parser.add_argument("--local-dir", default=None, help="Thư mục ổ cứng thay cho MinIO")
    parser.add_argument("--force", action="store_true", help="Tải đè nếu đã tồn tại")
    args = parser.parse_args(argv)

    setup_logging("ingest-ofac")
    ingest_ofac(date_str=args.date, local_dir=args.local_dir, force=args.force, url=args.url)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
