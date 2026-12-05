"""
FILE: scripts/register_schemas.py
THUỘC PHẦN: Người 2 – Hợp đồng Dữ liệu & Schema Registry

NÓ LÀM GÌ:
    Đọc toàn bộ file schema Avro (`.avsc`) trong `common/avro/`, kiểm tra tính hợp
    lệ JSON Avro, và (nếu không chạy `--dry-run`) đăng ký lên Confluent Schema
    Registry qua HTTP REST API.

VÌ SAO CẦN:
    Được tham chiếu trong `common/avro/README.md` để chuẩn hóa hợp đồng dữ liệu
    khi nâng cấp từ JSON sang Avro + Schema Registry.

CÁCH CHẠY:
    python -m scripts.register_schemas --dry-run
    python -m scripts.register_schemas --registry-url http://localhost:8085
"""

from __future__ import annotations

import argparse
import json
import logging
from pathlib import Path
from typing import Any

from common.log import setup_logging

log = logging.getLogger(__name__)
AVRO_DIR = Path(__file__).resolve().parents[1] / "common" / "avro"

SUBJECT_MAP = {
    "canonical_trade.v2.avsc": "canonical.trades-value",
    "alert.v1.avsc": "alerts-value",
}


def load_and_validate_avsc_files(avro_dir: Path = AVRO_DIR) -> list[tuple[str, str, dict[str, Any]]]:
    """Đọc và kiểm tra cấu trúc tất cả file `.avsc` trong `common/avro/`."""
    results: list[tuple[str, str, dict[str, Any]]] = []
    for path in sorted(avro_dir.glob("*.avsc")):
        raw_text = path.read_text(encoding="utf-8")
        schema_obj = json.loads(raw_text)
        if not isinstance(schema_obj, dict) or schema_obj.get("type") != "record" or not schema_obj.get("fields"):
            raise ValueError(f"File Avro không hợp lệ: {path}")
        subject = SUBJECT_MAP.get(path.name, f"{path.stem}-value")
        results.append((path.name, subject, schema_obj))
    return results


def register_all(registry_url: str, dry_run: bool = False) -> list[dict[str, Any]]:
    """Kiểm tra và đăng ký từng schema lên Schema Registry."""
    import requests

    schemas = load_and_validate_avsc_files()
    outcomes: list[dict[str, Any]] = []
    base = registry_url.rstrip("/")

    for filename, subject, schema_obj in schemas:
        if dry_run:
            log.info("[DRY-RUN] Hợp lệ Avro schema %s -> subject '%s' (%d trường)", filename, subject, len(schema_obj["fields"]))
            outcomes.append({"file": filename, "subject": subject, "status": "validated"})
            continue

        resp = requests.post(
            f"{base}/subjects/{subject}/versions",
            headers={"Content-Type": "application/vnd.schemaregistry.v1+json"},
            json={"schema": json.dumps(schema_obj)},
            timeout=10,
        )
        resp.raise_for_status()
        data = resp.json()
        log.info("Đã đăng ký %s -> subject '%s' (id=%s)", filename, subject, data.get("id"))
        outcomes.append({"file": filename, "subject": subject, "status": "registered", "id": data.get("id")})
    return outcomes


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Kiểm tra và đăng ký Avro schema lên Schema Registry.")
    parser.add_argument("--registry-url", default="http://localhost:8085", help="URL Schema Registry")
    parser.add_argument("--dry-run", action="store_true", help="Chỉ kiểm tra hợp lệ cục bộ không gọi HTTP")
    args = parser.parse_args(argv)

    setup_logging("register-schemas")
    register_all(args.registry_url, dry_run=args.dry_run)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
