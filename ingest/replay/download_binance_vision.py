"""
FILE: ingest/replay/download_binance_vision.py
THUỘC PHẦN: Người 2 – Tải dữ liệu lịch sử để thử nghiệm & phát lại (Replay)

NÓ LÀM GÌ:
    Tải các file nén `.zip` chứa toàn bộ lịch sử khớp lệnh theo từng ngày từ kho
    lưu trữ công khai `https://data.binance.vision`, đồng thời tải file `.CHECKSUM`
    đi kèm để kiểm tra mã băm SHA-256 xem file có bị hỏng giữa đường truyền không.

    Hãy tưởng tượng việc này giống như tải bộ phim ghi hình camera an ninh của sàn
    Binance về máy và đối chiếu tem niêm phong trước khi đưa vào đầu máy chiếu lại.

VÌ SAO CẦN:
    - Ở giai đoạn P0 (khởi động), nhóm cần tải nhanh 1 ngày dữ liệu để khảo sát mà
      chưa cần dựng xong cụm Airflow đồ sộ.
    - Khi phát triển trên máy cá nhân, bất kỳ thành viên nào cũng có thể tải đúng
      ngày xảy ra một vụ pump trong bộ nhãn D4 để chạy thử Normalizer và Detector.

ĐẦU VÀO / ĐẦU RA:
    - Đầu vào: tên cặp Binance (ví dụ `PEPEUSDT`), ngày hoặc khoảng ngày (`YYYY-MM-DD`).
    - Đầu ra : các file lưu tại
      `<out_dir>/trades/symbol=<SYM>/date=<YYYY-MM-DD>/<SYM>-trades-<YYYY-MM-DD>.zip`
      (kèm file `.zip.CHECKSUM`).

CÁCH CHẠY:
    # Tải 1 ngày giao dịch của PEPEUSDT:
    python -m ingest.replay.download_binance_vision --symbols PEPEUSDT --date 2024-11-14

    # Tải nhiều ngày cho nhiều cặp:
    python -m ingest.replay.download_binance_vision --symbols PEPEUSDT,BTCUSDT --start-date 2024-11-13 --end-date 2024-11-15

THUẬT NGỮ & BẪY CẦN NHỚ:
    SHA-256 Checksum = "dấu vân tay" 64 ký tự của file; lệch dù chỉ 1 bit là dấu vân tay
                       khác hẳn ngay, giúp phát hiện file tải dở dang.
    Bẫy ngày khuyết  = một số coin mới niêm yết chưa có dữ liệu ở ngày quá khứ (HTTP 404).
                       Công cụ sẽ ghi cảnh báo rõ ràng và bỏ qua ngày đó thay vì sập.
"""

from __future__ import annotations

import argparse
import hashlib
from datetime import date, datetime, timedelta
from pathlib import Path

import httpx

from common.log import setup_logging

BINANCE_VISION_BASE = "https://data.binance.vision/data/spot/daily/trades"


def iter_dates(start_str: str, end_str: str) -> list[str]:
    """Sinh danh sách chuỗi ngày `YYYY-MM-DD` từ `start_str` tới `end_str` (bao gồm cả hai đầu)."""
    d_start = datetime.strptime(start_str, "%Y-%m-%d").date()
    d_end = datetime.strptime(end_str, "%Y-%m-%d").date()
    if d_end < d_start:
        raise ValueError(f"Ngày kết thúc ({end_str}) nhỏ hơn ngày bắt đầu ({start_str}).")
    days: list[str] = []
    cur: date = d_start
    while cur <= d_end:
        days.append(cur.strftime("%Y-%m-%d"))
        cur += timedelta(days=1)
    return days


def sha256_of_file(path: Path) -> str:
    """Tính mã băm SHA-256 của file theo từng khối 1 MB để không tốn RAM với file lớn."""
    digest = hashlib.sha256()
    with path.open("rb") as fh:
        while True:
            chunk = fh.read(1024 * 1024)
            if not chunk:
                break
            digest.update(chunk)
    return digest.hexdigest().lower()


def parse_checksum_text(text: str) -> str:
    """Tách chuỗi hex SHA-256 ở cột đầu tiên của file `.CHECKSUM` Binance."""
    parts = text.strip().split()
    if not parts or len(parts[0]) != 64:
        raise ValueError(f"Nội dung file CHECKSUM không hợp lệ: {text!r}")
    return parts[0].lower()


def build_trade_zip_url(symbol: str, day_str: str, base_url: str = BINANCE_VISION_BASE) -> str:
    """Ghép URL chuẩn của kho Binance Vision cho lịch sử trades theo ngày."""
    sym = symbol.upper()
    return f"{base_url.rstrip('/')}/{sym}/{sym}-trades-{day_str}.zip"


def download_one_day(
    client: httpx.Client,
    symbol: str,
    day_str: str,
    out_root: Path,
    *,
    verify_checksum: bool = True,
    log=None,
) -> Path | None:
    """Tải và kiểm tra checksum một ngày dữ liệu của `symbol`. Trả về đường dẫn `.zip` (hoặc `None` nếu 404)."""
    sym = symbol.upper()
    dest_dir = out_root / "trades" / f"symbol={sym}" / f"date={day_str}"
    zip_name = f"{sym}-trades-{day_str}.zip"
    zip_path = dest_dir / zip_name
    chk_path = dest_dir / f"{zip_name}.CHECKSUM"
    zip_url = build_trade_zip_url(sym, day_str)
    chk_url = f"{zip_url}.CHECKSUM"

    # Chạy luỹ tiến (incremental): nếu đã có file và khớp checksum thì không tải lại.
    if zip_path.exists():
        if not verify_checksum:
            if log:
                log.info("Đã có sẵn %s (bỏ qua tải lại).", zip_path)
            return zip_path
        if chk_path.exists():
            expected = parse_checksum_text(chk_path.read_text(encoding="utf-8"))
            if sha256_of_file(zip_path) == expected:
                if log:
                    log.info("Đã có sẵn và khớp SHA-256: %s", zip_path)
                return zip_path

    dest_dir.mkdir(parents=True, exist_ok=True)
    tmp_path = dest_dir / f"{zip_name}.part"

    if log:
        log.info("Đang tải %s ...", zip_url)

    with client.stream("GET", zip_url) as resp:
        if resp.status_code == 404:
            if log:
                log.warning("Không tìm thấy dữ liệu trên Binance Vision (HTTP 404): %s", zip_url)
            return None
        resp.raise_for_status()
        with tmp_path.open("wb") as fh:
            for chunk in resp.iter_bytes(chunk_size=1024 * 256):
                fh.write(chunk)

    if verify_checksum:
        chk_resp = client.get(chk_url)
        chk_resp.raise_for_status()
        chk_text = chk_resp.text
        expected_hash = parse_checksum_text(chk_text)
        actual_hash = sha256_of_file(tmp_path)
        if actual_hash != expected_hash:
            tmp_path.unlink(missing_ok=True)
            raise RuntimeError(
                f"Sai lệch SHA-256 cho {zip_name}: kỳ vọng {expected_hash}, thực tế {actual_hash}"
            )
        chk_path.write_text(chk_text, encoding="utf-8")

    tmp_path.replace(zip_path)
    if log:
        size_mb = zip_path.stat().st_size / (1024 * 1024)
        log.info("Hoàn tất %s (%.2f MB, checksum OK).", zip_path, size_mb)
    return zip_path


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Tải file lịch sử giao dịch theo ngày từ data.binance.vision kèm xác thực SHA-256."
    )
    parser.add_argument(
        "--symbols",
        type=str,
        required=True,
        help="Danh sách mã cặp Binance cách nhau bởi dấu phẩy, ví dụ: PEPEUSDT,BTCUSDT",
    )
    parser.add_argument("--date", type=str, default="", help="Một ngày duy nhất dạng YYYY-MM-DD")
    parser.add_argument("--start-date", type=str, default="", help="Ngày bắt đầu dạng YYYY-MM-DD")
    parser.add_argument("--end-date", type=str, default="", help="Ngày kết thúc dạng YYYY-MM-DD")
    parser.add_argument(
        "--out-dir",
        type=str,
        default="data/binance_vision",
        help="Thư mục gốc lưu dữ liệu tải về (mặc định: data/binance_vision)",
    )
    parser.add_argument(
        "--skip-checksum",
        action="store_true",
        help="Bỏ qua bước đối chiếu file .CHECKSUM (mặc định luôn kiểm tra).",
    )
    args = parser.parse_args()

    log = setup_logging("download-binance-vision")

    if args.date:
        dates = [args.date]
    elif args.start_date and args.end_date:
        dates = iter_dates(args.start_date, args.end_date)
    elif args.start_date:
        dates = [args.start_date]
    else:
        parser.error("Cần truyền `--date YYYY-MM-DD` hoặc cặp `--start-date` / `--end-date`.")
        return

    symbols = [s.strip().upper() for s in args.symbols.split(",") if s.strip()]
    out_root = Path(args.out_dir)

    downloaded = 0
    missing = 0
    with httpx.Client(timeout=60.0, follow_redirects=True) as client:
        for sym in symbols:
            for day_str in dates:
                result = download_one_day(
                    client,
                    sym,
                    day_str,
                    out_root,
                    verify_checksum=not args.skip_checksum,
                    log=log,
                )
                if result is not None:
                    downloaded += 1
                else:
                    missing += 1

    log.info("Tổng kết tải Binance Vision: thành công=%d file, không có trên kho (404)=%d.", downloaded, missing)


if __name__ == "__main__":
    main()
