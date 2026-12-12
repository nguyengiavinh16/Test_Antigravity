"""
FILE: ingest/replay/replay_binance_vision.py
THUỘC PHẦN: Người 2 – Phát lại dữ liệu lịch sử vào luồng thời gian thực (Replay)

NÓ LÀM GÌ:
    Hãy hình dung file CSV lịch sử của Binance giống như một cuộn băng ghi âm các
    giao dịch đã xảy ra trong quá khứ. Chương trình này là "đầu máy phát băng":
      1. Mở một hoặc nhiều file `.csv` / `.zip` trên ổ cứng HOẶC kéo trực tiếp từ
         kho MinIO tầng Bronze (`bronze/binance_vision/trades/symbol=X/date=D/`).
      2. Hóa trang từng dòng CSV thành bản tin JSON y hệt định dạng WebSocket sống
         của Binance (`e, E, s, t, p, q, T, m, M`).
      3. Bọc vào `RawEnvelope` với dấu đóng `channel="trade"` và `collector_id="replay"`
         (để Normalizer biết đây là dữ liệu phát lại, đánh dấu `source_mode="replay"`).
      4. Trộn nhiều file lại theo ĐÚNG THỨ TỰ THỜI GIAN bằng hàng đợi ưu tiên (`heapq.merge`)
         và điều tiết nhịp gửi theo hệ số tốc độ `--speed` (x1 là đúng tốc độ thật,
         x10 là tua nhanh gấp 10 lần, `0` là bắn tối đa không nghỉ để stress-test).

VÌ SAO CẦN:
    - Kiểm chứng hệ thống trên các vụ pump-and-dump có thật trong quá khứ (bộ nhãn D4).
    - Chạy trình diễn (demo) trực tiếp trước giảng viên: chỉ mất 30 giây tua nhanh x10
      là thấy cảnh báo `PUMP_SUSPECTED` nhảy lên Dashboard!
    - Đo thông lượng chịu tải tối đa (msg/s) của Normalizer và Detector khi đặt `--speed 0`.

ĐẦU VÀO / ĐẦU RA:
    - Đầu vào:
        + Đường dẫn cục bộ (`--input`): file `.csv`, `.zip` hoặc thư mục chứa nhiều file.
        + Hoặc kho MinIO (`--minio` kèm `--symbols` và `--date` / `--start-date`..`--end-date`).
    - Đầu ra : các phong bì `RawEnvelope` gửi vào Kafka topic `raw.trades.binance`
               (hoặc in ra màn hình nếu bật `--stdout`).

CÁCH CHẠY:
    # Phát lại file kịch bản giả lập với tốc độ gấp 10 lần thời gian thực:
    python -m ingest.replay.replay_binance_vision --input data/synthetic/pepe_pump.csv --speed 10

    # Bắn hết tốc lực (stress test) từ file tải về của Binance Vision trong khung giờ cụ thể:
    python -m ingest.replay.replay_binance_vision --input data/binance_vision --speed 0 \
        --from 2024-11-14T07:00:00Z --to 2024-11-14T08:00:00Z

    # Phát lại trực tiếp từ MinIO Bronze:
    python -m ingest.replay.replay_binance_vision --minio --symbols PEPEUSDT --date 2024-11-14 --speed 20

THUẬT NGỮ & BẪY CẦN NHỚ:
    Bẫy không có dòng tiêu đề (no-header CSV):
        File gốc từ `data.binance.vision` nhảy vào số liệu ngay dòng 1, KHÔNG có tên cột!
        Thứ tự 7 cột cố định là:
            0: trade_id | 1: price | 2: qty | 3: quote_qty | 4: time | 5: is_buyer_maker | 6: is_best_match
        Tuy nhiên nếu ai tự xuất CSV có dòng tiêu đề chữ ở đầu, hàm parse vẫn tự nhận biết và bỏ qua êm ái.
    Bẫy đổi đơn vị thời gian ms -> µs (từ 01/01/2025):
        Trước 2025 cột `time` có 13 chữ số (mili giây); từ 2025 Binance đổi sang 16 chữ số
        (micro giây). Ta luôn đi qua `common.timeutils.to_epoch_ms` để đưa hết về mili giây chuẩn!
"""

from __future__ import annotations

import argparse
import csv
import heapq
import io
import json
import re
import tempfile
import time
import zipfile
from pathlib import Path
from typing import Any, Iterator, Sequence

from common import topics
from common.config import settings
from common.kafka_io import make_producer, produce_json
from common.log import setup_logging
from common.schemas import RawEnvelope
from common.timeutils import now_ms, parse_iso_to_ms, to_epoch_ms
from ingest.replay.download_binance_vision import iter_dates

_SYMBOL_IN_PATH_RE = re.compile(r"symbol=([A-Za-z0-9]+)", re.IGNORECASE)
_SYMBOL_IN_FILENAME_RE = re.compile(r"^([A-Za-z0-9]+)-trades-\d{4}-\d{2}-\d{2}", re.IGNORECASE)


def parse_bool_str(val: str) -> bool:
    """Đổi chuỗi `'true'`/`'True'`/`'1'` trong CSV thành kiểu `bool` của Python."""
    return val.strip().lower() in ("true", "1", "t", "yes")


def parse_time_bound(raw: str | None) -> int | None:
    """Đổi mốc lọc `--from` / `--to` (hỗ trợ cả chuỗi ISO-8601 lẫn con số epoch) sang epoch ms."""
    if not raw:
        return None
    text = raw.strip()
    if text.isdigit():
        return to_epoch_ms(text)
    return parse_iso_to_ms(text)


def infer_symbol_from_path(path: Path, explicit_symbol: str | None = None) -> str:
    """Đoán mã cặp gốc của Binance (ví dụ `PEPEUSDT`) từ tham số hoặc tên đường dẫn/tên file."""
    if explicit_symbol:
        return explicit_symbol.strip().upper()
    m_dir = _SYMBOL_IN_PATH_RE.search(str(path))
    if m_dir:
        return m_dir.group(1).upper()
    m_name = _SYMBOL_IN_FILENAME_RE.match(path.name)
    if m_name:
        return m_name.group(1).upper()
    raise ValueError(
        f"Không tự suy ra được tên symbol từ đường dẫn '{path}'. Hãy truyền thêm `--symbol <SYM>`."
    )


def parse_binance_csv_row(row: Sequence[str], symbol: str) -> tuple[int, int, dict[str, Any]] | None:
    """Biến 1 dòng CSV 7 cột của Binance thành bộ `(event_ts_ms, trade_id, binance_ws_payload)`.

    Trả về `None` nếu dòng trống hoặc là dòng tiêu đề chữ (header).
    """
    if not row or len(row) < 6:
        return None

    first_col = row[0].strip()
    if not first_col or not first_col[0].isdigit():
        # Bỏ qua dòng tiêu đề nếu có (ví dụ: "trade_id,price,qty,...").
        return None

    trade_id = int(first_col)
    price_str = row[1].strip()
    qty_str = row[2].strip()
    # row[3] là quote_qty, payload WS gốc của Binance không gửi trường này nên Normalizer tự nhân p*q.
    # BẪY ĐƠN VỊ THỜI GIAN: dùng `to_epoch_ms` xử lý trơn tru cả ms (13 số) và µs (16 số từ 2025).
    ts_ms = to_epoch_ms(row[4].strip())
    is_buyer_maker = parse_bool_str(row[5])
    is_best_match = parse_bool_str(row[6]) if len(row) >= 7 else True

    payload: dict[str, Any] = {
        "e": "trade",
        "E": ts_ms,
        "s": symbol.upper(),
        "t": trade_id,
        "p": price_str,
        "q": qty_str,
        "T": ts_ms,
        "m": is_buyer_maker,
        "M": is_best_match,
    }
    return ts_ms, trade_id, payload


def iter_trades_from_text_stream(
    text_stream: io.TextIOBase | Iterator[str],
    symbol: str,
    *,
    from_ms: int | None = None,
    to_ms: int | None = None,
) -> Iterator[tuple[int, int, str, dict[str, Any]]]:
    """Đọc tuần tự từng dòng CSV và trả về `(event_ts_ms, trade_id, symbol, payload)` trong khung giờ."""
    sym = symbol.upper()
    reader = csv.reader(text_stream)
    for row in reader:
        parsed = parse_binance_csv_row(row, sym)
        if parsed is None:
            continue
        ts_ms, trade_id, payload = parsed
        if from_ms is not None and ts_ms < from_ms:
            continue
        if to_ms is not None and ts_ms > to_ms:
            # Vì file lịch sử Binance vốn tăng dần theo thời gian, có thể dừng sớm nếu đã vượt mốc `to_ms`.
            # Tuy nhiên đôi khi vài mili-giây cạnh nhau hơi lộn xộn nhỏ, nên dùng `continue` an toàn tuyệt đối.
            continue
        yield ts_ms, trade_id, sym, payload


def iter_trades_from_file(
    path: Path,
    *,
    explicit_symbol: str | None = None,
    from_ms: int | None = None,
    to_ms: int | None = None,
) -> Iterator[tuple[int, int, str, dict[str, Any]]]:
    """Mở một file `.csv` hoặc `.zip` (chứa `.csv` bên trong) và đọc dòng chảy giao dịch."""
    sym = infer_symbol_from_path(path, explicit_symbol)
    suffix = path.suffix.lower()
    if suffix == ".zip":
        with zipfile.ZipFile(path, "r") as zf:
            csv_names = sorted(n for n in zf.namelist() if n.lower().endswith(".csv"))
            for name in csv_names:
                with zf.open(name, "r") as raw_member:
                    wrapper = io.TextIOWrapper(raw_member, encoding="utf-8")
                    yield from iter_trades_from_text_stream(wrapper, sym, from_ms=from_ms, to_ms=to_ms)
    else:
        with path.open("r", encoding="utf-8", newline="") as fh:
            yield from iter_trades_from_text_stream(fh, sym, from_ms=from_ms, to_ms=to_ms)


def discover_local_files(inputs: Sequence[str | Path]) -> list[Path]:
    """Tìm tất cả file `.csv` và `.zip` từ danh sách file/thư mục đầu vào, sắp xếp theo tên."""
    found: list[Path] = []
    for raw in inputs:
        p = Path(raw)
        if p.is_file():
            found.append(p)
        elif p.is_dir():
            for ext in ("*.zip", "*.csv"):
                found.extend(sorted(p.rglob(ext)))
        else:
            raise FileNotFoundError(f"Không tìm thấy đường dẫn đầu vào: {p}")
    # Khử trùng đường dẫn giữ nguyên thứ tự để không đọc cùng một file hai lần.
    unique: list[Path] = []
    seen: set[Path] = set()
    for p in sorted(found):
        resolved = p.resolve()
        if resolved not in seen:
            seen.add(resolved)
            unique.append(p)
    return unique


def download_minio_files_to_temp(
    symbols: Sequence[str],
    dates: Sequence[str],
    temp_dir: Path,
    log=None,
) -> list[Path]:
    """Tải các file từ MinIO `bronze/binance_vision/trades/symbol=X/date=D/` về thư mục tạm để phát lại."""
    import boto3

    s3 = boto3.client(
        "s3",
        endpoint_url=settings.s3_endpoint,
        aws_access_key_id=settings.s3_access_key,
        aws_secret_access_key=settings.s3_secret_key,
        region_name=settings.s3_region,
    )
    local_files: list[Path] = []
    for sym in symbols:
        sym_up = sym.upper()
        for d in dates:
            prefix = f"binance_vision/trades/symbol={sym_up}/date={d}/"
            resp = s3.list_objects_v2(Bucket=settings.bronze_bucket, Prefix=prefix)
            for obj in resp.get("Contents", []):
                key: str = obj["Key"]
                if not (key.lower().endswith(".zip") or key.lower().endswith(".csv")):
                    continue
                target_dir = temp_dir / f"symbol={sym_up}" / f"date={d}"
                target_dir.mkdir(parents=True, exist_ok=True)
                target_file = target_dir / Path(key).name
                if log:
                    log.info("Đang kéo từ MinIO s3://%s/%s ...", settings.bronze_bucket, key)
                s3.download_file(settings.bronze_bucket, key, str(target_file))
                local_files.append(target_file)
    return sorted(local_files)


def build_replay_envelope(payload: dict[str, Any], ingest_ts_ms: int | None = None) -> RawEnvelope:
    """Đóng gói giao dịch lịch sử thành `RawEnvelope` mang nhãn `collector_id='replay'`."""
    return RawEnvelope(
        source="binance",
        payload=payload,
        channel="trade",
        ingest_ts_ms=ingest_ts_ms if ingest_ts_ms is not None else now_ms(),
        collector_id="replay",
    )


def merge_replay_streams(
    files: Sequence[Path],
    *,
    explicit_symbol: str | None = None,
    from_ms: int | None = None,
    to_ms: int | None = None,
) -> Iterator[tuple[int, int, str, dict[str, Any]]]:
    """Trộn nhiều file lịch sử (nhiều ngày / nhiều coin) theo đúng thứ tự thời gian `(ts_ms, trade_id)`."""
    streams = [
        iter_trades_from_file(path, explicit_symbol=explicit_symbol, from_ms=from_ms, to_ms=to_ms)
        for path in files
    ]
    return heapq.merge(*streams, key=lambda item: (item[0], item[1]))


def run_replay(
    files: Sequence[Path],
    *,
    explicit_symbol: str | None = None,
    speed: float = 0.0,
    from_ms: int | None = None,
    to_ms: int | None = None,
    stdout_mode: bool = False,
    limit: int | None = None,
    max_sleep_s: float = 5.0,
) -> int:
    """Chạy luồng phát lại từ danh sách `files`. Trả về tổng số giao dịch đã phát."""
    log = setup_logging("replay-binance-vision")
    if not files:
        log.warning("Không có file dữ liệu nào để phát lại.")
        return 0

    topic = topics.raw_trades("binance")
    producer = None if stdout_mode else make_producer()

    merged = merge_replay_streams(
        files,
        explicit_symbol=explicit_symbol,
        from_ms=from_ms,
        to_ms=to_ms,
    )

    first_event_ms: int | None = None
    wall_start: float = 0.0
    total_sent = 0
    started_wall = time.monotonic()

    try:
        for ts_ms, _trade_id, sym, payload in merged:
            if first_event_ms is None:
                first_event_ms = ts_ms
                wall_start = time.monotonic()

            if speed > 0:
                target_elapsed_s = (ts_ms - first_event_ms) / 1000.0 / speed
                actual_elapsed_s = time.monotonic() - wall_start
                wait_s = target_elapsed_s - actual_elapsed_s
                if wait_s > 0.002:
                    if wait_s > max_sleep_s:
                        # Nếu giữa 2 lệnh ở coin thanh khoản thấp cách nhau quá lâu, giới hạn giấc ngủ
                        # và dịch mốc wall_start để buổi demo không bị đứng hình hàng phút.
                        wall_start -= wait_s - max_sleep_s
                        wait_s = max_sleep_s
                    time.sleep(wait_s)

            envelope = build_replay_envelope(payload)
            if stdout_mode:
                print(json.dumps(envelope.to_dict(), ensure_ascii=False), flush=True)
            else:
                produce_json(producer, topic, value=envelope, key=sym)

            total_sent += 1
            if total_sent % 10_000 == 0:
                elapsed = max(0.001, time.monotonic() - started_wall)
                log.info("Đã phát %d bản ghi (%.0f msg/s)...", total_sent, total_sent / elapsed)

            if limit is not None and total_sent >= limit:
                break
    finally:
        if producer is not None:
            producer.flush(15.0)

    elapsed = max(0.001, time.monotonic() - started_wall)
    log.info(
        "Hoàn tất phát lại %d giao dịch từ %d file trong %.2fs (trung bình %.0f msg/s).",
        total_sent,
        len(files),
        elapsed,
        total_sent / elapsed,
    )
    return total_sent


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Phát lại lịch sử giao dịch Binance Vision (CSV/ZIP hoặc MinIO) vào Kafka raw.trades.binance."
    )
    parser.add_argument(
        "--input",
        nargs="*",
        default=[],
        help="Một hoặc nhiều đường dẫn file .csv/.zip hoặc thư mục trên máy.",
    )
    parser.add_argument(
        "--minio",
        action="store_true",
        help="Đọc file lịch sử trực tiếp từ kho MinIO tầng Bronze thay vì ổ đĩa máy cá nhân.",
    )
    parser.add_argument(
        "--symbol",
        type=str,
        default="",
        help="Ghi đè mã cặp (dùng khi tên file CSV không có dạng <SYM>-trades-YYYY-MM-DD).",
    )
    parser.add_argument(
        "--symbols",
        type=str,
        default="",
        help="Danh sách mã cặp khi kéo từ `--minio` (ví dụ PEPEUSDT,BTCUSDT).",
    )
    parser.add_argument("--date", type=str, default="", help="Một ngày YYYY-MM-DD khi dùng `--minio`.")
    parser.add_argument("--start-date", type=str, default="", help="Ngày bắt đầu YYYY-MM-DD khi dùng `--minio`.")
    parser.add_argument("--end-date", type=str, default="", help="Ngày kết thúc YYYY-MM-DD khi dùng `--minio`.")
    parser.add_argument(
        "--speed",
        type=float,
        default=10.0,
        help="Hệ số tốc độ phát lại: 1 = tốc độ thật, 10 = nhanh gấp 10 lần, 0 = nhanh hết cỡ không nghỉ.",
    )
    parser.add_argument(
        "--from",
        dest="from_ts",
        type=str,
        default="",
        help="Chỉ phát các giao dịch từ mốc thời gian này (ISO UTC hoặc epoch ms).",
    )
    parser.add_argument(
        "--to",
        dest="to_ts",
        type=str,
        default="",
        help="Chỉ phát các giao dịch tới mốc thời gian này (ISO UTC hoặc epoch ms).",
    )
    parser.add_argument("--limit", type=int, default=None, help="Giới hạn tổng số giao dịch phát ra.")
    parser.add_argument(
        "--stdout",
        action="store_true",
        help="In thẳng JSON RawEnvelope ra màn hình thay vì đẩy vào Kafka.",
    )
    args = parser.parse_args()

    from_ms = parse_time_bound(args.from_ts)
    to_ms = parse_time_bound(args.to_ts)
    explicit_symbol = args.symbol.strip().upper() if args.symbol else None

    if args.minio:
        syms = [s.strip().upper() for s in (args.symbols or args.symbol).split(",") if s.strip()]
        if not syms:
            parser.error("Khi bật `--minio`, cần truyền `--symbols PEPEUSDT,...`.")
            return
        if args.date:
            dates = [args.date]
        elif args.start_date and args.end_date:
            dates = iter_dates(args.start_date, args.end_date)
        elif args.start_date:
            dates = [args.start_date]
        else:
            parser.error("Khi bật `--minio`, cần truyền `--date` hoặc `--start-date`/`--end-date`.")
            return

        log = setup_logging("replay-binance-vision")
        with tempfile.TemporaryDirectory(prefix="cg_replay_") as tmp:
            files = download_minio_files_to_temp(syms, dates, Path(tmp), log=log)
            run_replay(
                files,
                explicit_symbol=explicit_symbol,
                speed=args.speed,
                from_ms=from_ms,
                to_ms=to_ms,
                stdout_mode=args.stdout,
                limit=args.limit,
            )
    else:
        if not args.input:
            parser.error("Hãy cung cấp `--input <đường_dẫn>` hoặc bật chế độ `--minio`.")
            return
        files = discover_local_files(args.input)
        run_replay(
            files,
            explicit_symbol=explicit_symbol,
            speed=args.speed,
            from_ms=from_ms,
            to_ms=to_ms,
            stdout_mode=args.stdout,
            limit=args.limit,
        )


if __name__ == "__main__":
    main()
