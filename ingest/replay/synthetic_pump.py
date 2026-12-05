"""
FILE: ingest/replay/synthetic_pump.py
THUỘC PHẦN: Người 2 – Tạo kịch bản bơm xả giả lập để kiểm thử & demo (Replay)

NÓ LÀM GÌ:
    Tự viết ra một "bộ phim giao dịch giả lập" hoàn chỉnh theo đúng định dạng CSV
    7 cột không tiêu đề của kho Binance Vision, gồm 3 hồi rõ rệt:
      - Hồi 1 – Bình yên (Baseline, mặc định 30 phút): chợ giao dịch đều đặn, giá
        nhấp nhô nhẹ quanh mốc gốc, bên mua và bên bán cân bằng (~50% mua chủ động).
      - Hồi 2 – Bơm giá (Pump, 5 phút): nhóm thao túng đồng loạt gom hàng khiến
        khối lượng vọt gấp ~30 lần bình thường, giá leo dốc +60%, và 90% số lệnh là
        lệnh mua chủ động (taker buy -> cột `is_buyer_maker = False`).
      - Hồi 3 – Xả hàng (Dump, 5 phút): nhóm tổ chức bán tháo chốt lời khiến ~85%
        lệnh là bán chủ động (`is_buyer_maker = True`) và giá sập mạnh về lại gần đáy.

VÌ SAO CẦN:
    - Giúp cả 5 thành viên chạy thử xuyên suốt toàn bộ dây chuyền (Replay -> Kafka ->
      Normalizer -> Detector -> MongoDB -> FastAPI -> Dashboard) hoàn toàn OFFLINE,
      không phụ thuộc mạng Internet hay kho dữ liệu bên ngoài.
    - Truyền cùng một `--seed` (mặc định `42`) luôn sinh ra đúng từng con số y hệt,
      rất lý tưởng cho kiểm thử tự động (`pytest`) và tập dượt demo.

ĐẦU VÀO / ĐẦU RA:
    - Đầu vào: mã cặp (`--symbol`, mặc định `PEPEUSDT`), giá khởi điểm, thời điểm bắt đầu,
               hạt giống ngẫu nhiên `--seed`.
    - Đầu ra : file `.csv` (hoặc tự nén thành `.zip` nếu đuôi file là `.zip`) đúng chuẩn
               7 cột của Binance Vision để đưa thẳng vào `replay_binance_vision.py`.

CÁCH CHẠY:
    # Sinh kịch bản chuẩn cho PEPEUSDT:
    python -m ingest.replay.synthetic_pump --symbol PEPEUSDT \
        --out data/synthetic/PEPEUSDT-trades-2026-11-16.csv --seed 42

    # Phát lại ngay kịch bản vừa tạo vào Kafka:
    python -m ingest.replay.replay_binance_vision \
        --input data/synthetic/PEPEUSDT-trades-2026-11-16.csv --speed 30

THUẬT NGỮ & BẪY CẦN NHỚ:
    Bẫy `is_buyer_maker` trong file CSV Binance:
        - Muốn tạo lệnh TAKER MUA (áp lực đẩy giá lên): phải ghi `is_buyer_maker = False`!
          (Vì người bán đặt lệnh chờ sẵn làm maker, còn người mua lao vào khớp làm taker).
        - Muốn tạo lệnh TAKER BÁN (xả hàng đạp giá xuống): phải ghi `is_buyer_maker = True`!
"""

from __future__ import annotations

import argparse
import csv
import io
import random
import zipfile
from dataclasses import dataclass
from pathlib import Path

from common.log import setup_logging
from common.timeutils import parse_iso_to_ms


@dataclass(frozen=True)
class PumpScenarioConfig:
    """Thông số điều khiển hình dáng kịch bản bơm xả giả lập."""

    symbol: str = "PEPEUSDT"
    start_iso: str = "2026-11-16T06:30:00Z"
    base_price: float = 0.00002000
    baseline_minutes: int = 30
    pump_minutes: int = 5
    dump_minutes: int = 5
    baseline_trades_per_min: int = 40
    # Trong pha pump: số lệnh mỗi phút tăng 6 lần và quy mô mỗi lệnh tăng 5 lần => tổng volume ~x30!
    pump_trade_rate_mult: int = 6
    pump_order_size_mult: float = 5.0
    pump_price_gain_pct: float = 60.0
    pump_taker_buy_prob: float = 0.90
    # Trong pha dump: bán tháo ồ ạt khiến giá rơi sâu trở lại.
    dump_trade_rate_mult: int = 5
    dump_order_size_mult: float = 4.0
    dump_end_gain_pct: float = 5.0   # kết thúc pha dump chỉ còn cao hơn giá gốc ~5% (tức sập ~34% từ đỉnh +60%)
    dump_taker_buy_prob: float = 0.15
    baseline_order_usd: float = 100.0
    start_trade_id: int = 500_000_001
    use_microseconds: bool = True    # mặc định ghi 16 chữ số µs giống định dạng Binance từ 2025+
    seed: int = 42


def generate_synthetic_pump_rows(cfg: PumpScenarioConfig) -> list[list[str]]:
    """Sinh toàn bộ danh sách dòng CSV 7 cột `[trade_id, price, qty, quote_qty, time, is_buyer_maker, is_best_match]`."""
    rng = random.Random(cfg.seed)
    start_ms = parse_iso_to_ms(cfg.start_iso)
    ts_mult = 1_000 if cfg.use_microseconds else 1

    rows: list[list[str]] = []
    trade_id = cfg.start_trade_id
    peak_price = cfg.base_price * (1.0 + cfg.pump_price_gain_pct / 100.0)
    dump_end_price = cfg.base_price * (1.0 + cfg.dump_end_gain_pct / 100.0)

    def _emit_minute(
        minute_idx: int,
        n_trades: int,
        p_start: float,
        p_end: float,
        order_usd_mean: float,
        taker_buy_prob: float,
        noise_pct: float,
    ) -> None:
        nonlocal trade_id
        minute_start_ms = start_ms + minute_idx * 60_000
        # Rải đều kèm nhiễu nhỏ rồi sắp xếp tăng dần để thời gian trong phút hoàn toàn tự nhiên.
        offsets_ms = sorted(rng.randint(50, 59_950) for _ in range(n_trades))
        for i, off_ms in enumerate(offsets_ms):
            frac = (i + 1) / max(1, n_trades)
            trend_price = p_start + (p_end - p_start) * frac
            jitter = 1.0 + rng.uniform(-noise_pct, noise_pct)
            price = max(1e-12, trend_price * jitter)

            # Khối lượng xoay quanh `order_usd_mean` (±25%) để giống người giao dịch thật nhưng vẫn giữ trung bình chuẩn.
            usd_val = order_usd_mean * rng.uniform(0.75, 1.25)
            qty = usd_val / price
            quote_qty = price * qty

            is_taker_buy = rng.random() < taker_buy_prob
            # BẪY BINANCE: Taker mua chủ động <=> người mua KHÔNG phải maker (`is_buyer_maker = False`).
            is_buyer_maker = not is_taker_buy

            event_ms = minute_start_ms + off_ms
            raw_time = event_ms * ts_mult

            rows.append(
                [
                    str(trade_id),
                    f"{price:.8f}",
                    f"{qty:.4f}",
                    f"{quote_qty:.6f}",
                    str(raw_time),
                    str(is_buyer_maker),
                    "True",
                ]
            )
            trade_id += 1

    # 1. Pha Baseline: thị trường đi ngang bình lặng
    cur_price = cfg.base_price
    for m in range(cfg.baseline_minutes):
        next_price = cfg.base_price * (1.0 + rng.uniform(-0.008, 0.008))
        _emit_minute(
            minute_idx=m,
            n_trades=cfg.baseline_trades_per_min,
            p_start=cur_price,
            p_end=next_price,
            order_usd_mean=cfg.baseline_order_usd,
            taker_buy_prob=0.50,
            noise_pct=0.002,
        )
        cur_price = next_price

    # 2. Pha Pump: khối lượng bùng nổ ~x30, giá leo lên `peak_price` (+60%), ~90% lệnh mua chủ động
    pump_start_price = cur_price
    for step in range(cfg.pump_minutes):
        m = cfg.baseline_minutes + step
        p0 = pump_start_price + (peak_price - pump_start_price) * (step / max(1, cfg.pump_minutes))
        p1 = pump_start_price + (peak_price - pump_start_price) * ((step + 1) / max(1, cfg.pump_minutes))
        _emit_minute(
            minute_idx=m,
            n_trades=cfg.baseline_trades_per_min * cfg.pump_trade_rate_mult,
            p_start=p0,
            p_end=p1,
            order_usd_mean=cfg.baseline_order_usd * cfg.pump_order_size_mult,
            taker_buy_prob=cfg.pump_taker_buy_prob,
            noise_pct=0.004,
        )

    # 3. Pha Dump: xả hàng dồn dập từ `peak_price` rơi về `dump_end_price`
    for step in range(cfg.dump_minutes):
        m = cfg.baseline_minutes + cfg.pump_minutes + step
        p0 = peak_price + (dump_end_price - peak_price) * (step / max(1, cfg.dump_minutes))
        p1 = peak_price + (dump_end_price - peak_price) * ((step + 1) / max(1, cfg.dump_minutes))
        _emit_minute(
            minute_idx=m,
            n_trades=cfg.baseline_trades_per_min * cfg.dump_trade_rate_mult,
            p_start=p0,
            p_end=p1,
            order_usd_mean=cfg.baseline_order_usd * cfg.dump_order_size_mult,
            taker_buy_prob=cfg.dump_taker_buy_prob,
            noise_pct=0.005,
        )

    return rows


def write_synthetic_pump_file(out_path: Path, cfg: PumpScenarioConfig) -> int:
    """Ghi kịch bản giả lập ra file `.csv` hoặc `.zip` (không có dòng header, đúng chuẩn Binance Vision)."""
    rows = generate_synthetic_pump_rows(cfg)
    out_path.parent.mkdir(parents=True, exist_ok=True)

    if out_path.suffix.lower() == ".zip":
        buf = io.StringIO()
        writer = csv.writer(buf, lineterminator="\n")
        writer.writerows(rows)
        csv_inner_name = out_path.with_suffix(".csv").name
        with zipfile.ZipFile(out_path, "w", compression=zipfile.ZIP_DEFLATED) as zf:
            zf.writestr(csv_inner_name, buf.getvalue())
    else:
        with out_path.open("w", encoding="utf-8", newline="") as fh:
            writer = csv.writer(fh, lineterminator="\n")
            writer.writerows(rows)

    return len(rows)


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Sinh file CSV/ZIP giả lập kịch bản pump-and-dump chuẩn định dạng Binance Vision."
    )
    parser.add_argument("--symbol", type=str, default="PEPEUSDT", help="Mã cặp Binance (mặc định: PEPEUSDT)")
    parser.add_argument(
        "--out",
        type=str,
        default="data/synthetic/PEPEUSDT-trades-2026-11-16.csv",
        help="Đường dẫn file .csv hoặc .zip đầu ra",
    )
    parser.add_argument(
        "--start-iso",
        type=str,
        default="2026-11-16T06:30:00Z",
        help="Mốc thời gian bắt đầu kịch bản (ISO UTC)",
    )
    parser.add_argument("--base-price", type=float, default=0.00002000, help="Giá cơ sở ban đầu")
    parser.add_argument("--baseline-minutes", type=int, default=30, help="Số phút giai đoạn bình thường")
    parser.add_argument("--pump-minutes", type=int, default=5, help="Số phút giai đoạn bơm giá (pump)")
    parser.add_argument("--dump-minutes", type=int, default=5, help="Số phút giai đoạn xả hàng (dump)")
    parser.add_argument("--seed", type=int, default=42, help="Hạt giống ngẫu nhiên để tái lập kết quả 100%%")
    args = parser.parse_args()

    log = setup_logging("synthetic-pump")
    cfg = PumpScenarioConfig(
        symbol=args.symbol.upper(),
        start_iso=args.start_iso,
        base_price=args.base_price,
        baseline_minutes=args.baseline_minutes,
        pump_minutes=args.pump_minutes,
        dump_minutes=args.dump_minutes,
        seed=args.seed,
    )
    out_path = Path(args.out)
    count = write_synthetic_pump_file(out_path, cfg)
    log.info(
        "Đã tạo kịch bản pump giả lập cho %s tại %s (%d giao dịch, seed=%d).",
        cfg.symbol,
        out_path,
        count,
        cfg.seed,
    )


if __name__ == "__main__":
    main()
