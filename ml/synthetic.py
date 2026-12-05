"""
FILE: ml/synthetic.py
THUỘC PHẦN: Người 5 – ML, Serving & Evaluation (Dữ liệu giả lập tất định)

NÓ LÀM GÌ:
    Tạo ra một bảng dữ liệu đặc trưng theo từng phút (`DataFrame`) có gắn nhãn
    `label` (0 = bình thường, 1 = đang bị bơm giá pump-and-dump) hoàn toàn tất định
    (deterministic — chạy 100 lần với cùng `seed` đều ra đúng một kết quả y hệt).

    Hãy tưởng tượng phi công trước khi lái máy bay thật thì tập trong buồng lái mô
    phỏng: có gió êm (giao dịch bình thường), có nhiễu động giả (coin tăng nhẹ vì
    tin tức tốt — "ca khó dễ nhầm") và có bão thật (nhóm Telegram đồng loạt gom mua
    đẩy `volume_z`, `price_change_pct` và `taker_buy_ratio` tăng vọt).

VÌ SAO CẦN:
    1. Cho phép phát triển và chạy kiểm thử (`pytest`) toàn bộ pipeline huấn luyện
       Isolation Forest + XGBoost trên máy cá nhân hoàn toàn offline, không phải
       đợi cụm Spark/Iceberg tải xong hàng trăm GB lịch sử Binance.
    2. Tất định (`seed=42`) giúp kết quả kiểm thử ổn định, không lúc đậu lúc trượt.

ĐẦU VÀO / ĐẦU RA:
    - Đầu vào : số dòng `n_samples`, tỷ lệ vụ pump `pump_ratio`, hạt giống `seed`.
    - Đầu ra  : `pandas.DataFrame` có đầy đủ 6 cột `FEATURES` cùng `exchange`,
                `symbol`, `window_start`, `window_end`, `label`, `case_id`.

CÁCH CHẠY:
    python -m ml.synthetic --out data/ml/synthetic_features.parquet --rows 2000

THUẬT NGỮ:
    - Deterministic seed (hạt giống ngẫu nhiên cố định): khóa số giúp máy tính sinh
      dãy số "giả ngẫu nhiên" giống hệt nhau ở mọi máy.
    - Class imbalance (mất cân bằng lớp): ngoài đời thực, cứ 1.000 phút giao dịch
      mới có vài phút bị pump; mô phỏng giữ tỷ lệ nhỏ (~5–6%) để giống thực tế.
"""

from __future__ import annotations

import argparse
from datetime import datetime, timedelta, timezone
from pathlib import Path

import numpy as np
import pandas as pd

SYMBOLS = ("PEPE-USDT", "TURBO-USDT", "MEME-USDT", "FLOKI-USDT", "BONK-USDT")


def generate_synthetic_dataset(
    n_samples: int = 1500,
    pump_ratio: float = 0.06,
    seed: int = 42,
) -> pd.DataFrame:
    """Sinh tập dữ liệu cửa sổ 1 phút có thứ tự thời gian tăng dần và nhãn `label`."""
    if n_samples < 20:
        raise ValueError("n_samples phải >= 20 để đủ chia tập train/val/test.")
    if not (0.01 <= pump_ratio <= 0.5):
        raise ValueError("pump_ratio phải nằm trong khoảng [0.01, 0.5].")

    rng = np.random.default_rng(seed)
    n_pump = max(6, int(round(n_samples * pump_ratio)))
    n_normal = n_samples - n_pump

    # 1. Phút giao dịch bình thường (~90%) + một tỷ lệ nhỏ "tăng tự nhiên" (~4%)
    #    có volume cao nhưng mua/bán cân bằng để dạy XGBoost bớt báo nhầm hơn rule đơn giản.
    n_organic_spike = max(2, int(n_normal * 0.05))
    n_quiet = n_normal - n_organic_spike

    quiet_vol_z = rng.normal(loc=0.1, scale=1.0, size=n_quiet).clip(-2.5, 4.2)
    quiet_price_chg = rng.normal(loc=0.02, scale=1.3, size=n_quiet).clip(-8.0, 9.5)
    quiet_taker = rng.normal(loc=0.50, scale=0.09, size=n_quiet).clip(0.15, 0.82)
    quiet_trades = rng.integers(15, 260, size=n_quiet).astype(float)
    quiet_vol_usd = rng.lognormal(mean=8.6, sigma=0.75, size=n_quiet)
    quiet_entropy = rng.normal(loc=3.4, scale=0.45, size=n_quiet).clip(1.2, 5.0)

    # Đợt sóng tự nhiên (có tin tức): volume_z cao nhưng taker_buy_ratio trung tính (~0.52)
    org_vol_z = rng.uniform(4.5, 9.5, size=n_organic_spike)
    org_price_chg = rng.uniform(5.0, 14.0, size=n_organic_spike)
    org_taker = rng.uniform(0.45, 0.63, size=n_organic_spike)
    org_trades = rng.integers(300, 900, size=n_organic_spike).astype(float)
    org_vol_usd = rng.lognormal(mean=10.5, sigma=0.5, size=n_organic_spike)
    org_entropy = rng.normal(loc=3.8, scale=0.3, size=n_organic_spike).clip(2.5, 5.2)

    # 2. Phút bị bơm giá thật (pump-and-dump): volume_z vọt cao, giá dựng đứng,
    #    lệnh mua chủ động (taker buy) áp đảo và kích thước lệnh hơi lặp lại.
    pump_vol_z = rng.uniform(6.0, 24.0, size=n_pump)
    pump_price_chg = rng.uniform(16.0, 85.0, size=n_pump)
    pump_taker = rng.uniform(0.76, 0.97, size=n_pump)
    pump_trades = rng.integers(650, 4200, size=n_pump).astype(float)
    pump_vol_usd = rng.lognormal(mean=11.9, sigma=0.65, size=n_pump)
    pump_entropy = rng.normal(loc=2.1, scale=0.5, size=n_pump).clip(0.6, 3.6)

    vol_z = np.concatenate([quiet_vol_z, org_vol_z, pump_vol_z])
    price_chg = np.concatenate([quiet_price_chg, org_price_chg, pump_price_chg])
    taker_ratio = np.concatenate([quiet_taker, org_taker, pump_taker])
    trade_cnt = np.concatenate([quiet_trades, org_trades, pump_trades])
    vol_usd = np.concatenate([quiet_vol_usd, org_vol_usd, pump_vol_usd])
    qty_ent = np.concatenate([quiet_entropy, org_entropy, pump_entropy])
    labels = np.concatenate(
        [
            np.zeros(n_normal, dtype=int),
            np.ones(n_pump, dtype=int),
        ]
    )

    # Trộn ngẫu nhiên thứ tự các sự kiện để cả ba khúc thời gian (train/val/test)
    # đều có các vụ pump rải đều, sau đó gán mốc thời gian tăng dần từng phút.
    perm = rng.permutation(n_samples)
    vol_z = vol_z[perm]
    price_chg = price_chg[perm]
    taker_ratio = taker_ratio[perm]
    trade_cnt = trade_cnt[perm]
    vol_usd = vol_usd[perm]
    qty_ent = qty_ent[perm]
    labels = labels[perm]

    base_time = datetime(2026, 11, 1, 0, 0, 0, tzinfo=timezone.utc)
    window_starts: list[str] = []
    window_ends: list[str] = []
    symbols_col: list[str] = []
    case_ids: list[str] = []

    for i in range(n_samples):
        ws = base_time + timedelta(minutes=i)
        we = ws + timedelta(minutes=1)
        sym = SYMBOLS[int(perm[i]) % len(SYMBOLS)]
        ws_iso = ws.strftime("%Y-%m-%dT%H:%M:%SZ")
        we_iso = we.strftime("%Y-%m-%dT%H:%M:%SZ")
        window_starts.append(ws_iso)
        window_ends.append(we_iso)
        symbols_col.append(sym)
        case_ids.append(f"binance:{sym}:{ws_iso[:16]}" if labels[i] == 1 else "")

    return pd.DataFrame(
        {
            "exchange": "binance",
            "symbol": symbols_col,
            "window_start": window_starts,
            "window_end": window_ends,
            "window_size_s": 60,
            "volume_z": np.round(vol_z, 4),
            "price_change_pct": np.round(price_chg, 4),
            "taker_buy_ratio": np.round(taker_ratio, 4),
            "trade_count": trade_cnt.astype(int),
            "volume_usd": np.round(vol_usd, 2),
            "qty_entropy": np.round(qty_ent, 4),
            "label": labels,
            "case_id": case_ids,
        }
    )


def main() -> None:
    parser = argparse.ArgumentParser(description="Sinh dữ liệu đặc trưng pump-and-dump giả lập.")
    parser.add_argument("--out", type=str, default="data/ml/synthetic_features.parquet")
    parser.add_argument("--rows", type=int, default=2000)
    parser.add_argument("--pump-ratio", type=float, default=0.06)
    parser.add_argument("--seed", type=int, default=42)
    args = parser.parse_args()

    out_path = Path(args.out)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    df = generate_synthetic_dataset(n_samples=args.rows, pump_ratio=args.pump_ratio, seed=args.seed)
    if out_path.suffix.lower() == ".csv":
        df.to_csv(out_path, index=False)
    else:
        df.to_parquet(out_path, index=False)
    print(f"Đã ghi {len(df)} dòng (pump={int(df['label'].sum())}) vào {out_path}")


if __name__ == "__main__":
    main()
