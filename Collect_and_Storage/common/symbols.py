"""
FILE: common/symbols.py
THUỘC PHẦN: Thư viện dùng chung (bảng tham chiếu symbol_map, mục E2 của brief)

NÓ LÀM GÌ:
    Đổi "tên riêng" của một cặp coin trên từng sàn về một "tên chung".
        Binance  "PEPEUSDT"  -> "PEPE-USDT"
        Coinbase "BTC-USD"   -> "BTC-USD"
        Kraken   "XBT/USD"   -> "BTC-USD"   (Kraken gọi Bitcoin là XBT)
        OKX      "BTC-USDT"  -> "BTC-USDT"

    Cách làm: đọc file config/pairs.yaml (danh bạ coin). Nếu không thấy trong
    danh bạ thì thử tự đoán bằng cách cắt chuỗi (ví dụ Binance "XYZUSDT" thì
    phần cuối "USDT" là quote, phần đầu "XYZ" là base).

VÌ SAO CẦN:
    Detector cần biết PEPE trên Binance và PEPE trên OKX là cùng một coin để so
    sánh chéo giữa các sàn. Nếu để nguyên tên riêng, máy coi chúng là hai thứ
    khác nhau hoàn toàn.

CÁCH DÙNG:
    from common.symbols import SymbolMap
    sm = SymbolMap.load()
    info = sm.resolve("binance", "PEPEUSDT")
    info.symbol  # "PEPE-USDT"
    info.tier    # "small"
"""

from __future__ import annotations

from dataclasses import dataclass
from functools import lru_cache
from pathlib import Path

import yaml

from common.config import settings

# Danh sách quote thường gặp, xếp từ dài đến ngắn để "USDT" được thử trước "USD".
_KNOWN_QUOTES = ("FDUSD", "USDT", "USDC", "BUSD", "USD", "EUR", "BTC", "ETH", "BNB")


@dataclass(frozen=True)
class SymbolInfo:
    exchange: str
    native_symbol: str
    symbol: str          # tên chung, ví dụ "PEPE-USDT"
    base: str
    quote: str
    tier: str            # large / mid / small / unknown
    is_usd_quote: bool   # quote có được coi là 1 USD không


class SymbolMap:
    def __init__(self, pairs: list[dict], usd_like: list[str], aliases: dict[str, str]):
        self._usd_like = {q.upper() for q in usd_like}
        self._aliases = {k.upper(): v.upper() for k, v in aliases.items()}
        self._by_native: dict[tuple[str, str], SymbolInfo] = {}
        self._tier_by_base: dict[str, str] = {}
        for p in pairs:
            base = self._alias(p["base"])
            tier = p.get("tier", "unknown")
            self._tier_by_base[base] = tier
            for exchange, native in (p.get("venues") or {}).items():
                info = self._build(exchange, native, tier)
                self._by_native[(exchange, native.upper())] = info

    # ------------------------------------------------------------------ #
    @classmethod
    def load(cls, path: str | None = None) -> "SymbolMap":
        return _load_cached(path or settings.pairs_file)

    def _alias(self, asset: str) -> str:
        a = asset.upper()
        return self._aliases.get(a, a)

    def _split(self, exchange: str, native: str) -> tuple[str, str]:
        """Tách tên riêng thành (base, quote)."""
        n = native.upper()
        for sep in ("-", "/", "_"):
            if sep in n:
                base, quote = n.split(sep, 1)
                return self._alias(base), self._alias(quote)
        # Binance viết liền "PEPEUSDT": thử cắt theo các quote đã biết.
        for q in _KNOWN_QUOTES:
            if n.endswith(q) and len(n) > len(q):
                return self._alias(n[: -len(q)]), q
        raise ValueError(f"Không tách được symbol '{native}' của sàn {exchange}")

    def _build(self, exchange: str, native: str, tier: str | None = None) -> SymbolInfo:
        base, quote = self._split(exchange, native)
        return SymbolInfo(
            exchange=exchange,
            native_symbol=native.upper(),
            symbol=f"{base}-{quote}",
            base=base,
            quote=quote,
            tier=tier or self._tier_by_base.get(base, "unknown"),
            is_usd_quote=quote in self._usd_like,
        )

    # ------------------------------------------------------------------ #
    def resolve(self, exchange: str, native: str) -> SymbolInfo:
        """Tra tên chung. Không có trong danh bạ thì tự đoán."""
        key = (exchange, native.upper())
        info = self._by_native.get(key)
        if info is None:
            info = self._build(exchange, native)
            self._by_native[key] = info
        return info

    def natives_for(self, exchange: str) -> list[str]:
        """Danh sách tên riêng cần subscribe trên một sàn (giữ nguyên chữ hoa/thường như trong file)."""
        return [info.native_symbol for (ex, _), info in self._by_native.items() if ex == exchange]

    def tier_of(self, base: str) -> str:
        return self._tier_by_base.get(self._alias(base), "unknown")

    def all_infos(self) -> list[SymbolInfo]:
        return list(self._by_native.values())


@lru_cache(maxsize=4)
def _load_cached(path: str) -> SymbolMap:
    data = yaml.safe_load(Path(path).read_text(encoding="utf-8")) or {}
    return SymbolMap(
        pairs=data.get("pairs", []),
        usd_like=data.get("usd_like_quotes", ["USD", "USDT", "USDC"]),
        aliases=data.get("asset_aliases", {}),
    )
