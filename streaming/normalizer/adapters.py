"""
FILE: streaming/normalizer/adapters.py
THUỘC PHẦN: Người 2 – Chuẩn hóa luồng dữ liệu (Stream Normalization)

NÓ LÀM GÌ:
    Đây là "trái tim dịch thuật" của tầng chuẩn hóa. Hãy tưởng tượng 4 sàn giao dịch
    như 4 người buôn ở 4 quốc gia: người ghi giờ theo giây lẻ kiểu chữ ISO, người ghi
    con số mili-giây, người gọi Bitcoin là `XBT`, thậm chí người nói "Mua" lại mang
    nghĩa ngược hẳn người kia!

    File này chứa các HÀM THUẦN TÚY (pure functions — hoàn toàn không dính tới mạng,
    Kafka hay Flink) để đổi một phong bì `RawEnvelope` thành danh sách `CanonicalTrade`
    chuẩn chỉnh, hoặc ném lỗi `SchemaError("MÃ_LỖI:chi_tiết")` nếu bản ghi bị hỏng.
    Ngoài ra còn có `adapt_eth_transfer` để giải mã sự kiện chuyển tiền ERC-20 trên
    Ethereum từ hệ thập lục phân (hex) sang số lượng USD con người đọc được.

VÌ SAO CẦN:
    Tách riêng logic dịch thuật ra khỏi Kafka/Flink mang lại 2 lợi ích lớn:
      1. Chạy hàng chục bài `pytest` kiểm tra từng cái bẫy dữ liệu trong chưa đầy 1 giây
         mà không cần bật Docker.
      2. Cả `local_runner.py` (Python thuần) lẫn `flink_job.py` (PyFlink trên K8s) đều
         gọi chung ĐÚNG MỘT hàm `adapt()`, đảm bảo kết quả trên laptop và trên cụm máy chủ
         giống nhau tuyệt đối 100%.

ĐẦU VÀO / ĐẦU RA:
    - `adapt(envelope)`            : nhận `dict` hoặc `RawEnvelope` -> trả về `list[CanonicalTrade]`.
    - `adapt_eth_transfer(envelope)`: nhận `dict` hoặc `RawEnvelope` -> trả về `dict` theo
                                      chuẩn `docs/data_contracts.md` mục 4.
    - Nếu thiếu trường hoặc sai kiểu dữ liệu -> ném `common.schemas.SchemaError`.

CÁCH CHẠY:
    Được gọi bởi `local_runner.py`, `flink_job.py` và bộ test:
        python -m pytest streaming/normalizer/tests -q

THUẬT NGỮ & BẢNG BẪY CHIỀU GIAO DỊCH (`taker_side` — CỰC KỲ QUAN TRỌNG!):
    Maker = người đặt lệnh nằm chờ sẵn trên sổ lệnh (cung cấp thanh khoản).
    Taker = người lao vào khớp ngay vào lệnh đang chờ (bên chủ động đẩy giá lên/xuống).
    Hệ thống phát hiện bơm giá cần biết TAKER đang MUA hay BÁN (`taker_side`):
      - Binance : gửi cờ boolean `"m"` (`isBuyerMaker`).
                  `m = True`  => người MUA là maker => vậy TAKER là người BÁN (`"sell"`)!
                  `m = False` => người MUA không phải maker => TAKER là người MUA (`"buy"`)!
      - Coinbase: gửi chuỗi `"side"`, NHƯNG đó là chiều của lệnh MAKER!
                  `side = "buy"`  (maker chờ mua, bị bán úp vào) => `taker_side = "sell"`!
                  `side = "sell"` (maker chờ bán, được mua hốt đi) => `taker_side = "buy"`!
      - Kraken v2: `"side"` đã là chiều của TAKER (`"buy"` -> `"buy"`, `"sell"` -> `"sell"`).
      - OKX v5   : `"side"` đã là chiều của TAKER (`"buy"` -> `"buy"`, `"sell"` -> `"sell"`).
"""

from __future__ import annotations

from typing import Any

from common.schemas import CanonicalTrade, RawEnvelope, SchemaError
from common.symbols import SymbolInfo, SymbolMap
from common.timeutils import ms_to_iso, parse_iso_to_ms, to_epoch_ms

# Chữ ký chuẩn sự kiện ERC-20 Transfer(address,address,uint256)
ERC20_TRANSFER_TOPIC0 = "0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef"

# Danh bạ token phục vụ giải mã on-chain ở hot-path (mục E2 & mục 4 data_contracts.md).
# USDT và USDC đều dùng 6 chữ số thập phân (decimals=6) thay vì 18 như ETH thông thường!
DEFAULT_TOKEN_REGISTRY: dict[str, dict[str, Any]] = {
    "0xdac17f958d2ee523a2206206994597c13d831ec7": {
        "symbol": "USDT",
        "decimals": 6,
        "is_stable": True,
    },
    "0xa0b86991c6218b36c1d19d4a2e9eb0ce3606eb48": {
        "symbol": "USDC",
        "decimals": 6,
        "is_stable": True,
    },
    "0x6b175474e89094c44da98b954eedeac495271d0f": {
        "symbol": "DAI",
        "decimals": 18,
        "is_stable": True,
    },
    "0xc02aaa39b223fe8d0a0e5c4f27ead9083c756cc2": {
        "symbol": "WETH",
        "decimals": 18,
        "is_stable": False,
    },
}


# ==============================================================================
# Các hàm kiểm tra nhỏ gọn, ném SchemaError có tiền tố rõ ràng trước dấu ':'
# ==============================================================================
def _require(mapping: dict[str, Any], key: str) -> Any:
    """Lấy trường bắt buộc `key`; nếu thiếu hoặc bằng `None`/rỗng thì ném `MISSING_FIELD:<key>`."""
    if key not in mapping or mapping[key] is None or mapping[key] == "":
        raise SchemaError(f"MISSING_FIELD:{key}")
    return mapping[key]


def _to_float(value: Any, field_name: str) -> float:
    """Ép kiểu sang số thực `float`; nếu gặp chữ rác hoặc NaN thì ném `BAD_NUMBER:<field_name>`."""
    if isinstance(value, bool):
        raise SchemaError(f"BAD_NUMBER:{field_name}")
    try:
        num = float(value)
    except (TypeError, ValueError) as exc:
        raise SchemaError(f"BAD_NUMBER:{field_name}") from exc
    if num != num or num in (float("inf"), float("-inf")):  # kiểm tra NaN / Inf
        raise SchemaError(f"BAD_NUMBER:{field_name}")
    return num


def _resolve_symbol(sm: SymbolMap, exchange: str, native_symbol: Any) -> SymbolInfo:
    """Tra cứu mã cặp riêng sang `SymbolInfo` chung; nếu không tách nổi thì ném `BAD_SYMBOL`."""
    raw = str(native_symbol).strip()
    if not raw:
        raise SchemaError("MISSING_FIELD:symbol")
    try:
        return sm.resolve(exchange, raw)
    except ValueError as exc:
        raise SchemaError(f"BAD_SYMBOL:{raw}") from exc


def _source_mode_of(env: RawEnvelope) -> str:
    """Xác định dữ liệu là trực tiếp (`live`) hay phát lại từ kho lịch sử (`replay`)."""
    return "replay" if env.collector_id == "replay" else "live"


def _build_canonical_trade(
    *,
    env: RawEnvelope,
    info: SymbolInfo,
    trade_id: str,
    price: float,
    qty: float,
    taker_side: str,
    event_ts_ms: int,
) -> CanonicalTrade:
    """Tạo đối tượng `CanonicalTrade`, tính giá trị USD (nếu quote neo USD) và chạy `validate()`."""
    quote_qty_usd = (price * qty) if info.is_usd_quote else None
    trade = CanonicalTrade(
        exchange=env.source,
        symbol=info.symbol,
        base=info.base,
        quote=info.quote,
        trade_id=trade_id,
        price=price,
        qty=qty,
        taker_side=taker_side,
        event_ts_ms=event_ts_ms,
        ingest_ts_ms=env.ingest_ts_ms,
        native_symbol=info.native_symbol,
        quote_qty_usd=quote_qty_usd,
        source_mode=_source_mode_of(env),
    )
    return trade.validate()


# ==============================================================================
# Adapter riêng cho từng sàn trong 4 sàn CEX
# ==============================================================================
def _adapt_binance(env: RawEnvelope, sm: SymbolMap) -> list[CanonicalTrade]:
    """Chuẩn hóa bản tin khớp lệnh từ Binance (`raw.trades.binance`)."""
    p = env.payload
    # Nếu ai đó bọc cả lớp ngoài combined stream `{"stream": ..., "data": {...}}` thì mở ra.
    if "data" in p and isinstance(p["data"], dict) and "e" in p["data"]:
        p = p["data"]

    evt_type = p.get("e", "trade")
    if evt_type != "trade":
        raise SchemaError(f"UNEXPECTED_EVENT:{evt_type}")

    native = _require(p, "s")
    trade_id = str(_require(p, "t"))
    price = _to_float(_require(p, "p"), "p")
    qty = _to_float(_require(p, "q"), "q")
    raw_ts = _require(p, "T")

    if "m" not in p or p["m"] is None:
        raise SchemaError("MISSING_FIELD:m")
    is_buyer_maker = p["m"]
    if not isinstance(is_buyer_maker, bool):
        raise SchemaError(f"BAD_SIDE:{is_buyer_maker}")

    # ==========================================================================
    # BẪY NGỮ NGHĨA BINANCE (mục 3.1 & 3.6 của project brief):
    #   `m` là viết tắt của `isBuyerMaker` (người mua có phải là người đặt lệnh chờ?).
    #   - Nếu `m == True` : người MUA nằm chờ sẵn (maker) -> người chủ động khớp (taker)
    #                       chính là người BÁN -> `taker_side = "sell"`!
    #   - Nếu `m == False`: người BÁN nằm chờ sẵn (maker) -> người chủ động khớp (taker)
    #                       chính là người MUA -> `taker_side = "buy"`!
    #   Đảo ngược dòng này sẽ khiến mọi chỉ số `taker_buy_ratio` sai hoàn toàn!
    # ==========================================================================
    taker_side = "sell" if is_buyer_maker else "buy"

    try:
        event_ts_ms = to_epoch_ms(raw_ts)
    except (TypeError, ValueError) as exc:
        raise SchemaError("BAD_EVENT_TS:T") from exc

    info = _resolve_symbol(sm, "binance", native)
    return [
        _build_canonical_trade(
            env=env,
            info=info,
            trade_id=trade_id,
            price=price,
            qty=qty,
            taker_side=taker_side,
            event_ts_ms=event_ts_ms,
        )
    ]


def _adapt_coinbase(env: RawEnvelope, sm: SymbolMap) -> list[CanonicalTrade]:
    """Chuẩn hóa bản tin kênh `matches` từ Coinbase Exchange (`raw.trades.coinbase`)."""
    p = env.payload
    msg_type = p.get("type", "match")
    if msg_type not in ("match", "last_match"):
        raise SchemaError(f"UNEXPECTED_EVENT:{msg_type}")

    native = _require(p, "product_id")
    trade_id = str(_require(p, "trade_id"))
    price = _to_float(_require(p, "price"), "price")
    qty = _to_float(_require(p, "size"), "size")
    raw_time = str(_require(p, "time"))
    maker_side = str(_require(p, "side")).strip().lower()

    # ==========================================================================
    # BẪY NGỮ NGHĨA COINBASE (mục 3.1 của project brief):
    #   Tài liệu Coinbase Exchange quy định trường `"side"` trong bản tin `match`
    #   là chiều của lệnh MAKER (lệnh đang treo trên sổ lệnh), KHÔNG PHẢI taker!
    #   - Maker treo lệnh `"buy"`  -> Taker mang coin bán thẳng vào -> `taker_side = "sell"`.
    #   - Maker treo lệnh `"sell"` -> Taker cầm tiền mua thẳng lệnh -> `taker_side = "buy"`.
    # ==========================================================================
    if maker_side == "buy":
        taker_side = "sell"
    elif maker_side == "sell":
        taker_side = "buy"
    else:
        raise SchemaError(f"BAD_SIDE:{maker_side}")

    try:
        event_ts_ms = parse_iso_to_ms(raw_time)
    except (TypeError, ValueError) as exc:
        raise SchemaError(f"BAD_EVENT_TS:{raw_time}") from exc

    info = _resolve_symbol(sm, "coinbase", native)
    return [
        _build_canonical_trade(
            env=env,
            info=info,
            trade_id=trade_id,
            price=price,
            qty=qty,
            taker_side=taker_side,
            event_ts_ms=event_ts_ms,
        )
    ]


def _adapt_kraken_item(item: dict[str, Any], env: RawEnvelope, sm: SymbolMap) -> CanonicalTrade:
    """Chuẩn hóa 1 phần tử giao dịch của Kraken WebSocket v2."""
    native = _require(item, "symbol")
    trade_id = str(_require(item, "trade_id"))
    price = _to_float(_require(item, "price"), "price")
    qty = _to_float(_require(item, "qty"), "qty")
    raw_time = str(_require(item, "timestamp"))
    raw_side = str(_require(item, "side")).strip().lower()

    # ==========================================================================
    # NGỮ NGHĨA KRAKEN V2:
    #   Khác với Coinbase, trường `"side"` trên Kraken v2 ĐÃ LÀ chiều của TAKER
    #   (bên chủ động khớp lệnh), nên giữ nguyên `"buy"` -> `"buy"`, `"sell"` -> `"sell"`.
    #   Ngoài ra nếu gặp mã cổ `"XBT/USD"`, `SymbolMap` sẽ tự đổi `base="BTC"` nhưng
    #   vẫn giữ `native_symbol="XBT/USD"` để `event_id="kraken:XBT/USD:<trade_id>"`.
    # ==========================================================================
    if raw_side not in ("buy", "sell"):
        raise SchemaError(f"BAD_SIDE:{raw_side}")

    try:
        event_ts_ms = parse_iso_to_ms(raw_time)
    except (TypeError, ValueError) as exc:
        raise SchemaError(f"BAD_EVENT_TS:{raw_time}") from exc

    info = _resolve_symbol(sm, "kraken", native)
    return _build_canonical_trade(
        env=env,
        info=info,
        trade_id=trade_id,
        price=price,
        qty=qty,
        taker_side=raw_side,
        event_ts_ms=event_ts_ms,
    )


def _adapt_kraken(env: RawEnvelope, sm: SymbolMap) -> list[CanonicalTrade]:
    """Chuẩn hóa bản tin Kraken v2 (hỗ trợ cả phần tử đơn lẻ lẫn khung tin có mảng `data`)."""
    p = env.payload
    if "data" in p and isinstance(p["data"], list):
        if p.get("channel", "trade") != "trade":
            raise SchemaError(f"UNEXPECTED_EVENT:{p.get('channel')}")
        if not p["data"]:
            raise SchemaError("MISSING_FIELD:data")
        return [_adapt_kraken_item(item, env, sm) for item in p["data"]]
    return [_adapt_kraken_item(p, env, sm)]


def _adapt_okx_item(
    item: dict[str, Any],
    env: RawEnvelope,
    sm: SymbolMap,
    fallback_inst_id: str | None = None,
) -> CanonicalTrade:
    """Chuẩn hóa 1 phần tử giao dịch của OKX v5."""
    native = item.get("instId") or fallback_inst_id
    if not native:
        raise SchemaError("MISSING_FIELD:instId")
    trade_id = str(_require(item, "tradeId"))
    price = _to_float(_require(item, "px"), "px")
    qty = _to_float(_require(item, "sz"), "sz")
    raw_ts = _require(item, "ts")
    raw_side = str(_require(item, "side")).strip().lower()

    # ==========================================================================
    # NGỮ NGHĨA OKX V5:
    #   Trường `"side"` trên kênh `trades` của OKX v5 ĐÃ LÀ chiều của TAKER
    #   (`"buy"` -> `"buy"`, `"sell"` -> `"sell"`).
    #   Lưu ý trường `"ts"` là epoch mili-giây nhưng viết dưới dạng CHUỖI (`"1731740400121"`).
    # ==========================================================================
    if raw_side not in ("buy", "sell"):
        raise SchemaError(f"BAD_SIDE:{raw_side}")

    try:
        event_ts_ms = to_epoch_ms(raw_ts)
    except (TypeError, ValueError) as exc:
        raise SchemaError(f"BAD_EVENT_TS:{raw_ts}") from exc

    info = _resolve_symbol(sm, "okx", native)
    return _build_canonical_trade(
        env=env,
        info=info,
        trade_id=trade_id,
        price=price,
        qty=qty,
        taker_side=raw_side,
        event_ts_ms=event_ts_ms,
    )


def _adapt_okx(env: RawEnvelope, sm: SymbolMap) -> list[CanonicalTrade]:
    """Chuẩn hóa bản tin OKX v5 (hỗ trợ cả phần tử đã tách lẫn khung tin gốc có mảng `data`)."""
    p = env.payload
    if "data" in p and isinstance(p["data"], list):
        arg = p.get("arg") if isinstance(p.get("arg"), dict) else {}
        if arg.get("channel", "trades") != "trades":
            raise SchemaError(f"UNEXPECTED_EVENT:{arg.get('channel')}")
        if not p["data"]:
            raise SchemaError("MISSING_FIELD:data")
        fb_inst = arg.get("instId")
        return [_adapt_okx_item(item, env, sm, fallback_inst_id=fb_inst) for item in p["data"]]
    return [_adapt_okx_item(p, env, sm)]


_EXCHANGE_ADAPTERS = {
    "binance": _adapt_binance,
    "coinbase": _adapt_coinbase,
    "kraken": _adapt_kraken,
    "okx": _adapt_okx,
}


def adapt(
    envelope: dict[str, Any] | RawEnvelope,
    symbol_map: SymbolMap | None = None,
) -> list[CanonicalTrade]:
    """Hàm chính: đổi một `RawEnvelope` (dạng dict hoặc dataclass) thành danh sách `CanonicalTrade`.

    Ném `SchemaError` có tiền tố chuẩn (`BAD_ENVELOPE:...`, `MISSING_FIELD:...`, `BAD_SIDE:...`,
    `BAD_PRICE:...`, `BAD_EVENT_TS:...`) nếu dữ liệu không hợp lệ để người gọi đẩy vào DLQ.
    """
    env = envelope if isinstance(envelope, RawEnvelope) else RawEnvelope.from_dict(envelope)
    if not isinstance(env.payload, dict):
        raise SchemaError("BAD_ENVELOPE:payload_not_dict")

    source = env.source.strip().lower()
    env.source = source
    adapter_fn = _EXCHANGE_ADAPTERS.get(source)
    if adapter_fn is None:
        raise SchemaError(f"UNSUPPORTED_SOURCE:{source}")

    sm = symbol_map or SymbolMap.load()
    return adapter_fn(env, sm)


# ==============================================================================
# Adapter cho luồng sự kiện chuyển khoản ERC-20 trên Ethereum (`raw.eth.transfers`)
# ==============================================================================
def _parse_hex_or_int(value: Any, field_name: str) -> int:
    """Đổi số nguyên viết dạng hệ 16 (`'0x1464b5b'`) hoặc hệ 10 sang `int`."""
    if isinstance(value, bool):
        raise SchemaError(f"BAD_NUMBER:{field_name}")
    if isinstance(value, int):
        return value
    if isinstance(value, str):
        s = value.strip().lower()
        try:
            return int(s, 16) if s.startswith("0x") else int(s)
        except ValueError as exc:
            raise SchemaError(f"BAD_NUMBER:{field_name}") from exc
    raise SchemaError(f"BAD_NUMBER:{field_name}")


def _decode_topic_address(topic_hex: Any, field_name: str) -> str:
    """Giải mã địa chỉ ví Ethereum 20-byte nằm ở 40 ký tự hex cuối của topic 32-byte."""
    if not isinstance(topic_hex, str):
        raise SchemaError(f"BAD_ETH_LOG:{field_name}")
    s = topic_hex.strip().lower()
    if s.startswith("0x"):
        s = s[2:]
    if len(s) < 40:
        raise SchemaError(f"BAD_ETH_LOG:{field_name}")
    addr_hex = s[-40:]
    try:
        int(addr_hex, 16)
    except ValueError as exc:
        raise SchemaError(f"BAD_ETH_LOG:{field_name}") from exc
    return "0x" + addr_hex


def adapt_eth_transfer(
    envelope: dict[str, Any] | RawEnvelope,
    token_registry: dict[str, dict[str, Any]] | None = None,
) -> dict[str, Any]:
    """Giải mã log sự kiện ERC-20 `Transfer` sang bản ghi chuẩn theo `docs/data_contracts.md` mục 4.

    Cấu trúc log ERC-20 chuẩn trên máy ảo EVM:
      - `address`  : địa chỉ hợp đồng token (ví dụ `0xdac17f...` là USDT).
      - `topics[0]`: mã băm tên sự kiện `Transfer(address,address,uint256)`.
      - `topics[1]`: địa chỉ ví gửi (`from_address`), độn thêm 24 số `0` ở đầu cho đủ 64 ký tự hex.
      - `topics[2]`: địa chỉ ví nhận (`to_address`), độn thêm 24 số `0` ở đầu.
      - `data`     : số lượng token nguyên thô ở hệ 16, phải chia cho `10 ** decimals`.
    """
    env = envelope if isinstance(envelope, RawEnvelope) else RawEnvelope.from_dict(envelope)
    if not isinstance(env.payload, dict):
        raise SchemaError("BAD_ENVELOPE:payload_not_dict")

    p = env.payload
    registry = token_registry if token_registry is not None else DEFAULT_TOKEN_REGISTRY

    token_address = str(_require(p, "address")).strip().lower()
    tx_hash = str(_require(p, "transactionHash")).strip().lower()
    block_number = _parse_hex_or_int(_require(p, "blockNumber"), "blockNumber")
    log_index = _parse_hex_or_int(_require(p, "logIndex"), "logIndex")

    raw_topics = _require(p, "topics")
    if not isinstance(raw_topics, list) or len(raw_topics) < 3:
        raise SchemaError("BAD_ETH_LOG:topics")

    topic0 = str(raw_topics[0]).strip().lower()
    if topic0 != ERC20_TRANSFER_TOPIC0:
        raise SchemaError(f"UNEXPECTED_EVENT:{topic0}")

    from_address = _decode_topic_address(raw_topics[1], "from_address")
    to_address = _decode_topic_address(raw_topics[2], "to_address")

    raw_data = str(p.get("data", "0x0")).strip().lower()
    if raw_data in ("", "0x"):
        raw_amount_int = 0
    else:
        raw_amount_int = _parse_hex_or_int(raw_data, "data")

    token_meta = registry.get(
        token_address,
        {"symbol": "UNKNOWN", "decimals": 18, "is_stable": False},
    )
    decimals = int(token_meta["decimals"])
    amount = raw_amount_int / float(10**decimals)
    amount_usd = amount if token_meta.get("is_stable") else None

    # Tính `block_ts` ưu tiên từ `blockTimestamp` của node (nếu có), dự phòng bằng `ingest_ts_ms`.
    if p.get("blockTimestamp") is not None:
        bt_raw = p["blockTimestamp"]
        if isinstance(bt_raw, str) and "t" in bt_raw.lower() and "-" in bt_raw:
            block_ts_ms = parse_iso_to_ms(bt_raw)
        else:
            block_ts_ms = to_epoch_ms(_parse_hex_or_int(bt_raw, "blockTimestamp"))
    else:
        block_ts_ms = env.ingest_ts_ms

    removed = bool(p.get("removed", False))
    if p.get("confirmations") is not None:
        confirmations = _parse_hex_or_int(p["confirmations"], "confirmations")
    elif p.get("headBlockNumber") is not None:
        head_num = _parse_hex_or_int(p["headBlockNumber"], "headBlockNumber")
        confirmations = 0 if removed else max(0, head_num - block_number + 1)
    else:
        confirmations = 0 if removed else 1

    return {
        "event_id": f"{tx_hash}:{log_index}",
        "block_number": block_number,
        "log_index": log_index,
        "block_ts": ms_to_iso(block_ts_ms),
        "tx_hash": tx_hash,
        "token_address": token_address,
        "token_symbol": str(token_meta["symbol"]),
        "from_address": from_address,
        "to_address": to_address,
        "amount": amount,
        "amount_usd": amount_usd,
        "confirmations": confirmations,
        "removed": removed,
        "schema_version": 1,
    }
