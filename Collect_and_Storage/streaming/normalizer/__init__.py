"""
FILE: streaming/normalizer/__init__.py
THUỘC PHẦN: Người 2 – Chuẩn hóa luồng dữ liệu (Stream Normalization)

NÓ LÀM GÌ:
    Gói `streaming.normalizer` đóng vai "thông dịch viên kiêm nhân viên kiểm định":
    mọi bản tin thô từ Binance, Coinbase, Kraken, OKX và Ethereum đi qua đây đều được
    kiểm tra hợp lệ, dịch về đúng mẫu `CanonicalTrade` (hoặc `CanonicalEthTransfer`),
    khử bản ghi trùng và theo dõi khoảng trống (gap).

VÌ SAO CẦN:
    Nếu không có gói này, Detector của Người 3 sẽ phải viết 4 nhánh `if/else` rối rắm
    cho 4 sàn và rất dễ tính ngược chiều mua/bán do bẫy ngữ nghĩa `side`.

ĐẦU VÀO / ĐẦU RA:
    - Đầu vào: `RawEnvelope` từ các topic `raw.trades.*` (và `raw.eth.transfers`).
    - Đầu ra : `CanonicalTrade` vào `canonical.trades` (hoặc `DlqRecord` vào `dlq.trades`).

CÁCH CHẠY:
    # Chạy bản Python local:
    python -m streaming.normalizer.local_runner

    # Hoặc dùng trực tiếp hàm thuần trong code/test:
    from streaming.normalizer.adapters import adapt, adapt_eth_transfer

THUẬT NGỮ:
    Adapter = bộ chuyển đổi ổ cắm: đầu vào mỗi nước một kiểu chân cắm, đầu ra chung một chuẩn.
"""

from streaming.normalizer.adapters import adapt, adapt_eth_transfer
from streaming.normalizer.dedup import TtlDedupSet
from streaming.normalizer.gaps import TradeGapTracker

__all__ = ["adapt", "adapt_eth_transfer", "TtlDedupSet", "TradeGapTracker"]
