"""
FILE: ingest/collectors/eth.py
THUỘC PHẦN: Người 2 – Thu thập dữ liệu thời gian thực on-chain (Collectors)

NÓ LÀM GÌ:
    Hãy tưởng tượng mạng blockchain Ethereum là một cuốn sổ cái khổng lồ cứ mỗi
    12 giây lại đóng thêm một trang (block) mới. File này nối thẳng tới một trạm
    Ethereum công khai và dặn: "Mỗi khi có ai chuyển đồng đô-la số USDT hoặc USDC,
    hãy báo ngay cho tôi biết!". Mỗi sự kiện chuyển tiền (`Transfer` log) nhận được
    sẽ được gói vào `RawEnvelope` và gửi tới topic `raw.eth.transfers`.

VÌ SAO CẦN:
    Đây là mảnh ghép nối thế giới blockchain (on-chain) với sàn tập trung (off-chain):
    nếu một ví nằm gần danh sách đen vừa nạp 200,000 USDT lên ví sàn rồi ít phút sau
    một đồng coin nhỏ trên sàn đó bị đẩy giá vọt lên, hệ thống có bằng chứng dòng tiền!

ĐẦU VÀO / ĐẦU RA:
    - Đầu vào: Ethereum JSON-RPC qua WebSocket (`settings.eth_ws_url`, mặc định
      `wss://ethereum-rpc.publicnode.com`), đăng ký `eth_subscribe` kiểu `logs`
      lọc theo chữ ký sự kiện ERC-20 `Transfer` của hợp đồng USDT và USDC.
    - Đầu ra : `RawEnvelope` gửi tới topic `raw.eth.transfers`, message key là địa chỉ
      hợp đồng token viết chữ thường (`0xdac17f958d2ee523a2206206994597c13d831ec7`).

CÁCH CHẠY:
    python -m ingest.collectors.eth --stdout --duration-seconds 20
    python -m ingest.collectors.eth

THUẬT NGỮ & BẪY CẦN NHỚ:
    ERC-20 Transfer topic0:
        Chuỗi băm `keccak256("Transfer(address,address,uint256)")` luôn cố định là
        `0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef`.
        `topics[1]` là ví gửi, `topics[2]` là ví nhận, còn `data` là số tiền (dạng hệ 16).
    Bẫy Chain Reorg (`removed: true`):
        Đôi khi hai thợ đào/validator tạo ra hai nhánh block cùng lúc, rồi mạng chọn
        nhánh dài hơn khiến block vừa nhận bị hủy bỏ. Khi đó node Ethereum gửi lại
        đúng sự kiện log đó nhưng gắn cờ `"removed": true`. Collector TUYỆT ĐỐI KHÔNG
        được vứt bỏ bản tin này mà phải đẩy nguyên vẹn xuống Kafka để tầng xử lý phía
        dưới phát lệnh thu hồi ("retract") giao dịch đã ghi nhận trước đó!
"""

from __future__ import annotations

import json
from typing import Any

from common import topics
from common.config import settings
from ingest.collectors.base import BaseCollector, run_collector_cli

# Chữ ký chuẩn của sự kiện ERC-20: keccak256("Transfer(address,address,uint256)")
ERC20_TRANSFER_TOPIC = "0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef"

# Hai đồng stablecoin chính được theo dõi mặc định ở hot-path (tránh bị public RPC chặn vì quá tải).
USDT_CONTRACT = "0xdac17f958d2ee523a2206206994597c13d831ec7"
USDC_CONTRACT = "0xa0b86991c6218b36c1d19d4a2e9eb0ce3606eb48"
DEFAULT_ERC20_CONTRACTS = [USDT_CONTRACT, USDC_CONTRACT]


class EthTransferCollector(BaseCollector):
    """Collector nghe sự kiện chuyển khoản ERC-20 (USDT/USDC) trên mạng Ethereum."""

    source = "eth"
    channel = "logs"

    def default_symbols(self) -> list[str]:
        return list(DEFAULT_ERC20_CONTRACTS)

    def target_topic(self) -> str:
        return topics.RAW_ETH_TRANSFERS

    def ws_url(self) -> str:
        return settings.eth_ws_url

    def subscribe_messages(self) -> list[dict[str, Any] | str]:
        contracts = [addr.lower() for addr in self.symbols]
        return [
            {
                "jsonrpc": "2.0",
                "id": 1,
                "method": "eth_subscribe",
                "params": [
                    "logs",
                    {
                        "address": contracts,
                        "topics": [ERC20_TRANSFER_TOPIC],
                    },
                ],
            }
        ]

    def extract_records(self, raw_text: str) -> list[tuple[str, dict[str, Any], int | None]]:
        msg = json.loads(raw_text)
        if not isinstance(msg, dict):
            return []

        if "error" in msg:
            self.log.error("Ethereum RPC trả về lỗi: %s", msg["error"])
            return []

        # Phản hồi xác nhận đăng ký ban đầu: {"jsonrpc":"2.0","id":1,"result":"0x..."}
        if msg.get("method") != "eth_subscription":
            return []

        params = msg.get("params")
        if not isinstance(params, dict):
            return []
        result = params.get("result")
        if not isinstance(result, dict):
            return []

        token_address = str(result.get("address", "")).lower()
        if not token_address:
            return []

        # BẪY REORG: Khi `removed=True`, block chứa giao dịch này vừa bị thay thế bởi nhánh khác.
        # Vẫn gửi xuống Kafka giữ nguyên `"removed": True` để Normalizer/Detector thu hồi bản ghi cũ!
        if result.get("removed") is True:
            self.log.warning(
                "Phát hiện chain reorg (removed=true) cho tx=%s logIndex=%s token=%s",
                result.get("transactionHash"),
                result.get("logIndex"),
                token_address,
            )

        # Log Ethereum không có số thứ tự tăng đều liên tục cho riêng từng token nên `seq_id=None`.
        return [(token_address, result, None)]


if __name__ == "__main__":
    run_collector_cli(
        EthTransferCollector,
        description="Thu thập sự kiện chuyển USDT/USDC trên Ethereum qua eth_subscribe vào Kafka (raw.eth.transfers).",
    )
