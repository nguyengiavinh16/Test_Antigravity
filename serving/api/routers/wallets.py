"""
FILE: serving/api/routers/wallets.py
THUỘC PHẦN: Người 5 – ML, Serving & Evaluation (Output O3 – Điểm rủi ro ví)

NÓ LÀM GÌ:
    Cung cấp API `GET /wallets/{address}/risk` để kiểm tra xem một địa chỉ ví
    Ethereum có liên đới tới nguồn tiền bất hợp pháp (OFAC SDN, darklist lừa đảo...)
    hay không:
      1. Đưa địa chỉ về chữ thường (`lowercase`) và kiểm tra đúng chuẩn Ethereum:
         bắt đầu bằng `0x` theo sau bởi đúng 40 ký tự hệ thập lục phân (`0-9`, `a-f`).
      2. Tra cứu khóa `wallet_risk:{address}` trong Redis (nơi Spark GraphFrames
         đã tính sẵn điểm lan truyền vết bẩn "taint" và lưu vào).
      3. Nếu chưa từng thấy ví này trong đồ thị rủi ro, trả về `score = 0` và
         `status = "unknown"` thay vì báo lỗi 404.

    Ví dụ đời thường: giống quầy kiểm tra lý lịch dòng tiền ở cửa ngân hàng (KYT -
    Know Your Transaction). Khách mang tiền vào nạp, nhân viên gõ số ví xem tiền có
    đi qua tài khoản bị cấm vận cách đó 1–3 bước chuyển hay không.

VÌ SAO CẦN:
    Hiện thực hóa Output O3 của dự án và phục vụ tab "Tra cứu ví" trên dashboard
    cùng việc nối bằng chứng on-chain với hành vi bơm giá off-chain.

ĐẦU VÀO / ĐẦU RA:
    - Đầu vào : `address` trên đường dẫn URL (chấp nhận cả chữ hoa checksum EIP-55).
    - Đầu ra  : `WalletRiskResponse` gồm `score`, `status`, `hops`, `nearest_bad`, `path`.

CÁCH CHẠY:
    Gắn vào FastAPI app tại `serving.api.main:app`.

THUẬT NGỮ:
    - Hexadecimal (hệ 16): hệ đếm gồm 16 ký tự `0-9` và `a-f`. Địa chỉ ví Ethereum
      dài 20 byte nên viết ra hệ 16 sẽ có đúng 40 ký tự sau tiền tố `0x`.
    - Taint / Hops: mức độ "nhiễm bẩn" giảm dần sau mỗi bước chuyển tiền (`hop`)
      từ ví gốc trong danh sách đen tới ví đang xét.
"""

from __future__ import annotations

import re

from fastapi import APIRouter, Depends, HTTPException, Query

from serving.api.deps import MongoRedisRepository, get_repo
from serving.api.models import WalletRiskResponse, WalletSubgraphResponse

router = APIRouter(tags=["wallets"])

_ETH_ADDRESS_RE = re.compile(r"^0x[0-9a-f]{40}$")


def normalize_and_validate_eth_address(address: str) -> str:
    """Đổi về chữ thường rồi kiểm tra định dạng `0x` + 40 ký tự hex."""
    candidate = (address or "").strip().lower()
    if not _ETH_ADDRESS_RE.match(candidate):
        raise HTTPException(
            status_code=422,
            detail=(
                "Địa chỉ ví không hợp lệ: phải bắt đầu bằng '0x' và theo sau bởi "
                "đúng 40 ký tự hệ thập lục phân (0-9, a-f)."
            ),
        )
    return candidate


@router.get("/wallets/{address}/risk", response_model=WalletRiskResponse)
def get_wallet_risk(
    address: str,
    repo: MongoRedisRepository = Depends(get_repo),
) -> WalletRiskResponse:
    clean_addr = normalize_and_validate_eth_address(address)
    data = repo.get_wallet_risk(clean_addr)
    return WalletRiskResponse.model_validate(data)


@router.get("/wallets/{address}/subgraph", response_model=WalletSubgraphResponse)
def get_wallet_subgraph(
    address: str,
    max_hops: int = Query(default=2, ge=1, le=4),
    repo: MongoRedisRepository = Depends(get_repo),
) -> WalletSubgraphResponse:
    clean_addr = normalize_and_validate_eth_address(address)
    data = repo.get_wallet_subgraph(clean_addr, max_hops=max_hops)
    return WalletSubgraphResponse.model_validate(data)
