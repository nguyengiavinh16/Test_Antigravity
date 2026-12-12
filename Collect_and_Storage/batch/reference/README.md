<!--
FILE: batch/reference/README.md
THUỘC PHẦN: Người 4 – Batch, Lakehouse & Graph

NÓ LÀM GÌ:
  Giải thích ý nghĩa và quy tắc cập nhật hai file dữ liệu tham chiếu tĩnh
  (`token_registry.csv` và `exchange_wallets.csv`) trước khi nạp lên Iceberg.

VÌ SAO CẦN:
  Đảm bảo mọi thành viên khi thêm đồng token mới hoặc ví sàn mới đều tuân thủ
  đúng quy tắc chữ thường (`lowercase`) và số chữ số thập phân (`decimals`).
-->

# Dữ liệu tham chiếu tĩnh (`batch/reference/`)

Thư mục này chứa hai bảng danh bạ nền tảng (mục **3.5 E2** trong Project Brief), được job [`ref_tables.py`](../spark/jobs/ref_tables.py) nạp vào namespace `lake.ref` trên Iceberg:

| File | Bảng đích trên Iceberg | Vai trò chính |
|---|---|---|
| `token_registry.csv` | `lake.ref.token_registry` | Ánh xạ `token_address` -> `symbol`, `decimals`, `is_stable` để chia `10^decimals` và loại bỏ token giả mạo |
| `exchange_wallets.csv` | `lake.ref.exchange_wallets` | Đánh dấu ví nóng của sàn tập trung để dừng lan truyền taint (`is_exchange = true`) |

## Quy tắc khi chỉnh sửa

1. **Địa chỉ ví và hợp đồng luôn viết chữ thường** (`0x...`, 42 ký tự với mạng Ethereum).
2. Các dòng bắt đầu bằng dấu `#` ở đầu file được cả Python CSV reader lẫn Spark (`comment="#"`) tự động bỏ qua.
3. Khi thêm ví sàn lấy từ Etherscan hoặc Arkham công khai, giữ cột `source` là `"public label, verify"`.
