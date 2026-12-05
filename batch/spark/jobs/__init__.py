"""
FILE: batch/spark/jobs/__init__.py
THUỘC PHẦN: Người 4 – Batch, Lakehouse & Graph

NÓ LÀM GÌ:
    Chứa toàn bộ 11 job PySpark xây dựng Lakehouse 3 tầng trên Apache Iceberg:
      - Tầng Reference (`lake.ref.*`): `ref_tables.py`
      - Tầng Silver (`lake.silver.*`): `silver_trades.py`, `silver_minute_price.py`,
        `silver_token_transfers.py`, `silver_labels.py`, `silver_pump_events.py`
      - Tầng Gold (`lake.gold.*`): `gold_symbol_features.py`, `gold_wallet_edges.py`,
        `gold_wallet_risk.py`, `gold_pump_cases.py`, `dq_daily.py`
      - Kiểm chứng học thuật: `elliptic_validate.py`

VÌ SAO CẦN:
    Mỗi bảng Iceberg có một job độc lập, ghi đè theo từng phân vùng ngày (idempotent)
    để khi một bước gặp lỗi, Airflow chỉ cần chạy lại đúng bước đó.
"""
