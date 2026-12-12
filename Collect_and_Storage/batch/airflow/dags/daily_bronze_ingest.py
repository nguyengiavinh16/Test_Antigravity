"""
FILE: batch/airflow/dags/daily_bronze_ingest.py
THUỘC PHẦN: Người 4 – Batch, Lakehouse & Graph (Airflow DAG Nạp Bronze Hằng ngày)

NÓ LÀM GÌ:
    Lên lịch chạy hằng ngày lúc 01:00 UTC để tải dữ liệu thô từ 5 nguồn chính về
    tầng Bronze (MinIO `s3://bronze/`):
      - `batch.ingest.binance_vision` (trades + klines_1m)
      - `batch.ingest.aws_eth` (Ethereum ERC-20 token_transfers)
      - `batch.ingest.ofac` (danh sách trừng phạt OFAC SDN XML)
      - `batch.ingest.darklist` (danh sách ví scam/phishing MEW)
      - `batch.ingest.pump_dataset` (tập nhãn Sapienza D4)

VÌ SAO CẦN:
    Tự động hóa việc thu thập dữ liệu lịch sử theo ngày (`{{ ds }}`) có cơ chế
    retry và bỏ qua file đã tồn tại (incremental) để không phải chạy tay mỗi ngày.

ĐẦU VÀO / ĐẦU RA:
    - Đầu vào: ngày logic Airflow `{{ ds }}` (YYYY-MM-DD).
    - Đầu ra : file gốc bất biến lưu trong bucket `bronze` trên MinIO.

CÁCH CHẠY:
    Airflow tự động quét từ `/opt/cryptoguard/batch/airflow/dags`.
"""

from __future__ import annotations

from datetime import datetime, timedelta

try:
    from airflow import DAG  # type: ignore[import-not-found]
    from airflow.operators.bash import BashOperator  # type: ignore[import-not-found]
except ImportError:  # pragma: no cover - fallback khi test ngoài container Airflow
    _ACTIVE_DAG: "DAG | None" = None

    class BashOperator:  # type: ignore[no-redef]
        def __init__(self, task_id: str, bash_command: str, dag=None, **kwargs):
            self.task_id = task_id
            self.bash_command = bash_command
            self.dag = dag or _ACTIVE_DAG
            if self.dag is not None:
                self.dag.tasks[task_id] = self

        def __rshift__(self, other):
            return other

    class DAG:  # type: ignore[no-redef]
        def __init__(self, dag_id: str, **kwargs):
            self.dag_id = dag_id
            self.kwargs = kwargs
            self.tasks: dict[str, BashOperator] = {}

        def __enter__(self):
            global _ACTIVE_DAG
            _ACTIVE_DAG = self
            return self

        def __exit__(self, *args):
            global _ACTIVE_DAG
            _ACTIVE_DAG = None
            return False


DEFAULT_ARGS = {
    "owner": "cryptoguard-batch",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="cryptoguard_daily_bronze_ingest",
    default_args=DEFAULT_ARGS,
    description="Nạp dữ liệu thô hằng ngày từ Binance Vision, AWS ETH, OFAC, Darklist, P&D về Bronze",
    schedule="0 1 * * *",
    start_date=datetime(2025, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["cryptoguard", "bronze", "ingest"],
) as dag:
    ingest_binance_trades = BashOperator(
        task_id="ingest_binance_vision_trades",
        bash_command=(
            "cd /opt/cryptoguard && "
            "python -m batch.ingest.binance_vision --date {{ ds }} --dataset trades"
        ),
    )

    ingest_binance_klines = BashOperator(
        task_id="ingest_binance_vision_klines",
        bash_command=(
            "cd /opt/cryptoguard && "
            "python -m batch.ingest.binance_vision --date {{ ds }} --dataset klines_1m"
        ),
    )

    ingest_aws_eth = BashOperator(
        task_id="ingest_aws_eth_transfers",
        bash_command=(
            "cd /opt/cryptoguard && "
            "python -m batch.ingest.aws_eth --date {{ ds }} --allow-empty"
        ),
    )

    ingest_ofac = BashOperator(
        task_id="ingest_ofac_sdn",
        bash_command="cd /opt/cryptoguard && python -m batch.ingest.ofac --date {{ ds }}",
    )

    ingest_darklist = BashOperator(
        task_id="ingest_mew_darklist",
        bash_command="cd /opt/cryptoguard && python -m batch.ingest.darklist --date {{ ds }}",
    )

    ingest_pump_d4 = BashOperator(
        task_id="ingest_pump_dataset",
        bash_command="cd /opt/cryptoguard && python -m batch.ingest.pump_dataset",
    )
