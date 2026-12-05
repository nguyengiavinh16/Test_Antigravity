"""
FILE: batch/airflow/dags/daily_lakehouse_etl.py
THUỘC PHẦN: Người 4 – Batch, Lakehouse & Graph (Airflow DAG Spark Silver -> Gold)

NÓ LÀM GÌ:
    Lên lịch chạy hằng ngày lúc 02:00 UTC (sau khi nạp Bronze xong) để điều phối
    chuỗi job PySpark xây dựng toàn bộ Lakehouse Iceberg:
      1. `ref_tables`: cập nhật `symbol_map`, `token_registry`, `exchange_wallets`.
      2. Tầng Silver: `silver_trades`, `silver_minute_price`, `silver_labels`,
         `silver_pump_events` -> rồi `silver_token_transfers` (cần `minute_price` & `token_registry`).
      3. Tầng Gold & Graph: `gold_symbol_features` (+ Redis baseline),
         `gold_wallet_edges` -> `gold_wallet_risk` (+ Redis wallet_risk),
         `gold_pump_cases`, `dq_daily` (+ MongoDB `dq_reports`).

VÌ SAO CẦN:
    Đảm bảo thứ tự phụ thuộc chặt chẽ giữa các bảng Reference -> Silver -> Gold,
    tự động thử lại đúng bước lỗi nhờ tính chất idempotent theo phân vùng ngày.
"""

from __future__ import annotations

from datetime import datetime, timedelta

try:
    from airflow import DAG  # type: ignore[import-not-found]
    from airflow.operators.bash import BashOperator  # type: ignore[import-not-found]
except ImportError:  # pragma: no cover
    _ACTIVE_DAG: "DAG | None" = None

    class BashOperator:  # type: ignore[no-redef]
        def __init__(self, task_id: str, bash_command: str, dag=None, **kwargs):
            self.task_id = task_id
            self.bash_command = bash_command
            self.downstream: list[str] = []
            target_dag = dag or _ACTIVE_DAG
            if target_dag is not None:
                target_dag.tasks[task_id] = self

        def __rshift__(self, other):
            targets = other if isinstance(other, list) else [other]
            for t in targets:
                self.downstream.append(t.task_id)
            return other

        def __rrshift__(self, other):
            sources = other if isinstance(other, list) else [other]
            for s in sources:
                s.downstream.append(self.task_id)
            return self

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
    dag_id="cryptoguard_daily_lakehouse_etl",
    default_args=DEFAULT_ARGS,
    description="Chuỗi PySpark ETL Reference -> Silver -> Gold & Graph đẩy kết quả sang Redis/MongoDB",
    schedule="0 2 * * *",
    start_date=datetime(2025, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["cryptoguard", "spark", "iceberg", "graph"],
) as dag:
    t_ref = BashOperator(
        task_id="ref_tables",
        bash_command="cd /opt/cryptoguard && python -m batch.spark.jobs.ref_tables",
    )
    t_silver_trades = BashOperator(
        task_id="silver_trades",
        bash_command="cd /opt/cryptoguard && python -m batch.spark.jobs.silver_trades --date {{ ds }} --include-kafka-sink",
    )
    t_silver_price = BashOperator(
        task_id="silver_minute_price",
        bash_command="cd /opt/cryptoguard && python -m batch.spark.jobs.silver_minute_price --date {{ ds }}",
    )
    t_silver_labels = BashOperator(
        task_id="silver_labels",
        bash_command="cd /opt/cryptoguard && python -m batch.spark.jobs.silver_labels --date {{ ds }}",
    )
    t_silver_pump = BashOperator(
        task_id="silver_pump_events",
        bash_command="cd /opt/cryptoguard && python -m batch.spark.jobs.silver_pump_events",
    )
    t_silver_eth = BashOperator(
        task_id="silver_token_transfers",
        bash_command="cd /opt/cryptoguard && python -m batch.spark.jobs.silver_token_transfers --date {{ ds }}",
    )
    t_gold_features = BashOperator(
        task_id="gold_symbol_features",
        bash_command="cd /opt/cryptoguard && python -m batch.spark.jobs.gold_symbol_features --date {{ ds }}",
    )
    t_gold_edges = BashOperator(
        task_id="gold_wallet_edges",
        bash_command="cd /opt/cryptoguard && python -m batch.spark.jobs.gold_wallet_edges --date {{ ds }} --days 30",
    )
    t_gold_risk = BashOperator(
        task_id="gold_wallet_risk",
        bash_command="cd /opt/cryptoguard && python -m batch.spark.jobs.gold_wallet_risk --date {{ ds }}",
    )
    t_gold_cases = BashOperator(
        task_id="gold_pump_cases",
        bash_command="cd /opt/cryptoguard && python -m batch.spark.jobs.gold_pump_cases",
    )
    t_dq_daily = BashOperator(
        task_id="dq_daily",
        bash_command="cd /opt/cryptoguard && python -m batch.spark.jobs.dq_daily --date {{ ds }}",
    )

    t_ref >> [t_silver_trades, t_silver_price, t_silver_labels, t_silver_pump]
    [t_ref, t_silver_price] >> t_silver_eth
    t_silver_trades >> t_gold_features
    t_silver_eth >> t_gold_edges
    [t_gold_edges, t_silver_labels, t_ref] >> t_gold_risk
    t_silver_pump >> t_gold_cases
    [t_silver_trades, t_silver_eth] >> t_dq_daily
