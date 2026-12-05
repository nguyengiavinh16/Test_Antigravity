"""
FILE: batch/airflow/dags/gdelt_15m_ingest.py
THUỘC PHẦN: Người 4 – Batch, Lakehouse & Graph (Airflow DAG Tin tức GDELT 15 phút)

NÓ LÀM GÌ:
    Chạy mỗi 15 phút để tải gói cập nhật tin tức toàn cầu GDELT 2.0 GKG về Bronze,
    lọc các bài báo nhắc tới các đồng coin đang theo dõi trong `config/pairs.yaml`
    và đẩy danh sách mốc thời gian tin tức mới nhất vào Redis (`news:recent:{base}`)
    để Detector dùng giảm báo nhầm (phân biệt tin thật vs pump không tin tức).

VÌ SAO CẦN:
    Project brief mục 3.5 & 5.1: có tin thật (niêm yết, hợp tác lớn) thì biến động
    giá ít nghi ngờ hơn so với trường hợp không có tin tức nào (`NO_NEWS`).
"""

from __future__ import annotations

from datetime import datetime, timedelta
import json
import logging

try:
    from airflow import DAG  # type: ignore[import-not-found]
    from airflow.operators.python import PythonOperator  # type: ignore[import-not-found]
except ImportError:  # pragma: no cover
    _ACTIVE_DAG: "DAG | None" = None

    class PythonOperator:  # type: ignore[no-redef]
        def __init__(self, task_id: str, python_callable, dag=None, **kwargs):
            self.task_id = task_id
            self.python_callable = python_callable
            target_dag = dag or _ACTIVE_DAG
            if target_dag is not None:
                target_dag.tasks[task_id] = self

    class DAG:  # type: ignore[no-redef]
        def __init__(self, dag_id: str, **kwargs):
            self.dag_id = dag_id
            self.kwargs = kwargs
            self.tasks: dict[str, PythonOperator] = {}

        def __enter__(self):
            global _ACTIVE_DAG
            _ACTIVE_DAG = self
            return self

        def __exit__(self, *args):
            global _ACTIVE_DAG
            _ACTIVE_DAG = None
            return False


log = logging.getLogger(__name__)


def sync_gdelt_to_bronze_and_redis(date_str: str | None = None) -> int:
    """Tải GDELT mới nhất lên Bronze và đẩy mốc thời gian nhắc tới từng coin sang Redis."""
    from batch.common.s3 import BronzeStore
    from batch.ingest.gdelt import extract_mentions_from_gkg_zip, ingest_latest_gdelt
    from common.config import settings
    from common.symbols import SymbolMap
    from common.timeutils import now_ms, utc_date_str

    d = date_str or utc_date_str()
    res = ingest_latest_gdelt(date_str=d, stream="gkg")
    store = BronzeStore()
    zip_bytes = store.get_bytes(res["key"])

    sm = SymbolMap.load(settings.pairs_file)
    bases = sorted({info.base for info in sm.all_infos()})
    mentions = extract_mentions_from_gkg_zip(zip_bytes, bases)

    import redis

    r_client = redis.Redis.from_url(settings.redis_url, decode_responses=True)
    ts_now = now_ms()
    by_base: dict[str, list[dict[str, object]]] = {}
    for m in mentions:
        by_base.setdefault(str(m["ticker"]).upper(), []).append(
            {"ts_ms": ts_now, "url": m.get("url", ""), "tone": m.get("tone", 0.0)}
        )

    for base, items in by_base.items():
        key = f"news:recent:{base}"
        r_client.set(key, json.dumps(items, ensure_ascii=False), ex=6 * 3600)
    r_client.set("news:gdelt:last_sync", str(ts_now), ex=3600)
    log.info("GDELT sync hoàn tất: %d lượt nhắc tới %d đồng coin.", len(mentions), len(by_base))
    return len(mentions)


DEFAULT_ARGS = {
    "owner": "cryptoguard-batch",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}

with DAG(
    dag_id="cryptoguard_gdelt_15m_ingest",
    default_args=DEFAULT_ARGS,
    description="Cập nhật tin tức GDELT 2.0 mỗi 15 phút vào Bronze và Redis news:recent:{base}",
    schedule="*/15 * * * *",
    start_date=datetime(2025, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["cryptoguard", "gdelt", "news"],
) as dag:
    sync_gdelt = PythonOperator(
        task_id="sync_gdelt_15m",
        python_callable=sync_gdelt_to_bronze_and_redis,
        op_kwargs={"date_str": "{{ ds }}"},
    )
