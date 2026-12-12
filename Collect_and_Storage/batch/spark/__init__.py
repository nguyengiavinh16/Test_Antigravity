"""
FILE: batch/spark/__init__.py
THUỘC PHẦN: Người 4 – Batch, Lakehouse & Graph

NÓ LÀM GÌ:
    Đánh dấu thư mục `batch/spark/` là package chứa các công việc ETL PySpark
    (`jobs/`) và mẫu triển khai trên Kubernetes (`k8s/`).

VÌ SAO CẦN:
    Cho phép vừa chạy từng job bằng `spark-submit batch/spark/jobs/<job>.py` vừa
    chạy bằng `python -m batch.spark.jobs.<job>` từ gốc repo.
"""
