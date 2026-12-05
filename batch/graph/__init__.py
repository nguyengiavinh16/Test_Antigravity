"""
FILE: batch/graph/__init__.py
THUỘC PHẦN: Người 4 – Batch, Lakehouse & Graph

NÓ LÀM GÌ:
    Gói chứa các thuật toán phân tích đồ thị dòng tiền viết bằng Python thuần
    (`taint.py`), hoàn toàn độc lập với Spark/GraphFrames để có thể kiểm thử đơn
    vị cực nhanh trong vài mili giây và tái sử dụng cho bài kiểm chứng Elliptic.

VÌ SAO CẦN:
    Theo `docs/CODE_STYLE.md` mục 4, phần logic tính toán cốt lõi phải tách khỏi
    hạ tầng nặng (Spark/Kafka) để chạy được `pytest` trên mọi máy tính.

CÁCH CHẠY:
    from batch.graph.taint import compute_wallet_risk, propagate_taint
"""
