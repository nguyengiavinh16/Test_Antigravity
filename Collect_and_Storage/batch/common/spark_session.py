"""
FILE: batch/common/spark_session.py
THUỘC PHẦN: Người 4 – Batch, Lakehouse & Graph

NÓ LÀM GÌ:
    Khởi tạo đối tượng `SparkSession` — "trung tâm chỉ huy" của Apache Spark —
    đã được gắn sẵn đầy đủ chìa khóa để nói chuyện với:
      1. Catalog Iceberg tên `lake` (lưu mục lục bảng trong PostgreSQL qua JDBC).
      2. Kho lưu bảng Iceberg tại `s3://warehouse/` trên MinIO (qua `S3FileIO`).
      3. Kho đọc dữ liệu thô tại `s3a://bronze/` trên MinIO (qua Hadoop `S3A`).
      4. Tự động khởi tạo 3 ngăn kệ (namespace): `lake.ref`, `lake.silver`, `lake.gold`.

    Hãy tưởng tượng Spark là một đoàn đầu bếp đến nhà hàng làm việc: file này phát
    cho họ chìa khóa kho đông lạnh (`s3a://bronze`), chìa khóa tủ trưng bày món ăn
    (`s3://warehouse`), và cuốn sổ kiểm kê chung (`jdbc:postgresql://.../iceberg_catalog`)
    để sau khi nấu xong, quầy phục vụ Trino của Người 1 mở đúng cuốn sổ đó ra là
    thấy ngay các bảng mới!

VÌ SAO CẦN:
    Iceberg và S3 yêu cầu hơn 20 tham số cấu hình chính xác (tên class Java, kiểu
    đường dẫn path-style cho MinIO, múi giờ UTC, chế độ ghi đè theo từng phân vùng
    ngày...). Chỉ cần thiếu `s3.path-style-access=true` hoặc lệch múi giờ là job
    Spark sẽ báo lỗi kết nối hoặc ghi sai ngày.

ĐẦU VÀO / ĐẦU RA:
    - Đầu vào: Tên ứng dụng (`app_name`) và các biến môi trường trong `common.config.settings`.
    - Đầu ra: Một `SparkSession` sẵn sàng chạy SQL / DataFrame trên `lake.ref.*`,
      `lake.silver.*`, `lake.gold.*`.

CÁCH CHẠY:
    Được gọi ở đầu mỗi Spark job trong `batch/spark/jobs/*.py`:
        from batch.common.spark_session import build_spark_session
        spark = build_spark_session("cg-silver-trades")

THUẬT NGỮ:
    - SparkSession: điểm bắt đầu của mọi chương trình PySpark để đọc file, chạy SQL
      và tạo bảng.
    - Iceberg Catalog (`lake`): cuốn mục lục quản lý danh sách các bảng. Ta dùng
      JDBC Catalog (lưu trong Postgres) để cả Spark lẫn Trino cùng nhìn thấy một
      nguồn sự thật duy nhất.
    - Namespace (`ref`, `silver`, `gold`): giống như các thư mục con chia nhóm bảng:
        * `ref`   : bảng tra cứu tĩnh (danh bạ coin, danh sách token, ví sàn).
        * `silver`: bảng dữ liệu sạch chi tiết từng giao dịch.
        * `gold`  : bảng tổng hợp chỉ số theo phút, mạng lưới ví và điểm rủi ro.
    - Partition Overwrite (`dynamic`): khi chạy lại job của ngày `2026-10-01`, Spark
      chỉ xóa và ghi lại đúng ngăn kéo ngày `2026-10-01`, giữ nguyên dữ liệu các ngày
      khác (tính chất "chạy lại bao nhiêu lần kết quả vẫn y hệt" — idempotent).
"""

from __future__ import annotations

import logging
import os
from typing import TYPE_CHECKING, Any

from common.config import settings

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

log = logging.getLogger(__name__)

LAKE_CATALOG = "lake"
LAKE_NAMESPACES = ("ref", "silver", "gold")

try:
    import pyspark  # noqa: F401

    HAS_PYSPARK = True
except ImportError:
    HAS_PYSPARK = False


def spark_iceberg_conf(extra_conf: dict[str, str] | None = None) -> dict[str, str]:
    """Sinh từ điển cấu hình Spark cho Iceberg JDBC catalog `lake` + MinIO S3/S3A.

    Tách riêng thành hàm thuần (không cần import `pyspark`) để unit test có thể
    kiểm tra toàn bộ tham số cấu hình ngay trên máy không cài Spark.
    """
    ssl_enabled = "true" if settings.s3_endpoint.lower().startswith("https://") else "false"
    region = settings.s3_region
    warehouse_uri = os.environ.get("ICEBERG_WAREHOUSE_URI", f"s3://{settings.warehouse_bucket}/")
    java_region_opt = f"-Daws.region={region}"

    conf: dict[str, str] = {
        # Kích hoạt các lệnh SQL mở rộng của Iceberg (MERGE INTO, CALL system...).
        "spark.sql.extensions": "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        # Luôn tính ngày giờ theo chuẩn quốc tế UTC để cột `date` không bị lệch +7 tiếng.
        "spark.sql.session.timeZone": "UTC",
        # Cho phép ghi đè đúng phân vùng (partition) đang xử lý mà không xóa cả bảng.
        "spark.sql.sources.partitionOverwriteMode": "dynamic",
        # ---- Cấu hình Iceberg JDBC Catalog tên `lake` ----
        f"spark.sql.catalog.{LAKE_CATALOG}": "org.apache.iceberg.spark.SparkCatalog",
        f"spark.sql.catalog.{LAKE_CATALOG}.type": "jdbc",
        f"spark.sql.catalog.{LAKE_CATALOG}.uri": settings.iceberg_jdbc_url,
        f"spark.sql.catalog.{LAKE_CATALOG}.jdbc.user": settings.pg_user,
        f"spark.sql.catalog.{LAKE_CATALOG}.jdbc.password": settings.pg_password,
        f"spark.sql.catalog.{LAKE_CATALOG}.jdbc.schema-version": "V1",
        f"spark.sql.catalog.{LAKE_CATALOG}.warehouse": warehouse_uri,
        f"spark.sql.catalog.{LAKE_CATALOG}.io-impl": "org.apache.iceberg.aws.s3.S3FileIO",
        f"spark.sql.catalog.{LAKE_CATALOG}.s3.endpoint": settings.s3_endpoint,
        f"spark.sql.catalog.{LAKE_CATALOG}.s3.path-style-access": "true",
        f"spark.sql.catalog.{LAKE_CATALOG}.s3.access-key-id": settings.s3_access_key,
        f"spark.sql.catalog.{LAKE_CATALOG}.s3.secret-access-key": settings.s3_secret_key,
        f"spark.sql.catalog.{LAKE_CATALOG}.client.region": region,
        # AWS SDK v2 bên trong S3FileIO cần biết region qua thuộc tính hệ thống Java.
        "spark.driver.extraJavaOptions": java_region_opt,
        "spark.executor.extraJavaOptions": java_region_opt,
        # ---- Cấu hình Hadoop S3A để Spark đọc trực tiếp file thô ở `s3a://bronze/...` ----
        "spark.hadoop.fs.s3a.endpoint": settings.s3_endpoint,
        "spark.hadoop.fs.s3a.access.key": settings.s3_access_key,
        "spark.hadoop.fs.s3a.secret.key": settings.s3_secret_key,
        "spark.hadoop.fs.s3a.path.style.access": "true",
        "spark.hadoop.fs.s3a.impl": "org.apache.hadoop.fs.s3a.S3AFileSystem",
        "spark.hadoop.fs.s3a.connection.ssl.enabled": ssl_enabled,
        "spark.hadoop.fs.s3a.aws.credentials.provider": "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider",
    }
    if extra_conf:
        conf.update(extra_conf)
    return conf


def ensure_lake_namespaces(spark: "SparkSession", catalog: str = LAKE_CATALOG) -> None:
    """Tạo sẵn các namespace `lake.ref`, `lake.silver`, `lake.gold` nếu chưa có."""
    for ns in LAKE_NAMESPACES:
        spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {catalog}.{ns}")


def build_spark_session(
    app_name: str,
    master: str | None = None,
    create_namespaces: bool = True,
    extra_conf: dict[str, Any] | None = None,
) -> "SparkSession":
    """Khởi tạo `SparkSession` với đầy đủ cấu hình Iceberg/MinIO và tạo sẵn namespace.

    - Nếu chạy bằng `python -m batch.spark.jobs.<x>` trực tiếp: mặc định dùng `local[*]`.
    - Nếu chạy bằng `spark-submit --master ...`: ưu tiên master do `spark-submit` truyền vào.
    """
    if not HAS_PYSPARK:
        raise RuntimeError(
            "Không tìm thấy thư viện `pyspark`. Hãy chạy job bên trong container `spark`/`airflow` "
            "hoặc cài `pip install -r requirements/batch.txt`."
        )

    from pyspark.sql import SparkSession

    # Đảm bảo biến môi trường AWS_REGION có mặt cho AWS SDK v2 trước khi JVM khởi động.
    os.environ.setdefault("AWS_REGION", settings.s3_region)
    os.environ.setdefault("AWS_ACCESS_KEY_ID", settings.s3_access_key)
    os.environ.setdefault("AWS_SECRET_ACCESS_KEY", settings.s3_secret_key)

    builder = SparkSession.builder.appName(app_name)

    resolved_master = master or os.environ.get("SPARK_MASTER")
    if resolved_master:
        builder = builder.master(resolved_master)
    elif "SPARK_HOME" not in os.environ and "PYSPARK_SUBMIT_ARGS" not in os.environ:
        builder = builder.master("local[*]")

    str_extra = {k: str(v) for k, v in (extra_conf or {}).items()}
    for key, val in spark_iceberg_conf(str_extra).items():
        builder = builder.config(key, val)

    # Nếu chưa có master nào được đặt (kể cả từ spark-submit), dùng mặc định `local[*]`.
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel(os.environ.get("SPARK_LOG_LEVEL", "WARN"))

    if create_namespaces:
        ensure_lake_namespaces(spark)

    log.info("Đã khởi tạo SparkSession '%s' (catalog=%s, uri=%s)", app_name, LAKE_CATALOG, settings.iceberg_jdbc_url)
    return spark
