-- =============================================================================
-- FILE: infra/docker/postgres/init/01_create_databases.sql
-- NÓ LÀM GÌ:
--   Tạo 2 database cho phần lưu trữ & lập lịch batch khi Postgres khởi động lần đầu:
--     iceberg_catalog : "mục lục" của các bảng Iceberg (ref & silver)
--     airflow         : Airflow ghi lịch sử chạy DAG
-- =============================================================================
CREATE DATABASE iceberg_catalog;
CREATE DATABASE airflow;
