# =============================================================================
# FILE: infra/docker/python-app/Dockerfile
# NÓ LÀM GÌ:
#   Đóng gói image Python cho các service Thu thập (collectors), Chuẩn hóa
#   (normalizer), và Lưu kho Bronze (bronze-sink).
# =============================================================================
FROM python:3.11-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PYTHONPATH=/app

WORKDIR /app

RUN apt-get update && apt-get install -y --no-install-recommends curl \
    && rm -rf /var/lib/apt/lists/*

ARG REQUIREMENTS=requirements/collect.txt
COPY requirements/ requirements/
RUN pip install -r ${REQUIREMENTS}

COPY common/ common/
COPY config/ config/
COPY scripts/ scripts/
COPY ingest/ ingest/
COPY streaming/ streaming/
COPY batch/ batch/

RUN useradd --create-home --uid 1000 app
USER app

EXPOSE 9100
CMD ["python", "-c", "print('Hãy chỉ định command, ví dụ: python -m ingest.collectors.binance')"]
