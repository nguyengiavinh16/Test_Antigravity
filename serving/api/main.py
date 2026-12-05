"""
FILE: serving/api/main.py
THUỘC PHẦN: Người 5 – ML, Serving & Evaluation (trung tâm FastAPI cổng 8000)

NÓ LÀM GÌ:
    Điểm khởi đầu của dịch vụ API và giao diện web CryptoGuard. File này lắp ghép
    tất cả các mảnh lại với nhau:
      1. Gắn các quầy tra cứu REST (`/alerts`, `/cases`, `/wallets/{address}/risk`,
         `/symbols/{symbol}/features`, `/dq/reports`) và kênh trực tiếp `/ws/alerts`.
      2. Mở đường dẫn `/health` kiểm tra tình trạng sống còn của MongoDB, Redis và
         Kafka mà KHÔNG bao giờ bị sập kể cả khi cả 3 dịch vụ kia đang tắt.
      3. Đo đếm lưu lượng từng đường dẫn vào bộ đếm Prometheus
         `cg_api_requests_total{path,status}` (dùng khuôn mẫu đường dẫn như
         `/wallets/{address}/risk` thay vì URL thô).
      4. Phục vụ giao diện Dashboard tiếng Việt tại `/ui`.

    Ví dụ đời thường: nếu mỗi router là một phòng ban chuyên môn thì `main.py` là
    sảnh chính tòa nhà: có cửa xoay đếm lượt khách ra vào (middleware metric), bảng
    đèn báo điện nước tòa nhà (`/health`) và màn hình lớn treo ở sảnh (`/ui`).

VÌ SAO CẦN:
    Trong `docker-compose.yml`, service `api` khởi chạy đúng lệnh:
    `uvicorn serving.api.main:app --host 0.0.0.0 --port 8000`.

ĐẦU VÀO / ĐẦU RA:
    - Đầu vào : HTTP & WebSocket tại cổng 8000.
    - Đầu ra  : JSON theo `docs/data_contracts.md` mục 11, giao diện HTML tại `/ui`,
                và số đo Prometheus tại `/metrics` (cùng cổng 9100 nếu bật).

CÁCH CHẠY:
    .\.venv\Scripts\python -m uvicorn serving.api.main:app --reload --port 8000

THUẬT NGỮ:
    - CORS (Cross-Origin Resource Sharing): giấy phép cho trình duyệt mở từ cổng
      khác được phép gọi sang API cổng 8000 mà không bị chặn bảo mật.
    - Route template (khuôn mẫu đường dẫn): ghi nhãn metric là `/alerts/{alert_id}`
      thay vì `/alerts/6f1c...`. Nếu ghi URL thô, 1 triệu mã alert khác nhau sẽ sinh
      ra 1 triệu dòng metric làm tràn bộ nhớ Prometheus (lỗi "high cardinality").
"""

from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
import os
from pathlib import Path

from fastapi import Depends, FastAPI, Request, Response
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles
from prometheus_client import CONTENT_TYPE_LATEST, REGISTRY, generate_latest

from common.config import settings
from common.log import setup_logging
from common.metrics import Counter, start_metrics_server
from serving.api.deps import MongoRedisRepository, get_repo
from serving.api.models import HealthResponse, ServiceCheck
from serving.api.routers import alerts, cases, dq, evaluation, market, symbols, wallets
from serving.api.ws import AlertBroadcaster, create_ws_router

DASHBOARD_DIR = Path(__file__).resolve().parent.parent / "dashboard"


def get_api_requests_counter() -> Counter:
    existing = REGISTRY._names_to_collectors.get("cg_api_requests_total")
    if existing is not None:
        return existing  # type: ignore[return-value]
    return Counter(
        "cg_api_requests_total",
        "Tổng số HTTP request tới FastAPI chia theo route template và mã trạng thái",
        ["path", "status"],
    )


API_REQUESTS = get_api_requests_counter()


def _extract_route_template(request: Request) -> str:
    """Lấy route template (ví dụ `/wallets/{address}/risk`) thay vì URL thô.

    BẪY QUAN TRỌNG: Phải gọi hàm này SAU `await call_next(request)` vì lúc đó bộ
    định tuyến của Starlette mới khớp xong đường dẫn và điền `request.scope['route']`.
    Với các route dùng `{case_id:path}`, ta bỏ hậu tố `:path` cho nhãn gọn đẹp.
    """
    route = request.scope.get("route")
    if route is not None and getattr(route, "path", None):
        raw_template = str(route.path)
        return raw_template.replace(":path}", "}")
    if request.url.path.startswith("/ui"):
        return "/ui"
    return "/__unmatched__"


def _probe_kafka_quick() -> tuple[bool, str]:
    """Kiểm tra nhanh Kafka (timeout 1.5s) khi luồng nền WS chưa tự kiểm tra."""
    try:
        from confluent_kafka import AdminClient

        admin = AdminClient(
            {
                "bootstrap.servers": settings.kafka_bootstrap,
                "socket.timeout.ms": 1500,
            }
        )
        admin.list_topics(timeout=1.5)
        return True, "connected"
    except Exception as exc:
        return False, str(exc)


def create_app(start_background_ws: bool | None = None) -> FastAPI:
    log = setup_logging("api")

    # Cho phép tắt luồng nền WS trong unit test qua tham số hoặc biến môi trường
    # `CG_DISABLE_WS_BG=1` để pytest chạy tức thì, không phải đợi timeout mạng.
    if start_background_ws is None:
        disable_bg = os.environ.get("CG_DISABLE_WS_BG", "0").strip().lower() in {
            "1",
            "true",
            "yes",
            "on",
        }
        enable_bg = not disable_bg
    else:
        enable_bg = start_background_ws

    broadcaster: AlertBroadcaster | None = None

    def _resolve_current_repo():
        override = app.dependency_overrides.get(get_repo)
        if override is not None:
            return override()
        return get_repo()

    broadcaster = AlertBroadcaster(repo_provider=_resolve_current_repo)

    @asynccontextmanager
    async def lifespan(_app: FastAPI):
        if enable_bg:
            start_metrics_server()
            broadcaster.start(asyncio.get_running_loop())
            log.info("FastAPI + WS broadcaster đã khởi động (env=%s)", settings.env)
        try:
            yield
        finally:
            broadcaster.stop()

    app = FastAPI(
        title="CryptoGuard Serving API",
        description="API cảnh báo thao túng thị trường & tra cứu rủi ro ví rửa tiền crypto",
        version="0.1.0",
        lifespan=lifespan,
    )
    app.state.broadcaster = broadcaster

    app.add_middleware(
        CORSMiddleware,
        allow_origins=["*"],
        allow_credentials=True,
        allow_methods=["*"],
        allow_headers=["*"],
    )

    @app.middleware("http")
    async def prometheus_http_middleware(request: Request, call_next):
        status_code = 500
        try:
            response = await call_next(request)
            status_code = response.status_code
            return response
        finally:
            template_path = _extract_route_template(request)
            API_REQUESTS.labels(path=template_path, status=str(status_code)).inc()

    @app.get("/health", response_model=HealthResponse, tags=["system"])
    def health_check(repo: MongoRedisRepository = Depends(get_repo)) -> HealthResponse:
        repo_health = repo.check_health()

        if broadcaster.mode in ("kafka", "mongo_poll"):
            k_ok, k_detail = broadcaster.kafka_ok, broadcaster.kafka_detail
        elif not enable_bg:
            k_ok, k_detail = False, "disabled in test mode"
        else:
            k_ok, k_detail = _probe_kafka_quick()

        mongo_status = ServiceCheck(**repo_health["mongo"])
        redis_status = ServiceCheck(**repo_health["redis"])
        kafka_status = ServiceCheck(ok=k_ok, detail=k_detail)

        overall = "ok" if (mongo_status.ok and redis_status.ok) else "degraded"
        return HealthResponse(
            status=overall,
            env=settings.env,
            services={
                "mongo": mongo_status,
                "redis": redis_status,
                "kafka": kafka_status,
            },
            ws_mode=broadcaster.mode,
            current_model=repo_health.get("current_model"),
        )

    @app.get("/metrics", include_in_schema=False)
    def metrics_endpoint() -> Response:
        return Response(content=generate_latest(), media_type=CONTENT_TYPE_LATEST)

    # Gắn tất cả REST routers & WebSocket router.
    app.include_router(alerts.router)
    app.include_router(cases.router)
    app.include_router(wallets.router)
    app.include_router(symbols.router)
    app.include_router(market.router)
    app.include_router(evaluation.router)
    app.include_router(dq.router)
    app.include_router(create_ws_router(broadcaster))

    # Gắn giao diện web tĩnh tại `/ui`.
    # Định nghĩa thêm `GET /ui` trả trực tiếp `index.html` để mở `/ui` không dấu gạch
    # chéo cuối vẫn nhận HTTP 200 ngay lập tức (không vướng redirect 307).
    index_file = DASHBOARD_DIR / "index.html"

    @app.get("/ui", include_in_schema=True, tags=["dashboard"])
    def serve_dashboard_root() -> Response:
        if index_file.exists():
            return FileResponse(index_file, media_type="text/html")
        return Response("Dashboard chưa được tạo tại serving/dashboard/index.html", status_code=404)

    if DASHBOARD_DIR.exists():
        app.mount("/ui", StaticFiles(directory=str(DASHBOARD_DIR), html=True), name="ui")

    return app


app = create_app()
