"""FastAPI 应用工厂：装配 DashboardApp、路由、异常映射与 Vue 静态托管。"""

from __future__ import annotations

import os
from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import FastAPI
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles
from starlette.responses import JSONResponse, Response

from ..web import DashboardApp, WebError
from . import routes_flight, routes_ops
from .deps import HttpError

_PACKAGE_DIR = Path(__file__).resolve().parent  # src/carrier_sim/api


def _resolve_frontend_dist() -> Path | None:
    """定位 frontend/dist；环境变量 CARRIER_SIM_FRONTEND 可覆盖。"""
    override = os.environ.get("CARRIER_SIM_FRONTEND")
    candidates = [Path(override)] if override else []
    # api/ -> carrier_sim/ -> src/ -> project root
    candidates.append(_PACKAGE_DIR.parents[2] / "frontend" / "dist")
    for candidate in candidates:
        if (candidate / "index.html").is_file():
            return candidate
    return None


def create_app(
    *,
    scenario: str = "case1_pattern",
    time_scale: float = 20.0,
    scenario_dir: Path | None = None,
    ops_db_path: str | Path | None = None,
    frontend_dist: Path | None = None,
    autostart: bool = True,
) -> FastAPI:
    """创建 FastAPI 应用；``autostart=False`` 供测试使用（不自动起仿真线程）。"""

    dash = DashboardApp(
        scenario_name=scenario,
        time_scale=time_scale,
        scenario_dir=scenario_dir,
        ops_db_path=ops_db_path,
    )
    dist = Path(frontend_dist) if frontend_dist is not None else _resolve_frontend_dist()
    if dist is not None and not (dist / "index.html").is_file():
        dist = None

    @asynccontextmanager
    async def lifespan(_: FastAPI):
        if autostart:
            dash.start()
        try:
            yield
        finally:
            dash.shutdown()

    app = FastAPI(title="carrier-stanag-sim API", lifespan=lifespan)
    app.state.dashboard = dash
    app.state.frontend_dist = dist

    @app.exception_handler(HttpError)
    async def _http_error(_request, exc: HttpError):
        return JSONResponse({"ok": False, "error": str(exc)}, status_code=exc.status)

    @app.exception_handler(WebError)
    async def _web_error(_request, exc: WebError):
        return JSONResponse({"ok": False, "error": str(exc)}, status_code=400)

    @app.exception_handler(ValueError)
    async def _value_error(_request, exc: ValueError):
        return JSONResponse({"ok": False, "error": str(exc)}, status_code=400)

    @app.exception_handler(TypeError)
    async def _type_error(_request, exc: TypeError):
        return JSONResponse({"ok": False, "error": str(exc)}, status_code=400)

    app.include_router(routes_flight.router)
    app.include_router(routes_ops.router)

    @app.get("/favicon.ico", include_in_schema=False)
    async def favicon():
        return Response(status_code=204)

    if dist is not None and (dist / "assets").is_dir():
        app.mount("/assets", StaticFiles(directory=dist / "assets"), name="assets")

    @app.get("/", include_in_schema=False)
    @app.get("/index.html", include_in_schema=False)
    @app.get("/ops", include_in_schema=False)
    @app.get("/ops/", include_in_schema=False)
    async def spa():
        if dist is None:
            raise HttpError(
                503,
                "frontend not built: run `npm install && npm run build` in "
                "frontend/, or use `carrier-sim web` for the legacy UI",
            )
        return FileResponse(dist / "index.html")

    @app.api_route(
        "/{path:path}",
        methods=["GET", "POST", "PUT", "DELETE", "PATCH"],
        include_in_schema=False,
    )
    async def not_found(path: str):
        raise HttpError(404, "not found")

    return app
