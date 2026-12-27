"""飞行仪表盘路由：/events SSE、运行控制、meta/latest/replay。"""

from __future__ import annotations

from fastapi import APIRouter, Request
from starlette.concurrency import run_in_threadpool
from starlette.responses import JSONResponse

from ..web import WebError
from .deps import HttpError, dashboard, read_json_body
from .sse import flight_sse_stream

router = APIRouter()


@router.get("/events")
async def events(request: Request):
    """SSE：连接后先发 meta 帧，随后推 snapshot/event/ack/protocol/done。"""
    return flight_sse_stream(dashboard(request))


@router.get("/api/meta")
async def meta(request: Request):
    return dashboard(request).meta_frame()


@router.get("/api/latest")
async def latest(request: Request):
    return dashboard(request).latest_frame()


@router.get("/api/replay")
async def replay(
    request: Request,
    scenario: str | None = None,
    upto: str | None = None,
):
    """离线确定性回放（?scenario=&upto=），upto 非数字时返回 400。"""
    app = dashboard(request)
    name = scenario if scenario is not None else app.run_info()["scenario"]
    upto_f: float | None = None
    if upto is not None:
        try:
            upto_f = float(upto)
        except ValueError:
            raise HttpError(400, "upto must be a number") from None
    # Offline replay runs the complete scenario synchronously. Keep that CPU
    # work off the ASGI event loop so SSE and control requests stay responsive.
    return await run_in_threadpool(app.replay, name, upto_f)  # WebError → 400


@router.post("/api/run")
async def run(request: Request):
    payload = await read_json_body(request)
    app = dashboard(request)
    name = payload.get("scenario")
    scale = payload.get("time_scale", app.run_info()["time_scale"])
    if not isinstance(name, str):
        raise WebError("scenario must be a string")
    # start() may join the previous runner thread; do not block the event loop.
    await run_in_threadpool(app.start, name, scale)
    return JSONResponse({"ok": True}, status_code=202)


@router.post("/api/control")
async def control(request: Request):
    payload = await read_json_body(request)
    app = dashboard(request)
    action = payload.get("action")
    actions = {
        "pause": app.pause,
        "resume": app.resume,
        "stop": app.stop,
        "restart": app.restart,
    }
    operation = actions.get(action) if isinstance(action, str) else None
    if operation is None:
        raise WebError("action must be pause|resume|stop|restart")
    await run_in_threadpool(operation)
    return {"ok": True, "status": app.run_info()["status"]}
