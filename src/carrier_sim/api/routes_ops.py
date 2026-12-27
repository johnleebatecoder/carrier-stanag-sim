"""/ops 多机作业控制台路由：实体、事件、维度表、弹射、固定演示与操作员指令。"""

from __future__ import annotations

from fastapi import APIRouter, Query, Request
from starlette.concurrency import run_in_threadpool
from starlette.responses import JSONResponse

from ..ops import simulate_catapult
from ..web import WebError
from .deps import dashboard, read_json_body
from .sse import ops_sse_stream

router = APIRouter()


@router.get("/api/ops/stream")
async def ops_stream(request: Request):
    """SSE：连接后先发 ops_meta，随后每条成功入库的事件推 ops_event。"""
    return ops_sse_stream(dashboard(request))


@router.get("/api/ops/demos")
async def ops_demos(request: Request):
    app = dashboard(request)
    return {"ok": True, **app.ops_demos()}


@router.get("/api/ops/summary")
async def ops_summary(request: Request):
    return dashboard(request).ops().summary()


@router.get("/api/ops/entities")
async def ops_entities(request: Request):
    app = dashboard(request)
    return {"ok": True, **app.ops_entities()}


def _parse_limit(raw: str, default: int) -> int:
    try:
        return int(raw)
    except ValueError:
        return default


@router.get("/api/ops/events")
async def ops_events(
    request: Request,
    limit: str = "50",
    type_: str | None = Query(None, alias="type"),
    source: str | None = None,
    key_only: str = "0",
):
    store = dashboard(request).ops()
    events = store.events(
        limit=_parse_limit(limit, 50),
        type_=type_,
        source=source,
        key_only=key_only in {"1", "true", "yes"},
    )
    return {"ok": True, "events": events}


@router.get("/api/ops/aircraft")
async def ops_aircraft(request: Request):
    return {"ok": True, "aircraft": dashboard(request).ops().aircraft()}


@router.get("/api/ops/pilots")
async def ops_pilots(request: Request):
    return {"ok": True, "pilots": dashboard(request).ops().pilots()}


@router.get("/api/ops/missions")
async def ops_missions(request: Request):
    return {"ok": True, "missions": dashboard(request).ops().missions()}


@router.get("/api/ops/catapult")
async def ops_catapult(request: Request, limit: str = "20"):
    store = dashboard(request).ops()
    return {"ok": True, "runs": store.catapult_runs(_parse_limit(limit, 20))}


@router.get("/api/ops/pipeline")
async def ops_pipeline(request: Request):
    return {"ok": True, **dashboard(request).ops().pipeline_health()}


@router.post("/api/ops/ingest")
async def ops_ingest(request: Request):
    payload = await read_json_body(request)
    app = dashboard(request)
    event = await run_in_threadpool(app.ingest_ops_event, payload)  # ValueError → 400
    return JSONResponse({"ok": True, "event": event}, status_code=202)


@router.post("/api/ops/command")
async def ops_command(request: Request):
    payload = await read_json_body(request)
    app = dashboard(request)
    result = await run_in_threadpool(
        app.ops_command,
        str(payload.get("aircraft_id") or ""),
        str(payload.get("action") or ""),
        str(payload.get("reason") or "CONTROL"),
    )
    return {"ok": True, **result}


@router.post("/api/ops/fake")
async def ops_fake(request: Request):
    payload = await read_json_body(request)
    app = dashboard(request)
    action = payload.get("action", "start")
    if action == "start":
        status = await run_in_threadpool(
            app.start_fake,
            rate=payload.get("rate", 2.0),
            seed=payload.get("seed", 7),
            demo=payload.get("demo", "recovery_cycle"),
        )
    elif action == "stop":
        status = await run_in_threadpool(app.stop_fake)
    else:
        raise WebError("action must be start|stop")
    return {"ok": True, "fake": status}


@router.post("/api/ops/catapult/simulate")
async def ops_catapult_simulate(request: Request):
    payload = await read_json_body(request)
    result = await run_in_threadpool(
        simulate_catapult,
        str(payload.get("mode", "steam")),
        payload.get("weight_lb", 46000),
        payload.get("wod_kt", 25),
        pressure_psi=payload.get("pressure_psi", 3800),
        energy_mj=payload.get("energy_mj", 80),
        stroke_m=payload.get("stroke_m", 95),
    )
    return {"ok": True, "result": result}
