"""把 DashboardApp 的线程队列桥接成 ASGI Server-Sent Events 流。

每条 SSE 连接占用线程池中的一个线程，以 ``queue.get(timeout=...)`` 的方式等待
帧或心跳超时；连接断开或应用关闭时必然注销客户端，避免泄漏。
"""

from __future__ import annotations

import asyncio
import json
import queue
from collections.abc import AsyncIterator, Callable
from typing import Any

from starlette.background import BackgroundTask
from starlette.responses import StreamingResponse

from ..web import DashboardApp

_SSE_PING_S = 15.0  # 与 carrier_sim.web 的心跳周期一致
_PING = object()


def _encode(frame: dict[str, Any]) -> bytes:
    data = json.dumps(frame, separators=(",", ":"), ensure_ascii=False)
    return ("data: " + data + "\n\n").encode("utf-8")


def _next_frame(client: Any, timeout: float) -> Any:
    try:
        return client.queue.get(timeout=timeout)
    except queue.Empty:
        return _PING


def sse_stream(
    app: DashboardApp,
    add_client: Callable[[Any], Any],
    remove_client: Callable[[Any], None],
    hello: Callable[[], dict[str, Any]],
) -> StreamingResponse:
    """把一条客户端队列包装成 ``text/event-stream`` 响应。"""

    client = add_client()

    async def gen() -> AsyncIterator[bytes]:
        try:
            yield _encode(hello())
            loop = asyncio.get_running_loop()
            while not app.is_shutdown():
                frame = await loop.run_in_executor(None, _next_frame, client, _SSE_PING_S)
                if frame is _PING:
                    yield b": ping\n\n"
                    continue
                if frame is None:  # shutdown 哨兵
                    break
                yield _encode(frame)
        finally:
            remove_client(client)

    return StreamingResponse(
        gen(),
        media_type="text/event-stream",
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
        # Also unregister when streaming ends without finalizing the async
        # generator (e.g. a client disconnect observed by the ASGI server).
        background=BackgroundTask(remove_client, client),
    )


def flight_sse_stream(app: DashboardApp) -> StreamingResponse:
    """``GET /events``：meta/snapshot/event/ack/protocol/done 帧。"""
    return sse_stream(app, app.add_client, app.remove_client, app.meta_frame)


def ops_sse_stream(app: DashboardApp) -> StreamingResponse:
    """``GET /api/ops/stream``：ops_meta 帧 + 每条入库事件。"""
    return sse_stream(app, app.add_ops_client, app.remove_ops_client, app.ops_meta_frame)
