"""FastAPI 路由共享的依赖与请求体工具。"""

from __future__ import annotations

import json
from typing import Any

from fastapi import Request

from ..web import DashboardApp

_MAX_BODY_BYTES = 8192  # 与 carrier_sim.web 保持一致


class HttpError(Exception):
    """携带 HTTP 状态码的请求错误（由全局异常处理器转成 JSON 响应）。"""

    def __init__(self, status: int, message: str) -> None:
        super().__init__(message)
        self.status = status


def dashboard(request: Request) -> DashboardApp:
    """取出应用级共享的 DashboardApp 实例。"""
    return request.app.state.dashboard


async def read_json_body(request: Request) -> dict[str, Any]:
    """读取 JSON 对象请求体，保持旧服务的 8 KiB 上限与错误文案。"""
    raw_length = request.headers.get("Content-Length", "0") or "0"
    try:
        length = int(raw_length)
    except ValueError:
        raise HttpError(400, "invalid content length") from None
    if length < 0:
        raise HttpError(400, "invalid content length")
    if length > _MAX_BODY_BYTES:
        raise HttpError(413, "request body too large")
    raw = await request.body()
    # Content-Length can be absent (chunked requests) or incorrect. Enforce the
    # limit on the bytes actually received as well as on the declared length.
    if len(raw) > _MAX_BODY_BYTES:
        raise HttpError(413, "request body too large")
    try:
        payload = json.loads(raw.decode("utf-8")) if raw else {}
    except (UnicodeDecodeError, json.JSONDecodeError):
        raise HttpError(400, "invalid JSON body") from None
    if not isinstance(payload, dict):
        raise HttpError(400, "body must be a JSON object")
    return payload
