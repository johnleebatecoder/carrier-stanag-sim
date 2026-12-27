"""FastAPI 服务层（现代化 Web API）。

本包是 ``carrier_sim.web`` 标准库实现的上层适配：路由路径、响应字段与错误语义
与旧服务完全一致（见 ``docs/CONTRACT_WEB.md``），区别仅在于底层框架由
``ThreadingHTTPServer`` 换成 FastAPI/uvicorn，前端由原生静态页换成
``frontend/`` 下的 Vue 3 构建产物。

业务逻辑仍然复用 ``web.DashboardApp``（仿真线程、SSE 广播、OpsStore、固定演示），
本包只做 HTTP/ASGI 适配，不重复实现状态机。
"""

from .app import create_app

__all__ = ["create_app"]
