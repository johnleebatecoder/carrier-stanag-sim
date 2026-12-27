"""用 uvicorn 运行 FastAPI 仪表盘（``carrier-sim serve`` 的实现）。"""

from __future__ import annotations

from pathlib import Path


def serve(
    host: str = "127.0.0.1",
    port: int = 8080,
    scenario: str = "case1_pattern",
    time_scale: float = 20.0,
    ops_db_path: str | Path | None = None,
) -> None:
    """启动 FastAPI 服务直到中断；与旧 web 服务一样立即开始默认场景。"""
    try:
        import uvicorn
    except ImportError as exc:  # pragma: no cover - 环境提示
        raise RuntimeError(
            "FastAPI 服务需要额外依赖：pip install -e \".[api]\""
        ) from exc

    from .app import create_app

    application = create_app(
        scenario=scenario, time_scale=time_scale, ops_db_path=ops_db_path
    )
    print(f"dashboard (fastapi): http://{host}:{port}", flush=True)
    uvicorn.run(application, host=host, port=port, log_level="info")
