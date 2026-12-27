"""Command-line interface: ``demo``, ``vsm`` and ``cucs`` subcommands."""

from __future__ import annotations

import argparse
import asyncio
import dataclasses
import sys
from pathlib import Path
from typing import Sequence

from .config import SimConfig
from .cucs import CucsClient, CucsResult
from .demo import run_demo
from .scenario import ScenarioError, load_scenario
from .transport import open_udp_endpoint
from .vsm import VsmService
from .web import WebError, serve as serve_dashboard


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="carrier-sim",
        description=(
            "Minimal carrier landing / STANAG 4586-inspired simulator "
            "(simplified subset, not full conformance)."
        ),
    )
    sub = parser.add_subparsers(dest="command", required=True)

    demo = sub.add_parser("demo", help="run a scenario offline and print a log")
    demo.add_argument("--scenario", required=True, help="scenario name or path")
    demo.add_argument("--time-scale", type=float, default=None)
    demo.add_argument("--duration", type=float, default=None)
    demo.add_argument("--log", type=Path, default=None)

    vsm = sub.add_parser("vsm", help="run the VSM over UDP")
    vsm.add_argument("--host", default="127.0.0.1")
    vsm.add_argument("--port", type=int, default=5000)
    vsm.add_argument("--duration", type=float, default=None)

    cucs = sub.add_parser("cucs", help="drive a running VSM over UDP")
    cucs.add_argument("--host", default="127.0.0.1")
    cucs.add_argument("--port", type=int, default=5000)
    cucs.add_argument("--scenario", default="nominal_landing")
    cucs.add_argument("--timeout", type=float, default=30.0)

    web = sub.add_parser("web", help="serve the real-time browser dashboard")
    web.add_argument("--host", default="127.0.0.1")
    web.add_argument("--port", type=int, default=8080)
    web.add_argument("--scenario", default="case1_pattern")
    web.add_argument("--time-scale", type=float, default=20.0)
    web.add_argument(
        "--ops-db",
        default=None,
        help="SQLite event store for /ops (default: data/ops.db)",
    )

    serve = sub.add_parser(
        "serve", help="serve the Vue + FastAPI dashboard (requires .[api] extras)"
    )
    serve.add_argument("--host", default="127.0.0.1")
    serve.add_argument("--port", type=int, default=8080)
    serve.add_argument("--scenario", default="case1_pattern")
    serve.add_argument("--time-scale", type=float, default=20.0)
    serve.add_argument(
        "--ops-db",
        default=None,
        help="SQLite event store for /ops (default: data/ops.db)",
    )

    return parser


def _cmd_demo(args: argparse.Namespace) -> int:
    try:
        config = SimConfig()
        if args.time_scale is not None:
            config = dataclasses.replace(config, time_scale=args.time_scale)
        scenario = load_scenario(args.scenario)
        if args.duration is not None:
            scenario = dataclasses.replace(scenario, duration_s=args.duration)
    except (ScenarioError, ValueError) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1

    result = run_demo(config, scenario, log_path=args.log, out=print)
    return 2 if result.outcome == "CRASH" else 0


def _cmd_vsm(args: argparse.Namespace) -> int:
    async def go() -> None:
        endpoint = await open_udp_endpoint(args.host, args.port)
        try:
            host, port = endpoint.local_addr
            print(f"vsm listening on {host}:{port}", flush=True)
            service = VsmService()
            await service.run(endpoint, duration_s=args.duration)
        finally:
            await endpoint.close()

    asyncio.run(go())
    return 0


def _cmd_cucs(args: argparse.Namespace) -> int:
    try:
        scenario = load_scenario(args.scenario)
    except (ScenarioError, ValueError) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1

    async def go() -> CucsResult:
        endpoint = await open_udp_endpoint(
            args.host, 0, remote=(args.host, args.port)
        )
        try:
            client = CucsClient(endpoint, SimConfig(), scenario)
            return await client.run(timeout_s=args.timeout)
        finally:
            await endpoint.close()

    result: CucsResult = asyncio.run(go())

    accepted = sum(1 for ack in result.acks if ack.accepted)
    if result.reports:
        final = result.reports[-1]
        print(
            f"final sim_time={final.sim_time:.2f} mode={final.mode.value} "
            f"alt={final.altitude:.1f} deck={final.deck_state.value} "
            f"clr={final.clearance.value}"
        )
    else:
        print("final <no telemetry received>")
    print(
        f"acks={len(result.acks)} accepted={accepted} "
        f"reports={len(result.reports)} timed_out={result.timed_out}"
    )
    return 0 if (result.reports and not result.timed_out) else 1


def _cmd_web(args: argparse.Namespace) -> int:
    try:
        serve_dashboard(
            host=args.host,
            port=args.port,
            scenario=args.scenario,
            time_scale=args.time_scale,
            ops_db_path=args.ops_db,
        )
    except (WebError, ValueError, OSError) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1
    return 0


def _cmd_serve(args: argparse.Namespace) -> int:
    try:
        from .api.serve import serve as serve_api

        serve_api(
            host=args.host,
            port=args.port,
            scenario=args.scenario,
            time_scale=args.time_scale,
            ops_db_path=args.ops_db,
        )
    except (WebError, ValueError, OSError, RuntimeError) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1
    return 0


def main(argv: Sequence[str] | None = None) -> int:
    """Parse ``argv`` and dispatch; return a process exit code."""

    parser = _build_parser()
    args = parser.parse_args(argv)
    if args.command == "demo":
        return _cmd_demo(args)
    if args.command == "vsm":
        return _cmd_vsm(args)
    if args.command == "cucs":
        return _cmd_cucs(args)
    if args.command == "web":
        return _cmd_web(args)
    if args.command == "serve":
        return _cmd_serve(args)
    parser.error("unknown command")  # pragma: no cover - argparse enforces
    return 2  # pragma: no cover


__all__ = ["main"]
