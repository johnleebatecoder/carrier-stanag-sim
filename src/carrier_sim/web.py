"""Local real-time dashboard backend (stdlib HTTP + Server-Sent Events).

The server owns one simulation run at a time, drives a :class:`Bridge` on a
background thread and streams snapshots, events, acks and STANAG-style
protocol frames to browser clients.  It performs no network I/O beyond the
loopback HTTP server and adds no third-party dependencies.

This is a demo/visualisation surface for a simplified research model, not an
operational or certified system.

"""
"""本模块 = 标准库 HTTP + SSE，职责是给 FastAPI 迁移提供行为基线；
迁移后路径与字段必须保持一致"""

from __future__ import annotations

import dataclasses
import json
import logging
import queue
import sys
import threading
import math
import time
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlsplit

from .bridge import Bridge
from .config import SimConfig
from .demo import classify_outcome, run_demo
from .messages import (
    Command,
    CommandAck,
    Event,
    EventType,
    Mode,
    StateReport,
    ack_to_dict,
    event_to_dict,
    state_to_dict,
)
from .ops import OpsStore, simulate_catapult
from .ops_demos import DEMO_SCRIPTS, ScriptedDemoGenerator, demo_list
from .scenario import Scenario, ScenarioError, load_scenario
from .stanag.adapter import StanagAdapter

"_ASSETS/_OPS_ASSETS 就是静态路由表、_MAX_BODY_BYTES 是请求体上限、_SSE_PING_S 是心跳周期"
logger = logging.getLogger(__name__)

_PACKAGE_DIR = Path(__file__).resolve().parent
_WEBUI_DIR = _PACKAGE_DIR / "webui"
_OPSUI_DIR = _PACKAGE_DIR / "opsui"
_SCENARIO_DIR = _PACKAGE_DIR.parents[1] / "scenarios"
_DEFAULT_OPS_DB = _PACKAGE_DIR.parents[1] / "data" / "ops.db"

_ASSETS: dict[str, tuple[str, str]] = {
    "/": ("index.html", "text/html; charset=utf-8"),
    "/index.html": ("index.html", "text/html; charset=utf-8"),
    "/style.css": ("style.css", "text/css; charset=utf-8"),
    "/app.js": ("app.js", "text/javascript; charset=utf-8"),
}

_OPS_ASSETS: dict[str, tuple[str, str]] = {
    "/ops": ("index.html", "text/html; charset=utf-8"),
    "/ops/": ("index.html", "text/html; charset=utf-8"),
    "/ops/index.html": ("index.html", "text/html; charset=utf-8"),
    "/ops/console.css": ("console.css", "text/css; charset=utf-8"),
    "/ops/console.js": ("console.js", "text/javascript; charset=utf-8"),
}

_MAX_BODY_BYTES = 8192
_MIN_TIME_SCALE = 1.0
_MAX_TIME_SCALE = 100.0
_SSE_PING_S = 15.0
_MAX_DONE_EVENTS = 200
_WALL_TICK_S = 0.05


class WebError(ValueError):
    """Invalid dashboard request."""


@dataclasses.dataclass(frozen=True)
class _ScenarioInfo:
    name: str
    description: str
    initial: str
    duration_s: float

    def to_dict(self) -> dict[str, Any]:
        return {
            "name": self.name,
            "description": self.description,
            "initial": self.initial,
            "duration_s": self.duration_s,
        }

"有界队列 256 + 满则丢旧帧的原因（慢客户端保护）"
class _SseClient:
    """One browser connection; bounded queue so a slow tab cannot grow memory."""

    def __init__(self) -> None:
        self.queue: queue.Queue[dict[str, Any] | None] = queue.Queue(maxsize=256)

    def put(self, frame: dict[str, Any] | None) -> None:
        try:
            self.queue.put_nowait(frame)
        except queue.Full:
            try:
                self.queue.get_nowait()
            except queue.Empty:
                pass
            try:
                self.queue.put_nowait(frame)
            except queue.Full:  # pragma: no cover - extreme scheduling
                pass


def discover_scenarios(scenario_dir: Path | None = None) -> dict[str, Scenario]:
    """Load every built-in scenario file, keyed by its declared name."""

    directory = Path(scenario_dir) if scenario_dir is not None else _SCENARIO_DIR
    scenarios: dict[str, Scenario] = {}
    if not directory.is_dir():
        return scenarios
    for path in sorted(directory.glob("*.json")):
        try:
            scenario = load_scenario(str(path))
        except ScenarioError as exc:
            logger.warning("skipping invalid scenario %s: %s", path, exc)
            continue
        scenarios[scenario.name] = scenario
    return scenarios

"说明 _lock/_ops_lock/_fake_lock 三把锁分别保护什么、_thread 是后台仿真线程"
class DashboardApp:
    """Simulation runner + SSE hub shared by all HTTP handlers."""

    def __init__(
        self,
        scenario_name: str = "case1_pattern",
        time_scale: float = 20.0,
        scenario_dir: Path | None = None,
        webui_dir: Path | None = None,
        opsui_dir: Path | None = None,
        ops_db_path: str | Path | None = None,
    ) -> None:
        self.scenarios = discover_scenarios(scenario_dir)
        if not self.scenarios:
            raise WebError("no scenarios found")
        if scenario_name not in self.scenarios:
            raise WebError(f"unknown scenario {scenario_name!r}")
        self._validate_time_scale(time_scale)

        self.webui_dir = Path(webui_dir) if webui_dir is not None else _WEBUI_DIR
        self.opsui_dir = Path(opsui_dir) if opsui_dir is not None else _OPSUI_DIR
        self.ops_db_path = str(ops_db_path) if ops_db_path is not None else str(_DEFAULT_OPS_DB)
        self._lock = threading.RLock()
        self._clients: set[_SseClient] = set()
        self._adapter = StanagAdapter()

        self._ops_store: OpsStore | None = None
        self._ops_lock = threading.Lock()
        self._fake_lock = threading.RLock()
        self._fake: ScriptedDemoGenerator | None = None
        self._ops_clients: set[_SseClient] = set()

        self._scenario_name = scenario_name
        self._time_scale = float(time_scale)
        self._status = "idle"
        self._outcome: str | None = None
        self._latest: dict[str, Any] | None = None
        self._phase: str | None = None
        self._seq = 0

        self._thread: threading.Thread | None = None
        self._stop = threading.Event()
        self._resume = threading.Event()
        self._resume.set()
        self._shutdown = threading.Event()

    # -- public state --------------------------------------------------------
    def scenario_infos(self) -> list[dict[str, Any]]:
        return [
            _ScenarioInfo(s.name, s.description, s.initial, s.duration_s).to_dict()
            for s in sorted(self.scenarios.values(), key=lambda s: s.name)
        ]

    def run_info(self) -> dict[str, Any]:
        with self._lock:
            sim_time = 0.0
            if self._latest is not None:
                sim_time = float(self._latest["state"]["sim_time"])
            return {
                "scenario": self._scenario_name,
                "time_scale": self._time_scale,
                "status": self._status,
                "outcome": self._outcome,
                "sim_time": sim_time,
            }

    def meta_frame(self) -> dict[str, Any]:
        return {
            "type": "meta",
            "run": self.run_info(),
            "scenarios": self.scenario_infos(),
        }

    def latest_frame(self) -> dict[str, Any]:
        with self._lock:
            return self._latest if self._latest is not None else {"type": "idle"}

    # -- operations data ----------------------------------------------------
    def ops(self) -> OpsStore:
        """Lazily open the SQLite event store (keeps old tests file-free)."""
        with self._ops_lock:
            if self._ops_store is None:
                store = OpsStore(self.ops_db_path)
                store.subscribe(self._on_ops_event)
                self._ops_store = store
            return self._ops_store

    def ops_meta_frame(self) -> dict[str, Any]:
        store = self.ops()
        return {
            "type": "ops_meta",
            "summary": store.summary(),
            "pipeline": store.pipeline_health(),
            "fake": self.fake_status(),
        }

    def fake_status(self) -> dict[str, Any]:
        with self._fake_lock:
            fake = self._fake
            return {
                "running": bool(fake and fake.running),
                "rate": round(fake.rate, 2) if fake else 0.0,
                "demo": getattr(fake, "demo", None) if fake else None,
                "read_only": bool(getattr(fake, "read_only", True)) if fake else False,
            }

    def ops_demos(self) -> dict[str, Any]:
        active = getattr(self._fake, "demo", None) if self._fake else None
        return {"demos": demo_list(), "active": active}

    def start_fake(self, rate: float = 2.0, seed: int = 7,
                   demo: str = "recovery_cycle") -> dict[str, Any]:
        if isinstance(rate, bool) or not isinstance(rate, (int, float)):
            raise WebError("rate must be a number")
        if not math.isfinite(float(rate)):
            raise WebError("rate must be finite")
        rate = max(0.1, min(20.0, float(rate)))
        if isinstance(seed, bool):
            raise WebError("seed must be an integer")
        if isinstance(seed, float) and not math.isfinite(seed):
            raise WebError("seed must be an integer")
        try:
            seed_int = int(seed)
        except (TypeError, ValueError, OverflowError) as exc:
            raise WebError("seed must be an integer") from exc
        demo = str(demo or "recovery_cycle")
        if demo not in DEMO_SCRIPTS:
            raise WebError(f"unknown demo {demo!r}")
        with self._fake_lock:
            self.stop_fake()
            # Fixed scripted demos: no random event selection. The old random
            # FakeEventGenerator remains in ops.py for legacy tests only.
            fake = ScriptedDemoGenerator(self.ops(), demo=demo, rate=rate)
            self._fake = fake
            fake.start()
            return self.fake_status()

    def stop_fake(self) -> dict[str, Any]:
        with self._fake_lock:
            fake = self._fake
            if fake is not None:
                fake.stop()
                self._fake = None
            return self.fake_status()

    def ingest_ops_event(self, raw: dict[str, Any]) -> dict[str, Any]:
        return self.ops().ingest(raw)

    def ops_entities(self) -> dict[str, Any]:
        fake = self._fake
        if fake is not None and fake.running:
            director = fake.director()
            return {
                "running": True,
                "ops_mode": "auto" if director.auto_ops else "manual",
                "demo": getattr(fake, "demo", None),
                "read_only": bool(getattr(director, "supports_commands", True)) is False,
                "entities": fake.snapshot_entities(),
            }
        store = self.ops()
        latest = store.latest_aircraft_states()
        entities: list[dict[str, Any]] = []
        for ac in store.aircraft():
            state = dict(latest.get(ac["aircraft_id"], {}))
            entities.append({
                "aircraft_id": ac["aircraft_id"],
                "callsign": state.get("callsign") or "—",
                "type": ac.get("type"),
                "squadron": ac.get("squadron"),
                "mission_id": ac.get("next_mission") or "—",
                "mission_type": state.get("mission_type"),
                "phase": state.get("phase") or "DECK",
                "action": state.get("action") or "",
                "status": ac.get("status"),
                "retries": 0,
                "due_in": 0.0,
                "state": state,
            })
        return {"running": False, "ops_mode": "auto", "entities": entities}

    def ops_command(
        self, aircraft_id: str, action: str, reason: str = "CONTROL"
    ) -> dict[str, Any]:
        if action not in {"auto", "manual"} and (
            not isinstance(aircraft_id, str) or not aircraft_id
        ):
            raise WebError("aircraft_id is required")
        fake = self._fake
        if fake is None or not fake.running:
            raise WebError("fake feed is not running")
        director = fake.director()
        if not getattr(director, "supports_commands", True):
            raise WebError("scripted demo is read-only; restart a demo to change scenario")
        if action in {"auto", "manual"}:
            enabled = director.set_auto_ops(action == "auto")
            return {"ops_mode": "auto" if enabled else "manual"}
        if action == "waveoff":
            event = director.force_waveoff(aircraft_id, reason)
        elif action == "clear":
            event = director.force_clearance(aircraft_id)
        elif action == "to_deck":
            event = director.force_to_deck(aircraft_id, reason)
        elif action == "to_hangar":
            event = director.force_to_hangar(aircraft_id, reason)
        elif action == "launch":
            if not director.force_launch(aircraft_id):
                raise WebError("aircraft is not ready on deck")
            return {"queued": True, "aircraft_id": aircraft_id}
        else:
            raise WebError(
                "action must be auto|manual|waveoff|clear|to_deck|to_hangar|launch"
            )
        if event is None:
            raise WebError("aircraft is not in a valid phase for this command")
        return {"event": self.ops().ingest(event)}

    def _on_ops_event(self, event: dict[str, Any]) -> None:
        frame = {"type": "ops_event", "event": event}
        with self._lock:
            clients = list(self._ops_clients)
        for client in clients:
            client.put(frame)

    def add_ops_client(self) -> _SseClient:
        client = _SseClient()
        with self._lock:
            self._ops_clients.add(client)
        return client

    def remove_ops_client(self, client: _SseClient) -> None:
        with self._lock:
            self._ops_clients.discard(client)

    def replay(self, scenario_name: str, upto: float | None = None) -> dict[str, Any]:
        """Deterministically replay a scenario and return its full history.

        Used by the ``?static=1`` dashboard mode (offline capture / screenshots)
        and handy for debugging a run without a live connection.
        """

        if scenario_name not in self.scenarios:
            raise WebError(f"unknown scenario {scenario_name!r}")
        if upto is not None and (
            isinstance(upto, bool) or not isinstance(upto, (int, float)) or upto <= 0
        ):
            raise WebError("upto must be a positive number of simulated seconds")

        scenario = self.scenarios[scenario_name]
        result = run_demo(
            dataclasses.replace(SimConfig(), time_scale=1.0), scenario
        )
        selected = [
            report
            for report in result.reports
            if upto is None or report.sim_time <= float(upto)
        ]
        if not selected:
            raise WebError("upto is before the simulation starts")

        reports = [
            {
                "state": self._state_payload(report),
                "events": [event_to_dict(event) for event in report.events],
            }
            for report in selected
        ]
        truncated = selected[-1].sim_time < result.final_state.sim_time - 1e-9
        acks = result.acks
        if upto is not None:
            cutoff = selected[-1].sim_time
            acks = [
                ack
                for ack in acks
                if 1 <= ack.sequence <= len(scenario.steps)
                and scenario.steps[ack.sequence - 1].at <= cutoff
            ]
        return {
            "type": "replay",
            "scenario": _ScenarioInfo(
                scenario.name,
                scenario.description,
                scenario.initial,
                scenario.duration_s,
            ).to_dict(),
            "scenarios": self.scenario_infos(),
            "outcome": None if truncated else result.outcome,
            "reports": reports,
            "acks": [{"ack": ack_to_dict(ack)} for ack in acks],
        }

    def is_shutdown(self) -> bool:
        return self._shutdown.is_set()

    # -- lifecycle -----------------------------------------------------------
    def start(self, scenario_name: str | None = None, time_scale: float | None = None) -> None:
        name = scenario_name if scenario_name is not None else self._scenario_name
        scale = time_scale if time_scale is not None else self._time_scale
        if name not in self.scenarios:
            raise WebError(f"unknown scenario {name!r}")
        self._validate_time_scale(scale)

        self._stop_current()
        scenario = self.scenarios[name]
        config = dataclasses.replace(SimConfig(), time_scale=float(scale))

        self._stop = threading.Event()
        self._resume = threading.Event()
        self._resume.set()
        with self._lock:
            self._scenario_name = name
            self._time_scale = float(scale)
            self._status = "running"
            self._outcome = None
            self._latest = None
            self._phase = None
            self._seq = 0
        self._broadcast(self.meta_frame())

        self._thread = threading.Thread(
            target=self._run_loop,
            args=(scenario, config, self._stop, self._resume),
            name=f"carrier-sim-{name}",
            daemon=True,
        )
        self._thread.start()

    def pause(self) -> None:
        with self._lock:
            if self._status != "running":
                return
            self._resume.clear()
            self._status = "paused"
        self._broadcast(self.meta_frame())

    def resume(self) -> None:
        with self._lock:
            if self._status != "paused":
                return
            self._status = "running"
        self._resume.set()
        self._broadcast(self.meta_frame())

    def stop(self) -> None:
        self._stop.set()
        self._resume.set()
        thread = self._thread
        if thread is not None and thread is not threading.current_thread():
            thread.join(timeout=3.0)
        with self._lock:
            if self._status in ("running", "paused"):
                self._status = "idle"
        self._broadcast(self.meta_frame())

    def restart(self) -> None:
        self.start(self._scenario_name, self._time_scale)

    def shutdown(self) -> None:
        self._shutdown.set()
        self.stop()
        self.stop_fake()
        with self._lock:
            clients = list(self._clients)
            ops_clients = list(self._ops_clients)
        for client in clients + ops_clients:
            client.put(None)
        with self._ops_lock:
            if self._ops_store is not None:
                self._ops_store.close()
                self._ops_store = None

    def _stop_current(self) -> None:
        self.stop()

    def _validate_time_scale(self, value: float) -> None:
        if (
            isinstance(value, bool)
            or not isinstance(value, (int, float))
            or not (_MIN_TIME_SCALE <= float(value) <= _MAX_TIME_SCALE)
        ):
            raise WebError(
                f"time_scale must be a number in [{_MIN_TIME_SCALE}, {_MAX_TIME_SCALE}]"
            )

    # -- SSE clients ---------------------------------------------------------
    def add_client(self) -> _SseClient:
        client = _SseClient()
        with self._lock:
            self._clients.add(client)
        return client

    def remove_client(self, client: _SseClient) -> None:
        with self._lock:
            self._clients.discard(client)

    def _broadcast(self, frame: dict[str, Any]) -> None:
        with self._lock:
            clients = list(self._clients)
        for client in clients:
            client.put(frame)

    # -- run loop ------------------------------------------------------------
    def _next_seq(self) -> int:
        with self._lock:
            self._seq += 1
            return self._seq

    def _run_loop(
        self,
        scenario: Scenario,
        config: SimConfig,
        stop: threading.Event,
        resume: threading.Event,
    ) -> None:
        try:
            bridge = Bridge(config)
            state = bridge.reset(scenario.initial)
            events: list[Event] = list(state.events)
            for event in state.events:
                self._emit_event(event)
            self._emit_snapshot(state)
            step_index = self._dispatch_due(0, bridge, scenario, state.sim_time)

            tick = min(_WALL_TICK_S, config.telemetry_interval / config.time_scale)
            next_telemetry = state.sim_time + config.telemetry_interval

            while (
                not stop.is_set()
                and state.sim_time < scenario.duration_s
                and state.mode is not Mode.CRASH
            ):
                if not resume.is_set():
                    # Paused: do not advance, just park until resumed or stopped.
                    resume.wait(timeout=0.1)
                    continue
                # Pace the run to wall-clock time.  Event.wait() returns
                # immediately while the event is set, so it cannot double as
                # the tick sleep.
                if stop.wait(timeout=tick):
                    break
                state = bridge.advance(tick)
                events.extend(state.events)
                for event in state.events:
                    self._emit_event(event)
                if state.mode is not Mode.CRASH:
                    step_index = self._dispatch_due(
                        step_index, bridge, scenario, state.sim_time
                    )
                if state.sim_time >= next_telemetry:
                    self._emit_snapshot(state)
                    while next_telemetry <= state.sim_time:
                        next_telemetry += config.telemetry_interval

            if stop.is_set():
                with self._lock:
                    self._status = "idle"
                    self._outcome = None
                self._broadcast(self.meta_frame())
                return

            tail = bridge.flush()
            if tail.events:
                events.extend(tail.events)
                for event in tail.events:
                    self._emit_event(event)
            state = dataclasses.replace(tail, events=())

            outcome = classify_outcome(events)
            self._emit_snapshot(state)
            with self._lock:
                self._status = "done"
                self._outcome = outcome
            self._broadcast(
                {
                    "type": "done",
                    "outcome": outcome,
                    "state": self._state_payload(state),
                    "events": [
                        event_to_dict(event)
                        for event in events[-_MAX_DONE_EVENTS:]
                    ],
                }
            )
            self._broadcast(self.meta_frame())
        except Exception as exc:  # pragma: no cover - defensive boundary
            logger.exception("dashboard run failed")
            with self._lock:
                self._status = "error"
                self._outcome = "ERROR"
            self._broadcast(
                {"type": "done", "outcome": "ERROR", "error": str(exc)}
            )
            self._broadcast(self.meta_frame())

    def _dispatch_due(
        self,
        step_index: int,
        bridge: Bridge,
        scenario: Scenario,
        sim_time: float,
    ) -> int:
        while step_index < len(scenario.steps):
            step = scenario.steps[step_index]
            if step.at > sim_time:
                break
            command = Command(
                type=step.command,
                params=dict(step.params),
                sequence=step_index + 1,
                issued_at=time.time(),
            )
            ack = bridge.handle_command(command)
            self._emit_ack(ack, command, sim_time)
            step_index += 1
        return step_index

    # -- frames --------------------------------------------------------------
    def _state_payload(self, state: StateReport) -> dict[str, Any]:
        payload = state_to_dict(dataclasses.replace(state, events=()))
        return payload

    def _emit_snapshot(self, state: StateReport) -> None:
        frame = {
            "type": "snapshot",
            "seq": self._next_seq(),
            "state": self._state_payload(state),
            "phase": self._phase,
        }
        with self._lock:
            self._latest = frame
        self._broadcast(frame)

        try:
            message = self._adapter.make_state(
                dataclasses.replace(state, events=()),
                sequence=frame["seq"],
                timestamp=time.time(),
            )
        except Exception:  # pragma: no cover - adapter is validated elsewhere
            return
        self._broadcast(
            {
                "type": "protocol",
                "direction": "vsm->cucs",
                "message_id": message.header.message_id,
                "sequence": message.header.sequence,
                "payload": dict(message.payload),
            }
        )

    def _emit_event(self, event: Event) -> None:
        frame: dict[str, Any] = {
            "type": "event",
            "seq": self._next_seq(),
            "event": event_to_dict(event),
        }
        if event.type is EventType.PATTERN_PHASE:
            self._phase = event.detail
            frame["phase"] = self._phase
        self._broadcast(frame)

    def _emit_ack(
        self, ack: CommandAck, command: Command, sim_time: float
    ) -> None:
        seq = self._next_seq()
        self._broadcast(
            {
                "type": "ack",
                "seq": seq,
                "sim_time": sim_time,
                "ack": ack_to_dict(ack),
            }
        )
        try:
            command_message = self._adapter.make_command(
                command,
                sequence=command.sequence,
                timestamp=time.time(),
            )
            ack_message = self._adapter.make_ack(
                ack, sequence=seq, timestamp=time.time()
            )
        except Exception:  # pragma: no cover - validated adapter
            return
        self._broadcast(
            {
                "type": "protocol",
                "direction": "cucs->vsm",
                "message_id": command_message.header.message_id,
                "sequence": command_message.header.sequence,
                "payload": dict(command_message.payload),
            }
        )
        self._broadcast(
            {
                "type": "protocol",
                "direction": "vsm->cucs",
                "message_id": ack_message.header.message_id,
                "sequence": ack_message.header.sequence,
                "payload": dict(ack_message.payload),
            }
        )


class _DashboardHandler(BaseHTTPRequestHandler):
    """HTTP + SSE handler; subclasses carry an ``app`` attribute."""

    app: DashboardApp
    protocol_version = "HTTP/1.1"

    def log_message(self, fmt: str, *args: Any) -> None:  # noqa: A003
        logger.debug("dashboard http: " + fmt, *args)

    # -- helpers -------------------------------------------------------------
    def _send_bytes(self, status: int, body: bytes, content_type: str) -> None:
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)

    def _send_json(self, status: int, payload: dict[str, Any]) -> None:
        body = json.dumps(payload, separators=(",", ":"), ensure_ascii=False)
        self._send_bytes(status, body.encode("utf-8"), "application/json; charset=utf-8")

    def _read_json(self) -> dict[str, Any] | None:
        try:
            length = int(self.headers.get("Content-Length", "0") or 0)
        except ValueError:
            self._send_json(400, {"ok": False, "error": "invalid content length"})
            return None
        if length < 0:
            self._send_json(400, {"ok": False, "error": "invalid content length"})
            return None
        if length > _MAX_BODY_BYTES:
            self._send_json(413, {"ok": False, "error": "request body too large"})
            return None
        raw = self.rfile.read(length) if length else b"{}"
        try:
            payload = json.loads(raw.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError):
            self._send_json(400, {"ok": False, "error": "invalid JSON body"})
            return None
        if not isinstance(payload, dict):
            self._send_json(400, {"ok": False, "error": "body must be a JSON object"})
            return None
        return payload

# ---------------------------------------------------------------------------
# 路由总表（FastAPI 迁移基线：路径与响应字段必须逐一对应，不得改动）
#
#   GET  /                       -> index.html            （webui 仪表盘）
#   GET  /style.css /app.js      -> 静态资源
#   GET  /events                 -> SSE：snapshot/event/ack/protocol/meta 帧
#   GET  /ops, /ops/console.css  -> opsui 控制台
#   GET  /api/ops/stream         -> SSE：先 ops_meta，之后每条 ops_event
#   GET  /api/ops/demos          -> {ok, demos, active}
#   GET  /api/ops/summary        -> {db, counts, recovery, rule_pack}
#   GET  /api/ops/entities       -> {ok, running, ops_mode, entities[]}
#   GET  /api/ops/events         -> {ok, events[]}   (limit/type/source/key_only)
#   GET  /api/ops/aircraft|pilots|missions|catapult|pipeline
#   GET  /api/meta               -> {type:"meta", run, scenarios}
#   GET  /api/latest             -> 最新快照帧
#   GET  /api/replay             -> 完整航迹历史（?scenario=&upto=）
#
#   POST /api/run  /api/control  -> 202 / 200
#   POST /api/ops/ingest         -> 202 {ok, event}
#   POST /api/ops/command        -> 200 {ok, event|queued|ops_mode}
#   POST /api/ops/fake           -> 200 {ok, fake}
#   POST /api/ops/catapult/simulate -> 200 {ok, result}
# ---------------------------------------------------------------------------

    # -- routes --------------------------------------------------------------
    def do_GET(self) -> None:  # noqa: N802
        path = urlsplit(self.path).path
        if path == "/events":
            self._serve_sse()
            return
        if path in _ASSETS:
            self._serve_asset(path)
            return
        if path in _OPS_ASSETS:
            self._serve_ops_asset(path)
            return
        if path == "/api/ops/stream":
            self._serve_ops_sse()
            return
        if path == "/api/ops/demos":
            self._send_json(200, {"ok": True, **self.app.ops_demos()})
            return
        if path == "/api/ops/summary":
            self._send_json(200, self.app.ops().summary())
            return
        if path == "/api/ops/entities":
            self._send_json(200, {"ok": True, **self.app.ops_entities()})
            return
        if path == "/api/ops/events":
            query = parse_qs(urlsplit(self.path).query)
            try:
                limit = int((query.get("limit") or ["50"])[0])
            except ValueError:
                limit = 50
            events = self.app.ops().events(
                limit=limit,
                type_=(query.get("type") or [None])[0],
                source=(query.get("source") or [None])[0],
                key_only=(query.get("key_only") or ["0"])[0] in {"1", "true", "yes"},
            )
            self._send_json(200, {"ok": True, "events": events})
            return
        if path == "/api/ops/aircraft":
            self._send_json(200, {"ok": True, "aircraft": self.app.ops().aircraft()})
            return
        if path == "/api/ops/pilots":
            self._send_json(200, {"ok": True, "pilots": self.app.ops().pilots()})
            return
        if path == "/api/ops/missions":
            self._send_json(200, {"ok": True, "missions": self.app.ops().missions()})
            return
        if path == "/api/ops/catapult":
            query = parse_qs(urlsplit(self.path).query)
            try:
                limit = int((query.get("limit") or ["20"])[0])
            except ValueError:
                limit = 20
            self._send_json(
                200, {"ok": True, "runs": self.app.ops().catapult_runs(limit)}
            )
            return
        if path == "/api/ops/pipeline":
            self._send_json(200, {"ok": True, **self.app.ops().pipeline_health()})
            return
        if path == "/api/meta":
            self._send_json(200, self.app.meta_frame())
            return
        if path == "/api/latest":
            self._send_json(200, self.app.latest_frame())
            return
        if path == "/api/replay":
            query = parse_qs(urlsplit(self.path).query)
            name = (query.get("scenario") or [self.app.run_info()["scenario"]])[0]
            raw_upto = (query.get("upto") or [None])[0]
            upto: float | None = None
            if raw_upto is not None:
                try:
                    upto = float(raw_upto)
                except ValueError:
                    self._send_json(400, {"ok": False, "error": "upto must be a number"})
                    return
            try:
                self._send_json(200, self.app.replay(name, upto))
            except WebError as exc:
                self._send_json(400, {"ok": False, "error": str(exc)})
            return
        if path == "/favicon.ico":
            self.send_response(HTTPStatus.NO_CONTENT)
            self.send_header("Content-Length", "0")
            self.end_headers()
            return
        self._send_json(404, {"ok": False, "error": "not found"})

    def do_POST(self) -> None:  # noqa: N802
        path = urlsplit(self.path).path
        allowed = {
            "/api/run",
            "/api/control",
            "/api/ops/ingest",
            "/api/ops/fake",
            "/api/ops/catapult/simulate",
            "/api/ops/command",
        }
        if path not in allowed:
            self._send_json(404, {"ok": False, "error": "not found"})
            return
        payload = self._read_json()
        if payload is None:
            return

        if path == "/api/ops/ingest":
            try:
                event = self.app.ingest_ops_event(payload)
            except ValueError as exc:
                self._send_json(400, {"ok": False, "error": str(exc)})
                return
            self._send_json(HTTPStatus.ACCEPTED, {"ok": True, "event": event})
            return

        if path == "/api/ops/command":
            try:
                result = self.app.ops_command(
                    str(payload.get("aircraft_id") or ""),
                    str(payload.get("action") or ""),
                    str(payload.get("reason") or "CONTROL"),
                )
            except (WebError, ValueError) as exc:
                self._send_json(400, {"ok": False, "error": str(exc)})
                return
            self._send_json(200, {"ok": True, **result})
            return

        if path == "/api/ops/fake":
            action = payload.get("action", "start")
            try:
                if action == "start":
                    status = self.app.start_fake(
                        rate=payload.get("rate", 2.0),
                        seed=payload.get("seed", 7),
                        demo=payload.get("demo", "recovery_cycle"),
                    )
                elif action == "stop":
                    status = self.app.stop_fake()
                else:
                    raise WebError("action must be start|stop")
            except (WebError, TypeError, ValueError) as exc:
                self._send_json(400, {"ok": False, "error": str(exc)})
                return
            self._send_json(200, {"ok": True, "fake": status})
            return

        if path == "/api/ops/catapult/simulate":
            try:
                result = simulate_catapult(
                    str(payload.get("mode", "steam")),
                    payload.get("weight_lb", 46000),
                    payload.get("wod_kt", 25),
                    pressure_psi=payload.get("pressure_psi", 3800),
                    energy_mj=payload.get("energy_mj", 80),
                    stroke_m=payload.get("stroke_m", 95),
                )
            except (TypeError, ValueError) as exc:
                self._send_json(400, {"ok": False, "error": str(exc)})
                return
            self._send_json(200, {"ok": True, "result": result})
            return

        if path == "/api/run":
            name = payload.get("scenario")
            scale = payload.get("time_scale", self.app.run_info()["time_scale"])
            if not isinstance(name, str):
                self._send_json(400, {"ok": False, "error": "scenario must be a string"})
                return
            try:
                self.app.start(name, scale)  # type: ignore[arg-type]
            except WebError as exc:
                self._send_json(400, {"ok": False, "error": str(exc)})
                return
            self._send_json(HTTPStatus.ACCEPTED, {"ok": True})
            return

        action = payload.get("action")
        try:
            if action == "pause":
                self.app.pause()
            elif action == "resume":
                self.app.resume()
            elif action == "stop":
                self.app.stop()
            elif action == "restart":
                self.app.restart()
            else:
                raise WebError("action must be pause|resume|stop|restart")
        except WebError as exc:
            self._send_json(400, {"ok": False, "error": str(exc)})
            return
        self._send_json(200, {"ok": True, "status": self.app.run_info()["status"]})

    # -- assets / SSE --------------------------------------------------------
    def _serve_asset(self, path: str) -> None:
        filename, content_type = _ASSETS[path]
        target = (self.app.webui_dir / filename).resolve()
        try:
            target.relative_to(self.app.webui_dir.resolve())
        except ValueError:  # pragma: no cover - fixed asset table
            self._send_json(404, {"ok": False, "error": "not found"})
            return
        try:
            body = target.read_bytes()
        except OSError:
            self._send_json(404, {"ok": False, "error": "asset missing"})
            return
        self._send_bytes(200, body, content_type)

    def _serve_ops_asset(self, path: str) -> None:
        filename, content_type = _OPS_ASSETS[path]
        target = (self.app.opsui_dir / filename).resolve()
        try:
            target.relative_to(self.app.opsui_dir.resolve())
        except ValueError:  # pragma: no cover - fixed asset table
            self._send_json(404, {"ok": False, "error": "not found"})
            return
        try:
            body = target.read_bytes()
        except OSError:
            self._send_json(404, {"ok": False, "error": "asset missing"})
            return
        self._send_bytes(200, body, content_type)

    def _serve_ops_sse(self) -> None:
        client = self.app.add_ops_client()
        try:
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream; charset=utf-8")
            self.send_header("Cache-Control", "no-cache")
            self.send_header("Connection", "keep-alive")
            self.send_header("X-Accel-Buffering", "no")
            self.end_headers()
            self._write_sse(self.app.ops_meta_frame())
            while not self.app.is_shutdown():
                try:
                    frame = client.queue.get(timeout=_SSE_PING_S)
                except queue.Empty:
                    self.wfile.write(b": ping\n\n")
                    self.wfile.flush()
                    continue
                if frame is None:
                    break
                self._write_sse(frame)
        except (BrokenPipeError, ConnectionResetError, TimeoutError, OSError):
            pass
        finally:
            self.app.remove_ops_client(client)
            self.close_connection = True

    def _serve_sse(self) -> None:
        client = self.app.add_client()
        try:
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream; charset=utf-8")
            self.send_header("Cache-Control", "no-cache")
            self.send_header("Connection", "keep-alive")
            self.send_header("X-Accel-Buffering", "no")
            self.end_headers()
            self._write_sse(self.app.meta_frame())
            while not self.app.is_shutdown():
                try:
                    frame = client.queue.get(timeout=_SSE_PING_S)
                except queue.Empty:
                    self.wfile.write(b": ping\n\n")
                    self.wfile.flush()
                    continue
                if frame is None:
                    break
                self._write_sse(frame)
        except (BrokenPipeError, ConnectionResetError, TimeoutError, OSError):
            pass
        finally:
            self.app.remove_client(client)
            self.close_connection = True

    def _write_sse(self, frame: dict[str, Any]) -> None:
        data = json.dumps(frame, separators=(",", ":"), ensure_ascii=False)
        self.wfile.write(("data: " + data + "\n\n").encode("utf-8"))
        self.wfile.flush()


class DashboardHTTPServer(ThreadingHTTPServer):
    """Threaded server that tolerates clients dropping SSE/keep-alive sockets."""

    daemon_threads = True
    allow_reuse_address = True

    def handle_error(self, request: Any, client_address: Any) -> None:
        exc = sys.exc_info()[1]
        if isinstance(exc, (ConnectionError, TimeoutError)):
            logger.debug("client disconnected: %s", exc)
            return
        super().handle_error(request, client_address)


def create_server(
    host: str = "127.0.0.1",
    port: int = 8080,
    scenario: str = "case1_pattern",
    time_scale: float = 20.0,
    scenario_dir: Path | None = None,
    webui_dir: Path | None = None,
    opsui_dir: Path | None = None,
    ops_db_path: str | Path | None = None,
) -> tuple[DashboardHTTPServer, DashboardApp]:
    """Create (but do not serve) the dashboard HTTP server."""

    app = DashboardApp(
        scenario_name=scenario,
        time_scale=time_scale,
        scenario_dir=scenario_dir,
        webui_dir=webui_dir,
        opsui_dir=opsui_dir,
        ops_db_path=ops_db_path,
    )
    handler = type("DashboardHandler", (_DashboardHandler,), {"app": app})
    httpd = DashboardHTTPServer((host, port), handler)
    return httpd, app

"ThreadingHTTPServer + 每连接一线程"
def serve(
    host: str = "127.0.0.1",
    port: int = 8080,
    scenario: str = "case1_pattern",
    time_scale: float = 20.0,
    ops_db_path: str | Path | None = None,
) -> None:
    """Serve the dashboard until interrupted; starts ``scenario`` immediately."""

    httpd, app = create_server(host, port, scenario, time_scale, ops_db_path=ops_db_path)
    host, port = httpd.server_address[:2]
    print(f"dashboard: http://{host}:{port}", flush=True)
    try:
        app.start()
        httpd.serve_forever(poll_interval=0.2)
    except KeyboardInterrupt:
        print("dashboard: stopping", flush=True)
    finally:
        app.shutdown()
        httpd.server_close()


__all__ = [
    "DashboardApp",
    "WebError",
    "create_server",
    "discover_scenarios",
    "serve",
]
