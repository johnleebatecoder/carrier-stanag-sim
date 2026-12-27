"""FastAPI transport tests for the Vue dashboard and operations console."""

from __future__ import annotations

import asyncio
import json
import time
from collections.abc import Iterator
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from carrier_sim.api import app as app_module
from carrier_sim.api.app import create_app
from carrier_sim.api.sse import flight_sse_stream


@pytest.fixture()
def api() -> Iterator[TestClient]:
    application = create_app(ops_db_path=":memory:", autostart=False)
    with TestClient(application) as client:
        yield client


def _wait_for(predicate, timeout: float = 5.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        value = predicate()
        if value:
            return value
        time.sleep(0.02)
    return predicate()


def _latest_snapshot(client: TestClient) -> dict | None:
    response = client.get("/api/latest")
    if response.status_code != 200:
        return None
    frame = response.json()
    return frame if frame.get("type") == "snapshot" else None


def _data_frame(line: str) -> dict | None:
    return json.loads(line.removeprefix("data: ")) if line.startswith("data: ") else None


def test_flight_meta_run_controls_and_latest(api: TestClient) -> None:
    meta = api.get("/api/meta")
    assert meta.status_code == 200
    assert meta.json()["run"]["status"] == "idle"
    assert {
        "case1_pattern", "nominal_landing", "go_around", "bolter", "catapult_takeoff"
    } <= {item["name"] for item in meta.json()["scenarios"]}
    assert api.get("/api/latest").json() == {"type": "idle"}

    assert api.post("/api/run", json={"scenario": "missing", "time_scale": 20}).status_code == 400
    assert api.post(
        "/api/run", json={"scenario": "case1_pattern", "time_scale": 0}
    ).status_code == 400

    started = api.post(
        "/api/run", json={"scenario": "case1_pattern", "time_scale": 1}
    )
    assert started.status_code == 202
    assert started.json() == {"ok": True}
    snapshot = _wait_for(lambda: _latest_snapshot(api))
    assert snapshot is not None
    assert snapshot["state"]["sim_time"] >= 0

    paused = api.post("/api/control", json={"action": "pause"})
    assert paused.status_code == 200
    assert paused.json()["status"] == "paused"
    paused_at = api.app.state.dashboard.run_info()["sim_time"]
    time.sleep(0.12)
    assert api.app.state.dashboard.run_info()["sim_time"] == pytest.approx(paused_at)

    assert api.post("/api/control", json={"action": "resume"}).json()["status"] == "running"
    stopped = api.post("/api/control", json={"action": "stop"})
    assert stopped.status_code == 200
    assert stopped.json()["status"] == "idle"


def test_replay_contract_and_nonfinite_cutoffs(api: TestClient) -> None:
    response = api.get("/api/replay", params={"scenario": "case1_pattern"})
    assert response.status_code == 200
    replay = response.json()
    assert replay["outcome"] == "ARRESTED"
    assert len(replay["reports"]) > 50
    assert replay["acks"]

    truncated = api.get(
        "/api/replay", params={"scenario": "case1_pattern", "upto": "130"}
    )
    assert truncated.status_code == 200
    assert truncated.json()["outcome"] is None
    assert len(truncated.json()["reports"]) < len(replay["reports"])

    for upto in ("abc", "0", "-1", "nan", "inf", "-inf"):
        response = api.get(
            "/api/replay", params={"scenario": "case1_pattern", "upto": upto}
        )
        assert response.status_code == 400, upto
        assert response.json()["ok"] is False
    assert api.get("/api/replay", params={"scenario": "missing"}).status_code == 400


def test_json_body_errors_and_actual_size_limit(api: TestClient) -> None:
    responses = [
        api.post("/api/run", content=b"not-json"),
        api.post("/api/run", json=[1, 2, 3]),
        api.post("/api/run", content=b"x" * 9000),
        api.post("/api/control", json={"action": "explode"}),
        api.post("/api/control", json={"action": {"invalid": True}}),
    ]
    assert [response.status_code for response in responses] == [400, 400, 413, 400, 400]
    assert all(response.json()["ok"] is False for response in responses)

    invalid_length = api.post(
        "/api/run", content=b"{}", headers={"Content-Length": "invalid"}
    )
    assert invalid_length.status_code == 400
    assert invalid_length.json()["error"] == "invalid content length"

    # The declared length is deliberately wrong; the actual body still must not
    # bypass the 8 KiB guard.
    oversized = api.post(
        "/api/run", content=b"x" * 9000, headers={"Content-Length": "1"}
    )
    assert oversized.status_code == 413
    assert oversized.json()["error"] == "request body too large"


def test_ops_ingest_queries_filters_and_idempotency(api: TestClient) -> None:
    for path in (
        "/api/ops/demos", "/api/ops/summary", "/api/ops/entities",
        "/api/ops/aircraft", "/api/ops/pilots", "/api/ops/missions",
        "/api/ops/catapult", "/api/ops/pipeline",
    ):
        response = api.get(path)
        assert response.status_code == 200, path

    raw = {
        "event_id": "evt-fastapi-waveoff",
        "type": "waveoff",
        "source": "lso",
        "aircraft_id": "FA18-112",
        "mission_id": "M-2041",
        "phase": "FINAL",
        "payload": {"reason": "LINEUP"},
    }
    inserted = api.post("/api/ops/ingest", json=raw)
    assert inserted.status_code == 202
    assert inserted.json()["event"]["severity"] == "warning"
    duplicate = api.post("/api/ops/ingest", json=raw)
    assert duplicate.status_code == 202
    assert duplicate.json()["event"]["duplicate"] is True

    assert api.get("/api/ops/summary").json()["counts"]["total"] == 1
    key_events = api.get("/api/ops/events", params={"key_only": 1}).json()["events"]
    assert [event["event_id"] for event in key_events] == [raw["event_id"]]
    assert api.get("/api/ops/events", params={"type": "CHECK_IN"}).json()["events"] == []
    assert api.post(
        "/api/ops/ingest", json={"type": "WAVEOFF", "aircraft_id": ["bad"]}
    ).status_code == 400


def test_ops_fake_is_read_only_and_catapult_errors_are_400(api: TestClient) -> None:
    demos = api.get("/api/ops/demos").json()["demos"]
    assert len(demos) == 3

    started = api.post(
        "/api/ops/fake",
        json={"action": "start", "rate": 20, "seed": 5, "demo": "waveoff_bolter"},
    )
    assert started.status_code == 200
    assert started.json()["fake"]["running"] is True
    assert started.json()["fake"]["read_only"] is True
    assert _wait_for(lambda: api.get("/api/ops/summary").json()["counts"]["total"] >= 1)

    command = api.post(
        "/api/ops/command", json={"aircraft_id": "FA18-116", "action": "waveoff"}
    )
    assert command.status_code == 400
    assert "read-only" in command.json()["error"]
    stopped = api.post("/api/ops/fake", json={"action": "stop"})
    assert stopped.status_code == 200
    assert stopped.json()["fake"]["running"] is False

    launch = api.post(
        "/api/ops/catapult/simulate",
        json={"mode": "emals", "weight_lb": 46000, "wod_kt": 27, "energy_mj": 80},
    )
    assert launch.status_code == 200
    assert launch.json()["result"]["drive"] == "80 MJ"
    for mode in ("banana", None, 123):
        response = api.post("/api/ops/catapult/simulate", json={"mode": mode})
        assert response.status_code == 400
        assert response.json()["ok"] is False


def test_flight_sse_streams_frames(api: TestClient) -> None:
    assert api.post(
        "/api/run", json={"scenario": "nominal_landing", "time_scale": 100}
    ).status_code == 202
    dashboard = api.app.state.dashboard

    with api.stream("GET", "/events") as response:
        assert response.status_code == 200
        assert response.headers["content-type"].startswith("text/event-stream")
        lines = response.iter_lines()
        hello = _data_frame(next(lines))
        assert hello is not None and hello["type"] == "meta"
        for _ in range(30):
            frame = _data_frame(next(lines))
            if frame and frame["type"] == "snapshot":
                assert "state" in frame
                break
        else:
            pytest.fail("flight SSE did not emit a snapshot")
        lines.close()


def test_sse_generator_close_unregisters(api: TestClient) -> None:
    dashboard = api.app.state.dashboard
    response = flight_sse_stream(dashboard)

    async def close_after_hello() -> None:
        iterator = response.body_iterator
        line = (await anext(iterator)).decode("utf-8")
        hello = _data_frame(line)
        assert hello is not None and hello["type"] == "meta"
        await iterator.aclose()

    asyncio.run(close_after_hello())
    assert not dashboard._clients


def test_ops_sse_meta_event_and_unregister(api: TestClient) -> None:
    dashboard = api.app.state.dashboard
    with api.stream("GET", "/api/ops/stream") as response:
        assert response.status_code == 200
        lines = response.iter_lines()
        hello = _data_frame(next(lines))
        assert hello is not None and hello["type"] == "ops_meta"
        assert hello["summary"]["db"]["path"] == ":memory:"

        assert api.post(
            "/api/ops/ingest", json={"event_id": "evt-sse", "type": "WAVEOFF"}
        ).status_code == 202
        for _ in range(10):
            frame = _data_frame(next(lines))
            if frame and frame["type"] == "ops_event":
                assert frame["event"]["event_id"] == "evt-sse"
                break
        else:
            pytest.fail("ops SSE did not emit the committed event")

    assert not dashboard._ops_clients


def test_vue_spa_assets_missing_build_and_not_found(tmp_path: Path) -> None:
    dist = tmp_path / "dist"
    assets = dist / "assets"
    assets.mkdir(parents=True)
    (dist / "index.html").write_text("<div id=\"app\">Vue test</div>", encoding="utf-8")
    (assets / "app.js").write_text("console.log('ok')", encoding="utf-8")

    application = create_app(
        ops_db_path=":memory:", frontend_dist=dist, autostart=False
    )
    with TestClient(application) as client:
        for path in ("/", "/index.html", "/ops", "/ops/"):
            response = client.get(path)
            assert response.status_code == 200
            assert "Vue test" in response.text
        asset = client.get("/assets/app.js")
        assert asset.status_code == 200
        assert asset.text == "console.log('ok')"
        assert client.get("/favicon.ico").status_code == 204
        missing = client.get("/not-a-route")
        assert missing.status_code == 404
        assert missing.json() == {"ok": False, "error": "not found"}

    missing_app = create_app(
        ops_db_path=":memory:", frontend_dist=tmp_path / "missing", autostart=False
    )
    with TestClient(missing_app) as client:
        response = client.get("/")
        assert response.status_code == 503
        assert "frontend not built" in response.json()["error"]


def test_default_frontend_path_and_environment_override(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    package_dir = tmp_path / "src" / "carrier_sim" / "api"
    default_dist = tmp_path / "frontend" / "dist"
    default_dist.mkdir(parents=True)
    (default_dist / "index.html").write_text("default", encoding="utf-8")
    monkeypatch.setattr(app_module, "_PACKAGE_DIR", package_dir)
    monkeypatch.delenv("CARRIER_SIM_FRONTEND", raising=False)
    assert app_module._resolve_frontend_dist() == default_dist

    override = tmp_path / "override"
    override.mkdir()
    (override / "index.html").write_text("override", encoding="utf-8")
    monkeypatch.setenv("CARRIER_SIM_FRONTEND", str(override))
    assert app_module._resolve_frontend_dist() == override


def test_lifespan_autostart_and_shutdown() -> None:
    application = create_app(ops_db_path=":memory:", autostart=True)
    dashboard = application.state.dashboard
    with TestClient(application):
        assert dashboard.run_info()["status"] in {"running", "done"}
    assert dashboard.is_shutdown()
    assert dashboard.fake_status()["running"] is False
