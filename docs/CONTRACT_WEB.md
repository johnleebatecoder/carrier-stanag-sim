# Web dashboard contract — Apple design language + zero-dependency SSE

> **Current implementation note**: the default `carrier-sim serve` transport is
> FastAPI + Uvicorn and the default UI is Vue 3 + Vite under `frontend/`.
> The REST paths, status codes and SSE frames below remain the compatibility
> contract. The vanilla frontend design sections below describe the retained
> legacy `carrier-sim web` UI, not the new Vue layout. FastAPI-specific tests
> live in `tests/test_api_fastapi.py`; legacy transport tests remain in
> `tests/test_web.py`.

Add a local, real-time dashboard for the carrier simulation. **Zero runtime
dependencies**: Python stdlib HTTP server + Server-Sent Events; vanilla
HTML/CSS/JS; no CDN, no build step, works offline. This is a demo surface for
the verified simulation, not an operational system.

Read first: `docs/CONTRACT.md`, `docs/CONTRACT_CASE1.md`, `messages.py`,
`config.py`, `demo.py`, `cli.py`, `scenario.py`.

## Files

- `src/carrier_sim/web.py` — HTTP server, runner thread, SSE hub
- `src/carrier_sim/webui/index.html`
- `src/carrier_sim/webui/style.css`
- `src/carrier_sim/webui/app.js`
- `tests/test_web.py`
- `cli.py` — add `web` subcommand
- `Makefile` — add `web` target

Do not touch flight/protocol code in this phase.

## Server

### CLI

```
carrier-sim web [--host 127.0.0.1] [--port 8080] [--scenario case1_pattern]
                [--time-scale 20] [--ops-db <path>]
```

Loopback by default. Print `dashboard: http://host:port` and serve until
Ctrl-C.

### HTTP API (JSON unless noted)

- `GET /` → index.html (text/html; utf-8)
- `GET /style.css`, `/app.js` → static assets from `webui/`
- `GET /api/meta` →
  `{"scenarios":[{"name","description","initial","duration_s"}...],
    "run":{"scenario","time_scale","status":"idle|running|paused|done",
    "outcome":null|"ARRESTED"|..., "sim_time":0.0}}`
- `POST /api/run` body `{"scenario":"<built-in name>","time_scale":20}` →
  `202 {"ok":true}`; unknown scenario / bad speed → `400 {"ok":false,"error":...}`.
  Starts a new run, stopping any current run first.
- `POST /api/control` body `{"action":"pause"|"resume"|"stop"|"restart"}` →
  `200 {"ok":true,"status":...}`. `restart` restarts the current scenario.
- `GET /api/latest` → the most recent SSE snapshot object, or
  `{"type":"idle"}` if nothing has run.
- `GET /events` → `text/event-stream`. Each event is one line:
  `data: <json>\n\n`. Keep-alive comment (`: ping\n\n`) every 15 s.

Security: bind loopback by default; cap POST bodies at 8 KiB; only built-in
scenario names from the project `scenarios/` directory are accepted; only the
three fixed assets are served (no path traversal, no arbitrary files).

### SSE message types (all objects have `type`)

```json
{"type":"meta","run":{"scenario":"case1_pattern","time_scale":20.0,
 "status":"running","outcome":null,"sim_time":0.0},
 "scenarios":[...]}
{"type":"snapshot","seq":12,"state":{...state_to_dict...},"phase":null}
{"type":"event","seq":12,"event":{...event_to_dict...}}
{"type":"ack","seq":12,"ack":{...ack_to_dict...}}
{"type":"protocol","direction":"cucs->vsm|vsm->cucs","message_id":200,
 "sequence":7,"payload":{...}}
{"type":"done","outcome":"ARRESTED","state":{...},"events":[...]}
{"type":"idle"}
```

- `state_to_dict` is from `messages.py`; strip `events` from the snapshot state
  and send them as separate `event` messages (same seq).
- `phase` is the most recent `PATTERN_PHASE` detail, else `null`.
- `protocol` frames are for display only: wrap commands/acks/state in a
  `StanagMessage` via `StanagAdapter` and emit header fields + payload.
- Send a `meta` frame on connect and whenever status changes.

### Runner thread

- One `Bridge` per run; `Bridge.reset(scenario.initial)`.
- Wall tick 0.05 s; `advance(tick)` (Bridge applies `config.time_scale`).
- Dispatch scenario steps when `sim_time >= step.at` (log ACK, emit `protocol`
  and `ack` frames).
- Emit snapshot + event frames at the config telemetry cadence (2 Hz sim time);
  keep the latest snapshot for `/api/latest`.
- On `sim_time >= scenario.duration_s` or CRASH: stop, emit `done` with the
  outcome (same classification as `demo.py`), set status `done`.
- Pause/resume via an `threading.Event`; stop via a flag; a new run stops the
  old thread and joins it (bounded wait). No busy loops while paused.
- All shared state guarded by a `threading.Lock`; SSE clients each get a
  bounded `queue.Queue` (drop oldest on overflow).

## Frontend design — Apple, not a template dashboard

Use the Apple design system vocabulary (see the loaded design reference):

Tokens (light page, black immersive stage):
```css
--page:#f5f5f7; --card:#ffffff; --ink:#1d1d1f;
--ink-2:rgba(0,0,0,.8); --ink-3:rgba(0,0,0,.48);
--blue:#0071e3; --link:#0066cc; --link-dark:#2997ff;
--black:#000; --dark-card:#1d1d1f; --dark-surface:#272729;
--hairline:rgba(0,0,0,.10); --radius:8px; --radius-lg:12px;
```
- Type: `system-ui, -apple-system, 'Segoe UI', Roboto, 'Helvetica Neue', Arial,
  sans-serif`; mono `ui-monospace, 'SF Mono', 'Cascadia Mono', Consolas,
  monospace`. Display 40–56px/600/lh 1.07–1.1/negative tracking; body 17px/400;
  captions 14/12px. No serif, no weight 800+.
- Layout rhythm: sticky **Liquid Glass** top bar (48px, translucent dark +
  `backdrop-filter: saturate(180%) blur(20px)`, 1px inset specular highlight);
  then a full-width **black stage** with the top-down recovery view and
  overlaid glass HUD chips; then a `--page` section with white content cards.
- Liquid Glass is allowed ONLY on navigation/controls/HUD chips (functional
  layer). Content cards, charts and tables are solid surfaces. Provide
  `@supports not (backdrop-filter: blur(1px))` and
  `prefers-reduced-transparency` fallbacks (solid `#1d1d1f` with border).
- Apple accent `--blue` only for interactive elements/focus rings. Status
  colors are separate and always paired with icon + text label.
- Cards: no borders, 8–12px radius, depth via surface layering; the single
  soft shadow `rgba(0,0,0,.22) 3px 5px 30px` only for floating elements.
- No gradients/textures as page backgrounds; no more than one accent hue in
  the UI chrome.

### Content (responsive: 1440 / 1024 / 834 / 640)

1. **Top bar**: wordmark "Carrier Recovery" (17/600), scenario segmented
   control (pill, glass), Run / Pause / Resume, speed segmented 1×/5×/20×.
2. **Black stage** (canvas, ~460px min-height):
   - Top-down carrier-local view: angled deck rectangle with touchdown zone
     and 3 arresting wires, centreline, BRC 090 label, 1 NM range rings.
   - Full path trail from run start; aircraft marker with heading; phase label
     (INITIAL/BREAK/DOWNWIND/FINAL_TURN/GROOVE).
   - HUD glass chips: altitude, airspeed, sink rate, clearance/deck state.
3. **Stat tiles**: four solid cards — ALT, AIRSPEED, SINK, CLEARANCE — big
   proportional figures, small captions, status icon+label.
4. **Glideslope section**: side-profile chart (distance-to-touchdown vs
   altitude in ft) with the 3.5° reference line and the live aircraft dot.
   One y-axis. Hairline solid grid. Endpoint direct label. Hover crosshair +
   tooltip; a `<details>` table view twin with the sampled values.
5. **Sink-rate chart**: time series of touchdown-relevant sink rate with the
   4.5 m/s limit as a labelled reference line (not a second axis). Table twin.
6. **Event timeline**: newest first; LSO calls and waveoffs visually distinct;
   time + type + detail; no color-only meaning.
7. **Protocol stream**: monospace, capped at 200 lines, direction tag
   (CUCS→VSM / VSM→CUCS), message id, sequence, compact JSON payload.
8. Footer note: "Simplified research demo — not operational or certified."

### Charts (dataviz rules — mandatory)

- Use the validated categorical palette, one fixed slot per series; never
  dual-axis; solid hairline grid; thin 2px lines; ≥8px markers; legend for
  ≥2 series, direct-label selectively.
- Light cards use the light palette; the black stage uses the dark steps
  validated against pure black (`#000`). **Run the palette validator** from
  the dataviz skill (`node scripts/validate_palette.js`) for the exact hex set
  and both surfaces before shipping; fix any FAIL.
- Every chart has a table-view twin; hover/focus shows the same values;
  `prefers-reduced-motion` disables non-essential animation.
- Status colors (`good #0ca30c`, `warning #fab219`, `serious #ec835a`,
  `critical #d03b3b`) only for state, with icon+label.

### Accessibility

- Focus ring `2px solid #0071e3`; semantic landmarks and labels; `aria-live`
  on status/events; canvas has a text summary equivalent; controls ≥44px tall.

## Tests (tests/test_web.py)

- Start `ThreadingHTTPServer` on port 0 in a thread; use `http.client`:
  - `/` serves HTML containing the wordmark; assets served with correct types
  - `/api/meta` lists the built-in scenarios including `case1_pattern`
  - `/api/run` starts; `/api/latest` returns a snapshot with sim_time > 0
  - invalid scenario → 400; oversized body → 413/400
  - pause stops sim_time growth (bounded tolerance), resume continues
  - SSE `/events` yields a `meta` frame then a `snapshot` frame within ~3 s
  - stop joins the runner; no thread leak
- Do not launch a real browser in pytest. Visual verification is a separate
  agent step (Edge headless screenshot, optional).

## Verification

```powershell
& '...\.venv\Scripts\python.exe' -m pytest -q
& '...\.venv\Scripts\python.exe' -m carrier_sim web --port 8080 --scenario case1_pattern
# open http://127.0.0.1:8080, confirm live pattern + LSO calls
node <dataviz>/scripts/validate_palette.js "<hex set>" --surface "#ffffff" --mode light
node <dataviz>/scripts/validate_palette.js "<hex set>" --surface "#000000" --mode dark
```

## Phase 2 addendum — `/ops` fixed-demo event console (current contract)

This extends the same server; the phase 1 flight-dashboard contract above is
unchanged. The following is the behavior to preserve during FastAPI/Vue migration.

- **Files**: `src/carrier_sim/ops.py`, `src/carrier_sim/ops_demos.py`,
  `src/carrier_sim/opsui/{index.html,console.css,console.js}`, `tests/test_ops.py`;
  `web.py` routes; `cli.py --ops-db`.
- **Store**: SQLite `events`, `catapult_runs`, `dim_aircraft`, `dim_pilots`,
  `dim_missions`, `rule_packs`; lazy open so old tests stay file-free.
  `ingest()` normalizes → enriches → applies rule pack v3.1 → idempotent insert
  by `event_id` → notifies subscribers only when a new row was committed.
  Non-scalar list/dict identifier fields are rejected with `ValueError` → HTTP 400.
- **Endpoints**:
  - `GET /ops` + `/ops/console.css` + `/ops/console.js` (fixed allowlist assets)
  - `GET /api/ops/summary|aircraft|pilots|missions|catapult|pipeline|demos`
  - `GET /api/ops/events?limit=&type=&source=&key_only=` — `key_only=1` returns
    key actionable types plus `CAS_BRIEF` with `danger_close=true`.
  - `GET /api/ops/entities`:
    - running demo: `{"running":true,"ops_mode":"auto","demo":..., "read_only":true,"entities":[...]}`
    - stopped: `{"running":false,"ops_mode":"auto","entities":[...]}` (current
      implementation omits `demo` and `read_only`; UI tolerates this)
  - `GET /api/ops/stream` — SSE (`data: <json>\n\n`): `ops_meta` on connect,
    `{"type":"ops_event","event":...}` per committed insert; duplicate
    idempotent ingest must not rebroadcast.
  - `POST /api/ops/ingest` — raw JSON object event, `202 {"ok":true,"event":...}`;
    non-object JSON or invalid fields → 400.
  - `POST /api/ops/fake` — `{"action":"start"|"stop","rate":2,"demo":"recovery_cycle"}`.
    `rate` is finite numeric and clamped to 0.1–20; unknown `demo` → 400;
    legacy `seed` is accepted/validated for compatibility but not used by scripts.
    Response (200): `{"ok":true,"fake":{"running":...,"rate":...,"demo":...,"read_only":...}}`.
  - `GET /api/ops/demos` — `{"demos":[{id,name,description,reference}...],"active":...}`.
  - `POST /api/ops/catapult/simulate` — steam/EMALS demo model; `mode` must be
    `steam` or `emals` (case-insensitive), otherwise 400. Numeric inputs clamp to
    documented bounds. Response (200): `{"ok":true,"result":{...simulation result...}}`.
  - `POST /api/ops/command` — defined actions:
    `auto|manual|to_deck|to_hangar|launch|clear|waveoff`. Aircraft-specific actions
    require a non-empty string `aircraft_id`. **Current Web behavior**: running
    `ScriptedDemoDirector` is read-only → 400; when stopped/no feed running → 400.
- **Error envelope**: client errors return HTTP 400 with
  `{"ok":false,"error":"..."}` (oversized POST may return 413/400 per existing
  tests). No stack traces in responses. POST bodies capped at 8 KiB.
- **Rules**: waveoff/bolter/deck-foul/maintenance escalate to `warning`; arrest
  grade from sink rate; CAS friendlies <300 m ⇒ `danger_close`; launch events
  add decision/end speed/peak G/rule flags and a `catapult_runs` row.
- **Flow**: `/ops` uses `ScriptedDemoGenerator` + `ScriptedDemoDirector`, **not**
  random events and not a mutable Web `SortieDirector`. The three scripts are
  `recovery_cycle`, `waveoff_bolter`, `deck_emergency`. Scripts replay fixed
  transitions in deterministic order and loop until stopped. `SortieDirector`
  and legacy `FakeEventGenerator` remain in `ops.py` for model tests only.
- **UI rule**: multi-entity station with left entity roster, centre CVN-73 + 3D
  aircraft wireframes/HUD/no-grid scope, right full aircraft data and key events,
  bottom queues/catapult/readiness/pipeline panels. SSE and event frames never
  steal `selectedId`. Fixed demos are read-only: operator command buttons remain
  disabled while `running && read_only`, regardless of Observe/Control toggle.
  Polling must preserve `fake.demo`/`read_only` when absent from an entities
  response, and must not overwrite newer SSE-derived phase/action/state. Stats
  polling (`statsTimer`, 2.5 s) is separate from key-event debounce
  (`statsDebounce`, 800 ms). On SSE reconnect, pull key history and merge by
  `event_id` without duplicates.
- **Tests**: seed/idempotency/rules/catapult bounds and invalid-mode 400, sortie
  model coherence, fixed demo order/determinism/read-only 400, full telemetry
  state, legacy model generator tests, duplicate-frame regression, entity
  snapshots and command 400 semantics, REST contracts, ops SSE, `/ops` assets.
  Current full suite: 396 tests. No browser in pytest.
- **Security**: loopback bind by default, 8 KiB POST cap and fixed-asset table;
  SQLite path is server-configured (`--ops-db`), never taken from a request.
