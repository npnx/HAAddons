from contextlib import asynccontextmanager
import json
import os
import sqlite3
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import requests
from fastapi import FastAPI, HTTPException
from fastapi.responses import HTMLResponse
from pydantic import BaseModel, Field

SUPERVISOR_TOKEN = os.environ.get("SUPERVISOR_TOKEN", "").strip()
HA_URL = os.environ.get("HA_URL", "http://supervisor/core/api").rstrip("/")
HA_TOKEN = SUPERVISOR_TOKEN or os.environ.get("HA_TOKEN", "").strip()

CONVERSATION_AGENT = (
    os.environ.get("CONVERSATION_AGENT") or "conversation.home_assistant"
).strip()

DEFAULT_ENTITIES: dict[str, str] = {
    "live_hr": os.environ.get("HR_ENTITY") or "sensor.pixel_watch_heart_rate",
    "resting_hr": "",
    "weight": "",
    "body_fat": "",
    "workout_toggle": (
        os.environ.get("WORKOUT_TOGGLE_ENTITY") or "input_boolean.workout_active"
    ),
}
if DEFAULT_ENTITIES["live_hr"] == "null":
    DEFAULT_ENTITIES["live_hr"] = "sensor.pixel_watch_heart_rate"
if DEFAULT_ENTITIES["workout_toggle"] == "null":
    DEFAULT_ENTITIES["workout_toggle"] = "input_boolean.workout_active"

DATA_DIR = Path("/data") if Path("/data").exists() else Path("./data")
DATA_DIR.mkdir(parents=True, exist_ok=True)
DB_PATH = DATA_DIR / "health_assistant.db"


def get_conn() -> sqlite3.Connection:
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    return conn


def init_db() -> None:
    with get_conn() as conn:
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS workouts (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                title TEXT NOT NULL,
                notes TEXT DEFAULT '',
                hr_start INTEGER,
                hr_peak INTEGER,
                hr_avg INTEGER,
                extra_telemetry TEXT DEFAULT '{}',
                created_at TEXT NOT NULL
            )
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS entity_settings (
                metric_key TEXT PRIMARY KEY,
                label TEXT NOT NULL,
                entity_id TEXT NOT NULL,
                unit_hint TEXT DEFAULT ''
            )
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS metric_history (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                metric_key TEXT NOT NULL,
                entity_id TEXT NOT NULL,
                value REAL NOT NULL,
                unit TEXT DEFAULT '',
                recorded_at TEXT NOT NULL
            )
            """
        )
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_metric_history_key_time "
            "ON metric_history (metric_key, recorded_at)"
        )

        defaults = [
            ("live_hr", "Live Heart Rate", DEFAULT_ENTITIES["live_hr"], "bpm"),
            ("resting_hr", "Resting Heart Rate", DEFAULT_ENTITIES["resting_hr"], "bpm"),
            ("weight", "Body Weight", DEFAULT_ENTITIES["weight"], "kg"),
            ("body_fat", "Body Fat", DEFAULT_ENTITIES["body_fat"], "%"),
            ("workout_toggle", "Workout Mode Toggle", DEFAULT_ENTITIES["workout_toggle"], ""),
        ]
        for metric_key, label, entity_id, unit_hint in defaults:
            conn.execute(
                """
                INSERT OR IGNORE INTO entity_settings (metric_key, label, entity_id, unit_hint)
                VALUES (?, ?, ?, ?)
                """,
                (metric_key, label, (entity_id or "").strip(), unit_hint),
            )
        conn.commit()


@asynccontextmanager
async def lifespan(_: FastAPI):
    init_db()
    yield


app = FastAPI(title="Health Assistant", lifespan=lifespan)


def ha_headers() -> dict[str, str]:
    headers = {"Content-Type": "application/json"}
    if HA_TOKEN:
        headers["Authorization"] = f"Bearer {HA_TOKEN}"
    return headers


def get_ha_state(entity_id: str) -> dict[str, Any]:
    if not HA_TOKEN:
        raise HTTPException(
            status_code=500,
            detail="Missing SUPERVISOR_TOKEN or HA_TOKEN for Home Assistant API.",
        )
    url = f"{HA_URL}/states/{entity_id}"
    try:
        resp = requests.get(url, headers=ha_headers(), timeout=10)
        resp.raise_for_status()
        return resp.json()
    except requests.RequestException as exc:
        raise HTTPException(
            status_code=502,
            detail=f"Failed to read {entity_id} from Home Assistant: {exc}",
        ) from exc


def parse_float_or_none(state_val: Any) -> float | None:
    if state_val is None:
        return None
    s = str(state_val).strip().lower()
    if s in ("", "unknown", "unavailable", "none", "null"):
        return None
    try:
        return float(s)
    except ValueError:
        return None


def parse_int_or_none(state_val: Any) -> int | None:
    val = parse_float_or_none(state_val)
    return int(round(val)) if val is not None else None


def get_configured_entities() -> list[dict[str, Any]]:
    with get_conn() as conn:
        rows = conn.execute(
            "SELECT metric_key, label, entity_id, unit_hint FROM entity_settings ORDER BY rowid"
        ).fetchall()
    return [dict(r) for r in rows]


def record_metric_point(
    metric_key: str,
    entity_id: str,
    value: float,
    unit: str,
    allow_duplicate_consecutive: bool = False,
) -> None:
    now_iso = datetime.now(timezone.utc).isoformat()
    with get_conn() as conn:
        if not allow_duplicate_consecutive:
            last = conn.execute(
                "SELECT value, recorded_at FROM metric_history "
                "WHERE metric_key = ? ORDER BY id DESC LIMIT 1",
                (metric_key,),
            ).fetchone()
            if last is not None and float(last["value"]) == float(value):
                try:
                    prev_dt = datetime.fromisoformat(last["recorded_at"])
                    now_dt = datetime.fromisoformat(now_iso)
                    if (now_dt - prev_dt).total_seconds() < 300:
                        return
                except ValueError:
                    pass

        conn.execute(
            """
            INSERT INTO metric_history (metric_key, entity_id, value, unit, recorded_at)
            VALUES (?, ?, ?, ?, ?)
            """,
            (metric_key, entity_id, value, unit, now_iso),
        )
        conn.commit()


class EntityConfigUpdate(BaseModel):
    entities: dict[str, str] = Field(default_factory=dict)


class ManualMetricPoint(BaseModel):
    metric_key: str = Field(..., min_length=1, max_length=40)
    value: float
    unit: str = Field(default="", max_length=20)


class WorkoutCreate(BaseModel):
    title: str = Field(..., min_length=1, max_length=120)
    notes: str = Field(default="", max_length=2000)
    hr_start: int | None = None
    hr_peak: int | None = None
    hr_avg: int | None = None
    extra_entities: list[str] = Field(default_factory=list)


class CoachRequest(BaseModel):
    prompt: str = Field(..., min_length=1, max_length=2000)
    conversation_id: str | None = None
    include_recent_workouts: int = Field(default=5, ge=0, le=20)


@app.get("/api/health")
def health_check() -> dict[str, Any]:
    return {
        "status": "ok",
        "ha_url": HA_URL,
        "has_token": bool(HA_TOKEN),
        "conversation_agent": CONVERSATION_AGENT,
        "db_path": str(DB_PATH),
    }


@app.get("/api/entities")
def list_entities() -> list[dict[str, Any]]:
    return get_configured_entities()


@app.put("/api/entities")
def update_entities(payload: EntityConfigUpdate) -> list[dict[str, Any]]:
    with get_conn() as conn:
        for metric_key, raw_entity in payload.entities.items():
            clean_key = metric_key.strip()
            clean_ent = (raw_entity or "").strip()
            existing = conn.execute(
                "SELECT metric_key FROM entity_settings WHERE metric_key = ?",
                (clean_key,),
            ).fetchone()
            if existing:
                conn.execute(
                    "UPDATE entity_settings SET entity_id = ? WHERE metric_key = ?",
                    (clean_ent, clean_key),
                )
            elif clean_key:
                label = clean_key.replace("_", " ").title()
                conn.execute(
                    "INSERT INTO entity_settings (metric_key, label, entity_id, unit_hint) "
                    "VALUES (?, ?, ?, '')",
                    (clean_key, label, clean_ent),
                )
        conn.commit()
    return get_configured_entities()


@app.get("/api/telemetry")
def telemetry(record: bool = True) -> dict[str, Any]:
    configured = get_configured_entities()
    metrics_out: dict[str, Any] = {}
    errors: list[str] = []

    for cfg in configured:
        key = cfg["metric_key"]
        ent = cfg["entity_id"]
        if not ent:
            metrics_out[key] = {
                "label": cfg["label"],
                "entity_id": "",
                "state": None,
                "numeric": None,
                "unit": cfg["unit_hint"],
            }
            continue

        try:
            st = get_ha_state(ent)
            raw_state = st.get("state")
            unit = st.get("attributes", {}).get("unit_of_measurement") or cfg["unit_hint"]
            num_val = parse_float_or_none(raw_state)

            if key == "workout_toggle":
                metrics_out[key] = {
                    "label": cfg["label"],
                    "entity_id": ent,
                    "state": raw_state,
                    "active": raw_state == "on",
                    "numeric": None,
                    "unit": "",
                }
            else:
                metrics_out[key] = {
                    "label": cfg["label"],
                    "entity_id": ent,
                    "state": raw_state,
                    "numeric": num_val,
                    "unit": unit,
                }
                if record and num_val is not None:
                    record_metric_point(key, ent, num_val, str(unit))
        except HTTPException as exc:
            errors.append(exc.detail)
            metrics_out[key] = {
                "label": cfg["label"],
                "entity_id": ent,
                "state": "error",
                "numeric": None,
                "unit": cfg["unit_hint"],
            }

    live_hr_info = metrics_out.get("live_hr", {})
    toggle_info = metrics_out.get("workout_toggle", {})

    return {
        "hr_entity": live_hr_info.get("entity_id", ""),
        "hr_state": live_hr_info.get("state"),
        "hr_bpm": parse_int_or_none(live_hr_info.get("state")),
        "workout_toggle_entity": toggle_info.get("entity_id", ""),
        "workout_active": bool(toggle_info.get("active", False)),
        "metrics": metrics_out,
        "errors": errors,
    }


@app.get("/api/history/{metric_key}")
def metric_history(metric_key: str, limit: int = 60) -> list[dict[str, Any]]:
    safe_limit = max(1, min(limit, 500))
    with get_conn() as conn:
        rows = conn.execute(
            """
            SELECT id, metric_key, entity_id, value, unit, recorded_at
            FROM metric_history
            WHERE metric_key = ?
            ORDER BY id DESC
            LIMIT ?
            """,
            (metric_key, safe_limit),
        ).fetchall()
    return [dict(r) for r in reversed(rows)]


@app.post("/api/history/manual")
def add_manual_metric(point: ManualMetricPoint) -> dict[str, Any]:
    cfg_map = {c["metric_key"]: c for c in get_configured_entities()}
    ent = cfg_map.get(point.metric_key, {}).get("entity_id") or "manual"
    unit = point.unit or cfg_map.get(point.metric_key, {}).get("unit_hint", "")
    record_metric_point(
        point.metric_key,
        ent,
        float(point.value),
        unit,
        allow_duplicate_consecutive=True,
    )
    return {"status": "recorded", "metric_key": point.metric_key, "value": point.value}


@app.get("/api/workouts")
def list_workouts() -> list[dict[str, Any]]:
    with get_conn() as conn:
        rows = conn.execute(
            "SELECT * FROM workouts ORDER BY id DESC LIMIT 50"
        ).fetchall()
    items: list[dict[str, Any]] = []
    for r in rows:
        item = dict(r)
        try:
            item["extra_telemetry"] = json.loads(item.get("extra_telemetry") or "{}")
        except json.JSONDecodeError:
            item["extra_telemetry"] = {}
        items.append(item)
    return items


@app.post("/api/workouts")
def create_workout(payload: WorkoutCreate) -> dict[str, Any]:
    live_bpm = None
    if payload.hr_start is None:
        cfg_map = {c["metric_key"]: c for c in get_configured_entities()}
        hr_ent = cfg_map.get("live_hr", {}).get("entity_id") or ""
        if hr_ent:
            try:
                hr_data = get_ha_state(hr_ent)
                live_bpm = parse_int_or_none(hr_data.get("state"))
            except HTTPException:
                live_bpm = None

    extra_snapshot: dict[str, Any] = {}
    for ent in payload.extra_entities:
        ent = ent.strip()
        if not ent:
            continue
        try:
            st = get_ha_state(ent)
            extra_snapshot[ent] = {
                "state": st.get("state"),
                "unit": st.get("attributes", {}).get("unit_of_measurement"),
            }
        except HTTPException as exc:
            extra_snapshot[ent] = {"error": exc.detail}

    hr_start = payload.hr_start if payload.hr_start is not None else live_bpm
    now_iso = datetime.now(timezone.utc).isoformat()

    with get_conn() as conn:
        cur = conn.execute(
            """
            INSERT INTO workouts
                (title, notes, hr_start, hr_peak, hr_avg, extra_telemetry, created_at)
            VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            (
                payload.title.strip(),
                payload.notes.strip(),
                hr_start,
                payload.hr_peak,
                payload.hr_avg,
                json.dumps(extra_snapshot),
                now_iso,
            ),
        )
        conn.commit()
        workout_id = cur.lastrowid

    return {
        "id": workout_id,
        "title": payload.title.strip(),
        "hr_start": hr_start,
        "created_at": now_iso,
    }


@app.post("/api/coach")
def ask_coach(req: CoachRequest) -> dict[str, Any]:
    if not HA_TOKEN:
        raise HTTPException(
            status_code=500,
            detail="Missing SUPERVISOR_TOKEN or HA_TOKEN for Conversation API.",
        )

    recent_workouts: list[dict[str, Any]] = []
    if req.include_recent_workouts > 0:
        with get_conn() as conn:
            rows = conn.execute(
                "SELECT title, notes, hr_start, hr_peak, hr_avg, extra_telemetry, created_at "
                "FROM workouts ORDER BY id DESC LIMIT ?",
                (req.include_recent_workouts,),
            ).fetchall()
            recent_workouts = [dict(r) for r in rows]

    latest_metrics: dict[str, Any] = {}
    for cfg in get_configured_entities():
        key = cfg["metric_key"]
        ent = cfg["entity_id"]
        if not ent:
            continue
        try:
            st = get_ha_state(ent)
            latest_metrics[key] = {
                "entity_id": ent,
                "state": st.get("state"),
                "unit": st.get("attributes", {}).get("unit_of_measurement") or cfg["unit_hint"],
            }
        except HTTPException:
            latest_metrics[key] = {"entity_id": ent, "state": "unavailable"}

    context_payload = {
        "latest_metrics": latest_metrics,
        "recent_workouts": recent_workouts,
    }

    ha_body: dict[str, Any] = {
        "text": (
            "You are a concise, practical strength and health coach. "
            f"Current health metrics & recent workouts: {json.dumps(context_payload)}\n\n"
            f"User question/request: {req.prompt}"
        ),
        "agent_id": CONVERSATION_AGENT,
    }
    if req.conversation_id:
        ha_body["conversation_id"] = req.conversation_id

    try:
        resp = requests.post(
            f"{HA_URL}/conversation/process",
            headers=ha_headers(),
            json=ha_body,
            timeout=45,
        )
        resp.raise_for_status()
        data = resp.json()
    except requests.RequestException as exc:
        raise HTTPException(
            status_code=502,
            detail=f"Failed to reach Home Assistant conversation agent: {exc}",
        ) from exc

    speech = (
        data.get("response", {})
        .get("speech", {})
        .get("plain", {})
        .get("speech")
    )
    conv_id = data.get("conversation_id")

    return {
        "reply": speech or json.dumps(data),
        "conversation_id": conv_id,
        "agent_id": CONVERSATION_AGENT,
    }


@app.get("/", response_class=HTMLResponse)
def ui() -> str:
    return """<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>Health Assistant</title>
  <style>
    body { font-family: system-ui, -apple-system, sans-serif; margin: 0; padding: 16px; background: #111418; color: #eef2f6; }
    .container { max-width: 1200px; margin: 0 auto; }
    h1 { margin: 0 0 16px; font-size: 1.45rem; }
    h2 { margin: 0 0 12px; font-size: 1.05rem; color: #8ab4f8; }
    .grid { display: grid; grid-template-columns: repeat(auto-fit, minmax(320px, 1fr)); gap: 16px; margin-bottom: 16px; }
    .card { background: #1b2028; border: 1px solid #2c3440; border-radius: 10px; padding: 16px; }
    .stats-grid { display: grid; grid-template-columns: repeat(auto-fit, minmax(140px, 1fr)); gap: 10px; margin-top: 10px; }
    .stat-box { background: #111418; border: 1px solid #28303d; border-radius: 8px; padding: 10px; }
    .stat-label { font-size: 0.78rem; color: #9aa5b1; }
    .stat-val { font-size: 1.35rem; font-weight: 700; margin-top: 4px; }
    label { display: block; font-size: 0.82rem; margin-top: 8px; color: #b8c2cc; }
    input, textarea, select, button { width: 100%; box-sizing: border-box; margin-top: 4px; padding: 8px 10px; border-radius: 6px; border: 1px solid #384152; background: #111418; color: #eef2f6; font-size: 0.92rem; }
    button { background: #2563eb; border: none; font-weight: 600; cursor: pointer; margin-top: 12px; }
    button:hover { background: #1d4ed8; }
    button.secondary { background: #2c3440; }
    button.secondary:hover { background: #384152; }
    .muted { color: #9aa5b1; font-size: 0.84rem; }
    .log-item { border-bottom: 1px solid #2c3440; padding: 8px 0; font-size: 0.9rem; }
    .coach-box { white-space: pre-wrap; background: #111418; padding: 10px; border-radius: 6px; margin-top: 10px; min-height: 60px; font-size: 0.9rem; }
    svg.chart { width: 100%; height: 160px; background: #111418; border: 1px solid #28303d; border-radius: 8px; margin-top: 8px; }
    .row-2 { display: grid; grid-template-columns: 1fr 1fr; gap: 8px; }
  </style>
</head>
<body>
  <div class="container">
    <h1>Health Assistant</h1>

    <div class="card" style="margin-bottom: 16px;">
      <h2>Health &amp; Gym Dashboard</h2>
      <div class="muted" id="sync-status">Syncing with Home Assistant...</div>
      <div class="stats-grid" id="stats-grid"></div>
      <div class="row-2" style="margin-top: 10px;">
        <button type="button" onclick="refreshAll()">Refresh &amp; Record Sample</button>
        <button type="button" class="secondary" onclick="loadCharts()">Reload Charts</button>
      </div>
    </div>

    <div class="grid">
      <div class="card">
        <h2>Heart Rate Trend (Live &amp; Resting)</h2>
        <div class="muted">Live HR (blue) &amp; Resting HR (green)</div>
        <svg id="hr-chart" class="chart" viewBox="0 0 400 160"></svg>
      </div>

      <div class="card">
        <h2>Body Composition Trend</h2>
        <div class="row-2">
          <div>
            <label style="margin-top: 0;">Chart Metric</label>
            <select id="comp-metric" onchange="loadCharts()">
              <option value="weight">Body Weight</option>
              <option value="body_fat">Body Fat %</option>
            </select>
          </div>
          <div>
            <label style="margin-top: 0;">Log Manual Value (optional)</label>
            <div class="row-2" style="gap: 4px;">
              <input id="manual-val" type="number" step="0.1" placeholder="e.g. 78.4" style="margin-top: 4px;" />
              <button type="button" onclick="addManualValue()" style="margin-top: 4px;">Add</button>
            </div>
          </div>
        </div>
        <svg id="comp-chart" class="chart" viewBox="0 0 400 160"></svg>
      </div>
    </div>

    <div class="grid">
      <div class="card">
        <h2>Configure Stat Entities</h2>
        <div class="muted">Map each stat to a Home Assistant entity ID (leave blank if unused).</div>
        <div id="entity-inputs"></div>
        <button type="button" onclick="saveEntities()">Save Entity Mappings</button>
        <div class="muted" id="entity-save-msg" style="margin-top: 6px;"></div>
      </div>

      <div class="card">
        <h2>Log Workout Session</h2>
        <form id="workout-form">
          <label>Workout Title</label>
          <input id="w-title" placeholder="e.g. Garage Upper Body A" required />
          <label>Notes / Sets &amp; Reps</label>
          <textarea id="w-notes" rows="3" placeholder="Bench 3x8 @ 70kg, Rows 3x10, 90s rest"></textarea>
          <div class="row-2">
            <div>
              <label>Peak BPM (optional)</label>
              <input id="w-peak" type="number" placeholder="148" />
            </div>
            <div>
              <label>Avg BPM (optional)</label>
              <input id="w-avg" type="number" placeholder="122" />
            </div>
          </div>
          <label>Extra HA Entities (comma-separated, optional)</label>
          <input id="w-extra" placeholder="sensor.treadmill_distance, sensor.google_health_sleep" />
          <button type="submit">Save Workout</button>
        </form>
      </div>
    </div>

    <div class="grid">
      <div class="card">
        <h2>AI Health Coach</h2>
        <label>Ask Your Coach</label>
        <textarea id="coach-prompt" rows="3" placeholder="Review my latest metrics and recent workouts and suggest progression or recovery adjustments."></textarea>
        <button type="button" onclick="askCoach()">Ask Coach</button>
        <div class="coach-box" id="coach-reply">Coach response will appear here...</div>
      </div>

      <div class="card">
        <h2>Recent Sessions</h2>
        <div id="workout-list" class="muted">Loading...</div>
      </div>
    </div>
  </div>

  <script>
    let conversationId = null;

    function renderEntityForm(entities) {
      const wrap = document.getElementById("entity-inputs");
      wrap.innerHTML = entities.map(e => `
        <label>${e.label} (${e.metric_key}${e.unit_hint ? ", " + e.unit_hint : ""})</label>
        <input data-metric-key="${e.metric_key}" value="${e.entity_id || ""}" placeholder="e.g. sensor.resting_heart_rate" />
      `).join("");
    }

    async function loadEntities() {
      const res = await fetch("api/entities");
      const list = await res.json();
      renderEntityForm(list);
    }

    async function saveEntities() {
      const inputs = document.querySelectorAll("#entity-inputs input[data-metric-key]");
      const entities = {};
      inputs.forEach(inp => {
        entities[inp.dataset.metricKey] = inp.value.trim();
      });
      const res = await fetch("api/entities", {
        method: "PUT",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ entities }),
      });
      const msg = document.getElementById("entity-save-msg");
      if (res.ok) {
        msg.textContent = "Saved entity mappings.";
        await refreshAll();
      } else {
        msg.textContent = "Failed to save entity mappings.";
      }
    }

    function renderStatsGrid(metrics) {
      const grid = document.getElementById("stats-grid");
      const order = ["live_hr", "resting_hr", "weight", "body_fat", "workout_toggle"];
      grid.innerHTML = order.map(key => {
        const m = metrics[key] || { label: key, state: "--", entity_id: "", unit: "" };
        let displayVal = m.state ?? "--";
        if (key === "workout_toggle") {
          displayVal = m.active ? "ON" : "OFF";
        } else if (m.numeric !== null && m.numeric !== undefined) {
          displayVal = `${m.numeric}${m.unit ? " " + m.unit : ""}`;
        }
        return `
          <div class="stat-box">
            <div class="stat-label">${m.label}</div>
            <div class="stat-val">${displayVal}</div>
            <div class="stat-label" style="margin-top: 4px; word-break: break-all;">${m.entity_id || "Not configured"}</div>
          </div>
        `;
      }).join("");
    }

    function drawLineSeries(svg, pointsList) {
      const w = 400, h = 160, padL = 36, padR = 12, padT = 14, padB = 22;
      const allVals = pointsList.flatMap(p => p.points.map(pt => Number(pt.value))).filter(v => !Number.isNaN(v));
      if (!allVals.length) {
        svg.innerHTML = `<text x="200" y="84" text-anchor="middle" fill="#9aa5b1" font-size="13">No recorded data points yet</text>`;
        return;
      }
      let minV = Math.min(...allVals);
      let maxV = Math.max(...allVals);
      if (minV === maxV) { minV -= 1; maxV += 1; }

      const plotW = w - padL - padR;
      const plotH = h - padT - padB;

      const xPos = (idx, total) => total <= 1 ? padL + plotW / 2 : padL + (idx / (total - 1)) * plotW;
      const yPos = (val) => padT + (1 - (val - minV) / (maxV - minV)) * plotH;

      let parts = [
        `<line x1="${padL}" y1="${padT + plotH}" x2="${w - padR}" y2="${padT + plotH}" stroke="#2c3440" />`,
        `<text x="${padL - 6}" y="${padT + 6}" text-anchor="end" fill="#9aa5b1" font-size="10">${maxV.toFixed(1)}</text>`,
        `<text x="${padL - 6}" y="${padT + plotH}" text-anchor="end" fill="#9aa5b1" font-size="10">${minV.toFixed(1)}</text>`,
      ];

      for (const series of pointsList) {
        const pts = series.points;
        if (!pts.length) continue;
        const coords = pts.map((pt, i) => `${xPos(i, pts.length).toFixed(1)},${yPos(Number(pt.value)).toFixed(1)}`);
        parts.push(`<polyline fill="none" stroke="${series.color}" stroke-width="2.2" points="${coords.join(" ")}" />`);
        for (const c of coords) {
          const [cx, cy] = c.split(",");
          parts.push(`<circle cx="${cx}" cy="${cy}" r="2.8" fill="${series.color}" />`);
        }
      }
      svg.innerHTML = parts.join("");
    }

    async function loadCharts() {
      const [liveRes, restRes] = await Promise.all([
        fetch("api/history/live_hr?limit=40"),
        fetch("api/history/resting_hr?limit=40"),
      ]);
      const [livePts, restPts] = await Promise.all([liveRes.json(), restRes.json()]);
      drawLineSeries(document.getElementById("hr-chart"), [
        { points: livePts, color: "#60a5fa" },
        { points: restPts, color: "#34d399" },
      ]);

      const compKey = document.getElementById("comp-metric").value;
      const compRes = await fetch(`api/history/${compKey}?limit=40`);
      const compPts = await compRes.json();
      drawLineSeries(document.getElementById("comp-chart"), [
        { points: compPts, color: "#fBBF24" },
      ]);
    }

    async function addManualValue() {
      const metricKey = document.getElementById("comp-metric").value;
      const val = Number(document.getElementById("manual-val").value);
      if (Number.isNaN(val) || document.getElementById("manual-val").value === "") return;
      await fetch("api/history/manual", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ metric_key: metricKey, value: val }),
      });
      document.getElementById("manual-val").value = "";
      await loadCharts();
    }

    async function refreshTelemetry() {
      const statusEl = document.getElementById("sync-status");
      try {
        const res = await fetch("api/telemetry?record=true");
        const data = await res.json();
        renderStatsGrid(data.metrics || {});
        statusEl.textContent = data.errors?.length
          ? `Last sync: ${new Date().toLocaleTimeString()} (some entities unavailable)`
          : `Last sync: ${new Date().toLocaleTimeString()}`;
      } catch (e) {
        statusEl.textContent = "Telemetry sync error";
      }
    }

    async function refreshAll() {
      await refreshTelemetry();
      await loadCharts();
    }

    async function loadWorkouts() {
      const res = await fetch("api/workouts");
      const items = await res.json();
      const el = document.getElementById("workout-list");
      if (!items.length) {
        el.textContent = "No workouts logged yet.";
        return;
      }
      el.innerHTML = items.map(w => `
        <div class="log-item">
          <strong>${w.title}</strong> <span class="muted">(${w.created_at.slice(0, 16).replace("T", " ")})</span><br/>
          <span class="muted">Start HR: ${w.hr_start ?? "-"} | Avg HR: ${w.hr_avg ?? "-"} | Peak HR: ${w.hr_peak ?? "-"}</span>
          ${w.notes ? `<div>${w.notes}</div>` : ""}
        </div>
      `).join("");
    }

    document.getElementById("workout-form").addEventListener("submit", async (ev) => {
      ev.preventDefault();
      const extraRaw = document.getElementById("w-extra").value;
      const extraEntities = extraRaw.split(",").map(s => s.trim()).filter(Boolean);
      const peakVal = document.getElementById("w-peak").value;
      const avgVal = document.getElementById("w-avg").value;
      const body = {
        title: document.getElementById("w-title").value,
        notes: document.getElementById("w-notes").value,
        hr_peak: peakVal ? Number(peakVal) : null,
        hr_avg: avgVal ? Number(avgVal) : null,
        extra_entities: extraEntities,
      };
      const res = await fetch("api/workouts", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify(body),
      });
      if (res.ok) {
        document.getElementById("w-title").value = "";
        document.getElementById("w-notes").value = "";
        document.getElementById("w-peak").value = "";
        document.getElementById("w-avg").value = "";
        await loadWorkouts();
      }
    });

    async function askCoach() {
      const prompt = document.getElementById("coach-prompt").value.trim();
      if (!prompt) return;
      const box = document.getElementById("coach-reply");
      box.textContent = "Thinking...";
      const res = await fetch("api/coach", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ prompt, conversation_id: conversationId }),
      });
      const data = await res.json();
      if (res.ok) {
        conversationId = data.conversation_id || conversationId;
        box.textContent = data.reply;
      } else {
        box.textContent = `Error: ${data.detail || "Request failed"}`;
      }
    }

    (async () => {
      await loadEntities();
      await refreshAll();
      await loadWorkouts();
      setInterval(refreshAll, 15000);
    })();
  </script>
</body>
</html>
"""