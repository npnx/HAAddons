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

HR_ENTITY = os.environ.get("HR_ENTITY", "").strip()
if not HR_ENTITY or HR_ENTITY == "null":
    HR_ENTITY = "sensor.pixel_watch_heart_rate"

WORKOUT_TOGGLE_ENTITY = os.environ.get("WORKOUT_TOGGLE_ENTITY", "").strip()
if not WORKOUT_TOGGLE_ENTITY or WORKOUT_TOGGLE_ENTITY == "null":
    WORKOUT_TOGGLE_ENTITY = "input_boolean.workout_active"

DATA_DIR = Path("/data") if Path("/data").exists() else Path("./data")
DATA_DIR.mkdir(parents=True, exist_ok=True)
DB_PATH = DATA_DIR / "health_assistant.db"


def init_db() -> None:
    with sqlite3.connect(DB_PATH) as conn:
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


def parse_int_or_none(state_val: Any) -> int | None:
    if state_val is None:
        return None
    try:
        return int(round(float(str(state_val))))
    except (ValueError, TypeError):
        return None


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
        "hr_entity": HR_ENTITY,
        "workout_toggle_entity": WORKOUT_TOGGLE_ENTITY,
        "db_path": str(DB_PATH),
    }


@app.get("/api/telemetry")
def telemetry() -> dict[str, Any]:
    result: dict[str, Any] = {
        "hr_entity": HR_ENTITY,
        "hr_state": None,
        "hr_bpm": None,
        "workout_toggle_entity": WORKOUT_TOGGLE_ENTITY,
        "workout_active": None,
        "errors": [],
    }
    try:
        hr_data = get_ha_state(HR_ENTITY)
        result["hr_state"] = hr_data.get("state")
        result["hr_bpm"] = parse_int_or_none(hr_data.get("state"))
    except HTTPException as exc:
        result["errors"].append(exc.detail)

    try:
        toggle_data = get_ha_state(WORKOUT_TOGGLE_ENTITY)
        result["workout_active"] = toggle_data.get("state") == "on"
    except HTTPException as exc:
        result["errors"].append(exc.detail)

    return result


@app.get("/api/workouts")
def list_workouts() -> list[dict[str, Any]]:
    with sqlite3.connect(DB_PATH) as conn:
        conn.row_factory = sqlite3.Row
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
        try:
            hr_data = get_ha_state(HR_ENTITY)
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

    with sqlite3.connect(DB_PATH) as conn:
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
        with sqlite3.connect(DB_PATH) as conn:
            conn.row_factory = sqlite3.Row
            rows = conn.execute(
                "SELECT title, notes, hr_start, hr_peak, hr_avg, extra_telemetry, created_at "
                "FROM workouts ORDER BY id DESC LIMIT ?",
                (req.include_recent_workouts,),
            ).fetchall()
            recent_workouts = [dict(r) for r in rows]

    live_hr: Any = None
    try:
        hr_state = get_ha_state(HR_ENTITY)
        live_hr = {
            "entity_id": HR_ENTITY,
            "state": hr_state.get("state"),
            "unit": hr_state.get("attributes", {}).get("unit_of_measurement"),
        }
    except HTTPException:
        live_hr = {"entity_id": HR_ENTITY, "state": "unavailable"}

    context_payload = {
        "live_hr": live_hr,
        "recent_workouts": recent_workouts,
    }

    ha_body: dict[str, Any] = {
        "text": (
            "You are a concise, practical strength and health coach. "
            f"Current telemetry & recent workouts: {json.dumps(context_payload)}\n\n"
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
    .grid { display: grid; grid-template-columns: repeat(auto-fit, minmax(300px, 1fr)); gap: 16px; max-width: 1100px; margin: 0 auto; }
    .card { background: #1b2028; border: 1px solid #2c3440; border-radius: 10px; padding: 16px; }
    h1 { max-width: 1100px; margin: 0 auto 16px; font-size: 1.4rem; }
    h2 { margin: 0 0 12px; font-size: 1.05rem; color: #8ab4f8; }
    label { display: block; font-size: 0.85rem; margin-top: 8px; color: #b8c2cc; }
    input, textarea, button { width: 100%; box-sizing: border-box; margin-top: 4px; padding: 8px 10px; border-radius: 6px; border: 1px solid #384152; background: #111418; color: #eef2f6; font-size: 0.95rem; }
    button { background: #2563eb; border: none; font-weight: 600; cursor: pointer; margin-top: 12px; }
    button:hover { background: #1d4ed8; }
    .kpi { font-size: 1.8rem; font-weight: 700; margin: 6px 0; }
    .muted { color: #9aa5b1; font-size: 0.85rem; }
    .log-item { border-bottom: 1px solid #2c3440; padding: 8px 0; font-size: 0.9rem; }
    .coach-box { white-space: pre-wrap; background: #111418; padding: 10px; border-radius: 6px; margin-top: 10px; min-height: 60px; font-size: 0.9rem; }
  </style>
</head>
<body>
  <h1>Health Assistant</h1>
  <div class="grid">
    <div class="card">
      <h2>Live Telemetry</h2>
      <div class="muted" id="hr-entity"></div>
      <div class="kpi" id="hr-value">-- bpm</div>
      <div class="muted" id="workout-status">Workout toggle: --</div>
      <button type="button" onclick="refreshTelemetry()">Refresh Telemetry</button>
    </div>

    <div class="card">
      <h2>Log Workout Session</h2>
      <form id="workout-form">
        <label>Workout Title</label>
        <input id="w-title" placeholder="e.g. Garage Upper Body A" required />
        <label>Notes / Sets &amp; Reps</label>
        <textarea id="w-notes" rows="3" placeholder="Bench 3x8 @ 70kg, Rows 3x10, 90s rest"></textarea>
        <label>Peak BPM (optional)</label>
        <input id="w-peak" type="number" placeholder="148" />
        <label>Extra HA Entities (comma-separated, optional)</label>
        <input id="w-extra" placeholder="sensor.treadmill_distance, sensor.google_health_sleep" />
        <button type="submit">Save Workout</button>
      </form>
    </div>

    <div class="card">
      <h2>AI Health Coach</h2>
      <label>Ask Your Coach</label>
      <textarea id="coach-prompt" rows="3" placeholder="Review my recent workouts and suggest progression or recovery adjustments."></textarea>
      <button type="button" onclick="askCoach()">Ask Coach</button>
      <div class="coach-box" id="coach-reply">Coach response will appear here...</div>
    </div>

    <div class="card">
      <h2>Recent Sessions</h2>
      <div id="workout-list" class="muted">Loading...</div>
    </div>
  </div>

  <script>
    let conversationId = null;

    async function refreshTelemetry() {
      try {
        const res = await fetch("api/telemetry");
        const data = await res.json();
        document.getElementById("hr-entity").textContent = data.hr_entity || "";
        document.getElementById("hr-value").textContent =
          data.hr_bpm !== null && data.hr_bpm !== undefined
            ? `${data.hr_bpm} bpm`
            : (data.hr_state || "unavailable");
        document.getElementById("workout-status").textContent =
          `Workout toggle (${data.workout_toggle_entity}): ${data.workout_active ? "ON" : "OFF"}`;
      } catch (e) {
        document.getElementById("hr-value").textContent = "Error";
      }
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
          <span class="muted">Start HR: ${w.hr_start ?? "-"} | Peak HR: ${w.hr_peak ?? "-"}</span>
          ${w.notes ? `<div>${w.notes}</div>` : ""}
        </div>
      `).join("");
    }

    document.getElementById("workout-form").addEventListener("submit", async (ev) => {
      ev.preventDefault();
      const extraRaw = document.getElementById("w-extra").value;
      const extraEntities = extraRaw.split(",").map(s => s.trim()).filter(Boolean);
      const peakVal = document.getElementById("w-peak").value;
      const body = {
        title: document.getElementById("w-title").value,
        notes: document.getElementById("w-notes").value,
        hr_peak: peakVal ? Number(peakVal) : null,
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

    refreshTelemetry();
    loadWorkouts();
    setInterval(refreshTelemetry, 5000);
  </script>
</body>
</html>
"""
