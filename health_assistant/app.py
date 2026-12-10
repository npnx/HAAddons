from contextlib import asynccontextmanager
import json
import os
import re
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

BUILTIN_KEYS = {"live_hr", "resting_hr", "weight", "body_fat", "workout_toggle"}

DATA_DIR = Path("/data") if Path("/data").exists() else Path("./data")
DATA_DIR.mkdir(parents=True, exist_ok=True)
DB_PATH = DATA_DIR / "health_assistant.db"


def get_conn() -> sqlite3.Connection:
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    return conn


def slugify_metric_key(raw: str) -> str:
    cleaned = re.sub(r"[^a-z0-9_]+", "_", raw.strip().lower().replace(" ", "_"))
    cleaned = re.sub(r"_+", "_", cleaned).strip("_")
    return cleaned[:40]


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
                unit_hint TEXT DEFAULT '',
                is_custom INTEGER NOT NULL DEFAULT 0
            )
            """
        )
        cols = {
            row["name"]
            for row in conn.execute("PRAGMA table_info(entity_settings)").fetchall()
        }
        if "is_custom" not in cols:
            conn.execute(
                "ALTER TABLE entity_settings ADD COLUMN is_custom INTEGER NOT NULL DEFAULT 0"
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
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS food_logs (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                food_name TEXT NOT NULL,
                meal_type TEXT DEFAULT 'Meal',
                calories REAL DEFAULT 0,
                protein_g REAL DEFAULT 0,
                carbs_g REAL DEFAULT 0,
                fat_g REAL DEFAULT 0,
                fiber_g REAL DEFAULT 0,
                sodium_mg REAL DEFAULT 0,
                potassium_mg REAL DEFAULT 0,
                vitamin_c_mg REAL DEFAULT 0,
                vitamin_d_mcg REAL DEFAULT 0,
                iron_mg REAL DEFAULT 0,
                notes TEXT DEFAULT '',
                logged_at TEXT NOT NULL
            )
            """
        )
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_food_logs_time ON food_logs (logged_at)"
        )

        defaults = [
            ("live_hr", "Live Heart Rate", DEFAULT_ENTITIES["live_hr"], "bpm", 0),
            ("resting_hr", "Resting Heart Rate", DEFAULT_ENTITIES["resting_hr"], "bpm", 0),
            ("weight", "Body Weight", DEFAULT_ENTITIES["weight"], "kg", 0),
            ("body_fat", "Body Fat", DEFAULT_ENTITIES["body_fat"], "%", 0),
            ("workout_toggle", "Workout Mode Toggle", DEFAULT_ENTITIES["workout_toggle"], "", 0),
        ]
        for metric_key, label, entity_id, unit_hint, is_custom in defaults:
            conn.execute(
                """
                INSERT OR IGNORE INTO entity_settings
                    (metric_key, label, entity_id, unit_hint, is_custom)
                VALUES (?, ?, ?, ?, ?)
                """,
                (metric_key, label, (entity_id or "").strip(), unit_hint, is_custom),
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
            "SELECT metric_key, label, entity_id, unit_hint, is_custom "
            "FROM entity_settings ORDER BY is_custom ASC, rowid ASC"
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


class CustomMetricCreate(BaseModel):
    label: str = Field(..., min_length=1, max_length=60)
    metric_key: str = Field(default="", max_length=40)
    entity_id: str = Field(default="", max_length=120)
    unit_hint: str = Field(default="", max_length=20)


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


class FoodLogCreate(BaseModel):
    food_name: str = Field(..., min_length=1, max_length=140)
    meal_type: str = Field(default="Meal", max_length=40)
    calories: float = Field(default=0.0, ge=0)
    protein_g: float = Field(default=0.0, ge=0)
    carbs_g: float = Field(default=0.0, ge=0)
    fat_g: float = Field(default=0.0, ge=0)
    fiber_g: float = Field(default=0.0, ge=0)
    sodium_mg: float = Field(default=0.0, ge=0)
    potassium_mg: float = Field(default=0.0, ge=0)
    vitamin_c_mg: float = Field(default=0.0, ge=0)
    vitamin_d_mcg: float = Field(default=0.0, ge=0)
    iron_mg: float = Field(default=0.0, ge=0)
    notes: str = Field(default="", max_length=1000)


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
                    "INSERT INTO entity_settings "
                    "(metric_key, label, entity_id, unit_hint, is_custom) "
                    "VALUES (?, ?, ?, '', 1)",
                    (clean_key, label, clean_ent),
                )
        conn.commit()
    return get_configured_entities()


@app.post("/api/entities/custom")
def create_custom_metric(payload: CustomMetricCreate) -> dict[str, Any]:
    key_source = payload.metric_key.strip() or payload.label.strip()
    metric_key = slugify_metric_key(key_source)
    if not metric_key:
        raise HTTPException(status_code=400, detail="Invalid metric name or key.")

    with get_conn() as conn:
        exists = conn.execute(
            "SELECT metric_key FROM entity_settings WHERE metric_key = ?",
            (metric_key,),
        ).fetchone()
        if exists:
            raise HTTPException(
                status_code=409,
                detail=f"Metric key '{metric_key}' already exists.",
            )
        conn.execute(
            """
            INSERT INTO entity_settings
                (metric_key, label, entity_id, unit_hint, is_custom)
            VALUES (?, ?, ?, ?, 1)
            """,
            (
                metric_key,
                payload.label.strip(),
                payload.entity_id.strip(),
                payload.unit_hint.strip(),
                1,
            ),
        )
        conn.commit()

    return {
        "metric_key": metric_key,
        "label": payload.label.strip(),
        "entity_id": payload.entity_id.strip(),
        "unit_hint": payload.unit_hint.strip(),
        "is_custom": 1,
    }


@app.delete("/api/entities/{metric_key}")
def delete_custom_metric(metric_key: str) -> dict[str, Any]:
    clean_key = metric_key.strip()
    if clean_key in BUILTIN_KEYS:
        raise HTTPException(
            status_code=400,
            detail="Built-in metrics cannot be deleted; clear their entity ID instead.",
        )
    with get_conn() as conn:
        cur = conn.execute(
            "DELETE FROM entity_settings WHERE metric_key = ? AND is_custom = 1",
            (clean_key,),
        )
        conn.commit()
        if cur.rowcount == 0:
            raise HTTPException(status_code=404, detail="Custom metric not found.")
    return {"deleted": clean_key}


@app.get("/api/telemetry")
def telemetry(record: bool = True) -> dict[str, Any]:
    configured = get_configured_entities()
    metrics_out: dict[str, Any] = {}
    ordered_keys: list[str] = []
    errors: list[str] = []

    for cfg in configured:
        key = cfg["metric_key"]
        ent = cfg["entity_id"]
        ordered_keys.append(key)
        if not ent:
            metrics_out[key] = {
                "label": cfg["label"],
                "entity_id": "",
                "state": None,
                "numeric": None,
                "unit": cfg["unit_hint"],
                "is_custom": bool(cfg["is_custom"]),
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
                    "is_custom": bool(cfg["is_custom"]),
                }
            else:
                metrics_out[key] = {
                    "label": cfg["label"],
                    "entity_id": ent,
                    "state": raw_state,
                    "numeric": num_val,
                    "unit": unit,
                    "is_custom": bool(cfg["is_custom"]),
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
                "is_custom": bool(cfg["is_custom"]),
            }

    live_hr_info = metrics_out.get("live_hr", {})
    toggle_info = metrics_out.get("workout_toggle", {})

    return {
        "hr_entity": live_hr_info.get("entity_id", ""),
        "hr_state": live_hr_info.get("state"),
        "hr_bpm": parse_int_or_none(live_hr_info.get("state")),
        "workout_toggle_entity": toggle_info.get("entity_id", ""),
        "workout_active": bool(toggle_info.get("active", False)),
        "ordered_keys": ordered_keys,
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


@app.get("/api/food")
def list_food() -> dict[str, Any]:
    today_prefix = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    with get_conn() as conn:
        rows = conn.execute(
            "SELECT * FROM food_logs ORDER BY id DESC LIMIT 100"
        ).fetchall()
        today_rows = conn.execute(
            """
            SELECT
                COALESCE(SUM(calories), 0) AS calories,
                COALESCE(SUM(protein_g), 0) AS protein_g,
                COALESCE(SUM(carbs_g), 0) AS carbs_g,
                COALESCE(SUM(fat_g), 0) AS fat_g,
                COALESCE(SUM(fiber_g), 0) AS fiber_g,
                COALESCE(SUM(sodium_mg), 0) AS sodium_mg,
                COALESCE(SUM(potassium_mg), 0) AS potassium_mg,
                COALESCE(SUM(vitamin_c_mg), 0) AS vitamin_c_mg,
                COALESCE(SUM(vitamin_d_mcg), 0) AS vitamin_d_mcg,
                COALESCE(SUM(iron_mg), 0) AS iron_mg
            FROM food_logs
            WHERE logged_at LIKE ?
            """,
            (f"{today_prefix}%",),
        ).fetchone()
    totals = {k: round(float(today_rows[k]), 1) for k in today_rows.keys()} if today_rows else {}
    return {"entries": [dict(r) for r in rows], "today_totals": totals}


@app.post("/api/food")
def create_food(payload: FoodLogCreate) -> dict[str, Any]:
    now_iso = datetime.now(timezone.utc).isoformat()
    with get_conn() as conn:
        cur = conn.execute(
            """
            INSERT INTO food_logs (
                food_name, meal_type, calories, protein_g, carbs_g, fat_g,
                fiber_g, sodium_mg, potassium_mg, vitamin_c_mg, vitamin_d_mcg, iron_mg,
                notes, logged_at
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                payload.food_name.strip(),
                payload.meal_type.strip() or "Meal",
                float(payload.calories),
                float(payload.protein_g),
                float(payload.carbs_g),
                float(payload.fat_g),
                float(payload.fiber_g),
                float(payload.sodium_mg),
                float(payload.potassium_mg),
                float(payload.vitamin_c_mg),
                float(payload.vitamin_d_mcg),
                float(payload.iron_mg),
                payload.notes.strip(),
                now_iso,
            ),
        )
        conn.commit()
        entry_id = cur.lastrowid
    return {"id": entry_id, "food_name": payload.food_name.strip(), "logged_at": now_iso}


@app.delete("/api/food/{entry_id}")
def delete_food(entry_id: int) -> dict[str, Any]:
    with get_conn() as conn:
        cur = conn.execute("DELETE FROM food_logs WHERE id = ?", (entry_id,))
        conn.commit()
        if cur.rowcount == 0:
            raise HTTPException(status_code=404, detail="Food entry not found.")
    return {"deleted": entry_id}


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

    today_prefix = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    with get_conn() as conn:
        recent_food = [
            dict(r)
            for r in conn.execute(
                "SELECT food_name, meal_type, calories, protein_g, carbs_g, fat_g, "
                "fiber_g, sodium_mg, potassium_mg, vitamin_c_mg, vitamin_d_mcg, iron_mg, logged_at "
                "FROM food_logs ORDER BY id DESC LIMIT 10"
            ).fetchall()
        ]
        food_today = dict(
            conn.execute(
                """
                SELECT
                    COALESCE(SUM(calories), 0) AS calories,
                    COALESCE(SUM(protein_g), 0) AS protein_g,
                    COALESCE(SUM(carbs_g), 0) AS carbs_g,
                    COALESCE(SUM(fat_g), 0) AS fat_g,
                    COALESCE(SUM(fiber_g), 0) AS fiber_g,
                    COALESCE(SUM(sodium_mg), 0) AS sodium_mg,
                    COALESCE(SUM(potassium_mg), 0) AS potassium_mg,
                    COALESCE(SUM(vitamin_c_mg), 0) AS vitamin_c_mg,
                    COALESCE(SUM(vitamin_d_mcg), 0) AS vitamin_d_mcg,
                    COALESCE(SUM(iron_mg), 0) AS iron_mg
                FROM food_logs WHERE logged_at LIKE ?
                """,
                (f"{today_prefix}%",),
            ).fetchone()
        )

    latest_metrics: dict[str, Any] = {}
    for cfg in get_configured_entities():
        key = cfg["metric_key"]
        ent = cfg["entity_id"]
        if not ent:
            continue
        try:
            st = get_ha_state(ent)
            latest_metrics[key] = {
                "label": cfg["label"],
                "entity_id": ent,
                "state": st.get("state"),
                "unit": st.get("attributes", {}).get("unit_of_measurement") or cfg["unit_hint"],
            }
        except HTTPException:
            latest_metrics[key] = {
                "label": cfg["label"],
                "entity_id": ent,
                "state": "unavailable",
            }

    context_payload = {
        "latest_metrics": latest_metrics,
        "recent_workouts": recent_workouts,
        "nutrition_today": food_today,
        "recent_food": recent_food,
    }

    ha_body: dict[str, Any] = {
        "text": (
            "You are a concise, practical strength, nutrition, and health coach. "
            f"Current health metrics, workouts, and food log: {json.dumps(context_payload)}\n\n"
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
    :root {
      --bg: #111317;
      --surface: #1a1e25;
      --surface-2: #12151a;
      --border: #2c323d;
      --text: #f3f4f6;
      --muted: #9ca3af;
      --accent: #f97316;
      --accent-hover: #ea580c;
      --accent-soft: rgba(249, 115, 22, 0.14);
    }
    body {
      font-family: system-ui, -apple-system, sans-serif;
      margin: 0;
      padding: 16px;
      background: var(--bg);
      color: var(--text);
    }
    .container { max-width: 1200px; margin: 0 auto; }
    .topbar {
      display: flex;
      flex-wrap: wrap;
      align-items: center;
      justify-content: space-between;
      gap: 12px;
      margin-bottom: 16px;
    }
    h1 { margin: 0; font-size: 1.45rem; color: var(--text); }
    h1 span { color: var(--accent); }
    h2 { margin: 0 0 12px; font-size: 1.05rem; color: var(--accent); }
    .tabs { display: flex; gap: 8px; }
    .tab-btn {
      width: auto;
      margin-top: 0;
      padding: 8px 16px;
      background: var(--surface);
      color: var(--text);
      border: 1px solid var(--border);
      border-radius: 8px;
      font-weight: 600;
      cursor: pointer;
    }
    .tab-btn.active {
      background: var(--accent);
      color: #ffffff;
      border-color: var(--accent);
    }
    .view { display: none; }
    .view.active { display: block; }
    .grid {
      display: grid;
      grid-template-columns: repeat(auto-fit, minmax(320px, 1fr));
      gap: 16px;
      margin-bottom: 16px;
    }
    .card {
      background: var(--surface);
      border: 1px solid var(--border);
      border-radius: 10px;
      padding: 16px;
    }
    .stats-grid {
      display: grid;
      grid-template-columns: repeat(auto-fit, minmax(145px, 1fr));
      gap: 10px;
      margin-top: 10px;
    }
    .stat-box {
      background: var(--surface-2);
      border: 1px solid var(--border);
      border-radius: 8px;
      padding: 10px;
    }
    .stat-label { font-size: 0.78rem; color: var(--muted); }
    .stat-val { font-size: 1.35rem; font-weight: 700; margin-top: 4px; color: var(--text); }
    label { display: block; font-size: 0.82rem; margin-top: 8px; color: #d1d5db; }
    input, textarea, select, button {
      width: 100%;
      box-sizing: border-box;
      margin-top: 4px;
      padding: 8px 10px;
      border-radius: 6px;
      border: 1px solid var(--border);
      background: var(--surface-2);
      color: var(--text);
      font-size: 0.92rem;
    }
    input:focus, textarea:focus, select:focus {
      outline: none;
      border-color: var(--accent);
    }
    button {
      background: var(--accent);
      color: #ffffff;
      border: none;
      font-weight: 600;
      cursor: pointer;
      margin-top: 12px;
    }
    button:hover { background: var(--accent-hover); }
    button.secondary {
      background: var(--accent-soft);
      color: #fdba74;
      border: 1px solid rgba(249, 115, 22, 0.35);
    }
    button.secondary:hover {
      background: rgba(249, 115, 22, 0.24);
    }
    button.danger {
      background: rgba(239, 68, 68, 0.15);
      color: #fca5a5;
      border: 1px solid rgba(239, 68, 68, 0.35);
      width: auto;
      padding: 5px 10px;
      margin-top: 0;
      font-size: 0.8rem;
    }
    .muted { color: var(--muted); font-size: 0.84rem; }
    .log-item { border-bottom: 1px solid var(--border); padding: 8px 0; font-size: 0.9rem; }
    .food-item {
      display: flex;
      justify-content: space-between;
      align-items: flex-start;
      gap: 10px;
      border-bottom: 1px solid var(--border);
      padding: 8px 0;
      font-size: 0.88rem;
    }
    .coach-box {
      white-space: pre-wrap;
      background: var(--surface-2);
      border: 1px solid var(--border);
      padding: 10px;
      border-radius: 6px;
      margin-top: 10px;
      min-height: 60px;
      font-size: 0.9rem;
    }
    svg.chart {
      width: 100%;
      height: 185px;
      background: var(--surface-2);
      border: 1px solid var(--border);
      border-radius: 8px;
      margin-top: 8px;
    }
    .row-2 { display: grid; grid-template-columns: 1fr 1fr; gap: 8px; }
    .row-3 { display: grid; grid-template-columns: repeat(3, 1fr); gap: 8px; }
    .custom-row {
      display: flex;
      align-items: center;
      justify-content: space-between;
      gap: 10px;
      padding: 8px 0;
      border-bottom: 1px solid var(--border);
    }
  </style>
</head>
<body>
  <div class="container">
    <div class="topbar">
      <h1>Health <span>Assistant</span></h1>
      <div class="tabs">
        <button type="button" class="tab-btn active" id="tab-dashboard" onclick="switchTab('dashboard')">Dashboard</button>
        <button type="button" class="tab-btn" id="tab-settings" onclick="switchTab('settings')">Settings</button>
      </div>
    </div>

    <div id="view-dashboard" class="view active">
      <div class="card" style="margin-bottom: 16px;">
        <h2>Live Metrics &amp; Stats</h2>
        <div class="muted" id="sync-status">Syncing with Home Assistant...</div>
        <div class="stats-grid" id="stats-grid"></div>
        <div class="row-2" style="margin-top: 10px;">
          <button type="button" onclick="refreshAll()">Refresh &amp; Record Sample</button>
          <button type="button" class="secondary" onclick="loadCharts()">Reload Charts</button>
        </div>
      </div>

      <div class="grid">
        <div class="card">
          <h2>Heart Rate Trend</h2>
          <div class="muted">Live HR (bright orange) &amp; Resting HR (soft amber)</div>
          <svg id="hr-chart" class="chart" viewBox="0 0 420 185"></svg>
        </div>

        <div class="card">
          <h2>Metric Trend Chart</h2>
          <div class="row-2">
            <div>
              <label style="margin-top: 0;">Select Metric</label>
              <select id="trend-metric" onchange="loadCharts()"></select>
            </div>
            <div>
              <label style="margin-top: 0;">Log Manual Sample</label>
              <div class="row-2" style="gap: 4px;">
                <input id="manual-val" type="number" step="0.1" placeholder="Value" style="margin-top: 4px;" />
                <button type="button" onclick="addManualValue()" style="margin-top: 4px;">Add</button>
              </div>
            </div>
          </div>
          <svg id="metric-chart" class="chart" viewBox="0 0 420 185"></svg>
        </div>
      </div>

      <div class="card" style="margin-bottom: 16px;">
        <h2>Food Log — Macros &amp; Micros (Today)</h2>
        <div class="stats-grid" id="nutrition-totals"></div>
        <div class="grid" style="margin-top: 14px; margin-bottom: 0;">
          <div>
            <form id="food-form">
              <div class="row-2">
                <div>
                  <label>Food / Meal</label>
                  <input id="f-name" placeholder="e.g. Chicken, rice &amp; broccoli" required />
                </div>
                <div>
                  <label>Meal Type</label>
                  <select id="f-meal">
                    <option value="Breakfast">Breakfast</option>
                    <option value="Lunch">Lunch</option>
                    <option value="Dinner">Dinner</option>
                    <option value="Snack">Snack</option>
                    <option value="Post-Workout">Post-Workout</option>
                  </select>
                </div>
              </div>
              <div class="muted" style="margin-top: 10px; font-weight: 600;">Macronutrients</div>
              <div class="row-2">
                <div>
                  <label>Calories (kcal)</label>
                  <input id="f-cal" type="number" step="0.1" value="0" />
                </div>
                <div>
                  <label>Protein (g)</label>
                  <input id="f-pro" type="number" step="0.1" value="0" />
                </div>
              </div>
              <div class="row-3">
                <div>
                  <label>Carbs (g)</label>
                  <input id="f-carb" type="number" step="0.1" value="0" />
                </div>
                <div>
                  <label>Fat (g)</label>
                  <input id="f-fat" type="number" step="0.1" value="0" />
                </div>
                <div>
                  <label>Fiber (g)</label>
                  <input id="f-fib" type="number" step="0.1" value="0" />
                </div>
              </div>
              <div class="muted" style="margin-top: 10px; font-weight: 600;">Micronutrients</div>
              <div class="row-3">
                <div>
                  <label>Sodium (mg)</label>
                  <input id="f-sod" type="number" step="0.1" value="0" />
                </div>
                <div>
                  <label>Potassium (mg)</label>
                  <input id="f-pot" type="number" step="0.1" value="0" />
                </div>
                <div>
                  <label>Iron (mg)</label>
                  <input id="f-iron" type="number" step="0.1" value="0" />
                </div>
              </div>
              <div class="row-2">
                <div>
                  <label>Vitamin C (mg)</label>
                  <input id="f-vitc" type="number" step="0.1" value="0" />
                </div>
                <div>
                  <label>Vitamin D (mcg)</label>
                  <input id="f-vitd" type="number" step="0.1" value="0" />
                </div>
              </div>
              <label>Notes (optional)</label>
              <input id="f-notes" placeholder="Portion size or recipe notes" />
              <button type="submit">Log Food</button>
            </form>
          </div>
          <div>
            <div class="muted" style="font-weight: 600; margin-bottom: 6px;">Logged Food Entries</div>
            <div id="food-list" class="muted">Loading...</div>
          </div>
        </div>
      </div>

      <div class="grid">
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

        <div class="card">
          <h2>AI Health Coach</h2>
          <label>Ask Your Coach</label>
          <textarea id="coach-prompt" rows="3" placeholder="Review my latest metrics, macros/micros, and workouts."></textarea>
          <button type="button" onclick="askCoach()">Ask Coach</button>
          <div class="coach-box" id="coach-reply">Coach response will appear here...</div>
        </div>
      </div>

      <div class="card">
        <h2>Recent Sessions</h2>
        <div id="workout-list" class="muted">Loading...</div>
      </div>
    </div>

    <div id="view-settings" class="view">
      <div class="grid">
        <div class="card">
          <h2>Entity Assignments</h2>
          <div class="muted">Link built-in and custom metrics to Home Assistant entity IDs.</div>
          <div id="entity-inputs"></div>
          <button type="button" onclick="saveEntities()">Save Entity Mappings</button>
          <div class="muted" id="entity-save-msg" style="margin-top: 6px;"></div>
        </div>

        <div class="card">
          <h2>Add Custom Metric</h2>
          <div class="muted">Create a new stat (such as VO2 Max, Sleep Score, or Rower Watts) and link it to an entity.</div>
          <form id="custom-metric-form">
            <label>Metric Label</label>
            <input id="cm-label" placeholder="e.g. Sleep Score or Rower Watts" required />
            <div class="row-2">
              <div>
                <label>Metric Key (optional)</label>
                <input id="cm-key" placeholder="auto-generated" />
              </div>
              <div>
                <label>Unit (optional)</label>
                <input id="cm-unit" placeholder="e.g. W, pts, kcal" />
              </div>
            </div>
            <label>Home Assistant Entity ID</label>
            <input id="cm-entity" placeholder="e.g. sensor.sleep_score" />
            <button type="submit">Add Custom Metric</button>
          </form>
          <div class="muted" id="custom-metric-msg" style="margin-top: 6px;"></div>
          <div id="custom-metrics-list" style="margin-top: 12px;"></div>
        </div>
      </div>
    </div>
  </div>

  <script>
    let conversationId = null;
    let configuredEntities = [];

    function switchTab(tabName) {
      const isDash = tabName === "dashboard";
      document.getElementById("view-dashboard").classList.toggle("active", isDash);
      document.getElementById("view-settings").classList.toggle("active", !isDash);
      document.getElementById("tab-dashboard").classList.toggle("active", isDash);
      document.getElementById("tab-settings").classList.toggle("active", !isDash);
    }

    function populateTrendSelect(entities) {
      const sel = document.getElementById("trend-metric");
      const prevVal = sel.value;
      const chartable = entities.filter(e => e.metric_key !== "workout_toggle");
      sel.innerHTML = chartable.map(e =>
        `<option value="${e.metric_key}">${e.label}${e.unit_hint ? " (" + e.unit_hint + ")" : ""}</option>`
      ).join("");
      if (prevVal && chartable.some(e => e.metric_key === prevVal)) {
        sel.value = prevVal;
      } else if (chartable.some(e => e.metric_key === "weight")) {
        sel.value = "weight";
      }
    }

    function renderEntityForm(entities) {
      configuredEntities = entities;
      const wrap = document.getElementById("entity-inputs");
      wrap.innerHTML = entities.map(e => `
        <label>${e.label} (${e.metric_key}${e.unit_hint ? ", " + e.unit_hint : ""})</label>
        <input data-metric-key="${e.metric_key}" value="${e.entity_id || ""}" placeholder="e.g. sensor.resting_heart_rate" />
      `).join("");

      const customList = document.getElementById("custom-metrics-list");
      const customs = entities.filter(e => e.is_custom);
      if (!customs.length) {
        customList.innerHTML = `<div class="muted">No custom metrics added yet.</div>`;
      } else {
        customList.innerHTML = customs.map(c => `
          <div class="custom-row">
            <div>
              <strong>${c.label}</strong> <span class="muted">(${c.metric_key})</span><br/>
              <span class="muted">${c.entity_id || "No entity set"} ${c.unit_hint ? "• " + c.unit_hint : ""}</span>
            </div>
            <button type="button" class="danger" onclick="deleteCustomMetric('${c.metric_key}')">Remove</button>
          </div>
        `).join("");
      }

      populateTrendSelect(entities);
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
        const updated = await res.json();
        renderEntityForm(updated);
        msg.textContent = "Saved entity mappings.";
        await refreshAll();
      } else {
        msg.textContent = "Failed to save entity mappings.";
      }
    }

    document.getElementById("custom-metric-form").addEventListener("submit", async (ev) => {
      ev.preventDefault();
      const msg = document.getElementById("custom-metric-msg");
      const body = {
        label: document.getElementById("cm-label").value.trim(),
        metric_key: document.getElementById("cm-key").value.trim(),
        unit_hint: document.getElementById("cm-unit").value.trim(),
        entity_id: document.getElementById("cm-entity").value.trim(),
      };
      const res = await fetch("api/entities/custom", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify(body),
      });
      const data = await res.json();
      if (res.ok) {
        document.getElementById("cm-label").value = "";
        document.getElementById("cm-key").value = "";
        document.getElementById("cm-unit").value = "";
        document.getElementById("cm-entity").value = "";
        msg.textContent = `Added custom metric '${data.label}'.`;
        await loadEntities();
        await refreshAll();
      } else {
        msg.textContent = data.detail || "Could not add custom metric.";
      }
    });

    async function deleteCustomMetric(metricKey) {
      const res = await fetch(`api/entities/${encodeURIComponent(metricKey)}`, {
        method: "DELETE",
      });
      if (res.ok) {
        await loadEntities();
        await refreshAll();
      }
    }

    function renderStatsGrid(metrics, orderedKeys) {
      const grid = document.getElementById("stats-grid");
      const keys = (orderedKeys && orderedKeys.length) ? orderedKeys : Object.keys(metrics);
      grid.innerHTML = keys.map(key => {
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
          </div>
        `;
      }).join("");
    }

    function formatShortTime(isoStr) {
      if (!isoStr) return "";
      const d = new Date(isoStr);
      if (Number.isNaN(d.getTime())) return isoStr.slice(11, 16);
      return d.toLocaleTimeString([], { hour: "2-digit", minute: "2-digit" });
    }

    function drawLineSeries(svg, pointsList) {
      const w = 420, h = 185, padL = 42, padR = 14, padT = 14, padB = 34;
      const allVals = pointsList
        .flatMap(p => p.points.map(pt => Number(pt.value)))
        .filter(v => !Number.isNaN(v));
      if (!allVals.length) {
        svg.innerHTML = `
          <text x="210" y="84" text-anchor="middle" fill="#9ca3af" font-size="13">No recorded data points yet</text>
          <line x1="${padL}" y1="${padT + (h - padT - padB)}" x2="${w - padR}" y2="${padT + (h - padT - padB)}" stroke="#2c323d" />
          <text x="210" y="${h - 8}" text-anchor="middle" fill="#9ca3af" font-size="10">Timeline</text>
        `;
        return;
      }
      let minV = Math.min(...allVals);
      let maxV = Math.max(...allVals);
      if (minV === maxV) { minV -= 1; maxV += 1; }

      const plotW = w - padL - padR;
      const plotH = h - padT - padB;
      const axisY = padT + plotH;

      const xPos = (idx, total) => total <= 1 ? padL + plotW / 2 : padL + (idx / (total - 1)) * plotW;
      const yPos = (val) => padT + (1 - (val - minV) / (maxV - minV)) * plotH;

      const primarySeries = pointsList.find(s => s.points && s.points.length) || pointsList[0];
      const timePts = primarySeries ? primarySeries.points : [];
      const startLabel = timePts.length ? formatShortTime(timePts[0].recorded_at) : "";
      const midLabel = timePts.length > 1 ? formatShortTime(timePts[Math.floor((timePts.length - 1) / 2)].recorded_at) : "";
      const endLabel = timePts.length ? formatShortTime(timePts[timePts.length - 1].recorded_at) : "";

      const parts = [
        `<line x1="${padL}" y1="${axisY}" x2="${w - padR}" y2="${axisY}" stroke="#3b4352" />`,
        `<text x="${padL - 6}" y="${padT + 8}" text-anchor="end" fill="#9ca3af" font-size="10">${maxV.toFixed(1)}</text>`,
        `<text x="${padL - 6}" y="${axisY}" text-anchor="end" fill="#9ca3af" font-size="10">${minV.toFixed(1)}</text>`,
        `<text x="${padL}" y="${h - 14}" text-anchor="start" fill="#9ca3af" font-size="10">${startLabel}</text>`,
        `<text x="${padL + plotW / 2}" y="${h - 14}" text-anchor="middle" fill="#9ca3af" font-size="10">${midLabel}</text>`,
        `<text x="${w - padR}" y="${h - 14}" text-anchor="end" fill="#9ca3af" font-size="10">${endLabel}</text>`,
        `<text x="${padL + plotW / 2}" y="${h - 3}" text-anchor="middle" fill="#6b7280" font-size="9">Time</text>`,
      ];

      for (const series of pointsList) {
        const pts = series.points;
        if (!pts.length) continue;
        const coords = pts.map((pt, i) => `${xPos(i, pts.length).toFixed(1)},${yPos(Number(pt.value)).toFixed(1)}`);
        parts.push(`<polyline fill="none" stroke="${series.color}" stroke-width="2.3" points="${coords.join(" ")}" />`);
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
        { points: livePts, color: "#f97316" },
        { points: restPts, color: "#fdba74" },
      ]);

      const metricKey = document.getElementById("trend-metric").value || "weight";
      const mRes = await fetch(`api/history/${encodeURIComponent(metricKey)}?limit=40`);
      const mPts = await mRes.json();
      drawLineSeries(document.getElementById("metric-chart"), [
        { points: mPts, color: "#f97316" },
      ]);
    }

    async function addManualValue() {
      const metricKey = document.getElementById("trend-metric").value || "weight";
      const raw = document.getElementById("manual-val").value;
      const val = Number(raw);
      if (raw === "" || Number.isNaN(val)) return;
      await fetch("api/history/manual", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ metric_key: metricKey, value: val }),
      });
      document.getElementById("manual-val").value = "";
      await loadCharts();
    }

    function renderNutrition(data) {
      const t = data.today_totals || {};
      const boxes = [
        { label: "Calories", val: `${t.calories ?? 0} kcal` },
        { label: "Protein", val: `${t.protein_g ?? 0} g` },
        { label: "Carbs", val: `${t.carbs_g ?? 0} g` },
        { label: "Fat", val: `${t.fat_g ?? 0} g` },
        { label: "Fiber", val: `${t.fiber_g ?? 0} g` },
        { label: "Sodium", val: `${t.sodium_mg ?? 0} mg` },
        { label: "Potassium", val: `${t.potassium_mg ?? 0} mg` },
        { label: "Iron", val: `${t.iron_mg ?? 0} mg` },
        { label: "Vit C", val: `${t.vitamin_c_mg ?? 0} mg` },
        { label: "Vit D", val: `${t.vitamin_d_mcg ?? 0} mcg` },
      ];
      document.getElementById("nutrition-totals").innerHTML = boxes.map(b => `
        <div class="stat-box">
          <div class="stat-label">${b.label}</div>
          <div class="stat-val" style="font-size: 1.1rem;">${b.val}</div>
        </div>
      `).join("");

      const entries = data.entries || [];
      const listEl = document.getElementById("food-list");
      if (!entries.length) {
        listEl.textContent = "No food logged yet.";
        return;
      }
      listEl.innerHTML = entries.map(f => `
        <div class="food-item">
          <div>
            <strong>${f.food_name}</strong> <span class="muted">(${f.meal_type} • ${String(f.logged_at || "").slice(0, 16).replace("T", " ")})</span><br/>
            <span class="muted">Macros: ${f.calories} kcal | P ${f.protein_g}g | C ${f.carbs_g}g | F ${f.fat_g}g | Fib ${f.fiber_g}g</span><br/>
            <span class="muted">Micros: Na ${f.sodium_mg}mg | K ${f.potassium_mg}mg | Fe ${f.iron_mg}mg | VitC ${f.vitamin_c_mg}mg | VitD ${f.vitamin_d_mcg}mcg</span>
            ${f.notes ? `<div>${f.notes}</div>` : ""}
          </div>
          <button type="button" class="danger" onclick="deleteFood(${f.id})">Delete</button>
        </div>
      `).join("");
    }

    async function loadFood() {
      const res = await fetch("api/food");
      const data = await res.json();
      renderNutrition(data);
    }

    document.getElementById("food-form").addEventListener("submit", async (ev) => {
      ev.preventDefault();
      const body = {
        food_name: document.getElementById("f-name").value.trim(),
        meal_type: document.getElementById("f-meal").value,
        calories: Number(document.getElementById("f-cal").value || 0),
        protein_g: Number(document.getElementById("f-pro").value || 0),
        carbs_g: Number(document.getElementById("f-carb").value || 0),
        fat_g: Number(document.getElementById("f-fat").value || 0),
        fiber_g: Number(document.getElementById("f-fib").value || 0),
        sodium_mg: Number(document.getElementById("f-sod").value || 0),
        potassium_mg: Number(document.getElementById("f-pot").value || 0),
        iron_mg: Number(document.getElementById("f-iron").value || 0),
        vitamin_c_mg: Number(document.getElementById("f-vitc").value || 0),
        vitamin_d_mcg: Number(document.getElementById("f-vitd").value || 0),
        notes: document.getElementById("f-notes").value.trim(),
      };
      const res = await fetch("api/food", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify(body),
      });
      if (res.ok) {
        document.getElementById("f-name").value = "";
        document.getElementById("f-notes").value = "";
        ["f-cal","f-pro","f-carb","f-fat","f-fib","f-sod","f-pot","f-iron","f-vitc","f-vitd"].forEach(id => {
          document.getElementById(id).value = "0";
        });
        await loadFood();
      }
    });

    async function deleteFood(id) {
      const res = await fetch(`api/food/${id}`, { method: "DELETE" });
      if (res.ok) {
        await loadFood();
      }
    }

    async function refreshTelemetry() {
      const statusEl = document.getElementById("sync-status");
      try {
        const res = await fetch("api/telemetry?record=true");
        const data = await res.json();
        renderStatsGrid(data.metrics || {}, data.ordered_keys || []);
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
      await loadFood();
      await loadWorkouts();
      setInterval(refreshAll, 15000);
    })();
  </script>
</body>
</html>
"""
