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
            CREATE TABLE IF NOT EXISTS workout_sets (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                workout_id INTEGER NOT NULL,
                exercise_name TEXT NOT NULL,
                set_number INTEGER NOT NULL,
                set_type TEXT DEFAULT 'Working',
                target_reps INTEGER,
                target_weight REAL,
                actual_reps INTEGER,
                actual_weight REAL,
                rest_sec INTEGER DEFAULT 90,
                completed INTEGER DEFAULT 1,
                logged_at TEXT NOT NULL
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

        # Equipment & Plates inventory
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS gym_equipment (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                name TEXT NOT NULL UNIQUE,
                category TEXT DEFAULT 'Equipment',
                bar_weight REAL DEFAULT 0,
                notes TEXT DEFAULT ''
            )
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS gym_plates (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                weight REAL NOT NULL UNIQUE,
                quantity INTEGER NOT NULL DEFAULT 0,
                unit TEXT DEFAULT 'kg'
            )
            """
        )

        # Exercise Library
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS exercise_library (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                name TEXT NOT NULL UNIQUE,
                muscle_group TEXT DEFAULT 'Full Body',
                equipment_required TEXT DEFAULT '[]',
                uses_plates INTEGER NOT NULL DEFAULT 0,
                bar_weight REAL NOT NULL DEFAULT 0,
                default_rest_sec INTEGER NOT NULL DEFAULT 90,
                notes TEXT DEFAULT ''
            )
            """
        )

        # Workout Templates & Planned Exercises
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS workout_templates (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                name TEXT NOT NULL,
                split_tag TEXT DEFAULT 'General',
                notes TEXT DEFAULT '',
                created_by TEXT DEFAULT 'user',
                created_at TEXT NOT NULL
            )
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS workout_template_exercises (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                template_id INTEGER NOT NULL,
                sort_order INTEGER NOT NULL DEFAULT 0,
                superset_group TEXT DEFAULT '',
                exercise_id INTEGER,
                exercise_name TEXT NOT NULL,
                sets_count INTEGER NOT NULL DEFAULT 3,
                target_reps INTEGER NOT NULL DEFAULT 10,
                target_weight REAL NOT NULL DEFAULT 0,
                set_type TEXT DEFAULT 'Working',
                rest_sec INTEGER NOT NULL DEFAULT 90,
                notes TEXT DEFAULT ''
            )
            """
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

        # Seed starter equipment, plates, and exercises if empty
        eq_count = conn.execute("SELECT COUNT(*) AS c FROM gym_equipment").fetchone()["c"]
        if eq_count == 0:
            starter_eq = [
                ("Olympic Barbell", "Barbell", 20.0, "Standard 20kg barbell"),
                ("Adjustable Bench", "Bench", 0.0, "Flat / Incline"),
                ("Power Rack", "Rack", 0.0, "Squat & bench safety rack"),
                ("Dumbbells", "Free Weights", 0.0, "Adjustable or fixed pairs"),
                ("Pull-Up Bar", "Bodyweight", 0.0, ""),
                ("Rowing Machine", "Cardio", 0.0, ""),
            ]
            conn.executemany(
                "INSERT INTO gym_equipment (name, category, bar_weight, notes) VALUES (?, ?, ?, ?)",
                starter_eq,
            )

        pl_count = conn.execute("SELECT COUNT(*) AS c FROM gym_plates").fetchone()["c"]
        if pl_count == 0:
            starter_plates = [
                (20.0, 2, "kg"),
                (15.0, 2, "kg"),
                (10.0, 2, "kg"),
                (5.0, 4, "kg"),
                (2.5, 4, "kg"),
                (1.25, 4, "kg"),
            ]
            conn.executemany(
                "INSERT INTO gym_plates (weight, quantity, unit) VALUES (?, ?, ?)",
                starter_plates,
            )

        ex_count = conn.execute("SELECT COUNT(*) AS c FROM exercise_library").fetchone()["c"]
        if ex_count == 0:
            starter_ex = [
                ("Barbell Bench Press", "Chest", json.dumps(["Olympic Barbell", "Adjustable Bench", "Power Rack"]), 1, 20.0, 120, ""),
                ("Barbell Back Squat", "Legs", json.dumps(["Olympic Barbell", "Power Rack"]), 1, 20.0, 150, ""),
                ("Barbell Deadlift", "Back / Posterior", json.dumps(["Olympic Barbell"]), 1, 20.0, 150, ""),
                ("Barbell Bent-Over Row", "Back", json.dumps(["Olympic Barbell"]), 1, 20.0, 90, ""),
                ("Overhead Barbell Press", "Shoulders", json.dumps(["Olympic Barbell", "Power Rack"]), 1, 20.0, 120, ""),
                ("Dumbbell Incline Press", "Chest", json.dumps(["Dumbbells", "Adjustable Bench"]), 0, 0.0, 90, ""),
                ("Pull-Ups", "Back", json.dumps(["Pull-Up Bar"]), 0, 0.0, 90, ""),
                ("Rowing Ergometer Intervals", "Cardio", json.dumps(["Rowing Machine"]), 0, 0.0, 60, ""),
            ]
            conn.executemany(
                """
                INSERT INTO exercise_library
                    (name, muscle_group, equipment_required, uses_plates, bar_weight, default_rest_sec, notes)
                VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                starter_ex,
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


def calculate_plate_loadout(
    target_weight: float,
    bar_weight: float,
    plates_rows: list[dict[str, Any]],
) -> dict[str, Any]:
    """Calculates symmetric per-side plates from available inventory."""
    unit = plates_rows[0]["unit"] if plates_rows else "kg"
    if target_weight <= 0:
        return {
            "achievable": True,
            "target_weight": target_weight,
            "bar_weight": bar_weight,
            "achieved_weight": 0.0,
            "per_side": [],
            "remaining_diff": 0.0,
            "unit": unit,
            "note": "Bodyweight / no load",
        }
    if target_weight < bar_weight:
        return {
            "achievable": False,
            "target_weight": target_weight,
            "bar_weight": bar_weight,
            "achieved_weight": bar_weight,
            "per_side": [],
            "remaining_diff": round(bar_weight - target_weight, 2),
            "unit": unit,
            "note": f"Target ({target_weight}{unit}) is lighter than bar ({bar_weight}{unit})",
        }

    needed_total = round(target_weight - bar_weight, 4)
    needed_per_side = round(needed_total / 2.0, 4)

    sorted_plates = sorted(plates_rows, key=lambda p: float(p["weight"]), reverse=True)
    per_side: list[dict[str, Any]] = []
    remaining = needed_per_side

    for p in sorted_plates:
        w = float(p["weight"])
        qty = int(p["quantity"])
        pairs_available = qty // 2
        if w <= 0 or pairs_available <= 0:
            continue
        take = min(int((remaining + 1e-6) // w), pairs_available)
        if take > 0:
            per_side.append({"weight": w, "count": take})
            remaining = round(remaining - take * w, 4)

    achieved_side = sum(item["weight"] * item["count"] for item in per_side)
    achieved_total = round(bar_weight + achieved_side * 2.0, 2)
    achievable = abs(achieved_total - target_weight) < 0.01

    return {
        "achievable": achievable,
        "target_weight": target_weight,
        "bar_weight": bar_weight,
        "achieved_weight": achieved_total,
        "per_side": per_side,
        "remaining_diff": round(target_weight - achieved_total, 2),
        "unit": unit,
        "note": "Exact match" if achievable else f"Short by {round(target_weight - achieved_total, 2)}{unit} with current plates",
    }


def extract_json_object(raw_text: str) -> dict[str, Any]:
    cleaned = raw_text.strip()
    fence = re.search(r"```(?:json)?\s*(\{.*?\})\s*```", cleaned, flags=re.DOTALL)
    if fence:
        cleaned = fence.group(1)
    else:
        start = cleaned.find("{")
        end = cleaned.rfind("}")
        if start != -1 and end != -1 and end > start:
            cleaned = cleaned[start : end + 1]
    return json.loads(cleaned)


# ---------------- Pydantic Models ----------------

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


class EquipmentCreate(BaseModel):
    name: str = Field(..., min_length=1, max_length=80)
    category: str = Field(default="Equipment", max_length=40)
    bar_weight: float = Field(default=0.0, ge=0)
    notes: str = Field(default="", max_length=200)


class PlateUpsert(BaseModel):
    weight: float = Field(..., gt=0)
    quantity: int = Field(..., ge=0, le=100)
    unit: str = Field(default="kg", max_length=10)


class ExerciseCreate(BaseModel):
    name: str = Field(..., min_length=1, max_length=100)
    muscle_group: str = Field(default="Full Body", max_length=50)
    equipment_required: list[str] = Field(default_factory=list)
    uses_plates: bool = False
    bar_weight: float = Field(default=0.0, ge=0)
    default_rest_sec: int = Field(default=90, ge=0, le=900)
    notes: str = Field(default="", max_length=300)


class TemplateExerciseItem(BaseModel):
    sort_order: int = 0
    superset_group: str = ""
    exercise_id: int | None = None
    exercise_name: str = Field(..., min_length=1, max_length=100)
    sets_count: int = Field(default=3, ge=1, le=30)
    target_reps: int = Field(default=10, ge=1, le=200)
    target_weight: float = Field(default=0.0, ge=0)
    set_type: str = Field(default="Working", max_length=30)
    rest_sec: int = Field(default=90, ge=0, le=900)
    notes: str = Field(default="", max_length=300)


class WorkoutTemplateCreate(BaseModel):
    name: str = Field(..., min_length=1, max_length=120)
    split_tag: str = Field(default="General", max_length=50)
    notes: str = Field(default="", max_length=1000)
    created_by: str = Field(default="user", max_length=30)
    exercises: list[TemplateExerciseItem] = Field(default_factory=list)


class WorkoutSetItem(BaseModel):
    exercise_name: str = Field(..., min_length=1, max_length=100)
    set_number: int = Field(..., ge=1)
    set_type: str = Field(default="Working", max_length=30)
    target_reps: int | None = None
    target_weight: float | None = None
    actual_reps: int | None = None
    actual_weight: float | None = None
    rest_sec: int = Field(default=90, ge=0)
    completed: bool = True


class WorkoutCreate(BaseModel):
    title: str = Field(..., min_length=1, max_length=120)
    notes: str = Field(default="", max_length=2000)
    hr_start: int | None = None
    hr_peak: int | None = None
    hr_avg: int | None = None
    extra_entities: list[str] = Field(default_factory=list)
    sets: list[WorkoutSetItem] = Field(default_factory=list)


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


class CoachGeneratePlanRequest(BaseModel):
    goal: str = Field(..., min_length=1, max_length=1000)
    split_tag: str = Field(default="AI Generated", max_length=50)
    save_to_db: bool = True


# ---------------- Core & Settings Endpoints ----------------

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


# ---------------- Equipment, Plates & Exercise Library ----------------

@app.get("/api/equipment")
def list_equipment() -> dict[str, Any]:
    with get_conn() as conn:
        eq = [
            dict(r)
            for r in conn.execute(
                "SELECT * FROM gym_equipment ORDER BY category ASC, name ASC"
            ).fetchall()
        ]
        plates = [
            dict(r)
            for r in conn.execute(
                "SELECT * FROM gym_plates ORDER BY weight DESC"
            ).fetchall()
        ]
    return {"equipment": eq, "plates": plates}


@app.post("/api/equipment")
def add_equipment(payload: EquipmentCreate) -> dict[str, Any]:
    with get_conn() as conn:
        try:
            cur = conn.execute(
                "INSERT INTO gym_equipment (name, category, bar_weight, notes) VALUES (?, ?, ?, ?)",
                (
                    payload.name.strip(),
                    payload.category.strip() or "Equipment",
                    float(payload.bar_weight),
                    payload.notes.strip(),
                ),
            )
            conn.commit()
            return {"id": cur.lastrowid, "name": payload.name.strip()}
        except sqlite3.IntegrityError as exc:
            raise HTTPException(status_code=409, detail="Equipment item already exists.") from exc


@app.delete("/api/equipment/{eq_id}")
def delete_equipment(eq_id: int) -> dict[str, Any]:
    with get_conn() as conn:
        cur = conn.execute("DELETE FROM gym_equipment WHERE id = ?", (eq_id,))
        conn.commit()
        if cur.rowcount == 0:
            raise HTTPException(status_code=404, detail="Equipment not found.")
    return {"deleted": eq_id}


@app.post("/api/plates")
def upsert_plate(payload: PlateUpsert) -> dict[str, Any]:
    w = round(float(payload.weight), 3)
    with get_conn() as conn:
        existing = conn.execute(
            "SELECT id FROM gym_plates WHERE weight = ?", (w,)
        ).fetchone()
        if existing:
            conn.execute(
                "UPDATE gym_plates SET quantity = ?, unit = ? WHERE id = ?",
                (int(payload.quantity), payload.unit.strip() or "kg", existing["id"]),
            )
        else:
            conn.execute(
                "INSERT INTO gym_plates (weight, quantity, unit) VALUES (?, ?, ?)",
                (w, int(payload.quantity), payload.unit.strip() or "kg"),
            )
        conn.commit()
    return {"weight": w, "quantity": payload.quantity}


@app.delete("/api/plates/{plate_id}")
def delete_plate(plate_id: int) -> dict[str, Any]:
    with get_conn() as conn:
        cur = conn.execute("DELETE FROM gym_plates WHERE id = ?", (plate_id,))
        conn.commit()
        if cur.rowcount == 0:
            raise HTTPException(status_code=404, detail="Plate not found.")
    return {"deleted": plate_id}


@app.get("/api/plates/calculate")
def api_calculate_plates(target_weight: float, bar_weight: float = 20.0) -> dict[str, Any]:
    with get_conn() as conn:
        plates = [
            dict(r)
            for r in conn.execute("SELECT * FROM gym_plates ORDER BY weight DESC").fetchall()
        ]
    return calculate_plate_loadout(target_weight, bar_weight, plates)


@app.get("/api/exercises")
def list_exercises() -> list[dict[str, Any]]:
    with get_conn() as conn:
        rows = conn.execute(
            "SELECT * FROM exercise_library ORDER BY muscle_group ASC, name ASC"
        ).fetchall()
        last_sets = {
            r["exercise_name"]: dict(r)
            for r in conn.execute(
                """
                SELECT exercise_name, actual_weight, actual_reps, logged_at
                FROM workout_sets
                WHERE id IN (
                    SELECT MAX(id) FROM workout_sets WHERE completed = 1 GROUP BY exercise_name
                )
                """
            ).fetchall()
        }
    out: list[dict[str, Any]] = []
    for r in rows:
        item = dict(r)
        try:
            item["equipment_required"] = json.loads(item.get("equipment_required") or "[]")
        except json.JSONDecodeError:
            item["equipment_required"] = []
        item["last_logged"] = last_sets.get(item["name"])
        out.append(item)
    return out


@app.post("/api/exercises")
def create_exercise(payload: ExerciseCreate) -> dict[str, Any]:
    eq_list = [e.strip() for e in payload.equipment_required if e.strip()]
    with get_conn() as conn:
        try:
            cur = conn.execute(
                """
                INSERT INTO exercise_library
                    (name, muscle_group, equipment_required, uses_plates, bar_weight, default_rest_sec, notes)
                VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    payload.name.strip(),
                    payload.muscle_group.strip() or "Full Body",
                    json.dumps(eq_list),
                    1 if payload.uses_plates else 0,
                    float(payload.bar_weight) if payload.uses_plates else 0.0,
                    int(payload.default_rest_sec),
                    payload.notes.strip(),
                ),
            )
            conn.commit()
            return {"id": cur.lastrowid, "name": payload.name.strip()}
        except sqlite3.IntegrityError as exc:
            raise HTTPException(status_code=409, detail="Exercise already exists in library.") from exc


@app.delete("/api/exercises/{ex_id}")
def delete_exercise(ex_id: int) -> dict[str, Any]:
    with get_conn() as conn:
        cur = conn.execute("DELETE FROM exercise_library WHERE id = ?", (ex_id,))
        conn.commit()
        if cur.rowcount == 0:
            raise HTTPException(status_code=404, detail="Exercise not found.")
    return {"deleted": ex_id}


# ---------------- Workout Templates (Builder) ----------------

def serialize_template(conn: sqlite3.Connection, tpl_row: sqlite3.Row) -> dict[str, Any]:
    tpl = dict(tpl_row)
    ex_rows = conn.execute(
        """
        SELECT wte.*, el.uses_plates, el.bar_weight, el.equipment_required
        FROM workout_template_exercises wte
        LEFT JOIN exercise_library el
            ON (wte.exercise_id = el.id OR LOWER(wte.exercise_name) = LOWER(el.name))
        WHERE wte.template_id = ?
        ORDER BY wte.sort_order ASC, wte.id ASC
        """,
        (tpl["id"],),
    ).fetchall()
    plates = [
        dict(r)
        for r in conn.execute("SELECT * FROM gym_plates ORDER BY weight DESC").fetchall()
    ]
    exercises: list[dict[str, Any]] = []
    for er in ex_rows:
        item = dict(er)
        try:
            item["equipment_required"] = json.loads(item.get("equipment_required") or "[]")
        except json.JSONDecodeError:
            item["equipment_required"] = []
        if item.get("uses_plates"):
            item["plate_loadout"] = calculate_plate_loadout(
                float(item.get("target_weight") or 0),
                float(item.get("bar_weight") or 20.0),
                plates,
            )
        else:
            item["plate_loadout"] = None
        exercises.append(item)
    tpl["exercises"] = exercises
    return tpl


@app.get("/api/templates")
def list_templates() -> list[dict[str, Any]]:
    with get_conn() as conn:
        tpl_rows = conn.execute(
            "SELECT * FROM workout_templates ORDER BY id DESC"
        ).fetchall()
        return [serialize_template(conn, r) for r in tpl_rows]


@app.post("/api/templates")
def create_template(payload: WorkoutTemplateCreate) -> dict[str, Any]:
    if not payload.exercises:
        raise HTTPException(status_code=400, detail="Add at least one exercise to the workout plan.")
    now_iso = datetime.now(timezone.utc).isoformat()
    with get_conn() as conn:
        cur = conn.execute(
            """
            INSERT INTO workout_templates (name, split_tag, notes, created_by, created_at)
            VALUES (?, ?, ?, ?, ?)
            """,
            (
                payload.name.strip(),
                payload.split_tag.strip() or "General",
                payload.notes.strip(),
                payload.created_by.strip() or "user",
                now_iso,
            ),
        )
        tpl_id = cur.lastrowid
        for idx, ex in enumerate(payload.exercises):
            conn.execute(
                """
                INSERT INTO workout_template_exercises (
                    template_id, sort_order, superset_group, exercise_id, exercise_name,
                    sets_count, target_reps, target_weight, set_type, rest_sec, notes
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    tpl_id,
                    idx,
                    ex.superset_group.strip(),
                    ex.exercise_id,
                    ex.exercise_name.strip(),
                    int(ex.sets_count),
                    int(ex.target_reps),
                    float(ex.target_weight),
                    ex.set_type.strip() or "Working",
                    int(ex.rest_sec),
                    ex.notes.strip(),
                ),
            )
        conn.commit()
        row = conn.execute(
            "SELECT * FROM workout_templates WHERE id = ?", (tpl_id,)
        ).fetchone()
        return serialize_template(conn, row)


@app.delete("/api/templates/{tpl_id}")
def delete_template(tpl_id: int) -> dict[str, Any]:
    with get_conn() as conn:
        conn.execute("DELETE FROM workout_template_exercises WHERE template_id = ?", (tpl_id,))
        cur = conn.execute("DELETE FROM workout_templates WHERE id = ?", (tpl_id,))
        conn.commit()
        if cur.rowcount == 0:
            raise HTTPException(status_code=404, detail="Template not found.")
    return {"deleted": tpl_id}


# ---------------- Food Log ----------------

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


# ---------------- Logged Workouts & Sets ----------------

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
            sets_rows = conn.execute(
                "SELECT * FROM workout_sets WHERE workout_id = ? ORDER BY id ASC",
                (item["id"],),
            ).fetchall()
            item["sets"] = [dict(s) for s in sets_rows]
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
        workout_id = cur.lastrowid

        for s in payload.sets:
            conn.execute(
                """
                INSERT INTO workout_sets (
                    workout_id, exercise_name, set_number, set_type,
                    target_reps, target_weight, actual_reps, actual_weight,
                    rest_sec, completed, logged_at
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    workout_id,
                    s.exercise_name.strip(),
                    int(s.set_number),
                    s.set_type.strip() or "Working",
                    s.target_reps,
                    s.target_weight,
                    s.actual_reps,
                    s.actual_weight,
                    int(s.rest_sec),
                    1 if s.completed else 0,
                    now_iso,
                ),
            )
        conn.commit()

    return {
        "id": workout_id,
        "title": payload.title.strip(),
        "hr_start": hr_start,
        "sets_logged": len(payload.sets),
        "created_at": now_iso,
    }


# ---------------- AI Health Coach & AI Plan Builder ----------------

def build_coach_context(include_recent_workouts: int = 5) -> dict[str, Any]:
    recent_workouts: list[dict[str, Any]] = []
    with get_conn() as conn:
        if include_recent_workouts > 0:
            rows = conn.execute(
                "SELECT id, title, notes, hr_start, hr_peak, hr_avg, created_at "
                "FROM workouts ORDER BY id DESC LIMIT ?",
                (include_recent_workouts,),
            ).fetchall()
            for r in rows:
                w = dict(r)
                w["sets"] = [
                    dict(s)
                    for s in conn.execute(
                        "SELECT exercise_name, set_number, set_type, actual_reps, actual_weight "
                        "FROM workout_sets WHERE workout_id = ? AND completed = 1",
                        (w["id"],),
                    ).fetchall()
                ]
                recent_workouts.append(w)

        today_prefix = datetime.now(timezone.utc).strftime("%Y-%m-%d")
        food_today = dict(
            conn.execute(
                """
                SELECT
                    COALESCE(SUM(calories), 0) AS calories,
                    COALESCE(SUM(protein_g), 0) AS protein_g,
                    COALESCE(SUM(carbs_g), 0) AS carbs_g,
                    COALESCE(SUM(fat_g), 0) AS fat_g,
                    COALESCE(SUM(fiber_g), 0) AS fiber_g
                FROM food_logs WHERE logged_at LIKE ?
                """,
                (f"{today_prefix}%",),
            ).fetchone()
        )
        equipment = [
            dict(r)
            for r in conn.execute("SELECT name, category, bar_weight FROM gym_equipment").fetchall()
        ]
        plates = [
            dict(r)
            for r in conn.execute("SELECT weight, quantity, unit FROM gym_plates ORDER BY weight DESC").fetchall()
        ]
        exercises = [
            dict(r)
            for r in conn.execute(
                "SELECT id, name, muscle_group, uses_plates, bar_weight, default_rest_sec FROM exercise_library"
            ).fetchall()
        ]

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
                "state": st.get("state"),
                "unit": st.get("attributes", {}).get("unit_of_measurement") or cfg["unit_hint"],
            }
        except HTTPException:
            latest_metrics[key] = {"label": cfg["label"], "state": "unavailable"}

    return {
        "latest_metrics": latest_metrics,
        "recent_workouts": recent_workouts,
        "nutrition_today": food_today,
        "available_equipment": equipment,
        "available_plates": plates,
        "exercise_library": exercises,
    }


def call_ha_conversation(text: str, conversation_id: str | None = None) -> dict[str, Any]:
    if not HA_TOKEN:
        raise HTTPException(
            status_code=500,
            detail="Missing SUPERVISOR_TOKEN or HA_TOKEN for Conversation API.",
        )
    ha_body: dict[str, Any] = {
        "text": text,
        "agent_id": CONVERSATION_AGENT,
    }
    if conversation_id:
        ha_body["conversation_id"] = conversation_id

    try:
        resp = requests.post(
            f"{HA_URL}/conversation/process",
            headers=ha_headers(),
            json=ha_body,
            timeout=60,
        )
        resp.raise_for_status()
        return resp.json()
    except requests.RequestException as exc:
        raise HTTPException(
            status_code=502,
            detail=f"Failed to reach Home Assistant conversation agent: {exc}",
        ) from exc


@app.post("/api/coach")
def ask_coach(req: CoachRequest) -> dict[str, Any]:
    context_payload = build_coach_context(req.include_recent_workouts)
    prompt_text = (
        "You are a concise, practical strength, nutrition, and health coach. "
        f"Context (metrics, workouts, food, equipment/plates, exercise library): {json.dumps(context_payload)}\n\n"
        f"User question/request: {req.prompt}"
    )
    data = call_ha_conversation(prompt_text, req.conversation_id)
    speech = (
        data.get("response", {})
        .get("speech", {})
        .get("plain", {})
        .get("speech")
    )
    return {
        "reply": speech or json.dumps(data),
        "conversation_id": data.get("conversation_id"),
        "agent_id": CONVERSATION_AGENT,
    }


@app.post("/api/coach/generate-plan")
def coach_generate_plan(req: CoachGeneratePlanRequest) -> dict[str, Any]:
    context_payload = build_coach_context(include_recent_workouts=5)
    schema_hint = {
        "name": "Upper Body Strength A",
        "split_tag": req.split_tag,
        "notes": "Focus on controlled eccentric and progressive overload",
        "exercises": [
            {
                "exercise_name": "Barbell Bench Press",
                "superset_group": "",
                "sets_count": 4,
                "target_reps": 8,
                "target_weight": 60,
                "set_type": "Working",
                "rest_sec": 120,
                "notes": "",
            }
        ],
    }
    prompt_text = (
        "You are an expert strength & conditioning coach. Build a tailored workout plan using ONLY "
        "the user's available equipment, plates (respecting achievable bar+plate weights), and preferring "
        "exercises from their exercise_library when appropriate. "
        "Return ONLY valid JSON with no markdown or extra commentary matching this exact structure: "
        f"{json.dumps(schema_hint)}\n\n"
        f"User context: {json.dumps(context_payload)}\n\n"
        f"Workout goal / request: {req.goal}"
    )
    data = call_ha_conversation(prompt_text)
    speech = (
        data.get("response", {})
        .get("speech", {})
        .get("plain", {})
        .get("speech")
        or ""
    )
    try:
        plan_json = extract_json_object(speech)
    except Exception as exc:
        raise HTTPException(
            status_code=502,
            detail=f"AI coach returned non-JSON plan output. Raw reply: {speech[:400]}",
        ) from exc

    raw_exercises = plan_json.get("exercises") or []
    if not isinstance(raw_exercises, list) or not raw_exercises:
        raise HTTPException(
            status_code=502,
            detail="AI coach plan did not include any exercises.",
        )

    with get_conn() as conn:
        lib_map = {
            r["name"].lower(): dict(r)
            for r in conn.execute("SELECT * FROM exercise_library").fetchall()
        }

    items: list[TemplateExerciseItem] = []
    for idx, ex in enumerate(raw_exercises):
        ex_name = str(ex.get("exercise_name") or "").strip()
        if not ex_name:
            continue
        matched = lib_map.get(ex_name.lower())
        items.append(
            TemplateExerciseItem(
                sort_order=idx,
                superset_group=str(ex.get("superset_group") or "").strip(),
                exercise_id=matched["id"] if matched else None,
                exercise_name=matched["name"] if matched else ex_name,
                sets_count=max(1, min(20, int(ex.get("sets_count") or 3))),
                target_reps=max(1, min(100, int(ex.get("target_reps") or 10))),
                target_weight=max(0.0, float(ex.get("target_weight") or 0.0)),
                set_type=str(ex.get("set_type") or "Working").strip(),
                rest_sec=max(0, min(600, int(ex.get("rest_sec") or 90))),
                notes=str(ex.get("notes") or "").strip(),
            )
        )

    tpl_payload = WorkoutTemplateCreate(
        name=str(plan_json.get("name") or "AI Coach Workout Plan").strip(),
        split_tag=str(plan_json.get("split_tag") or req.split_tag).strip(),
        notes=str(plan_json.get("notes") or "").strip(),
        created_by="ai_coach",
        exercises=items,
    )

    if req.save_to_db:
        saved = create_template(tpl_payload)
        return {"saved": True, "template": saved}

    return {"saved": False, "draft": tpl_payload.model_dump()}


# ---------------- Web UI ----------------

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
      --ok: #22c55e;
      --warn: #eab308;
    }
    body {
      font-family: system-ui, -apple-system, sans-serif;
      margin: 0;
      padding: 16px;
      background: var(--bg);
      color: var(--text);
    }
    .container { max-width: 1240px; margin: 0 auto; }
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
    h3 { margin: 0 0 8px; font-size: 0.96rem; color: var(--text); }
    .tabs { display: flex; flex-wrap: wrap; gap: 8px; }
    .tab-btn {
      width: auto;
      margin-top: 0;
      padding: 8px 14px;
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
      grid-template-columns: repeat(auto-fit, minmax(330px, 1fr));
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
      grid-template-columns: repeat(auto-fit, minmax(140px, 1fr));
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
    button.small {
      width: auto;
      padding: 5px 10px;
      margin-top: 0;
      font-size: 0.82rem;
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
    .badge {
      display: inline-block;
      padding: 2px 8px;
      border-radius: 999px;
      font-size: 0.75rem;
      font-weight: 600;
      background: var(--accent-soft);
      color: #fdba74;
      border: 1px solid rgba(249, 115, 22, 0.35);
    }
    .badge.ok { background: rgba(34, 197, 94, 0.14); color: #86efac; border-color: rgba(34, 197, 94, 0.35); }
    .badge.warn { background: rgba(234, 179, 8, 0.14); color: #fde047; border-color: rgba(234, 179, 8, 0.35); }
    .log-item { border-bottom: 1px solid var(--border); padding: 10px 0; font-size: 0.9rem; }
    .food-item, .list-row {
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
    .row-4 { display: grid; grid-template-columns: repeat(4, 1fr); gap: 8px; }
    .set-table { width: 100%; border-collapse: collapse; margin-top: 8px; font-size: 0.88rem; }
    .set-table th, .set-table td { border-bottom: 1px solid var(--border); padding: 6px; text-align: left; }
    .set-table input { margin-top: 0; padding: 5px 7px; }
    .timer-banner {
      display: flex;
      flex-wrap: wrap;
      align-items: center;
      justify-content: space-between;
      gap: 10px;
      background: var(--surface-2);
      border: 1px solid var(--accent);
      border-radius: 8px;
      padding: 10px 14px;
      margin-bottom: 14px;
    }
    .timer-clock { font-size: 1.5rem; font-weight: 700; color: var(--accent); }
    .eq-checks { display: flex; flex-wrap: wrap; gap: 8px; margin-top: 6px; }
    .eq-chip {
      display: inline-flex;
      align-items: center;
      gap: 5px;
      background: var(--surface-2);
      border: 1px solid var(--border);
      border-radius: 6px;
      padding: 4px 8px;
      font-size: 0.82rem;
    }
    .eq-chip input { width: auto; margin: 0; }
  </style>
</head>
<body>
  <div class="container">
    <div class="topbar">
      <h1>Health <span>Assistant</span></h1>
      <div class="tabs">
        <button type="button" class="tab-btn active" id="tab-dashboard" onclick="switchTab('dashboard')">Dashboard</button>
        <button type="button" class="tab-btn" id="tab-builder" onclick="switchTab('builder')">Workout Builder</button>
        <button type="button" class="tab-btn" id="tab-live" onclick="switchTab('live')">Live Tracker</button>
        <button type="button" class="tab-btn" id="tab-settings" onclick="switchTab('settings')">Settings</button>
      </div>
    </div>

    <!-- ==================== DASHBOARD TAB ==================== -->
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
          <h2>AI Health Coach</h2>
          <label>Ask Your Coach</label>
          <textarea id="coach-prompt" rows="3" placeholder="Review my latest metrics, macros/micros, equipment, and workouts."></textarea>
          <button type="button" onclick="askCoach()">Ask Coach</button>
          <div class="coach-box" id="coach-reply">Coach response will appear here...</div>
        </div>

        <div class="card">
          <h2>Recent Completed Sessions</h2>
          <div id="workout-list" class="muted">Loading...</div>
        </div>
      </div>
    </div>

    <!-- ==================== WORKOUT BUILDER TAB ==================== -->
    <div id="view-builder" class="view">
      <div class="grid">
        <div class="card">
          <h2>AI Coach Workout Generator</h2>
          <div class="muted">Uses your available gym equipment, plates, exercise library, and recent training history to generate and save a plan.</div>
          <label>Workout Goal / Focus</label>
          <textarea id="ai-plan-goal" rows="3" placeholder="e.g. 45-minute upper body hypertrophy session using my barbell and dumbbells, progressing bench press from last week."></textarea>
          <label>Split Tag</label>
          <input id="ai-plan-tag" placeholder="e.g. Upper Body, Push, Pull, Full Body" value="AI Plan" />
          <button type="button" onclick="generateAiPlan()">Generate &amp; Save Workout Plan</button>
          <div class="muted" id="ai-plan-msg" style="margin-top: 8px;"></div>
        </div>

        <div class="card">
          <h2>Manual Workout Plan Builder</h2>
          <div class="row-2">
            <div>
              <label>Plan Name</label>
              <input id="tpl-name" placeholder="e.g. Garage Push Day A" />
            </div>
            <div>
              <label>Split Tag</label>
              <input id="tpl-tag" placeholder="Push / Pull / Legs" value="Strength" />
            </div>
          </div>
          <label>Plan Notes (optional)</label>
          <input id="tpl-notes" placeholder="Warm-up notes or focus cues" />

          <div style="border-top: 1px solid var(--border); margin-top: 12px; padding-top: 10px;">
            <h3>Add Exercise to Plan</h3>
            <label>Choose from Exercise Library</label>
            <select id="builder-ex-select" onchange="onBuilderExerciseSelect()"></select>
            <div class="row-4">
              <div>
                <label>Sets</label>
                <input id="b-sets" type="number" value="3" min="1" />
              </div>
              <div>
                <label>Reps</label>
                <input id="b-reps" type="number" value="8" min="1" />
              </div>
              <div>
                <label>Target Weight</label>
                <input id="b-weight" type="number" step="0.5" value="20" min="0" oninput="previewBuilderPlates()" />
              </div>
              <div>
                <label>Rest (sec)</label>
                <input id="b-rest" type="number" value="90" min="0" />
              </div>
            </div>
            <div class="row-2">
              <div>
                <label>Set Type</label>
                <select id="b-set-type">
                  <option value="Working">Working</option>
                  <option value="Warm-up">Warm-up</option>
                  <option value="Drop Set">Drop Set</option>
                  <option value="AMRAP">AMRAP</option>
                </select>
              </div>
              <div>
                <label>Superset Group (optional)</label>
                <input id="b-superset" placeholder="e.g. A1, A2" />
              </div>
            </div>
            <div id="builder-plate-preview" class="muted" style="margin-top: 8px;"></div>
            <button type="button" class="secondary" onclick="addExerciseToDraft()">+ Add Exercise to Plan</button>
          </div>

          <div id="draft-exercises-list" style="margin-top: 12px;"></div>
          <button type="button" onclick="saveManualTemplate()">Save Workout Plan</button>
          <div class="muted" id="tpl-save-msg" style="margin-top: 6px;"></div>
        </div>
      </div>

      <div class="card" style="margin-bottom: 16px;">
        <h2>Saved Workout Plans</h2>
        <div class="muted">Click <strong>Start Live Workout</strong> on any plan to load its sets and plate math into the Live Tracker.</div>
        <div id="templates-list" style="margin-top: 10px;"></div>
      </div>

      <div class="grid">
        <div class="card">
          <h2>Exercise Library</h2>
          <div class="muted">Add custom exercises and link required equipment and plate loading.</div>
          <form id="exercise-lib-form">
            <div class="row-2">
              <div>
                <label>Exercise Name</label>
                <input id="ex-name" placeholder="e.g. Incline Barbell Press" required />
              </div>
              <div>
                <label>Muscle Group</label>
                <input id="ex-muscle" placeholder="Chest / Back / Legs" value="Full Body" />
              </div>
            </div>
            <div class="row-3">
              <div>
                <label>Uses Plates?</label>
                <select id="ex-uses-plates">
                  <option value="1">Yes (Bar + Plates)</option>
                  <option value="0">No</option>
                </select>
              </div>
              <div>
                <label>Bar Weight</label>
                <input id="ex-bar-weight" type="number" step="0.5" value="20" />
              </div>
              <div>
                <label>Default Rest (s)</label>
                <input id="ex-rest" type="number" value="90" />
              </div>
            </div>
            <label>Equipment Required</label>
            <div class="eq-checks" id="ex-eq-checkboxes"></div>
            <button type="submit">Add to Exercise Library</button>
          </form>
          <div id="exercise-library-list" style="margin-top: 12px;"></div>
        </div>

        <div class="card">
          <h2>Gym Equipment &amp; Plates Inventory</h2>
          <div class="muted">Manage your equipment and plate counts so the builder and AI coach calculate exact plate loadouts.</div>
          <form id="equipment-form" style="margin-bottom: 12px;">
            <div class="row-3">
              <div>
                <label>Equipment Name</label>
                <input id="eq-name" placeholder="e.g. EZ Curl Bar" required />
              </div>
              <div>
                <label>Category</label>
                <input id="eq-cat" placeholder="Barbell / Rack" value="Equipment" />
              </div>
              <div>
                <label>Bar Weight (if bar)</label>
                <input id="eq-bar" type="number" step="0.5" value="0" />
              </div>
            </div>
            <button type="submit" class="secondary">+ Add Equipment</button>
          </form>
          <div id="equipment-list"></div>

          <h3 style="margin-top: 16px;">Weight Plates</h3>
          <form id="plate-form">
            <div class="row-3">
              <div>
                <label>Plate Weight</label>
                <input id="pl-weight" type="number" step="0.25" placeholder="20" required />
              </div>
              <div>
                <label>Total Plates Count</label>
                <input id="pl-qty" type="number" step="1" placeholder="2" required />
              </div>
              <div>
                <label>Unit</label>
                <select id="pl-unit">
                  <option value="kg">kg</option>
                  <option value="lb">lb</option>
                </select>
              </div>
            </div>
            <button type="submit" class="secondary">Save / Update Plate</button>
          </form>
          <div id="plates-list" style="margin-top: 10px;"></div>
        </div>
      </div>
    </div>

    <!-- ==================== LIVE TRACKER TAB ==================== -->
    <div id="view-live" class="view">
      <div class="timer-banner">
        <div>
          <div class="muted">Live Heart Rate</div>
          <div style="font-size: 1.4rem; font-weight: 700;" id="live-tab-hr">-- bpm</div>
        </div>
        <div>
          <div class="muted">Rest Countdown Timer</div>
          <div class="timer-clock" id="rest-timer-display">00:00</div>
        </div>
        <div style="display: flex; gap: 6px; flex-wrap: wrap;">
          <button type="button" class="small secondary" onclick="adjustRestTimer(-15)">-15s</button>
          <button type="button" class="small secondary" onclick="adjustRestTimer(15)">+15s</button>
          <button type="button" class="small secondary" onclick="startRestTimer(90)">90s</button>
          <button type="button" class="small danger" onclick="stopRestTimer()">Stop</button>
        </div>
      </div>

      <div class="card" style="margin-bottom: 16px;">
        <div class="row-2">
          <div>
            <label style="margin-top: 0;">Load Saved Plan</label>
            <div class="row-2" style="gap: 6px;">
              <select id="live-plan-select"></select>
              <button type="button" style="margin-top: 4px;" onclick="loadSelectedPlanIntoLive()">Load Plan</button>
            </div>
          </div>
          <div>
            <label style="margin-top: 0;">Session Title</label>
            <input id="live-session-title" placeholder="e.g. Garage Upper Body Session" />
          </div>
        </div>

        <div class="row-3" style="margin-top: 8px;">
          <div>
            <label>Quick-Add Exercise</label>
            <select id="live-add-ex-select"></select>
          </div>
          <div>
            <label>Sets × Reps @ Weight</label>
            <div class="row-3" style="gap: 4px;">
              <input id="live-add-sets" type="number" value="3" min="1" />
              <input id="live-add-reps" type="number" value="10" min="1" />
              <input id="live-add-weight" type="number" step="0.5" value="20" min="0" />
            </div>
          </div>
          <div>
            <label>&nbsp;</label>
            <button type="button" class="secondary" style="margin-top: 4px;" onclick="addAdHocExerciseToLive()">+ Add Exercise</button>
          </div>
        </div>
      </div>

      <div id="live-exercises-container"></div>

      <div class="card">
        <h2>Finish &amp; Save Workout</h2>
        <div class="row-3">
          <div>
            <label>Peak BPM (auto-tracked or manual)</label>
            <input id="live-hr-peak" type="number" placeholder="152" />
          </div>
          <div>
            <label>Avg BPM (optional)</label>
            <input id="live-hr-avg" type="number" placeholder="126" />
          </div>
          <div>
            <label>Extra HA Entities (optional)</label>
            <input id="live-extra-entities" placeholder="sensor.rower_distance" />
          </div>
        </div>
        <label>Session Notes</label>
        <textarea id="live-session-notes" rows="2" placeholder="How did the session feel?"></textarea>
        <button type="button" onclick="finishLiveWorkout()">Complete &amp; Save Workout</button>
        <div class="muted" id="live-save-msg" style="margin-top: 8px;"></div>
      </div>
    </div>

    <!-- ==================== SETTINGS TAB ==================== -->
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
    let equipmentInventory = [];
    let platesInventory = [];
    let exerciseLibrary = [];
    let savedTemplates = [];
    let draftPlanExercises = [];

    // Live workout state
    let liveBlocks = [];
    let liveHrStart = null;
    let liveHrPeak = null;
    let restRemaining = 0;
    let restInterval = null;

    function switchTab(tabName) {
      ["dashboard", "builder", "live", "settings"].forEach(t => {
        document.getElementById(`view-${t}`).classList.toggle("active", t === tabName);
        document.getElementById(`tab-${t}`).classList.toggle("active", t === tabName);
      });
    }

    // ---------- Client-side Plate Calculator (mirrors backend) ----------
    function calcPlatesClient(targetWeight, barWeight) {
      const unit = platesInventory.length ? platesInventory[0].unit : "kg";
      if (targetWeight <= 0) {
        return { achievable: true, text: "Bodyweight / no plates", perSide: [] };
      }
      if (targetWeight < barWeight) {
        return {
          achievable: false,
          text: `Target ${targetWeight}${unit} is below bar weight (${barWeight}${unit})`,
          perSide: [],
        };
      }
      let rem = Math.round(((targetWeight - barWeight) / 2) * 1000) / 1000;
      const perSide = [];
      const sorted = [...platesInventory].sort((a, b) => b.weight - a.weight);
      for (const p of sorted) {
        const pairs = Math.floor(p.quantity / 2);
        if (p.weight <= 0 || pairs <= 0) continue;
        const take = Math.min(Math.floor((rem + 1e-6) / p.weight), pairs);
        if (take > 0) {
          perSide.push(`${take}×${p.weight}${unit}`);
          rem = Math.round((rem - take * p.weight) * 1000) / 1000;
        }
      }
      const achieved = Math.round((barWeight + (targetWeight - barWeight - rem * 2)) * 100) / 100;
      const exact = Math.abs(achieved - targetWeight) < 0.01;
      const sideStr = perSide.length ? perSide.join(" + ") + " per side" : "Empty bar";
      return {
        achievable: exact,
        text: exact
          ? `Exact (${barWeight}${unit} bar + ${sideStr})`
          : `Short by ${Math.round((targetWeight - achieved) * 100) / 100}${unit} — closest ${achieved}${unit} (${sideStr})`,
      };
    }

    // ---------- Equipment, Plates & Exercise Library ----------
    async function loadEquipmentAndLibrary() {
      const [eqRes, exRes] = await Promise.all([
        fetch("api/equipment"),
        fetch("api/exercises"),
      ]);
      const eqData = await eqRes.json();
      equipmentInventory = eqData.equipment || [];
      platesInventory = eqData.plates || [];
      exerciseLibrary = await exRes.json();

      renderEquipmentAndPlates();
      renderExerciseLibrary();
      populateExerciseSelects();
    }

    function renderEquipmentAndPlates() {
      const eqEl = document.getElementById("equipment-list");
      eqEl.innerHTML = equipmentInventory.length
        ? equipmentInventory.map(eq => `
            <div class="list-row">
              <div>
                <strong>${eq.name}</strong> <span class="badge">${eq.category}</span>
                ${eq.bar_weight > 0 ? `<span class="muted"> • Bar: ${eq.bar_weight}kg</span>` : ""}
              </div>
              <button type="button" class="danger" onclick="deleteEquipment(${eq.id})">Remove</button>
            </div>
          `).join("")
        : `<div class="muted">No equipment added yet.</div>`;

      const plEl = document.getElementById("plates-list");
      plEl.innerHTML = platesInventory.length
        ? platesInventory.map(p => `
            <div class="list-row">
              <div>
                <strong>${p.weight} ${p.unit}</strong> × ${p.quantity} plates
                <span class="muted">(${Math.floor(p.quantity / 2)} pairs)</span>
              </div>
              <button type="button" class="danger" onclick="deletePlate(${p.id})">Remove</button>
            </div>
          `).join("")
        : `<div class="muted">No plates configured yet.</div>`;

      const checksEl = document.getElementById("ex-eq-checkboxes");
      checksEl.innerHTML = equipmentInventory.map(eq => `
        <label class="eq-chip">
          <input type="checkbox" value="${eq.name}" /> ${eq.name}
        </label>
      `).join("");
    }

    function renderExerciseLibrary() {
      const listEl = document.getElementById("exercise-library-list");
      if (!exerciseLibrary.length) {
        listEl.innerHTML = `<div class="muted">No exercises in library yet.</div>`;
        return;
      }
      listEl.innerHTML = exerciseLibrary.map(ex => {
        const eqStr = (ex.equipment_required || []).join(", ") || "None";
        const lastStr = ex.last_logged
          ? ` • Last: ${ex.last_logged.actual_weight ?? 0} × ${ex.last_logged.actual_reps ?? 0}`
          : "";
        return `
          <div class="list-row">
            <div>
              <strong>${ex.name}</strong> <span class="badge">${ex.muscle_group}</span>
              ${ex.uses_plates ? `<span class="badge ok">Plates (${ex.bar_weight} bar)</span>` : ""}
              <br/>
              <span class="muted">Equipment: ${eqStr} • Rest: ${ex.default_rest_sec}s${lastStr}</span>
            </div>
            <button type="button" class="danger" onclick="deleteExercise(${ex.id})">Delete</button>
          </div>
        `;
      }).join("");
    }

    function populateExerciseSelects() {
      const opts = exerciseLibrary.map(ex =>
        `<option value="${ex.id}">${ex.name} (${ex.muscle_group})</option>`
      ).join("");
      document.getElementById("builder-ex-select").innerHTML = opts;
      document.getElementById("live-add-ex-select").innerHTML = opts;
      onBuilderExerciseSelect();
    }

    function onBuilderExerciseSelect() {
      const id = Number(document.getElementById("builder-ex-select").value);
      const ex = exerciseLibrary.find(e => e.id === id);
      if (!ex) return;
      document.getElementById("b-rest").value = ex.default_rest_sec || 90;
      if (ex.last_logged && ex.last_logged.actual_weight !== null) {
        document.getElementById("b-weight").value = ex.last_logged.actual_weight;
        if (ex.last_logged.actual_reps) document.getElementById("b-reps").value = ex.last_logged.actual_reps;
      } else if (ex.uses_plates) {
        document.getElementById("b-weight").value = ex.bar_weight || 20;
      } else {
        document.getElementById("b-weight").value = 0;
      }
      previewBuilderPlates();
    }

    function previewBuilderPlates() {
      const id = Number(document.getElementById("builder-ex-select").value);
      const ex = exerciseLibrary.find(e => e.id === id);
      const previewEl = document.getElementById("builder-plate-preview");
      if (!ex) {
        previewEl.textContent = "";
        return;
      }
      if (!ex.uses_plates) {
        previewEl.textContent = `Equipment: ${(ex.equipment_required || []).join(", ") || "None"}`;
        return;
      }
      const w = Number(document.getElementById("b-weight").value || 0);
      const res = calcPlatesClient(w, Number(ex.bar_weight || 20));
      previewEl.innerHTML = `<span class="badge ${res.achievable ? "ok" : "warn"}">${res.text}</span>`;
    }

    document.getElementById("equipment-form").addEventListener("submit", async (ev) => {
      ev.preventDefault();
      const body = {
        name: document.getElementById("eq-name").value.trim(),
        category: document.getElementById("eq-cat").value.trim(),
        bar_weight: Number(document.getElementById("eq-bar").value || 0),
      };
      const res = await fetch("api/equipment", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify(body),
      });
      if (res.ok) {
        document.getElementById("eq-name").value = "";
        document.getElementById("eq-bar").value = "0";
        await loadEquipmentAndLibrary();
      }
    });

    async function deleteEquipment(id) {
      await fetch(`api/equipment/${id}`, { method: "DELETE" });
      await loadEquipmentAndLibrary();
    }

    document.getElementById("plate-form").addEventListener("submit", async (ev) => {
      ev.preventDefault();
      const body = {
        weight: Number(document.getElementById("pl-weight").value),
        quantity: Number(document.getElementById("pl-qty").value),
        unit: document.getElementById("pl-unit").value,
      };
      const res = await fetch("api/plates", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify(body),
      });
      if (res.ok) {
        document.getElementById("pl-weight").value = "";
        document.getElementById("pl-qty").value = "";
        await loadEquipmentAndLibrary();
        await loadTemplates();
      }
    });

    async function deletePlate(id) {
      await fetch(`api/plates/${id}`, { method: "DELETE" });
      await loadEquipmentAndLibrary();
      await loadTemplates();
    }

    document.getElementById("exercise-lib-form").addEventListener("submit", async (ev) => {
      ev.preventDefault();
      const checked = Array.from(document.querySelectorAll("#ex-eq-checkboxes input:checked")).map(c => c.value);
      const body = {
        name: document.getElementById("ex-name").value.trim(),
        muscle_group: document.getElementById("ex-muscle").value.trim(),
        uses_plates: document.getElementById("ex-uses-plates").value === "1",
        bar_weight: Number(document.getElementById("ex-bar-weight").value || 0),
        default_rest_sec: Number(document.getElementById("ex-rest").value || 90),
        equipment_required: checked,
      };
      const res = await fetch("api/exercises", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify(body),
      });
      if (res.ok) {
        document.getElementById("ex-name").value = "";
        document.querySelectorAll("#ex-eq-checkboxes input:checked").forEach(c => { c.checked = false; });
        await loadEquipmentAndLibrary();
      }
    });

    async function deleteExercise(id) {
      await fetch(`api/exercises/${id}`, { method: "DELETE" });
      await loadEquipmentAndLibrary();
    }

    // ---------- Manual & AI Workout Builder ----------
    function addExerciseToDraft() {
      const id = Number(document.getElementById("builder-ex-select").value);
      const ex = exerciseLibrary.find(e => e.id === id);
      if (!ex) return;
      draftPlanExercises.push({
        exercise_id: ex.id,
        exercise_name: ex.name,
        uses_plates: Boolean(ex.uses_plates),
        bar_weight: Number(ex.bar_weight || 20),
        equipment_required: ex.equipment_required || [],
        sets_count: Number(document.getElementById("b-sets").value || 3),
        target_reps: Number(document.getElementById("b-reps").value || 8),
        target_weight: Number(document.getElementById("b-weight").value || 0),
        rest_sec: Number(document.getElementById("b-rest").value || 90),
        set_type: document.getElementById("b-set-type").value,
        superset_group: document.getElementById("b-superset").value.trim(),
      });
      renderDraftExercises();
    }

    function removeDraftExercise(idx) {
      draftPlanExercises.splice(idx, 1);
      renderDraftExercises();
    }

    function moveDraftExercise(idx, dir) {
      const target = idx + dir;
      if (target < 0 || target >= draftPlanExercises.length) return;
      const tmp = draftPlanExercises[idx];
      draftPlanExercises[idx] = draftPlanExercises[target];
      draftPlanExercises[target] = tmp;
      renderDraftExercises();
    }

    function renderDraftExercises() {
      const el = document.getElementById("draft-exercises-list");
      if (!draftPlanExercises.length) {
        el.innerHTML = `<div class="muted">No exercises added to this draft plan yet.</div>`;
        return;
      }
      el.innerHTML = draftPlanExercises.map((item, idx) => {
        const plateInfo = item.uses_plates
          ? calcPlatesClient(item.target_weight, item.bar_weight)
          : null;
        return `
          <div class="list-row">
            <div>
              <strong>${idx + 1}. ${item.exercise_name}</strong>
              ${item.superset_group ? `<span class="badge">${item.superset_group}</span>` : ""}
              <span class="badge">${item.set_type}</span><br/>
              <span class="muted">${item.sets_count} sets × ${item.target_reps} reps @ ${item.target_weight} • Rest ${item.rest_sec}s</span>
              ${plateInfo ? `<br/><span class="badge ${plateInfo.achievable ? "ok" : "warn"}">${plateInfo.text}</span>` : ""}
            </div>
            <div style="display: flex; gap: 4px;">
              <button type="button" class="small secondary" onclick="moveDraftExercise(${idx}, -1)">↑</button>
              <button type="button" class="small secondary" onclick="moveDraftExercise(${idx}, 1)">↓</button>
              <button type="button" class="danger" onclick="removeDraftExercise(${idx})">×</button>
            </div>
          </div>
        `;
      }).join("");
    }

    async function saveManualTemplate() {
      const msg = document.getElementById("tpl-save-msg");
      const name = document.getElementById("tpl-name").value.trim();
      if (!name) {
        msg.textContent = "Please enter a plan name.";
        return;
      }
      if (!draftPlanExercises.length) {
        msg.textContent = "Add at least one exercise before saving.";
        return;
      }
      const body = {
        name,
        split_tag: document.getElementById("tpl-tag").value.trim() || "Strength",
        notes: document.getElementById("tpl-notes").value.trim(),
        created_by: "user",
        exercises: draftPlanExercises.map((d, i) => ({
          sort_order: i,
          superset_group: d.superset_group,
          exercise_id: d.exercise_id,
          exercise_name: d.exercise_name,
          sets_count: d.sets_count,
          target_reps: d.target_reps,
          target_weight: d.target_weight,
          set_type: d.set_type,
          rest_sec: d.rest_sec,
        })),
      };
      const res = await fetch("api/templates", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify(body),
      });
      if (res.ok) {
        document.getElementById("tpl-name").value = "";
        document.getElementById("tpl-notes").value = "";
        draftPlanExercises = [];
        renderDraftExercises();
        msg.textContent = "Workout plan saved!";
        await loadTemplates();
      } else {
        const err = await res.json();
        msg.textContent = err.detail || "Failed to save workout plan.";
      }
    }

    async function generateAiPlan() {
      const goal = document.getElementById("ai-plan-goal").value.trim();
      const splitTag = document.getElementById("ai-plan-tag").value.trim() || "AI Plan";
      const msg = document.getElementById("ai-plan-msg");
      if (!goal) {
        msg.textContent = "Describe your workout goal first.";
        return;
      }
      msg.textContent = "Asking AI Health Coach to design and save your plan...";
      const res = await fetch("api/coach/generate-plan", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ goal, split_tag: splitTag, save_to_db: true }),
      });
      const data = await res.json();
      if (res.ok) {
        document.getElementById("ai-plan-goal").value = "";
        msg.textContent = `Saved AI workout plan: "${data.template.name}"!`;
        await loadTemplates();
      } else {
        msg.textContent = `Error: ${data.detail || "Could not generate plan"}`;
      }
    }

    async function loadTemplates() {
      const res = await fetch("api/templates");
      savedTemplates = await res.json();

      const liveSel = document.getElementById("live-plan-select");
      liveSel.innerHTML = savedTemplates.length
        ? savedTemplates.map(t => `<option value="${t.id}">${t.name} (${t.split_tag})</option>`).join("")
        : `<option value="">No saved plans yet</option>`;

      const listEl = document.getElementById("templates-list");
      if (!savedTemplates.length) {
        listEl.innerHTML = `<div class="muted">No saved workout plans yet. Create one above or generate one with the AI Coach.</div>`;
        return;
      }
      listEl.innerHTML = savedTemplates.map(tpl => {
        const exHtml = (tpl.exercises || []).map(ex => {
          const pl = ex.plate_loadout;
          const badge = pl
            ? `<span class="badge ${pl.achievable ? "ok" : "warn"}">${pl.note}</span>`
            : "";
          return `
            <div class="muted" style="margin-top: 4px;">
              • <strong>${ex.exercise_name}</strong> (${ex.sets_count}×${ex.target_reps} @ ${ex.target_weight}, ${ex.rest_sec}s rest) ${badge}
            </div>
          `;
        }).join("");

        return `
          <div class="log-item">
            <div style="display: flex; justify-content: space-between; align-items: center; gap: 8px; flex-wrap: wrap;">
              <div>
                <strong>${tpl.name}</strong> <span class="badge">${tpl.split_tag}</span>
                ${tpl.created_by === "ai_coach" ? `<span class="badge ok">AI Coach</span>` : ""}
              </div>
              <div style="display: flex; gap: 6px;">
                <button type="button" class="small" onclick="startLiveFromTemplate(${tpl.id})">Start Live Workout</button>
                <button type="button" class="danger" onclick="deleteTemplate(${tpl.id})">Delete</button>
              </div>
            </div>
            ${tpl.notes ? `<div class="muted" style="margin-top: 4px;">${tpl.notes}</div>` : ""}
            ${exHtml}
          </div>
        `;
      }).join("");
    }

    async function deleteTemplate(tplId) {
      await fetch(`api/templates/${tplId}`, { method: "DELETE" });
      await loadTemplates();
    }

    // ---------- Live Exercise Tracker & Rest Timer ----------
    function startLiveFromTemplate(tplId) {
      const tpl = savedTemplates.find(t => t.id === tplId);
      if (!tpl) return;
      document.getElementById("live-session-title").value = tpl.name;
      liveBlocks = (tpl.exercises || []).map(ex => {
        const sets = [];
        for (let i = 1; i <= (ex.sets_count || 3); i++) {
          sets.push({
            set_number: i,
            set_type: ex.set_type || "Working",
            target_reps: ex.target_reps || 10,
            target_weight: ex.target_weight || 0,
            actual_reps: ex.target_reps || 10,
            actual_weight: ex.target_weight || 0,
            rest_sec: ex.rest_sec || 90,
            completed: false,
          });
        }
        return {
          exercise_name: ex.exercise_name,
          superset_group: ex.superset_group || "",
          uses_plates: Boolean(ex.uses_plates),
          bar_weight: Number(ex.bar_weight || 20),
          equipment_required: ex.equipment_required || [],
          sets,
        };
      });
      liveHrStart = null;
      liveHrPeak = null;
      renderLiveBlocks();
      switchTab("live");
    }

    function loadSelectedPlanIntoLive() {
      const id = Number(document.getElementById("live-plan-select").value);
      if (id) startLiveFromTemplate(id);
    }

    function addAdHocExerciseToLive() {
      const id = Number(document.getElementById("live-add-ex-select").value);
      const ex = exerciseLibrary.find(e => e.id === id);
      if (!ex) return;
      const setsCount = Number(document.getElementById("live-add-sets").value || 3);
      const reps = Number(document.getElementById("live-add-reps").value || 10);
      const weight = Number(document.getElementById("live-add-weight").value || 0);
      const sets = [];
      for (let i = 1; i <= setsCount; i++) {
        sets.push({
          set_number: i,
          set_type: "Working",
          target_reps: reps,
          target_weight: weight,
          actual_reps: reps,
          actual_weight: weight,
          rest_sec: ex.default_rest_sec || 90,
          completed: false,
        });
      }
      liveBlocks.push({
        exercise_name: ex.name,
        superset_group: "",
        uses_plates: Boolean(ex.uses_plates),
        bar_weight: Number(ex.bar_weight || 20),
        equipment_required: ex.equipment_required || [],
        sets,
      });
      renderLiveBlocks();
    }

    function addSetToLiveBlock(blockIdx) {
      const blk = liveBlocks[blockIdx];
      if (!blk) return;
      const prev = blk.sets[blk.sets.length - 1] || {
        target_reps: 10,
        target_weight: 0,
        actual_reps: 10,
        actual_weight: 0,
        rest_sec: 90,
        set_type: "Working",
      };
      blk.sets.push({
        set_number: blk.sets.length + 1,
        set_type: prev.set_type,
        target_reps: prev.target_reps,
        target_weight: prev.target_weight,
        actual_reps: prev.actual_reps,
        actual_weight: prev.actual_weight,
        rest_sec: prev.rest_sec,
        completed: false,
      });
      renderLiveBlocks();
    }

    function updateLiveSetField(blockIdx, setIdx, field, value) {
      const s = liveBlocks[blockIdx]?.sets[setIdx];
      if (!s) return;
      s[field] = Number(value);
      if (field === "actual_weight") {
        renderLiveBlocks();
      }
    }

    function toggleLiveSetComplete(blockIdx, setIdx, checked) {
      const s = liveBlocks[blockIdx]?.sets[setIdx];
      if (!s) return;
      s.completed = checked;
      if (checked && s.rest_sec > 0) {
        startRestTimer(s.rest_sec);
      }
      renderLiveBlocks();
    }

    function renderLiveBlocks() {
      const container = document.getElementById("live-exercises-container");
      if (!liveBlocks.length) {
        container.innerHTML = `<div class="card" style="margin-bottom: 16px;"><div class="muted">Load a saved plan above or quick-add an exercise to start tracking sets live.</div></div>`;
        return;
      }
      container.innerHTML = liveBlocks.map((blk, bIdx) => {
        const nextSet = blk.sets.find(s => !s.completed) || blk.sets[blk.sets.length - 1];
        const activeWeight = nextSet ? Number(nextSet.actual_weight || 0) : 0;
        const plateInfo = blk.uses_plates ? calcPlatesClient(activeWeight, blk.bar_weight) : null;

        const rowsHtml = blk.sets.map((s, sIdx) => `
          <tr style="${s.completed ? "opacity: 0.65;" : ""}">
            <td>${s.set_number} <span class="muted">(${s.set_type})</span></td>
            <td class="muted">${s.target_reps} × ${s.target_weight}</td>
            <td><input type="number" step="0.5" value="${s.actual_weight}" onchange="updateLiveSetField(${bIdx}, ${sIdx}, 'actual_weight', this.value)" /></td>
            <td><input type="number" value="${s.actual_reps}" onchange="updateLiveSetField(${bIdx}, ${sIdx}, 'actual_reps', this.value)" /></td>
            <td><input type="checkbox" style="width: 20px; height: 20px;" ${s.completed ? "checked" : ""} onchange="toggleLiveSetComplete(${bIdx}, ${sIdx}, this.checked)" /></td>
          </tr>
        `).join("");

        return `
          <div class="card" style="margin-bottom: 16px;">
            <div style="display: flex; justify-content: space-between; align-items: center; gap: 8px; flex-wrap: wrap;">
              <div>
                <h2 style="margin-bottom: 4px;">${blk.exercise_name} ${blk.superset_group ? `<span class="badge">${blk.superset_group}</span>` : ""}</h2>
                <div class="muted">Equipment: ${(blk.equipment_required || []).join(", ") || "None"}</div>
              </div>
              <button type="button" class="small secondary" onclick="addSetToLiveBlock(${bIdx})">+ Add Set</button>
            </div>
            ${plateInfo ? `<div style="margin-top: 6px;"><span class="badge ${plateInfo.achievable ? "ok" : "warn"}">${plateInfo.text}</span></div>` : ""}
            <table class="set-table">
              <thead>
                <tr>
                  <th>Set</th>
                  <th>Target</th>
                  <th>Weight</th>
                  <th>Reps</th>
                  <th>Done</th>
                </tr>
              </thead>
              <tbody>${rowsHtml}</tbody>
            </table>
          </div>
        `;
      }).join("");
    }

    function updateTimerDisplay() {
      const mins = Math.floor(Math.max(0, restRemaining) / 60);
      const secs = Math.max(0, restRemaining) % 60;
      document.getElementById("rest-timer-display").textContent =
        `${String(mins).padStart(2, "0")}:${String(secs).padStart(2, "0")}`;
    }

    function startRestTimer(seconds) {
      stopRestTimer();
      restRemaining = seconds;
      updateTimerDisplay();
      restInterval = setInterval(() => {
        restRemaining -= 1;
        updateTimerDisplay();
        if (restRemaining <= 0) {
          stopRestTimer();
          document.getElementById("rest-timer-display").textContent = "GO!";
        }
      }, 1000);
    }

    function adjustRestTimer(delta) {
      restRemaining = Math.max(0, restRemaining + delta);
      updateTimerDisplay();
    }

    function stopRestTimer() {
      if (restInterval) {
        clearInterval(restInterval);
        restInterval = null;
      }
    }

    async function finishLiveWorkout() {
      const msg = document.getElementById("live-save-msg");
      const title = document.getElementById("live-session-title").value.trim() || "Live Workout Session";
      const allSets = [];
      liveBlocks.forEach(blk => {
        blk.sets.forEach(s => {
          allSets.push({
            exercise_name: blk.exercise_name,
            set_number: s.set_number,
            set_type: s.set_type,
            target_reps: s.target_reps,
            target_weight: s.target_weight,
            actual_reps: s.actual_reps,
            actual_weight: s.actual_weight,
            rest_sec: s.rest_sec,
            completed: Boolean(s.completed),
          });
        });
      });

      const peakInput = document.getElementById("live-hr-peak").value;
      const avgInput = document.getElementById("live-hr-avg").value;
      const extraRaw = document.getElementById("live-extra-entities").value;
      const body = {
        title,
        notes: document.getElementById("live-session-notes").value.trim(),
        hr_start: liveHrStart,
        hr_peak: peakInput ? Number(peakInput) : liveHrPeak,
        hr_avg: avgInput ? Number(avgInput) : null,
        extra_entities: extraRaw.split(",").map(s => s.trim()).filter(Boolean),
        sets: allSets,
      };
      const res = await fetch("api/workouts", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify(body),
      });
      if (res.ok) {
        stopRestTimer();
        liveBlocks = [];
        liveHrStart = null;
        liveHrPeak = null;
        document.getElementById("live-session-title").value = "";
        document.getElementById("live-session-notes").value = "";
        document.getElementById("live-hr-peak").value = "";
        document.getElementById("live-hr-avg").value = "";
        renderLiveBlocks();
        msg.textContent = "Workout and all sets saved!";
        await loadWorkouts();
        await loadEquipmentAndLibrary();
      } else {
        msg.textContent = "Error saving workout.";
      }
    }

    // ---------- Settings, Telemetry, Charts & Food Log ----------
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
          <div class="list-row">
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
        const bpm = data.hr_bpm;
        document.getElementById("live-tab-hr").textContent =
          bpm !== null && bpm !== undefined ? `${bpm} bpm` : (data.hr_state || "-- bpm");
        if (bpm !== null && bpm !== undefined && liveBlocks.length) {
          if (liveHrStart === null) liveHrStart = bpm;
          if (liveHrPeak === null || bpm > liveHrPeak) {
            liveHrPeak = bpm;
            const peakEl = document.getElementById("live-hr-peak");
            if (!peakEl.value || Number(peakEl.value) < bpm) peakEl.value = bpm;
          }
        }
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
      el.innerHTML = items.map(w => {
        const completedSets = (w.sets || []).filter(s => s.completed);
        const vol = completedSets.reduce((acc, s) => acc + (Number(s.actual_weight || 0) * Number(s.actual_reps || 0)), 0);
        return `
          <div class="log-item">
            <strong>${w.title}</strong> <span class="muted">(${w.created_at.slice(0, 16).replace("T", " ")})</span><br/>
            <span class="muted">Start HR: ${w.hr_start ?? "-"} | Avg HR: ${w.hr_avg ?? "-"} | Peak HR: ${w.hr_peak ?? "-"} | Sets: ${completedSets.length} | Volume: ${Math.round(vol)}</span>
            ${w.notes ? `<div>${w.notes}</div>` : ""}
          </div>
        `;
      }).join("");
    }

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
      await loadEquipmentAndLibrary();
      await loadTemplates();
      renderDraftExercises();
      renderLiveBlocks();
      await refreshAll();
      await loadFood();
      await loadWorkouts();
      setInterval(refreshAll, 15000);
    })();
  </script>
</body>
</html>
"""
