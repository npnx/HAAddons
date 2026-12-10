from contextlib import asynccontextmanager
import json
import os
import re
import sqlite3
from datetime import datetime, timezone, date
from pathlib import Path
from typing import Any

import requests
from fastapi import FastAPI, HTTPException, Header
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


def ensure_column(conn: sqlite3.Connection, table: str, col: str, col_def: str) -> None:
    cols = {row["name"] for row in conn.execute(f"PRAGMA table_info({table})").fetchall()}
    if col not in cols:
        conn.execute(f"ALTER TABLE {table} ADD COLUMN {col} {col_def}")


def init_db() -> None:
    with get_conn() as conn:
        # Users table tied to Home Assistant users / Ingress headers
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS ha_users (
                ha_user_id TEXT PRIMARY KEY,
                display_name TEXT NOT NULL,
                ha_username TEXT DEFAULT '',
                gender TEXT DEFAULT 'male',
                dob TEXT DEFAULT '',
                height_cm REAL DEFAULT 0,
                goal TEXT DEFAULT '',
                created_at TEXT NOT NULL
            )
            """
        )

        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS workouts (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                ha_user_id TEXT NOT NULL DEFAULT 'default',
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
        ensure_column(conn, "workouts", "ha_user_id", "TEXT NOT NULL DEFAULT 'default'")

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
                ha_user_id TEXT NOT NULL DEFAULT 'default',
                metric_key TEXT NOT NULL,
                label TEXT NOT NULL,
                entity_id TEXT NOT NULL,
                unit_hint TEXT DEFAULT '',
                is_custom INTEGER NOT NULL DEFAULT 0,
                PRIMARY KEY (ha_user_id, metric_key)
            )
            """
        )
        # Migrate legacy entity_settings if missing ha_user_id
        es_cols = {row["name"] for row in conn.execute("PRAGMA table_info(entity_settings)").fetchall()}
        if "ha_user_id" not in es_cols:
            conn.execute("ALTER TABLE entity_settings RENAME TO entity_settings_old")
            conn.execute(
                """
                CREATE TABLE entity_settings (
                    ha_user_id TEXT NOT NULL DEFAULT 'default',
                    metric_key TEXT NOT NULL,
                    label TEXT NOT NULL,
                    entity_id TEXT NOT NULL,
                    unit_hint TEXT DEFAULT '',
                    is_custom INTEGER NOT NULL DEFAULT 0,
                    PRIMARY KEY (ha_user_id, metric_key)
                )
                """
            )
            old_cols = {row["name"] for row in conn.execute("PRAGMA table_info(entity_settings_old)").fetchall()}
            if "is_custom" in old_cols:
                conn.execute(
                    """
                    INSERT OR IGNORE INTO entity_settings (ha_user_id, metric_key, label, entity_id, unit_hint, is_custom)
                    SELECT 'default', metric_key, label, entity_id, unit_hint, is_custom FROM entity_settings_old
                    """
                )
            else:
                conn.execute(
                    """
                    INSERT OR IGNORE INTO entity_settings (ha_user_id, metric_key, label, entity_id, unit_hint, is_custom)
                    SELECT 'default', metric_key, label, entity_id, unit_hint, 0 FROM entity_settings_old
                    """
                )
            conn.execute("DROP TABLE entity_settings_old")

        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS metric_history (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                ha_user_id TEXT NOT NULL DEFAULT 'default',
                metric_key TEXT NOT NULL,
                entity_id TEXT NOT NULL,
                value REAL NOT NULL,
                unit TEXT DEFAULT '',
                recorded_at TEXT NOT NULL
            )
            """
        )
        ensure_column(conn, "metric_history", "ha_user_id", "TEXT NOT NULL DEFAULT 'default'")
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_metric_history_user_key_time "
            "ON metric_history (ha_user_id, metric_key, recorded_at)"
        )

        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS food_logs (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                ha_user_id TEXT NOT NULL DEFAULT 'default',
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
        ensure_column(conn, "food_logs", "ha_user_id", "TEXT NOT NULL DEFAULT 'default'")
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_food_logs_user_time ON food_logs (ha_user_id, logged_at)"
        )

        # Shared Equipment & Plates inventory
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

        # Exercise Library with primary + secondary muscle tags
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS exercise_library (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                name TEXT NOT NULL UNIQUE,
                muscle_group TEXT DEFAULT 'Full Body',
                secondary_muscles TEXT DEFAULT '[]',
                equipment_required TEXT DEFAULT '[]',
                uses_plates INTEGER NOT NULL DEFAULT 0,
                bar_weight REAL NOT NULL DEFAULT 0,
                default_rest_sec INTEGER NOT NULL DEFAULT 90,
                notes TEXT DEFAULT ''
            )
            """
        )
        ensure_column(conn, "exercise_library", "secondary_muscles", "TEXT DEFAULT '[]'")

        # Workout Templates & Planned Exercises (per user)
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS workout_templates (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                ha_user_id TEXT NOT NULL DEFAULT 'default',
                name TEXT NOT NULL,
                split_tag TEXT DEFAULT 'General',
                notes TEXT DEFAULT '',
                created_by TEXT DEFAULT 'user',
                created_at TEXT NOT NULL
            )
            """
        )
        ensure_column(conn, "workout_templates", "ha_user_id", "TEXT NOT NULL DEFAULT 'default'")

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

        # Ensure default user exists
        now_iso = datetime.now(timezone.utc).isoformat()
        conn.execute(
            """
            INSERT OR IGNORE INTO ha_users (ha_user_id, display_name, ha_username, gender, dob, created_at)
            VALUES ('default', 'Default Athlete', 'default', 'male', '', ?)
            """,
            (now_iso,),
        )
        seed_user_entity_defaults(conn, "default")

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
                ("Barbell Bench Press", "Chest", json.dumps(["Triceps", "Shoulders"]), json.dumps(["Olympic Barbell", "Adjustable Bench", "Power Rack"]), 1, 20.0, 120, ""),
                ("Barbell Back Squat", "Quads", json.dumps(["Glutes", "Hamstrings", "Core"]), json.dumps(["Olympic Barbell", "Power Rack"]), 1, 20.0, 150, ""),
                ("Barbell Deadlift", "Hamstrings", json.dumps(["Glutes", "Back", "Core", "Forearms"]), json.dumps(["Olympic Barbell"]), 1, 20.0, 150, ""),
                ("Barbell Bent-Over Row", "Back", json.dumps(["Biceps", "Rear Delts", "Core"]), json.dumps(["Olympic Barbell"]), 1, 20.0, 90, ""),
                ("Overhead Barbell Press", "Shoulders", json.dumps(["Triceps", "Core"]), json.dumps(["Olympic Barbell", "Power Rack"]), 1, 20.0, 120, ""),
                ("Dumbbell Incline Press", "Chest", json.dumps(["Shoulders", "Triceps"]), json.dumps(["Dumbbells", "Adjustable Bench"]), 0, 0.0, 90, ""),
                ("Pull-Ups", "Back", json.dumps(["Biceps", "Forearms", "Core"]), json.dumps(["Pull-Up Bar"]), 0, 0.0, 90, ""),
                ("Hanging Leg Raises", "Core", json.dumps(["Forearms"]), json.dumps(["Pull-Up Bar"]), 0, 0.0, 60, ""),
                ("Standing Calf Raises", "Calves", json.dumps([]), json.dumps(["Dumbbells"]), 0, 0.0, 60, ""),
                ("Rowing Ergometer Intervals", "Back", json.dumps(["Quads", "Hamstrings", "Core", "Biceps"]), json.dumps(["Rowing Machine"]), 0, 0.0, 60, ""),
            ]
            conn.executemany(
                """
                INSERT INTO exercise_library
                    (name, muscle_group, secondary_muscles, equipment_required, uses_plates, bar_weight, default_rest_sec, notes)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                starter_ex,
            )

        conn.commit()


def seed_user_entity_defaults(conn: sqlite3.Connection, ha_user_id: str) -> None:
    defaults = [
        (ha_user_id, "live_hr", "Live Heart Rate", DEFAULT_ENTITIES["live_hr"] if ha_user_id == "default" else "", "bpm", 0),
        (ha_user_id, "resting_hr", "Resting Heart Rate", "", "bpm", 0),
        (ha_user_id, "weight", "Body Weight", "", "kg", 0),
        (ha_user_id, "body_fat", "Body Fat", "", "%", 0),
        (ha_user_id, "workout_toggle", "Workout Mode Toggle", DEFAULT_ENTITIES["workout_toggle"] if ha_user_id == "default" else "", "", 0),
    ]
    for uid, metric_key, label, entity_id, unit_hint, is_custom in defaults:
        conn.execute(
            """
            INSERT OR IGNORE INTO entity_settings
                (ha_user_id, metric_key, label, entity_id, unit_hint, is_custom)
            VALUES (?, ?, ?, ?, ?, ?)
            """,
            (uid, metric_key, label, (entity_id or "").strip(), unit_hint, is_custom),
        )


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


def fetch_ha_person_entities() -> list[dict[str, Any]]:
    """Reads Home Assistant person.* states to discover linked HA users."""
    if not HA_TOKEN:
        return []
    try:
        resp = requests.get(f"{HA_URL}/states", headers=ha_headers(), timeout=10)
        resp.raise_for_status()
        states = resp.json()
        people: list[dict[str, Any]] = []
        for st in states:
            ent_id = st.get("entity_id", "")
            if ent_id.startswith("person."):
                attrs = st.get("attributes", {})
                uid = attrs.get("user_id") or ent_id
                people.append(
                    {
                        "ha_user_id": str(uid),
                        "person_entity": ent_id,
                        "display_name": attrs.get("friendly_name") or ent_id.split(".", 1)[1].title(),
                        "state": st.get("state"),
                    }
                )
        return people
    except requests.RequestException:
        return []


def compute_age(dob_str: str) -> int | None:
    if not dob_str:
        return None
    try:
        born = date.fromisoformat(dob_str[:10])
        today = datetime.now(timezone.utc).date()
        return today.year - born.year - ((today.month, today.day) < (born.month, born.day))
    except ValueError:
        return None


def resolve_active_user(
    x_ha_user_id: str | None = None,
    x_remote_user_id: str | None = None,
    x_remote_user_name: str | None = None,
    x_remote_user_display_name: str | None = None,
) -> dict[str, Any]:
    """Resolves user from explicit UI selection or HA Ingress headers, auto-registering if new."""
    chosen_id = (x_ha_user_id or x_remote_user_id or "").strip()
    ingress_name = (x_remote_user_display_name or x_remote_user_name or "").strip()

    with get_conn() as conn:
        if x_remote_user_id:
            rem_id = x_remote_user_id.strip()
            existing_rem = conn.execute(
                "SELECT * FROM ha_users WHERE ha_user_id = ?", (rem_id,)
            ).fetchone()
            if not existing_rem and rem_id:
                now_iso = datetime.now(timezone.utc).isoformat()
                conn.execute(
                    """
                    INSERT INTO ha_users (ha_user_id, display_name, ha_username, gender, dob, created_at)
                    VALUES (?, ?, ?, 'male', '', ?)
                    """,
                    (rem_id, ingress_name or f"HA User {rem_id[:6]}", (x_remote_user_name or "").strip(), now_iso),
                )
                seed_user_entity_defaults(conn, rem_id)
                conn.commit()

        if not chosen_id:
            chosen_id = "default"

        row = conn.execute(
            "SELECT * FROM ha_users WHERE ha_user_id = ?", (chosen_id,)
        ).fetchone()
        if not row:
            now_iso = datetime.now(timezone.utc).isoformat()
            conn.execute(
                """
                INSERT INTO ha_users (ha_user_id, display_name, ha_username, gender, dob, created_at)
                VALUES (?, ?, ?, 'male', '', ?)
                """,
                (chosen_id, ingress_name or chosen_id, (x_remote_user_name or "").strip(), now_iso),
            )
            seed_user_entity_defaults(conn, chosen_id)
            conn.commit()
            row = conn.execute(
                "SELECT * FROM ha_users WHERE ha_user_id = ?", (chosen_id,)
            ).fetchone()

        user_dict = dict(row)
        user_dict["age"] = compute_age(user_dict.get("dob") or "")
        return user_dict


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


def get_configured_entities(ha_user_id: str) -> list[dict[str, Any]]:
    with get_conn() as conn:
        seed_user_entity_defaults(conn, ha_user_id)
        conn.commit()
        rows = conn.execute(
            "SELECT metric_key, label, entity_id, unit_hint, is_custom "
            "FROM entity_settings WHERE ha_user_id = ? ORDER BY is_custom ASC, rowid ASC",
            (ha_user_id,),
        ).fetchall()
    return [dict(r) for r in rows]


def record_metric_point(
    ha_user_id: str,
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
                "WHERE ha_user_id = ? AND metric_key = ? ORDER BY id DESC LIMIT 1",
                (ha_user_id, metric_key),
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
            INSERT INTO metric_history (ha_user_id, metric_key, entity_id, value, unit, recorded_at)
            VALUES (?, ?, ?, ?, ?, ?)
            """,
            (ha_user_id, metric_key, entity_id, value, unit, now_iso),
        )
        conn.commit()


def calculate_plate_loadout(
    target_weight: float,
    bar_weight: float,
    plates_rows: list[dict[str, Any]],
) -> dict[str, Any]:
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

class UserProfileCreateOrUpdate(BaseModel):
    ha_user_id: str = Field(..., min_length=1, max_length=120)
    display_name: str = Field(..., min_length=1, max_length=100)
    ha_username: str = Field(default="", max_length=100)
    gender: str = Field(default="male", max_length=20)
    dob: str = Field(default="", max_length=20)
    height_cm: float = Field(default=0.0, ge=0, le=300)
    goal: str = Field(default="", max_length=300)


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
    secondary_muscles: list[str] = Field(default_factory=list)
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


# ---------------- Users & Home Assistant Discovery ----------------

@app.get("/api/users")
def list_users(
    x_ha_user_id: str | None = Header(default=None),
    x_remote_user_id: str | None = Header(default=None),
    x_remote_user_name: str | None = Header(default=None),
    x_remote_user_display_name: str | None = Header(default=None),
) -> dict[str, Any]:
    active = resolve_active_user(
        x_ha_user_id=x_ha_user_id,
        x_remote_user_id=x_remote_user_id,
        x_remote_user_name=x_remote_user_name,
        x_remote_user_display_name=x_remote_user_display_name,
    )
    ha_people = fetch_ha_person_entities()
    now_iso = datetime.now(timezone.utc).isoformat()
    with get_conn() as conn:
        for p in ha_people:
            uid = p["ha_user_id"]
            conn.execute(
                """
                INSERT OR IGNORE INTO ha_users (ha_user_id, display_name, ha_username, gender, dob, created_at)
                VALUES (?, ?, ?, 'male', '', ?)
                """,
                (uid, p["display_name"], p["person_entity"], now_iso),
            )
            seed_user_entity_defaults(conn, uid)
        conn.commit()
        users = []
        for r in conn.execute("SELECT * FROM ha_users ORDER BY display_name ASC").fetchall():
            u = dict(r)
            u["age"] = compute_age(u.get("dob") or "")
            users.append(u)

    return {
        "active_user": active,
        "users": users,
        "ha_people": ha_people,
        "ingress_detected": bool(x_remote_user_id),
    }


@app.post("/api/users")
def upsert_user(payload: UserProfileCreateOrUpdate) -> dict[str, Any]:
    uid = payload.ha_user_id.strip()
    gender_clean = payload.gender.strip().lower()
    if gender_clean not in ("male", "female"):
        gender_clean = "male"
    now_iso = datetime.now(timezone.utc).isoformat()
    with get_conn() as conn:
        existing = conn.execute(
            "SELECT ha_user_id FROM ha_users WHERE ha_user_id = ?", (uid,)
        ).fetchone()
        if existing:
            conn.execute(
                """
                UPDATE ha_users
                SET display_name = ?, ha_username = ?, gender = ?, dob = ?, height_cm = ?, goal = ?
                WHERE ha_user_id = ?
                """,
                (
                    payload.display_name.strip(),
                    payload.ha_username.strip(),
                    gender_clean,
                    payload.dob.strip(),
                    float(payload.height_cm),
                    payload.goal.strip(),
                    uid,
                ),
            )
        else:
            conn.execute(
                """
                INSERT INTO ha_users
                    (ha_user_id, display_name, ha_username, gender, dob, height_cm, goal, created_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    uid,
                    payload.display_name.strip(),
                    payload.ha_username.strip(),
                    gender_clean,
                    payload.dob.strip(),
                    float(payload.height_cm),
                    payload.goal.strip(),
                    now_iso,
                ),
            )
        seed_user_entity_defaults(conn, uid)
        conn.commit()
        row = conn.execute("SELECT * FROM ha_users WHERE ha_user_id = ?", (uid,)).fetchone()
        res = dict(row)
        res["age"] = compute_age(res.get("dob") or "")
        return res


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
def list_entities(
    x_ha_user_id: str | None = Header(default=None),
    x_remote_user_id: str | None = Header(default=None),
) -> list[dict[str, Any]]:
    user = resolve_active_user(x_ha_user_id, x_remote_user_id)
    return get_configured_entities(user["ha_user_id"])


@app.put("/api/entities")
def update_entities(
    payload: EntityConfigUpdate,
    x_ha_user_id: str | None = Header(default=None),
    x_remote_user_id: str | None = Header(default=None),
) -> list[dict[str, Any]]:
    user = resolve_active_user(x_ha_user_id, x_remote_user_id)
    uid = user["ha_user_id"]
    with get_conn() as conn:
        for metric_key, raw_entity in payload.entities.items():
            clean_key = metric_key.strip()
            clean_ent = (raw_entity or "").strip()
            existing = conn.execute(
                "SELECT metric_key FROM entity_settings WHERE ha_user_id = ? AND metric_key = ?",
                (uid, clean_key),
            ).fetchone()
            if existing:
                conn.execute(
                    "UPDATE entity_settings SET entity_id = ? WHERE ha_user_id = ? AND metric_key = ?",
                    (clean_ent, uid, clean_key),
                )
            elif clean_key:
                label = clean_key.replace("_", " ").title()
                conn.execute(
                    "INSERT INTO entity_settings "
                    "(ha_user_id, metric_key, label, entity_id, unit_hint, is_custom) "
                    "VALUES (?, ?, ?, ?, '', 1)",
                    (uid, clean_key, label, clean_ent),
                )
        conn.commit()
    return get_configured_entities(uid)


@app.post("/api/entities/custom")
def create_custom_metric(
    payload: CustomMetricCreate,
    x_ha_user_id: str | None = Header(default=None),
    x_remote_user_id: str | None = Header(default=None),
) -> dict[str, Any]:
    user = resolve_active_user(x_ha_user_id, x_remote_user_id)
    uid = user["ha_user_id"]
    key_source = payload.metric_key.strip() or payload.label.strip()
    metric_key = slugify_metric_key(key_source)
    if not metric_key:
        raise HTTPException(status_code=400, detail="Invalid metric name or key.")

    with get_conn() as conn:
        exists = conn.execute(
            "SELECT metric_key FROM entity_settings WHERE ha_user_id = ? AND metric_key = ?",
            (uid, metric_key),
        ).fetchone()
        if exists:
            raise HTTPException(
                status_code=409,
                detail=f"Metric key '{metric_key}' already exists for this user.",
            )
        conn.execute(
            """
            INSERT INTO entity_settings
                (ha_user_id, metric_key, label, entity_id, unit_hint, is_custom)
            VALUES (?, ?, ?, ?, ?, 1)
            """,
            (
                uid,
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
def delete_custom_metric(
    metric_key: str,
    x_ha_user_id: str | None = Header(default=None),
    x_remote_user_id: str | None = Header(default=None),
) -> dict[str, Any]:
    user = resolve_active_user(x_ha_user_id, x_remote_user_id)
    uid = user["ha_user_id"]
    clean_key = metric_key.strip()
    if clean_key in BUILTIN_KEYS:
        raise HTTPException(
            status_code=400,
            detail="Built-in metrics cannot be deleted; clear their entity ID instead.",
        )
    with get_conn() as conn:
        cur = conn.execute(
            "DELETE FROM entity_settings WHERE ha_user_id = ? AND metric_key = ? AND is_custom = 1",
            (uid, clean_key),
        )
        conn.commit()
        if cur.rowcount == 0:
            raise HTTPException(status_code=404, detail="Custom metric not found.")
    return {"deleted": clean_key}


@app.get("/api/telemetry")
def telemetry(
    record: bool = True,
    x_ha_user_id: str | None = Header(default=None),
    x_remote_user_id: str | None = Header(default=None),
) -> dict[str, Any]:
    user = resolve_active_user(x_ha_user_id, x_remote_user_id)
    uid = user["ha_user_id"]
    configured = get_configured_entities(uid)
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
                    record_metric_point(uid, key, ent, num_val, str(unit))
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
        "user": user,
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
def metric_history(
    metric_key: str,
    limit: int = 60,
    x_ha_user_id: str | None = Header(default=None),
    x_remote_user_id: str | None = Header(default=None),
) -> list[dict[str, Any]]:
    user = resolve_active_user(x_ha_user_id, x_remote_user_id)
    uid = user["ha_user_id"]
    safe_limit = max(1, min(limit, 500))
    with get_conn() as conn:
        rows = conn.execute(
            """
            SELECT id, metric_key, entity_id, value, unit, recorded_at
            FROM metric_history
            WHERE ha_user_id = ? AND metric_key = ?
            ORDER BY id DESC
            LIMIT ?
            """,
            (uid, metric_key, safe_limit),
        ).fetchall()
    return [dict(r) for r in reversed(rows)]


@app.post("/api/history/manual")
def add_manual_metric(
    point: ManualMetricPoint,
    x_ha_user_id: str | None = Header(default=None),
    x_remote_user_id: str | None = Header(default=None),
) -> dict[str, Any]:
    user = resolve_active_user(x_ha_user_id, x_remote_user_id)
    uid = user["ha_user_id"]
    cfg_map = {c["metric_key"]: c for c in get_configured_entities(uid)}
    ent = cfg_map.get(point.metric_key, {}).get("entity_id") or "manual"
    unit = point.unit or cfg_map.get(point.metric_key, {}).get("unit_hint", "")
    record_metric_point(
        uid,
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
def list_exercises(
    x_ha_user_id: str | None = Header(default=None),
    x_remote_user_id: str | None = Header(default=None),
) -> list[dict[str, Any]]:
    user = resolve_active_user(x_ha_user_id, x_remote_user_id)
    uid = user["ha_user_id"]
    with get_conn() as conn:
        rows = conn.execute(
            "SELECT * FROM exercise_library ORDER BY muscle_group ASC, name ASC"
        ).fetchall()
        last_sets = {
            r["exercise_name"]: dict(r)
            for r in conn.execute(
                """
                SELECT ws.exercise_name, ws.actual_weight, ws.actual_reps, ws.logged_at
                FROM workout_sets ws
                JOIN workouts w ON ws.workout_id = w.id
                WHERE w.ha_user_id = ? AND ws.completed = 1 AND ws.id IN (
                    SELECT MAX(ws2.id)
                    FROM workout_sets ws2
                    JOIN workouts w2 ON ws2.workout_id = w2.id
                    WHERE w2.ha_user_id = ? AND ws2.completed = 1
                    GROUP BY ws2.exercise_name
                )
                """,
                (uid, uid),
            ).fetchall()
        }
    out: list[dict[str, Any]] = []
    for r in rows:
        item = dict(r)
        for col_name in ("equipment_required", "secondary_muscles"):
            try:
                item[col_name] = json.loads(item.get(col_name) or "[]")
            except json.JSONDecodeError:
                item[col_name] = []
        item["last_logged"] = last_sets.get(item["name"])
        out.append(item)
    return out


@app.post("/api/exercises")
def create_exercise(payload: ExerciseCreate) -> dict[str, Any]:
    eq_list = [e.strip() for e in payload.equipment_required if e.strip()]
    sec_list = [m.strip() for m in payload.secondary_muscles if m.strip()]
    with get_conn() as conn:
        try:
            cur = conn.execute(
                """
                INSERT INTO exercise_library
                    (name, muscle_group, secondary_muscles, equipment_required, uses_plates, bar_weight, default_rest_sec, notes)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    payload.name.strip(),
                    payload.muscle_group.strip() or "Full Body",
                    json.dumps(sec_list),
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
        SELECT wte.*, el.uses_plates, el.bar_weight, el.equipment_required,
               el.muscle_group, el.secondary_muscles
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
        for col_name in ("equipment_required", "secondary_muscles"):
            try:
                item[col_name] = json.loads(item.get(col_name) or "[]")
            except json.JSONDecodeError:
                item[col_name] = []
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
def list_templates(
    x_ha_user_id: str | None = Header(default=None),
    x_remote_user_id: str | None = Header(default=None),
) -> list[dict[str, Any]]:
    user = resolve_active_user(x_ha_user_id, x_remote_user_id)
    uid = user["ha_user_id"]
    with get_conn() as conn:
        tpl_rows = conn.execute(
            "SELECT * FROM workout_templates WHERE ha_user_id = ? ORDER BY id DESC",
            (uid,),
        ).fetchall()
        return [serialize_template(conn, r) for r in tpl_rows]


@app.post("/api/templates")
def create_template(
    payload: WorkoutTemplateCreate,
    x_ha_user_id: str | None = Header(default=None),
    x_remote_user_id: str | None = Header(default=None),
) -> dict[str, Any]:
    if not payload.exercises:
        raise HTTPException(status_code=400, detail="Add at least one exercise to the workout plan.")
    user = resolve_active_user(x_ha_user_id, x_remote_user_id)
    uid = user["ha_user_id"]
    now_iso = datetime.now(timezone.utc).isoformat()
    with get_conn() as conn:
        cur = conn.execute(
            """
            INSERT INTO workout_templates (ha_user_id, name, split_tag, notes, created_by, created_at)
            VALUES (?, ?, ?, ?, ?, ?)
            """,
            (
                uid,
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
def delete_template(
    tpl_id: int,
    x_ha_user_id: str | None = Header(default=None),
    x_remote_user_id: str | None = Header(default=None),
) -> dict[str, Any]:
    user = resolve_active_user(x_ha_user_id, x_remote_user_id)
    uid = user["ha_user_id"]
    with get_conn() as conn:
        owned = conn.execute(
            "SELECT id FROM workout_templates WHERE id = ? AND ha_user_id = ?",
            (tpl_id, uid),
        ).fetchone()
        if not owned:
            raise HTTPException(status_code=404, detail="Template not found.")
        conn.execute("DELETE FROM workout_template_exercises WHERE template_id = ?", (tpl_id,))
        conn.execute("DELETE FROM workout_templates WHERE id = ?", (tpl_id,))
        conn.commit()
    return {"deleted": tpl_id}


# ---------------- Food Log ----------------

@app.get("/api/food")
def list_food(
    x_ha_user_id: str | None = Header(default=None),
    x_remote_user_id: str | None = Header(default=None),
) -> dict[str, Any]:
    user = resolve_active_user(x_ha_user_id, x_remote_user_id)
    uid = user["ha_user_id"]
    today_prefix = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    with get_conn() as conn:
        rows = conn.execute(
            "SELECT * FROM food_logs WHERE ha_user_id = ? ORDER BY id DESC LIMIT 100",
            (uid,),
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
            WHERE ha_user_id = ? AND logged_at LIKE ?
            """,
            (uid, f"{today_prefix}%"),
        ).fetchone()
    totals = {k: round(float(today_rows[k]), 1) for k in today_rows.keys()} if today_rows else {}
    return {"entries": [dict(r) for r in rows], "today_totals": totals}


@app.post("/api/food")
def create_food(
    payload: FoodLogCreate,
    x_ha_user_id: str | None = Header(default=None),
    x_remote_user_id: str | None = Header(default=None),
) -> dict[str, Any]:
    user = resolve_active_user(x_ha_user_id, x_remote_user_id)
    uid = user["ha_user_id"]
    now_iso = datetime.now(timezone.utc).isoformat()
    with get_conn() as conn:
        cur = conn.execute(
            """
            INSERT INTO food_logs (
                ha_user_id, food_name, meal_type, calories, protein_g, carbs_g, fat_g,
                fiber_g, sodium_mg, potassium_mg, vitamin_c_mg, vitamin_d_mcg, iron_mg,
                notes, logged_at
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                uid,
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
def delete_food(
    entry_id: int,
    x_ha_user_id: str | None = Header(default=None),
    x_remote_user_id: str | None = Header(default=None),
) -> dict[str, Any]:
    user = resolve_active_user(x_ha_user_id, x_remote_user_id)
    uid = user["ha_user_id"]
    with get_conn() as conn:
        cur = conn.execute(
            "DELETE FROM food_logs WHERE id = ? AND ha_user_id = ?",
            (entry_id, uid),
        )
        conn.commit()
        if cur.rowcount == 0:
            raise HTTPException(status_code=404, detail="Food entry not found.")
    return {"deleted": entry_id}


# ---------------- Logged Workouts & Sets ----------------

@app.get("/api/workouts")
def list_workouts(
    x_ha_user_id: str | None = Header(default=None),
    x_remote_user_id: str | None = Header(default=None),
) -> list[dict[str, Any]]:
    user = resolve_active_user(x_ha_user_id, x_remote_user_id)
    uid = user["ha_user_id"]
    with get_conn() as conn:
        rows = conn.execute(
            "SELECT * FROM workouts WHERE ha_user_id = ? ORDER BY id DESC LIMIT 50",
            (uid,),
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
def create_workout(
    payload: WorkoutCreate,
    x_ha_user_id: str | None = Header(default=None),
    x_remote_user_id: str | None = Header(default=None),
) -> dict[str, Any]:
    user = resolve_active_user(x_ha_user_id, x_remote_user_id)
    uid = user["ha_user_id"]
    live_bpm = None
    if payload.hr_start is None:
        cfg_map = {c["metric_key"]: c for c in get_configured_entities(uid)}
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
                (ha_user_id, title, notes, hr_start, hr_peak, hr_avg, extra_telemetry, created_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                uid,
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

def build_coach_context(user: dict[str, Any], include_recent_workouts: int = 5) -> dict[str, Any]:
    uid = user["ha_user_id"]
    recent_workouts: list[dict[str, Any]] = []
    with get_conn() as conn:
        if include_recent_workouts > 0:
            rows = conn.execute(
                "SELECT id, title, notes, hr_start, hr_peak, hr_avg, created_at "
                "FROM workouts WHERE ha_user_id = ? ORDER BY id DESC LIMIT ?",
                (uid, include_recent_workouts),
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
                FROM food_logs WHERE ha_user_id = ? AND logged_at LIKE ?
                """,
                (uid, f"{today_prefix}%"),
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
                "SELECT id, name, muscle_group, secondary_muscles, uses_plates, bar_weight, default_rest_sec FROM exercise_library"
            ).fetchall()
        ]

    latest_metrics: dict[str, Any] = {}
    for cfg in get_configured_entities(uid):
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
        "user_profile": {
            "name": user.get("display_name"),
            "gender": user.get("gender"),
            "dob": user.get("dob"),
            "age": user.get("age"),
            "height_cm": user.get("height_cm"),
            "goal": user.get("goal"),
        },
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
def ask_coach(
    req: CoachRequest,
    x_ha_user_id: str | None = Header(default=None),
    x_remote_user_id: str | None = Header(default=None),
) -> dict[str, Any]:
    user = resolve_active_user(x_ha_user_id, x_remote_user_id)
    context_payload = build_coach_context(user, req.include_recent_workouts)
    prompt_text = (
        "You are a concise, practical strength, nutrition, and health coach. "
        f"Context (user profile, metrics, workouts, food, equipment/plates, exercise library): {json.dumps(context_payload)}\n\n"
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
def coach_generate_plan(
    req: CoachGeneratePlanRequest,
    x_ha_user_id: str | None = Header(default=None),
    x_remote_user_id: str | None = Header(default=None),
) -> dict[str, Any]:
    user = resolve_active_user(x_ha_user_id, x_remote_user_id)
    context_payload = build_coach_context(user, include_recent_workouts=5)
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
        "You are an expert strength & conditioning coach. Build a tailored workout plan for this user "
        "(considering their profile, gender, age, and goal) using ONLY their available equipment, plates "
        "(respecting achievable bar+plate weights), and preferring exercises from their exercise_library. "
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
        saved = create_template(tpl_payload, x_ha_user_id=user["ha_user_id"])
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
      --bg: #0f1115;
      --surface: #181c23;
      --surface-2: #12151b;
      --border: #282e39;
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
      padding: 18px;
      background: var(--bg);
      color: var(--text);
    }
    .container { max-width: 1180px; margin: 0 auto; }
    .topbar {
      display: flex;
      flex-wrap: wrap;
      align-items: center;
      justify-content: space-between;
      gap: 12px;
      margin-bottom: 18px;
      padding-bottom: 12px;
      border-bottom: 1px solid var(--border);
    }
    .brand-row { display: flex; align-items: center; gap: 12px; flex-wrap: wrap; }
    h1 { margin: 0; font-size: 1.4rem; letter-spacing: -0.01em; }
    h1 span { color: var(--accent); }
    h2 { margin: 0 0 12px; font-size: 1.02rem; color: var(--accent); }
    h3 { margin: 0 0 8px; font-size: 0.94rem; color: var(--text); }
    .user-pill {
      display: flex;
      align-items: center;
      gap: 6px;
      background: var(--surface);
      border: 1px solid var(--border);
      padding: 4px 10px;
      border-radius: 999px;
      font-size: 0.84rem;
    }
    .user-pill select {
      width: auto;
      margin: 0;
      padding: 2px 6px;
      border: none;
      background: transparent;
      color: var(--text);
      font-weight: 600;
    }
    .tabs { display: flex; flex-wrap: wrap; gap: 6px; }
    .tab-btn {
      width: auto;
      margin-top: 0;
      padding: 7px 14px;
      background: var(--surface);
      color: var(--text);
      border: 1px solid var(--border);
      border-radius: 8px;
      font-weight: 600;
      font-size: 0.88rem;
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
    .builder-layout {
      display: grid;
      grid-template-columns: 1.25fr 0.75fr;
      gap: 16px;
      margin-bottom: 16px;
    }
    @media (max-width: 860px) {
      .builder-layout { grid-template-columns: 1fr; }
    }
    .card {
      background: var(--surface);
      border: 1px solid var(--border);
      border-radius: 12px;
      padding: 16px;
    }
    .stats-grid {
      display: grid;
      grid-template-columns: repeat(auto-fit, minmax(135px, 1fr));
      gap: 10px;
      margin-top: 10px;
    }
    .stat-box {
      background: var(--surface-2);
      border: 1px solid var(--border);
      border-radius: 8px;
      padding: 10px;
    }
    .stat-label { font-size: 0.76rem; color: var(--muted); }
    .stat-val { font-size: 1.3rem; font-weight: 700; margin-top: 4px; color: var(--text); }
    label { display: block; font-size: 0.8rem; margin-top: 8px; color: #d1d5db; }
    input, textarea, select, button {
      width: 100%;
      box-sizing: border-box;
      margin-top: 4px;
      padding: 8px 10px;
      border-radius: 7px;
      border: 1px solid var(--border);
      background: var(--surface-2);
      color: var(--text);
      font-size: 0.9rem;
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
    button.secondary:hover { background: rgba(249, 115, 22, 0.24); }
    button.small {
      width: auto;
      padding: 5px 10px;
      margin-top: 0;
      font-size: 0.8rem;
    }
    button.danger {
      background: rgba(239, 68, 68, 0.14);
      color: #fca5a5;
      border: 1px solid rgba(239, 68, 68, 0.35);
      width: auto;
      padding: 5px 10px;
      margin-top: 0;
      font-size: 0.78rem;
    }
    .muted { color: var(--muted); font-size: 0.82rem; }
    .badge {
      display: inline-block;
      padding: 2px 8px;
      border-radius: 999px;
      font-size: 0.74rem;
      font-weight: 600;
      background: var(--accent-soft);
      color: #fdba74;
      border: 1px solid rgba(249, 115, 22, 0.35);
    }
    .badge.ok { background: rgba(34, 197, 94, 0.14); color: #86efac; border-color: rgba(34, 197, 94, 0.35); }
    .badge.warn { background: rgba(234, 179, 8, 0.14); color: #fde047; border-color: rgba(234, 179, 8, 0.35); }
    .log-item { border-bottom: 1px solid var(--border); padding: 10px 0; font-size: 0.88rem; }
    .food-item, .list-row {
      display: flex;
      justify-content: space-between;
      align-items: flex-start;
      gap: 10px;
      border-bottom: 1px solid var(--border);
      padding: 8px 0;
      font-size: 0.86rem;
    }
    .coach-box {
      white-space: pre-wrap;
      background: var(--surface-2);
      border: 1px solid var(--border);
      padding: 10px;
      border-radius: 7px;
      margin-top: 10px;
      min-height: 60px;
      font-size: 0.88rem;
    }
    svg.chart {
      width: 100%;
      height: 180px;
      background: var(--surface-2);
      border: 1px solid var(--border);
      border-radius: 8px;
      margin-top: 8px;
    }
    .row-2 { display: grid; grid-template-columns: 1fr 1fr; gap: 8px; }
    .row-3 { display: grid; grid-template-columns: repeat(3, 1fr); gap: 8px; }
    .row-4 { display: grid; grid-template-columns: repeat(4, 1fr); gap: 8px; }
    .set-table { width: 100%; border-collapse: collapse; margin-top: 8px; font-size: 0.86rem; }
    .set-table th, .set-table td { border-bottom: 1px solid var(--border); padding: 6px; text-align: left; }
    .set-table input { margin-top: 0; padding: 5px 7px; }
    .timer-banner {
      display: flex;
      flex-wrap: wrap;
      align-items: center;
      justify-content: space-between;
      gap: 10px;
      background: var(--surface);
      border: 1px solid var(--accent);
      border-radius: 10px;
      padding: 10px 14px;
      margin-bottom: 16px;
    }
    .timer-clock { font-size: 1.45rem; font-weight: 700; color: var(--accent); }
    .eq-checks { display: flex; flex-wrap: wrap; gap: 6px; margin-top: 6px; }
    .eq-chip {
      display: inline-flex;
      align-items: center;
      gap: 5px;
      background: var(--surface-2);
      border: 1px solid var(--border);
      border-radius: 6px;
      padding: 4px 8px;
      font-size: 0.8rem;
    }
    .eq-chip input { width: auto; margin: 0; }
    details.collapsible {
      background: var(--surface);
      border: 1px solid var(--border);
      border-radius: 12px;
      padding: 12px 16px;
      margin-bottom: 16px;
    }
    details.collapsible summary {
      cursor: pointer;
      font-weight: 700;
      color: var(--accent);
      font-size: 1rem;
      list-style: none;
      display: flex;
      justify-content: space-between;
      align-items: center;
    }
    details.collapsible summary::-webkit-details-marker { display: none; }
    .body-map-box {
      display: flex;
      flex-direction: column;
      align-items: center;
      justify-content: center;
      background: var(--surface-2);
      border: 1px solid var(--border);
      border-radius: 10px;
      padding: 12px;
    }
    .body-svg {
      width: 100%;
      max-width: 240px;
      height: auto;
    }
    .muscle-base { fill: #7c828d; stroke: #1a1e25; stroke-width: 1.4; transition: fill 0.25s ease; }
    .muscle-secondary { fill: rgba(249, 115, 22, 0.42); stroke: #1a1e25; stroke-width: 1.4; }
    .muscle-workout { fill: rgba(249, 115, 22, 0.55); stroke: #1a1e25; stroke-width: 1.4; }
    .muscle-primary { fill: #f97316; stroke: #1a1e25; stroke-width: 1.4; }
    .legend-row { display: flex; flex-wrap: wrap; gap: 10px; justify-content: center; margin-top: 8px; font-size: 0.76rem; color: var(--muted); }
    .dot { display: inline-block; width: 9px; height: 9px; border-radius: 50%; margin-right: 4px; }
  </style>
</head>
<body>
  <div class="container">
    <div class="topbar">
      <div class="brand-row">
        <h1>Health <span>Assistant</span></h1>
        <div class="user-pill">
          <span class="muted">User:</span>
          <select id="active-user-select" onchange="onSwitchUser()"></select>
        </div>
      </div>
      <div class="tabs">
        <button type="button" class="tab-btn active" id="tab-dashboard" onclick="switchTab('dashboard')">Dashboard</button>
        <button type="button" class="tab-btn" id="tab-builder" onclick="switchTab('builder')">Builder</button>
        <button type="button" class="tab-btn" id="tab-live" onclick="switchTab('live')">Live Tracker</button>
        <button type="button" class="tab-btn" id="tab-food" onclick="switchTab('food')">Food Log</button>
        <button type="button" class="tab-btn" id="tab-settings" onclick="switchTab('settings')">Settings</button>
      </div>
    </div>

    <!-- ==================== DASHBOARD TAB ==================== -->
    <div id="view-dashboard" class="view active">
      <div class="card" style="margin-bottom: 16px;">
        <div style="display: flex; justify-content: space-between; align-items: center; gap: 8px; flex-wrap: wrap;">
          <h2 style="margin: 0;">Live Metrics</h2>
          <div style="display: flex; align-items: center; gap: 8px;">
            <span class="muted" id="sync-status">Syncing...</span>
            <button type="button" class="small secondary" onclick="refreshAll()">Refresh</button>
          </div>
        </div>
        <div class="stats-grid" id="stats-grid"></div>
      </div>

      <div class="grid">
        <div class="card">
          <h2>Heart Rate Trend</h2>
          <div class="muted">Live HR (orange) &amp; Resting HR (amber)</div>
          <svg id="hr-chart" class="chart" viewBox="0 0 420 180"></svg>
        </div>

        <div class="card">
          <h2>Metric Trend</h2>
          <div class="row-2">
            <select id="trend-metric" onchange="loadCharts()"></select>
            <div class="row-2" style="gap: 4px;">
              <input id="manual-val" type="number" step="0.1" placeholder="Log value" style="margin-top: 4px;" />
              <button type="button" onclick="addManualValue()" style="margin-top: 4px;">Add</button>
            </div>
          </div>
          <svg id="metric-chart" class="chart" viewBox="0 0 420 180"></svg>
        </div>
      </div>

      <div class="grid">
        <div class="card">
          <h2>AI Health Coach</h2>
          <textarea id="coach-prompt" rows="3" placeholder="Ask about your workouts, recovery, nutrition, or progression..."></textarea>
          <button type="button" onclick="askCoach()">Ask Coach</button>
          <div class="coach-box" id="coach-reply">Coach response will appear here...</div>
        </div>

        <div class="card">
          <h2>Recent Completed Workouts</h2>
          <div id="workout-list" class="muted">Loading...</div>
        </div>
      </div>
    </div>

    <!-- ==================== WORKOUT BUILDER TAB ==================== -->
    <div id="view-builder" class="view">
      <div class="builder-layout">
        <div class="card">
          <h2>Build Workout Plan</h2>
          <div class="row-2">
            <div>
              <label>Plan Name</label>
              <input id="tpl-name" placeholder="e.g. Garage Upper Body A" />
            </div>
            <div>
              <label>Split Tag</label>
              <input id="tpl-tag" placeholder="Push / Pull / Legs" value="Strength" />
            </div>
          </div>

          <div style="border-top: 1px solid var(--border); margin-top: 12px; padding-top: 10px;">
            <label>Select Exercise</label>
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
                <label>Weight</label>
                <input id="b-weight" type="number" step="0.5" value="20" min="0" oninput="previewBuilderPlates()" />
              </div>
              <div>
                <label>Rest (s)</label>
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
                <label>Superset (optional)</label>
                <input id="b-superset" placeholder="e.g. A1" />
              </div>
            </div>
            <div id="builder-plate-preview" class="muted" style="margin-top: 8px;"></div>
            <button type="button" class="secondary" onclick="addExerciseToDraft()">+ Add Exercise</button>
          </div>

          <div id="draft-exercises-list" style="margin-top: 12px;"></div>
          <label>Plan Notes (optional)</label>
          <input id="tpl-notes" placeholder="Warm-up or focus cues" />
          <button type="button" onclick="saveManualTemplate()">Save Workout Plan</button>
          <div class="muted" id="tpl-save-msg" style="margin-top: 6px;"></div>
        </div>

        <div class="card">
          <h2>Target Muscles (<span id="builder-gender-label">Male</span>)</h2>
          <div class="body-map-box">
            <div id="builder-body-svg-wrap" style="width: 100%; display: flex; justify-content: center;"></div>
            <div class="legend-row">
              <span><i class="dot" style="background: #f97316;"></i>Selected Primary</span>
              <span><i class="dot" style="background: rgba(249,115,22,0.55);"></i>Workout Plan</span>
              <span><i class="dot" style="background: rgba(249,115,22,0.35);"></i>Secondary</span>
            </div>
          </div>
          <div id="builder-muscle-summary" class="muted" style="margin-top: 10px; text-align: center;"></div>
        </div>
      </div>

      <div class="card" style="margin-bottom: 16px;">
        <h2>Saved Workout Plans</h2>
        <div id="templates-list"></div>
      </div>

      <details class="collapsible">
        <summary>
          <span>AI Coach Workout Plan Generator</span>
          <span class="muted">Click to expand</span>
        </summary>
        <div style="margin-top: 10px;">
          <div class="muted">Generates and saves a plan tailored to your user profile, equipment, plates, and exercise library.</div>
          <label>Workout Goal</label>
          <textarea id="ai-plan-goal" rows="2" placeholder="e.g. 45-minute push workout using my barbell and dumbbells"></textarea>
          <div class="row-2">
            <div>
              <label>Split Tag</label>
              <input id="ai-plan-tag" value="AI Plan" />
            </div>
            <div>
              <label>&nbsp;</label>
              <button type="button" style="margin-top: 4px;" onclick="generateAiPlan()">Generate &amp; Save Plan</button>
            </div>
          </div>
          <div class="muted" id="ai-plan-msg" style="margin-top: 6px;"></div>
        </div>
      </details>

      <details class="collapsible">
        <summary>
          <span>Exercise Library, Equipment &amp; Plates</span>
          <span class="muted">Click to manage</span>
        </summary>
        <div class="grid" style="margin-top: 12px; margin-bottom: 0;">
          <div>
            <h3>Add Exercise to Library</h3>
            <form id="exercise-lib-form">
              <div class="row-2">
                <div>
                  <label>Exercise Name</label>
                  <input id="ex-name" placeholder="e.g. Incline Barbell Press" required />
                </div>
                <div>
                  <label>Primary Muscle</label>
                  <select id="ex-muscle">
                    <option value="Chest">Chest</option>
                    <option value="Back">Back</option>
                    <option value="Shoulders">Shoulders</option>
                    <option value="Biceps">Biceps</option>
                    <option value="Triceps">Triceps</option>
                    <option value="Forearms">Forearms</option>
                    <option value="Core">Core</option>
                    <option value="Quads">Quads</option>
                    <option value="Hamstrings">Hamstrings</option>
                    <option value="Glutes">Glutes</option>
                    <option value="Calves">Calves</option>
                  </select>
                </div>
              </div>
              <label>Secondary Muscles</label>
              <div class="eq-checks" id="ex-sec-muscles">
                <label class="eq-chip"><input type="checkbox" value="Chest" /> Chest</label>
                <label class="eq-chip"><input type="checkbox" value="Back" /> Back</label>
                <label class="eq-chip"><input type="checkbox" value="Shoulders" /> Shoulders</label>
                <label class="eq-chip"><input type="checkbox" value="Biceps" /> Biceps</label>
                <label class="eq-chip"><input type="checkbox" value="Triceps" /> Triceps</label>
                <label class="eq-chip"><input type="checkbox" value="Forearms" /> Forearms</label>
                <label class="eq-chip"><input type="checkbox" value="Core" /> Core</label>
                <label class="eq-chip"><input type="checkbox" value="Quads" /> Quads</label>
                <label class="eq-chip"><input type="checkbox" value="Hamstrings" /> Hamstrings</label>
                <label class="eq-chip"><input type="checkbox" value="Glutes" /> Glutes</label>
                <label class="eq-chip"><input type="checkbox" value="Calves" /> Calves</label>
              </div>
              <div class="row-3">
                <div>
                  <label>Uses Plates?</label>
                  <select id="ex-uses-plates">
                    <option value="1">Yes</option>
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
              <button type="submit">Add Exercise</button>
            </form>
            <div id="exercise-library-list" style="margin-top: 12px;"></div>
          </div>

          <div>
            <h3>Equipment &amp; Plates</h3>
            <form id="equipment-form" style="margin-bottom: 10px;">
              <div class="row-3">
                <div>
                  <label>Equipment</label>
                  <input id="eq-name" placeholder="e.g. EZ Curl Bar" required />
                </div>
                <div>
                  <label>Category</label>
                  <input id="eq-cat" value="Equipment" />
                </div>
                <div>
                  <label>Bar Weight</label>
                  <input id="eq-bar" type="number" step="0.5" value="0" />
                </div>
              </div>
              <button type="submit" class="secondary">+ Add Equipment</button>
            </form>
            <div id="equipment-list"></div>

            <h3 style="margin-top: 14px;">Plates</h3>
            <form id="plate-form">
              <div class="row-3">
                <div>
                  <label>Weight</label>
                  <input id="pl-weight" type="number" step="0.25" placeholder="20" required />
                </div>
                <div>
                  <label>Total Count</label>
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
              <button type="submit" class="secondary">Save Plate</button>
            </form>
            <div id="plates-list" style="margin-top: 10px;"></div>
          </div>
        </div>
      </details>
    </div>

    <!-- ==================== LIVE TRACKER TAB ==================== -->
    <div id="view-live" class="view">
      <div class="timer-banner">
        <div>
          <div class="muted">Live Heart Rate</div>
          <div style="font-size: 1.4rem; font-weight: 700;" id="live-tab-hr">-- bpm</div>
        </div>
        <div>
          <div class="muted">Rest Timer</div>
          <div class="timer-clock" id="rest-timer-display">00:00</div>
        </div>
        <div style="display: flex; gap: 6px; flex-wrap: wrap;">
          <button type="button" class="small secondary" onclick="adjustRestTimer(-15)">-15s</button>
          <button type="button" class="small secondary" onclick="adjustRestTimer(15)">+15s</button>
          <button type="button" class="small secondary" onclick="startRestTimer(90)">90s</button>
          <button type="button" class="small danger" onclick="stopRestTimer()">Stop</button>
        </div>
      </div>

      <div class="builder-layout">
        <div>
          <div class="card" style="margin-bottom: 16px;">
            <div class="row-2">
              <div>
                <label style="margin-top: 0;">Load Saved Plan</label>
                <div class="row-2" style="gap: 6px;">
                  <select id="live-plan-select"></select>
                  <button type="button" style="margin-top: 4px;" onclick="loadSelectedPlanIntoLive()">Load</button>
                </div>
              </div>
              <div>
                <label style="margin-top: 0;">Session Title</label>
                <input id="live-session-title" placeholder="e.g. Garage Upper Body" />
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
                <button type="button" class="secondary" style="margin-top: 4px;" onclick="addAdHocExerciseToLive()">+ Add</button>
              </div>
            </div>
          </div>

          <div id="live-exercises-container"></div>

          <div class="card">
            <h2>Finish &amp; Save Workout</h2>
            <div class="row-3">
              <div>
                <label>Peak BPM</label>
                <input id="live-hr-peak" type="number" placeholder="152" />
              </div>
              <div>
                <label>Avg BPM</label>
                <input id="live-hr-avg" type="number" placeholder="126" />
              </div>
              <div>
                <label>Extra Entities</label>
                <input id="live-extra-entities" placeholder="sensor.rower_distance" />
              </div>
            </div>
            <label>Notes</label>
            <textarea id="live-session-notes" rows="2" placeholder="Session notes"></textarea>
            <button type="button" onclick="finishLiveWorkout()">Complete &amp; Save Workout</button>
            <div class="muted" id="live-save-msg" style="margin-top: 8px;"></div>
          </div>
        </div>

        <div class="card" style="align-self: start;">
          <h2>Muscles Trained</h2>
          <div class="muted" style="margin-bottom: 8px;">Click an exercise card to focus its muscles, or view the full session map.</div>
          <div class="body-map-box">
            <div id="live-body-svg-wrap" style="width: 100%; display: flex; justify-content: center;"></div>
            <div class="legend-row">
              <span><i class="dot" style="background: #f97316;"></i>Focused Exercise</span>
              <span><i class="dot" style="background: rgba(249,115,22,0.55);"></i>Workout Muscles</span>
            </div>
          </div>
          <div id="live-muscle-summary" class="muted" style="margin-top: 10px; text-align: center;"></div>
        </div>
      </div>
    </div>

    <!-- ==================== FOOD LOG TAB ==================== -->
    <div id="view-food" class="view">
      <div class="card" style="margin-bottom: 16px;">
        <h2>Today's Macros &amp; Micros</h2>
        <div class="stats-grid" id="nutrition-totals"></div>
      </div>

      <div class="grid">
        <div class="card">
          <h2>Log Food / Meal</h2>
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

        <div class="card">
          <h2>Food History</h2>
          <div id="food-list" class="muted">Loading...</div>
        </div>
      </div>
    </div>

    <!-- ==================== SETTINGS TAB ==================== -->
    <div id="view-settings" class="view">
      <div class="grid">
        <div class="card">
          <h2>User Profile (Linked to Home Assistant)</h2>
          <div class="muted">Tracks gender (updates muscle diagram), date of birth, height, and goal per Home Assistant user.</div>
          <form id="user-profile-form">
            <div class="row-2">
              <div>
                <label>Display Name</label>
                <input id="u-name" required />
              </div>
              <div>
                <label>Gender (Muscle Map)</label>
                <select id="u-gender">
                  <option value="male">Male</option>
                  <option value="female">Female</option>
                </select>
              </div>
            </div>
            <div class="row-2">
              <div>
                <label>Date of Birth</label>
                <input id="u-dob" type="date" />
              </div>
              <div>
                <label>Height (cm)</label>
                <input id="u-height" type="number" step="0.5" placeholder="178" />
              </div>
            </div>
            <label>Primary Fitness Goal</label>
            <input id="u-goal" placeholder="e.g. Build strength & improve 2.5k run time" />
            <button type="submit">Save User Profile</button>
          </form>
          <div class="muted" id="user-save-msg" style="margin-top: 6px;"></div>

          <div style="border-top: 1px solid var(--border); margin-top: 14px; padding-top: 10px;">
            <h3>Add Local / HA User Profile</h3>
            <div class="row-3">
              <input id="new-u-id" placeholder="User ID (e.g. alex)" />
              <input id="new-u-name" placeholder="Name (e.g. Alex)" />
              <select id="new-u-gender">
                <option value="male">Male</option>
                <option value="female">Female</option>
              </select>
            </div>
            <button type="button" class="secondary" onclick="createNewUserProfile()">+ Add User Profile</button>
          </div>
        </div>

        <div class="card">
          <h2>Entity Assignments (Current User)</h2>
          <div class="muted">Each user can map their own watch heart rate, scale weight, and health entities.</div>
          <div id="entity-inputs"></div>
          <button type="button" onclick="saveEntities()">Save Entity Mappings</button>
          <div class="muted" id="entity-save-msg" style="margin-top: 6px;"></div>

          <div style="border-top: 1px solid var(--border); margin-top: 14px; padding-top: 10px;">
            <h3>Add Custom Metric</h3>
            <form id="custom-metric-form">
              <div class="row-2">
                <div>
                  <label>Metric Label</label>
                  <input id="cm-label" placeholder="e.g. Sleep Score" required />
                </div>
                <div>
                  <label>Unit</label>
                  <input id="cm-unit" placeholder="pts / kcal" />
                </div>
              </div>
              <label>Home Assistant Entity ID</label>
              <input id="cm-entity" placeholder="e.g. sensor.sleep_score" />
              <button type="submit" class="secondary">+ Add Custom Metric</button>
            </form>
            <div class="muted" id="custom-metric-msg" style="margin-top: 6px;"></div>
            <div id="custom-metrics-list" style="margin-top: 10px;"></div>
          </div>
        </div>
      </div>
    </div>
  </div>

  <script>
    let activeUser = { ha_user_id: "default", display_name: "Default Athlete", gender: "male", dob: "", height_cm: 0, goal: "" };
    let allUsers = [];
    let conversationId = null;
    let configuredEntities = [];
    let equipmentInventory = [];
    let platesInventory = [];
    let exerciseLibrary = [];
    let savedTemplates = [];
    let draftPlanExercises = [];

    // Live workout state
    let liveBlocks = [];
    let liveFocusedBlockIdx = 0;
    let liveHrStart = null;
    let liveHrPeak = null;
    let restRemaining = 0;
    let restInterval = null;

    function apiFetch(url, options = {}) {
      const headers = Object.assign({}, options.headers || {}, {
        "X-HA-User-Id": activeUser.ha_user_id || "default",
      });
      return fetch(url, Object.assign({}, options, { headers }));
    }

    function switchTab(tabName) {
      ["dashboard", "builder", "live", "food", "settings"].forEach(t => {
        document.getElementById(`view-${t}`).classList.toggle("active", t === tabName);
        document.getElementById(`tab-${t}`).classList.toggle("active", t === tabName);
      });
      if (tabName === "builder") renderBuilderBodyMap();
      if (tabName === "live") renderLiveBodyMap();
    }

    // ---------- Anatomical Male & Female Muscle SVG Renderer ----------
    function normalizeMuscle(name) {
      const s = String(name || "").trim().toLowerCase();
      if (s.includes("chest") || s.includes("pec")) return "chest";
      if (s.includes("shoulder") || s.includes("delt")) return "shoulders";
      if (s.includes("bicep")) return "biceps";
      if (s.includes("tricep")) return "triceps";
      if (s.includes("forearm") || s.includes("grip")) return "forearms";
      if (s.includes("core") || s.includes("ab") || s.includes("oblique")) return "core";
      if (s.includes("quad")) return "quads";
      if (s.includes("hamstring") || s.includes("posterior")) return "hamstrings";
      if (s.includes("glute")) return "glutes";
      if (s.includes("calv") || s.includes("calf")) return "calves";
      if (s.includes("back") || s.includes("lat") || s.includes("trap")) return "back";
      return "";
    }

    function buildAnatomicalSvg(gender, primarySet, workoutSet, secondarySet) {
      const isFemale = String(gender || "").toLowerCase() === "female";
      const cls = (m) => {
        if (primarySet.has(m)) return "muscle-primary";
        if (workoutSet.has(m)) return "muscle-workout";
        if (secondarySet.has(m)) return "muscle-secondary";
        return "muscle-base";
      };

      // Clean dark silhouette + segmented anatomical muscle regions (Front + Back side-by-side)
      const shoulderW = isFemale ? 16 : 21;
      const waistW = isFemale ? 15 : 19;
      const hipW = isFemale ? 24 : 20;

      return `
      <svg class="body-svg" viewBox="0 0 260 270" xmlns="http://www.w3.org/2000/svg">
        <text x="68" y="14" text-anchor="middle" fill="#9ca3af" font-size="9" font-weight="600">FRONT</text>
        <text x="192" y="14" text-anchor="middle" fill="#9ca3af" font-size="9" font-weight="600">BACK</text>

        <!-- FRONT SILHOUETTE -->
        <circle cx="68" cy="34" r="13" fill="#2c323d" />
        <path d="M61 46 L75 46 L78 56 L58 56 Z" fill="#2c323d" />
        <!-- Shoulders (Front) -->
        <ellipse cx="${68 - shoulderW - 4}" cy="64" rx="${isFemale ? 7 : 9}" ry="11" class="${cls("shoulders")}" />
        <ellipse cx="${68 + shoulderW + 4}" cy="64" rx="${isFemale ? 7 : 9}" ry="11" class="${cls("shoulders")}" />
        <!-- Chest -->
        <path d="M${68 - shoulderW} 56 Q68 62 ${68 + shoulderW} 56 L${68 + waistW + 2} 82 Q68 86 ${68 - waistW - 2} 82 Z" class="${cls("chest")}" />
        <!-- Core / Abs -->
        <path d="M${68 - waistW} 83 L${68 + waistW} 83 L${68 + waistW - 1} 126 L${68 - waistW + 1} 126 Z" class="${cls("core")}" />
        <line x1="68" y1="84" x2="68" y2="125" stroke="#1a1e25" stroke-width="1.3" />
        <line x1="${68 - waistW + 1}" y1="97" x2="${68 + waistW - 1}" y2="97" stroke="#1a1e25" stroke-width="1.2" />
        <line x1="${68 - waistW + 1}" y1="111" x2="${68 + waistW - 1}" y2="111" stroke="#1a1e25" stroke-width="1.2" />
        <!-- Biceps -->
        <ellipse cx="${68 - shoulderW - 7}" cy="88" rx="${isFemale ? 5.2 : 6.5}" ry="14" class="${cls("biceps")}" />
        <ellipse cx="${68 + shoulderW + 7}" cy="88" rx="${isFemale ? 5.2 : 6.5}" ry="14" class="${cls("biceps")}" />
        <!-- Forearms (Front) -->
        <path d="M${68 - shoulderW - 11} 103 L${68 - shoulderW - 3} 103 L${68 - shoulderW - 6} 135 L${68 - shoulderW - 13} 135 Z" class="${cls("forearms")}" />
        <path d="M${68 + shoulderW + 3} 103 L${68 + shoulderW + 11} 103 L${68 + shoulderW + 13} 135 L${68 + shoulderW + 6} 135 Z" class="${cls("forearms")}" />
        <!-- Pelvis -->
        <path d="M${68 - waistW} 127 L${68 + waistW} 127 L${68 + hipW} 142 L${68 - hipW} 142 Z" fill="#2c323d" />
        <!-- Quads -->
        <path d="M${68 - hipW + 2} 142 L66 142 L64 194 L${68 - hipW + 5} 194 Z" class="${cls("quads")}" />
        <path d="M70 142 L${68 + hipW - 2} 142 L${68 + hipW - 5} 194 L72 194 Z" class="${cls("quads")}" />
        <!-- Knees & Shins/Calves (Front) -->
        <rect x="${68 - hipW + 6}" y="195" width="12" height="10" rx="3" fill="#2c323d" />
        <rect x="72" y="195" width="12" height="10" rx="3" fill="#2c323d" />
        <path d="M${68 - hipW + 6} 206 L63 206 L61 250 L${68 - hipW + 8} 250 Z" class="${cls("calves")}" />
        <path d="M73 206 L${68 + hipW - 6} 206 L${68 + hipW - 8} 250 L75 250 Z" class="${cls("calves")}" />

        <!-- BACK SILHOUETTE -->
        <circle cx="192" cy="34" r="13" fill="#2c323d" />
        <path d="M185 46 L199 46 L202 56 L182 56 Z" fill="#2c323d" />
        <!-- Rear Shoulders -->
        <ellipse cx="${192 - shoulderW - 4}" cy="64" rx="${isFemale ? 7 : 9}" ry="11" class="${cls("shoulders")}" />
        <ellipse cx="${192 + shoulderW + 4}" cy="64" rx="${isFemale ? 7 : 9}" ry="11" class="${cls("shoulders")}" />
        <!-- Back (Traps & Lats) -->
        <path d="M183 54 L201 54 L${192 + shoulderW} 66 L${192 + waistW} 118 L${192 - waistW} 118 L${192 - shoulderW} 66 Z" class="${cls("back")}" />
        <line x1="192" y1="56" x2="192" y2="118" stroke="#1a1e25" stroke-width="1.3" />
        <!-- Triceps -->
        <ellipse cx="${192 - shoulderW - 7}" cy="88" rx="${isFemale ? 5.2 : 6.5}" ry="14" class="${cls("triceps")}" />
        <ellipse cx="${192 + shoulderW + 7}" cy="88" rx="${isFemale ? 5.2 : 6.5}" ry="14" class="${cls("triceps")}" />
        <!-- Forearms (Back) -->
        <path d="M${192 - shoulderW - 11} 103 L${192 - shoulderW - 3} 103 L${192 - shoulderW - 6} 135 L${192 - shoulderW - 13} 135 Z" class="${cls("forearms")}" />
        <path d="M${192 + shoulderW + 3} 103 L${192 + shoulderW + 11} 103 L${192 + shoulderW + 13} 135 L${192 + shoulderW + 6} 135 Z" class="${cls("forearms")}" />
        <!-- Glutes -->
        <path d="M${192 - waistW} 119 L192 119 L192 146 L${192 - hipW} 144 Z" class="${cls("glutes")}" />
        <path d="M192 119 L${192 + waistW} 119 L${192 + hipW} 144 L192 146 Z" class="${cls("glutes")}" />
        <!-- Hamstrings -->
        <path d="M${192 - hipW + 2} 146 L190 146 L188 194 L${192 - hipW + 5} 194 Z" class="${cls("hamstrings")}" />
        <path d="M194 146 L${192 + hipW - 2} 146 L${192 + hipW - 5} 194 L196 194 Z" class="${cls("hamstrings")}" />
        <!-- Calves (Back) -->
        <path d="M${192 - hipW + 5} 200 L188 200 L186 250 L${192 - hipW + 8} 250 Z" class="${cls("calves")}" />
        <path d="M196 200 L${192 + hipW - 5} 200 L${192 + hipW - 8} 250 L198 250 Z" class="${cls("calves")}" />
      </svg>`;
    }

    function renderBuilderBodyMap() {
      const selId = Number(document.getElementById("builder-ex-select").value);
      const selectedEx = exerciseLibrary.find(e => e.id === selId);

      const primary = new Set();
      const secondary = new Set();
      const workout = new Set();

      if (selectedEx) {
        const p = normalizeMuscle(selectedEx.muscle_group);
        if (p) primary.add(p);
        (selectedEx.secondary_muscles || []).forEach(sm => {
          const n = normalizeMuscle(sm);
          if (n && !primary.has(n)) secondary.add(n);
        });
      }

      draftPlanExercises.forEach(item => {
        const ex = exerciseLibrary.find(e => e.id === item.exercise_id || e.name.toLowerCase() === item.exercise_name.toLowerCase());
        if (ex) {
          const p = normalizeMuscle(ex.muscle_group);
          if (p) workout.add(p);
          (ex.secondary_muscles || []).forEach(sm => {
            const n = normalizeMuscle(sm);
            if (n) secondary.add(n);
          });
        }
      });

      const gender = activeUser.gender || "male";
      document.getElementById("builder-gender-label").textContent = gender === "female" ? "Female" : "Male";
      document.getElementById("builder-body-svg-wrap").innerHTML = buildAnatomicalSvg(gender, primary, workout, secondary);

      const allMuscles = Array.from(new Set([...primary, ...workout, ...secondary]));
      document.getElementById("builder-muscle-summary").textContent = allMuscles.length
        ? "Targeted: " + allMuscles.map(m => m.charAt(0).toUpperCase() + m.slice(1)).join(", ")
        : "Select an exercise to preview targeted muscles.";
    }

    function renderLiveBodyMap() {
      const primary = new Set();
      const workout = new Set();
      const secondary = new Set();

      liveBlocks.forEach((blk, idx) => {
        const ex = exerciseLibrary.find(e => e.name.toLowerCase() === blk.exercise_name.toLowerCase());
        const p = normalizeMuscle(blk.muscle_group || ex?.muscle_group || "");
        const secs = blk.secondary_muscles || ex?.secondary_muscles || [];

        if (idx === liveFocusedBlockIdx) {
          if (p) primary.add(p);
          secs.forEach(sm => {
            const n = normalizeMuscle(sm);
            if (n && !primary.has(n)) secondary.add(n);
          });
        } else {
          if (p) workout.add(p);
          secs.forEach(sm => {
            const n = normalizeMuscle(sm);
            if (n) secondary.add(n);
          });
        }
      });

      const gender = activeUser.gender || "male";
      document.getElementById("live-body-svg-wrap").innerHTML = buildAnatomicalSvg(gender, primary, workout, secondary);

      const allMuscles = Array.from(new Set([...primary, ...workout, ...secondary]));
      document.getElementById("live-muscle-summary").textContent = allMuscles.length
        ? "Active Session Muscles: " + allMuscles.map(m => m.charAt(0).toUpperCase() + m.slice(1)).join(", ")
        : "Load a plan or add exercises to highlight trained muscles.";
    }

    // ---------- Users Management ----------
    async function loadUsers(preserveCurrent = false) {
      const res = await apiFetch("api/users");
      const data = await res.json();
      allUsers = data.users || [];
      if (!preserveCurrent || !allUsers.some(u => u.ha_user_id === activeUser.ha_user_id)) {
        activeUser = data.active_user || allUsers[0] || activeUser;
      } else {
        activeUser = allUsers.find(u => u.ha_user_id === activeUser.ha_user_id) || activeUser;
      }

      const sel = document.getElementById("active-user-select");
      sel.innerHTML = allUsers.map(u =>
        `<option value="${u.ha_user_id}">${u.display_name}</option>`
      ).join("");
      sel.value = activeUser.ha_user_id;

      populateUserProfileForm();
      renderBuilderBodyMap();
      renderLiveBodyMap();
    }

    function populateUserProfileForm() {
      document.getElementById("u-name").value = activeUser.display_name || "";
      document.getElementById("u-gender").value = activeUser.gender || "male";
      document.getElementById("u-dob").value = activeUser.dob || "";
      document.getElementById("u-height").value = activeUser.height_cm || "";
      document.getElementById("u-goal").value = activeUser.goal || "";
    }

    async function onSwitchUser() {
      const chosenId = document.getElementById("active-user-select").value;
      const found = allUsers.find(u => u.ha_user_id === chosenId);
      if (found) {
        activeUser = found;
        populateUserProfileForm();
        conversationId = null;
        await reloadUserScopedData();
      }
    }

    async function reloadUserScopedData() {
      await loadEntities();
      await loadEquipmentAndLibrary();
      await loadTemplates();
      await refreshAll();
      await loadFood();
      await loadWorkouts();
      renderBuilderBodyMap();
      renderLiveBodyMap();
    }

    document.getElementById("user-profile-form").addEventListener("submit", async (ev) => {
      ev.preventDefault();
      const body = {
        ha_user_id: activeUser.ha_user_id,
        display_name: document.getElementById("u-name").value.trim(),
        ha_username: activeUser.ha_username || "",
        gender: document.getElementById("u-gender").value,
        dob: document.getElementById("u-dob").value,
        height_cm: Number(document.getElementById("u-height").value || 0),
        goal: document.getElementById("u-goal").value.trim(),
      };
      const res = await apiFetch("api/users", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify(body),
      });
      const msg = document.getElementById("user-save-msg");
      if (res.ok) {
        activeUser = await res.json();
        await loadUsers(true);
        msg.textContent = "User profile saved.";
      } else {
        msg.textContent = "Failed to save profile.";
      }
    });

    async function createNewUserProfile() {
      const uid = document.getElementById("new-u-id").value.trim().toLowerCase().replace(/[^a-z0-9_-]/g, "_");
      const name = document.getElementById("new-u-name").value.trim();
      const gender = document.getElementById("new-u-gender").value;
      if (!uid || !name) return;
      const res = await apiFetch("api/users", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ ha_user_id: uid, display_name: name, gender }),
      });
      if (res.ok) {
        activeUser = await res.json();
        document.getElementById("new-u-id").value = "";
        document.getElementById("new-u-name").value = "";
        await loadUsers(true);
        await reloadUserScopedData();
      }
    }

    // ---------- Client-side Plate Calculator ----------
    function calcPlatesClient(targetWeight, barWeight) {
      const unit = platesInventory.length ? platesInventory[0].unit : "kg";
      if (targetWeight <= 0) {
        return { achievable: true, text: "Bodyweight / no plates" };
      }
      if (targetWeight < barWeight) {
        return {
          achievable: false,
          text: `Target ${targetWeight}${unit} is below bar weight (${barWeight}${unit})`,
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
        apiFetch("api/equipment"),
        apiFetch("api/exercises"),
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
      if (ex) {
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
      renderBuilderBodyMap();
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
      const res = await apiFetch("api/equipment", {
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
      await apiFetch(`api/equipment/${id}`, { method: "DELETE" });
      await loadEquipmentAndLibrary();
    }

    document.getElementById("plate-form").addEventListener("submit", async (ev) => {
      ev.preventDefault();
      const body = {
        weight: Number(document.getElementById("pl-weight").value),
        quantity: Number(document.getElementById("pl-qty").value),
        unit: document.getElementById("pl-unit").value,
      };
      const res = await apiFetch("api/plates", {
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
      await apiFetch(`api/plates/${id}`, { method: "DELETE" });
      await loadEquipmentAndLibrary();
      await loadTemplates();
    }

    document.getElementById("exercise-lib-form").addEventListener("submit", async (ev) => {
      ev.preventDefault();
      const checkedEq = Array.from(document.querySelectorAll("#ex-eq-checkboxes input:checked")).map(c => c.value);
      const checkedSec = Array.from(document.querySelectorAll("#ex-sec-muscles input:checked")).map(c => c.value);
      const body = {
        name: document.getElementById("ex-name").value.trim(),
        muscle_group: document.getElementById("ex-muscle").value,
        secondary_muscles: checkedSec,
        uses_plates: document.getElementById("ex-uses-plates").value === "1",
        bar_weight: Number(document.getElementById("ex-bar-weight").value || 0),
        default_rest_sec: Number(document.getElementById("ex-rest").value || 90),
        equipment_required: checkedEq,
      };
      const res = await apiFetch("api/exercises", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify(body),
      });
      if (res.ok) {
        document.getElementById("ex-name").value = "";
        document.querySelectorAll("#ex-eq-checkboxes input:checked, #ex-sec-muscles input:checked").forEach(c => { c.checked = false; });
        await loadEquipmentAndLibrary();
      }
    });

    async function deleteExercise(id) {
      await apiFetch(`api/exercises/${id}`, { method: "DELETE" });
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
      renderBuilderBodyMap();
    }

    function removeDraftExercise(idx) {
      draftPlanExercises.splice(idx, 1);
      renderDraftExercises();
      renderBuilderBodyMap();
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
        el.innerHTML = `<div class="muted">No exercises added to this plan yet.</div>`;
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
              <span class="muted">${item.sets_count} × ${item.target_reps} @ ${item.target_weight} • Rest ${item.rest_sec}s</span>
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
      const res = await apiFetch("api/templates", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify(body),
      });
      if (res.ok) {
        document.getElementById("tpl-name").value = "";
        document.getElementById("tpl-notes").value = "";
        draftPlanExercises = [];
        renderDraftExercises();
        renderBuilderBodyMap();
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
      msg.textContent = "Generating and saving plan...";
      const res = await apiFetch("api/coach/generate-plan", {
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
      const res = await apiFetch("api/templates");
      savedTemplates = await res.json();

      const liveSel = document.getElementById("live-plan-select");
      liveSel.innerHTML = savedTemplates.length
        ? savedTemplates.map(t => `<option value="${t.id}">${t.name} (${t.split_tag})</option>`).join("")
        : `<option value="">No saved plans yet</option>`;

      const listEl = document.getElementById("templates-list");
      if (!savedTemplates.length) {
        listEl.innerHTML = `<div class="muted">No saved workout plans yet.</div>`;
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
              • <strong>${ex.exercise_name}</strong> (${ex.sets_count}×${ex.target_reps} @ ${ex.target_weight}, ${ex.rest_sec}s) ${badge}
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
                <button type="button" class="small" onclick="startLiveFromTemplate(${tpl.id})">Start Live</button>
                <button type="button" class="danger" onclick="deleteTemplate(${tpl.id})">Delete</button>
              </div>
            </div>
            ${exHtml}
          </div>
        `;
      }).join("");
    }

    async function deleteTemplate(tplId) {
      await apiFetch(`api/templates/${tplId}`, { method: "DELETE" });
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
          muscle_group: ex.muscle_group || "",
          secondary_muscles: ex.secondary_muscles || [],
          superset_group: ex.superset_group || "",
          uses_plates: Boolean(ex.uses_plates),
          bar_weight: Number(ex.bar_weight || 20),
          equipment_required: ex.equipment_required || [],
          sets,
        };
      });
      liveFocusedBlockIdx = 0;
      liveHrStart = null;
      liveHrPeak = null;
      renderLiveBlocks();
      renderLiveBodyMap();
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
        muscle_group: ex.muscle_group || "",
        secondary_muscles: ex.secondary_muscles || [],
        superset_group: "",
        uses_plates: Boolean(ex.uses_plates),
        bar_weight: Number(ex.bar_weight || 20),
        equipment_required: ex.equipment_required || [],
        sets,
      });
      liveFocusedBlockIdx = liveBlocks.length - 1;
      renderLiveBlocks();
      renderLiveBodyMap();
    }

    function focusLiveBlock(idx) {
      liveFocusedBlockIdx = idx;
      renderLiveBlocks();
      renderLiveBodyMap();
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
      liveFocusedBlockIdx = blockIdx;
      if (checked && s.rest_sec > 0) {
        startRestTimer(s.rest_sec);
      }
      renderLiveBlocks();
      renderLiveBodyMap();
    }

    function renderLiveBlocks() {
      const container = document.getElementById("live-exercises-container");
      if (!liveBlocks.length) {
        container.innerHTML = `<div class="card" style="margin-bottom: 16px;"><div class="muted">Load a saved plan above or quick-add an exercise to begin.</div></div>`;
        return;
      }
      container.innerHTML = liveBlocks.map((blk, bIdx) => {
        const isFocused = bIdx === liveFocusedBlockIdx;
        const nextSet = blk.sets.find(s => !s.completed) || blk.sets[blk.sets.length - 1];
        const activeWeight = nextSet ? Number(nextSet.actual_weight || 0) : 0;
        const plateInfo = blk.uses_plates ? calcPlatesClient(activeWeight, blk.bar_weight) : null;

        const rowsHtml = blk.sets.map((s, sIdx) => `
          <tr style="${s.completed ? "opacity: 0.6;" : ""}">
            <td>${s.set_number} <span class="muted">(${s.set_type})</span></td>
            <td class="muted">${s.target_reps} × ${s.target_weight}</td>
            <td><input type="number" step="0.5" value="${s.actual_weight}" onchange="updateLiveSetField(${bIdx}, ${sIdx}, 'actual_weight', this.value)" /></td>
            <td><input type="number" value="${s.actual_reps}" onchange="updateLiveSetField(${bIdx}, ${sIdx}, 'actual_reps', this.value)" /></td>
            <td><input type="checkbox" style="width: 19px; height: 19px;" ${s.completed ? "checked" : ""} onchange="toggleLiveSetComplete(${bIdx}, ${sIdx}, this.checked)" /></td>
          </tr>
        `).join("");

        return `
          <div class="card" onclick="focusLiveBlock(${bIdx})" style="margin-bottom: 14px; cursor: pointer; ${isFocused ? "border-color: var(--accent);" : ""}">
            <div style="display: flex; justify-content: space-between; align-items: center; gap: 8px; flex-wrap: wrap;">
              <div>
                <h2 style="margin-bottom: 2px;">${blk.exercise_name} ${blk.superset_group ? `<span class="badge">${blk.superset_group}</span>` : ""}</h2>
                <div class="muted">Equipment: ${(blk.equipment_required || []).join(", ") || "None"}</div>
              </div>
              <button type="button" class="small secondary" onclick="event.stopPropagation(); addSetToLiveBlock(${bIdx})">+ Set</button>
            </div>
            ${plateInfo ? `<div style="margin-top: 6px;"><span class="badge ${plateInfo.achievable ? "ok" : "warn"}">${plateInfo.text}</span></div>` : ""}
            <table class="set-table" onclick="event.stopPropagation()">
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
      const res = await apiFetch("api/workouts", {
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
        renderLiveBodyMap();
        msg.textContent = "Workout and sets saved!";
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
      const res = await apiFetch("api/entities");
      const list = await res.json();
      renderEntityForm(list);
    }

    async function saveEntities() {
      const inputs = document.querySelectorAll("#entity-inputs input[data-metric-key]");
      const entities = {};
      inputs.forEach(inp => {
        entities[inp.dataset.metricKey] = inp.value.trim();
      });
      const res = await apiFetch("api/entities", {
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
        unit_hint: document.getElementById("cm-unit").value.trim(),
        entity_id: document.getElementById("cm-entity").value.trim(),
      };
      const res = await apiFetch("api/entities/custom", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify(body),
      });
      const data = await res.json();
      if (res.ok) {
        document.getElementById("cm-label").value = "";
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
      const res = await apiFetch(`api/entities/${encodeURIComponent(metricKey)}`, {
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
        const m = metrics[key] || { label: key, state: "--", unit: "" };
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
      const w = 420, h = 180, padL = 42, padR = 14, padT = 14, padB = 34;
      const allVals = pointsList
        .flatMap(p => p.points.map(pt => Number(pt.value)))
        .filter(v => !Number.isNaN(v));
      if (!allVals.length) {
        svg.innerHTML = `
          <text x="210" y="82" text-anchor="middle" fill="#9ca3af" font-size="13">No recorded data points yet</text>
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
        apiFetch("api/history/live_hr?limit=40"),
        apiFetch("api/history/resting_hr?limit=40"),
      ]);
      const [livePts, restPts] = await Promise.all([liveRes.json(), restRes.json()]);
      drawLineSeries(document.getElementById("hr-chart"), [
        { points: livePts, color: "#f97316" },
        { points: restPts, color: "#fdba74" },
      ]);

      const metricKey = document.getElementById("trend-metric").value || "weight";
      const mRes = await apiFetch(`api/history/${encodeURIComponent(metricKey)}?limit=40`);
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
      await apiFetch("api/history/manual", {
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
          <div class="stat-val" style="font-size: 1.08rem;">${b.val}</div>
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
      const res = await apiFetch("api/food");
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
      const res = await apiFetch("api/food", {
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
      const res = await apiFetch(`api/food/${id}`, { method: "DELETE" });
      if (res.ok) {
        await loadFood();
      }
    }

    async function refreshTelemetry() {
      const statusEl = document.getElementById("sync-status");
      try {
        const res = await apiFetch("api/telemetry?record=true");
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
          ? `Synced ${new Date().toLocaleTimeString()} (some unavailable)`
          : `Synced ${new Date().toLocaleTimeString()}`;
      } catch (e) {
        statusEl.textContent = "Sync error";
      }
    }

    async function refreshAll() {
      await refreshTelemetry();
      await loadCharts();
    }

    async function loadWorkouts() {
      const res = await apiFetch("api/workouts");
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
            <span class="muted">Start HR: ${w.hr_start ?? "-"} | Peak HR: ${w.hr_peak ?? "-"} | Sets: ${completedSets.length} | Volume: ${Math.round(vol)}</span>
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
      const res = await apiFetch("api/coach", {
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
      await loadUsers(false);
      await reloadUserScopedData();
      renderDraftExercises();
      renderLiveBlocks();
      setInterval(refreshAll, 15000);
    })();
  </script>
</body>
</html>
"""
