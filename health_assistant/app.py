from contextlib import asynccontextmanager
import json
import os
import re
import sqlite3
from datetime import datetime, timezone, date, timedelta
from pathlib import Path
from typing import Any

import requests
from fastapi import FastAPI, HTTPException, Header
from fastapi.responses import HTMLResponse, Response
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
    "bp_systolic": "",
    "bp_diastolic": "",
    "weight": "",
    "body_fat": "",
    "active_calories": "",
    "hrv": "",
    "sleep_hours": "",
    "sleep_fell_asleep": "",
    "sleep_woke_up": "",
    "sleep_latency_min": "",
    "sleep_awake_min": "",
    "sleep_out_of_bed_min": "",
    "steps": "",
    "hydration_ml": "",
    "oralb_state": "",
    "oralb_time": "",
    "oralb_sector": "",
    "oralb_mode": "",
    "last_showered": "",
}
if DEFAULT_ENTITIES["live_hr"] == "null":
    DEFAULT_ENTITIES["live_hr"] = "sensor.pixel_watch_heart_rate"

BUILTIN_KEYS = set(DEFAULT_ENTITIES.keys())

ALL_20_MUSCLES = [
    ("chest", "Chest"),
    ("upper_chest", "Upper Chest"),
    ("front_delts", "Front Delts"),
    ("side_delts", "Side Delts"),
    ("rear_delts", "Rear Delts"),
    ("traps", "Traps"),
    ("lats", "Lats"),
    ("upper_back", "Upper Back"),
    ("lower_back", "Lower Back"),
    ("biceps", "Biceps"),
    ("triceps", "Triceps"),
    ("forearms", "Forearms"),
    ("abs", "Abs"),
    ("obliques", "Obliques"),
    ("hip_flexors", "Hip Flexors"),
    ("quads", "Quads"),
    ("hamstrings", "Hamstrings"),
    ("glutes", "Glutes"),
    ("adductors", "Adductors"),
    ("calves", "Calves"),
]

DEFAULT_RECOVERY_HOURS: dict[str, int] = {
    "chest": 48,
    "upper_chest": 48,
    "front_delts": 48,
    "side_delts": 36,
    "rear_delts": 48,
    "traps": 48,
    "lats": 48,
    "upper_back": 48,
    "lower_back": 72,
    "biceps": 36,
    "triceps": 36,
    "forearms": 36,
    "abs": 48,
    "obliques": 48,
    "hip_flexors": 36,
    "quads": 72,
    "hamstrings": 72,
    "glutes": 72,
    "adductors": 36,
    "calves": 36,
}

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
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS ha_users (
                ha_user_id TEXT PRIMARY KEY,
                display_name TEXT NOT NULL,
                ha_username TEXT DEFAULT '',
                person_entity TEXT DEFAULT '',
                avatar_path TEXT DEFAULT '',
                gender TEXT DEFAULT 'male',
                dob TEXT DEFAULT '',
                height_cm REAL DEFAULT 0,
                goal TEXT DEFAULT '',
                calorie_target REAL DEFAULT 2400,
                protein_target REAL DEFAULT 160,
                bedtime_target TEXT DEFAULT '22:30',
                wake_target TEXT DEFAULT '06:30',
                created_at TEXT NOT NULL
            )
            """
        )
        ensure_column(conn, "ha_users", "person_entity", "TEXT DEFAULT ''")
        ensure_column(conn, "ha_users", "avatar_path", "TEXT DEFAULT ''")
        ensure_column(conn, "ha_users", "calorie_target", "REAL DEFAULT 2400")
        ensure_column(conn, "ha_users", "protein_target", "REAL DEFAULT 160")
        ensure_column(conn, "ha_users", "bedtime_target", "TEXT DEFAULT '22:30'")
        ensure_column(conn, "ha_users", "wake_target", "TEXT DEFAULT '06:30'")

        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS muscle_recovery_hours (
                ha_user_id TEXT NOT NULL DEFAULT 'default',
                muscle_key TEXT NOT NULL,
                recovery_hours INTEGER NOT NULL DEFAULT 48,
                PRIMARY KEY (ha_user_id, muscle_key)
            )
            """
        )

        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS sleep_logs (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                ha_user_id TEXT NOT NULL DEFAULT 'default',
                sleep_date TEXT NOT NULL,
                fell_asleep_time TEXT DEFAULT '',
                wake_up_time TEXT DEFAULT '',
                time_to_fall_asleep_min REAL DEFAULT 0,
                time_awake_min REAL DEFAULT 0,
                time_to_get_out_of_bed_min REAL DEFAULT 0,
                duration_hours REAL NOT NULL DEFAULT 0,
                sleep_score INTEGER,
                light_hours REAL DEFAULT 0,
                deep_hours REAL DEFAULT 0,
                rem_hours REAL DEFAULT 0,
                efficiency_pct REAL DEFAULT 0,
                notes TEXT DEFAULT '',
                logged_at TEXT NOT NULL
            )
            """
        )
        ensure_column(conn, "sleep_logs", "fell_asleep_time", "TEXT DEFAULT ''")
        ensure_column(conn, "sleep_logs", "wake_up_time", "TEXT DEFAULT ''")
        ensure_column(conn, "sleep_logs", "time_to_fall_asleep_min", "REAL DEFAULT 0")
        ensure_column(conn, "sleep_logs", "time_awake_min", "REAL DEFAULT 0")
        ensure_column(conn, "sleep_logs", "time_to_get_out_of_bed_min", "REAL DEFAULT 0")
        ensure_column(conn, "sleep_logs", "light_hours", "REAL DEFAULT 0")
        ensure_column(conn, "sleep_logs", "efficiency_pct", "REAL DEFAULT 0")

        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS brushing_logs (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                ha_user_id TEXT NOT NULL DEFAULT 'default',
                duration_sec INTEGER NOT NULL DEFAULT 120,
                mode TEXT DEFAULT 'Daily Clean',
                sectors_completed INTEGER NOT NULL DEFAULT 4,
                notes TEXT DEFAULT '',
                brushed_at TEXT NOT NULL
            )
            """
        )

        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS workouts (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                ha_user_id TEXT NOT NULL DEFAULT 'default',
                title TEXT NOT NULL,
                scheduled_date TEXT DEFAULT '',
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
        ensure_column(conn, "workouts", "scheduled_date", "TEXT DEFAULT ''")

        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS scheduled_workouts (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                ha_user_id TEXT NOT NULL DEFAULT 'default',
                scheduled_date TEXT NOT NULL,
                title TEXT NOT NULL,
                template_id INTEGER,
                notes TEXT DEFAULT '',
                status TEXT DEFAULT 'planned',
                created_at TEXT NOT NULL
            )
            """
        )
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_sched_workouts_user_date "
            "ON scheduled_workouts (ha_user_id, scheduled_date)"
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

        conn.execute("DELETE FROM entity_settings WHERE metric_key = 'workout_toggle'")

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
                water_ml REAL DEFAULT 0,
                notes TEXT DEFAULT '',
                logged_at TEXT NOT NULL
            )
            """
        )
        ensure_column(conn, "food_logs", "ha_user_id", "TEXT NOT NULL DEFAULT 'default'")
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_food_logs_user_time ON food_logs (ha_user_id, logged_at)"
        )
        ensure_column(conn, "food_logs", "water_ml", "REAL DEFAULT 0")

        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS nutrition_goals (
                ha_user_id TEXT PRIMARY KEY,
                calories_kcal REAL NOT NULL DEFAULT 2400,
                protein_g REAL NOT NULL DEFAULT 160,
                carbs_g REAL NOT NULL DEFAULT 260,
                fat_g REAL NOT NULL DEFAULT 75,
                fiber_g REAL NOT NULL DEFAULT 32,
                sodium_mg REAL NOT NULL DEFAULT 2300,
                potassium_mg REAL NOT NULL DEFAULT 3500,
                iron_mg REAL NOT NULL DEFAULT 18,
                vitamin_c_mg REAL NOT NULL DEFAULT 90,
                vitamin_d_mcg REAL NOT NULL DEFAULT 20,
                water_goal_ml REAL NOT NULL DEFAULT 2500
            )
            """
        )
        ensure_column(conn, "nutrition_goals", "water_goal_ml", "REAL NOT NULL DEFAULT 2500")

        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS fasting_sessions (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                ha_user_id TEXT NOT NULL DEFAULT 'default',
                started_at TEXT NOT NULL,
                ended_at TEXT,
                target_hours REAL NOT NULL DEFAULT 16.0,
                notes TEXT DEFAULT ''
            )
            """
        )
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_fasting_user_time "
            "ON fasting_sessions (ha_user_id, started_at)"
        )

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

        now_iso = datetime.now(timezone.utc).isoformat()
        conn.execute(
            """
            INSERT OR IGNORE INTO ha_users (ha_user_id, display_name, ha_username, gender, dob, created_at)
            VALUES ('default', 'Home Assistant User', 'default', 'male', '', ?)
            """,
            (now_iso,),
        )
        seed_user_defaults(conn, "default")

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
                ("Barbell Bench Press", "Chest", json.dumps(["Triceps", "Front Delts"]), json.dumps(["Olympic Barbell", "Adjustable Bench", "Power Rack"]), 1, 20.0, 120, ""),
                ("Incline Dumbbell Press", "Upper Chest", json.dumps(["Front Delts", "Triceps"]), json.dumps(["Dumbbells", "Adjustable Bench"]), 0, 0.0, 90, ""),
                ("Barbell Back Squat", "Quads", json.dumps(["Glutes", "Hamstrings", "Abs"]), json.dumps(["Olympic Barbell", "Power Rack"]), 1, 20.0, 150, ""),
                ("Romanian Deadlift", "Hamstrings", json.dumps(["Glutes", "Lower Back", "Forearms"]), json.dumps(["Olympic Barbell"]), 1, 20.0, 120, ""),
                ("Barbell Bent-Over Row", "Lats", json.dumps(["Upper Back", "Biceps", "Rear Delts", "Lower Back"]), json.dumps(["Olympic Barbell"]), 1, 20.0, 90, ""),
                ("Barbell Shrugs", "Traps", json.dumps(["Forearms"]), json.dumps(["Olympic Barbell"]), 1, 20.0, 75, ""),
                ("Overhead Barbell Press", "Front Delts", json.dumps(["Side Delts", "Triceps", "Abs"]), json.dumps(["Olympic Barbell", "Power Rack"]), 1, 20.0, 120, ""),
                ("Dumbbell Lateral Raises", "Side Delts", json.dumps(["Traps"]), json.dumps(["Dumbbells"]), 0, 0.0, 60, ""),
                ("Pull-Ups", "Lats", json.dumps(["Upper Back", "Biceps", "Forearms"]), json.dumps(["Pull-Up Bar"]), 0, 0.0, 90, ""),
                ("Barbell Bicep Curls", "Biceps", json.dumps(["Forearms"]), json.dumps(["Olympic Barbell"]), 1, 20.0, 60, ""),
                ("Close-Grip Bench Press", "Triceps", json.dumps(["Chest", "Front Delts"]), json.dumps(["Olympic Barbell", "Adjustable Bench"]), 1, 20.0, 90, ""),
                ("Hanging Leg Raises", "Abs", json.dumps(["Obliques", "Hip Flexors", "Forearms"]), json.dumps(["Pull-Up Bar"]), 0, 0.0, 60, ""),
                ("Russian Twists", "Obliques", json.dumps(["Abs"]), json.dumps(["Dumbbells"]), 0, 0.0, 60, ""),
                ("Standing Calf Raises", "Calves", json.dumps([]), json.dumps(["Dumbbells"]), 0, 0.0, 60, ""),
                ("Rowing Ergometer Intervals", "Upper Back", json.dumps(["Lats", "Quads", "Hamstrings", "Abs", "Biceps"]), json.dumps(["Rowing Machine"]), 0, 0.0, 60, ""),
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


def seed_user_defaults(conn: sqlite3.Connection, ha_user_id: str) -> None:
    conn.execute(
        "DELETE FROM entity_settings WHERE ha_user_id = ? AND metric_key = 'last_brushed'",
        (ha_user_id,),
    )
    defaults = [
        (ha_user_id, "live_hr", "Live Heart Rate", DEFAULT_ENTITIES["live_hr"], "bpm", 0),
        (ha_user_id, "resting_hr", "Resting Heart Rate", "", "bpm", 0),
        (ha_user_id, "bp_systolic", "BP Systolic", "", "mmHg", 0),
        (ha_user_id, "bp_diastolic", "BP Diastolic", "", "mmHg", 0),
        (ha_user_id, "weight", "Body Weight", "", "kg", 0),
        (ha_user_id, "body_fat", "Body Fat", "", "%", 0),
        (ha_user_id, "active_calories", "Active Calories", "", "kcal", 0),
        (ha_user_id, "hrv", "HRV", "", "ms", 0),
        (ha_user_id, "sleep_hours", "Sleep Duration", "", "min", 0),
        (ha_user_id, "sleep_fell_asleep", "Fell Asleep Time", "", "", 0),
        (ha_user_id, "sleep_woke_up", "Woke Up Time", "", "", 0),
        (ha_user_id, "sleep_latency_min", "Time to Fall Asleep", "", "min", 0),
        (ha_user_id, "sleep_awake_min", "Time Awake in Night", "", "min", 0),
        (ha_user_id, "sleep_out_of_bed_min", "Time to Get Out of Bed", "", "min", 0),
        (ha_user_id, "steps", "Daily Steps", "", "steps", 0),
        (ha_user_id, "hydration_ml", "Hydration Sensor", "", "ml", 0),
        (ha_user_id, "oralb_state", "Toothbrush Status", "", "", 0),
        (ha_user_id, "oralb_time", "Toothbrush Time", "", "s", 0),
        (ha_user_id, "oralb_sector", "Toothbrush Sector", "", "", 0),
        (ha_user_id, "oralb_mode", "Toothbrush Mode", "", "", 0),
        (ha_user_id, "last_showered", "Last Showered", "", "", 0),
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

    for m_key, _m_label in ALL_20_MUSCLES:
        hrs = DEFAULT_RECOVERY_HOURS.get(m_key, 48)
        conn.execute(
            """
            INSERT OR IGNORE INTO muscle_recovery_hours (ha_user_id, muscle_key, recovery_hours)
            VALUES (?, ?, ?)
            """,
            (ha_user_id, m_key, hrs),
        )

    u_row = conn.execute(
        "SELECT calorie_target, protein_target FROM ha_users WHERE ha_user_id = ?",
        (ha_user_id,),
    ).fetchone()
    cal_def = float(u_row["calorie_target"] or 2400) if u_row else 2400.0
    pro_def = float(u_row["protein_target"] or 160) if u_row else 160.0
    conn.execute(
        """
        INSERT OR IGNORE INTO nutrition_goals (
            ha_user_id, calories_kcal, protein_g, carbs_g, fat_g, fiber_g,
            sodium_mg, potassium_mg, iron_mg, vitamin_c_mg, vitamin_d_mcg, water_goal_ml
        )
        VALUES (?, ?, ?, 260, 75, 32, 2300, 3500, 18, 90, 20, 2500)
        """,
        (ha_user_id, cal_def, pro_def),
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


def ha_base_origin() -> str:
    if HA_URL.endswith("/api"):
        return HA_URL[:-4]
    return HA_URL


def get_ha_state(entity_id: str) -> dict[str, Any]:
    if not HA_TOKEN:
        raise HTTPException(
            status_code=500,
            detail="Missing SUPERVISOR_TOKEN or HA_TOKEN for Home Assistant API.",
        )
    url = f"{HA_URL}/states/{entity_id}"
    try:
        resp = requests.get(url, headers=ha_headers(), timeout=4)
        resp.raise_for_status()
        return resp.json()
    except requests.RequestException as exc:
        raise HTTPException(
            status_code=502,
            detail=f"Failed to read {entity_id} from Home Assistant: {exc}",
        ) from exc


def fire_ha_event(event_type: str, event_data: dict[str, Any]) -> dict[str, Any]:
    if not HA_TOKEN:
        return {"fired": False, "reason": "No HA_TOKEN"}
    clean_event = re.sub(r"[^a-z0-9_]+", "_", event_type.strip().lower())
    url = f"{HA_URL}/events/{clean_event}"
    payload = {
        **event_data,
        "source": "health_assistant",
        "timestamp": datetime.now(timezone.utc).isoformat(),
    }
    try:
        resp = requests.post(url, headers=ha_headers(), json=payload, timeout=8)
        resp.raise_for_status()
        return {"fired": True, "event_type": clean_event, "data": payload}
    except requests.RequestException as exc:
        return {"fired": False, "event_type": clean_event, "error": str(exc)}


def call_ha_service(domain: str, service: str, service_data: dict[str, Any]) -> dict[str, Any]:
    if not HA_TOKEN:
        raise HTTPException(status_code=500, detail="Missing HA_TOKEN / SUPERVISOR_TOKEN.")
    d = re.sub(r"[^a-z0-9_]+", "_", domain.strip().lower())
    s = re.sub(r"[^a-z0-9_]+", "_", service.strip().lower())
    url = f"{HA_URL}/services/{d}/{s}"
    try:
        resp = requests.post(url, headers=ha_headers(), json=service_data, timeout=10)
        resp.raise_for_status()
        return {"called": True, "service": f"{d}.{s}", "result": resp.json()}
    except requests.RequestException as exc:
        raise HTTPException(
            status_code=502,
            detail=f"Failed to call HA service {d}.{s}: {exc}",
        ) from exc


def push_event_to_ha_calendar(ha_calendar_entity: str, title: str, start_date: str, notes: str = "") -> None:
    if not HA_TOKEN or not ha_calendar_entity or not start_date:
        return
    try:
        d_obj = date.fromisoformat(start_date[:10])
        end_date = (d_obj + timedelta(days=1)).isoformat()
    except ValueError:
        end_date = start_date[:10]
    try:
        call_ha_service(
            "calendar",
            "create_event",
            {
                "entity_id": ha_calendar_entity,
                "summary": f"Workout: {title}",
                "description": notes or "Scheduled via Health Assistant",
                "start_date": start_date[:10],
                "end_date": end_date,
            },
        )
    except HTTPException:
        pass


def publish_ha_calendar_state(user: dict[str, Any], events_for_user: list[dict[str, Any]]) -> None:
    if not HA_TOKEN:
        return
    slug_user = re.sub(r"[^a-z0-9_]+", "_", (user.get("ha_user_id") or "default").lower()).strip("_") or "default"
    entity_id = f"sensor.health_assistant_calendar_{slug_user}"
    today_str = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    upcoming = [e for e in events_for_user if (e.get("scheduled_date") or "") >= today_str]
    next_ev = upcoming[0] if upcoming else (events_for_user[0] if events_for_user else None)
    state_val = next_ev["title"] if next_ev else "No Scheduled Workout"
    url = f"{HA_URL}/states/{entity_id}"
    payload = {
        "state": state_val,
        "attributes": {
            "friendly_name": f"Health Assistant Calendar ({user.get('display_name') or 'User'})",
            "icon": "mdi:calendar-heart",
            "user_id": user.get("ha_user_id"),
            "next_date": next_ev.get("scheduled_date") if next_ev else None,
            "next_workout": next_ev.get("title") if next_ev else None,
            "scheduled_count": len(events_for_user),
            "events": events_for_user[:30],
        },
    }
    try:
        requests.post(url, headers=ha_headers(), json=payload, timeout=8)
    except requests.RequestException:
        pass


_PERSON_CACHE: dict[str, Any] = {"ts": 0.0, "data": []}


def fetch_ha_person_entities() -> list[dict[str, Any]]:
    if not HA_TOKEN:
        return []
    now_ts = datetime.now(timezone.utc).timestamp()
    if now_ts - float(_PERSON_CACHE.get("ts") or 0.0) < 15.0:
        return list(_PERSON_CACHE.get("data") or [])
    try:
        resp = requests.get(f"{HA_URL}/states", headers=ha_headers(), timeout=4)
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
                        "entity_picture": attrs.get("entity_picture") or "",
                        "state": st.get("state"),
                    }
                )
        _PERSON_CACHE["ts"] = now_ts
        _PERSON_CACHE["data"] = people
        return people
    except requests.RequestException:
        _PERSON_CACHE["ts"] = now_ts
        _PERSON_CACHE["data"] = []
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


def resolve_signed_in_user(
    x_remote_user_id: str | None = None,
    x_remote_user_name: str | None = None,
    x_remote_user_display_name: str | None = None,
) -> dict[str, Any]:
    ha_people = fetch_ha_person_entities()
    people_by_uid = {p["ha_user_id"]: p for p in ha_people}
    people_by_name = {p["display_name"].lower(): p for p in ha_people}

    rem_id = (x_remote_user_id or "").strip()
    rem_name = (x_remote_user_name or "").strip()
    rem_display = (x_remote_user_display_name or rem_name).strip()

    matched_person = None
    if rem_id and rem_id in people_by_uid:
        matched_person = people_by_uid[rem_id]
    elif rem_display and rem_display.lower() in people_by_name:
        matched_person = people_by_name[rem_display.lower()]
    elif not rem_id and ha_people:
        matched_person = ha_people[0]

    effective_id = rem_id or (matched_person["ha_user_id"] if matched_person else "default")
    effective_name = (
        rem_display
        or (matched_person["display_name"] if matched_person else "")
        or "Home Assistant User"
    )
    person_entity = matched_person["person_entity"] if matched_person else ""
    avatar_path = matched_person["entity_picture"] if matched_person else ""

    with get_conn() as conn:
        now_iso = datetime.now(timezone.utc).isoformat()
        existing = conn.execute(
            "SELECT * FROM ha_users WHERE ha_user_id = ?", (effective_id,)
        ).fetchone()
        if not existing:
            conn.execute(
                """
                INSERT INTO ha_users
                    (ha_user_id, display_name, ha_username, person_entity, avatar_path, gender, dob, created_at)
                VALUES (?, ?, ?, ?, ?, 'male', '', ?)
                """,
                (effective_id, effective_name, rem_name, person_entity, avatar_path, now_iso),
            )
            seed_user_defaults(conn, effective_id)
            conn.commit()
        else:
            new_display = rem_display or (matched_person["display_name"] if matched_person else existing["display_name"])
            conn.execute(
                """
                UPDATE ha_users
                SET display_name = ?,
                    ha_username = COALESCE(NULLIF(?, ''), ha_username),
                    person_entity = COALESCE(NULLIF(?, ''), person_entity),
                    avatar_path = COALESCE(NULLIF(?, ''), avatar_path)
                WHERE ha_user_id = ?
                """,
                (new_display, rem_name, person_entity, avatar_path, effective_id),
            )
            seed_user_defaults(conn, effective_id)
            conn.commit()

        row = conn.execute(
            "SELECT * FROM ha_users WHERE ha_user_id = ?", (effective_id,)
        ).fetchone()
        user_dict = dict(row)
        user_dict["age"] = compute_age(user_dict.get("dob") or "")
        user_dict["has_avatar"] = bool(user_dict.get("avatar_path"))
        user_dict["ingress_authenticated"] = bool(rem_id)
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
        seed_user_defaults(conn, ha_user_id)
        conn.commit()
        rows = conn.execute(
            "SELECT metric_key, label, entity_id, unit_hint, is_custom "
            "FROM entity_settings WHERE ha_user_id = ? AND metric_key != 'workout_toggle' "
            "ORDER BY is_custom ASC, rowid ASC",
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
                "SELECT value FROM metric_history "
                "WHERE ha_user_id = ? AND metric_key = ? AND entity_id = ? ORDER BY id DESC LIMIT 1",
                (ha_user_id, metric_key, entity_id),
            ).fetchone()
            if last is not None and float(last["value"]) == float(value):
                return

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

class UserProfileUpdate(BaseModel):
    display_name: str | None = Field(default=None, max_length=100)
    gender: str = Field(default="male", max_length=20)
    dob: str = Field(default="", max_length=20)
    height_cm: float = Field(default=0.0, ge=0, le=300)
    goal: str = Field(default="", max_length=300)
    calorie_target: float = Field(default=2400.0, ge=500, le=15000)
    protein_target: float = Field(default=160.0, ge=10, le=1000)
    bedtime_target: str = Field(default="22:30", max_length=10)
    wake_target: str = Field(default="06:30", max_length=10)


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


class SleepLogCreate(BaseModel):
    sleep_date: str = Field(..., min_length=8, max_length=20)
    fell_asleep_time: str = Field(default="", max_length=20)
    wake_up_time: str = Field(default="", max_length=20)
    time_to_fall_asleep_min: float = Field(default=0.0, ge=0, le=600)
    time_awake_min: float = Field(default=0.0, ge=0, le=600)
    time_to_get_out_of_bed_min: float = Field(default=0.0, ge=0, le=600)
    duration_hours: float | None = Field(default=None, ge=0, le=24)
    sleep_score: int | None = Field(default=None, ge=0, le=100)
    light_hours: float = Field(default=0.0, ge=0, le=16)
    deep_hours: float = Field(default=0.0, ge=0, le=12)
    rem_hours: float = Field(default=0.0, ge=0, le=12)
    notes: str = Field(default="", max_length=500)


class BrushingLogCreate(BaseModel):
    duration_sec: int = Field(..., ge=1, le=3600)
    mode: str = Field(default="Daily Clean", max_length=50)
    sectors_completed: int = Field(default=4, ge=0, le=8)
    notes: str = Field(default="", max_length=300)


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


class ScheduleWorkoutCreate(BaseModel):
    scheduled_date: str = Field(..., min_length=8, max_length=20)
    title: str = Field(..., min_length=1, max_length=120)
    template_id: int | None = None
    notes: str = Field(default="", max_length=1000)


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
    scheduled_date: str = Field(default="", max_length=20)
    notes: str = Field(default="", max_length=2000)
    hr_start: int | None = None
    hr_peak: int | None = None
    hr_avg: int | None = None
    extra_entities: list[str] = Field(default_factory=list)
    sets: list[WorkoutSetItem] = Field(default_factory=list)


class FastingStartRequest(BaseModel):
    started_at: str | None = None
    target_hours: float = Field(default=16.0, ge=1, le=120)
    notes: str = Field(default="", max_length=400)


class FastingEndRequest(BaseModel):
    ended_at: str | None = None
    notes: str | None = Field(default=None, max_length=400)


class NutritionGoalsUpdate(BaseModel):
    calories_kcal: float = Field(default=2400.0, ge=0, le=25000)
    protein_g: float = Field(default=160.0, ge=0, le=2000)
    carbs_g: float = Field(default=260.0, ge=0, le=3000)
    fat_g: float = Field(default=75.0, ge=0, le=1000)
    fiber_g: float = Field(default=32.0, ge=0, le=500)
    sodium_mg: float = Field(default=2300.0, ge=0, le=50000)
    potassium_mg: float = Field(default=3500.0, ge=0, le=50000)
    iron_mg: float = Field(default=18.0, ge=0, le=1000)
    vitamin_c_mg: float = Field(default=90.0, ge=0, le=10000)
    vitamin_d_mcg: float = Field(default=20.0, ge=0, le=5000)
    water_goal_ml: float = Field(default=2500.0, ge=0, le=20000)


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
    water_ml: float = Field(default=0.0, ge=0, le=15000)
    notes: str = Field(default="", max_length=1000)


class CoachRequest(BaseModel):
    prompt: str = Field(..., min_length=1, max_length=2000)
    conversation_id: str | None = None
    include_recent_workouts: int = Field(default=5, ge=0, le=20)


class CoachGeneratePlanRequest(BaseModel):
    goal: str = Field(..., min_length=1, max_length=1000)
    split_tag: str = Field(default="AI Generated", max_length=50)
    save_to_db: bool = True


class HAEventEmitRequest(BaseModel):
    event_type: str = Field(..., min_length=1, max_length=80)
    data: dict[str, Any] = Field(default_factory=dict)


class HAServiceInvokeRequest(BaseModel):
    domain: str = Field(..., min_length=1, max_length=60)
    service: str = Field(..., min_length=1, max_length=60)
    data: dict[str, Any] = Field(default_factory=dict)


# ---------------- Signed-In Home Assistant User & Avatar Proxy ----------------

@app.get("/api/me")
def get_current_user(
    x_remote_user_id: str | None = Header(default=None),
    x_remote_user_name: str | None = Header(default=None),
    x_remote_user_display_name: str | None = Header(default=None),
) -> dict[str, Any]:
    return resolve_signed_in_user(
        x_remote_user_id=x_remote_user_id,
        x_remote_user_name=x_remote_user_name,
        x_remote_user_display_name=x_remote_user_display_name,
    )


@app.put("/api/me")
def update_current_user(
    payload: UserProfileUpdate,
    x_remote_user_id: str | None = Header(default=None),
    x_remote_user_name: str | None = Header(default=None),
    x_remote_user_display_name: str | None = Header(default=None),
) -> dict[str, Any]:
    user = resolve_signed_in_user(
        x_remote_user_id=x_remote_user_id,
        x_remote_user_name=x_remote_user_name,
        x_remote_user_display_name=x_remote_user_display_name,
    )
    uid = user["ha_user_id"]
    gender_clean = payload.gender.strip().lower()
    if gender_clean not in ("male", "female"):
        gender_clean = "male"
    new_name = (payload.display_name or user["display_name"]).strip()

    with get_conn() as conn:
        conn.execute(
            """
            UPDATE ha_users
            SET display_name = ?, gender = ?, dob = ?, height_cm = ?, goal = ?,
                calorie_target = ?, protein_target = ?, bedtime_target = ?, wake_target = ?
            WHERE ha_user_id = ?
            """,
            (
                new_name,
                gender_clean,
                payload.dob.strip(),
                float(payload.height_cm),
                payload.goal.strip(),
                float(payload.calorie_target),
                float(payload.protein_target),
                payload.bedtime_target.strip() or "22:30",
                payload.wake_target.strip() or "06:30",
                uid,
            ),
        )
        conn.commit()
        row = conn.execute("SELECT * FROM ha_users WHERE ha_user_id = ?", (uid,)).fetchone()
        res = dict(row)
        res["age"] = compute_age(res.get("dob") or "")
        res["has_avatar"] = bool(res.get("avatar_path"))
        res["ingress_authenticated"] = user.get("ingress_authenticated", False)
        return res


@app.get("/api/me/avatar")
def get_user_avatar(
    x_remote_user_id: str | None = Header(default=None),
    x_remote_user_name: str | None = Header(default=None),
    x_remote_user_display_name: str | None = Header(default=None),
):
    user = resolve_signed_in_user(
        x_remote_user_id=x_remote_user_id,
        x_remote_user_name=x_remote_user_name,
        x_remote_user_display_name=x_remote_user_display_name,
    )
    pic_path = (user.get("avatar_path") or "").strip()
    if not pic_path or not HA_TOKEN:
        raise HTTPException(status_code=404, detail="No profile picture available.")

    target_url = pic_path if pic_path.startswith("http") else f"{ha_base_origin()}{pic_path}"
    try:
        resp = requests.get(
            target_url,
            headers={"Authorization": f"Bearer {HA_TOKEN}"},
            timeout=10,
        )
        resp.raise_for_status()
        content_type = resp.headers.get("Content-Type", "image/jpeg")
        return Response(content=resp.content, media_type=content_type)
    except requests.RequestException as exc:
        raise HTTPException(status_code=502, detail=f"Failed to load avatar: {exc}") from exc


# ---------------- Sleep Logs, Sensors & Google-Health-Style Analysis ----------------

def _parse_hhmm_minutes(val: str) -> int | None:
    if not val:
        return None
    s = str(val).strip()
    m = re.search(r"(\d{1,2}):(\d{2})", s)
    if not m:
        return None
    hh = int(m.group(1))
    mm = int(m.group(2))
    if 0 <= hh <= 23 and 0 <= mm <= 59:
        return hh * 60 + mm
    return None


def _extract_hhmm_str(raw_state: Any) -> str:
    if raw_state is None:
        return ""
    s = str(raw_state).strip()
    if not s or s.lower() in ("unknown", "unavailable", "none", "null"):
        return ""
    if "T" in s or " " in s:
        try:
            dt = datetime.fromisoformat(s.replace("Z", "+00:00"))
            return dt.strftime("%H:%M")
        except ValueError:
            pass
    m = re.search(r"(\d{1,2}):(\d{2})", s)
    if m:
        return f"{int(m.group(1)):02d}:{int(m.group(2)):02d}"
    return ""


def _circular_minute_diff(a_min: int, b_min: int) -> int:
    diff = abs(a_min - b_min) % 1440
    return min(diff, 1440 - diff)


def compute_sleep_analysis_and_score(
    duration_hours: float,
    fell_asleep_time: str = "",
    wake_up_time: str = "",
    latency_min: float = 0.0,
    awake_min: float = 0.0,
    out_of_bed_min: float = 0.0,
    deep_hours: float = 0.0,
    rem_hours: float = 0.0,
    light_hours: float = 0.0,
    bedtime_target: str = "22:30",
    wake_target: str = "06:30",
) -> dict[str, Any]:
    # Derive duration from fell_asleep_time -> wake_up_time minus awake_min if duration not explicitly given
    fa_m = _parse_hhmm_minutes(fell_asleep_time)
    wu_m = _parse_hhmm_minutes(wake_up_time)
    calc_dur = float(duration_hours or 0.0)
    if calc_dur <= 0 and fa_m is not None and wu_m is not None:
        span_min = (wu_m - fa_m) % 1440
        asleep_min = max(0.0, span_min - float(awake_min or 0.0))
        calc_dur = round(asleep_min / 60.0, 2)

    asleep_mins = max(0.0, calc_dur * 60.0)
    in_bed_mins = asleep_mins + max(0.0, float(latency_min or 0.0)) + max(0.0, float(awake_min or 0.0)) + max(0.0, float(out_of_bed_min or 0.0))
    efficiency_pct = round((asleep_mins / in_bed_mins) * 100.0, 1) if in_bed_mins > 0 else 0.0

    # 1. Duration Score (max 40 pts; optimal 7.5 - 9.0h)
    if calc_dur <= 0:
        dur_pts = 0.0
    elif 7.5 <= calc_dur <= 9.0:
        dur_pts = 40.0
    elif calc_dur < 7.5:
        dur_pts = max(0.0, 40.0 * (calc_dur / 7.5))
    else:
        dur_pts = max(20.0, 40.0 - (calc_dur - 9.0) * 6.0)

    # 2. Sleep Efficiency & Continuity Score (max 25 pts: latency + WASO + efficiency)
    lat = max(0.0, float(latency_min or 0.0))
    awk = max(0.0, float(awake_min or 0.0))
    oob = max(0.0, float(out_of_bed_min or 0.0))

    lat_pts = 10.0 if lat <= 20 else max(0.0, 10.0 - (lat - 20.0) * 0.25)
    awk_pts = 10.0 if awk <= 15 else max(0.0, 10.0 - (awk - 15.0) * 0.2)
    oob_pts = 5.0 if oob <= 15 else max(0.0, 5.0 - (oob - 15.0) * 0.15)
    continuity_pts = round(lat_pts + awk_pts + oob_pts, 1)

    # 3. Restorative Stages Score (max 20 pts: Deep ~15-25%, REM ~20-25%)
    deep_h = max(0.0, float(deep_hours or 0.0))
    rem_h = max(0.0, float(rem_hours or 0.0))
    light_h = max(0.0, float(light_hours or 0.0))
    if calc_dur > 0 and (deep_h > 0 or rem_h > 0):
        if light_h <= 0:
            light_h = round(max(0.0, calc_dur - deep_h - rem_h), 2)
        deep_pct = (deep_h / calc_dur) * 100.0
        rem_pct = (rem_h / calc_dur) * 100.0
        deep_score = 10.0 if 15.0 <= deep_pct <= 28.0 else max(2.0, 10.0 - abs(deep_pct - 20.0) * 0.4)
        rem_score = 10.0 if 18.0 <= rem_pct <= 28.0 else max(2.0, 10.0 - abs(rem_pct - 22.0) * 0.4)
        stages_pts = round(deep_score + rem_score, 1)
    else:
        # Neutral baseline when stage breakdown isn't supplied
        stages_pts = 14.0 if calc_dur > 0 else 0.0
        if calc_dur > 0 and light_h <= 0:
            light_h = round(calc_dur, 2)

    # 4. Schedule Consistency Score (max 15 pts vs target bedtime & wake time)
    bt_m = _parse_hhmm_minutes(bedtime_target)
    wt_m = _parse_hhmm_minutes(wake_target)
    if fa_m is not None and bt_m is not None and wu_m is not None and wt_m is not None:
        bed_dev = _circular_minute_diff(fa_m, bt_m)
        wake_dev = _circular_minute_diff(wu_m, wt_m)
        avg_dev = (bed_dev + wake_dev) / 2.0
        consistency_pts = 15.0 if avg_dev <= 20 else max(0.0, round(15.0 - (avg_dev - 20.0) * 0.15, 1))
    else:
        consistency_pts = 11.0 if calc_dur > 0 else 0.0

    total_score = int(round(min(100.0, max(0.0, dur_pts + continuity_pts + stages_pts + consistency_pts))))

    if total_score >= 85:
        rating = "Excellent"
    elif total_score >= 70:
        rating = "Good"
    elif total_score >= 55:
        rating = "Fair"
    else:
        rating = "Needs Attention"

    insights: list[str] = []
    if calc_dur < 7.0:
        insights.append(f"Total sleep ({calc_dur}h) was below the 7.5h restorative target.")
    elif calc_dur >= 7.5:
        insights.append(f"Great sleep duration ({calc_dur}h) within your optimal recovery window.")

    if lat > 25:
        insights.append(f"Took {int(round(lat))} min to fall asleep — consider winding down 30 min earlier.")
    elif lat > 0:
        insights.append(f"Healthy sleep onset latency ({int(round(lat))} min).")

    if awk > 25:
        insights.append(f"{int(round(awk))} min awake during the night reduced sleep efficiency to {efficiency_pct}%.")
    elif in_bed_mins > 0:
        insights.append(f"Strong sleep efficiency at {efficiency_pct}%.")

    if oob > 20:
        insights.append(f"Spent {int(round(oob))} min in bed after waking — morning light exposure can help.")

    if calc_dur > 0 and (deep_h > 0 or rem_h > 0):
        d_pct = round((deep_h / calc_dur) * 100.0)
        r_pct = round((rem_h / calc_dur) * 100.0)
        insights.append(f"Stages: {d_pct}% Deep ({deep_h}h) & {r_pct}% REM ({rem_h}h).")

    return {
        "duration_hours": round(calc_dur, 2),
        "light_hours": round(light_h, 2),
        "deep_hours": round(deep_h, 2),
        "rem_hours": round(rem_h, 2),
        "efficiency_pct": efficiency_pct,
        "computed_score": total_score,
        "rating": rating,
        "breakdown": {
            "duration_pts": round(dur_pts, 1),
            "continuity_pts": continuity_pts,
            "stages_pts": stages_pts,
            "consistency_pts": consistency_pts,
        },
        "insights": insights,
    }


@app.get("/api/sleep")
def get_sleep_summary(
    x_remote_user_id: str | None = Header(default=None),
    x_remote_user_name: str | None = Header(default=None),
    x_remote_user_display_name: str | None = Header(default=None),
) -> dict[str, Any]:
    user = resolve_signed_in_user(x_remote_user_id, x_remote_user_name, x_remote_user_display_name)
    uid = user["ha_user_id"]
    cfg_map = {c["metric_key"]: c for c in get_configured_entities(uid)}

    sleep_keys = (
        "sleep_hours",
        "sleep_fell_asleep",
        "sleep_woke_up",
        "sleep_latency_min",
        "sleep_awake_min",
        "sleep_out_of_bed_min",
    )
    ha_live: dict[str, Any] = {}
    for k in sleep_keys:
        ent = (cfg_map.get(k, {}).get("entity_id") or "").strip()
        if not ent:
            ha_live[k] = {"entity_id": "", "state": None, "numeric": None}
            continue
        try:
            st = get_ha_state(ent)
            raw_s = st.get("state")
            ha_live[k] = {
                "entity_id": ent,
                "state": raw_s,
                "numeric": parse_float_or_none(raw_s),
            }
        except HTTPException:
            ha_live[k] = {"entity_id": ent, "state": "error", "numeric": None}

    with get_conn() as conn:
        logs = [
            dict(r)
            for r in conn.execute(
                "SELECT * FROM sleep_logs WHERE ha_user_id = ? ORDER BY sleep_date DESC, id DESC LIMIT 30",
                (uid,),
            ).fetchall()
        ]
        hist_rows = [
            dict(r)
            for r in conn.execute(
                "SELECT value, recorded_at FROM metric_history WHERE ha_user_id = ? AND metric_key = 'sleep_hours' ORDER BY id DESC LIMIT 20",
                (uid,),
            ).fetchall()
        ]

    trend = []
    score_trend = []
    for l in reversed(logs):
        trend.append({
            "value": l["duration_hours"],
            "recorded_at": f"{l['sleep_date']}T07:00:00Z",
        })
        if l.get("sleep_score") is not None:
            score_trend.append({
                "value": l["sleep_score"],
                "recorded_at": f"{l['sleep_date']}T07:00:00Z",
            })
    if not trend and hist_rows:
        trend = list(reversed(hist_rows))

    bed_t = user.get("bedtime_target") or "22:30"
    wake_t = user.get("wake_target") or "06:30"

    # Build live sensor preview / analysis if sensors are assigned
    s_fa = _extract_hhmm_str(ha_live["sleep_fell_asleep"]["state"])
    s_wu = _extract_hhmm_str(ha_live["sleep_woke_up"]["state"])
    raw_s_dur = ha_live["sleep_hours"]["numeric"]
    s_dur = round(float(raw_s_dur) / 60.0, 2) if raw_s_dur is not None else 0.0
    s_lat = ha_live["sleep_latency_min"]["numeric"] or 0.0
    s_awk = ha_live["sleep_awake_min"]["numeric"] or 0.0
    s_oob = ha_live["sleep_out_of_bed_min"]["numeric"] or 0.0

    sensor_preview = compute_sleep_analysis_and_score(
        duration_hours=s_dur,
        fell_asleep_time=s_fa,
        wake_up_time=s_wu,
        latency_min=s_lat,
        awake_min=s_awk,
        out_of_bed_min=s_oob,
        bedtime_target=bed_t,
        wake_target=wake_t,
    )
    sensor_preview["fell_asleep_time"] = s_fa
    sensor_preview["wake_up_time"] = s_wu
    sensor_preview["time_to_fall_asleep_min"] = s_lat
    sensor_preview["time_awake_min"] = s_awk
    sensor_preview["time_to_get_out_of_bed_min"] = s_oob

    latest_log = logs[0] if logs else None
    if latest_log:
        latest_analysis = compute_sleep_analysis_and_score(
            duration_hours=float(latest_log.get("duration_hours") or 0),
            fell_asleep_time=latest_log.get("fell_asleep_time") or "",
            wake_up_time=latest_log.get("wake_up_time") or "",
            latency_min=float(latest_log.get("time_to_fall_asleep_min") or 0),
            awake_min=float(latest_log.get("time_awake_min") or 0),
            out_of_bed_min=float(latest_log.get("time_to_get_out_of_bed_min") or 0),
            deep_hours=float(latest_log.get("deep_hours") or 0),
            rem_hours=float(latest_log.get("rem_hours") or 0),
            light_hours=float(latest_log.get("light_hours") or 0),
            bedtime_target=bed_t,
            wake_target=wake_t,
        )
        if latest_log.get("sleep_score") is not None:
            latest_analysis["computed_score"] = int(latest_log["sleep_score"])
    else:
        latest_analysis = sensor_preview if sensor_preview["duration_hours"] > 0 else None

    # 7-night averages
    recent_7 = logs[:7]
    avg_7d = {
        "duration_hours": round(sum(float(x.get("duration_hours") or 0) for x in recent_7) / len(recent_7), 2) if recent_7 else None,
        "sleep_score": round(sum(float(x.get("sleep_score") or 0) for x in recent_7 if x.get("sleep_score") is not None) / max(1, len([x for x in recent_7 if x.get("sleep_score") is not None]))) if any(x.get("sleep_score") is not None for x in recent_7) else None,
        "efficiency_pct": round(sum(float(x.get("efficiency_pct") or 0) for x in recent_7) / len(recent_7), 1) if recent_7 else None,
    }

    return {
        "bedtime_target": bed_t,
        "wake_target": wake_t,
        "ha_live": ha_live,
        "sensor_preview": sensor_preview,
        "latest": latest_log,
        "latest_analysis": latest_analysis,
        "avg_7d": avg_7d,
        "logs": logs,
        "trend": trend,
        "score_trend": score_trend,
    }


@app.post("/api/sleep")
def create_sleep_log(
    payload: SleepLogCreate,
    x_remote_user_id: str | None = Header(default=None),
    x_remote_user_name: str | None = Header(default=None),
    x_remote_user_display_name: str | None = Header(default=None),
) -> dict[str, Any]:
    user = resolve_signed_in_user(x_remote_user_id, x_remote_user_name, x_remote_user_display_name)
    uid = user["ha_user_id"]
    now_iso = datetime.now(timezone.utc).isoformat()

    analysis = compute_sleep_analysis_and_score(
        duration_hours=float(payload.duration_hours or 0.0),
        fell_asleep_time=payload.fell_asleep_time.strip(),
        wake_up_time=payload.wake_up_time.strip(),
        latency_min=float(payload.time_to_fall_asleep_min or 0.0),
        awake_min=float(payload.time_awake_min or 0.0),
        out_of_bed_min=float(payload.time_to_get_out_of_bed_min or 0.0),
        deep_hours=float(payload.deep_hours or 0.0),
        rem_hours=float(payload.rem_hours or 0.0),
        light_hours=float(payload.light_hours or 0.0),
        bedtime_target=user.get("bedtime_target") or "22:30",
        wake_target=user.get("wake_target") or "06:30",
    )
    final_duration = analysis["duration_hours"]
    if final_duration <= 0:
        raise HTTPException(status_code=400, detail="Enter either sleep duration or valid fell-asleep and wake-up times.")

    final_score = payload.sleep_score if payload.sleep_score is not None else analysis["computed_score"]

    with get_conn() as conn:
        cur = conn.execute(
            """
            INSERT INTO sleep_logs (
                ha_user_id, sleep_date, fell_asleep_time, wake_up_time,
                time_to_fall_asleep_min, time_awake_min, time_to_get_out_of_bed_min,
                duration_hours, sleep_score, light_hours, deep_hours, rem_hours,
                efficiency_pct, notes, logged_at
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                uid,
                payload.sleep_date.strip()[:10],
                payload.fell_asleep_time.strip(),
                payload.wake_up_time.strip(),
                float(payload.time_to_fall_asleep_min or 0.0),
                float(payload.time_awake_min or 0.0),
                float(payload.time_to_get_out_of_bed_min or 0.0),
                final_duration,
                final_score,
                analysis["light_hours"],
                analysis["deep_hours"],
                analysis["rem_hours"],
                analysis["efficiency_pct"],
                payload.notes.strip(),
                now_iso,
            ),
        )
        conn.commit()
        row_id = cur.lastrowid

    record_metric_point(uid, "sleep_hours", "sleep_log", final_duration, "h", allow_duplicate_consecutive=True)
    fire_ha_event(
        "health_assistant_sleep_logged",
        {
            "user_id": uid,
            "user_name": user["display_name"],
            "sleep_date": payload.sleep_date.strip()[:10],
            "fell_asleep_time": payload.fell_asleep_time.strip(),
            "wake_up_time": payload.wake_up_time.strip(),
            "duration_hours": final_duration,
            "sleep_score": final_score,
            "efficiency_pct": analysis["efficiency_pct"],
        },
    )
    return {
        "id": row_id,
        "sleep_date": payload.sleep_date.strip()[:10],
        "duration_hours": final_duration,
        "sleep_score": final_score,
        "analysis": analysis,
    }


@app.post("/api/sleep/sync-sensors")
def sync_sleep_from_sensors(
    sleep_date: str | None = None,
    x_remote_user_id: str | None = Header(default=None),
    x_remote_user_name: str | None = Header(default=None),
    x_remote_user_display_name: str | None = Header(default=None),
) -> dict[str, Any]:
    summary = get_sleep_summary(x_remote_user_id, x_remote_user_name, x_remote_user_display_name)
    prev = summary.get("sensor_preview") or {}
    if float(prev.get("duration_hours") or 0) <= 0:
        raise HTTPException(
            status_code=400,
            detail="Sleep sensors do not currently report enough data (fell asleep / wake up or duration) to log.",
        )
    target_date = (sleep_date or datetime.now(timezone.utc).strftime("%Y-%m-%d")).strip()[:10]
    payload = SleepLogCreate(
        sleep_date=target_date,
        fell_asleep_time=prev.get("fell_asleep_time") or "",
        wake_up_time=prev.get("wake_up_time") or "",
        time_to_fall_asleep_min=float(prev.get("time_to_fall_asleep_min") or 0),
        time_awake_min=float(prev.get("time_awake_min") or 0),
        time_to_get_out_of_bed_min=float(prev.get("time_to_get_out_of_bed_min") or 0),
        duration_hours=float(prev.get("duration_hours") or 0),
        sleep_score=int(prev.get("computed_score") or 0),
        notes="Synced from Home Assistant sleep sensors",
    )
    return create_sleep_log(payload, x_remote_user_id, x_remote_user_name, x_remote_user_display_name)


@app.delete("/api/sleep/{sleep_id}")
def delete_sleep_log(
    sleep_id: int,
    x_remote_user_id: str | None = Header(default=None),
    x_remote_user_name: str | None = Header(default=None),
    x_remote_user_display_name: str | None = Header(default=None),
) -> dict[str, Any]:
    user = resolve_signed_in_user(x_remote_user_id, x_remote_user_name, x_remote_user_display_name)
    uid = user["ha_user_id"]
    with get_conn() as conn:
        cur = conn.execute("DELETE FROM sleep_logs WHERE id = ? AND ha_user_id = ?", (sleep_id, uid))
        conn.commit()
        if cur.rowcount == 0:
            raise HTTPException(status_code=404, detail="Sleep entry not found.")
    return {"deleted": sleep_id}


# ---------------- Oral-B Brushing Integration & Logs ----------------

@app.get("/api/oralb")
def get_oralb_status(
    x_remote_user_id: str | None = Header(default=None),
    x_remote_user_name: str | None = Header(default=None),
    x_remote_user_display_name: str | None = Header(default=None),
) -> dict[str, Any]:
    user = resolve_signed_in_user(x_remote_user_id, x_remote_user_name, x_remote_user_display_name)
    uid = user["ha_user_id"]
    cfg_map = {c["metric_key"]: c for c in get_configured_entities(uid)}

    ha_live: dict[str, Any] = {}
    for k in ("oralb_state", "oralb_time", "oralb_sector", "oralb_mode", "last_showered"):
        ent = (cfg_map.get(k, {}).get("entity_id") or "").strip()
        if not ent:
            ha_live[k] = {"entity_id": "", "state": None}
            continue
        try:
            st = get_ha_state(ent)
            ha_live[k] = {"entity_id": ent, "state": st.get("state")}
        except HTTPException:
            ha_live[k] = {"entity_id": ent, "state": "error"}

    with get_conn() as conn:
        logs = [
            dict(r)
            for r in conn.execute(
                "SELECT * FROM brushing_logs WHERE ha_user_id = ? ORDER BY id DESC LIMIT 30",
                (uid,),
            ).fetchall()
        ]
    last_brushed_str = logs[0]["brushed_at"] if logs else None
    return {"ha_live": ha_live, "logs": logs, "last_brushed": last_brushed_str}


@app.post("/api/oralb")
def create_brushing_log(
    payload: BrushingLogCreate,
    x_remote_user_id: str | None = Header(default=None),
    x_remote_user_name: str | None = Header(default=None),
    x_remote_user_display_name: str | None = Header(default=None),
) -> dict[str, Any]:
    user = resolve_signed_in_user(x_remote_user_id, x_remote_user_name, x_remote_user_display_name)
    uid = user["ha_user_id"]
    now_iso = datetime.now(timezone.utc).isoformat()
    with get_conn() as conn:
        cur = conn.execute(
            """
            INSERT INTO brushing_logs
                (ha_user_id, duration_sec, mode, sectors_completed, notes, brushed_at)
            VALUES (?, ?, ?, ?, ?, ?)
            """,
            (
                uid,
                int(payload.duration_sec),
                payload.mode.strip() or "Daily Clean",
                int(payload.sectors_completed),
                payload.notes.strip(),
                now_iso,
            ),
        )
        conn.commit()
        entry_id = cur.lastrowid

    fire_ha_event(
        "health_assistant_brushing_logged",
        {
            "user_id": uid,
            "user_name": user["display_name"],
            "brushing_id": entry_id,
            "duration_sec": payload.duration_sec,
            "mode": payload.mode.strip() or "Daily Clean",
            "sectors_completed": payload.sectors_completed,
        },
    )
    return {"id": entry_id, "duration_sec": payload.duration_sec, "mode": payload.mode.strip() or "Daily Clean"}


@app.delete("/api/oralb/{brush_id}")
def delete_brushing_log(
    brush_id: int,
    x_remote_user_id: str | None = Header(default=None),
    x_remote_user_name: str | None = Header(default=None),
    x_remote_user_display_name: str | None = Header(default=None),
) -> dict[str, Any]:
    user = resolve_signed_in_user(x_remote_user_id, x_remote_user_name, x_remote_user_display_name)
    uid = user["ha_user_id"]
    with get_conn() as conn:
        cur = conn.execute("DELETE FROM brushing_logs WHERE id = ? AND ha_user_id = ?", (brush_id, uid))
        conn.commit()
        if cur.rowcount == 0:
            raise HTTPException(status_code=404, detail="Brushing log not found.")
    return {"deleted": brush_id}


# ---------------- Workout Calendar & Home Assistant Sync ----------------

def _collect_calendar_items(conn: sqlite3.Connection, uid: str) -> list[dict[str, Any]]:
    sched = [
        dict(r)
        for r in conn.execute(
            "SELECT * FROM scheduled_workouts WHERE ha_user_id = ? ORDER BY scheduled_date ASC, id ASC",
            (uid,),
        ).fetchall()
    ]
    completed = [
        dict(r)
        for r in conn.execute(
            "SELECT id, title, scheduled_date, notes, created_at FROM workouts WHERE ha_user_id = ? ORDER BY id DESC LIMIT 50",
            (uid,),
        ).fetchall()
    ]
    items: list[dict[str, Any]] = []
    for s in sched:
        items.append({
            "id": s["id"],
            "source": "scheduled",
            "scheduled_date": s["scheduled_date"],
            "title": s["title"],
            "template_id": s["template_id"],
            "status": s["status"],
            "notes": s["notes"],
        })
    for w in completed:
        d_str = (w.get("scheduled_date") or str(w.get("created_at") or "")[:10])
        items.append({
            "id": w["id"],
            "source": "completed",
            "scheduled_date": d_str,
            "title": w["title"],
            "template_id": None,
            "status": "completed",
            "notes": w["notes"],
        })
    items.sort(key=lambda x: x.get("scheduled_date") or "")
    return items


def _schedule_workout_internal(
    user: dict[str, Any],
    scheduled_date: str,
    title: str,
    template_id: int | None = None,
    notes: str = "",
) -> dict[str, Any]:
    uid = user["ha_user_id"]
    now_iso = datetime.now(timezone.utc).isoformat()
    sched_date = scheduled_date.strip()[:10]
    clean_title = title.strip()

    with get_conn() as conn:
        if template_id and not clean_title:
            tpl = conn.execute(
                "SELECT name FROM workout_templates WHERE id = ? AND ha_user_id = ?",
                (template_id, uid),
            ).fetchone()
            if tpl:
                clean_title = tpl["name"]
        cur = conn.execute(
            """
            INSERT INTO scheduled_workouts
                (ha_user_id, scheduled_date, title, template_id, notes, status, created_at)
            VALUES (?, ?, ?, ?, ?, 'planned', ?)
            """,
            (uid, sched_date, clean_title, template_id, notes.strip(), now_iso),
        )
        conn.commit()
        ev_id = cur.lastrowid
        events = _collect_calendar_items(conn, uid)

    publish_ha_calendar_state(user, events)
    ha_cal_ent = os.environ.get("HA_CALENDAR_ENTITY", "").strip()
    if ha_cal_ent:
        push_event_to_ha_calendar(ha_cal_ent, clean_title, sched_date, notes.strip())
    fire_ha_event(
        "health_assistant_workout_scheduled",
        {
            "user_id": uid,
            "user_name": user["display_name"],
            "event_id": ev_id,
            "title": clean_title,
            "scheduled_date": sched_date,
            "template_id": template_id,
        },
    )
    return {"id": ev_id, "scheduled_date": sched_date, "title": clean_title, "template_id": template_id, "status": "planned"}


@app.get("/api/calendar")
def get_calendar_events(
    x_remote_user_id: str | None = Header(default=None),
    x_remote_user_name: str | None = Header(default=None),
    x_remote_user_display_name: str | None = Header(default=None),
) -> dict[str, Any]:
    user = resolve_signed_in_user(x_remote_user_id, x_remote_user_name, x_remote_user_display_name)
    uid = user["ha_user_id"]
    with get_conn() as conn:
        events = _collect_calendar_items(conn, uid)
    publish_ha_calendar_state(user, events)
    slug_user = re.sub(r"[^a-z0-9_]+", "_", uid.lower()).strip("_") or "default"
    return {
        "ha_calendar_entity": f"sensor.health_assistant_calendar_{slug_user}",
        "events": events,
    }


@app.post("/api/calendar")
def add_calendar_event(
    payload: ScheduleWorkoutCreate,
    x_remote_user_id: str | None = Header(default=None),
    x_remote_user_name: str | None = Header(default=None),
    x_remote_user_display_name: str | None = Header(default=None),
) -> dict[str, Any]:
    user = resolve_signed_in_user(x_remote_user_id, x_remote_user_name, x_remote_user_display_name)
    return _schedule_workout_internal(
        user,
        payload.scheduled_date,
        payload.title,
        payload.template_id,
        payload.notes,
    )


@app.delete("/api/calendar/{ev_id}")
def delete_calendar_event(
    ev_id: int,
    x_remote_user_id: str | None = Header(default=None),
    x_remote_user_name: str | None = Header(default=None),
    x_remote_user_display_name: str | None = Header(default=None),
) -> dict[str, Any]:
    user = resolve_signed_in_user(x_remote_user_id, x_remote_user_name, x_remote_user_display_name)
    uid = user["ha_user_id"]
    with get_conn() as conn:
        cur = conn.execute(
            "DELETE FROM scheduled_workouts WHERE id = ? AND ha_user_id = ?",
            (ev_id, uid),
        )
        conn.commit()
        if cur.rowcount == 0:
            raise HTTPException(status_code=404, detail="Scheduled workout not found.")
        events = _collect_calendar_items(conn, uid)
    publish_ha_calendar_state(user, events)
    return {"deleted": ev_id}


# ---------------- Recovery Summary (Recently Trained Muscles) ----------------

@app.get("/api/recovery")
def get_recovery_summary(
    x_remote_user_id: str | None = Header(default=None),
    x_remote_user_name: str | None = Header(default=None),
    x_remote_user_display_name: str | None = Header(default=None),
) -> dict[str, Any]:
    user = resolve_signed_in_user(x_remote_user_id, x_remote_user_name, x_remote_user_display_name)
    uid = user["ha_user_id"]
    now_dt = datetime.now(timezone.utc)
    cutoff_7d = (now_dt - timedelta(days=7)).isoformat()

    with get_conn() as conn:
        lib_rows = conn.execute("SELECT name, muscle_group, secondary_muscles FROM exercise_library").fetchall()
        lib_lookup: dict[str, dict[str, Any]] = {}
        for lr in lib_rows:
            try:
                secs = json.loads(lr["secondary_muscles"] or "[]")
            except json.JSONDecodeError:
                secs = []
            lib_lookup[lr["name"].lower()] = {
                "primary": lr["muscle_group"],
                "secondary": secs,
            }

        recent_rows = conn.execute(
            """
            SELECT ws.exercise_name, ws.logged_at, w.scheduled_date, w.created_at
            FROM workout_sets ws
            JOIN workouts w ON ws.workout_id = w.id
            WHERE w.ha_user_id = ? AND ws.completed = 1 AND w.created_at >= ?
            ORDER BY w.created_at DESC
            """,
            (uid, cutoff_7d),
        ).fetchall()

        last_workout_row = conn.execute(
            "SELECT title, scheduled_date, created_at FROM workouts WHERE ha_user_id = ? ORDER BY id DESC LIMIT 1",
            (uid,),
        ).fetchone()

        weekly_count_row = conn.execute(
            "SELECT COUNT(*) AS c FROM workouts WHERE ha_user_id = ? AND created_at >= ?",
            (uid, cutoff_7d),
        ).fetchone()

    fatigued_primary: set[str] = set()
    recovering_muscles: set[str] = set()
    muscle_last_trained: dict[str, str] = {}

    for r in recent_rows:
        ex_name = (r["exercise_name"] or "").strip()
        ts_str = r["logged_at"] or r["created_at"]
        try:
            dt = datetime.fromisoformat(ts_str)
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=timezone.utc)
            hours_ago = (now_dt - dt).total_seconds() / 3600.0
        except ValueError:
            hours_ago = 24.0

        info = lib_lookup.get(ex_name.lower())
        prim_raw = info["primary"] if info else ex_name
        sec_raw_list = info["secondary"] if info else []

        date_short = (r["scheduled_date"] or str(ts_str)[:10])
        if prim_raw:
            muscle_last_trained.setdefault(prim_raw, date_short)
            if hours_ago <= 48:
                fatigued_primary.add(prim_raw)
            else:
                recovering_muscles.add(prim_raw)

        for sm in sec_raw_list:
            muscle_last_trained.setdefault(sm, date_short)
            recovering_muscles.add(sm)

    recovering_only = sorted(recovering_muscles - fatigued_primary)
    days_since_last: int | None = None
    if last_workout_row:
        d_raw = last_workout_row["scheduled_date"] or str(last_workout_row["created_at"])[:10]
        try:
            last_d = date.fromisoformat(d_raw[:10])
            days_since_last = max(0, (now_dt.date() - last_d).days)
        except ValueError:
            days_since_last = 0

    fresh_count = max(0, 20 - len(fatigued_primary) - len(recovering_only))

    return {
        "fatigued_muscles": sorted(fatigued_primary),
        "recovering_muscles": recovering_only,
        "fresh_muscle_count": fresh_count,
        "workouts_7d": int(weekly_count_row["c"] if weekly_count_row else 0),
        "muscle_last_trained": muscle_last_trained,
        "days_since_last_workout": days_since_last,
        "last_workout_title": last_workout_row["title"] if last_workout_row else None,
    }


# ---------------- Home Assistant Events & Services ----------------

@app.post("/api/ha/event")
def emit_ha_event_endpoint(
    req: HAEventEmitRequest,
    x_remote_user_id: str | None = Header(default=None),
    x_remote_user_name: str | None = Header(default=None),
    x_remote_user_display_name: str | None = Header(default=None),
) -> dict[str, Any]:
    user = resolve_signed_in_user(x_remote_user_id, x_remote_user_name, x_remote_user_display_name)
    ev_type = req.event_type.strip().lower()
    if not ev_type.startswith("health_assistant_"):
        ev_type = f"health_assistant_{ev_type}"

    enriched = {
        "user_id": user["ha_user_id"],
        "user_name": user["display_name"],
        **req.data,
    }
    return fire_ha_event(ev_type, enriched)


@app.post("/api/ha/service")
def invoke_ha_service_endpoint(
    req: HAServiceInvokeRequest,
    x_remote_user_id: str | None = Header(default=None),
    x_remote_user_name: str | None = Header(default=None),
    x_remote_user_display_name: str | None = Header(default=None),
) -> dict[str, Any]:
    resolve_signed_in_user(x_remote_user_id, x_remote_user_name, x_remote_user_display_name)
    return call_ha_service(req.domain, req.service, req.data)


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
    x_remote_user_id: str | None = Header(default=None),
    x_remote_user_name: str | None = Header(default=None),
    x_remote_user_display_name: str | None = Header(default=None),
) -> list[dict[str, Any]]:
    user = resolve_signed_in_user(x_remote_user_id, x_remote_user_name, x_remote_user_display_name)
    return get_configured_entities(user["ha_user_id"])


@app.put("/api/entities")
def update_entities(
    payload: EntityConfigUpdate,
    x_remote_user_id: str | None = Header(default=None),
    x_remote_user_name: str | None = Header(default=None),
    x_remote_user_display_name: str | None = Header(default=None),
) -> list[dict[str, Any]]:
    user = resolve_signed_in_user(x_remote_user_id, x_remote_user_name, x_remote_user_display_name)
    uid = user["ha_user_id"]
    with get_conn() as conn:
        for metric_key, raw_entity in payload.entities.items():
            clean_key = metric_key.strip()
            if clean_key == "workout_toggle":
                continue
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
    x_remote_user_id: str | None = Header(default=None),
    x_remote_user_name: str | None = Header(default=None),
    x_remote_user_display_name: str | None = Header(default=None),
) -> dict[str, Any]:
    user = resolve_signed_in_user(x_remote_user_id, x_remote_user_name, x_remote_user_display_name)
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
                detail=f"Metric key \x27{metric_key}\x27 already exists for this user.",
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
    x_remote_user_id: str | None = Header(default=None),
    x_remote_user_name: str | None = Header(default=None),
    x_remote_user_display_name: str | None = Header(default=None),
) -> dict[str, Any]:
    user = resolve_signed_in_user(x_remote_user_id, x_remote_user_name, x_remote_user_display_name)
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
    x_remote_user_id: str | None = Header(default=None),
    x_remote_user_name: str | None = Header(default=None),
    x_remote_user_display_name: str | None = Header(default=None),
) -> dict[str, Any]:
    user = resolve_signed_in_user(x_remote_user_id, x_remote_user_name, x_remote_user_display_name)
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
            raw_num = parse_float_or_none(raw_state)
            if key == "sleep_hours" and raw_num is not None:
                num_val = round(raw_num / 60.0, 2)
                disp_unit = "h"
            else:
                num_val = round(raw_num, 2) if raw_num is not None else None
                disp_unit = unit
            metrics_out[key] = {
                "label": cfg["label"],
                "entity_id": ent,
                "state": raw_state,
                "numeric": num_val,
                "unit": disp_unit,
                "is_custom": bool(cfg["is_custom"]),
            }
            if record and num_val is not None:
                record_metric_point(uid, key, ent, num_val, str(disp_unit))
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

    return {
        "user": user,
        "hr_entity": live_hr_info.get("entity_id", ""),
        "hr_state": live_hr_info.get("state"),
        "hr_bpm": parse_int_or_none(live_hr_info.get("state")),
        "ordered_keys": ordered_keys,
        "metrics": metrics_out,
        "errors": errors,
    }


@app.get("/api/history/{metric_key}")
def metric_history(
    metric_key: str,
    limit: int = 60,
    x_remote_user_id: str | None = Header(default=None),
    x_remote_user_name: str | None = Header(default=None),
    x_remote_user_display_name: str | None = Header(default=None),
) -> list[dict[str, Any]]:
    user = resolve_signed_in_user(x_remote_user_id, x_remote_user_name, x_remote_user_display_name)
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
    x_remote_user_id: str | None = Header(default=None),
    x_remote_user_name: str | None = Header(default=None),
    x_remote_user_display_name: str | None = Header(default=None),
) -> dict[str, Any]:
    user = resolve_signed_in_user(x_remote_user_id, x_remote_user_name, x_remote_user_display_name)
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
    fire_ha_event(
        "health_assistant_metric_logged",
        {"user_id": uid, "user_name": user["display_name"], "metric_key": point.metric_key, "value": point.value, "unit": unit},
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
    x_remote_user_id: str | None = Header(default=None),
    x_remote_user_name: str | None = Header(default=None),
    x_remote_user_display_name: str | None = Header(default=None),
) -> list[dict[str, Any]]:
    user = resolve_signed_in_user(x_remote_user_id, x_remote_user_name, x_remote_user_display_name)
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
    x_remote_user_id: str | None = Header(default=None),
    x_remote_user_name: str | None = Header(default=None),
    x_remote_user_display_name: str | None = Header(default=None),
) -> list[dict[str, Any]]:
    user = resolve_signed_in_user(x_remote_user_id, x_remote_user_name, x_remote_user_display_name)
    uid = user["ha_user_id"]
    with get_conn() as conn:
        tpl_rows = conn.execute(
            "SELECT * FROM workout_templates WHERE ha_user_id = ? ORDER BY id DESC",
            (uid,),
        ).fetchall()
        return [serialize_template(conn, r) for r in tpl_rows]


def _save_template_for_user(uid: str, payload: WorkoutTemplateCreate) -> dict[str, Any]:
    if not payload.exercises:
        raise HTTPException(status_code=400, detail="Add at least one exercise to the workout plan.")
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


@app.post("/api/templates")
def create_template(
    payload: WorkoutTemplateCreate,
    x_remote_user_id: str | None = Header(default=None),
    x_remote_user_name: str | None = Header(default=None),
    x_remote_user_display_name: str | None = Header(default=None),
) -> dict[str, Any]:
    user = resolve_signed_in_user(x_remote_user_id, x_remote_user_name, x_remote_user_display_name)
    saved = _save_template_for_user(user["ha_user_id"], payload)
    fire_ha_event(
        "health_assistant_plan_created",
        {
            "user_id": user["ha_user_id"],
            "user_name": user["display_name"],
            "template_id": saved["id"],
            "plan_name": saved["name"],
            "created_by": saved["created_by"],
        },
    )
    return saved


@app.delete("/api/templates/{tpl_id}")
def delete_template(
    tpl_id: int,
    x_remote_user_id: str | None = Header(default=None),
    x_remote_user_name: str | None = Header(default=None),
    x_remote_user_display_name: str | None = Header(default=None),
) -> dict[str, Any]:
    user = resolve_signed_in_user(x_remote_user_id, x_remote_user_name, x_remote_user_display_name)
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


# ---------------- Food Log & Macro/Micro Goals ----------------

def _get_nutrition_goals(conn: sqlite3.Connection, uid: str, user: dict[str, Any]) -> dict[str, float]:
    seed_user_defaults(conn, uid)
    row = conn.execute(
        "SELECT * FROM nutrition_goals WHERE ha_user_id = ?", (uid,)
    ).fetchone()
    if row:
        return {
            "calories_kcal": float(row["calories_kcal"]),
            "protein_g": float(row["protein_g"]),
            "carbs_g": float(row["carbs_g"]),
            "fat_g": float(row["fat_g"]),
            "fiber_g": float(row["fiber_g"]),
            "sodium_mg": float(row["sodium_mg"]),
            "potassium_mg": float(row["potassium_mg"]),
            "iron_mg": float(row["iron_mg"]),
            "vitamin_c_mg": float(row["vitamin_c_mg"]),
            "vitamin_d_mcg": float(row["vitamin_d_mcg"]),
            "water_goal_ml": float(row["water_goal_ml"] if "water_goal_ml" in row.keys() and row["water_goal_ml"] is not None else 2500.0),
        }
    return {
        "calories_kcal": float(user.get("calorie_target") or 2400),
        "protein_g": float(user.get("protein_target") or 160),
        "carbs_g": 260.0,
        "fat_g": 75.0,
        "fiber_g": 32.0,
        "sodium_mg": 2300.0,
        "potassium_mg": 3500.0,
        "iron_mg": 18.0,
        "vitamin_c_mg": 90.0,
        "vitamin_d_mcg": 20.0,
        "water_goal_ml": 2500.0,
    }


def _save_nutrition_goals(conn: sqlite3.Connection, uid: str, goals: NutritionGoalsUpdate) -> dict[str, float]:
    seed_user_defaults(conn, uid)
    conn.execute(
        """
        INSERT INTO nutrition_goals (
            ha_user_id, calories_kcal, protein_g, carbs_g, fat_g, fiber_g,
            sodium_mg, potassium_mg, iron_mg, vitamin_c_mg, vitamin_d_mcg, water_goal_ml
        )
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(ha_user_id) DO UPDATE SET
            calories_kcal = excluded.calories_kcal,
            protein_g = excluded.protein_g,
            carbs_g = excluded.carbs_g,
            fat_g = excluded.fat_g,
            fiber_g = excluded.fiber_g,
            sodium_mg = excluded.sodium_mg,
            potassium_mg = excluded.potassium_mg,
            iron_mg = excluded.iron_mg,
            vitamin_c_mg = excluded.vitamin_c_mg,
            vitamin_d_mcg = excluded.vitamin_d_mcg,
            water_goal_ml = excluded.water_goal_ml
        """,
        (
            uid,
            float(goals.calories_kcal),
            float(goals.protein_g),
            float(goals.carbs_g),
            float(goals.fat_g),
            float(goals.fiber_g),
            float(goals.sodium_mg),
            float(goals.potassium_mg),
            float(goals.iron_mg),
            float(goals.vitamin_c_mg),
            float(goals.vitamin_d_mcg),
            float(goals.water_goal_ml),
        ),
    )
    conn.execute(
        "UPDATE ha_users SET calorie_target = ?, protein_target = ? WHERE ha_user_id = ?",
        (float(goals.calories_kcal), float(goals.protein_g), uid),
    )
    conn.commit()
    return _get_nutrition_goals(conn, uid, {"ha_user_id": uid})


@app.get("/api/nutrition/goals")
def get_nutrition_goals_endpoint(
    x_remote_user_id: str | None = Header(default=None),
    x_remote_user_name: str | None = Header(default=None),
    x_remote_user_display_name: str | None = Header(default=None),
) -> dict[str, float]:
    user = resolve_signed_in_user(x_remote_user_id, x_remote_user_name, x_remote_user_display_name)
    with get_conn() as conn:
        return _get_nutrition_goals(conn, user["ha_user_id"], user)


@app.put("/api/nutrition/goals")
def update_nutrition_goals_endpoint(
    payload: NutritionGoalsUpdate,
    x_remote_user_id: str | None = Header(default=None),
    x_remote_user_name: str | None = Header(default=None),
    x_remote_user_display_name: str | None = Header(default=None),
) -> dict[str, float]:
    user = resolve_signed_in_user(x_remote_user_id, x_remote_user_name, x_remote_user_display_name)
    with get_conn() as conn:
        return _save_nutrition_goals(conn, user["ha_user_id"], payload)


@app.get("/api/food")
def list_food(
    day: str | None = None,
    x_remote_user_id: str | None = Header(default=None),
    x_remote_user_name: str | None = Header(default=None),
    x_remote_user_display_name: str | None = Header(default=None),
) -> dict[str, Any]:
    user = resolve_signed_in_user(x_remote_user_id, x_remote_user_name, x_remote_user_display_name)
    uid = user["ha_user_id"]
    today_str = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    target_day = (day or today_str).strip()[:10]
    try:
        date.fromisoformat(target_day)
    except ValueError:
        target_day = today_str

    with get_conn() as conn:
        goals = _get_nutrition_goals(conn, uid, user)
        rows = conn.execute(
            "SELECT * FROM food_logs WHERE ha_user_id = ? AND logged_at LIKE ? ORDER BY id DESC",
            (uid, f"{target_day}%"),
        ).fetchall()
        day_sum = conn.execute(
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
                COALESCE(SUM(iron_mg), 0) AS iron_mg,
                COALESCE(SUM(water_ml), 0) AS water_ml
            FROM food_logs
            WHERE ha_user_id = ? AND logged_at LIKE ?
            """,
            (uid, f"{target_day}%"),
        ).fetchone()
        today_sum = conn.execute(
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
                COALESCE(SUM(iron_mg), 0) AS iron_mg,
                COALESCE(SUM(water_ml), 0) AS water_ml
            FROM food_logs
            WHERE ha_user_id = ? AND logged_at LIKE ?
            """,
            (uid, f"{today_str}%"),
        ).fetchone()

    day_totals = {k: round(float(day_sum[k]), 1) for k in day_sum.keys()} if day_sum else {}
    today_totals = {k: round(float(today_sum[k]), 1) for k in today_sum.keys()} if today_sum else {}

    return {
        "day": target_day,
        "today_date": today_str,
        "entries": [dict(r) for r in rows],
        "day_totals": day_totals,
        "today_totals": today_totals,
        "goals": goals,
        "targets": {
            "calorie_target": goals["calories_kcal"],
            "protein_target": goals["protein_g"],
        },
    }


@app.post("/api/food")
def create_food(
    payload: FoodLogCreate,
    x_remote_user_id: str | None = Header(default=None),
    x_remote_user_name: str | None = Header(default=None),
    x_remote_user_display_name: str | None = Header(default=None),
) -> dict[str, Any]:
    user = resolve_signed_in_user(x_remote_user_id, x_remote_user_name, x_remote_user_display_name)
    uid = user["ha_user_id"]
    now_iso = datetime.now(timezone.utc).isoformat()
    with get_conn() as conn:
        cur = conn.execute(
            """
            INSERT INTO food_logs (
                ha_user_id, food_name, meal_type, calories, protein_g, carbs_g, fat_g,
                fiber_g, sodium_mg, potassium_mg, vitamin_c_mg, vitamin_d_mcg, iron_mg,
                water_ml, notes, logged_at
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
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
                float(payload.water_ml),
                payload.notes.strip(),
                now_iso,
            ),
        )
        conn.commit()
        entry_id = cur.lastrowid

    fire_ha_event(
        "health_assistant_food_logged",
        {
            "user_id": uid,
            "user_name": user["display_name"],
            "food_id": entry_id,
            "food_name": payload.food_name.strip(),
            "meal_type": payload.meal_type.strip() or "Meal",
            "calories": payload.calories,
            "protein_g": payload.protein_g,
            "water_ml": payload.water_ml,
        },
    )
    return {"id": entry_id, "food_name": payload.food_name.strip(), "logged_at": now_iso}


@app.delete("/api/food/{entry_id}")
def delete_food(
    entry_id: int,
    x_remote_user_id: str | None = Header(default=None),
    x_remote_user_name: str | None = Header(default=None),
    x_remote_user_display_name: str | None = Header(default=None),
) -> dict[str, Any]:
    user = resolve_signed_in_user(x_remote_user_id, x_remote_user_name, x_remote_user_display_name)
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
    x_remote_user_id: str | None = Header(default=None),
    x_remote_user_name: str | None = Header(default=None),
    x_remote_user_display_name: str | None = Header(default=None),
) -> list[dict[str, Any]]:
    user = resolve_signed_in_user(x_remote_user_id, x_remote_user_name, x_remote_user_display_name)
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
    x_remote_user_id: str | None = Header(default=None),
    x_remote_user_name: str | None = Header(default=None),
    x_remote_user_display_name: str | None = Header(default=None),
) -> dict[str, Any]:
    user = resolve_signed_in_user(x_remote_user_id, x_remote_user_name, x_remote_user_display_name)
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
    sched_date = (payload.scheduled_date or now_iso[:10]).strip()[:10]

    completed_sets = [s for s in payload.sets if s.completed]
    total_volume = round(
        sum(float(s.actual_weight or 0) * int(s.actual_reps or 0) for s in completed_sets),
        1,
    )

    with get_conn() as conn:
        cur = conn.execute(
            """
            INSERT INTO workouts
                (ha_user_id, title, scheduled_date, notes, hr_start, hr_peak, hr_avg, extra_telemetry, created_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                uid,
                payload.title.strip(),
                sched_date,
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
        cal_events = _collect_calendar_items(conn, uid)

    publish_ha_calendar_state(user, cal_events)
    fire_ha_event(
        "health_assistant_workout_ended",
        {
            "user_id": uid,
            "user_name": user["display_name"],
            "workout_id": workout_id,
            "title": payload.title.strip(),
            "scheduled_date": sched_date,
            "sets_completed": len(completed_sets),
            "total_volume": total_volume,
            "hr_start": hr_start,
            "hr_peak": payload.hr_peak,
        },
    )

    return {
        "id": workout_id,
        "title": payload.title.strip(),
        "scheduled_date": sched_date,
        "hr_start": hr_start,
        "sets_logged": len(payload.sets),
        "created_at": now_iso,
    }


# ---------------- AI Health Coach (Chat + In-App Actions) ----------------

def build_coach_context(user: dict[str, Any], include_recent_workouts: int = 5) -> dict[str, Any]:
    uid = user["ha_user_id"]
    recent_workouts: list[dict[str, Any]] = []
    with get_conn() as conn:
        if include_recent_workouts > 0:
            rows = conn.execute(
                "SELECT id, title, scheduled_date, notes, hr_start, hr_peak, hr_avg, created_at "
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

        templates = [
            {"id": r["id"], "name": r["name"], "split_tag": r["split_tag"]}
            for r in conn.execute(
                "SELECT id, name, split_tag FROM workout_templates WHERE ha_user_id = ? ORDER BY id DESC LIMIT 20",
                (uid,),
            ).fetchall()
        ]
        upcoming = [
            dict(r)
            for r in conn.execute(
                "SELECT id, scheduled_date, title, template_id, status FROM scheduled_workouts WHERE ha_user_id = ? ORDER BY scheduled_date ASC LIMIT 20",
                (uid,),
            ).fetchall()
        ]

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
        "today_date": today_prefix,
        "user_profile": {
            "name": user.get("display_name"),
            "gender": user.get("gender"),
            "dob": user.get("dob"),
            "age": user.get("age"),
            "height_cm": user.get("height_cm"),
            "goal": user.get("goal"),
            "calorie_target": user.get("calorie_target"),
            "protein_target": user.get("protein_target"),
        },
        "latest_metrics": latest_metrics,
        "saved_templates": templates,
        "scheduled_workouts": upcoming,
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


def _normalize_exercise_items(raw_exercises: list[dict[str, Any]]) -> list[TemplateExerciseItem]:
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
    return items


@app.post("/api/coach")
def ask_coach(
    req: CoachRequest,
    x_remote_user_id: str | None = Header(default=None),
    x_remote_user_name: str | None = Header(default=None),
    x_remote_user_display_name: str | None = Header(default=None),
) -> dict[str, Any]:
    user = resolve_signed_in_user(x_remote_user_id, x_remote_user_name, x_remote_user_display_name)
    uid = user["ha_user_id"]
    context_payload = build_coach_context(user, req.include_recent_workouts)

    action_spec = {
        "reply": "Conversational response to the user explaining what you did or answering their question.",
        "action": {
            "type": "none | create_program | start_workout | log_food",
            "program": {
                "workouts": [
                    {
                        "name": "Push Day A",
                        "split_tag": "Push",
                        "scheduled_date": "YYYY-MM-DD",
                        "notes": "",
                        "exercises": [
                            {
                                "exercise_name": "Barbell Bench Press",
                                "sets_count": 4,
                                "target_reps": 8,
                                "target_weight": 60,
                                "set_type": "Working",
                                "rest_sec": 120,
                            }
                        ],
                    }
                ]
            },
            "start_workout": {
                "template_id": None,
                "title": "Workout Title",
                "exercises": [],
            },
            "food": {
                "food_name": "Chicken & Rice",
                "meal_type": "Lunch",
                "calories": 550,
                "protein_g": 45,
                "carbs_g": 60,
                "fat_g": 12,
                "water_ml": 250,
            },
            "nutrition_goals": {
                "calories_kcal": 2500,
                "protein_g": 170,
                "carbs_g": 270,
                "fat_g": 75,
                "fiber_g": 35,
                "sodium_mg": 2300,
                "potassium_mg": 3800,
                "iron_mg": 18,
                "vitamin_c_mg": 100,
                "vitamin_d_mcg": 25,
                "water_goal_ml": 2500,
            },
        },
    }

    prompt_text = (
        "You are an intelligent in-app strength, nutrition, and health coach. "
        "You can answer questions AND execute actions inside the app. "
        "Return ONLY valid JSON (no markdown fences) matching this schema:\n"
        f"{json.dumps(action_spec)}\n\n"
        "Rules for 'action.type':\n"
        "- If the user asks to create/produce a workout plan or multi-day training program, set action.type='create_program', "
        "populate action.program.workouts with 1 or more workouts using their available_equipment, available_plates, and exercise_library, "
        "and assign realistic 'scheduled_date' values starting from today_date.\n"
        "- If the user asks to start a workout right now (either an existing template from saved_templates/scheduled_workouts or a new session), "
        "set action.type='start_workout' and provide either 'template_id' (if matching saved_templates) or 'title' + 'exercises'.\n"
        "- If the user asks to log food/a meal, set action.type='log_food' and fill 'food'.\n"
        "- If the user asks to set or update their macro or micronutrient nutrition goals/targets, set action.type='set_nutrition_goals' and fill 'nutrition_goals'.\n"
        "- Otherwise set action.type='none' and answer clearly in 'reply'.\n\n"
        f"Current App Context: {json.dumps(context_payload)}\n\n"
        f"User message: {req.prompt}"
    )

    data = call_ha_conversation(prompt_text, req.conversation_id)
    speech = (
        data.get("response", {})
        .get("speech", {})
        .get("plain", {})
        .get("speech")
        or ""
    )
    conv_id = data.get("conversation_id")

    executed_actions: list[dict[str, Any]] = []
    reply_text = speech

    try:
        parsed = extract_json_object(speech)
        if isinstance(parsed, dict):
            reply_text = str(parsed.get("reply") or speech).strip()
            act = parsed.get("action") or {}
            act_type = str(act.get("type") or "none").strip().lower()

            if act_type == "create_program":
                prog = act.get("program") or {}
                w_list = prog.get("workouts") or []
                created_summary: list[dict[str, Any]] = []
                base_date = datetime.now(timezone.utc).date()

                for idx, w_item in enumerate(w_list):
                    ex_items = _normalize_exercise_items(w_item.get("exercises") or [])
                    if not ex_items:
                        continue
                    w_name = str(w_item.get("name") or f"AI Workout {idx + 1}").strip()
                    tpl_payload = WorkoutTemplateCreate(
                        name=w_name,
                        split_tag=str(w_item.get("split_tag") or "AI Program").strip(),
                        notes=str(w_item.get("notes") or "").strip(),
                        created_by="ai_coach",
                        exercises=ex_items,
                    )
                    saved_tpl = _save_template_for_user(uid, tpl_payload)
                    sched_d = str(w_item.get("scheduled_date") or "").strip()[:10]
                    if not sched_d:
                        sched_d = (base_date + timedelta(days=idx * 2)).isoformat()
                    sched_ev = _schedule_workout_internal(
                        user,
                        sched_d,
                        saved_tpl["name"],
                        saved_tpl["id"],
                        saved_tpl.get("notes") or "Scheduled by AI Coach",
                    )
                    created_summary.append({
                        "template_id": saved_tpl["id"],
                        "name": saved_tpl["name"],
                        "scheduled_date": sched_ev["scheduled_date"],
                    })

                if created_summary:
                    executed_actions.append({
                        "type": "program_created",
                        "workouts": created_summary,
                    })

            elif act_type == "start_workout":
                sw = act.get("start_workout") or {}
                tpl_id = sw.get("template_id")
                if tpl_id is not None:
                    executed_actions.append({
                        "type": "start_workout",
                        "template_id": int(tpl_id),
                    })
                else:
                    ex_items = _normalize_exercise_items(sw.get("exercises") or [])
                    title = str(sw.get("title") or "AI Coach Live Workout").strip()
                    if ex_items:
                        tpl_payload = WorkoutTemplateCreate(
                            name=title,
                            split_tag="Live Session",
                            notes="Started by AI Coach",
                            created_by="ai_coach",
                            exercises=ex_items,
                        )
                        saved_tpl = _save_template_for_user(uid, tpl_payload)
                        executed_actions.append({
                            "type": "start_workout",
                            "template_id": saved_tpl["id"],
                        })
                    else:
                        with get_conn() as conn:
                            today_str = datetime.now(timezone.utc).strftime("%Y-%m-%d")
                            row = conn.execute(
                                "SELECT template_id FROM scheduled_workouts WHERE ha_user_id = ? AND scheduled_date = ? AND template_id IS NOT NULL ORDER BY id DESC LIMIT 1",
                                (uid, today_str),
                            ).fetchone()
                            if not row:
                                row = conn.execute(
                                    "SELECT id AS template_id FROM workout_templates WHERE ha_user_id = ? ORDER BY id DESC LIMIT 1",
                                    (uid,),
                                ).fetchone()
                        if row and row["template_id"]:
                            executed_actions.append({
                                "type": "start_workout",
                                "template_id": int(row["template_id"]),
                            })

            elif act_type == "log_food":
                fd = act.get("food") or {}
                fname = str(fd.get("food_name") or "").strip()
                if fname:
                    food_payload = FoodLogCreate(
                        food_name=fname,
                        meal_type=str(fd.get("meal_type") or "Meal").strip(),
                        calories=float(fd.get("calories") or 0),
                        protein_g=float(fd.get("protein_g") or 0),
                        carbs_g=float(fd.get("carbs_g") or 0),
                        fat_g=float(fd.get("fat_g") or 0),
                        water_ml=float(fd.get("water_ml") or 0),
                    )
                    create_food(food_payload, x_remote_user_id=x_remote_user_id, x_remote_user_name=x_remote_user_name, x_remote_user_display_name=x_remote_user_display_name)
                    executed_actions.append({"type": "food_logged", "food_name": fname})

            elif act_type in ("set_nutrition_goals", "update_nutrition_goals", "set_goals"):
                ng = act.get("nutrition_goals") or {}
                with get_conn() as conn:
                    cur_g = _get_nutrition_goals(conn, uid, user)
                    goals_payload = NutritionGoalsUpdate(
                        calories_kcal=float(ng.get("calories_kcal") if ng.get("calories_kcal") is not None else cur_g["calories_kcal"]),
                        protein_g=float(ng.get("protein_g") if ng.get("protein_g") is not None else cur_g["protein_g"]),
                        carbs_g=float(ng.get("carbs_g") if ng.get("carbs_g") is not None else cur_g["carbs_g"]),
                        fat_g=float(ng.get("fat_g") if ng.get("fat_g") is not None else cur_g["fat_g"]),
                        fiber_g=float(ng.get("fiber_g") if ng.get("fiber_g") is not None else cur_g["fiber_g"]),
                        sodium_mg=float(ng.get("sodium_mg") if ng.get("sodium_mg") is not None else cur_g["sodium_mg"]),
                        potassium_mg=float(ng.get("potassium_mg") if ng.get("potassium_mg") is not None else cur_g["potassium_mg"]),
                        iron_mg=float(ng.get("iron_mg") if ng.get("iron_mg") is not None else cur_g["iron_mg"]),
                        vitamin_c_mg=float(ng.get("vitamin_c_mg") if ng.get("vitamin_c_mg") is not None else cur_g["vitamin_c_mg"]),
                        vitamin_d_mcg=float(ng.get("vitamin_d_mcg") if ng.get("vitamin_d_mcg") is not None else cur_g["vitamin_d_mcg"]),
                        water_goal_ml=float(ng.get("water_goal_ml") if ng.get("water_goal_ml") is not None else cur_g["water_goal_ml"]),
                    )
                    _save_nutrition_goals(conn, uid, goals_payload)
                executed_actions.append({"type": "nutrition_goals_updated"})

    except Exception:
        reply_text = speech

    return {
        "reply": reply_text,
        "conversation_id": conv_id,
        "agent_id": CONVERSATION_AGENT,
        "actions": executed_actions,
    }


@app.post("/api/coach/generate-plan")
def coach_generate_plan(
    req: CoachGeneratePlanRequest,
    x_remote_user_id: str | None = Header(default=None),
    x_remote_user_name: str | None = Header(default=None),
    x_remote_user_display_name: str | None = Header(default=None),
) -> dict[str, Any]:
    user = resolve_signed_in_user(x_remote_user_id, x_remote_user_name, x_remote_user_display_name)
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

    items = _normalize_exercise_items(raw_exercises)
    tpl_payload = WorkoutTemplateCreate(
        name=str(plan_json.get("name") or "AI Coach Workout Plan").strip(),
        split_tag=str(plan_json.get("split_tag") or req.split_tag).strip(),
        notes=str(plan_json.get("notes") or "").strip(),
        created_by="ai_coach",
        exercises=items,
    )

    if req.save_to_db:
        saved = _save_template_for_user(user["ha_user_id"], tpl_payload)
        fire_ha_event(
            "health_assistant_plan_created",
            {
                "user_id": user["ha_user_id"],
                "user_name": user["display_name"],
                "template_id": saved["id"],
                "plan_name": saved["name"],
                "created_by": "ai_coach",
            },
        )
        return {"saved": True, "template": saved}

    return {"saved": False, "draft": tpl_payload.model_dump()}


# ---------------- Fasting, Timing & Food-Sleep Correlation ----------------

def _parse_iso_dt(val: str | None) -> datetime | None:
    if not val:
        return None
    s = str(val).strip()
    if not s:
        return None
    try:
        dt = datetime.fromisoformat(s.replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt
    except ValueError:
        return None


def _sleep_start_dt_for_log(log_row: dict[str, Any]) -> datetime | None:
    s_date = (log_row.get("sleep_date") or "")[:10]
    fa_str = (log_row.get("fell_asleep_time") or "").strip()
    if s_date and fa_str:
        m = re.search(r"(\d{1,2}):(\d{2})", fa_str)
        if m:
            hh, mm = int(m.group(1)), int(m.group(2))
            try:
                base_d = date.fromisoformat(s_date)
                # If fell asleep is in evening (>= 18:00), sleep onset is typically previous evening before wake date
                if hh >= 18:
                    base_d = base_d - timedelta(days=1)
                return datetime(base_d.year, base_d.month, base_d.day, hh, mm, tzinfo=timezone.utc)
            except ValueError:
                pass
    return _parse_iso_dt(log_row.get("logged_at"))


@app.get("/api/fasting")
def get_fasting_and_timing(
    x_remote_user_id: str | None = Header(default=None),
    x_remote_user_name: str | None = Header(default=None),
    x_remote_user_display_name: str | None = Header(default=None),
) -> dict[str, Any]:
    user = resolve_signed_in_user(x_remote_user_id, x_remote_user_name, x_remote_user_display_name)
    uid = user["ha_user_id"]
    now_dt = datetime.now(timezone.utc)

    with get_conn() as conn:
        active_row = conn.execute(
            "SELECT * FROM fasting_sessions WHERE ha_user_id = ? AND ended_at IS NULL ORDER BY id DESC LIMIT 1",
            (uid,),
        ).fetchone()
        history_rows = [
            dict(r)
            for r in conn.execute(
                "SELECT * FROM fasting_sessions WHERE ha_user_id = ? ORDER BY id DESC LIMIT 30",
                (uid,),
            ).fetchall()
        ]
        recent_foods = [
            dict(r)
            for r in conn.execute(
                "SELECT id, food_name, meal_type, calories, protein_g, carbs_g, fat_g, water_ml, logged_at "
                "FROM food_logs WHERE ha_user_id = ? ORDER BY logged_at DESC, id DESC LIMIT 200",
                (uid,),
            ).fetchall()
        ]
        recent_sleeps = [
            dict(r)
            for r in conn.execute(
                "SELECT id, sleep_date, fell_asleep_time, wake_up_time, duration_hours, sleep_score, efficiency_pct, logged_at "
                "FROM sleep_logs WHERE ha_user_id = ? ORDER BY sleep_date DESC, id DESC LIMIT 30",
                (uid,),
            ).fetchall()
        ]

    active_fast = None
    if active_row:
        ad = dict(active_row)
        sdt = _parse_iso_dt(ad.get("started_at"))
        elapsed_h = round(max(0.0, (now_dt - sdt).total_seconds() / 3600.0), 2) if sdt else 0.0
        target_h = float(ad.get("target_hours") or 16.0)
        active_fast = {
            **ad,
            "elapsed_hours": elapsed_h,
            "remaining_hours": round(max(0.0, target_h - elapsed_h), 2),
            "progress_pct": min(100, int(round((elapsed_h / max(0.1, target_h)) * 100))),
        }

    # Compute last meal / fluid timing
    last_food_dt = None
    last_fluid_dt = None
    for f in recent_foods:
        fdt = _parse_iso_dt(f.get("logged_at"))
        if not fdt:
            continue
        if last_food_dt is None and (float(f.get("calories") or 0) > 0 or float(f.get("protein_g") or 0) > 0 or float(f.get("carbs_g") or 0) > 0 or float(f.get("fat_g") or 0) > 0):
            last_food_dt = fdt
        if last_fluid_dt is None and float(f.get("water_ml") or 0) > 0:
            last_fluid_dt = fdt

    hours_since_last_food = round(max(0.0, (now_dt - last_food_dt).total_seconds() / 3600.0), 2) if last_food_dt else None
    hours_since_last_fluid = round(max(0.0, (now_dt - last_fluid_dt).total_seconds() / 3600.0), 2) if last_fluid_dt else None

    # Enrich completed fasts
    completed_fasts = []
    for h in history_rows:
        item = dict(h)
        sdt = _parse_iso_dt(item.get("started_at"))
        edt = _parse_iso_dt(item.get("ended_at")) or now_dt
        if sdt:
            item["duration_hours"] = round(max(0.0, (edt - sdt).total_seconds() / 3600.0), 2)
        else:
            item["duration_hours"] = 0.0
        completed_fasts.append(item)

    # Correlate last food/fluid before sleep with sleep duration & sleep score
    correlations: list[dict[str, Any]] = []
    food_points = []
    for f in recent_foods:
        fdt = _parse_iso_dt(f.get("logged_at"))
        if fdt:
            food_points.append((fdt, f))

    for sl in recent_sleeps:
        sleep_start = _sleep_start_dt_for_log(sl)
        if not sleep_start:
            continue
        prior_meals = [
            (fdt, f) for (fdt, f) in food_points
            if timedelta(seconds=0) <= (sleep_start - fdt) <= timedelta(hours=12)
        ]
        if not prior_meals:
            continue
        prior_meals.sort(key=lambda x: x[0], reverse=True)
        last_m_dt, last_m = prior_meals[0]
        gap_hrs = round((sleep_start - last_m_dt).total_seconds() / 3600.0, 2)
        late_cals = round(sum(float(x[1].get("calories") or 0) for x in prior_meals if (sleep_start - x[0]) <= timedelta(hours=3)), 1)
        late_fluid = round(sum(float(x[1].get("water_ml") or 0) for x in prior_meals if (sleep_start - x[0]) <= timedelta(hours=2)), 0)
        correlations.append({
            "sleep_date": sl.get("sleep_date"),
            "hours_food_before_sleep": gap_hrs,
            "last_meal_name": last_m.get("food_name") or "Meal",
            "calories_within_3h_of_sleep": late_cals,
            "fluid_ml_within_2h_of_sleep": late_fluid,
            "sleep_duration_hours": float(sl.get("duration_hours") or 0),
            "sleep_score": sl.get("sleep_score"),
            "efficiency_pct": sl.get("efficiency_pct"),
        })

    # Summary stats across correlated nights
    avg_gap_all = round(sum(c["hours_food_before_sleep"] for c in correlations) / len(correlations), 2) if correlations else None
    early_stop = [c for c in correlations if c["hours_food_before_sleep"] >= 3.0]
    late_stop = [c for c in correlations if c["hours_food_before_sleep"] < 3.0]

    def _avg_metric(rows_list: list[dict[str, Any]], key: str) -> float | None:
        vals = [float(r[key]) for r in rows_list if r.get(key) is not None and float(r.get(key) or 0) > 0]
        return round(sum(vals) / len(vals), 1) if vals else None

    summary_notes: list[str] = []
    if correlations:
        summary_notes.append(f"Analyzed {len(correlations)} night(s) matching meal timing with sleep logs (avg {avg_gap_all}h from last food to sleep).")
        e_score = _avg_metric(early_stop, "sleep_score")
        l_score = _avg_metric(late_stop, "sleep_score")
        if e_score is not None and l_score is not None:
            summary_notes.append(f"Average Sleep Score: {e_score} when finishing food >=3h before sleep vs {l_score} when <3h.")
        high_late_fluid = [c for c in correlations if float(c.get("fluid_ml_within_2h_of_sleep") or 0) >= 400]
        if high_late_fluid:
            summary_notes.append(f"On {len(high_late_fluid)} night(s) with >=400ml fluid within 2h of sleep, monitor whether late fluids interrupt sleep continuity.")
    else:
        summary_notes.append("Log meals with timestamps and sleep sessions to build food-timing vs. sleep correlations.")

    return {
        "active_fast": active_fast,
        "history": completed_fasts,
        "hours_since_last_food": hours_since_last_food,
        "hours_since_last_fluid": hours_since_last_fluid,
        "last_food_at": last_food_dt.isoformat() if last_food_dt else None,
        "last_fluid_at": last_fluid_dt.isoformat() if last_fluid_dt else None,
        "correlation_summary": {
            "count": len(correlations),
            "avg_hours_before_sleep": avg_gap_all,
            "early_avg_score": _avg_metric(early_stop, "sleep_score"),
            "late_avg_score": _avg_metric(late_stop, "sleep_score"),
            "early_avg_hours": _avg_metric(early_stop, "sleep_duration_hours"),
            "late_avg_hours": _avg_metric(late_stop, "sleep_duration_hours"),
            "notes": summary_notes,
        },
        "correlations": correlations[:14],
    }


@app.post("/api/fasting/start")
def start_fasting_session(
    payload: FastingStartRequest,
    x_remote_user_id: str | None = Header(default=None),
    x_remote_user_name: str | None = Header(default=None),
    x_remote_user_display_name: str | None = Header(default=None),
) -> dict[str, Any]:
    user = resolve_signed_in_user(x_remote_user_id, x_remote_user_name, x_remote_user_display_name)
    uid = user["ha_user_id"]
    now_iso = datetime.now(timezone.utc).isoformat()
    start_iso = (payload.started_at or now_iso).strip()

    with get_conn() as conn:
        # Close any prior open fast cleanly if starting a new one
        conn.execute(
            "UPDATE fasting_sessions SET ended_at = ? WHERE ha_user_id = ? AND ended_at IS NULL",
            (now_iso, uid),
        )
        cur = conn.execute(
            """
            INSERT INTO fasting_sessions (ha_user_id, started_at, ended_at, target_hours, notes)
            VALUES (?, ?, NULL, ?, ?)
            """,
            (uid, start_iso, float(payload.target_hours), payload.notes.strip()),
        )
        conn.commit()
        fid = cur.lastrowid

    fire_ha_event(
        "health_assistant_fast_started",
        {
            "user_id": uid,
            "user_name": user["display_name"],
            "fast_id": fid,
            "started_at": start_iso,
            "target_hours": payload.target_hours,
        },
    )
    return {"id": fid, "started_at": start_iso, "target_hours": payload.target_hours}


@app.post("/api/fasting/end")
def end_fasting_session(
    payload: FastingEndRequest,
    x_remote_user_id: str | None = Header(default=None),
    x_remote_user_name: str | None = Header(default=None),
    x_remote_user_display_name: str | None = Header(default=None),
) -> dict[str, Any]:
    user = resolve_signed_in_user(x_remote_user_id, x_remote_user_name, x_remote_user_display_name)
    uid = user["ha_user_id"]
    now_dt = datetime.now(timezone.utc)
    now_iso = now_dt.isoformat()
    end_iso = (payload.ended_at or now_iso).strip()

    with get_conn() as conn:
        row = conn.execute(
            "SELECT * FROM fasting_sessions WHERE ha_user_id = ? AND ended_at IS NULL ORDER BY id DESC LIMIT 1",
            (uid,),
        ).fetchone()
        if not row:
            raise HTTPException(status_code=404, detail="No active fast to end.")
        fid = row["id"]
        sdt = _parse_iso_dt(row["started_at"])
        edt = _parse_iso_dt(end_iso) or now_dt
        dur_h = round(max(0.0, (edt - sdt).total_seconds() / 3600.0), 2) if sdt else 0.0
        new_notes = payload.notes.strip() if payload.notes is not None else (row["notes"] or "")
        conn.execute(
            "UPDATE fasting_sessions SET ended_at = ?, notes = ? WHERE id = ? AND ha_user_id = ?",
            (end_iso, new_notes, fid, uid),
        )
        conn.commit()

    fire_ha_event(
        "health_assistant_fast_ended",
        {
            "user_id": uid,
            "user_name": user["display_name"],
            "fast_id": fid,
            "ended_at": end_iso,
            "duration_hours": dur_h,
        },
    )
    return {"id": fid, "ended_at": end_iso, "duration_hours": dur_h}


@app.delete("/api/fasting/{fast_id}")
def delete_fasting_session(
    fast_id: int,
    x_remote_user_id: str | None = Header(default=None),
    x_remote_user_name: str | None = Header(default=None),
    x_remote_user_display_name: str | None = Header(default=None),
) -> dict[str, Any]:
    user = resolve_signed_in_user(x_remote_user_id, x_remote_user_name, x_remote_user_display_name)
    uid = user["ha_user_id"]
    with get_conn() as conn:
        cur = conn.execute(
            "DELETE FROM fasting_sessions WHERE id = ? AND ha_user_id = ?",
            (fast_id, uid),
        )
        conn.commit()
        if cur.rowcount == 0:
            raise HTTPException(status_code=404, detail="Fasting session not found.")
    return {"deleted": fast_id}


# ---------------- Web UI ----------------

@app.get("/", response_class=HTMLResponse)
def ui() -> HTMLResponse:
    html_content = """<!DOCTYPE html>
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
      --grid-line: rgba(148, 163, 184, 0.07);
      --text: #f3f4f6;
      --muted: #9ca3af;
      --accent: #f97316;
      --accent-hover: #ea580c;
      --accent-soft: rgba(249, 115, 22, 0.14);
      --body-frame: #202632;
      --body-stroke: #4b5563;
      --muscle-base: #5b6270;
      --muscle-stroke: #12151b;
    }
    html[data-theme="light"] {
      --bg: #f4f6f9;
      --surface: #ffffff;
      --surface-2: #f8fafc;
      --border: #e2e8f0;
      --grid-line: rgba(15, 23, 42, 0.06);
      --text: #0f172a;
      --muted: #64748b;
      --accent: #f97316;
      --accent-hover: #ea580c;
      --accent-soft: rgba(249, 115, 22, 0.12);
      --body-frame: #eef2f6;
      --body-stroke: #94a3b8;
      --muscle-base: #cbd5e1;
      --muscle-stroke: #ffffff;
    }
    body {
      font-family: system-ui, -apple-system, sans-serif;
      margin: 0;
      padding: 18px 18px 92px;
      background: var(--bg);
      color: var(--text);
      transition: background 0.2s ease, color 0.2s ease;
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
    .user-badge {
      display: inline-flex;
      align-items: center;
      gap: 9px;
      background: var(--surface);
      border: 1px solid var(--border);
      padding: 4px 12px 4px 5px;
      border-radius: 999px;
      font-size: 0.86rem;
      font-weight: 600;
    }
    .avatar-circle {
      width: 28px;
      height: 28px;
      border-radius: 50%;
      object-fit: cover;
      background: var(--accent-soft);
      border: 1px solid var(--accent);
      display: inline-flex;
      align-items: center;
      justify-content: center;
      color: var(--accent);
      font-weight: 700;
      font-size: 0.8rem;
      overflow: hidden;
    }
    .theme-btn {
      width: auto;
      margin-top: 0;
      padding: 6px 11px;
      border-radius: 999px;
      background: var(--surface);
      color: var(--text);
      border: 1px solid var(--border);
      font-size: 0.8rem;
      font-weight: 600;
      cursor: pointer;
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
    .group-grid {
      display: grid;
      grid-template-columns: repeat(auto-fit, minmax(260px, 1fr));
      gap: 12px;
      margin-top: 10px;
    }
    .group-card {
      background: var(--surface-2);
      border: 1px solid var(--border);
      border-radius: 10px;
      padding: 12px;
    }
    .group-title {
      font-size: 0.82rem;
      font-weight: 700;
      text-transform: uppercase;
      letter-spacing: 0.04em;
      color: var(--accent);
      margin-bottom: 8px;
      display: flex;
      align-items: center;
      gap: 6px;
    }
    .metric-row {
      display: flex;
      justify-content: space-between;
      align-items: baseline;
      padding: 6px 0;
      border-bottom: 1px solid var(--border);
      font-size: 0.9rem;
    }
    .metric-row:last-child { border-bottom: none; }
    .metric-name { color: var(--muted); font-size: 0.82rem; }
    .metric-num { font-weight: 700; font-size: 1.05rem; display: inline-flex; align-items: center; gap: 5px; }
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
    .stat-label { font-size: 0.76rem; color: var(--muted); display: flex; align-items: center; gap: 5px; }
    .stat-val { font-size: 1.24rem; font-weight: 700; margin-top: 4px; color: var(--text); }
    .stat-sub { font-size: 0.75rem; color: var(--muted); margin-top: 3px; }
    .prog-track { width: 100%; height: 6px; border-radius: 999px; background: var(--border); overflow: hidden; margin-top: 6px; }
    .prog-fill { height: 100%; background: var(--accent); border-radius: 999px; transition: width 0.25s ease; }
    @keyframes heartbeat {
      0%, 100% { transform: scale(1); }
      25% { transform: scale(1.18); }
      50% { transform: scale(1); }
      75% { transform: scale(1.12); }
    }
    .heart-pulse {
      display: inline-flex;
      color: var(--accent);
      animation: heartbeat 1.3s infinite ease-in-out;
    }
    label { display: block; font-size: 0.8rem; margin-top: 8px; color: var(--muted); font-weight: 500; }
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
      color: var(--accent);
      border: 1px solid rgba(249, 115, 22, 0.35);
    }
    button.secondary:hover { background: rgba(249, 115, 22, 0.22); }
    button.small {
      width: auto;
      padding: 5px 10px;
      margin-top: 0;
      font-size: 0.8rem;
    }
    button.danger {
      background: rgba(239, 68, 68, 0.14);
      color: #ef4444;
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
      color: var(--accent);
      border: 1px solid rgba(249, 115, 22, 0.35);
    }
    .badge.ok { background: rgba(34, 197, 94, 0.14); color: #16a34a; border-color: rgba(34, 197, 94, 0.35); }
    .badge.warn { background: rgba(234, 179, 8, 0.14); color: #ca8a04; border-color: rgba(234, 179, 8, 0.35); }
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

    /* Blueprint Body Map Styling */
    .body-map-box {
      display: flex;
      flex-direction: column;
      align-items: center;
      justify-content: center;
      background: var(--surface-2);
      border: 1px solid var(--border);
      border-radius: 10px;
      padding: 10px;
    }
    .body-svg {
      width: 100%;
      max-width: 310px;
      height: auto;
    }
    .bp-grid-line { stroke: var(--grid-line); stroke-width: 0.7; }
    .bp-cross { stroke: var(--muted); stroke-width: 0.8; opacity: 0.55; }
    .bp-dim { stroke: var(--accent); stroke-width: 0.8; opacity: 0.65; }
    .body-frame { fill: var(--body-frame); stroke: var(--body-stroke); stroke-width: 1.1; }
    .muscle-base { fill: var(--muscle-base); stroke: var(--muscle-stroke); stroke-width: 0.9; transition: fill 0.2s ease; }
    .muscle-secondary { fill: rgba(249, 115, 22, 0.36); stroke: var(--muscle-stroke); stroke-width: 0.9; }
    .muscle-workout { fill: rgba(249, 115, 22, 0.64); stroke: var(--muscle-stroke); stroke-width: 0.9; }
    .muscle-primary { fill: #f97316; stroke: var(--muscle-stroke); stroke-width: 1.0; }
    .legend-row { display: flex; flex-wrap: wrap; gap: 10px; justify-content: center; margin-top: 8px; font-size: 0.76rem; color: var(--muted); }
    .dot { display: inline-block; width: 9px; height: 9px; border-radius: 50%; margin-right: 4px; }

    /* Oral-B Tooth Arch Quadrant Timer */
    .oralb-stage {
      display: flex;
      flex-direction: column;
      align-items: center;
      background: var(--surface-2);
      border: 1px solid var(--border);
      border-radius: 12px;
      padding: 14px;
    }
    .tooth-arch-svg {
      width: 100%;
      max-width: 280px;
      height: auto;
      cursor: pointer;
    }
    .quad-zone {
      fill: var(--muscle-base);
      stroke: var(--surface-2);
      stroke-width: 2;
      transition: fill 0.2s ease, opacity 0.2s ease;
    }
    .quad-zone.active {
      fill: var(--accent);
    }
    .quad-zone.done {
      fill: rgba(249, 115, 22, 0.38);
    }
    .quad-pills {
      display: grid;
      grid-template-columns: repeat(2, 1fr);
      gap: 6px;
      width: 100%;
      margin-top: 10px;
    }
    .quad-pill {
      padding: 6px 8px;
      border-radius: 7px;
      border: 1px solid var(--border);
      background: var(--surface);
      font-size: 0.78rem;
      display: flex;
      justify-content: space-between;
      align-items: center;
      cursor: pointer;
    }
    .quad-pill.active {
      border-color: var(--accent);
      background: var(--accent-soft);
      color: var(--accent);
      font-weight: 700;
    }

    /* Calendar Grid */
    .cal-header { display: flex; justify-content: space-between; align-items: center; margin-bottom: 8px; }
    .cal-grid { display: grid; grid-template-columns: repeat(7, 1fr); gap: 5px; text-align: center; font-size: 0.8rem; }
    .cal-dow { color: var(--muted); font-weight: 600; padding: 4px 0; }
    .cal-day {
      background: var(--surface-2);
      border: 1px solid var(--border);
      border-radius: 7px;
      padding: 6px 4px;
      min-height: 44px;
      cursor: pointer;
      display: flex;
      flex-direction: column;
      align-items: center;
      justify-content: space-between;
    }
    .cal-day.today { border-color: var(--accent); font-weight: 700; }
    .cal-day.selected { background: var(--accent-soft); border-color: var(--accent); }
    .cal-dot { width: 6px; height: 6px; border-radius: 50%; background: var(--accent); margin-top: 2px; }

    /* Chat-Style Coach FAB & Drawer */
    .coach-fab {
      position: fixed;
      right: 22px;
      bottom: 22px;
      width: auto;
      margin: 0;
      padding: 12px 18px;
      border-radius: 999px;
      background: var(--accent);
      color: #ffffff;
      font-weight: 700;
      font-size: 0.92rem;
      box-shadow: 0 8px 24px rgba(249, 115, 22, 0.35);
      display: inline-flex;
      align-items: center;
      gap: 8px;
      z-index: 60;
    }
    .coach-fab:hover { background: var(--accent-hover); }
    .coach-panel {
      position: fixed;
      right: 22px;
      bottom: 78px;
      width: min(390px, calc(100vw - 32px));
      height: 460px;
      background: var(--surface);
      border: 1px solid var(--border);
      border-radius: 14px;
      padding: 14px;
      box-shadow: 0 14px 36px rgba(0, 0, 0, 0.45);
      z-index: 65;
      display: none;
      flex-direction: column;
    }
    .coach-panel.open { display: flex; }
    .coach-messages {
      flex: 1;
      overflow-y: auto;
      background: var(--surface-2);
      border: 1px solid var(--border);
      border-radius: 10px;
      padding: 10px;
      margin: 10px 0;
      display: flex;
      flex-direction: column;
      gap: 8px;
    }
    .chat-bubble {
      max-width: 86%;
      padding: 8px 11px;
      border-radius: 10px;
      font-size: 0.86rem;
      line-height: 1.4;
      white-space: pre-wrap;
      word-break: break-word;
    }
    .chat-bubble.user {
      align-self: flex-end;
      background: var(--accent);
      color: #ffffff;
      border-bottom-right-radius: 3px;
    }
    .chat-bubble.assistant {
      align-self: flex-start;
      background: var(--surface);
      color: var(--text);
      border: 1px solid var(--border);
      border-bottom-left-radius: 3px;
    }
    .chat-action-pill {
      margin-top: 5px;
      display: inline-block;
      font-size: 0.74rem;
      font-weight: 600;
      padding: 2px 8px;
      border-radius: 999px;
      background: var(--accent-soft);
      color: var(--accent);
      border: 1px solid rgba(249, 115, 22, 0.35);
    }
    .coach-input-row {
      display: flex;
      gap: 6px;
      align-items: flex-end;
    }
    .coach-input-row textarea {
      margin-top: 0;
      resize: none;
      min-height: 40px;
      max-height: 90px;
      flex: 1;
    }
    .coach-input-row button {
      width: auto;
      margin-top: 0;
      padding: 10px 14px;
    }
    code.inline { background: var(--surface-2); border: 1px solid var(--border); padding: 2px 6px; border-radius: 5px; font-size: 0.8rem; color: var(--accent); }
    .traffic-dot {
      display: inline-block;
      width: 9px;
      height: 9px;
      border-radius: 50%;
      margin-left: 6px;
      flex-shrink: 0;
    }
    .traffic-green { background: #22c55e; box-shadow: 0 0 6px rgba(34, 197, 94, 0.5); }
    .traffic-amber { background: #eab308; box-shadow: 0 0 6px rgba(234, 179, 8, 0.5); }
    .traffic-red { background: #ef4444; box-shadow: 0 0 6px rgba(239, 68, 68, 0.5); }
    .icon-btn {
      width: auto;
      margin-top: 0;
      padding: 6px 9px;
      border-radius: 999px;
      background: var(--surface);
      color: var(--text);
      border: 1px solid var(--border);
      display: inline-flex;
      align-items: center;
      justify-content: center;
      cursor: pointer;
    }
    .icon-btn:hover { border-color: var(--accent); color: var(--accent); }
    .icon-btn.active { background: var(--accent); color: #ffffff; border-color: var(--accent); }
  </style>
</head>
<body>
  <div class="container">
    <div class="topbar">
      <div class="brand-row">
        <h1>Health <span>Assistant</span></h1>
        <div class="tabs">
          <button type="button" class="tab-btn active" id="tab-dashboard" onclick="switchTab('dashboard')">Dashboard</button>
          <button type="button" class="tab-btn" id="tab-builder" onclick="switchTab('builder')">Builder</button>
          <button type="button" class="tab-btn" id="tab-sleep" onclick="switchTab('sleep')">Sleep</button>
          <button type="button" class="tab-btn" id="tab-hygiene" onclick="switchTab('hygiene')">Hygiene</button>
          <button type="button" class="tab-btn" id="tab-food" onclick="switchTab('food')">Food Log</button>
        </div>
      </div>
      <div class="brand-row">
        <button type="button" class="theme-btn" id="theme-toggle-btn" onclick="toggleTheme()">Light Mode</button>
        <div class="user-badge" id="tab-profile" onclick="switchTab('profile')" title="Open User Profile" style="cursor: pointer;">
          <div class="avatar-circle" id="user-avatar-wrap">HA</div>
          <span id="signed-in-user-name">Loading user...</span>
        </div>
        <button type="button" class="icon-btn" id="tab-settings" onclick="switchTab('settings')" title="Settings" aria-label="Settings">
          <svg width="17" height="17" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><circle cx="12" cy="12" r="3"/><path d="M19.4 15a1.65 1.65 0 0 0 .33 1.82l.06.06a2 2 0 1 1-2.83 2.83l-.06-.06a1.65 1.65 0 0 0-1.82-.33 1.65 1.65 0 0 0-1 1.51V21a2 2 0 0 1-4 0v-.09A1.65 1.65 0 0 0 9 19.4a1.65 1.65 0 0 0-1.82.33l-.06.06a2 2 0 1 1-2.83-2.83l.06-.06a1.65 1.65 0 0 0 .33-1.82 1.65 1.65 0 0 0-1.51-1H3a2 2 0 0 1 0-4h.09A1.65 1.65 0 0 0 4.6 9a1.65 1.65 0 0 0-.33-1.82l-.06-.06a2 2 0 1 1 2.83-2.83l.06.06a1.65 1.65 0 0 0 1.82.33H9a1.65 1.65 0 0 0 1-1.51V3a2 2 0 0 1 4 0v.09a1.65 1.65 0 0 0 1 1.51 1.65 1.65 0 0 0 1.82-.33l.06-.06a2 2 0 1 1 2.83 2.83l-.06.06a1.65 1.65 0 0 0-.33 1.82V9a1.65 1.65 0 0 0 1.51 1H21a2 2 0 0 1 0 4h-.09a1.65 1.65 0 0 0-1.51 1z"/></svg>
        </button>
      </div>
    </div>

    <!-- ==================== DASHBOARD TAB ==================== -->
    <div id="view-dashboard" class="view active">
      <div class="card" style="margin-bottom: 16px;">
        <div style="display: flex; justify-content: space-between; align-items: center; gap: 8px; flex-wrap: wrap;">
          <h2 style="margin: 0;">Health Overview</h2>
          <div style="display: flex; align-items: center; gap: 8px;">
            <span class="muted" id="sync-status">Syncing...</span>
            <button type="button" class="small secondary" onclick="refreshAll()">Refresh</button>
          </div>
        </div>

        <!-- Grouped Category Cards -->
        <div class="group-grid" id="grouped-metrics-grid"></div>

        <!-- Daily Targets & Recovery Strip -->
        <div class="stats-grid" id="daily-summary-strip" style="margin-top: 12px;"></div>
      </div>

      <div class="grid">
        <div class="card">
          <h2>Muscle Recovery • <span id="dash-gender-label">Male</span></h2>
          <div class="muted" id="recovery-meta" style="margin-bottom: 8px;">Loading recovery status...</div>
          <div class="body-map-box">
            <div id="dash-body-svg-wrap" style="width: 100%; display: flex; justify-content: center;"></div>
            <div class="legend-row">
              <span><i class="dot" style="background: #f97316;"></i>Trained &lt;48h (Fatigued)</span>
              <span><i class="dot" style="background: rgba(249,115,22,0.36);"></i>Recovering (2–7d)</span>
              <span><i class="dot" style="background: var(--muscle-base);"></i>Fresh</span>
            </div>
          </div>
          <div id="dash-recovery-summary" class="muted" style="margin-top: 8px; text-align: center;"></div>
        </div>

        <div class="card">
          <div style="display: flex; justify-content: space-between; align-items: center; gap: 8px; margin-bottom: 12px;">
            <h2 style="margin: 0;">Workout Calendar</h2>
            <button type="button" class="small secondary" onclick="switchTab('live')">Live Tracker ›</button>
          </div>
          <div class="cal-header">
            <button type="button" class="small secondary" onclick="shiftCalendarMonth(-1)">‹ Prev</button>
            <strong id="cal-month-title">Month</strong>
            <button type="button" class="small secondary" onclick="shiftCalendarMonth(1)">Next ›</button>
          </div>
          <div class="cal-grid" id="cal-grid"></div>

          <form id="schedule-workout-form" style="margin-top: 12px; border-top: 1px solid var(--border); padding-top: 10px;">
            <h3>Assign Workout to Date</h3>
            <div class="row-2">
              <div>
                <label>Date</label>
                <input id="sched-date" type="date" required />
              </div>
              <div>
                <label>From Plan (optional)</label>
                <select id="sched-template-select" onchange="onSchedTemplateChange()"></select>
              </div>
            </div>
            <label>Workout Title</label>
            <input id="sched-title" placeholder="e.g. Upper Body Strength" required />
            <button type="submit">+ Assign Workout to Date</button>
          </form>
          <div id="sched-day-events" style="margin-top: 10px;"></div>
        </div>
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

      <div class="card">
        <h2>Recent Completed Workouts</h2>
        <div id="workout-list" class="muted">Loading...</div>
      </div>
    </div>

    <!-- ==================== WORKOUT BUILDER TAB ==================== -->
    <div id="view-builder" class="view">
      <div style="display: flex; justify-content: flex-end; margin-bottom: 12px;">
        <button type="button" class="small secondary" onclick="switchTab('live')">Open Live Tracker ›</button>
      </div>
      <div class="builder-layout">
        <div class="card">
          <h2>Build Workout Plan</h2>
          <div class="row-2">
            <div>
              <label>Plan Name</label>
              <input id="tpl-name" placeholder="e.g. Upper Body A" />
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
          <h2>Body Map • <span id="builder-gender-label">Male</span></h2>
          <div class="body-map-box">
            <div id="builder-body-svg-wrap" style="width: 100%; display: flex; justify-content: center;"></div>
            <div class="legend-row">
              <span><i class="dot" style="background: #f97316;"></i>Selected Primary</span>
              <span><i class="dot" style="background: rgba(249,115,22,0.64);"></i>Workout Plan</span>
              <span><i class="dot" style="background: rgba(249,115,22,0.36);"></i>Secondary</span>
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
                    <option value="Upper Chest">Upper Chest</option>
                    <option value="Lats">Lats</option>
                    <option value="Upper Back">Upper Back</option>
                    <option value="Traps">Traps</option>
                    <option value="Lower Back">Lower Back</option>
                    <option value="Front Delts">Front Delts</option>
                    <option value="Side Delts">Side Delts</option>
                    <option value="Rear Delts">Rear Delts</option>
                    <option value="Biceps">Biceps</option>
                    <option value="Triceps">Triceps</option>
                    <option value="Forearms">Forearms</option>
                    <option value="Abs">Abs</option>
                    <option value="Obliques">Obliques</option>
                    <option value="Hip Flexors">Hip Flexors</option>
                    <option value="Quads">Quads</option>
                    <option value="Hamstrings">Hamstrings</option>
                    <option value="Glutes">Glutes</option>
                    <option value="Adductors">Adductors</option>
                    <option value="Calves">Calves</option>
                  </select>
                </div>
              </div>
              <label>Secondary Muscles</label>
              <div class="eq-checks" id="ex-sec-muscles">
                <label class="eq-chip"><input type="checkbox" value="Chest" /> Chest</label>
                <label class="eq-chip"><input type="checkbox" value="Upper Chest" /> Upper Chest</label>
                <label class="eq-chip"><input type="checkbox" value="Lats" /> Lats</label>
                <label class="eq-chip"><input type="checkbox" value="Upper Back" /> Upper Back</label>
                <label class="eq-chip"><input type="checkbox" value="Traps" /> Traps</label>
                <label class="eq-chip"><input type="checkbox" value="Lower Back" /> Lower Back</label>
                <label class="eq-chip"><input type="checkbox" value="Front Delts" /> Front Delts</label>
                <label class="eq-chip"><input type="checkbox" value="Side Delts" /> Side Delts</label>
                <label class="eq-chip"><input type="checkbox" value="Rear Delts" /> Rear Delts</label>
                <label class="eq-chip"><input type="checkbox" value="Biceps" /> Biceps</label>
                <label class="eq-chip"><input type="checkbox" value="Triceps" /> Triceps</label>
                <label class="eq-chip"><input type="checkbox" value="Forearms" /> Forearms</label>
                <label class="eq-chip"><input type="checkbox" value="Abs" /> Abs</label>
                <label class="eq-chip"><input type="checkbox" value="Obliques" /> Obliques</label>
                <label class="eq-chip"><input type="checkbox" value="Hip Flexors" /> Hip Flexors</label>
                <label class="eq-chip"><input type="checkbox" value="Quads" /> Quads</label>
                <label class="eq-chip"><input type="checkbox" value="Hamstrings" /> Hamstrings</label>
                <label class="eq-chip"><input type="checkbox" value="Glutes" /> Glutes</label>
                <label class="eq-chip"><input type="checkbox" value="Adductors" /> Adductors</label>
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
          <div style="font-size: 1.4rem; font-weight: 700; display: flex; align-items: center; gap: 6px;">
            <span class="heart-pulse" aria-hidden="true">
              <svg width="20" height="20" viewBox="0 0 24 24" fill="currentColor"><path d="M12 21.35l-1.45-1.32C5.4 15.36 2 12.28 2 8.5 2 5.42 4.42 3 7.5 3c1.74 0 3.41.81 4.5 2.09C13.09 3.81 14.76 3 16.5 3 19.58 3 22 5.42 22 8.5c0 3.78-3.4 6.86-8.55 11.54L12 21.35z"/></svg>
            </span>
            <span id="live-tab-hr">-- bpm</span>
          </div>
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
                <input id="live-session-title" placeholder="e.g. Upper Body Session" />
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
            <div class="row-4">
              <div>
                <label>Workout Date</label>
                <input id="live-session-date" type="date" />
              </div>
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
          <h2>Body Map • <span id="live-gender-label">Male</span></h2>
          <div class="body-map-box">
            <div id="live-body-svg-wrap" style="width: 100%; display: flex; justify-content: center;"></div>
            <div class="legend-row">
              <span><i class="dot" style="background: #f97316;"></i>Focused Exercise</span>
              <span><i class="dot" style="background: rgba(249,115,22,0.64);"></i>Workout Muscles</span>
              <span><i class="dot" style="background: rgba(249,115,22,0.36);"></i>Secondary</span>
            </div>
          </div>
          <div id="live-muscle-summary" class="muted" style="margin-top: 10px; text-align: center;"></div>
        </div>
      </div>
    </div>

    <!-- ==================== SLEEP TAB ==================== -->
    <div id="view-sleep" class="view">
      <div class="stats-grid" id="sleep-kpi-strip" style="margin-bottom: 16px;"></div>

      <!-- Google Health Style Sleep Score & Analysis Card -->
      <div class="grid">
        <div class="card">
          <div style="display: flex; justify-content: space-between; align-items: center; gap: 8px; flex-wrap: wrap;">
            <h2 style="margin: 0;">Sleep Analysis &amp; Score</h2>
            <span class="badge" id="sleep-rating-badge">--</span>
          </div>
          <div style="display: flex; align-items: center; gap: 18px; margin-top: 12px; flex-wrap: wrap;">
            <div style="position: relative; width: 108px; height: 108px; flex-shrink: 0;">
              <svg viewBox="0 0 100 100" style="width: 108px; height: 108px; transform: rotate(-90deg);">
                <circle cx="50" cy="50" r="42" fill="none" stroke="var(--border)" stroke-width="9" />
                <circle id="sleep-score-ring" cx="50" cy="50" r="42" fill="none" stroke="var(--accent)" stroke-width="9" stroke-linecap="round" stroke-dasharray="263.9" stroke-dashoffset="263.9" />
              </svg>
              <div style="position: absolute; inset: 0; display: flex; flex-direction: column; align-items: center; justify-content: center;">
                <span id="sleep-score-ring-val" style="font-size: 1.55rem; font-weight: 800; line-height: 1;">--</span>
                <span class="muted" style="font-size: 0.7rem;">SCORE</span>
              </div>
            </div>
            <div style="flex: 1; min-width: 190px;" id="sleep-score-breakdown"></div>
          </div>

          <div style="margin-top: 14px;">
            <div style="display: flex; justify-content: space-between; font-size: 0.78rem; color: var(--muted); margin-bottom: 4px;">
              <span>Sleep Stages &amp; Awake Time</span>
              <span id="sleep-efficiency-label">Efficiency: --</span>
            </div>
            <div id="sleep-stage-bar" style="display: flex; width: 100%; height: 12px; border-radius: 999px; overflow: hidden; background: var(--border);"></div>
            <div class="legend-row" style="justify-content: flex-start; margin-top: 6px;" id="sleep-stage-legend"></div>
          </div>

          <div id="sleep-insights-list" style="margin-top: 12px; border-top: 1px solid var(--border); padding-top: 10px;"></div>
        </div>

        <div class="card">
          <div style="display: flex; justify-content: space-between; align-items: center; gap: 8px; flex-wrap: wrap;">
            <h2 style="margin: 0;">Live Sleep Sensors</h2>
            <div style="display: flex; gap: 6px;">
              <button type="button" class="small secondary" onclick="fillFormFromSleepSensors()">Fill Form</button>
              <button type="button" class="small" onclick="logSleepFromSensors()">Log From Sensors</button>
            </div>
          </div>
          <div class="muted" style="margin-top: 4px;">Map these sensors in Settings to auto-detect sleep onset, wake-up, latency, awakenings &amp; out-of-bed delay.</div>
          <div id="sleep-live-sensors-grid" style="margin-top: 10px;"></div>
          <div class="muted" id="sleep-sensor-msg" style="margin-top: 8px;"></div>
        </div>
      </div>

      <div class="grid">
        <div class="card">
          <h2>Sleep Duration &amp; Score Trend</h2>
          <div class="muted">Duration in hours (orange)</div>
          <svg id="sleep-chart" class="chart" viewBox="0 0 420 180"></svg>
        </div>

        <div class="card">
          <h2>Log Sleep Session</h2>
          <form id="sleep-form">
            <div class="row-3">
              <div>
                <label>Sleep Date</label>
                <input id="sl-date" type="date" required />
              </div>
              <div>
                <label>Fell Asleep Time</label>
                <input id="sl-fell-asleep" type="time" oninput="recalcSleepFormPreview()" />
              </div>
              <div>
                <label>Wake Up Time</label>
                <input id="sl-wake-up" type="time" oninput="recalcSleepFormPreview()" />
              </div>
            </div>
            <div class="row-3">
              <div>
                <label>To Fall Asleep (min)</label>
                <input id="sl-latency" type="number" min="0" max="600" value="15" oninput="recalcSleepFormPreview()" />
              </div>
              <div>
                <label>Time Awake (min)</label>
                <input id="sl-awake" type="number" min="0" max="600" value="10" oninput="recalcSleepFormPreview()" />
              </div>
              <div>
                <label>To Get Out of Bed (min)</label>
                <input id="sl-out-of-bed" type="number" min="0" max="600" value="10" oninput="recalcSleepFormPreview()" />
              </div>
            </div>
            <div class="row-4">
              <div>
                <label>Duration (h)</label>
                <input id="sl-duration" type="number" step="0.1" placeholder="Auto or 7.5" />
              </div>
              <div>
                <label>Deep (h)</label>
                <input id="sl-deep" type="number" step="0.1" value="0" />
              </div>
              <div>
                <label>REM (h)</label>
                <input id="sl-rem" type="number" step="0.1" value="0" />
              </div>
              <div>
                <label>Score (auto if blank)</label>
                <input id="sl-score" type="number" min="0" max="100" placeholder="Auto" />
              </div>
            </div>
            <div class="muted" id="sl-calc-hint" style="margin-top: 6px;"></div>
            <label>Notes (optional)</label>
            <input id="sl-notes" placeholder="e.g. Woke up refreshed" />
            <button type="submit">Save Sleep Entry</button>
          </form>
        </div>
      </div>

      <div class="card">
        <h2>Sleep History</h2>
        <div id="sleep-history-list" class="muted">Loading...</div>
      </div>
    </div>

    <!-- ==================== HYGIENE TAB ==================== -->
    <div id="view-hygiene" class="view">
      <div class="grid">
        <div class="card">
          <h2>Hygiene Tooth &amp; Section Timer</h2>
          <div class="muted" id="oralb-ha-status">Oral-B HA sensors: check Settings to link live brush entities.</div>

          <div class="oralb-stage" style="margin-top: 10px;">
            <svg class="tooth-arch-svg" viewBox="0 0 260 210" xmlns="http://www.w3.org/2000/svg">
              <!-- Upper Left Quadrant (Top-Right of screen = anatomical upper left) -->
              <path id="quad-ul" class="quad-zone active" onclick="selectBrushQuadrant(0)" d="M132 18 C178 18, 216 48, 224 94 L194 98 C188 66, 164 46, 132 46 Z" />
              <!-- Upper Right Quadrant (Top-Left of screen = anatomical upper right) -->
              <path id="quad-ur" class="quad-zone" onclick="selectBrushQuadrant(1)" d="M128 18 C82 18, 44 48, 36 94 L66 98 C72 66, 96 46, 128 46 Z" />
              <!-- Lower Right Quadrant (Bottom-Left of screen) -->
              <path id="quad-lr" class="quad-zone" onclick="selectBrushQuadrant(2)" d="M36 114 C44 160, 82 190, 128 190 L128 162 C96 162, 72 142, 66 110 Z" />
              <!-- Lower Left Quadrant (Bottom-Right of screen) -->
              <path id="quad-ll" class="quad-zone" onclick="selectBrushQuadrant(3)" d="M224 114 C216 160, 178 190, 132 190 L132 162 C164 162, 188 142, 194 110 Z" />

              <!-- Individual Tooth Dividers around Upper & Lower Arch -->
              <g stroke="var(--surface-2)" stroke-width="1.5">
                <line x1="154" y1="19" x2="150" y2="47" />
                <line x1="176" y1="26" x2="169" y2="52" />
                <line x1="196" y1="40" x2="184" y2="63" />
                <line x1="212" y1="62" x2="193" y2="79" />

                <line x1="106" y1="19" x2="110" y2="47" />
                <line x1="84" y1="26" x2="91" y2="52" />
                <line x1="64" y1="40" x2="76" y2="63" />
                <line x1="48" y1="62" x2="67" y2="79" />

                <line x1="48" y1="146" x2="67" y2="129" />
                <line x1="64" y1="168" x2="76" y2="145" />
                <line x1="84" y1="182" x2="91" y2="156" />
                <line x1="106" y1="189" x2="110" y2="161" />

                <line x1="212" y1="146" x2="193" y2="129" />
                <line x1="196" y1="168" x2="184" y2="145" />
                <line x1="176" y1="182" x2="169" y2="156" />
                <line x1="154" y1="189" x2="150" y2="161" />
              </g>

              <!-- Center Timer Readout Inside Mouth Graphic -->
              <text x="130" y="100" text-anchor="middle" fill="var(--accent)" font-size="22" font-weight="800" id="brush-total-clock">02:00</text>
              <text x="130" y="118" text-anchor="middle" fill="var(--text)" font-size="10.5" font-weight="700" id="brush-active-section-label">Upper Left</text>
              <text x="130" y="132" text-anchor="middle" fill="var(--muted)" font-size="10" id="brush-section-clock">00:30</text>
            </svg>

            <div class="quad-pills">
              <div class="quad-pill active" id="pill-0" onclick="selectBrushQuadrant(0)"><span>1. Upper Left</span><span id="qsec-0">30s</span></div>
              <div class="quad-pill" id="pill-1" onclick="selectBrushQuadrant(1)"><span>2. Upper Right</span><span id="qsec-1">30s</span></div>
              <div class="quad-pill" id="pill-2" onclick="selectBrushQuadrant(2)"><span>3. Lower Right</span><span id="qsec-2">30s</span></div>
              <div class="quad-pill" id="pill-3" onclick="selectBrushQuadrant(3)"><span>4. Lower Left</span><span id="qsec-3">30s</span></div>
            </div>
          </div>

          <div class="row-3" style="margin-top: 10px;">
            <div>
              <label>Seconds / Section</label>
              <input id="brush-per-sec" type="number" value="30" min="5" max="180" onchange="resetBrushTimer()" />
            </div>
            <div>
              <label>Brush Mode</label>
              <select id="brush-mode">
                <option value="Daily Clean">Daily Clean</option>
                <option value="Sensitive">Sensitive</option>
                <option value="Gum Care">Gum Care</option>
                <option value="Whitening">Whitening</option>
                <option value="Intense">Intense</option>
              </select>
            </div>
            <div>
              <label>&nbsp;</label>
              <button type="button" style="margin-top: 4px;" id="brush-start-btn" onclick="toggleBrushTimer()">Start</button>
            </div>
          </div>
          <div class="row-2">
            <button type="button" class="secondary" onclick="resetBrushTimer()">Reset Timer</button>
            <button type="button" onclick="logCurrentBrushSession()">Log Session Now</button>
          </div>
          <div class="muted" id="brush-log-msg" style="margin-top: 6px;"></div>
        </div>

        <div class="card">
          <h2>Brushing History</h2>
          <div id="oralb-history-list" class="muted">Loading...</div>
        </div>
      </div>
    </div>

    <!-- ==================== FOOD LOG TAB ==================== -->
    <div id="view-food" class="view">
      <div class="card" style="margin-bottom: 16px;">
        <div style="display: flex; justify-content: space-between; align-items: center; gap: 8px; flex-wrap: wrap;">
          <h2 style="margin: 0;">Daily Macros &amp; Micros vs Goals (<span id="food-summary-day">Today</span>)</h2>
          <span class="muted">Ask Coach in chat to update your nutrition goals</span>
        </div>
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
            <div class="row-3">
              <div>
                <label>Vitamin C (mg)</label>
                <input id="f-vitc" type="number" step="0.1" value="0" />
              </div>
              <div>
                <label>Vitamin D (mcg)</label>
                <input id="f-vitd" type="number" step="0.1" value="0" />
              </div>
              <div>
                <label>Hydration (ml)</label>
                <input id="f-water" type="number" step="10" value="0" placeholder="e.g. 250 or fruit/soup water" />
              </div>
            </div>
            <label>Notes (optional)</label>
            <input id="f-notes" placeholder="Portion size or recipe notes" />
            <button type="submit">Log Food</button>
          </form>
        </div>

        <div class="card">
          <div style="display: flex; justify-content: space-between; align-items: center; gap: 8px; flex-wrap: wrap; margin-bottom: 10px;">
            <h2 style="margin: 0;">Food Log</h2>
            <div style="display: flex; align-items: center; gap: 6px;">
              <button type="button" class="small secondary" onclick="shiftFoodDay(-1)">‹ Prev</button>
              <input id="food-day-picker" type="date" style="width: auto; margin-top: 0; padding: 4px 8px; font-size: 0.82rem;" onchange="onFoodDayPickerChange(this.value)" />
              <button type="button" class="small secondary" id="food-next-day-btn" onclick="shiftFoodDay(1)">Next ›</button>
            </div>
          </div>
          <div id="food-list" class="muted">Loading...</div>
        </div>
      </div>

      <div class="card">
        <h2>Macro &amp; Micronutrient Daily Goals</h2>
        <div class="muted">Set daily targets for each macro and micronutrient, or ask Coach in chat to tune them for your goals.</div>
        <form id="nutrition-goals-form">
          <div class="muted" style="margin-top: 10px; font-weight: 600;">Macro Goals</div>
          <div class="row-3">
            <div>
              <label>Calories (kcal)</label>
              <input id="g-cal" type="number" step="10" value="2400" />
            </div>
            <div>
              <label>Protein (g)</label>
              <input id="g-pro" type="number" step="1" value="160" />
            </div>
            <div>
              <label>Carbs (g)</label>
              <input id="g-carb" type="number" step="1" value="260" />
            </div>
          </div>
          <div class="row-2">
            <div>
              <label>Fat (g)</label>
              <input id="g-fat" type="number" step="1" value="75" />
            </div>
            <div>
              <label>Fiber (g)</label>
              <input id="g-fib" type="number" step="1" value="32" />
            </div>
          </div>
          <div class="muted" style="margin-top: 10px; font-weight: 600;">Micro Goals</div>
          <div class="row-3">
            <div>
              <label>Sodium (mg)</label>
              <input id="g-sod" type="number" step="10" value="2300" />
            </div>
            <div>
              <label>Potassium (mg)</label>
              <input id="g-pot" type="number" step="50" value="3500" />
            </div>
            <div>
              <label>Iron (mg)</label>
              <input id="g-iron" type="number" step="0.5" value="18" />
            </div>
          </div>
          <div class="row-3">
            <div>
              <label>Vitamin C (mg)</label>
              <input id="g-vitc" type="number" step="1" value="90" />
            </div>
            <div>
              <label>Vitamin D (mcg)</label>
              <input id="g-vitd" type="number" step="1" value="20" />
            </div>
            <div>
              <label>Hydration Goal (ml)</label>
              <input id="g-water" type="number" step="50" value="2500" />
            </div>
          </div>
          <button type="submit">Save Nutrition Goals</button>
        </form>
        <div class="muted" id="food-goals-msg" style="margin-top: 6px;"></div>
      </div>

      <div class="card" style="margin-bottom: 16px;">
        <div style="display: flex; justify-content: space-between; align-items: center; gap: 8px; flex-wrap: wrap;">
          <h2 style="margin: 0;">Fasting &amp; Intake Timing</h2>
          <span class="muted" id="fasting-timing-meta">Checking last food &amp; fluid times...</span>
        </div>
        <div class="stats-grid" id="fasting-kpi-strip" style="margin-top: 10px;"></div>

        <div class="row-3" style="margin-top: 12px;">
          <div>
            <label>Target Fast (hours)</label>
            <input id="fast-target-hours" type="number" step="0.5" value="16" min="1" max="120" />
          </div>
          <div>
            <label>Fast Notes (optional)</label>
            <input id="fast-notes" placeholder="e.g. Overnight 16:8" />
          </div>
          <div style="display: flex; gap: 6px; align-items: flex-end;">
            <button type="button" style="margin-top: 4px;" id="fast-start-btn" onclick="startFast()">Start Fast</button>
            <button type="button" class="secondary" style="margin-top: 4px;" id="fast-end-btn" onclick="endFast()">End Fast</button>
          </div>
        </div>
        <div class="muted" id="fast-action-msg" style="margin-top: 6px;"></div>
        <div id="fasting-history-list" style="margin-top: 10px;"></div>
      </div>

      <div class="card" style="margin-bottom: 16px;">
        <h2>Food &amp; Fluid Timing vs. Sleep Correlation</h2>
        <div class="muted">Compares pre-sleep meal gaps, late calories, and late fluids against sleep duration and Sleep Score.</div>
        <div id="food-sleep-correlation-summary" style="margin-top: 10px;"></div>
        <div id="food-sleep-correlation-list" style="margin-top: 10px;"></div>
      </div>
    </div>

    <!-- ==================== PROFILE TAB ==================== -->
    <div id="view-profile" class="view">
      <div class="grid">
        <div class="card">
          <div style="display: flex; justify-content: space-between; align-items: center; gap: 8px; margin-bottom: 12px;">
            <h2 style="margin: 0;">User Profile, Targets &amp; Sleep Schedule</h2>
            <button type="button" class="small secondary" onclick="switchTab('settings')">Sensor Settings</button>
          </div>
          <div class="muted" id="ha-user-meta">Linked automatically to your signed-in Home Assistant account.</div>
          <form id="user-profile-form">
            <div class="row-2">
              <div>
                <label>Display Name</label>
                <input id="u-name" required />
              </div>
              <div>
                <label>Gender (Body Map)</label>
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
            <div class="row-2">
              <div>
                <label>Daily Calorie Target (kcal)</label>
                <input id="u-cal-target" type="number" step="50" value="2400" />
              </div>
              <div>
                <label>Daily Protein Target (g)</label>
                <input id="u-pro-target" type="number" step="5" value="160" />
              </div>
            </div>
            <div class="row-2">
              <div>
                <label>Scheduled Bedtime</label>
                <input id="u-bed-target" type="time" value="22:30" />
              </div>
              <div>
                <label>Scheduled Wake Time</label>
                <input id="u-wake-target" type="time" value="06:30" />
              </div>
            </div>
            <label>Primary Fitness Goal</label>
            <input id="u-goal" placeholder="e.g. Build strength & improve 2.5k run time" />
            <button type="submit">Save Profile &amp; Schedule</button>
          </form>
          <div class="muted" id="user-save-msg" style="margin-top: 6px;"></div>
        </div>
      </div>
    </div>

    <!-- ==================== SETTINGS TAB ==================== -->
    <div id="view-settings" class="view">
      <div class="grid">
        <div class="card">
          <h2>Grouped Sensor Assignments</h2>
          <div class="muted">Assign Home Assistant sensors by category.</div>
          <div id="entity-inputs" class="group-grid"></div>
          <button type="button" onclick="saveEntities()">Save Sensor Assignments</button>
          <div class="muted" id="entity-save-msg" style="margin-top: 6px;"></div>

          <div style="border-top: 1px solid var(--border); margin-top: 14px; padding-top: 10px;">
            <h3>Add Custom Metric Sensor</h3>
            <form id="custom-metric-form">
              <div class="row-2">
                <div>
                  <label>Metric Label</label>
                  <input id="cm-label" placeholder="e.g. VO2 Max" required />
                </div>
                <div>
                  <label>Unit</label>
                  <input id="cm-unit" placeholder="mL/kg/min" />
                </div>
              </div>
              <label>Home Assistant Entity ID</label>
              <input id="cm-entity" placeholder="e.g. sensor.vo2_max" />
              <button type="submit" class="secondary">+ Add Custom Metric</button>
            </form>
            <div class="muted" id="custom-metric-msg" style="margin-top: 6px;"></div>
            <div id="custom-metrics-list" style="margin-top: 10px;"></div>
          </div>
        </div>

        <div class="card">
          <h2>Home Assistant Events &amp; Automations</h2>
          <div class="muted" style="line-height: 1.55;">
              Events emitted to Home Assistant:<br/>
              • <code class="inline">health_assistant_workout_started</code> / <code class="inline">ended</code><br/>
              • <code class="inline">health_assistant_sleep_logged</code><br/>
              • <code class="inline">health_assistant_brushing_logged</code><br/>
              • <code class="inline">health_assistant_set_completed</code> / <code class="inline">rest_started</code>
            </div>
            <button type="button" class="secondary" onclick="testEmitEvent()">Fire Test HA Event</button>
            <div class="muted" id="ha-event-msg" style="margin-top: 6px;"></div>
        </div>
      </div>
    </div>
  </div>

  <!-- Chat-Style Floating AI Health Coach Panel & FAB -->
  <div class="coach-panel" id="coach-panel">
    <div style="display: flex; justify-content: space-between; align-items: center;">
      <h2 style="margin: 0;">AI Health Coach</h2>
      <div style="display: flex; gap: 6px;">
        <button type="button" class="small secondary" onclick="clearCoachChat()">Clear</button>
        <button type="button" class="small secondary" onclick="toggleCoachPanel(false)">✕</button>
      </div>
    </div>
    <div class="coach-messages" id="coach-messages">
      <div class="chat-bubble assistant">Hi! Ask me for coaching advice, tell me to build a training program on your calendar, or ask me to start a workout.</div>
    </div>
    <div class="coach-input-row">
      <textarea id="coach-prompt" rows="1" placeholder="Message Coach... (Enter to send)" onkeydown="onCoachKeyDown(event)"></textarea>
      <button type="button" onclick="askCoach()">Send</button>
    </div>
  </div>
  <button type="button" class="coach-fab" id="coach-fab" onclick="toggleCoachPanel()">
    <svg width="18" height="18" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.2" stroke-linecap="round" stroke-linejoin="round"><path d="M12 3l1.9 4.6L18.5 9.5l-4.6 1.9L12 16l-1.9-4.6L5.5 9.5l4.6-1.9L12 3z"/><path d="M19 16l.9 2.1L22 19l-2.1.9L19 22l-.9-2.1L16 19l2.1-.9L19 16z"/></svg>
    <span>Coach</span>
  </button>

  <script>
    let activeUser = { ha_user_id: "default", display_name: "Home Assistant User", gender: "male", dob: "", height_cm: 0, goal: "", calorie_target: 2400, protein_target: 160, bedtime_target: "22:30", wake_target: "06:30", has_avatar: false };
    let conversationId = null;
    let configuredEntities = [];
    let equipmentInventory = [];
    let platesInventory = [];
    let exerciseLibrary = [];
    let savedTemplates = [];
    let draftPlanExercises = [];
    let calendarEvents = [];
    let recoveryData = { fatigued_muscles: [], recovering_muscles: [], fresh_muscle_count: 20, workouts_7d: 0, days_since_last_workout: null, last_workout_title: null };
    let foodSummary = { today_totals: {}, targets: { calorie_target: 2400, protein_target: 160 } };
    let sleepSummary = { bedtime_target: "22:30", wake_target: "06:30", latest: null, logs: [], trend: [] };
    let oralbSummary = { ha_live: {}, logs: [] };
    let calYear = new Date().getFullYear();
    let calMonth = new Date().getMonth();
    let selectedCalDate = new Date().toISOString().slice(0, 10);

    // Live workout & rest timer state
    let liveBlocks = [];
    let liveFocusedBlockIdx = 0;
    let liveHrStart = null;
    let liveHrPeak = null;
    let restRemaining = 0;
    let restInterval = null;

    // Oral-B quadrant brushing timer state
    const BRUSH_QUADS = [
      { name: "Upper Left", svgId: "quad-ul" },
      { name: "Upper Right", svgId: "quad-ur" },
      { name: "Lower Right", svgId: "quad-lr" },
      { name: "Lower Left", svgId: "quad-ll" },
    ];
    let brushActiveQuad = 0;
    let brushPerSec = 30;
    let brushQuadRemaining = 30;
    let brushElapsedTotal = 0;
    let brushRunning = false;
    let brushInterval = null;

    const HEART_SVG = `<span class="heart-pulse" aria-hidden="true"><svg width="15" height="15" viewBox="0 0 24 24" fill="currentColor"><path d="M12 21.35l-1.45-1.32C5.4 15.36 2 12.28 2 8.5 2 5.42 4.42 3 7.5 3c1.74 0 3.41.81 4.5 2.09C13.09 3.81 14.76 3 16.5 3 19.58 3 22 5.42 22 8.5c0 3.78-3.4 6.86-8.55 11.54L12 21.35z"/></svg></span>`;

    function applyTheme(theme) {
      document.documentElement.setAttribute("data-theme", theme);
      localStorage.setItem("ha_theme", theme);
      document.getElementById("theme-toggle-btn").textContent = theme === "light" ? "Dark Mode" : "Light Mode";
    }

    function toggleTheme() {
      const cur = document.documentElement.getAttribute("data-theme") || "dark";
      applyTheme(cur === "dark" ? "light" : "dark");
    }

    function toggleCoachPanel(forceState = null) {
      const panel = document.getElementById("coach-panel");
      const open = forceState !== null ? forceState : !panel.classList.contains("open");
      panel.classList.toggle("open", open);
      if (open) {
        setTimeout(() => document.getElementById("coach-prompt").focus(), 50);
      }
    }

    function clearCoachChat() {
      conversationId = null;
      document.getElementById("coach-messages").innerHTML =
        `<div class="chat-bubble assistant">Chat cleared. How can I help with your training or nutrition?</div>`;
    }

    function appendChatBubble(role, text, actionBadges = []) {
      const box = document.getElementById("coach-messages");
      const div = document.createElement("div");
      div.className = `chat-bubble ${role}`;
      div.textContent = text;
      actionBadges.forEach(label => {
        const br = document.createElement("br");
        const pill = document.createElement("span");
        pill.className = "chat-action-pill";
        pill.textContent = label;
        div.appendChild(br);
        div.appendChild(pill);
      });
      box.appendChild(div);
      box.scrollTop = box.scrollHeight;
      return div;
    }

    function onCoachKeyDown(ev) {
      if (ev.key === "Enter" && !ev.shiftKey) {
        ev.preventDefault();
        askCoach();
      }
    }

    function switchTab(tabName) {
      ["dashboard", "builder", "live", "sleep", "hygiene", "food", "profile", "settings"].forEach(t => {
        const vEl = document.getElementById(`view-${t}`);
        if (vEl) vEl.classList.toggle("active", t === tabName);
        const tEl = document.getElementById(`tab-${t}`);
        if (tEl) tEl.classList.toggle("active", t === tabName);
      });
      if (tabName === "dashboard") {
        renderDashboardRecoveryMap();
        renderDailySummaryStrip();
      }
      if (tabName === "builder") renderBuilderBodyMap();
      if (tabName === "live") renderLiveBodyMap();
      if (tabName === "sleep") renderSleepTab();
      if (tabName === "hygiene") renderOralbUi();
    }

    function emitHaEvent(eventType, data = {}) {
      fetch("./api/ha/event", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ event_type: eventType, data }),
      }).catch(() => {});
    }

    async function testEmitEvent() {
      const msg = document.getElementById("ha-event-msg");
      const res = await fetch("./api/ha/event", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ event_type: "health_assistant_test", data: { status: "ok" } }),
      });
      const out = await res.json();
      msg.textContent = out.fired
        ? "Fired event 'health_assistant_test' to Home Assistant!"
        : `Could not fire event: ${out.error || out.reason || "error"}`;
    }

    // ---------- Traffic Light & Grouped Metrics Renderer on Health Overview ----------
    function getTrafficLightClass(key, m) {
      if (!m) return "";
      const num = (m.numeric !== null && m.numeric !== undefined && !Number.isNaN(Number(m.numeric)))
        ? Number(m.numeric)
        : (typeof m.state === "string" && /^-?\\d+(\\.\\d+)?$/.test(m.state.trim()) ? parseFloat(m.state.trim()) : null);

      if (key === "resting_hr" && num !== null) {
        if (num <= 65) return "traffic-green";
        if (num <= 80) return "traffic-amber";
        return "traffic-red";
      }
      if (key === "bp_systolic" && num !== null) {
        if (num < 120) return "traffic-green";
        if (num <= 129) return "traffic-amber";
        return "traffic-red";
      }
      if (key === "bp_diastolic" && num !== null) {
        if (num < 80) return "traffic-green";
        if (num <= 84) return "traffic-amber";
        return "traffic-red";
      }
      if (key === "body_fat" && num !== null) {
        if (num <= 20) return "traffic-green";
        if (num <= 28) return "traffic-amber";
        return "traffic-red";
      }
      if (key === "hrv" && num !== null) {
        if (num >= 50) return "traffic-green";
        if (num >= 30) return "traffic-amber";
        return "traffic-red";
      }
      if (key === "sleep_hours" && num !== null) {
        if (num >= 7) return "traffic-green";
        if (num >= 6) return "traffic-amber";
        return "traffic-red";
      }
      if (key === "steps" && num !== null) {
        if (num >= 8000) return "traffic-green";
        if (num >= 5000) return "traffic-amber";
        return "traffic-red";
      }
      if (key === "active_calories" && num !== null) {
        if (num >= 400) return "traffic-green";
        if (num >= 200) return "traffic-amber";
        return "traffic-red";
      }
      if ((key === "last_brushed" || key === "last_showered") && m.state) {
        const dt = new Date(m.state);
        if (!Number.isNaN(dt.getTime())) {
          const hrsAgo = (Date.now() - dt.getTime()) / 3600000;
          if (hrsAgo <= 14) return "traffic-green";
          if (hrsAgo <= 26) return "traffic-amber";
          return "traffic-red";
        }
      }
      return "";
    }

    function formatMetricDisplay(key, m) {
      if (!m) return "--";
      let displayVal = m.state ?? "--";
      if (m.numeric !== null && m.numeric !== undefined && !Number.isNaN(Number(m.numeric))) {
        const rounded = Math.round(Number(m.numeric) * 100) / 100;
        displayVal = `${rounded}${m.unit ? " " + m.unit : ""}`;
      } else if (typeof displayVal === "string" && /^-?\\d+\\.\\d+$/.test(displayVal.trim())) {
        const rounded = Math.round(parseFloat(displayVal) * 100) / 100;
        displayVal = `${rounded}${m.unit ? " " + m.unit : ""}`;
      } else if ((key === "last_brushed" || key === "last_showered") && typeof displayVal === "string" && displayVal.includes("T")) {
        const d = new Date(displayVal);
        if (!Number.isNaN(d.getTime())) {
          displayVal = d.toLocaleString([], { month: "short", day: "numeric", hour: "2-digit", minute: "2-digit" });
        }
      }

      const tlClass = key === "live_hr" ? "" : getTrafficLightClass(key, m);
      const tlDot = tlClass ? `<span class="traffic-dot ${tlClass}" aria-hidden="true"></span>` : "";

      if (key === "live_hr") {
        return `${HEART_SVG}<span>${displayVal}</span>`;
      }
      return `<span>${displayVal}</span>${tlDot}`;
    }

    function renderGroupedMetrics(metrics, orderedKeys) {
      const grid = document.getElementById("grouped-metrics-grid");
      const mergedMetrics = { ...(metrics || {}) };

      if (oralbSummary && oralbSummary.last_brushed) {
        mergedMetrics.last_brushed = {
          label: "Last Brushed",
          entity_id: "builtin_brushing_log",
          state: oralbSummary.last_brushed,
          numeric: null,
          unit: "",
        };
      }

      const hasAssignedSensor = (k) => {
        if (k === "last_brushed") return Boolean(mergedMetrics.last_brushed && mergedMetrics.last_brushed.state);
        const m = mergedMetrics[k];
        return Boolean(m && typeof m.entity_id === "string" && m.entity_id.trim() !== "");
      };

      const heartKeys = ["live_hr", "resting_hr", "bp_systolic", "bp_diastolic"].filter(hasAssignedSensor);
      const metabolicKeys = ["weight", "body_fat", "active_calories"].filter(hasAssignedSensor);
      const activityKeys = ["hrv", "sleep_hours", "steps"].filter(hasAssignedSensor);
      const hygieneKeys = ["last_brushed", "last_showered"].filter(hasAssignedSensor);

      const known = new Set(["live_hr", "resting_hr", "bp_systolic", "bp_diastolic", "weight", "body_fat", "active_calories", "hrv", "sleep_hours", "sleep_fell_asleep", "sleep_woke_up", "sleep_latency_min", "sleep_awake_min", "sleep_out_of_bed_min", "steps", "oralb_state", "oralb_time", "oralb_sector", "oralb_mode", "last_brushed", "last_showered"]);
      const extraAssignedKeys = (orderedKeys || Object.keys(mergedMetrics)).filter(k => !known.has(k) && hasAssignedSensor(k));

      const renderGroup = (title, keys) => {
        if (!keys.length) return "";
        const rows = keys.map(k => {
          const m = mergedMetrics[k] || { label: k, state: "--", unit: "" };
          return `
            <div class="metric-row">
              <span class="metric-name">${m.label}</span>
              <span class="metric-num">${formatMetricDisplay(k, m)}</span>
            </div>
          `;
        }).join("");
        return `
          <div class="group-card">
            <div class="group-title">${title}</div>
            ${rows}
          </div>
        `;
      };

      const cardsHtml = [
        renderGroup("Heart", heartKeys),
        renderGroup("Metabolic", metabolicKeys),
        renderGroup("Recovery & Activity", activityKeys),
        renderGroup("Hygiene", hygieneKeys),
        renderGroup("Other Sensors", extraAssignedKeys),
      ].filter(Boolean).join("");

      grid.innerHTML = cardsHtml || `<div class="muted">No sensors assigned yet — map sensors in Settings to show them here.</div>`;
    }

    // ---------- Sleep Tab & Google-Health-Style Analysis ----------
    function computeDraftSleepHours() {
      const fa = document.getElementById("sl-fell-asleep").value;
      const wu = document.getElementById("sl-wake-up").value;
      const awk = Number(document.getElementById("sl-awake").value || 0);
      if (!fa || !wu) return null;
      const [fh, fm] = fa.split(":").map(Number);
      const [wh, wm] = wu.split(":").map(Number);
      if (Number.isNaN(fh) || Number.isNaN(wh)) return null;
      let span = (wh * 60 + wm) - (fh * 60 + fm);
      if (span <= 0) span += 1440;
      const netMins = Math.max(0, span - awk);
      return Math.round((netMins / 60) * 100) / 100;
    }

    function recalcSleepFormPreview() {
      const autoHrs = computeDraftSleepHours();
      const hint = document.getElementById("sl-calc-hint");
      if (autoHrs !== null) {
        document.getElementById("sl-duration").value = autoHrs;
        hint.textContent = `Calculated net sleep duration: ${autoHrs}h (awake time subtracted). Score will auto-calculate if left blank.`;
      } else {
        hint.textContent = "Enter Fell Asleep & Wake Up times to auto-calculate net sleep duration and sleep score.";
      }
    }

    function renderSleepTab() {
      const latest = sleepSummary.latest;
      const analysis = sleepSummary.latest_analysis;
      const avg7 = sleepSummary.avg_7d || {};
      const bedT = sleepSummary.bedtime_target || activeUser.bedtime_target || "22:30";
      const wakeT = sleepSummary.wake_target || activeUser.wake_target || "06:30";

      const lastDur = latest ? `${latest.duration_hours} h` : (analysis ? `${analysis.duration_hours} h` : "--");
      const lastWindow = latest && (latest.fell_asleep_time || latest.wake_up_time)
        ? `${latest.fell_asleep_time || "?"} → ${latest.wake_up_time || "?"}`
        : (latest ? latest.sleep_date : "No entry yet");
      const lastScore = analysis ? `${analysis.computed_score}` : "--";
      const effText = analysis ? `Efficiency ${analysis.efficiency_pct}%` : "No stages logged";
      const avg7Text = avg7.duration_hours !== null && avg7.duration_hours !== undefined
        ? `${avg7.duration_hours} h`
        : "--";

      document.getElementById("sleep-kpi-strip").innerHTML = `
        <div class="stat-box">
          <div class="stat-label">Last Night Sleep</div>
          <div class="stat-val">${lastDur}</div>
          <div class="stat-sub">${lastWindow}</div>
        </div>
        <div class="stat-box">
          <div class="stat-label">Sleep Score</div>
          <div class="stat-val">${lastScore} / 100</div>
          <div class="stat-sub">${effText}</div>
        </div>
        <div class="stat-box">
          <div class="stat-label">7-Day Average</div>
          <div class="stat-val">${avg7Text}</div>
          <div class="stat-sub">${avg7.sleep_score ? "Avg score: " + avg7.sleep_score : "Target: " + bedT + "–" + wakeT}</div>
        </div>
        <div class="stat-box">
          <div class="stat-label">Target Window</div>
          <div class="stat-val">${bedT} – ${wakeT}</div>
          <div class="stat-sub">Edit in Profile</div>
        </div>
      `;

      // Render Sleep Score Ring & Breakdown
      const ringCircle = document.getElementById("sleep-score-ring");
      const ringVal = document.getElementById("sleep-score-ring-val");
      const ratingBadge = document.getElementById("sleep-rating-badge");
      const breakdownEl = document.getElementById("sleep-score-breakdown");
      const stageBarEl = document.getElementById("sleep-stage-bar");
      const stageLegendEl = document.getElementById("sleep-stage-legend");
      const effLabelEl = document.getElementById("sleep-efficiency-label");
      const insightsEl = document.getElementById("sleep-insights-list");

      if (analysis && analysis.duration_hours > 0) {
        const sc = Math.max(0, Math.min(100, Number(analysis.computed_score || 0)));
        const circ = 263.9;
        ringCircle.style.strokeDashoffset = (circ * (1 - sc / 100)).toFixed(1);
        ringVal.textContent = sc;
        ratingBadge.textContent = analysis.rating || "Good";
        ratingBadge.className = `badge ${sc >= 75 ? "ok" : (sc >= 55 ? "" : "warn")}`;

        const bd = analysis.breakdown || {};
        breakdownEl.innerHTML = `
          <div class="metric-row"><span class="metric-name">Duration (max 40)</span><strong>${bd.duration_pts ?? 0} / 40</strong></div>
          <div class="metric-row"><span class="metric-name">Continuity &amp; Latency (max 25)</span><strong>${bd.continuity_pts ?? 0} / 25</strong></div>
          <div class="metric-row"><span class="metric-name">Restorative Stages (max 20)</span><strong>${bd.stages_pts ?? 0} / 20</strong></div>
          <div class="metric-row"><span class="metric-name">Schedule Consistency (max 15)</span><strong>${bd.consistency_pts ?? 0} / 15</strong></div>
        `;

        effLabelEl.textContent = `Efficiency: ${analysis.efficiency_pct}%`;
        const deepH = Number(analysis.deep_hours || 0);
        const remH = Number(analysis.rem_hours || 0);
        const lightH = Number(analysis.light_hours || 0);
        const awakeH = Math.round(((latest ? Number(latest.time_awake_min || 0) : Number(sleepSummary.sensor_preview?.time_awake_min || 0)) / 60) * 100) / 100;
        const totalSpan = Math.max(0.1, deepH + remH + lightH + awakeH);

        const segs = [
          { label: "Deep", hrs: deepH, color: "#ea580c" },
          { label: "REM", hrs: remH, color: "#f97316" },
          { label: "Light", hrs: lightH, color: "#fdba74" },
          { label: "Awake", hrs: awakeH, color: "#64748b" },
        ];
        stageBarEl.innerHTML = segs.filter(s => s.hrs > 0).map(s =>
          `<div style="width: ${(s.hrs / totalSpan) * 100}%; background: ${s.color};" title="${s.label}: ${s.hrs}h"></div>`
        ).join("");
        stageLegendEl.innerHTML = segs.map(s =>
          `<span><i class="dot" style="background: ${s.color};"></i>${s.label} (${s.hrs}h)</span>`
        ).join("");

        const ins = analysis.insights || [];
        insightsEl.innerHTML = ins.length
          ? ins.map(txt => `<div class="muted" style="margin-bottom: 4px;">• ${txt}</div>`).join("")
          : `<div class="muted">Log sleep times and stages to unlock personalized insights.</div>`;
      } else {
        ringCircle.style.strokeDashoffset = "263.9";
        ringVal.textContent = "--";
        ratingBadge.textContent = "No Data";
        breakdownEl.innerHTML = `<div class="muted">Log a night of sleep or link your sleep sensors in Settings to generate a Sleep Score.</div>`;
        effLabelEl.textContent = "Efficiency: --";
        stageBarEl.innerHTML = "";
        stageLegendEl.innerHTML = "";
        insightsEl.innerHTML = "";
      }

      // Render Live Sleep Sensors Card
      const live = sleepSummary.ha_live || {};
      const sensorRows = [
        { key: "sleep_fell_asleep", label: "Fell Asleep Time", unit: "" },
        { key: "sleep_woke_up", label: "Woke Up Time", unit: "" },
        { key: "sleep_latency_min", label: "Time to Fall Asleep", unit: "min" },
        { key: "sleep_awake_min", label: "Time Awake in Night", unit: "min" },
        { key: "sleep_out_of_bed_min", label: "Time to Get Out of Bed", unit: "min" },
        { key: "sleep_hours", label: "Total Sleep Duration (sensor in min → shown in h)", unit: "min" },
      ];
      document.getElementById("sleep-live-sensors-grid").innerHTML = sensorRows.map(r => {
        const item = live[r.key] || {};
        let valStr = item.entity_id ? "Unavailable" : "Not mapped";
        if (item.state && item.state !== "unknown" && item.state !== "unavailable") {
          if (r.key === "sleep_hours" && item.numeric !== null && item.numeric !== undefined) {
            const hrs = Math.round((Number(item.numeric) / 60) * 100) / 100;
            valStr = `${hrs} h (${item.state} min)`;
          } else {
            valStr = `${item.state}${r.unit && !String(item.state).includes(r.unit) ? " " + r.unit : ""}`;
          }
        }
        return `
          <div class="metric-row">
            <span class="metric-name">${r.label}</span>
            <span class="metric-num" style="font-size: 0.94rem;">${valStr}</span>
          </div>
        `;
      }).join("");

      drawLineSeries(document.getElementById("sleep-chart"), [
        { points: sleepSummary.trend || [], color: "#f97316" },
      ]);

      const listEl = document.getElementById("sleep-history-list");
      const logs = sleepSummary.logs || [];
      if (!logs.length) {
        listEl.innerHTML = `<div class="muted">No sleep sessions logged yet.</div>`;
        return;
      }
      listEl.innerHTML = logs.map(l => {
        const win = (l.fell_asleep_time || l.wake_up_time)
          ? ` (${l.fell_asleep_time || "?"} → ${l.wake_up_time || "?"})`
          : "";
        return `
          <div class="list-row">
            <div>
              <strong>${l.sleep_date}${win}</strong> • <span class="badge">${l.duration_hours} h</span>
              ${l.sleep_score !== null && l.sleep_score !== undefined ? `<span class="badge ok">Score ${l.sleep_score}</span>` : ""}
              ${l.efficiency_pct ? `<span class="badge">Eff ${l.efficiency_pct}%</span>` : ""}
              <br/>
              <span class="muted">Onset: ${l.time_to_fall_asleep_min || 0}m | Awake: ${l.time_awake_min || 0}m | Out of bed: ${l.time_to_get_out_of_bed_min || 0}m • Deep: ${l.deep_hours || 0}h | REM: ${l.rem_hours || 0}h</span>
              ${l.notes ? `<div class="muted">${l.notes}</div>` : ""}
            </div>
            <button type="button" class="danger" onclick="deleteSleep(${l.id})">Delete</button>
          </div>
        `;
      }).join("");
    }

    function fillFormFromSleepSensors() {
      const prev = sleepSummary.sensor_preview || {};
      const msg = document.getElementById("sleep-sensor-msg");
      if (prev.fell_asleep_time) document.getElementById("sl-fell-asleep").value = prev.fell_asleep_time;
      if (prev.wake_up_time) document.getElementById("sl-wake-up").value = prev.wake_up_time;
      if (prev.time_to_fall_asleep_min) document.getElementById("sl-latency").value = prev.time_to_fall_asleep_min;
      if (prev.time_awake_min) document.getElementById("sl-awake").value = prev.time_awake_min;
      if (prev.time_to_get_out_of_bed_min) document.getElementById("sl-out-of-bed").value = prev.time_to_get_out_of_bed_min;
      if (prev.duration_hours > 0) document.getElementById("sl-duration").value = prev.duration_hours;
      recalcSleepFormPreview();
      msg.textContent = "Populated form from current sleep sensors.";
    }

    async function logSleepFromSensors() {
      const msg = document.getElementById("sleep-sensor-msg");
      const sleepDate = document.getElementById("sl-date").value || new Date().toISOString().slice(0, 10);
      const res = await fetch(`./api/sleep/sync-sensors?sleep_date=${encodeURIComponent(sleepDate)}`, {
        method: "POST",
      });
      const data = await res.json();
      if (res.ok) {
        msg.textContent = `Logged ${data.duration_hours}h sleep (Score ${data.sleep_score}) from sensors!`;
        await loadSleep();
      } else {
        msg.textContent = data.detail || "Could not log from sensors.";
      }
    }

    async function loadSleep() {
      const res = await fetch("./api/sleep");
      sleepSummary = await res.json();
      renderSleepTab();
    }

    document.getElementById("sleep-form").addEventListener("submit", async (ev) => {
      ev.preventDefault();
      const scoreRaw = document.getElementById("sl-score").value;
      const durRaw = document.getElementById("sl-duration").value;
      const body = {
        sleep_date: document.getElementById("sl-date").value,
        fell_asleep_time: document.getElementById("sl-fell-asleep").value,
        wake_up_time: document.getElementById("sl-wake-up").value,
        time_to_fall_asleep_min: Number(document.getElementById("sl-latency").value || 0),
        time_awake_min: Number(document.getElementById("sl-awake").value || 0),
        time_to_get_out_of_bed_min: Number(document.getElementById("sl-out-of-bed").value || 0),
        duration_hours: durRaw !== "" ? Number(durRaw) : null,
        sleep_score: scoreRaw !== "" ? Number(scoreRaw) : null,
        deep_hours: Number(document.getElementById("sl-deep").value || 0),
        rem_hours: Number(document.getElementById("sl-rem").value || 0),
        notes: document.getElementById("sl-notes").value.trim(),
      };
      const res = await fetch("./api/sleep", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify(body),
      });
      if (res.ok) {
        document.getElementById("sl-fell-asleep").value = "";
        document.getElementById("sl-wake-up").value = "";
        document.getElementById("sl-duration").value = "";
        document.getElementById("sl-score").value = "";
        document.getElementById("sl-deep").value = "0";
        document.getElementById("sl-rem").value = "0";
        document.getElementById("sl-notes").value = "";
        await loadSleep();
      }
    });

    async function deleteSleep(id) {
      await fetch(`./api/sleep/${id}`, { method: "DELETE" });
      await loadSleep();
    }

    // ---------- Oral-B Sectioned Tooth Timer & Logs ----------
    function formatMmSs(totalSecs) {
      const s = Math.max(0, Math.floor(totalSecs));
      const m = Math.floor(s / 60);
      const rem = s % 60;
      return `${String(m).padStart(2, "0")}:${String(rem).padStart(2, "0")}`;
    }

    function renderBrushTimerUi() {
      const totalGoal = brushPerSec * 4;
      const totalLeft = Math.max(0, totalGoal - brushElapsedTotal);
      document.getElementById("brush-total-clock").textContent = formatMmSs(totalLeft);
      document.getElementById("brush-section-clock").textContent = formatMmSs(brushQuadRemaining);
      document.getElementById("brush-active-section-label").textContent = BRUSH_QUADS[brushActiveQuad].name;
      document.getElementById("brush-start-btn").textContent = brushRunning ? "Pause" : "Start";

      BRUSH_QUADS.forEach((q, idx) => {
        const pathEl = document.getElementById(q.svgId);
        const pillEl = document.getElementById(`pill-${idx}`);
        const secEl = document.getElementById(`qsec-${idx}`);
        if (pathEl) {
          pathEl.classList.remove("active", "done");
          if (idx === brushActiveQuad) pathEl.classList.add("active");
          else if (idx < brushActiveQuad) pathEl.classList.add("done");
        }
        if (pillEl) {
          pillEl.classList.toggle("active", idx === brushActiveQuad);
        }
        if (secEl) {
          secEl.textContent = idx === brushActiveQuad ? `${brushQuadRemaining}s` : (idx < brushActiveQuad ? "Done" : `${brushPerSec}s`);
        }
      });
    }

    function selectBrushQuadrant(idx) {
      brushActiveQuad = idx;
      brushQuadRemaining = brushPerSec;
      renderBrushTimerUi();
    }

    function resetBrushTimer() {
      if (brushInterval) {
        clearInterval(brushInterval);
        brushInterval = null;
      }
      brushRunning = false;
      brushPerSec = Math.max(5, Number(document.getElementById("brush-per-sec").value || 30));
      brushActiveQuad = 0;
      brushQuadRemaining = brushPerSec;
      brushElapsedTotal = 0;
      renderBrushTimerUi();
    }

    function toggleBrushTimer() {
      if (brushRunning) {
        if (brushInterval) {
          clearInterval(brushInterval);
          brushInterval = null;
        }
        brushRunning = false;
        renderBrushTimerUi();
        return;
      }

      brushPerSec = Math.max(5, Number(document.getElementById("brush-per-sec").value || 30));
      brushRunning = true;
      renderBrushTimerUi();

      brushInterval = setInterval(() => {
        brushElapsedTotal += 1;
        brushQuadRemaining -= 1;

        if (brushQuadRemaining <= 0) {
          if (brushActiveQuad < 3) {
            brushActiveQuad += 1;
            brushQuadRemaining = brushPerSec;
          } else {
            clearInterval(brushInterval);
            brushInterval = null;
            brushRunning = false;
            brushQuadRemaining = 0;
            renderBrushTimerUi();
            logCurrentBrushSession(true);
            return;
          }
        }
        renderBrushTimerUi();
      }, 1000);
    }

    async function logCurrentBrushSession(autoCompleted = false) {
      const dur = Math.max(1, brushElapsedTotal || (brushPerSec * 4));
      const sectorsDone = autoCompleted ? 4 : Math.min(4, brushActiveQuad + (brushQuadRemaining === 0 ? 1 : 0));
      const mode = document.getElementById("brush-mode").value || "Daily Clean";

      const res = await fetch("./api/oralb", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({
          duration_sec: dur,
          mode,
          sectors_completed: sectorsDone,
          notes: autoCompleted ? "Completed full timer" : "Logged session",
        }),
      });
      const msg = document.getElementById("brush-log-msg");
      if (res.ok) {
        msg.textContent = `Logged ${dur}s (${mode}) session!`;
        await loadOralb();
      }
    }

    function renderOralbUi() {
      const live = oralbSummary.ha_live || {};
      const stVal = String(live.oralb_state?.state || "").toLowerCase();
      const tVal = live.oralb_time?.state;
      const sVal = live.oralb_sector?.state;
      const mVal = live.oralb_mode?.state;

      const statusEl = document.getElementById("oralb-ha-status");
      const lastBrushedLabel = oralbSummary.last_brushed
        ? new Date(oralbSummary.last_brushed).toLocaleString([], { month: "short", day: "numeric", hour: "2-digit", minute: "2-digit" })
        : "None yet";

      if (stVal || tVal || sVal || mVal) {
        statusEl.textContent = `Brush: ${live.oralb_state?.state || "--"} | Time: ${tVal || "--"}s | Sector: ${sVal || "--"} | Mode: ${mVal || "--"} • Last Brushed: ${lastBrushedLabel}`;
      } else {
        statusEl.textContent = `Last Brushed: ${lastBrushedLabel} • Map toothbrush sensors in Settings for live sync.`;
      }

      if (mVal && document.getElementById("brush-mode")) {
        const modeSel = document.getElementById("brush-mode");
        const matchOpt = Array.from(modeSel.options).find(o => o.value.toLowerCase() === String(mVal).toLowerCase());
        if (matchOpt) modeSel.value = matchOpt.value;
      }

      const isActiveBrushing = ["brushing", "on", "active", "running", "cleaning"].includes(stVal);
      if (isActiveBrushing && !brushRunning) {
        brushPerSec = Math.max(5, Number(document.getElementById("brush-per-sec").value || 30));
        brushRunning = true;
        if (!brushInterval) {
          brushInterval = setInterval(() => {
            brushElapsedTotal += 1;
            brushQuadRemaining -= 1;
            if (brushQuadRemaining <= 0) {
              if (brushActiveQuad < 3) {
                brushActiveQuad += 1;
                brushQuadRemaining = brushPerSec;
              } else {
                clearInterval(brushInterval);
                brushInterval = null;
                brushRunning = false;
                brushQuadRemaining = 0;
                renderBrushTimerUi();
                logCurrentBrushSession(true);
                return;
              }
            }
            renderBrushTimerUi();
          }, 1000);
        }
      }

      if (sVal !== null && sVal !== undefined && String(sVal).trim() !== "") {
        const sNum = parseInt(String(sVal).replace(/[^0-9]/g, ""), 10);
        if (!Number.isNaN(sNum) && sNum >= 1 && sNum <= 4) {
          brushActiveQuad = sNum - 1;
        }
      }
      if (tVal !== null && tVal !== undefined && String(tVal).trim() !== "") {
        const tNum = parseInt(String(tVal).replace(/[^0-9]/g, ""), 10);
        if (!Number.isNaN(tNum) && tNum >= 0) {
          brushElapsedTotal = tNum;
          brushQuadRemaining = Math.max(0, brushPerSec - (tNum % brushPerSec));
        }
      }
      renderBrushTimerUi();

      const listEl = document.getElementById("oralb-history-list");
      const logs = oralbSummary.logs || [];
      if (!logs.length) {
        listEl.innerHTML = `<div class="muted">No brushing sessions logged yet.</div>`;
        return;
      }
      listEl.innerHTML = logs.map(b => `
        <div class="list-row">
          <div>
            <strong>${b.mode}</strong> • <span class="badge">${b.duration_sec}s</span>
            <span class="badge ok">${b.sectors_completed}/4 sections</span><br/>
            <span class="muted">${String(b.brushed_at || "").slice(0, 16).replace("T", " ")}</span>
          </div>
          <button type="button" class="danger" onclick="deleteOralb(${b.id})">Delete</button>
        </div>
      `).join("");
    }

    async function loadOralb() {
      const res = await fetch("./api/oralb");
      oralbSummary = await res.json();
      renderOralbUi();
    }

    async function deleteOralb(id) {
      await fetch(`./api/oralb/${id}`, { method: "DELETE" });
      await loadOralb();
    }

    // ---------- Blueprint Anatomical Male & Female Muscle SVG Renderer ----------
    function normalizeMuscle(name) {
      const s = String(name || "").trim().toLowerCase();
      if (s.includes("upper chest") || s.includes("incline")) return "upper_chest";
      if (s.includes("chest") || s.includes("pec")) return "chest";
      if (s.includes("front delt") || s.includes("anterior delt")) return "front_delts";
      if (s.includes("side delt") || s.includes("lateral delt") || s.includes("shoulder")) return "side_delts";
      if (s.includes("rear delt") || s.includes("posterior delt")) return "rear_delts";
      if (s.includes("trap")) return "traps";
      if (s.includes("lat")) return "lats";
      if (s.includes("lower back") || s.includes("erector")) return "lower_back";
      if (s.includes("upper back") || s.includes("rhomboid") || s.includes("back")) return "upper_back";
      if (s.includes("bicep")) return "biceps";
      if (s.includes("tricep")) return "triceps";
      if (s.includes("forearm") || s.includes("grip")) return "forearms";
      if (s.includes("oblique")) return "obliques";
      if (s.includes("ab") || s.includes("core")) return "abs";
      if (s.includes("hip flexor")) return "hip_flexors";
      if (s.includes("adductor") || s.includes("inner thigh")) return "adductors";
      if (s.includes("quad")) return "quads";
      if (s.includes("hamstring") || s.includes("posterior")) return "hamstrings";
      if (s.includes("glute")) return "glutes";
      if (s.includes("calv") || s.includes("calf")) return "calves";
      return "";
    }

    function formatMuscleLabel(code) {
      return code.split("_").map(w => w.charAt(0).toUpperCase() + w.slice(1)).join(" ");
    }

    function buildBlueprintGrid(w, h) {
      const lines = [];
      for (let x = 20; x < w; x += 24) {
        lines.push(`<line x1="${x}" y1="0" x2="${x}" y2="${h}" class="bp-grid-line" />`);
      }
      for (let y = 20; y < h; y += 24) {
        lines.push(`<line x1="0" y1="${y}" x2="${w}" y2="${y}" class="bp-grid-line" />`);
      }
      lines.push(`<path d="M66 34h8 M70 30v8" class="bp-cross" />`);
      lines.push(`<path d="M206 34h8 M210 30v8" class="bp-cross" />`);
      lines.push(`<line x1="140" y1="18" x2="140" y2="274" class="bp-grid-line" />`);
      return lines.join("");
    }

    function buildSingleFigure(cx, gender, labelSide, cls) {
      const isFemale = String(gender || "").toLowerCase() === "female";
      const sOff = isFemale ? 17.5 : 22.5;
      const wOff = isFemale ? 12.0 : 16.5;
      const hOff = isFemale ? 21.0 : 17.5;

      if (labelSide === "FRONT") {
        return `
          <text x="${cx}" y="278" text-anchor="middle" fill="var(--muted)" font-size="8.5" font-weight="600" letter-spacing="0.08em">FRONT</text>
          <line x1="${cx - hOff}" y1="268" x2="${cx + hOff}" y2="268" class="bp-dim" />
          <path d="M${cx} 21 C${cx - 8} 21, ${cx - 11} 27, ${cx - 10} 36 C${cx - 9} 43, ${cx - 4} 47, ${cx} 47 C${cx + 4} 47, ${cx + 9} 43, ${cx + 10} 36 C${cx + 11} 27, ${cx + 8} 21, ${cx} 21 Z" class="body-frame" />
          <path d="M${cx - 5.5} 46 L${cx + 5.5} 46 L${cx + 8} 56 L${cx - 8} 56 Z" class="body-frame" />
          <path d="M${cx - 8} 56 C${cx - sOff} 57, ${cx - sOff - 6} 62, ${cx - sOff - 8} 75 L${cx - sOff - 14} 135 L${cx - sOff - 17} 145 L${cx - sOff - 11} 147 L${cx - sOff - 8} 136 L${cx - sOff - 2} 84 L${cx - wOff} 132 L${cx - hOff} 148 L${cx - hOff + 3} 202 L${cx - hOff + 2} 260 L${cx - hOff + 8} 260 L${cx - hOff + 10} 204 L${cx - 2} 154 L${cx + 2} 154 L${cx + hOff - 10} 204 L${cx + hOff - 8} 260 L${cx + hOff - 2} 260 L${cx + hOff - 3} 202 L${cx + hOff} 148 L${cx + wOff} 132 L${cx + sOff + 2} 84 L${cx + sOff + 8} 136 L${cx + sOff + 11} 147 L${cx + sOff + 17} 145 L${cx + sOff + 14} 135 L${cx + sOff + 8} 75 C${cx + sOff + 6} 62, ${cx + sOff} 57, ${cx + 8} 56 Z" class="body-frame" />

          <path d="M${cx - 6} 50 L${cx + 6} 50 L${cx + 18} 58 L${cx + 9} 60 L${cx} 54 L${cx - 9} 60 L${cx - 18} 58 Z" class="${cls("traps")}" />
          <path d="M${cx - sOff + 3} 57 C${cx - sOff - 4} 58, ${cx - sOff - 7} 65, ${cx - sOff - 4} 73 L${cx - sOff + 2} 72 C${cx - sOff + 3} 66, ${cx - sOff + 4} 61, ${cx - sOff + 3} 57 Z" class="${cls("side_delts")}" />
          <path d="M${cx + sOff - 3} 57 C${cx + sOff + 4} 58, ${cx + sOff + 7} 65, ${cx + sOff + 4} 73 L${cx + sOff - 2} 72 C${cx + sOff - 3} 66, ${cx + sOff - 4} 61, ${cx + sOff - 3} 57 Z" class="${cls("side_delts")}" />
          <path d="M${cx - sOff + 3} 57 C${cx - sOff + 8} 59, ${cx - sOff + 9} 66, ${cx - sOff + 4} 73 L${cx - sOff + 1} 70 Z" class="${cls("front_delts")}" />
          <path d="M${cx + sOff - 3} 57 C${cx + sOff - 8} 59, ${cx + sOff - 9} 66, ${cx + sOff - 4} 73 L${cx + sOff - 1} 70 Z" class="${cls("front_delts")}" />

          <path d="M${cx - 9} 59 L${cx - 1} 62 L${cx - 1} 68 L${cx - 16} 66 Z" class="${cls("upper_chest")}" />
          <path d="M${cx + 9} 59 L${cx + 1} 62 L${cx + 1} 68 L${cx + 16} 66 Z" class="${cls("upper_chest")}" />
          <path d="M${cx - 16} 66 C${cx - 10} 67, ${cx - 5} 68, ${cx - 1} 68 L${cx - 1} 82 C${cx - 8} 83, ${cx - 15} 80, ${cx - 17} 74 Z" class="${cls("chest")}" />
          <path d="M${cx + 16} 66 C${cx + 10} 67, ${cx + 5} 68, ${cx + 1} 68 L${cx + 1} 82 C${cx + 8} 83, ${cx + 15} 80, ${cx + 17} 74 Z" class="${cls("chest")}" />

          <rect x="${cx - 7.5}" y="84" width="6.5" height="12" rx="2" class="${cls("abs")}" />
          <rect x="${cx + 1}" y="84" width="6.5" height="12" rx="2" class="${cls("abs")}" />
          <rect x="${cx - 8}" y="98" width="7" height="13" rx="2" class="${cls("abs")}" />
          <rect x="${cx + 1}" y="98" width="7" height="13" rx="2" class="${cls("abs")}" />
          <path d="M${cx - 8} 113 L${cx - 1} 113 L${cx - 1} 130 L${cx - 6.5} 130 Z" class="${cls("abs")}" />
          <path d="M${cx + 1} 113 L${cx + 8} 113 L${cx + 6.5} 130 L${cx + 1} 130 Z" class="${cls("abs")}" />

          <path d="M${cx - 16} 81 L${cx - 9} 85 L${cx - 9} 129 L${cx - wOff} 130 C${cx - wOff - 1} 112, ${cx - wOff - 1} 96, ${cx - 16} 81 Z" class="${cls("obliques")}" />
          <path d="M${cx + 16} 81 L${cx + 9} 85 L${cx + 9} 129 L${cx + wOff} 130 C${cx + wOff + 1} 112, ${cx + wOff + 1} 96, ${cx + 16} 81 Z" class="${cls("obliques")}" />

          <path d="M${cx - sOff - 4} 74 C${cx - sOff - 9} 82, ${cx - sOff - 10} 95, ${cx - sOff - 6} 105 L${cx - sOff - 1} 104 C${cx - sOff} 93, ${cx - sOff - 1} 82, ${cx - sOff - 4} 74 Z" class="${cls("biceps")}" />
          <path d="M${cx + sOff + 4} 74 C${cx + sOff + 9} 82, ${cx + sOff + 10} 95, ${cx + sOff + 6} 105 L${cx + sOff + 1} 104 C${cx + sOff} 93, ${cx + sOff + 1} 82, ${cx + sOff + 4} 74 Z" class="${cls("biceps")}" />
          <path d="M${cx - sOff - 7} 106 L${cx - sOff - 1} 105 L${cx - sOff - 9} 136 L${cx - sOff - 14} 135 Z" class="${cls("forearms")}" />
          <path d="M${cx + sOff + 7} 106 L${cx + sOff + 1} 105 L${cx + sOff + 9} 136 L${cx + sOff + 14} 135 Z" class="${cls("forearms")}" />

          <path d="M${cx - hOff + 1} 134 L${cx - 8} 145 L${cx - hOff + 2} 152 Z" class="${cls("hip_flexors")}" />
          <path d="M${cx + hOff - 1} 134 L${cx + 8} 145 L${cx + hOff - 2} 152 Z" class="${cls("hip_flexors")}" />
          <path d="M${cx - hOff + 1} 151 C${cx - hOff - 2} 168, ${cx - hOff - 1} 184, ${cx - hOff + 3} 197 L${cx - 7} 197 L${cx - 6} 154 Z" class="${cls("quads")}" />
          <path d="M${cx + hOff - 1} 151 C${cx + hOff + 2} 168, ${cx + hOff + 1} 184, ${cx + hOff - 3} 197 L${cx + 7} 197 L${cx + 6} 154 Z" class="${cls("quads")}" />
          <path d="M${cx - 6} 154 L${cx - 1.5} 158 L${cx - 3} 195 L${cx - 7} 195 Z" class="${cls("adductors")}" />
          <path d="M${cx + 6} 154 L${cx + 1.5} 158 L${cx + 3} 195 L${cx + 7} 195 Z" class="${cls("adductors")}" />
          <path d="M${cx - hOff + 4} 211 C${cx - hOff + 1} 228, ${cx - hOff + 2} 245, ${cx - hOff + 4} 260 L${cx - 7} 260 L${cx - 6} 211 Z" class="${cls("calves")}" />
          <path d="M${cx + hOff - 4} 211 C${cx + hOff - 1} 228, ${cx + hOff - 2} 245, ${cx + hOff - 4} 260 L${cx + 7} 260 L${cx + 6} 211 Z" class="${cls("calves")}" />
        `;
      }

      return `
        <text x="${cx}" y="278" text-anchor="middle" fill="var(--muted)" font-size="8.5" font-weight="600" letter-spacing="0.08em">BACK</text>
        <line x1="${cx - hOff}" y1="268" x2="${cx + hOff}" y2="268" class="bp-dim" />
        <path d="M${cx} 21 C${cx - 8} 21, ${cx - 11} 27, ${cx - 10} 36 C${cx - 9} 43, ${cx - 4} 47, ${cx} 47 C${cx + 4} 47, ${cx + 9} 43, ${cx + 10} 36 C${cx + 11} 27, ${cx + 8} 21, ${cx} 21 Z" class="body-frame" />
        <path d="M${cx - 5.5} 46 L${cx + 5.5} 46 L${cx + 8} 56 L${cx - 8} 56 Z" class="body-frame" />
        <path d="M${cx - 8} 56 C${cx - sOff} 57, ${cx - sOff - 6} 62, ${cx - sOff - 8} 75 L${cx - sOff - 14} 135 L${cx - sOff - 17} 145 L${cx - sOff - 11} 147 L${cx - sOff - 8} 136 L${cx - sOff - 2} 84 L${cx - wOff} 132 L${cx - hOff} 148 L${cx - hOff + 3} 202 L${cx - hOff + 2} 260 L${cx - hOff + 8} 260 L${cx - hOff + 10} 204 L${cx - 2} 154 L${cx + 2} 154 L${cx + hOff - 10} 204 L${cx + hOff - 8} 260 L${cx + hOff - 2} 260 L${cx + hOff - 3} 202 L${cx + hOff} 148 L${cx + wOff} 132 L${cx + sOff + 2} 84 L${cx + sOff + 8} 136 L${cx + sOff + 11} 147 L${cx + sOff + 17} 145 L${cx + sOff + 14} 135 L${cx + sOff + 8} 75 C${cx + sOff + 6} 62, ${cx + sOff} 57, ${cx + 8} 56 Z" class="body-frame" />

        <path d="M${cx - 6} 48 L${cx + 6} 48 L${cx + 16} 60 L${cx} 82 L${cx - 16} 60 Z" class="${cls("traps")}" />
        <path d="M${cx - sOff + 3} 57 C${cx - sOff - 4} 58, ${cx - sOff - 7} 65, ${cx - sOff - 3} 73 L${cx - sOff + 2} 72 Z" class="${cls("rear_delts")}" />
        <path d="M${cx + sOff - 3} 57 C${cx + sOff + 4} 58, ${cx + sOff + 7} 65, ${cx + sOff + 3} 73 L${cx + sOff - 2} 72 Z" class="${cls("rear_delts")}" />
        <path d="M${cx - 15} 61 L${cx - 1} 82 L${cx - 1} 93 L${cx - 14} 88 Z" class="${cls("upper_back")}" />
        <path d="M${cx + 15} 61 L${cx + 1} 82 L${cx + 1} 93 L${cx + 14} 88 Z" class="${cls("upper_back")}" />
        <path d="M${cx - sOff + 1} 74 L${cx - 13} 89 L${cx - 5} 114 L${cx - wOff} 118 C${cx - sOff - 1} 103, ${cx - sOff - 1} 88, ${cx - sOff + 1} 74 Z" class="${cls("lats")}" />
        <path d="M${cx + sOff - 1} 74 L${cx + 13} 89 L${cx + 5} 114 L${cx + wOff} 118 C${cx + sOff + 1} 103, ${cx + sOff + 1} 88, ${cx + sOff - 1} 74 Z" class="${cls("lats")}" />
        <path d="M${cx - 5} 94 L${cx + 5} 94 L${cx + 7} 123 L${cx - 7} 123 Z" class="${cls("lower_back")}" />
        <path d="M${cx - sOff - 4} 74 C${cx - sOff - 9} 82, ${cx - sOff - 10} 95, ${cx - sOff - 6} 105 L${cx - sOff - 1} 104 Z" class="${cls("triceps")}" />
        <path d="M${cx + sOff + 4} 74 C${cx + sOff + 9} 82, ${cx + sOff + 10} 95, ${cx + sOff + 6} 105 L${cx + sOff + 1} 104 Z" class="${cls("triceps")}" />
        <path d="M${cx - sOff - 7} 106 L${cx - sOff - 1} 105 L${cx - sOff - 9} 136 L${cx - sOff - 14} 135 Z" class="${cls("forearms")}" />
        <path d="M${cx + sOff + 7} 106 L${cx + sOff + 1} 105 L${cx + sOff + 9} 136 L${cx + sOff + 14} 135 Z" class="${cls("forearms")}" />
        <path d="M${cx - wOff} 123 L${cx - 1} 124 L${cx - 1} 152 C${cx - 9} 154, ${cx - hOff - 1} 148, ${cx - hOff} 137 Z" class="${cls("glutes")}" />
        <path d="M${cx + wOff} 123 L${cx + 1} 124 L${cx + 1} 152 C${cx + 9} 154, ${cx + hOff + 1} 148, ${cx + hOff} 137 Z" class="${cls("glutes")}" />
        <path d="M${cx - hOff + 1} 150 L${cx - 2} 153 L${cx - 3} 197 L${cx - hOff + 3} 197 Z" class="${cls("hamstrings")}" />
        <path d="M${cx + hOff - 1} 150 L${cx + 2} 153 L${cx + 3} 197 L${cx + hOff - 3} 197 Z" class="${cls("hamstrings")}" />
        <path d="M${cx - hOff + 4} 210 C${cx - hOff + 1} 228, ${cx - hOff + 2} 245, ${cx - hOff + 4} 260 L${cx - 3} 260 L${cx - 2} 210 Z" class="${cls("calves")}" />
        <path d="M${cx + hOff - 4} 210 C${cx + hOff - 1} 228, ${cx + hOff - 2} 245, ${cx + hOff - 4} 260 L${cx + 3} 260 L${cx + 2} 210 Z" class="${cls("calves")}" />
      `;
    }

    function buildAnatomicalSvg(gender, primarySet, workoutSet, secondarySet) {
      const cls = (m) => {
        if (primarySet.has(m)) return "muscle-primary";
        if (workoutSet.has(m)) return "muscle-workout";
        if (secondarySet.has(m)) return "muscle-secondary";
        return "muscle-base";
      };

      return `
      <svg class="body-svg" viewBox="0 0 280 286" xmlns="http://www.w3.org/2000/svg">
        ${buildBlueprintGrid(280, 286)}
        ${buildSingleFigure(70, gender, "FRONT", cls)}
        ${buildSingleFigure(210, gender, "BACK", cls)}
      </svg>`;
    }

    function renderDailySummaryStrip() {
      const strip = document.getElementById("daily-summary-strip");
      const totals = foodSummary.today_totals || {};
      const targets = foodSummary.targets || { calorie_target: 2400, protein_target: 160 };

      const calVal = Number(totals.calories || 0);
      const calTarget = Math.max(1, Number(targets.calorie_target || 2400));
      const calPct = Math.min(100, Math.round((calVal / calTarget) * 100));

      const proVal = Number(totals.protein_g || 0);
      const proTarget = Math.max(1, Number(targets.protein_target || 160));
      const proPct = Math.min(100, Math.round((proVal / proTarget) * 100));

      const daysSince = recoveryData.days_since_last_workout;
      const daysLabel = daysSince === null || daysSince === undefined ? "--" : `${daysSince}d`;

      strip.innerHTML = `
        <div class="stat-box">
          <div class="stat-label">Calories Today</div>
          <div class="stat-val" style="font-size: 1.12rem;">${calVal} / ${calTarget} kcal</div>
          <div class="prog-track"><div class="prog-fill" style="width: ${calPct}%;"></div></div>
        </div>
        <div class="stat-box">
          <div class="stat-label">Protein Today</div>
          <div class="stat-val" style="font-size: 1.12rem;">${proVal} / ${proTarget} g</div>
          <div class="prog-track"><div class="prog-fill" style="width: ${proPct}%;"></div></div>
        </div>
        <div class="stat-box">
          <div class="stat-label">Fresh Muscle Groups</div>
          <div class="stat-val" style="font-size: 1.12rem;">${recoveryData.fresh_muscle_count ?? 20} / 20</div>
          <div class="stat-sub">7d workouts: ${recoveryData.workouts_7d ?? 0}</div>
        </div>
        <div class="stat-box">
          <div class="stat-label">Since Last Workout</div>
          <div class="stat-val" style="font-size: 1.12rem;">${daysLabel}</div>
          <div class="stat-sub">${recoveryData.last_workout_title || "No workouts yet"}</div>
        </div>
      `;
    }

    function renderDashboardRecoveryMap() {
      const fatigued = new Set((recoveryData.fatigued_muscles || []).map(normalizeMuscle).filter(Boolean));
      const recovering = new Set((recoveryData.recovering_muscles || []).map(normalizeMuscle).filter(Boolean));
      const gender = activeUser.gender || "male";

      document.getElementById("dash-gender-label").textContent = gender === "female" ? "Female" : "Male";
      document.getElementById("dash-body-svg-wrap").innerHTML = buildAnatomicalSvg(gender, fatigued, new Set(), recovering);

      const metaEl = document.getElementById("recovery-meta");
      if (recoveryData.days_since_last_workout !== null && recoveryData.days_since_last_workout !== undefined) {
        const dText = recoveryData.days_since_last_workout === 0
          ? "Today"
          : `${recoveryData.days_since_last_workout} day(s) ago`;
        metaEl.textContent = `Last workout: ${recoveryData.last_workout_title || "Session"} (${dText})`;
      } else {
        metaEl.textContent = "All muscle groups fresh — log a workout to track recovery.";
      }

      const sumEl = document.getElementById("dash-recovery-summary");
      const allTrained = Array.from(new Set([...fatigued, ...recovering]));
      sumEl.textContent = allTrained.length
        ? "Recently worked: " + allTrained.map(formatMuscleLabel).join(", ")
        : "No muscles under fatigue in the past 7 days.";
      renderDailySummaryStrip();
    }

    async function loadRecovery() {
      const res = await fetch("./api/recovery");
      recoveryData = await res.json();
      renderDashboardRecoveryMap();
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
        ? "Targeted: " + allMuscles.map(formatMuscleLabel).join(", ")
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
      document.getElementById("live-gender-label").textContent = gender === "female" ? "Female" : "Male";
      document.getElementById("live-body-svg-wrap").innerHTML = buildAnatomicalSvg(gender, primary, workout, secondary);

      const allMuscles = Array.from(new Set([...primary, ...workout, ...secondary]));
      document.getElementById("live-muscle-summary").textContent = allMuscles.length
        ? "Active Session Muscles: " + allMuscles.map(formatMuscleLabel).join(", ")
        : "Load a plan or add exercises to highlight trained muscles.";
    }

    // ---------- Workout Calendar ----------
    function shiftCalendarMonth(delta) {
      calMonth += delta;
      if (calMonth < 0) { calMonth = 11; calYear -= 1; }
      if (calMonth > 11) { calMonth = 0; calYear += 1; }
      renderCalendar();
    }

    function selectCalendarDate(dateStr) {
      selectedCalDate = dateStr;
      document.getElementById("sched-date").value = dateStr;
      renderCalendar();
    }

    function renderCalendar() {
      const monthNames = ["January","February","March","April","May","June","July","August","September","October","November","December"];
      document.getElementById("cal-month-title").textContent = `${monthNames[calMonth]} ${calYear}`;

      const firstDay = new Date(calYear, calMonth, 1).getDay();
      const daysInMonth = new Date(calYear, calMonth + 1, 0).getDate();
      const todayStr = new Date().toISOString().slice(0, 10);

      const byDate = {};
      calendarEvents.forEach(ev => {
        if (!ev.scheduled_date) return;
        byDate[ev.scheduled_date] = (byDate[ev.scheduled_date] || 0) + 1;
      });

      const dows = ["Sun", "Mon", "Tue", "Wed", "Thu", "Fri", "Sat"];
      let html = dows.map(d => `<div class="cal-dow">${d}</div>`).join("");

      for (let i = 0; i < firstDay; i++) {
        html += `<div class="cal-day" style="opacity: 0.25; cursor: default;"></div>`;
      }
      for (let day = 1; day <= daysInMonth; day++) {
        const mStr = String(calMonth + 1).padStart(2, "0");
        const dStr = String(day).padStart(2, "0");
        const isoDate = `${calYear}-${mStr}-${dStr}`;
        const count = byDate[isoDate] || 0;
        const isToday = isoDate === todayStr ? "today" : "";
        const isSel = isoDate === selectedCalDate ? "selected" : "";
        html += `
          <div class="cal-day ${isToday} ${isSel}" onclick="selectCalendarDate('${isoDate}')">
            <span>${day}</span>
            ${count ? `<span class="cal-dot" title="${count} workout(s)"></span>` : `<span></span>`}
          </div>
        `;
      }
      document.getElementById("cal-grid").innerHTML = html;

      const dayEvs = calendarEvents.filter(e => e.scheduled_date === selectedCalDate);
      const dayBox = document.getElementById("sched-day-events");
      if (!dayEvs.length) {
        dayBox.innerHTML = `<div class="muted">No workouts on ${selectedCalDate}.</div>`;
      } else {
        dayBox.innerHTML = `<div class="muted" style="font-weight: 600; margin-bottom: 4px;">${selectedCalDate}:</div>` + dayEvs.map(e => `
          <div class="list-row">
            <div>
              <strong>${e.title}</strong> <span class="badge ${e.status === "completed" ? "ok" : ""}">${e.status}</span>
            </div>
            <div style="display: flex; gap: 4px;">
              ${e.template_id ? `<button type="button" class="small" onclick="startLiveFromTemplate(${e.template_id})">Start</button>` : ""}
              ${e.source === "scheduled" ? `<button type="button" class="danger" onclick="deleteScheduledWorkout(${e.id})">Remove</button>` : ""}
            </div>
          </div>
        `).join("");
      }
    }

    async function loadCalendar() {
      const res = await fetch("./api/calendar");
      const data = await res.json();
      calendarEvents = data.events || [];
      renderCalendar();
    }

    function populateScheduleTemplateSelect() {
      const sel = document.getElementById("sched-template-select");
      sel.innerHTML = `<option value="">Custom Title...</option>` + savedTemplates.map(t =>
        `<option value="${t.id}" data-title="${t.name.replace(/"/g, "&quot;")}">${t.name}</option>`
      ).join("");
    }

    function onSchedTemplateChange() {
      const sel = document.getElementById("sched-template-select");
      const opt = sel.options[sel.selectedIndex];
      if (opt && opt.dataset.title) {
        document.getElementById("sched-title").value = opt.dataset.title;
      }
    }

    document.getElementById("schedule-workout-form").addEventListener("submit", async (ev) => {
      ev.preventDefault();
      const tplIdRaw = document.getElementById("sched-template-select").value;
      const body = {
        scheduled_date: document.getElementById("sched-date").value,
        title: document.getElementById("sched-title").value.trim(),
        template_id: tplIdRaw ? Number(tplIdRaw) : null,
      };
      const res = await fetch("./api/calendar", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify(body),
      });
      if (res.ok) {
        selectedCalDate = body.scheduled_date;
        document.getElementById("sched-title").value = "";
        await loadCalendar();
      }
    });

    async function deleteScheduledWorkout(id) {
      await fetch(`./api/calendar/${id}`, { method: "DELETE" });
      await loadCalendar();
    }

    // ---------- Signed-In Home Assistant User ----------
    function renderUserHeaderBadge() {
      document.getElementById("signed-in-user-name").textContent = activeUser.display_name || "Home Assistant User";
      const avatarWrap = document.getElementById("user-avatar-wrap");
      const initials = (activeUser.display_name || "HA")
        .split(" ")
        .map(w => w[0])
        .join("")
        .slice(0, 2)
        .toUpperCase();

      if (activeUser.has_avatar) {
        const img = document.createElement("img");
        img.src = `./api/me/avatar?ts=${Date.now()}`;
        img.alt = activeUser.display_name || "Profile";
        img.style.width = "100%";
        img.style.height = "100%";
        img.style.objectFit = "cover";
        img.onerror = () => {
          avatarWrap.textContent = initials || "HA";
        };
        avatarWrap.innerHTML = "";
        avatarWrap.appendChild(img);
      } else {
        avatarWrap.textContent = initials || "HA";
      }
    }

    async function loadSignedInUser() {
      const res = await fetch("./api/me");
      activeUser = await res.json();
      renderUserHeaderBadge();

      document.getElementById("u-name").value = activeUser.display_name || "";
      document.getElementById("u-gender").value = activeUser.gender || "male";
      document.getElementById("u-dob").value = activeUser.dob || "";
      document.getElementById("u-height").value = activeUser.height_cm || "";
      document.getElementById("u-cal-target").value = activeUser.calorie_target || 2400;
      document.getElementById("u-pro-target").value = activeUser.protein_target || 160;
      document.getElementById("u-bed-target").value = activeUser.bedtime_target || "22:30";
      document.getElementById("u-wake-target").value = activeUser.wake_target || "06:30";
      document.getElementById("u-goal").value = activeUser.goal || "";

      const metaEl = document.getElementById("ha-user-meta");
      metaEl.textContent = activeUser.person_entity
        ? `Linked to ${activeUser.person_entity} (${activeUser.ha_user_id})`
        : `Home Assistant User ID: ${activeUser.ha_user_id}`;

      renderDashboardRecoveryMap();
      renderBuilderBodyMap();
      renderLiveBodyMap();
    }

    document.getElementById("user-profile-form").addEventListener("submit", async (ev) => {
      ev.preventDefault();
      const body = {
        display_name: document.getElementById("u-name").value.trim(),
        gender: document.getElementById("u-gender").value,
        dob: document.getElementById("u-dob").value,
        height_cm: Number(document.getElementById("u-height").value || 0),
        calorie_target: Number(document.getElementById("u-cal-target").value || 2400),
        protein_target: Number(document.getElementById("u-pro-target").value || 160),
        bedtime_target: document.getElementById("u-bed-target").value || "22:30",
        wake_target: document.getElementById("u-wake-target").value || "06:30",
        goal: document.getElementById("u-goal").value.trim(),
      };
      const res = await fetch("./api/me", {
        method: "PUT",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify(body),
      });
      const msg = document.getElementById("user-save-msg");
      if (res.ok) {
        activeUser = await res.json();
        foodSummary.targets = {
          calorie_target: activeUser.calorie_target || 2400,
          protein_target: activeUser.protein_target || 160,
        };
        sleepSummary.bedtime_target = activeUser.bedtime_target || "22:30";
        sleepSummary.wake_target = activeUser.wake_target || "06:30";
        renderUserHeaderBadge();
        renderDashboardRecoveryMap();
        renderBuilderBodyMap();
        renderLiveBodyMap();
        renderSleepTab();
        msg.textContent = "Profile & schedule saved.";
      } else {
        msg.textContent = "Failed to save profile.";
      }
    });

    // ---------- Plate Calculator ----------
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
        fetch("./api/equipment"),
        fetch("./api/exercises"),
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
      const res = await fetch("./api/equipment", {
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
      await fetch(`./api/equipment/${id}`, { method: "DELETE" });
      await loadEquipmentAndLibrary();
    }

    document.getElementById("plate-form").addEventListener("submit", async (ev) => {
      ev.preventDefault();
      const body = {
        weight: Number(document.getElementById("pl-weight").value),
        quantity: Number(document.getElementById("pl-qty").value),
        unit: document.getElementById("pl-unit").value,
      };
      const res = await fetch("./api/plates", {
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
      await fetch(`./api/plates/${id}`, { method: "DELETE" });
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
      const res = await fetch("./api/exercises", {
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
      await fetch(`./api/exercises/${id}`, { method: "DELETE" });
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
      const res = await fetch("./api/templates", {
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


    async function loadTemplates() {
      const res = await fetch("./api/templates");
      savedTemplates = await res.json();
      populateScheduleTemplateSelect();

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
      await fetch(`./api/templates/${tplId}`, { method: "DELETE" });
      await loadTemplates();
    }

    // ---------- Live Exercise Tracker & Rest Timer ----------
    function startLiveFromTemplate(tplId) {
      const tpl = savedTemplates.find(t => t.id === tplId);
      if (!tpl) return;
      document.getElementById("live-session-title").value = tpl.name;
      document.getElementById("live-session-date").value = selectedCalDate || new Date().toISOString().slice(0, 10);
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
      emitHaEvent("health_assistant_workout_started", {
        title: tpl.name,
        template_id: tpl.id,
        exercises_count: liveBlocks.length,
      });
    }

    function loadSelectedPlanIntoLive() {
      const id = Number(document.getElementById("live-plan-select").value);
      if (id) startLiveFromTemplate(id);
    }

    function addAdHocExerciseToLive() {
      const id = Number(document.getElementById("live-add-ex-select").value);
      const ex = exerciseLibrary.find(e => e.id === id);
      if (!ex) return;
      const wasEmpty = liveBlocks.length === 0;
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
      if (wasEmpty) {
        const title = document.getElementById("live-session-title").value.trim() || "Live Workout Session";
        emitHaEvent("health_assistant_workout_started", {
          title,
          exercises_count: liveBlocks.length,
        });
      }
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
      const blk = liveBlocks[blockIdx];
      const s = blk?.sets[setIdx];
      if (!s) return;
      s.completed = checked;
      liveFocusedBlockIdx = blockIdx;
      if (checked) {
        emitHaEvent("health_assistant_set_completed", {
          exercise_name: blk.exercise_name,
          set_number: s.set_number,
          actual_weight: s.actual_weight,
          actual_reps: s.actual_reps,
        });
        if (s.rest_sec > 0) {
          startRestTimer(s.rest_sec, blk.exercise_name);
        }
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

    function startRestTimer(seconds, exerciseName = "") {
      stopRestTimer();
      restRemaining = seconds;
      updateTimerDisplay();
      emitHaEvent("health_assistant_rest_started", {
        duration_sec: seconds,
        exercise_name: exerciseName,
      });
      restInterval = setInterval(() => {
        restRemaining -= 1;
        updateTimerDisplay();
        if (restRemaining <= 0) {
          stopRestTimer();
          document.getElementById("rest-timer-display").textContent = "GO!";
          emitHaEvent("health_assistant_rest_finished", {
            exercise_name: exerciseName,
          });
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
      const title = document.getElementById("live-session-title").value.trim() || "Workout Session";
      const sessionDate = document.getElementById("live-session-date").value || new Date().toISOString().slice(0, 10);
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
        scheduled_date: sessionDate,
        notes: document.getElementById("live-session-notes").value.trim(),
        hr_start: liveHrStart,
        hr_peak: peakInput ? Number(peakInput) : liveHrPeak,
        hr_avg: avgInput ? Number(avgInput) : null,
        extra_entities: extraRaw.split(",").map(s => s.trim()).filter(Boolean),
        sets: allSets,
      };
      const res = await fetch("./api/workouts", {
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
        await loadCalendar();
        await loadRecovery();
        await loadEquipmentAndLibrary();
      } else {
        msg.textContent = "Error saving workout.";
      }
    }

    // ---------- Settings, Telemetry, Charts & Food Log ----------
    function populateTrendSelect(entities) {
      const sel = document.getElementById("trend-metric");
      const prevVal = sel.value;
      sel.innerHTML = entities.map(e =>
        `<option value="${e.metric_key}">${e.label}${e.unit_hint ? " (" + e.unit_hint + ")" : ""}</option>`
      ).join("");
      if (prevVal && entities.some(e => e.metric_key === prevVal)) {
        sel.value = prevVal;
      } else if (entities.some(e => e.metric_key === "resting_hr")) {
        sel.value = "resting_hr";
      } else if (entities.some(e => e.metric_key === "weight")) {
        sel.value = "weight";
      }
    }

    function renderEntityForm(entities) {
      configuredEntities = entities;
      const wrap = document.getElementById("entity-inputs");
      const byKey = Object.fromEntries(entities.map(e => [e.metric_key, e]));
      const groups = [
        { title: "Heart", keys: ["live_hr", "resting_hr", "bp_systolic", "bp_diastolic"] },
        { title: "Metabolic", keys: ["weight", "body_fat", "active_calories"] },
        { title: "Sleep", keys: ["sleep_hours", "sleep_fell_asleep", "sleep_woke_up", "sleep_latency_min", "sleep_awake_min", "sleep_out_of_bed_min"] },
        { title: "Activity & Hygiene", keys: ["hrv", "steps", "oralb_state", "oralb_time", "oralb_sector", "oralb_mode", "last_showered"] },
      ];
      const used = new Set(groups.flatMap(g => g.keys));
      const customKeys = entities.filter(e => !used.has(e.metric_key)).map(e => e.metric_key);
      if (customKeys.length) {
        groups.push({ title: "Custom Sensors", keys: customKeys });
      }

      const renderInp = (k) => {
        const e = byKey[k];
        if (!e) return "";
        return `
          <label>${e.label}${e.unit_hint ? " (" + e.unit_hint + ")" : ""}</label>
          <input data-metric-key="${e.metric_key}" value="${e.entity_id || ""}" placeholder="e.g. sensor.${e.metric_key}" />
        `;
      };

      wrap.innerHTML = groups.map(g => {
        const fields = g.keys.map(renderInp).filter(Boolean).join("");
        if (!fields) return "";
        return `<div class="group-card"><div class="group-title">${g.title}</div>${fields}</div>`;
      }).filter(Boolean).join("");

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
      const res = await fetch("./api/entities");
      const list = await res.json();
      renderEntityForm(list);
    }

    async function saveEntities() {
      const inputs = document.querySelectorAll("#entity-inputs input[data-metric-key]");
      const entities = {};
      inputs.forEach(inp => {
        entities[inp.dataset.metricKey] = inp.value.trim();
      });
      const res = await fetch("./api/entities", {
        method: "PUT",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ entities }),
      });
      const msg = document.getElementById("entity-save-msg");
      if (res.ok) {
        const updated = await res.json();
        renderEntityForm(updated);
        msg.textContent = "Saved sensor assignments.";
        await refreshAll();
        await loadOralb();
      } else {
        msg.textContent = "Failed to save sensor assignments.";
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
      const res = await fetch("./api/entities/custom", {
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
      const res = await fetch(`./api/entities/${encodeURIComponent(metricKey)}`, {
        method: "DELETE",
      });
      if (res.ok) {
        await loadEntities();
        await refreshAll();
      }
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
          <text x="210" y="82" text-anchor="middle" fill="var(--muted)" font-size="13">No recorded data points yet</text>
          <line x1="${padL}" y1="${padT + (h - padT - padB)}" x2="${w - padR}" y2="${padT + (h - padT - padB)}" stroke="var(--border)" />
          <text x="210" y="${h - 8}" text-anchor="middle" fill="var(--muted)" font-size="10">Timeline</text>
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
        `<line x1="${padL}" y1="${axisY}" x2="${w - padR}" y2="${axisY}" stroke="var(--border)" />`,
        `<text x="${padL - 6}" y="${padT + 8}" text-anchor="end" fill="var(--muted)" font-size="10">${maxV.toFixed(1)}</text>`,
        `<text x="${padL - 6}" y="${axisY}" text-anchor="end" fill="var(--muted)" font-size="10">${minV.toFixed(1)}</text>`,
        `<text x="${padL}" y="${h - 14}" text-anchor="start" fill="var(--muted)" font-size="10">${startLabel}</text>`,
        `<text x="${padL + plotW / 2}" y="${h - 14}" text-anchor="middle" fill="var(--muted)" font-size="10">${midLabel}</text>`,
        `<text x="${w - padR}" y="${h - 14}" text-anchor="end" fill="var(--muted)" font-size="10">${endLabel}</text>`,
        `<text x="${padL + plotW / 2}" y="${h - 3}" text-anchor="middle" fill="var(--muted)" font-size="9">Time</text>`,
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
        fetch("./api/history/live_hr?limit=40"),
        fetch("./api/history/resting_hr?limit=40"),
      ]);
      const [livePts, restPts] = await Promise.all([liveRes.json(), restRes.json()]);
      drawLineSeries(document.getElementById("hr-chart"), [
        { points: livePts, color: "#f97316" },
        { points: restPts, color: "#fb923c" },
      ]);

      const metricKey = document.getElementById("trend-metric").value || "resting_hr";
      const mRes = await fetch(`./api/history/${encodeURIComponent(metricKey)}?limit=40`);
      const mPts = await mRes.json();
      drawLineSeries(document.getElementById("metric-chart"), [
        { points: mPts, color: "#f97316" },
      ]);
    }

    async function addManualValue() {
      const metricKey = document.getElementById("trend-metric").value || "resting_hr";
      const raw = document.getElementById("manual-val").value;
      const val = Number(raw);
      if (raw === "" || Number.isNaN(val)) return;
      await fetch("./api/history/manual", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ metric_key: metricKey, value: val }),
      });
      document.getElementById("manual-val").value = "";
      await loadCharts();
    }

    let selectedFoodDay = new Date().toISOString().slice(0, 10);

    function shiftFoodDay(deltaDays) {
      const cur = new Date(`${selectedFoodDay}T12:00:00Z`);
      cur.setUTCDate(cur.getUTCDate() + deltaDays);
      selectedFoodDay = cur.toISOString().slice(0, 10);
      document.getElementById("food-day-picker").value = selectedFoodDay;
      loadFood(selectedFoodDay);
    }

    function onFoodDayPickerChange(val) {
      if (!val) return;
      selectedFoodDay = val;
      loadFood(selectedFoodDay);
    }

    function fillNutritionGoalsForm(goals) {
      if (!goals) return;
      document.getElementById("g-cal").value = goals.calories_kcal ?? 2400;
      document.getElementById("g-pro").value = goals.protein_g ?? 160;
      document.getElementById("g-carb").value = goals.carbs_g ?? 260;
      document.getElementById("g-fat").value = goals.fat_g ?? 75;
      document.getElementById("g-fib").value = goals.fiber_g ?? 32;
      document.getElementById("g-sod").value = goals.sodium_mg ?? 2300;
      document.getElementById("g-pot").value = goals.potassium_mg ?? 3500;
      document.getElementById("g-iron").value = goals.iron_mg ?? 18;
      document.getElementById("g-vitc").value = goals.vitamin_c_mg ?? 90;
      document.getElementById("g-vitd").value = goals.vitamin_d_mcg ?? 20;
      document.getElementById("g-water").value = goals.water_goal_ml ?? 2500;
    }

    function renderNutrition(data) {
      foodSummary = data;
      const dayLabel = data.day || selectedFoodDay;
      const todayStr = data.today_date || new Date().toISOString().slice(0, 10);
      document.getElementById("food-summary-day").textContent = dayLabel === todayStr ? `Today (${dayLabel})` : dayLabel;
      document.getElementById("food-day-picker").value = dayLabel;

      const t = data.day_totals || data.today_totals || {};
      const g = data.goals || {
        calories_kcal: 2400, protein_g: 160, carbs_g: 260, fat_g: 75, fiber_g: 32,
        sodium_mg: 2300, potassium_mg: 3500, iron_mg: 18, vitamin_c_mg: 90, vitamin_d_mcg: 20, water_goal_ml: 2500,
      };
      fillNutritionGoalsForm(g);

      const items = [
        { label: "Calories", cur: t.calories ?? 0, goal: g.calories_kcal, unit: "kcal" },
        { label: "Protein", cur: t.protein_g ?? 0, goal: g.protein_g, unit: "g" },
        { label: "Carbs", cur: t.carbs_g ?? 0, goal: g.carbs_g, unit: "g" },
        { label: "Fat", cur: t.fat_g ?? 0, goal: g.fat_g, unit: "g" },
        { label: "Fiber", cur: t.fiber_g ?? 0, goal: g.fiber_g, unit: "g" },
        { label: "Sodium", cur: t.sodium_mg ?? 0, goal: g.sodium_mg, unit: "mg" },
        { label: "Potassium", cur: t.potassium_mg ?? 0, goal: g.potassium_mg, unit: "mg" },
        { label: "Iron", cur: t.iron_mg ?? 0, goal: g.iron_mg, unit: "mg" },
        { label: "Vit C", cur: t.vitamin_c_mg ?? 0, goal: g.vitamin_c_mg, unit: "mg" },
        { label: "Vit D", cur: t.vitamin_d_mcg ?? 0, goal: g.vitamin_d_mcg, unit: "mcg" },
        { label: "Hydration", cur: t.water_ml ?? 0, goal: g.water_goal_ml ?? 2500, unit: "ml" },
      ];
      document.getElementById("nutrition-totals").innerHTML = items.map(b => {
        const goalNum = Math.max(1, Number(b.goal || 1));
        const pct = Math.min(100, Math.round((Number(b.cur || 0) / goalNum) * 100));
        return `
          <div class="stat-box">
            <div class="stat-label">${b.label}</div>
            <div class="stat-val" style="font-size: 1.04rem;">${b.cur} / ${b.goal} ${b.unit}</div>
            <div class="prog-track"><div class="prog-fill" style="width: ${pct}%;"></div></div>
            <div class="stat-sub">${pct}% of goal</div>
          </div>
        `;
      }).join("");
      renderDailySummaryStrip();

      const entries = data.entries || [];
      const listEl = document.getElementById("food-list");
      if (!entries.length) {
        listEl.innerHTML = `<div class="muted">No food logged on ${dayLabel}.</div>`;
        return;
      }

      const dayCal = Number(t.calories || 0);
      const dayPro = Number(t.protein_g || 0);
      const dayCarb = Number(t.carbs_g || 0);
      const dayFat = Number(t.fat_g || 0);
      const dayFib = Number(t.fiber_g || 0);
      const pctOf = (val, tot) => tot > 0 ? `${Math.round((Number(val || 0) / tot) * 1000) / 10}%` : "0%";

      const mealOrder = ["Breakfast", "Lunch", "Dinner", "Snack", "Post-Workout", "Meal"];
      const grouped = {};
      for (const f of entries) {
        const mt = f.meal_type || "Meal";
        if (!grouped[mt]) grouped[mt] = [];
        grouped[mt].push(f);
      }
      const orderedMeals = [
        ...mealOrder.filter(m => grouped[m]),
        ...Object.keys(grouped).filter(m => !mealOrder.includes(m)),
      ];

      listEl.innerHTML = orderedMeals.map(mealName => {
        const mEntries = grouped[mealName];
        const rowsHtml = mEntries.map(f => `
          <div class="food-item">
            <div>
              <strong>${f.food_name}</strong> <span class="muted">(${String(f.logged_at || "").slice(11, 16)})</span><br/>
              <span class="muted">
                Cal: ${f.calories} kcal (${pctOf(f.calories, dayCal)}) •
                P: ${f.protein_g}g (${pctOf(f.protein_g, dayPro)}) •
                C: ${f.carbs_g}g (${pctOf(f.carbs_g, dayCarb)}) •
                F: ${f.fat_g}g (${pctOf(f.fat_g, dayFat)}) •
                Fib: ${f.fiber_g}g (${pctOf(f.fiber_g, dayFib)})
              </span><br/>
              <span class="muted">Hydration: ${f.water_ml || 0}ml • Micros: Na ${f.sodium_mg}mg | K ${f.potassium_mg}mg | Fe ${f.iron_mg}mg | VitC ${f.vitamin_c_mg}mg | VitD ${f.vitamin_d_mcg}mcg</span>
              ${f.notes ? `<div>${f.notes}</div>` : ""}
            </div>
            <button type="button" class="danger" onclick="deleteFood(${f.id})">Delete</button>
          </div>
        `).join("");
        return `
          <div class="group-card" style="margin-bottom: 10px;">
            <div class="group-title">${mealName} (${mEntries.length})</div>
            ${rowsHtml}
          </div>
        `;
      }).join("");
    }

    async function loadFood(dayStr = null) {
      const target = dayStr || selectedFoodDay || new Date().toISOString().slice(0, 10);
      selectedFoodDay = target;
      const res = await fetch(`./api/food?day=${encodeURIComponent(target)}`);
      const data = await res.json();
      renderNutrition(data);
      await loadFasting();
    }

    document.getElementById("nutrition-goals-form").addEventListener("submit", async (ev) => {
      ev.preventDefault();
      const msg = document.getElementById("food-goals-msg");
      const body = {
        calories_kcal: Number(document.getElementById("g-cal").value || 2400),
        protein_g: Number(document.getElementById("g-pro").value || 160),
        carbs_g: Number(document.getElementById("g-carb").value || 260),
        fat_g: Number(document.getElementById("g-fat").value || 75),
        fiber_g: Number(document.getElementById("g-fib").value || 32),
        sodium_mg: Number(document.getElementById("g-sod").value || 2300),
        potassium_mg: Number(document.getElementById("g-pot").value || 3500),
        iron_mg: Number(document.getElementById("g-iron").value || 18),
        vitamin_c_mg: Number(document.getElementById("g-vitc").value || 90),
        vitamin_d_mcg: Number(document.getElementById("g-vitd").value || 20),
        water_goal_ml: Number(document.getElementById("g-water").value || 2500),
      };
      const res = await fetch("./api/nutrition/goals", {
        method: "PUT",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify(body),
      });
      if (res.ok) {
        msg.textContent = "Macro & micronutrient goals saved!";
        await loadFood(selectedFoodDay);
      } else {
        msg.textContent = "Failed to save nutrition goals.";
      }
    });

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
        water_ml: Number(document.getElementById("f-water").value || 0),
        notes: document.getElementById("f-notes").value.trim(),
      };
      const res = await fetch("./api/food", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify(body),
      });
      if (res.ok) {
        document.getElementById("f-name").value = "";
        document.getElementById("f-notes").value = "";
        ["f-cal","f-pro","f-carb","f-fat","f-fib","f-sod","f-pot","f-iron","f-vitc","f-vitd","f-water"].forEach(id => {
          document.getElementById(id).value = "0";
        });
        await loadFood();
      }
    });

    async function deleteFood(id) {
      const res = await fetch(`./api/food/${id}`, { method: "DELETE" });
      if (res.ok) {
        await loadFood();
      }
    }

    async function refreshTelemetry() {
      const statusEl = document.getElementById("sync-status");
      try {
        const res = await fetch("./api/telemetry?record=true");
        const data = await res.json();
        renderGroupedMetrics(data.metrics || {}, data.ordered_keys || []);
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
      await loadOralb();
      await refreshTelemetry();
      await loadCharts();
    }

    async function loadWorkouts() {
      const res = await fetch("./api/workouts");
      const items = await res.json();
      const el = document.getElementById("workout-list");
      if (!items.length) {
        el.textContent = "No workouts logged yet.";
        return;
      }
      el.innerHTML = items.map(w => {
        const completedSets = (w.sets || []).filter(s => s.completed);
        const vol = completedSets.reduce((acc, s) => acc + (Number(s.actual_weight || 0) * Number(s.actual_reps || 0)), 0);
        const dateLabel = w.scheduled_date || w.created_at.slice(0, 10);
        return `
          <div class="log-item">
            <strong>${w.title}</strong> <span class="badge">${dateLabel}</span><br/>
            <span class="muted">Start HR: ${w.hr_start ?? "-"} | Peak HR: ${w.hr_peak ?? "-"} | Sets: ${completedSets.length} | Volume: ${Math.round(vol)}</span>
            ${w.notes ? `<div>${w.notes}</div>` : ""}
          </div>
        `;
      }).join("");
    }

    async function askCoach() {
      const inputEl = document.getElementById("coach-prompt");
      const prompt = inputEl.value.trim();
      if (!prompt) return;

      appendChatBubble("user", prompt);
      inputEl.value = "";
      const pendingBubble = appendChatBubble("assistant", "Thinking...");

      try {
        const res = await fetch("./api/coach", {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({ prompt, conversation_id: conversationId }),
        });
        const data = await res.json();
        pendingBubble.remove();

        if (!res.ok) {
          appendChatBubble("assistant", `Error: ${data.detail || "Request failed"}`);
          return;
        }

        conversationId = data.conversation_id || conversationId;
        const badges = [];
        const actions = data.actions || [];

        for (const act of actions) {
          if (act.type === "program_created") {
            const count = (act.workouts || []).length;
            badges.push(`Created & scheduled ${count} workout(s) on calendar`);
            await loadTemplates();
            await loadCalendar();
          } else if (act.type === "start_workout") {
            badges.push("Started workout in Live Tracker");
            await loadTemplates();
            if (act.template_id) {
              startLiveFromTemplate(act.template_id);
            } else {
              switchTab("live");
            }
          } else if (act.type === "food_logged") {
            badges.push(`Logged food: ${act.food_name}`);
            await loadFood();
          } else if (act.type === "nutrition_goals_updated") {
            badges.push("Updated macro & micro nutrition goals");
            await loadFood(selectedFoodDay);
          }
        }

        appendChatBubble("assistant", data.reply || "Done!", badges);
      } catch (err) {
        pendingBubble.remove();
        appendChatBubble("assistant", "Network error communicating with Coach.");
      }
    }

    // ---------- Fasting & Food-Sleep Correlation ----------
    let fastingSummary = { active_fast: null, history: [], correlation_summary: { notes: [] }, correlations: [] };

    function renderFastingAndCorrelations() {
      const active = fastingSummary.active_fast;
      const sinceFood = fastingSummary.hours_since_last_food;
      const sinceFluid = fastingSummary.hours_since_last_fluid;

      document.getElementById("fasting-timing-meta").textContent =
        `Since last food: ${sinceFood !== null && sinceFood !== undefined ? sinceFood + "h" : "--"} • Since last fluid: ${sinceFluid !== null && sinceFluid !== undefined ? sinceFluid + "h" : "--"}`;

      const fastVal = active ? `${active.elapsed_hours}h` : (sinceFood !== null && sinceFood !== undefined ? `${sinceFood}h` : "--");
      const fastSub = active
        ? `Target ${active.target_hours}h (${active.progress_pct}%)`
        : "No active fast timer";
      const foodSub = fastingSummary.last_food_at
        ? `Last: ${String(fastingSummary.last_food_at).slice(11, 16)}`
        : "No food logged";
      const fluidSub = fastingSummary.last_fluid_at
        ? `Last: ${String(fastingSummary.last_fluid_at).slice(11, 16)}`
        : "No fluid logged";

      document.getElementById("fasting-kpi-strip").innerHTML = `
        <div class="stat-box">
          <div class="stat-label">Current Fast / Gap</div>
          <div class="stat-val" style="font-size: 1.08rem;">${fastVal}</div>
          <div class="stat-sub">${fastSub}</div>
        </div>
        <div class="stat-box">
          <div class="stat-label">Hours Since Food</div>
          <div class="stat-val" style="font-size: 1.08rem;">${sinceFood !== null && sinceFood !== undefined ? sinceFood + " h" : "--"}</div>
          <div class="stat-sub">${foodSub}</div>
        </div>
        <div class="stat-box">
          <div class="stat-label">Hours Since Fluid</div>
          <div class="stat-val" style="font-size: 1.08rem;">${sinceFluid !== null && sinceFluid !== undefined ? sinceFluid + " h" : "--"}</div>
          <div class="stat-sub">${fluidSub}</div>
        </div>
        <div class="stat-box">
          <div class="stat-label">Avg Pre-Sleep Gap</div>
          <div class="stat-val" style="font-size: 1.08rem;">${fastingSummary.correlation_summary?.avg_hours_before_sleep !== null && fastingSummary.correlation_summary?.avg_hours_before_sleep !== undefined ? fastingSummary.correlation_summary.avg_hours_before_sleep + " h" : "--"}</div>
          <div class="stat-sub">${fastingSummary.correlation_summary?.count || 0} correlated night(s)</div>
        </div>
      `;

      const hist = fastingSummary.history || [];
      const hEl = document.getElementById("fasting-history-list");
      if (!hist.length) {
        hEl.innerHTML = `<div class="muted">No fasting sessions recorded yet.</div>`;
      } else {
        hEl.innerHTML = hist.slice(0, 8).map(h => {
          const stBadge = h.ended_at
            ? `<span class="badge ok">${h.duration_hours}h completed</span>`
            : `<span class="badge">Active (${h.elapsed_hours ?? h.duration_hours}h)</span>`;
          return `
            <div class="list-row">
              <div>
                <strong>${String(h.started_at || "").slice(0, 16).replace("T", " ")}</strong> ${stBadge}
                <span class="muted">• Target: ${h.target_hours}h</span>
                ${h.notes ? `<div class="muted">${h.notes}</div>` : ""}
              </div>
              <button type="button" class="danger" onclick="deleteFast(${h.id})">Delete</button>
            </div>
          `;
        }).join("");
      }

      const cs = fastingSummary.correlation_summary || {};
      const cNotes = cs.notes || [];
      document.getElementById("food-sleep-correlation-summary").innerHTML = cNotes.map(n =>
        `<div class="muted" style="margin-bottom: 4px;">• ${n}</div>`
      ).join("");

      const corrs = fastingSummary.correlations || [];
      const cListEl = document.getElementById("food-sleep-correlation-list");
      if (!corrs.length) {
        cListEl.innerHTML = `<div class="muted">No overlapping meal and sleep entries found yet.</div>`;
      } else {
        cListEl.innerHTML = corrs.map(c => `
          <div class="list-row">
            <div>
              <strong>${c.sleep_date}</strong> • <span class="badge">Last food ${c.hours_food_before_sleep}h before sleep</span>
              ${c.sleep_score !== null && c.sleep_score !== undefined ? `<span class="badge ok">Sleep Score ${c.sleep_score}</span>` : ""}
              <span class="muted">(${c.sleep_duration_hours}h sleep)</span><br/>
              <span class="muted">Last meal: ${c.last_meal_name} • Within 3h of sleep: ${c.calories_within_3h_of_sleep} kcal • Fluid within 2h: ${c.fluid_ml_within_2h_of_sleep} ml</span>
            </div>
          </div>
        `).join("");
      }
    }

    async function loadFasting() {
      const res = await fetch("./api/fasting");
      fastingSummary = await res.json();
      renderFastingAndCorrelations();
    }

    async function startFast() {
      const msg = document.getElementById("fast-action-msg");
      const targetHours = Number(document.getElementById("fast-target-hours").value || 16);
      const notes = document.getElementById("fast-notes").value.trim();
      const res = await fetch("./api/fasting/start", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ target_hours: targetHours, notes }),
      });
      if (res.ok) {
        document.getElementById("fast-notes").value = "";
        msg.textContent = `Started ${targetHours}h fast timer.`;
        await loadFasting();
      }
    }

    async function endFast() {
      const msg = document.getElementById("fast-action-msg");
      const res = await fetch("./api/fasting/end", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({}),
      });
      const data = await res.json();
      if (res.ok) {
        msg.textContent = `Ended fast after ${data.duration_hours}h.`;
        await loadFasting();
      } else {
        msg.textContent = data.detail || "No active fast.";
      }
    }

    async function deleteFast(id) {
      await fetch(`./api/fasting/${id}`, { method: "DELETE" });
      await loadFasting();
    }

    (async () => {
      const savedTheme = localStorage.getItem("ha_theme") || "dark";
      applyTheme(savedTheme);
      const todayIso = new Date().toISOString().slice(0, 10);
      document.getElementById("sched-date").value = todayIso;
      document.getElementById("live-session-date").value = todayIso;
      document.getElementById("sl-date").value = todayIso;

      resetBrushTimer();
      await Promise.allSettled([
        loadSignedInUser(),
        loadEntities(),
        loadEquipmentAndLibrary(),
        loadTemplates(),
        loadCalendar(),
        loadRecovery(),
        loadSleep(),
        loadOralb(),
        loadFood(),
        loadFasting(),
        loadWorkouts(),
      ]);
      renderDraftExercises();
      renderLiveBlocks();
      await refreshAll();
      setInterval(refreshAll, 15000);
    })();
  </script>
</body>
</html>
"""
    return HTMLResponse(
        content=html_content,
        headers={
            "Cache-Control": "no-store, no-cache, must-revalidate, max-age=0",
            "Pragma": "no-cache",
            "Expires": "0",
        },
    )
