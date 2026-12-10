# -*- coding: utf-8 -*-
"""
Miguel IA Lucky Jet — Mini App et moteur d’analyse
- Serveur Flask permanent pour la Mini App; bot en polling ou webhook
- Heure Cameroun (WAT = UTC+1) partout
- Source des résultats : API GameData365 Lucky Jet uniquement
- Mémoire de motifs par mode (grosse/ultra/2X-10X)
- Historique enrichi par prédiction (timestamp, mode, cible, résultat, max cote)
- Bouton 📊 Stats
- Réentraînement automatique indépendant après 60 feedbacks Gain/Perte par mode
- Fenêtre adaptative de 5 à 20 tours; motifs de 5 à 15 tours
- Mémoires, calibrations et historiques séparés par mode
"""
import os, re, datetime, pickle, threading, math, json, logging, traceback, time, hashlib, sqlite3, hmac, urllib.parse, urllib.request, urllib.error, uuid, socket
from collections import deque
import statistics
import numpy as np
from scipy import stats as scipy_stats
from sklearn.preprocessing import normalize as sklearn_normalize
from sklearn.cluster import KMeans
from engines_v2 import predict_2x10, predict_grosse, predict_ultra
import telebot
from telebot.types import ReplyKeyboardMarkup, KeyboardButton, InlineKeyboardMarkup, InlineKeyboardButton, WebAppInfo
from flask import Flask, request

# ================== LOGGING ==================
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

# ================== CONFIG ==================
BOT_TOKEN = os.getenv("BOT_TOKEN", "TON_BOT_TOKEN_ICI")
bot = telebot.TeleBot(BOT_TOKEN, threaded=False)
app = Flask(__name__)

WEBAPP_URL = os.getenv("WEBAPP_URL", "").strip()
PROJECT_DIR = os.path.dirname(os.path.abspath(__file__))
ARCHIVES_DIR = os.path.join(PROJECT_DIR, "archives")
AI_STATE_FILE = os.path.join(PROJECT_DIR, "ai_state.json")
# Chemin ancré au projet pour éviter une nouvelle base vide si le cwd change.
# L'emplacement racine existant est conservé; un chemin explicite peut être fourni.
DB_PATH = os.path.abspath(os.getenv("LUCKY_JET_DB_PATH", "").strip() or os.path.join(PROJECT_DIR, "bot_data.db"))
os.makedirs(ARCHIVES_DIR, exist_ok=True)
os.makedirs(os.path.dirname(DB_PATH), exist_ok=True)

def _project_path(filename):
    value = str(filename or "").strip()
    if not value:
        return value
    return value if os.path.isabs(value) else os.path.join(PROJECT_DIR, value)

# ================== DATABASE ==================
_db_lock = threading.Lock()

def _get_db():
    conn = sqlite3.connect(DB_PATH, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL")
    return conn

def init_db():
    with _db_lock:
        with _get_db() as conn:
            conn.executescript("""
                CREATE TABLE IF NOT EXISTS users (
                    chat_id TEXT PRIMARY KEY,
                    gains INTEGER DEFAULT 0,
                    pertes INTEGER DEFAULT 0,
                    cotes_json TEXT DEFAULT '[]',
                    feedback_json TEXT DEFAULT '[]'
                );
                CREATE TABLE IF NOT EXISTS prediction_records (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    chat_id TEXT NOT NULL,
                    timestamp TEXT,
                    mode TEXT,
                    target REAL,
                    outcome TEXT DEFAULT 'pending',
                    max_cote REAL,
                    target_hit INTEGER,
                    sequence_json TEXT DEFAULT '[]'
                );
                CREATE TABLE IF NOT EXISTS user_mode_data (
                    chat_id TEXT NOT NULL,
                    mode TEXT NOT NULL,
                    cotes_json TEXT DEFAULT '[]',
                    PRIMARY KEY(chat_id, mode)
                );
                CREATE TABLE IF NOT EXISTS user_mode_rounds (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    chat_id TEXT NOT NULL,
                    mode TEXT NOT NULL,
                    round_id TEXT NOT NULL,
                    multiplier REAL NOT NULL,
                    round_timestamp TEXT,
                    received_at TEXT DEFAULT '',
                    source_position INTEGER DEFAULT 0,
                    UNIQUE(chat_id, mode, round_id)
                );
                CREATE TABLE IF NOT EXISTS pattern_sequences (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    mode TEXT NOT NULL,
                    seq_type TEXT NOT NULL,
                    seq_length INTEGER,
                    data_json TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS ai_state (
                    key TEXT PRIMARY KEY,
                    value_json TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS prediction_jobs (
                    job_id TEXT PRIMARY KEY, chat_id TEXT NOT NULL, mode TEXT NOT NULL,
                    status TEXT NOT NULL, message TEXT, error TEXT, result_json TEXT,
                    created_at REAL NOT NULL, updated_at REAL NOT NULL
                );
                CREATE INDEX IF NOT EXISTS idx_prediction_jobs_chat ON prediction_jobs(chat_id, created_at);
                CREATE TABLE IF NOT EXISTS ultra_event_examples (
                    round_id TEXT PRIMARY KEY, game_id TEXT NOT NULL, multiplier REAL NOT NULL,
                    round_timestamp TEXT, received_at TEXT NOT NULL,
                    source TEXT NOT NULL DEFAULT 'GameData365', context_json TEXT NOT NULL DEFAULT '{}'
                );
                CREATE TABLE IF NOT EXISTS legacy_imports (
                    sha256 TEXT PRIMARY KEY, source_name TEXT NOT NULL, exported_at TEXT,
                    imported_at TEXT NOT NULL, payload_json TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS legacy_memory_files (
                    archive_id TEXT PRIMARY KEY, sha256 TEXT NOT NULL, source_name TEXT NOT NULL,
                    size_bytes INTEGER NOT NULL, imported_at TEXT NOT NULL, item_count INTEGER,
                    parse_status TEXT NOT NULL, raw_bytes BLOB NOT NULL, summary_json TEXT NOT NULL DEFAULT '{}',
                    UNIQUE(source_name, sha256)
                );
                CREATE INDEX IF NOT EXISTS idx_legacy_memory_source ON legacy_memory_files(source_name);
                CREATE TABLE IF NOT EXISTS legacy_memory_records (
                    archive_id TEXT NOT NULL, source_name TEXT NOT NULL, item_index INTEGER NOT NULL,
                    record_id TEXT, mode TEXT, timestamp TEXT, outcome TEXT, target REAL,
                    actual_max REAL, record_json TEXT NOT NULL,
                    PRIMARY KEY(archive_id, item_index),
                    FOREIGN KEY(archive_id) REFERENCES legacy_memory_files(archive_id)
                );
                CREATE INDEX IF NOT EXISTS idx_pred_chat ON prediction_records(chat_id);
                CREATE INDEX IF NOT EXISTS idx_pat_mode_type ON pattern_sequences(mode, seq_type, seq_length);
            """)
            cols = {row[1] for row in conn.execute("PRAGMA table_info(prediction_records)").fetchall()}
            if "sequence_json" not in cols:
                conn.execute("ALTER TABLE prediction_records ADD COLUMN sequence_json TEXT DEFAULT '[]'")
            if "prediction_id" not in cols:
                conn.execute("ALTER TABLE prediction_records ADD COLUMN prediction_id TEXT")
            if "max_cote_time" not in cols:
                conn.execute("ALTER TABLE prediction_records ADD COLUMN max_cote_time TEXT")
            if "prediction_context_json" not in cols:
                conn.execute("ALTER TABLE prediction_records ADD COLUMN prediction_context_json TEXT DEFAULT '{}'")
            if "target_hit" not in cols:
                conn.execute("ALTER TABLE prediction_records ADD COLUMN target_hit INTEGER")
            round_cols = {row[1] for row in conn.execute("PRAGMA table_info(user_mode_rounds)").fetchall()}
            if "received_at" not in round_cols:
                conn.execute("ALTER TABLE user_mode_rounds ADD COLUMN received_at TEXT DEFAULT ''")
            if "source_position" not in round_cols:
                conn.execute("ALTER TABLE user_mode_rounds ADD COLUMN source_position INTEGER DEFAULT 0")
            # Les anciens enregistrements 2X-5X sont conservés tels quels.
            # Ils ne sont pas réétiquetés 2X-10X, car les deux plages diffèrent.

init_db()

LEGACY_MEMORY_FILENAMES = (
    "feedback.pkl", "feedback_history.pkl", "feedback_samples.pkl",
    "pending_predictions.pkl", "pending.pkl", "experience_memory.pkl",
    "history.pkl", "pattern_stats.pkl", "pattern_memory.pkl", "user_history.pkl",
    "advanced_ai.pkl", "high_cote_observations.pkl", "delay_by_mode.pkl",
    "delay_engine.pkl", "delay_memory.pkl", "delay_memory2.pkl",
    "hour_delay_memory.pkl", "hour_delay_memory2.pkl", "feedback2.pkl",
    "feedback_samples2.pkl", "experience_memory2.pkl", "history2.pkl",
    "ai_state.json", "bot_data.json"
)

def _restricted_pickle_load(raw_bytes):
    """Charge uniquement les conteneurs/primitives pickle; refuse toute classe globale."""
    class RestrictedUnpickler(pickle.Unpickler):
        def find_class(self, module, name):
            raise pickle.UnpicklingError(f"Global pickle interdit: {module}.{name}")
    return RestrictedUnpickler(__import__("io").BytesIO(raw_bytes)).load()

def _legacy_record_fields(item):
    if not isinstance(item, dict):
        return (None, None, None, None, None, json.dumps(item, ensure_ascii=False, default=str))
    prediction = item.get("prediction") if isinstance(item.get("prediction"), dict) else {}
    target = item.get("target", item.get("predicted_target", prediction.get("target")))
    actual = item.get("max_cote", item.get("actual_max_cote", item.get("real_max", item.get("max_cote_reached", item.get("cote")))))
    try: target = float(target) if target is not None else None
    except (TypeError, ValueError): target = None
    try: actual = float(actual) if actual is not None else None
    except (TypeError, ValueError): actual = None
    record_id = item.get("prediction_id") or item.get("experience_id") or item.get("sample_id") or item.get("round_id")
    mode = item.get("mode")
    stamp = item.get("timestamp") or item.get("pred_time") or item.get("prediction_datetime") or item.get("time") or item.get("created_at")
    outcome = item.get("status") or item.get("outcome") or item.get("learning_status")
    payload = json.dumps(item, ensure_ascii=False, sort_keys=True, default=str, separators=(",", ":"))
    return (str(record_id) if record_id is not None else None, str(mode) if mode is not None else None,
            str(stamp) if stamp is not None else None, str(outcome) if outcome is not None else None,
            target, actual, payload)

def archive_legacy_memory_files():
    """Archive chaque mémoire héritée octet pour octet; ne la supprime et ne l'injecte jamais dans l'apprentissage V2."""
    results = []
    candidate_files = list(LEGACY_MEMORY_FILENAMES)
    try:
        for candidate in os.listdir(PROJECT_DIR):
            lower = candidate.lower()
            is_backup_db = (candidate.startswith("bot_data_") and lower.endswith((".db", ".sqlite", ".sqlite3"))) or lower.endswith(".dump")
            candidate_path = _project_path(candidate)
            if is_backup_db and os.path.abspath(candidate_path) != os.path.abspath(DB_PATH):
                candidate_files.append(candidate)
    except OSError:
        pass
    for filename in dict.fromkeys(candidate_files):
        path = _project_path(filename)
        if not os.path.isfile(path):
            continue
        try:
            with open(path, "rb") as handle:
                raw = handle.read()
            digest = hashlib.sha256(raw).hexdigest()
            archive_id = hashlib.sha256((filename + "\0" + digest).encode("utf-8")).hexdigest()
            with _db_lock:
                with _get_db() as conn:
                    if conn.execute("SELECT 1 FROM legacy_memory_files WHERE archive_id=?", (archive_id,)).fetchone():
                        results.append({"file": filename, "status": "already_archived", "sha256": digest})
                        continue
            try:
                parse_status = "parsed"
                if filename.lower().endswith(".json"):
                    parsed = json.loads(raw.decode("utf-8"))
                    items = [parsed]
                elif filename.lower().endswith((".db", ".sqlite", ".sqlite3", ".dump")):
                    parsed, items, parse_status = None, [], "archived_raw_database"
                else:
                    parsed = _restricted_pickle_load(raw)
                if filename.lower().endswith(".json") or filename.lower().endswith((".db", ".sqlite", ".sqlite3", ".dump")):
                    pass
                elif isinstance(parsed, list):
                    items = parsed
                elif isinstance(parsed, dict):
                    # A dict can be one record or a keyed memory; retain each keyed value as an item.
                    items = [parsed] if any(k in parsed for k in ("prediction_id", "experience_id", "mode", "status", "outcome")) else [
                        {"memory_key": str(k), "memory_value": v} for k, v in parsed.items()
                    ]
                else:
                    items = [parsed]
            except Exception as parse_exc:
                parsed, items, parse_status = None, [], "archived_unparsed:" + type(parse_exc).__name__
            summary = {"item_count": len(items) if parsed is not None else None, "parsed_type": type(parsed).__name__ if parsed is not None else None,
                       "learning_policy": "archived_separately_not_used_for_v2_training"}
            with _db_lock:
                with _get_db() as conn:
                    conn.execute("""INSERT OR IGNORE INTO legacy_memory_files
                        (archive_id,sha256,source_name,size_bytes,imported_at,item_count,parse_status,raw_bytes,summary_json)
                        VALUES(?,?,?,?,?,?,?,?,?)""",
                        (archive_id, digest, filename, len(raw), datetime.datetime.now(datetime.timezone.utc).isoformat(), len(items) if parsed is not None else None,
                         parse_status, sqlite3.Binary(raw), json.dumps(summary, ensure_ascii=False)))
                    if parsed is not None:
                        for index, item in enumerate(items):
                            fields = _legacy_record_fields(item)
                            if len(fields) == 6:
                                record_id, mode, stamp, outcome, target, payload = fields
                                actual = None
                            else:
                                record_id, mode, stamp, outcome, target, actual, payload = fields
                            conn.execute("""INSERT OR IGNORE INTO legacy_memory_records
                                (archive_id,source_name,item_index,record_id,mode,timestamp,outcome,target,actual_max,record_json)
                                VALUES(?,?,?,?,?,?,?,?,?,?)""",
                                (archive_id, filename, index, record_id, mode, stamp, outcome, target, actual, payload))
            results.append({"file": filename, "status": parse_status, "sha256": digest, "items": len(items)})
            logging.info("[LEGACY ARCHIVE] %s status=%s items=%s sha256=%s", filename, parse_status, len(items), digest)
        except Exception as exc:
            logging.exception("[LEGACY ARCHIVE] Échec archive %s", filename)
            results.append({"file": filename, "status": "error", "error": str(exc)})
    return results

def _migrate_from_files():
    """Migration non destructive par famille : import seulement si la table cible est vide; aucun fichier source n'est supprimé."""
    with _db_lock:
        with _get_db() as conn:
            has_users = conn.execute("SELECT COUNT(*) FROM users").fetchone()[0]
            has_pm    = conn.execute("SELECT COUNT(*) FROM pattern_sequences").fetchone()[0]
            has_ai    = conn.execute("SELECT COUNT(*) FROM ai_state").fetchone()[0]

    users_rows, record_rows, pattern_rows = [], [], []
    ai_value = None

    if not has_users:
        try:
            with open(_project_path("user_history.pkl"), "rb") as f:
                raw = pickle.load(f)
            migrated = _migrate_user_history(raw) if isinstance(raw, dict) else {}
            for cid, h in migrated.items():
                users_rows.append((
                    str(cid), h.get("gains", 0), h.get("pertes", 0),
                    json.dumps(h.get("cotes", [])), json.dumps(h.get("feedback", []))
                ))
                for r in h.get("records", []):
                    record_rows.append((
                        str(cid), r.get("timestamp"), r.get("mode"),
                        r.get("target"), r.get("outcome", "pending"), r.get("max_cote"),
                        r.get("prediction_id"), r.get("max_cote_time"), json.dumps(r.get("sequence", [])),
                        json.dumps(r.get("prediction_context", {}))
                    ))
            logging.info("[MIGRATE] user_history.pkl → users + prediction_records")
        except Exception as e:
            logging.info(f"[MIGRATE] No user_history.pkl: {e}")

    if not has_pm:
        try:
            with open(_project_path("pattern_memory.pkl"), "rb") as f:
                raw = pickle.load(f)
            migrated = _migrate_pattern_memory(raw)
            for mode, mem in migrated.items():
                for seq_type in ("gains", "pertes"):
                    for L, seqs in mem[seq_type].items():
                        for seq in seqs:
                            pattern_rows.append((mode, seq_type, int(L), json.dumps(seq)))
                for seq_type in ("moins1", "plus1"):
                    for entry in mem.get(seq_type, []):
                        pattern_rows.append((mode, seq_type, None, json.dumps(entry)))
            logging.info("[MIGRATE] pattern_memory.pkl → pattern_sequences")
        except Exception as e:
            logging.info(f"[MIGRATE] No pattern_memory.pkl: {e}")

    if not has_ai:
        try:
            if os.path.exists(AI_STATE_FILE):
                with open(AI_STATE_FILE, "r", encoding="utf-8") as f:
                    raw = json.load(f)
                ai_value = json.dumps(raw)
                logging.info("[MIGRATE] ai_state.json → ai_state")
        except Exception as e:
            logging.info(f"[MIGRATE] No ai_state.json: {e}")

    # Les mémoires sont traitées par famille sans fusion aveugle : une table déjà
    # remplie n'est pas écrasée, pour éviter les doublons; advanced_ai reste importé séparément.
    with _db_lock:
        with _get_db() as conn:
            for row in users_rows:
                conn.execute(
                    "INSERT OR REPLACE INTO users (chat_id, gains, pertes, cotes_json, feedback_json) VALUES (?,?,?,?,?)",
                    row
                )
            for row in record_rows:
                conn.execute(
                    "INSERT INTO prediction_records (chat_id, timestamp, mode, target, outcome, max_cote, prediction_id, max_cote_time, sequence_json, prediction_context_json) VALUES (?,?,?,?,?,?,?,?,?,?)",
                    row
                )
            for row in pattern_rows:
                conn.execute(
                    "INSERT INTO pattern_sequences (mode, seq_type, seq_length, data_json) VALUES (?,?,?,?)",
                    row
                )
            if ai_value:
                conn.execute(
                    "INSERT OR REPLACE INTO ai_state (key, value_json) VALUES (?,?)",
                    ("state", ai_value)
                )

    try:
        with _db_lock:
            with _get_db() as conn:
                has_adv = conn.execute("SELECT COUNT(*) FROM ai_state WHERE key='advanced_ai'").fetchone()[0]
        if not has_adv and os.path.exists(_project_path("advanced_ai.pkl")):
            with open(_project_path("advanced_ai.pkl"), "rb") as f:
                adv_data = pickle.load(f)
            adv_json = json.dumps({
                "PATTERN_MEMORY_ADV": adv_data.get("PATTERN_MEMORY_ADV", {}),
                "TIMING_MEMORY": adv_data.get("TIMING_MEMORY", {"early": 0, "late": 0}),
                "FALSE_SPIKES": adv_data.get("FALSE_SPIKES", [])[-200:],
                "MODULE_STATS": adv_data.get("MODULE_STATS", {}),
                "AI_DYNAMIC_WEIGHTS": adv_data.get("AI_DYNAMIC_WEIGHTS", {}),
                "ERROR_LOG": adv_data.get("ERROR_LOG", [])[-200:],
                "LEARNING_LOG": adv_data.get("LEARNING_LOG", [])[-200:]
            })
            with _db_lock:
                with _get_db() as conn:
                    conn.execute(
                        "INSERT OR REPLACE INTO ai_state (key, value_json) VALUES (?,?)",
                        ("advanced_ai", adv_json)
                    )
            logging.info("[MIGRATE] advanced_ai.pkl → SQLite ai_state table")
    except Exception as e:
        logging.info(f"[MIGRATE] No advanced_ai.pkl to migrate: {e}")


def import_legacy_json_archive_if_present():
    """Archive l'export historique brut sans le réinjecter dans l'apprentissage V2."""
    source_path = _project_path(os.getenv("LEGACY_EXPORT_PATH", "bot_data.json"))
    if not source_path or not os.path.isfile(source_path):
        return {"status": "not_found", "path": source_path}
    try:
        with open(source_path, "r", encoding="utf-8") as f:
            payload = json.load(f)
        if not isinstance(payload, dict) or payload.get("format") != "lucky_rocket_bot_export":
            raise ValueError("Format d'export historique non reconnu")
        payload_json = json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
        digest = hashlib.sha256(payload_json.encode("utf-8")).hexdigest()
        with _db_lock:
            with _get_db() as conn:
                exists = conn.execute("SELECT 1 FROM legacy_imports WHERE sha256=?", (digest,)).fetchone()
                if exists:
                    return {"status": "already_archived", "sha256": digest}
                conn.execute("""INSERT INTO legacy_imports(sha256,source_name,exported_at,imported_at,payload_json)
                    VALUES(?,?,?,?,?)""", (digest, os.path.basename(source_path), str(payload.get("exported_at") or ""),
                    wat_str(), payload_json))
        data = payload.get("data", {}) if isinstance(payload.get("data"), dict) else {}
        logging.info("[LEGACY] Export archivé sans apprentissage actif : users=%s predictions=%s patterns=%s",
                     len(data.get("users", [])), len(data.get("predictions", [])), len(data.get("pattern_sequences", [])))
        return {"status": "archived", "sha256": digest}
    except Exception as exc:
        logging.exception("Impossible d'archiver l'export historique %s", source_path)
        return {"status": "error", "error": str(exc)}

ANALYSE_LAST = 20
MAX_PATTERNS = 100
MODES = ["grosse", "ultra", "2X-10X"]
SEQ_LENGTHS = tuple(range(5, 16))

# ================== HEURE CAMEROUN (WAT = UTC+1) ==================
WAT = datetime.timezone(datetime.timedelta(hours=1))

def now_wat():
    return datetime.datetime.now(WAT)

def wat_str(dt=None):
    if dt is None:
        dt = now_wat()
    return dt.strftime("%Y-%m-%d %H:%M:%S WAT")


# ================== LIVE LOSS TRACKER ==================
LIVE_LOSS_TRACKER_INTERVAL_SECONDS = 30
LIVE_LOSS_THRESHOLD_STRICT = 1.99   # strictement inférieur à 1,99x
LIVE_LOSS_THRESHOLD_STANDARD = 2.00 # strictement inférieur à 2,00x
LIVE_LOSS_WINDOW_SECONDS = (60, 180)
LIVE_LOSS_LEASE_SECONDS = 75
LIVE_LOSS_COLLECTOR_ID = f"{socket.gethostname()}:{os.getpid()}:{uuid.uuid4().hex[:8]}"


def classify_live_loss(multiplier):
    """Classe séparément <1,99x et <2,00x; 1,99x appartient uniquement au second seuil."""
    value = float(multiplier)
    return {
        "below_1_99": value < LIVE_LOSS_THRESHOLD_STRICT,
        "below_2_00": value < LIVE_LOSS_THRESHOLD_STANDARD,
    }


def live_loss_window_metrics(rounds, start_epoch, end_epoch):
    """Agrège les tours horodatés d'une fenêtre, du plus ancien au plus récent."""
    selected = []
    for item in rounds or []:
        try:
            value = float(item.get("multiplier"))
            stamp = float(item.get("event_epoch"))
            if math.isfinite(value) and math.isfinite(stamp) and start_epoch <= stamp <= end_epoch:
                selected.append({"multiplier": value, "event_epoch": stamp})
        except (AttributeError, TypeError, ValueError, OverflowError):
            continue
    selected.sort(key=lambda item: item["event_epoch"])
    flags = [classify_live_loss(item["multiplier"]) for item in selected]
    count = len(selected)
    below_199 = sum(flag["below_1_99"] for flag in flags)
    below_200 = sum(flag["below_2_00"] for flag in flags)

    def streak_for(key):
        current = maximum = 0
        for flag in flags:
            if flag[key]:
                current += 1
                maximum = max(maximum, current)
            else:
                current = 0
        return current, maximum

    trailing_199, max_199 = streak_for("below_1_99")
    trailing_200, max_200 = streak_for("below_2_00")
    return {
        "round_count": count,
        "below_1_99_count": below_199,
        "below_2_00_count": below_200,
        "below_1_99_ratio": round(below_199 / count, 4) if count else 0.0,
        "below_2_00_ratio": round(below_200 / count, 4) if count else 0.0,
        "trailing_streak_below_1_99": trailing_199,
        "trailing_streak_below_2_00": trailing_200,
        "max_streak_below_1_99": max_199,
        "max_streak_below_2_00": max_200,
        "last_round_epoch": selected[-1]["event_epoch"] if selected else None,
    }

# ================== PARAMÈTRES MOTIFS (globaux, fallback) ==================
DEFAULT_SEQ_WEIGHTS = {L: round(1.0 / 11, 6) for L in range(5, 16)}
DEFAULT_PATTERN_THRESHOLD = 0.55
TARGET_RANGES = {"grosse": (2.0, 30.0), "ultra": (5.0, 100.0), "2X-10X": (2.0, 10.0)}

# ================== AI STATE ==================
def _default_mode_state():
    return {"SEQ_WEIGHTS": dict(DEFAULT_SEQ_WEIGHTS), "PATTERN_THRESHOLD": 0.55, "minute_offset_base": 2}

def _normalize_ai_state(s, default):
    if "SEQ_WEIGHTS" in s:
        s["SEQ_WEIGHTS"] = {int(k): v for k, v in s["SEQ_WEIGHTS"].items()}
    else:
        s["SEQ_WEIGHTS"] = default["SEQ_WEIGHTS"]
    if "PATTERN_THRESHOLD" not in s:
        s["PATTERN_THRESHOLD"] = default["PATTERN_THRESHOLD"]
    if "LEARNING_RATE" not in s:
        s["LEARNING_RATE"] = default["LEARNING_RATE"]
    if "modes" not in s:
        s["modes"] = {m: _default_mode_state() for m in MODES}
    else:
        for m in MODES:
            if m not in s["modes"]:
                s["modes"][m] = _default_mode_state()
            else:
                ms = s["modes"][m]
                if "SEQ_WEIGHTS" in ms:
                    ms["SEQ_WEIGHTS"] = {int(k): v for k, v in ms["SEQ_WEIGHTS"].items()}
                else:
                    ms["SEQ_WEIGHTS"] = {5: 0.30, 10: 0.35, 15: 0.35}
                if "PATTERN_THRESHOLD" not in ms:
                    ms["PATTERN_THRESHOLD"] = 0.55
                if "minute_offset_base" not in ms:
                    ms["minute_offset_base"] = 2
    return s

def load_ai_state():
    default = {
        "SEQ_WEIGHTS": dict(DEFAULT_SEQ_WEIGHTS),
        "PATTERN_THRESHOLD": 0.55,
        "LEARNING_RATE": 0.12,
        "modes": {m: _default_mode_state() for m in MODES}
    }
    try:
        with _db_lock:
            with _get_db() as conn:
                row = conn.execute("SELECT value_json FROM ai_state WHERE key='state'").fetchone()
        if row:
            s = json.loads(row["value_json"])
            s = _normalize_ai_state(s, default)
            # Ensure seq 20 is present in all SEQ_WEIGHTS after normalization
            if "SEQ_WEIGHTS" in s:
                for L in SEQ_LENGTHS:
                    s["SEQ_WEIGHTS"].setdefault(L, DEFAULT_SEQ_WEIGHTS.get(L, 1.0 / 11))
            for m in MODES:
                ms = s.get("modes", {}).get(m, {})
                if "SEQ_WEIGHTS" in ms:
                    for L in SEQ_LENGTHS:
                        ms["SEQ_WEIGHTS"].setdefault(L, DEFAULT_SEQ_WEIGHTS.get(L, 1.0 / 11))
            return s
    except Exception as e:
        logging.error(f"load_ai_state DB error: {e}")
    return default

def save_ai_state(state):
    try:
        import copy
        sc = copy.deepcopy(state)
        if "SEQ_WEIGHTS" in sc:
            sc["SEQ_WEIGHTS"] = {str(k): v for k, v in sc["SEQ_WEIGHTS"].items()}
        for m in MODES:
            if m in sc.get("modes", {}):
                ms = sc["modes"][m]
                if "SEQ_WEIGHTS" in ms:
                    ms["SEQ_WEIGHTS"] = {str(k): v for k, v in ms["SEQ_WEIGHTS"].items()}
        with _db_lock:
            with _get_db() as conn:
                conn.execute(
                    "INSERT OR REPLACE INTO ai_state (key, value_json) VALUES (?, ?)",
                    ("state", json.dumps(sc))
                )
    except Exception as e:
        logging.error(f"save_ai_state error: {e}")

def get_mode_weights(mode):
    ms = _ai_state.get("modes", {}).get(mode, _default_mode_state())
    return ms.get("SEQ_WEIGHTS", dict(DEFAULT_SEQ_WEIGHTS))

def get_mode_threshold(mode):
    ms = _ai_state.get("modes", {}).get(mode, _default_mode_state())
    return ms.get("PATTERN_THRESHOLD", 0.55)

def get_mode_minute_offset_base(mode):
    ms = _ai_state.get("modes", {}).get(mode, _default_mode_state())
    return ms.get("minute_offset_base", 2)

# ================== MÉMOIRE DE MOTIFS (par mode) ==================
def _empty_mode_memory():
    return {
        "gains": {L: [] for L in SEQ_LENGTHS},
        "pertes": {L: [] for L in SEQ_LENGTHS},
        "moins1": [],
        "plus1": []
    }

def _migrate_pattern_memory(raw):
    if not isinstance(raw, dict):
        return {m: _empty_mode_memory() for m in MODES}
    migration_modes = list(MODES) + (["2X-5X"] if "2X-5X" in raw else [])
    if any(m in raw for m in migration_modes):
        result = {}
        for m in migration_modes:
            if m in raw:
                mm = raw[m]
                entry = _empty_mode_memory()
                for key in ("gains", "pertes"):
                    if isinstance(mm.get(key), dict):
                        for k, v in mm[key].items():
                            entry[key][int(k)] = v
                    elif isinstance(mm.get(key), list):
                        entry[key][5] = mm[key]
                entry["moins1"] = mm.get("moins1", [])
                entry["plus1"] = mm.get("plus1", [])
                result[m] = entry
            else:
                result[m] = _empty_mode_memory()
        return result
    if "gains" in raw or "pertes" in raw:
        base = _empty_mode_memory()
        for key in ("gains", "pertes"):
            if isinstance(raw.get(key), dict):
                for k, v in raw[key].items():
                    base[key][int(k)] = v
            elif isinstance(raw.get(key), list):
                base[key][5] = raw[key]
        return {m: (base if m == "grosse" else _empty_mode_memory()) for m in MODES}
    return {m: _empty_mode_memory() for m in MODES}

def _load_pattern_memory_from_db():
    result = {m: _empty_mode_memory() for m in MODES}
    try:
        with _db_lock:
            with _get_db() as conn:
                rows = conn.execute(
                    "SELECT mode, seq_type, seq_length, data_json FROM pattern_sequences"
                ).fetchall()
        for row in rows:
            mode = row["mode"]
            if mode not in result:
                result[mode] = _empty_mode_memory()
            seq_type = row["seq_type"]
            data = json.loads(row["data_json"])
            if seq_type in ("gains", "pertes"):
                L = int(row["seq_length"])
                if L not in result[mode][seq_type]:
                    result[mode][seq_type][L] = []
                result[mode][seq_type][L].append(data)
            elif seq_type in ("moins1", "plus1"):
                result[mode][seq_type].append(data)
    except Exception as e:
        logging.error(f"_load_pattern_memory_from_db error: {e}")
    return result

def _ensure_mode_memory(mode):
    if mode not in pattern_memory:
        pattern_memory[mode] = _empty_mode_memory()
    for key in ("gains", "pertes"):
        if not isinstance(pattern_memory[mode].get(key), dict):
            pattern_memory[mode][key] = {L: [] for L in SEQ_LENGTHS}
        for L in SEQ_LENGTHS:
            if L not in pattern_memory[mode][key]:
                pattern_memory[mode][key][L] = []
    for key in ("moins1", "plus1"):
        if key not in pattern_memory[mode]:
            pattern_memory[mode][key] = []

# ================== HISTORIQUE UTILISATEUR ==================
def _empty_user_history():
    return {"gains": 0, "pertes": 0, "cotes": [], "mode_cotes": {m: [] for m in MODES}, "feedback": [], "records": []}

def _migrate_user_history(raw):
    if not isinstance(raw, dict):
        return {}
    result = {}
    for cid, h in raw.items():
        if not isinstance(h, dict):
            result[cid] = _empty_user_history()
            continue
        entry = _empty_user_history()
        entry["gains"] = h.get("gains", 0)
        entry["pertes"] = h.get("pertes", 0)
        entry["cotes"] = h.get("cotes", [])
        entry["mode_cotes"] = h.get("mode_cotes", {m: [] for m in MODES})
        entry["feedback"] = h.get("feedback", [])
        entry["records"] = h.get("records", [])
        result[cid] = entry
    return result

def _load_user_history_from_db():
    result = {}
    try:
        with _db_lock:
            with _get_db() as conn:
                users = conn.execute(
                    "SELECT chat_id, gains, pertes, cotes_json, feedback_json FROM users"
                ).fetchall()
                records_all = conn.execute(
                    "SELECT id, chat_id, timestamp, mode, target, outcome, max_cote, target_hit, sequence_json, prediction_id, max_cote_time, prediction_context_json FROM prediction_records ORDER BY id"
                ).fetchall()
                mode_rows = conn.execute("SELECT chat_id, mode, cotes_json FROM user_mode_data").fetchall()
        by_cid = {}
        for r in records_all:
            cid = str(r["chat_id"])
            by_cid.setdefault(cid, []).append({
                "_db_id": r["id"],
                "timestamp": r["timestamp"],
                "prediction_id": r["prediction_id"],
                "mode": r["mode"],
                "target": r["target"],
                "outcome": r["outcome"],
                "max_cote": r["max_cote"],
                "target_hit": (bool(r["target_hit"]) if r["target_hit"] is not None else None),
                "max_cote_time": r["max_cote_time"],
                "sequence": json.loads(r["sequence_json"] or "[]"),
                "prediction_context": json.loads(r["prediction_context_json"] or "{}"),
                "operational_threshold": json.loads(r["prediction_context_json"] or "{}").get("operational_threshold"),
                "assurance": json.loads(r["prediction_context_json"] or "{}").get("assurance"),
                "fiabilite": json.loads(r["prediction_context_json"] or "{}").get("reliability"),
                "pertinence": json.loads(r["prediction_context_json"] or "{}").get("pertinence"),
                "window_size": json.loads(r["prediction_context_json"] or "{}").get("window_size"),
                "calculation_count": json.loads(r["prediction_context_json"] or "{}").get("calculation_count"),
                "raw_selected": json.loads(r["prediction_context_json"] or "{}").get("raw_selected", []),
            })
        mode_cotes_by_user = {}
        for mr in mode_rows:
            mode_cotes_by_user.setdefault(str(mr["chat_id"]), {})[mr["mode"]] = json.loads(mr["cotes_json"] or "[]")
        user_rows = {str(row["chat_id"]): row for row in users}
        all_cids = set(user_rows) | set(by_cid) | set(mode_cotes_by_user)
        for cid in all_cids:
            row = user_rows.get(cid)
            result[cid] = {
                "gains": row["gains"] if row else 0,
                "pertes": row["pertes"] if row else 0,
                "cotes": json.loads(row["cotes_json"] or "[]") if row else [],
                "mode_cotes": dict(mode_cotes_by_user.get(cid, {})),
                "feedback": json.loads(row["feedback_json"] or "[]") if row else [],
                "records": by_cid.get(cid, []),
            }
    except Exception as e:
        logging.error(f"_load_user_history_from_db error: {e}")
    return result

def get_user_history(cid):
    cid = str(cid)
    if cid not in user_history:
        user_history[cid] = _empty_user_history()
    h = user_history[cid]
    if "records" not in h:
        h["records"] = []
    return h

def save_user_history():
    """Sauvegarde sans effacer les colonnes historiques additionnelles des anciennes versions."""
    try:
        with _db_lock:
            with _get_db() as conn:
                for cid, h in user_history.items():
                    conn.execute(
                        "INSERT OR REPLACE INTO users (chat_id, gains, pertes, cotes_json, feedback_json) VALUES (?,?,?,?,?)",
                        (str(cid), h.get("gains", 0), h.get("pertes", 0),
                         json.dumps(h.get("cotes", [])), json.dumps(h.get("feedback", [])))
                    )
                    for mode in MODES:
                        conn.execute(
                            "INSERT OR REPLACE INTO user_mode_data(chat_id,mode,cotes_json) VALUES(?,?,?)",
                            (str(cid), mode, json.dumps(h.get("mode_cotes", {}).get(mode, [])))
                        )
                    for r in h.get("records", []):
                        values = (
                            r.get("timestamp"), r.get("mode"), r.get("target"),
                            r.get("outcome", "pending"), r.get("max_cote"),
                            json.dumps(r.get("sequence", [])), r.get("prediction_id"),
                            r.get("max_cote_time"), json.dumps(r.get("prediction_context", {})),
                            (1 if r.get("target_hit") is True else (0 if r.get("target_hit") is False else None))
                        )
                        db_id = r.get("_db_id")
                        updated = 0
                        if db_id is not None:
                            cur = conn.execute(
                                "UPDATE prediction_records SET timestamp=?, mode=?, target=?, outcome=?, max_cote=?, sequence_json=?, prediction_id=?, max_cote_time=?, prediction_context_json=?, target_hit=? WHERE id=? AND chat_id=?",
                                values + (int(db_id), str(cid))
                            )
                            updated = cur.rowcount
                        if not updated:
                            cur = conn.execute(
                                "INSERT INTO prediction_records (chat_id, timestamp, mode, target, outcome, max_cote, sequence_json, prediction_id, max_cote_time, prediction_context_json, target_hit) VALUES (?,?,?,?,?,?,?,?,?,?,?)",
                                (str(cid),) + values
                            )
                            r["_db_id"] = cur.lastrowid
    except Exception as e:
        logging.error(f"save_user_history: {e}")

def save_pattern_memory():
    try:
        with _db_lock:
            with _get_db() as conn:
                for mode, mem in pattern_memory.items():
                    conn.execute("DELETE FROM pattern_sequences WHERE mode=?", (mode,))
                    for seq_type in ("gains", "pertes"):
                        for L, seqs in mem[seq_type].items():
                            for seq in seqs:
                                conn.execute(
                                    "INSERT INTO pattern_sequences (mode, seq_type, seq_length, data_json) VALUES (?,?,?,?)",
                                    (mode, seq_type, int(L), json.dumps(seq))
                                )
                    for seq_type in ("moins1", "plus1"):
                        for entry in mem.get(seq_type, []):
                            conn.execute(
                                "INSERT INTO pattern_sequences (mode, seq_type, seq_length, data_json) VALUES (?,?,?,?)",
                                (mode, seq_type, None, json.dumps(entry))
                            )
    except Exception as e:
        logging.error(f"save_pattern_memory: {e}")

# ================== MIGRATION FROM FILES (runs once on first boot) ==================
LEGACY_MEMORY_ARCHIVE_STATUS = archive_legacy_memory_files()
_migrate_from_files()
LEGACY_ARCHIVE_STATUS = import_legacy_json_archive_if_present()
_ai_state = load_ai_state()
pattern_memory = _load_pattern_memory_from_db()
for _m in MODES:
    _ensure_mode_memory(_m)
user_history = _load_user_history_from_db()
if "retrained_feedback_counts" not in _ai_state:
    _ai_state["retrained_feedback_counts"] = {m: 0 for m in MODES}
    save_ai_state(_ai_state)

# ================== STATE PAR UTILISATEUR ==================
user_mode = {}

# ================== UI ==================
def main_keyboard():
    markup = ReplyKeyboardMarkup(resize_keyboard=True)
    markup.row(KeyboardButton("📈 Grosse Côte"), KeyboardButton("🔮 Ultra Grosse Côte"))
    markup.row(KeyboardButton("🎯 2X-10X"), KeyboardButton("📜 Historique"))
    markup.row(KeyboardButton("📊 Stats"), KeyboardButton("🔄 Réentraînement IA"))
    return markup

# ================== UTILITAIRES ==================
def delete_after(msg_obj, delay):
    threading.Timer(delay, lambda: safe_delete(msg_obj)).start()

def safe_delete(msg_obj):
    try:
        bot.delete_message(msg_obj.chat.id, msg_obj.message_id)
    except Exception:
        pass

# ================== FILTRAGE DES COTES PAR MODE ==================
def _filter_cotes(cotes, mode):
    """Valeurs de calcul ordinaires : 1x à moins de 10x. Les >=10x restent en métadonnées brutes."""
    clean = []
    for value in cotes:
        try:
            number = float(value)
        except (TypeError, ValueError):
            continue
        if 1.0 <= number < 10.0:
            clean.append(number)
    return clean


# ================== FILTRE ULTRA ==================
def filtre_ultra(calculation_cotes, raw_selected=None):
    """Filtre de prudence Ultra; les événements >=10x restent hors des calculs ordinaires."""
    if not calculation_cotes:
        return False, "👁️ Observation Ultra — aucune valeur ordinaire exploitable."
    if len(calculation_cotes) < 5:
        return True, "⚠️ Estimation Ultra provisoire : moins de cinq valeurs ordinaires; preuve faible."
    sample = np.asarray(calculation_cotes[:20], dtype=float)
    moyenne = float(np.mean(sample))
    ecart = float(np.std(sample))
    if moyenne > 3.0 or ecart > 2.5:
        return True, "⚠️ Ultra disponible, mais contexte volatil : estimation non calibrée."
    return True, "Analyse Ultra disponible; calibration historique requise pour confirmer le niveau de preuve."


# ================== MARKOV MULTI-ORDRE ==================
def markov_predict(last, order=2):
    """Markov compatible avec une séquence newest-first (index 0 = plus récent)."""
    if len(last) < order + 1:
        return float(np.mean(last)) if last else 1.5
    transitions = {}
    for i in range(len(last) - order, 0, -1):
        key = tuple(round(last[j], 1) for j in range(i + order - 1, i - 1, -1))
        nxt = last[i - 1]
        transitions.setdefault(key, []).append(nxt)
    current_key = tuple(round(x, 1) for x in reversed(last[:order]))
    if current_key in transitions:
        return float(np.mean(transitions[current_key]))
    return float(np.mean(last[:5])) if len(last) >= 5 else float(np.mean(last))


def markov_order_predict(sequence, order):
    """Markov d'ordre N pour une séquence newest-first."""
    if len(sequence) < order + 1:
        return (float(np.mean(sequence[:5])) if len(sequence) >= 5 else float(np.mean(sequence)) if sequence else 1.5), 0.0
    transitions = {}
    for i in range(len(sequence) - order, 0, -1):
        key = tuple(round(sequence[j], 1) for j in range(i + order - 1, i - 1, -1))
        transitions.setdefault(key, []).append(sequence[i - 1])
    current_key = tuple(round(x, 1) for x in reversed(sequence[:order]))
    if current_key in transitions:
        matches = transitions[current_key]
        # Confiance rétrécie : une correspondance unique ne doit pas peser
        # autant qu'une transition répétée et réellement observée.
        confidence = float(len(matches) / (len(matches) + 3.0))
        return float(np.mean(matches)), confidence
    return (float(np.mean(sequence[:5])) if len(sequence) >= 5 else float(np.mean(sequence))), 0.0


def weighted_markov_predict(sequence):
    """Combine les ordres 1, 2 et 3 avec la chronologie newest-first."""
    predictions = [markov_order_predict(sequence, o) for o in (1, 2, 3)]
    total_weight = sum(conf for _, conf in predictions)
    if total_weight == 0:
        return float(np.mean(sequence[:10])) if len(sequence) >= 10 else float(np.mean(sequence)) if sequence else None
    return sum(pred * conf for pred, conf in predictions) / total_weight


def multi_markov_predict(last):
    """Alias pour compatibilité — délègue à weighted_markov_predict."""
    return weighted_markov_predict(last)

# ================== BAYES ADAPTATIF ==================
def bayes_predict(last, dynamic_threshold):
    """Fréquence lissée Beta-Binomiale; ce n'est pas une probabilité calibrée du jeu."""
    if not last:
        return 0.5
    above = sum(1 for x in last if float(x) > float(dynamic_threshold))
    # Prior Jeffreys Beta(0.5, 0.5), pour éviter 0%/100% sur petit échantillon.
    return round((above + 0.5) / (len(last) + 1.0), 4)

# ================== ADVANCED AI ENGINE ==================

def entropy_score(arr):
    """Shannon entropy normalisée à [0,1]."""
    try:
        arr = np.array(arr)
        if len(arr) < 2:
            return 0.0
        counts, _ = np.histogram(arr, bins=10)
        probs = counts / (counts.sum() + 1e-9)
        probs = probs[probs > 0]
        raw = float(-np.sum(probs * np.log(probs + 1e-9)))
        return min(1.0, raw / math.log(10 + 1e-9))
    except Exception:
        # Valeur de secours interne uniquement pour une anomalie de calcul;
        # elle n'est jamais exposée comme une probabilité ou un indicateur.
        return 0.5

def extract_features(cotes):
    """Features sur les tours newest-first; tendance positive = hausse vers le présent."""
    arr = np.asarray(cotes[:20], dtype=float)
    if len(arr) == 0:
        return {"mean": 1.5, "std": 0.5, "volatility": 0.3, "low_ratio": 0.5,
                "high_ratio": 0.0, "entropy": 0.5, "trend": 0.0, "momentum": 0.0}
    mean = float(np.mean(arr))
    std = float(np.std(arr))
    volatility = std / (mean + 1e-6)
    low_ratio = float(np.sum(arr < 2.0) / len(arr))
    high_ratio = float(np.sum((arr >= 5.0) & (arr < 10.0)) / len(arr))
    entropy = entropy_score(arr.tolist())
    # x=0 est le plus récent; x négatif représente le passé.
    trend = float(np.polyfit(-np.arange(len(arr)), arr, 1)[0]) if len(arr) >= 2 else 0.0
    momentum = float(np.mean(arr[:-1] - arr[1:])) if len(arr) >= 2 else 0.0
    q10, q25, q50, q75, q90 = np.quantile(arr, [0.10, 0.25, 0.50, 0.75, 0.90])
    return {
        "mean": round(mean, 3), "std": round(std, 3),
        "median": round(float(q50), 3), "q10": round(float(q10), 3),
        "q25": round(float(q25), 3), "q75": round(float(q75), 3),
        "q90": round(float(q90), 3), "iqr": round(float(q75-q25), 3),
        "p_ge_2": round(float(np.mean(arr >= 2.0)), 3),
        "p_ge_5": round(float(np.mean(arr >= 5.0)), 3),
        "volatility": round(volatility, 3), "low_ratio": round(low_ratio, 3),
        "high_ratio": round(high_ratio, 3), "entropy": round(entropy, 3),
        "trend": round(trend, 4), "momentum": round(momentum, 4)
    }


# -------- Global advanced AI structures --------
PATTERN_MEMORY_ADV = {}     # key -> {wins, losses, avg_max, avg_delay, confidence, last_seen}
TIMING_MEMORY = {"early": 0, "late": 0, "ontime": 0}
FALSE_SPIKES = []
MODULE_STATS = {
    "urgency": {"wins": 0, "losses": 0},
    "stability": {"wins": 0, "losses": 0},
    "pattern": {"wins": 0, "losses": 0},
    "markov": {"wins": 0, "losses": 0},
    "bays": {"wins": 0, "losses": 0}
}
AI_DYNAMIC_WEIGHTS = {
    "urgency": 0.50,
    "stability": 0.20,
    "pattern": 0.15,
    "markov": 0.10,
    "bays": 0.05
}
ERROR_LOG = []
LEARNING_LOG = []
DELAY_MEMORY = {}           # f"{context}_{pattern_key}" -> {"avg_delay": float, "count": int}
CALIBRATION_MEMORY = []     # ratio target/real_max pour calibration automatique
ERROR_CORRECTION = {        # corrections d'erreurs systématiques
    "overestimate": [],
    "underestimate": []
}


def _default_advanced_mode_state():
    return {
        "TIMING_MEMORY": {"early": 0, "late": 0, "ontime": 0},
        "FALSE_SPIKES": [],
        "MODULE_STATS": {k: {"wins": 0, "losses": 0} for k in ("urgency", "stability", "pattern", "markov", "bays")},
        "AI_DYNAMIC_WEIGHTS": dict(AI_DYNAMIC_WEIGHTS),
        "CALIBRATION_MEMORY": [],
        "ERROR_CORRECTION": {"overestimate": [], "underestimate": []}
    }

MODE_ADVANCED_STATE = {m: _default_advanced_mode_state() for m in MODES}

def get_mode_advanced_state(mode):
    if mode not in MODE_ADVANCED_STATE:
        MODE_ADVANCED_STATE[mode] = _default_advanced_mode_state()
    return MODE_ADVANCED_STATE[mode]
_CLUSTER_MODEL = None
_CLUSTER_FEATURES_BUFFER = []
_CLUSTER_NAMES = {0: "CALM", 1: "COMPRESSED", 2: "VOLATILE", 3: "EXPLOSIVE"}
LAST_PREDICTIONS = {}       # cid -> last prediction context dict; "preview" -> lightweight context for timing
MINIAPP_PREDICTION_JOBS = {}
MINIAPP_PREDICTION_JOBS_LOCK = threading.Lock()
MINIAPP_PREDICTION_WORKER_SEMAPHORE = threading.BoundedSemaphore(4)

# -------- Delay prediction engine --------
DELAY_X = deque(maxlen=5000)
DELAY_Y = deque(maxlen=5000)
DELAY_CONTEXT_STATS = {}
PLUS_MINUS_MEMORY = {"minus1": [], "plus1": [], "ontime": []}

CONTEXTS = ["CALM", "COMPRESSED", "VOLATILE", "EXPLOSIVE", "POST_SPIKE", "NORMAL"]
pattern_memory_context = {
    ctx: {
        "earnings": {},
        "losses": {},
        "last_seen": {},
        "confidence": {},
        "delay_avg": {},
        "delay_count": {},
        "delay_history": {}
    }
    for ctx in CONTEXTS
}

def load_advanced_ai():
    global PATTERN_MEMORY_ADV, TIMING_MEMORY, FALSE_SPIKES, MODULE_STATS
    global AI_DYNAMIC_WEIGHTS, ERROR_LOG, LEARNING_LOG, DELAY_CONTEXT_STATS, PLUS_MINUS_MEMORY
    global DELAY_MEMORY, CALIBRATION_MEMORY, ERROR_CORRECTION
    try:
        with _db_lock:
            with _get_db() as conn:
                row = conn.execute("SELECT value_json FROM ai_state WHERE key='advanced_ai'").fetchone()
        if row:
            data = json.loads(row["value_json"])
            if isinstance(data.get("by_mode"), dict):
                for mode, saved in data["by_mode"].items():
                    if mode in MODES and isinstance(saved, dict):
                        MODE_ADVANCED_STATE[mode].update(saved)
            PATTERN_MEMORY_ADV.update(data.get("PATTERN_MEMORY_ADV", {}))
            TIMING_MEMORY.update(data.get("TIMING_MEMORY", {"early": 0, "late": 0, "ontime": 0}))
            MODULE_STATS.update(data.get("MODULE_STATS", {}))
            AI_DYNAMIC_WEIGHTS.update(data.get("AI_DYNAMIC_WEIGHTS", {}))
            for item in data.get("FALSE_SPIKES", []):
                FALSE_SPIKES.append(item)
            for item in data.get("ERROR_LOG", []):
                ERROR_LOG.append(item)
            for item in data.get("LEARNING_LOG", []):
                LEARNING_LOG.append(item)
            DELAY_X.extend(data.get("delay_x", []))
            DELAY_Y.extend(data.get("delay_y", []))
            DELAY_CONTEXT_STATS.update(data.get("delay_context", {}))
            PLUS_MINUS_MEMORY.update(data.get("plus_minus", {}))
            pmc = data.get("pattern_memory_context", {})
            for ctx in CONTEXTS:
                if ctx in pmc:
                    pattern_memory_context[ctx] = pmc[ctx]
            DELAY_MEMORY.update(data.get("delay_memory", {}))
            raw_cal = data.get("calibration_memory", [])
            # Sanitize: drop ratios outside [0.3, 3.0] — outlier wins (real_max >> target)
            # produced tiny ratios (0.06) that locked all future predictions to the ceiling.
            CALIBRATION_MEMORY.extend(r for r in raw_cal if 0.3 <= r <= 3.0)
            ec = data.get("error_correction", {})
            # Sanitize: drop extreme error values (|err| > 50) left by outlier-win sessions
            # where real_max was 100x+; those values skewed correction_bias to +30–40.
            over = [v for v in ec.get("overestimate", []) if abs(v) <= 50]
            under = [v for v in ec.get("underestimate", []) if abs(v) <= 50]
            ERROR_CORRECTION["overestimate"].extend(over)
            ERROR_CORRECTION["underestimate"].extend(under)
            # Les anciennes mémoires globales ne portaient pas le mode : les isoler dans Grosse Côte.
            # Dès qu'un état by_mode existe, il devient la seule source de vérité.
            if not isinstance(data.get("by_mode"), dict):
                legacy = MODE_ADVANCED_STATE["grosse"]
                legacy["TIMING_MEMORY"].update(TIMING_MEMORY)
                legacy["FALSE_SPIKES"].extend(FALSE_SPIKES[-200:])
                legacy["MODULE_STATS"].update(MODULE_STATS)
                legacy["AI_DYNAMIC_WEIGHTS"].update(AI_DYNAMIC_WEIGHTS)
                legacy["CALIBRATION_MEMORY"].extend(CALIBRATION_MEMORY[-200:])
                legacy["ERROR_CORRECTION"]["overestimate"].extend(ERROR_CORRECTION["overestimate"][-200:])
                legacy["ERROR_CORRECTION"]["underestimate"].extend(ERROR_CORRECTION["underestimate"][-200:])
            if CALIBRATION_MEMORY:
                cal_after = float(np.mean(CALIBRATION_MEMORY[-100:]))
                if not (0.70 < cal_after < 1.40):
                    logging.warning(f"[BOOT] calibration_factor={cal_after:.3f} hors plage → réinitialisation CALIBRATION_MEMORY")
                    CALIBRATION_MEMORY.clear()
    except Exception as e:
        logging.error(f"load_advanced_ai: {e}")

def save_advanced_ai():
    try:
        data = {
            "PATTERN_MEMORY_ADV": PATTERN_MEMORY_ADV,
            "by_mode": MODE_ADVANCED_STATE,
            "TIMING_MEMORY": TIMING_MEMORY,
            "FALSE_SPIKES": FALSE_SPIKES[-200:],
            "MODULE_STATS": MODULE_STATS,
            "AI_DYNAMIC_WEIGHTS": AI_DYNAMIC_WEIGHTS,
            "ERROR_LOG": ERROR_LOG[-200:],
            "LEARNING_LOG": LEARNING_LOG[-200:],
            "delay_x": list(DELAY_X),
            "delay_y": list(DELAY_Y),
            "delay_context": DELAY_CONTEXT_STATS,
            "plus_minus": PLUS_MINUS_MEMORY,
            "pattern_memory_context": pattern_memory_context,
            "delay_memory": DELAY_MEMORY,
            "calibration_memory": CALIBRATION_MEMORY[-200:],
            "error_correction": {
                "overestimate": ERROR_CORRECTION["overestimate"][-200:],
                "underestimate": ERROR_CORRECTION["underestimate"][-200:]
            }
        }
        with _db_lock:
            with _get_db() as conn:
                conn.execute(
                    "INSERT OR REPLACE INTO ai_state (key, value_json) VALUES (?, ?)",
                    ("advanced_ai", json.dumps(data))
                )
    except Exception as e:
        logging.error(f"save_advanced_ai: {e}")

load_advanced_ai()

def pattern_key_from_features(features, mode):
    """Génère une clé compacte depuis les features quantifiées + mode."""
    q = (
        round(features.get("mean", 0), 1),
        round(features.get("std", 0), 1),
        round(features.get("low_ratio", 0), 1),
        round(features.get("high_ratio", 0), 1),
        round(features.get("entropy", 0), 1),
        mode
    )
    return hashlib.md5(str(q).encode()).hexdigest()[:10]

def pattern_distance(a, b):
    """Distance absolue moyenne entre deux séquences (fuzzy similarity)."""
    try:
        n = min(len(a), len(b))
        if n == 0:
            return 1.0
        return float(np.mean(np.abs(np.array(a[-n:]) - np.array(b[-n:]))))
    except Exception:
        return 1.0

def pattern_success_rate(key, mode=None):
    """Taux lissé d'un motif, calculé seulement depuis des feedbacks V2 traçables."""
    if mode is None:
        return 0.5
    matches = [r for r in _traceable_feedback_records(mode)
               if r.get("target_hit") is not None
               and (r.get("prediction_context") or {}).get("pattern_key") == key]
    if len(matches) < 5:
        return 0.5
    wins = sum(1 for r in matches if r.get("target_hit") is True)
    return (wins + 1.0) / (len(matches) + 2.0)

def detect_drift(old_mean, new_mean):
    """Retourne True si la moyenne des cotes a dérivé de plus de 1.5."""
    return abs(old_mean - new_mean) > 1.5

def prune_pattern_memory():
    """Supprime les entrées de PATTERN_MEMORY_ADV non vues depuis 5 jours."""
    cutoff = time.time() - 86400 * 5
    to_delete = [k for k, v in list(PATTERN_MEMORY_ADV.items()) if v.get("last_seen", 0) < cutoff]
    for k in to_delete:
        del PATTERN_MEMORY_ADV[k]
    if to_delete:
        logging.info(f"[PRUNE] {len(to_delete)} pattern(s) anciens supprimés de PATTERN_MEMORY_ADV")

def explain_failure(data):
    """Analyse les causes racines d'une mauvaise prédiction."""
    reasons = []
    if data.get("entropy", 0) > 0.7:
        reasons.append("high entropy")
    if data.get("volatility", 0) > 4:
        reasons.append("unstable volatility")
    delay_real = data.get("delay_real")
    if delay_real is not None and delay_real > data.get("delay_pred", 0):
        reasons.append("delayed spike")
    if data.get("real_max", 0) < data.get("target", 0):
        reasons.append("overvaluation")
    if data.get("momentum", 0) < -0.5:
        reasons.append("negative momentum")
    if data.get("high_ratio", 0) > 0.2:
        reasons.append("spike-heavy sequence")
    loss_observation = data.get("live_loss_observation") or {}
    if loss_observation.get("verified"):
        if int(loss_observation.get("max_streak_below_1_99", 0) or 0) >= 3:
            reasons.append("low_cote_streak_during_prediction_window")
        elif int(loss_observation.get("below_1_99_count", 0) or 0) >= 3:
            reasons.append("multiple_low_cotes_during_prediction_window")
    return reasons if reasons else ["no obvious cause"]

# -------- Delay prediction functions --------
def compute_delay_seconds(start_time, end_time):
    """Calcule le délai en secondes entre deux heures HH:MM:SS (gère le passage minuit)."""
    try:
        fmt = "%H:%M:%S"
        t1 = datetime.datetime.strptime(start_time, fmt)
        t2 = datetime.datetime.strptime(end_time, fmt)
        sec = int((t2 - t1).total_seconds())
        if sec < 0:
            sec += 86400
        return sec
    except Exception:
        return 120

def parse_manual_feedback(text):
    """Parse '18.5x 12:25:31' → (18.5, '12:25:31') ou (val, None)."""
    parts = text.strip().split()
    try:
        val = float(parts[0].replace(",", ".").replace("x", "").replace("X", ""))
    except (ValueError, IndexError):
        return None, None
    time_str = parts[1] if len(parts) >= 2 else None
    if time_str and not re.match(r'^\d{2}:\d{2}:\d{2}$', time_str):
        time_str = None
    return val, time_str

def delay_features(prediction):
    """Extrait les features de délai depuis un dictionnaire de prédiction."""
    features = prediction.get("features", {})
    return {
        "pattern": prediction.get("pattern_key", ""),
        "context": prediction.get("context", ""),
        "mode": prediction.get("mode", "grosse"),
        "entropy": features.get("entropy", 0),
        "volatility": features.get("volatility", 0),
        "low_ratio": features.get("low_ratio", 0.5),
        "trend": features.get("trend", 0.0),
        "hour": now_wat().hour
    }

def learn_delay_model(prediction, delay_real):
    """Met à jour DELAY_X/Y et DELAY_CONTEXT_STATS. Filtre le bruit (0 < delay ≤ 600s)."""
    if delay_real <= 0 or delay_real > 600:
        return
    f = delay_features(prediction)
    DELAY_X.append(f)
    DELAY_Y.append(delay_real)
    key = f"{f['mode']}|{f['pattern']}|{f['context']}"
    DELAY_CONTEXT_STATS.setdefault(key, []).append(delay_real)
    if len(DELAY_CONTEXT_STATS[key]) > 100:
        DELAY_CONTEXT_STATS[key] = DELAY_CONTEXT_STATS[key][-100:]

def predict_delay_seconds(prediction):
    """Prédit le délai optimal en secondes pour une prédiction donnée."""
    f = delay_features(prediction)
    key = f"{f['mode']}|{f['pattern']}|{f['context']}"
    values = DELAY_CONTEXT_STATS.get(key, [])
    if not values:  # compatibilité avec les anciennes mémoires non séparées par mode
        values = DELAY_CONTEXT_STATS.get(f"{f['pattern']}|{f['context']}", [])
    if len(values) >= 5:
        avg = statistics.mean(values)
        if f["volatility"] > 2:
            avg += 12
        if f["entropy"] > 1.5:
            avg += 8
        return int(avg)
    # Fallback: pattern_memory_context (long memory)
    ctx = f["context"]
    mem = pattern_memory_context.get(ctx, {})
    learned = mem.get("delay_avg", {}).get(f["pattern"])
    if learned:
        return int(learned)
    return int(prediction.get("delay_pred", 120))

def build_prediction_window(prediction):
    """Retourne (early, target, late) sous forme HH:MM:SS basé sur le délai appris."""
    delay = predict_delay_seconds(prediction)
    try:
        start = datetime.datetime.strptime(prediction["time"], "%H:%M:%S")
    except Exception:
        start = datetime.datetime.now()
    target_t = start + datetime.timedelta(seconds=delay)
    early = target_t - datetime.timedelta(seconds=30)
    late = target_t + datetime.timedelta(seconds=30)
    return (
        early.strftime("%H:%M:%S"),
        target_t.strftime("%H:%M:%S"),
        late.strftime("%H:%M:%S")
    )

# -------- Utility: delay memory (per-pattern) --------
def learn_delay(pattern_key, delay_real):
    """Mémorise les délais via EMA (α=0.2) par clé context_pattern (anti-bruit 0-600s).
    Clé attendue: f'{context}_{pattern_key}' (ex: 'COMPRESSED_a1b2c3d4e5').
    Après ~20 feedbacks → amélioration perceptible. Après ~100 → très précis.
    """
    if not pattern_key or delay_real <= 0 or delay_real > 600:
        return
    rec = DELAY_MEMORY.setdefault(pattern_key, {"avg_delay": float(delay_real), "count": 0})
    rec["count"] += 1
    alpha = 0.2
    rec["avg_delay"] = round(alpha * delay_real + (1 - alpha) * rec["avg_delay"], 1)

def predict_delay(pattern_key):
    """Retourne le délai EMA appris pour cette clé, ou 120s si inconnu."""
    if not pattern_key:
        return 120
    rec = DELAY_MEMORY.get(pattern_key)
    if not rec:
        return 120
    return int(rec["avg_delay"])

# -------- Utility: validate feedback coherence --------
def select_operational_threshold(mode, target, assurance):
    """Seuil de sortie dynamique : le plus prudent entre cible et P20.

    Le seuil est toujours borné dans la plage du mode. Si le P20 n'est pas
    disponible, la cible candidate sert de repli explicite (expérimental).
    Cette règle ne transforme jamais une estimation non confirmée en garantie.
    """
    minimum, maximum = TARGET_RANGES.get(mode, (2.0, 30.0))
    try:
        candidate = float(target)
    except (TypeError, ValueError):
        return None, "unavailable_invalid_target"
    if not math.isfinite(candidate):
        return None, "unavailable_invalid_target"
    basis = "target_candidate_fallback"
    try:
        p20 = float(assurance) if assurance is not None else None
        if p20 is not None and math.isfinite(p20):
            candidate = min(candidate, p20)
            basis = "min_target_and_assurance_p20"
    except (TypeError, ValueError):
        pass
    return round(max(minimum, min(maximum, candidate)), 2), basis


def validate_feedback(operational_threshold, real_max, feedback):
    """Gain/perte est validé contre le seuil opérationnel dynamique enregistré."""
    threshold = float(operational_threshold or 0)
    actual = float(real_max or 0)
    if feedback == "gain" and actual < threshold:
        return False
    if feedback in ("loss", "perte") and actual >= threshold:
        return False
    return True


# -------- Utility: auto-learned score weights --------
def update_ai_weights(mode="grosse"):
    """Recalcule les poids adaptatifs sans mélanger les modes."""
    state = get_mode_advanced_state(mode)
    weights = state["AI_DYNAMIC_WEIGHTS"]
    for key, value in {"trend": 0.08, "momentum": 0.05, "history": 0.04, "hour": 0.03}.items():
        weights.setdefault(key, value)
        state["MODULE_STATS"].setdefault(key, {"wins": 0, "losses": 0})
    rates = {}
    for key, stats in state["MODULE_STATS"].items():
        total = stats["wins"] + stats["losses"]
        rates[key] = stats["wins"] / total if total > 0 else weights.get(key, 0.1)
    total_rate = sum(rates.values())
    if total_rate > 0:
        for key in weights:
            if key in rates:
                weights[key] = round(rates[key] / total_rate, 3)

# -------- Utility: calibration factor --------
def calibration_factor(mode="grosse"):
    """Facteur robuste dérivé uniquement des prédictions V2 vérifiables."""
    records = _traceable_feedback_records(mode)
    if len(records) < 20:
        return 1.0
    ratios = []
    for rec in records[-100:]:
        try:
            actual = float(rec["max_cote"]); target = float(rec["target"])
            if actual > 0 and target > 0 and actual < target * 3.0:
                ratios.append(max(0.3, min(3.0, target / actual)))
        except (KeyError, TypeError, ValueError):
            continue
    return float(np.median(ratios)) if len(ratios) >= 20 else 1.0

# -------- Utility: systematic error correction --------
def correction_bias(mode="grosse"):
    """Biais médian des erreurs réelles, seulement après 20 retours traçables."""
    records = _traceable_feedback_records(mode)
    if len(records) < 20:
        return 0.0
    errors = []
    for rec in records[-100:]:
        try:
            errors.append(float(rec["max_cote"]) - float(rec["target"]))
        except (KeyError, TypeError, ValueError):
            continue
    return float(np.median(errors)) if len(errors) >= 20 else 0.0

# -------- Utility: dynamic cap for ultra odds --------
def dynamic_ultra_cap(odds):
    """Plafond de prudence Ultra, borné à la plage métier 5x–100x."""
    min_target, max_target = TARGET_RANGES["ultra"]
    if len(odds) < 2:
        return max_target
    avg = float(np.mean(odds))
    std = float(np.std(odds))
    raw_cap = avg + 6.0 * std
    if not math.isfinite(raw_cap):
        return max_target
    return round(max(min_target, min(max_target, raw_cap)), 2)

# -------- Utility: automatic context clustering --------
def build_clusters():
    """Entraîne un modèle KMeans sur les features de contexte accumulées (≥50 points)."""
    global _CLUSTER_MODEL
    if len(_CLUSTER_FEATURES_BUFFER) < 50:
        return None
    try:
        X = np.array(_CLUSTER_FEATURES_BUFFER[-500:])
        model = KMeans(n_clusters=4, random_state=42, n_init=10)
        model.fit(X)
        _CLUSTER_MODEL = model
        return model
    except Exception as e:
        logging.warning(f"[CLUSTER] build_clusters: {e}")
        return None

def get_cluster_context(compression, entropy, volatility):
    """Retourne un label de contexte cluster si le modèle est disponible, sinon None."""
    global _CLUSTER_FEATURES_BUFFER, _CLUSTER_MODEL
    _CLUSTER_FEATURES_BUFFER.append([compression, entropy, volatility])
    if len(_CLUSTER_FEATURES_BUFFER) > 1000:
        _CLUSTER_FEATURES_BUFFER = _CLUSTER_FEATURES_BUFFER[-1000:]
    # Entraîner ou réentraîner périodiquement
    if len(_CLUSTER_FEATURES_BUFFER) % 100 == 0 or _CLUSTER_MODEL is None:
        build_clusters()
    if _CLUSTER_MODEL is not None:
        try:
            cid = int(_CLUSTER_MODEL.predict([[compression, entropy, volatility]])[0])
            return _CLUSTER_NAMES.get(cid, "NORMAL")
        except Exception:
            pass
    return None

def learn_from_feedback(prediction, real_max, delay_real, directional_outcome=None):
    """
    Pipeline d'apprentissage unique. Met à jour :
    - PATTERN_MEMORY_ADV (mémoire probabiliste)
    - TIMING_MEMORY (biais early/late/ontime avec garde ±45s)
    - DELAY_X/Y + DELAY_CONTEXT_STATS + DELAY_MEMORY (modèles de délai)
    - pattern_memory_context (mémoire longue par contexte)
    - MODULE_STATS + AI_DYNAMIC_WEIGHTS (poids adaptatifs auto-appris)
    - CALIBRATION_MEMORY + ERROR_CORRECTION (calibration + biais)
    - ERROR_LOG + LEARNING_LOG (analyse d'erreurs)
    - FALSE_SPIKES (faux pics)
    """
    if not prediction:
        return
    mode = prediction.get("mode", "grosse")
    mode_state = get_mode_advanced_state(mode)
    key = prediction.get("pattern_key", "")
    target = prediction.get("target", 0)
    delay_pred = prediction.get("delay_pred", 60)
    features = prediction.get("features", {})
    context = prediction.get("context", "NORMAL")
    # L'apprentissage des motifs de cible dépend exclusivement de l'atteinte de la cible.
    # Le feedback opérationnel Gain/Perte est un objectif distinct et ne peut pas le remplacer.
    won = float(real_max) >= float(target)

    # 1. Mémoire probabiliste des patterns
    if key:
        p = PATTERN_MEMORY_ADV.setdefault(key, {
            "mode": mode, "wins": 0, "losses": 0, "avg_max": 0.0,
            "avg_delay": 0.0, "confidence": 0.5, "last_seen": 0
        })
        if won:
            p["wins"] += 1
        else:
            p["losses"] += 1
        total = p["wins"] + p["losses"]
        if delay_real is not None:
            p["avg_delay"] = (p["avg_delay"] * (total - 1) + delay_real) / total
            learn_delay(f"{mode}|{context}_{key}", delay_real)
        p["avg_max"] = (p["avg_max"] * (total - 1) + real_max) / total
        p["confidence"] = p["wins"] / max(total, 1)
        p["last_seen"] = time.time()

    # 2–3. Timing appris uniquement quand l'heure observée permet un délai fiable.
    if delay_real is not None:
        timing = mode_state["TIMING_MEMORY"]
        if delay_real < delay_pred - 45:
            timing["early"] += 1
        elif delay_real > delay_pred + 45:
            timing["late"] += 1
        else:
            timing["ontime"] = timing.get("ontime", 0) + 1
        learn_delay_model(prediction, delay_real)

    # 4. Mémoire longue par contexte (pattern_memory_context)
    if context in pattern_memory_context and key:
        ctx_mem = pattern_memory_context[context]
        if won:
            ctx_mem["earnings"][key] = ctx_mem["earnings"].get(key, 0) + 1
        else:
            ctx_mem["losses"][key] = ctx_mem["losses"].get(key, 0) + 1
        ctx_mem["last_seen"][key] = time.time()
        total_ctx = ctx_mem["earnings"].get(key, 0) + ctx_mem["losses"].get(key, 0)
        ctx_mem["confidence"][key] = ctx_mem["earnings"].get(key, 0) / max(total_ctx, 1)
        # Mise à jour de la moyenne des délais
        if delay_real is not None:
            prev_avg = ctx_mem["delay_avg"].get(key, float(delay_real))
            prev_count = ctx_mem["delay_count"].get(key, 0)
            new_count = prev_count + 1
            ctx_mem["delay_avg"][key] = (prev_avg * prev_count + delay_real) / new_count
            ctx_mem["delay_count"][key] = new_count
            hist = ctx_mem["delay_history"].setdefault(key, [])
            hist.append(delay_real)
            if len(hist) > 50:
                ctx_mem["delay_history"][key] = hist[-50:]

    # 5. Les anciens poids adaptatifs sont conservés sans être réécrits ici.
    # Un signal continu comparé à 0.5 n'est pas une probabilité calibrée; son
    # réentraînement automatique serait une fuite de cible et peut inverser les poids.

    # 6. Journal d'erreurs + analyse des causes
    diff = real_max - target
    error_type = "overestimate" if diff < 0 else "underestimate"
    ERROR_LOG.append({
        "time": prediction.get("time", ""),
        "mode": mode,
        "type": error_type,
        "diff": round(diff, 3),
        "predicted": target,
        "real": real_max,
        "delay_pred": delay_pred,
        "delay_real": delay_real,
        "context": context,
        "entropy": features.get("entropy", 0),
        "volatility": features.get("volatility", 0),
        "momentum": features.get("momentum", 0)
    })
    reasons = []
    assurance_value = prediction.get("assurance")
    reliability_value = prediction.get("reliability")
    missed_assurance = assurance_value is not None and real_max < float(assurance_value)
    missed_reliability = reliability_value is not None and real_max < float(reliability_value)
    if missed_assurance:
        reasons.append("did_not_reach_assurance")
    if missed_reliability:
        reasons.append("did_not_reach_reliability")
    reasons.extend(explain_failure({
        **features,
        "target": target,
        "real_max": real_max,
        "delay_pred": delay_pred,
        "delay_real": delay_real,
        "live_loss_observation": prediction.get("live_loss_observation", {})
    }))
    LEARNING_LOG.append({
        "time": prediction.get("time", ""),
        "real": real_max,
        "target": target,
        "reasons": reasons
    })

    # 6b. Mémoire de calibration (suivi biais systématique target/real)
    # On exclut les victoires "écrasantes" (real_max > 3x target) : elles ne reflètent pas
    # une erreur de prédiction — le round a simplement explosé au-delà. Les inclure
    # fausserait le facteur en le forçant vers 0 et pousserait toutes les futures
    # prédictions vers le plafond.
    if real_max > 0 and real_max < target * 3.0:
        ratio = round(min(3.0, max(0.3, target / max(real_max, 1e-6))), 4)
        calibration = mode_state["CALIBRATION_MEMORY"]
        calibration.append(ratio)
        if len(calibration) > 200:
            del calibration[:-200]

    # 6c. Mémoire de correction d'erreur
    # On plafonne l'erreur à ±target pour que les victoires à 100x+
    # n'injectent pas un biais de +100 qui verrouille la prédiction au plafond.
    raw_err = real_max - target
    err_val = round(max(-target, min(target, raw_err)), 2)
    errors = mode_state["ERROR_CORRECTION"]
    if raw_err < 0:
        errors["overestimate"].append(err_val)
        errors["overestimate"] = errors["overestimate"][-200:]
    else:
        errors["underestimate"].append(err_val)
        errors["underestimate"] = errors["underestimate"][-200:]

    # 7. Mémoire des faux pics
    spike_risk_val = prediction.get("spike_risk", 0)
    if len(prediction.get("sequence", []) or []) >= 5 and spike_risk_val > 0.6 and real_max < target * 0.5:
        mode_state["FALSE_SPIKES"].append({
            "mode": mode,
            "sequence": prediction.get("sequence", []),
            "compression": prediction.get("compression", 0),
            "pressure": prediction.get("pressure", 0),
            "entropy": features.get("entropy", 0),
            "real": real_max
        })

    # 8. Pruning périodique
    if len(PATTERN_MEMORY_ADV) > 500:
        prune_pattern_memory()

    save_advanced_ai()
    logging.info(
        f"[LEARN] real={real_max} target={target} won={won} context={context} "
        f"mode={mode} timing=E:{mode_state['TIMING_MEMORY'].get('early')}/L:{mode_state['TIMING_MEMORY'].get('late')}/O:{mode_state['TIMING_MEMORY'].get('ontime')} "
        f"reasons={reasons}"
    )

# ================== DÉTECTION MOTIFS PONDÉRÉE (par mode) ==================
def is_similar_pattern(new_cotes, saved_patterns, threshold):
    if not saved_patterns:
        return False, 0.0
    best = 1.0
    for pattern in saved_patterns:
        if len(pattern) != len(new_cotes):
            continue
        diff = np.linalg.norm(np.array(pattern) - np.array(new_cotes)) / len(new_cotes)
        if diff < best:
            best = diff
    if best < threshold:
        sim = max(0.0, min(1.0, 1.0 - (best / threshold)))
        return True, round(sim * 100, 1)
    return False, 0.0

def detect_patterns_weighted(last, mode):
    verified_records = [r for r in _traceable_feedback_records(mode) if r.get("target_hit") is not None]
    # Seuls les résultats de cible, jamais les gains au seuil opérationnel, alimentent ces motifs.
    if len(verified_records) >= RETRAIN_FEEDBACK_THRESHOLD:
        seq_weights = get_mode_weights(mode)
        threshold = get_mode_threshold(mode)
    else:
        seq_weights = dict(DEFAULT_SEQ_WEIGHTS)
        threshold = 0.55
    mm = _empty_mode_memory()
    for rec in verified_records:
        sequence = rec.get("sequence") or []
        target_hit = rec.get("target_hit")
        if target_hit is None:
            continue
        bucket = "gains" if target_hit is True else "pertes"
        for length in SEQ_LENGTHS:
            if len(sequence) >= length:
                mm[bucket][length].append(list(reversed(sequence[:length])))
    for bucket in ("gains", "pertes"):
        for length in SEQ_LENGTHS:
            mm[bucket][length] = mm[bucket][length][-MAX_PATTERNS:]

    raw_gain = 0.0
    raw_loss = 0.0
    details = {}
    max_possible_raw = sum(seq_weights.get(L, 0) * 2.0 for L in seq_weights.keys())

    for L in sorted(seq_weights.keys()):
        details[L] = {"available": False, "gain_match": False, "gain_sim": 0.0, "loss_match": False, "loss_sim": 0.0, "freq_gain": 0.0, "freq_loss": 0.0}
        if len(last) >= L:
            seq = list(reversed(last[:L]))  # mémoire historique conservée en ordre ancien -> récent
            details[L]["available"] = True
            saved_gain_list = mm["gains"].get(L, [])
            saved_loss_list = mm["pertes"].get(L, [])
            freq_gain = min(len(saved_gain_list) / MAX_PATTERNS, 1.0) if saved_gain_list else 0.0
            freq_loss = min(len(saved_loss_list) / MAX_PATTERNS, 1.0) if saved_loss_list else 0.0
            details[L]["freq_gain"] = round(freq_gain, 3)
            details[L]["freq_loss"] = round(freq_loss, 3)

            mg, simg = is_similar_pattern(seq, saved_gain_list, threshold)
            ml, siml = is_similar_pattern(seq, saved_loss_list, threshold)
            w = seq_weights.get(L, 0.3)
            if mg:
                details[L]["gain_match"] = True
                details[L]["gain_sim"] = simg
                raw_gain += w * (1.0 + freq_gain) * (simg / 100.0)
                # Fuzzy distance bonus/penalty
                best_dist = min(
                    (pattern_distance(seq, p) for p in saved_gain_list if len(p) == len(seq)),
                    default=1.0
                )
                if best_dist < 0.20:
                    raw_gain += 0.15 * w
                elif best_dist < 0.50:
                    raw_gain += 0.05 * w
                else:
                    raw_gain -= 0.10 * w
            if ml:
                details[L]["loss_match"] = True
                details[L]["loss_sim"] = siml
                raw_loss += w * (1.0 + freq_loss) * (siml / 100.0)
                # Fuzzy distance bonus/penalty
                best_dist = min(
                    (pattern_distance(seq, p) for p in saved_loss_list if len(p) == len(seq)),
                    default=1.0
                )
                if best_dist < 0.20:
                    raw_loss += 0.15 * w
                elif best_dist < 0.50:
                    raw_loss += 0.05 * w

    pattern_raw = raw_gain - raw_loss
    if max_possible_raw > 0:
        norm = pattern_raw / max_possible_raw
        pattern_bonus = max(-0.3, min(0.3, norm * 0.3))
    else:
        pattern_bonus = 0.0

    return {
        "details": details,
        "raw_gain": raw_gain,
        "raw_loss": raw_loss,
        "pattern_raw": round(pattern_raw, 4),
        "pattern_bonus": round(pattern_bonus, 4),
        "seq_weights": seq_weights
    }

# ================== CALCUL PREDICTIONS ==================
def choose_analysis_window(cotes):
    """Choisit une fenêtre brute de 5–20 tours; les événements >=10x n'influencent pas les statistiques."""
    raw = list(cotes[:20])
    raw_count = len(raw)
    valid = []
    valid_positions = []
    excluded_count = 0
    for index, value in enumerate(raw):
        try:
            number = float(value)
            if 1.0 <= number < 10.0:
                valid.append(number)
                valid_positions.append(index)
            elif number >= 10.0:
                excluded_count += 1
        except (TypeError, ValueError):
            continue
    n = len(valid)
    if n < 5:
        # Avec 1 à 4 valeurs ordinaires, on parcourt les 20 tours reçus pour
        # ne pas les perdre derrière des événements >=10x placés plus récents.
        return raw_count, {
            "reason": "insufficient_data_provisional" if n else "no_ordinary_data",
            "raw_count": raw_count, "valid_count": n,
            "excluded_count": excluded_count, "data_quality": round(n / max(raw_count, 1), 3),
            "regime_shift": {"status": "insufficient_evidence", "detected": False},
            "distribution": {"median": round(float(np.median(valid)), 3) if valid else None,
                             "q25": round(float(np.quantile(valid, 0.25)), 3) if valid else None,
                             "q75": round(float(np.quantile(valid, 0.75)), 3) if valid else None,
                             "iqr": round(float(np.quantile(valid, 0.75)-np.quantile(valid, 0.25)), 3) if valid else None,
                             "p_ge_2": round(sum(x >= 2.0 for x in valid)/max(n,1),3),
                             "p_ge_5": round(sum(x >= 5.0 for x in valid)/max(n,1),3)},
            "window_min": 5, "window_max": 20,
            "selected_ordinary_count": n, "selected_raw_count": raw_count
        }
    arr = np.asarray(valid, dtype=float)
    recent = arr[:5]
    prior = arr[5:10] if len(arr) >= 10 else arr[5:]
    mean_all = float(np.mean(arr)) + 1e-6
    recent_vol = float(np.std(recent) / (float(np.mean(recent)) + 1e-6))
    prior_vol = float(np.std(prior) / (float(np.mean(prior)) + 1e-6)) if len(prior) >= 3 else recent_vol
    drift = abs(float(np.mean(recent) - np.mean(prior))) / mean_all if len(prior) else 0.0
    trend = float(np.polyfit(-np.arange(len(arr)), arr, 1)[0]) if len(arr) >= 2 else 0.0
    trend_strength = abs(trend) / mean_all
    categories = [1 if x < 2.0 else 0 for x in recent]
    alternations = sum(categories[i] != categories[i + 1] for i in range(len(categories) - 1)) / max(len(categories) - 1, 1)
    data_quality = round(n / max(raw_count, 1), 3)
    recent_iqr = float(np.quantile(recent, 0.75) - np.quantile(recent, 0.25))
    prior_iqr = float(np.quantile(prior, 0.75) - np.quantile(prior, 0.25)) if len(prior) >= 4 else recent_iqr
    median_shift = abs(float(np.median(recent)) - float(np.median(prior))) if len(prior) >= 4 else 0.0
    robust_scale = max(0.25, (recent_iqr + prior_iqr) / 2.0)
    regime_effect = median_shift / robust_scale
    regime_p = 1.0
    if len(recent) >= 5 and len(prior) >= 5:
        try:
            regime_p = float(scipy_stats.mannwhitneyu(recent, prior, alternative="two-sided").pvalue)
        except Exception:
            regime_p = 1.0
    regime_detected = bool(len(prior) >= 5 and regime_p <= 0.10 and regime_effect >= 0.80)
    regime_info = {"status": "possible_distribution_shift" if regime_detected else "no_confirmed_shift",
                   "detected": regime_detected, "p_value": round(regime_p,4),
                   "effect_size_robust": round(regime_effect,4),
                   "recent_median": round(float(np.median(recent)),3),
                   "prior_median": round(float(np.median(prior)),3) if len(prior) else None,
                   "recent_iqr": round(recent_iqr,3), "prior_iqr": round(prior_iqr,3)}
    if data_quality < 0.90 or recent_vol > 1.25 or drift > 0.75 or trend_strength > 0.90:
        desired_ordinary = 5
    elif recent_vol > 0.85 or drift > 0.45 or trend_strength > 0.60:
        desired_ordinary = 7
    elif recent_vol > 0.55 or drift > 0.25 or alternations > 0.75:
        desired_ordinary = 9
    elif recent_vol > 0.35 or trend_strength > 0.30:
        desired_ordinary = 12
    elif recent_vol > 0.20 or alternations > 0.50:
        desired_ordinary = 15
    elif n >= 18:
        desired_ordinary = 20
    else:
        desired_ordinary = n
    desired_ordinary = min(max(5, desired_ordinary), n)
    # Retourner la profondeur brute nécessaire pour contenir ce nombre de valeurs ordinaires.
    raw_depth = valid_positions[desired_ordinary - 1] + 1
    return raw_depth, {
        "recent_volatility": round(recent_vol, 4), "prior_volatility": round(prior_vol, 4),
        "drift": round(drift, 4), "trend": round(trend, 4),
        "trend_strength": round(trend_strength, 4), "alternations": round(alternations, 3),
        "data_quality": data_quality, "regime_shift": regime_info,
        "distribution": {"median": round(float(np.median(arr)),3),
                         "q10": round(float(np.quantile(arr,0.10)),3),
                         "q25": round(float(np.quantile(arr,0.25)),3),
                         "q75": round(float(np.quantile(arr,0.75)),3),
                         "q90": round(float(np.quantile(arr,0.90)),3),
                         "iqr": round(float(np.quantile(arr,0.75)-np.quantile(arr,0.25)),3),
                         "p_ge_2": round(float(np.mean(arr>=2.0)),3),
                         "p_ge_5": round(float(np.mean(arr>=5.0)),3)},
        "raw_count": raw_count, "valid_count": n,
        "excluded_count": excluded_count, "selected_ordinary_count": desired_ordinary,
        "selected_raw_count": raw_depth, "window_min": 5, "window_max": 20
    }


def _traceable_feedback_records(mode=None, cid=None):
    """Feedbacks directionnels uniques reliés à une prédiction V2 complète."""
    histories = [user_history.get(str(cid), {})] if cid is not None else list(user_history.values())
    seen = set()
    records = []
    for hist in histories:
        for rec in hist.get("records", []):
            if rec.get("outcome") not in ("gain", "perte"):
                continue
            rec_mode = rec.get("mode")
            if mode is not None and rec_mode != mode:
                continue
            pid = str(rec.get("prediction_id") or "").strip()
            ctx = rec.get("prediction_context") or {}
            feats = ctx.get("features") if isinstance(ctx, dict) else None
            sequence = rec.get("sequence")
            if (not pid or pid in seen or not isinstance(ctx, dict)
                    or ctx.get("mode") != rec_mode or not isinstance(feats, dict)
                    or not isinstance(sequence, list) or len(sequence) < 5
                    or rec.get("max_cote") is None or not rec.get("timestamp")):
                continue
            try:
                actual = float(rec.get("max_cote"))
                target = float(rec.get("target"))
                if not (math.isfinite(actual) and math.isfinite(target) and actual >= 1 and target > 0):
                    continue
            except (TypeError, ValueError):
                continue
            seen.add(pid)
            records.append(rec)
    records.sort(key=lambda r: str(r.get("timestamp", "")))
    return records


def _empirical_mode_metrics(mode, current_features, min_samples=20):
    """Repères contextuels calculés uniquement dans la plage du mode.

    Les maxima sous le plancher restent des échecs (ils ne sont pas artificiellement
    remontés au plancher). Les résultats au-dessus du plafond du mode sont exclus
    des statistiques ordinaires de ce mode. Assurance=P20, fiabilité=P50 et
    candidat cible=P70 de la distribution contextuelle admissible. Le candidat
    P70 n'est fourni que si P20 est déjà dans la plage et P70>P50; aucun ordre
    n'est fabriqué lorsque les observations ne le démontrent pas.
    """
    keys = ("mean", "std", "volatility", "low_ratio", "high_ratio", "entropy", "trend", "momentum")
    minimum, maximum = TARGET_RANGES.get(mode, (2.0, 30.0))
    observations = []
    for rec in _traceable_feedback_records(mode):
        ctx = rec.get("prediction_context") or {}
        feats = ctx.get("features") or {}
        try:
            vector = [float(feats[k]) for k in keys]
            actual = float(rec["max_cote"])
            # Les gros résultats hors plage ne contaminent pas les statistiques
            # ordinaires du mode. Les résultats sous le plancher restent des
            # observations négatives et peuvent rendre le P20 non exploitable.
            upper_ok = actual < maximum if mode == "2X-10X" else actual <= maximum
            if (all(math.isfinite(v) for v in vector) and math.isfinite(actual)
                    and actual >= 1.0 and upper_ok):
                observations.append((actual, vector))
        except (KeyError, TypeError, ValueError):
            continue
    n = len(observations)
    empty = {"assurance": None, "reliability": None, "target_candidate": None,
             "relevance": None, "samples": n, "status": "insufficient_evidence"}
    if n < min_samples:
        return empty
    try:
        current = np.asarray([float(current_features[k]) for k in keys], dtype=float)
        matrix = np.asarray([item[1] for item in observations], dtype=float)
        scales = np.maximum(np.std(matrix, axis=0), np.asarray([0.25, 0.25, 0.10, 0.10, 0.10, 0.10, 0.10, 0.10]))
        distances = np.mean(np.abs((matrix - current) / scales), axis=1)
        order = np.argsort(distances)
        nearest = order[:min(20, n)]
        relevance = round(float(np.mean(np.exp(-distances[nearest])) * 100.0), 1)
        if len(nearest) < min_samples or relevance < 20.0:
            return {**empty, "relevance": relevance, "status": "insufficient_context_evidence"}
        maxima = np.asarray([observations[int(i)][0] for i in nearest], dtype=float)
        p20 = float(np.quantile(maxima, 0.20))
        p50 = float(np.median(maxima))
        p70 = float(np.quantile(maxima, 0.70))
        # Si le quantile prudent est sous le plancher, les données ne soutiennent
        # pas une assurance exprimable dans la plage de ce mode. Ne pas le relever
        # artificiellement à la borne minimale.
        if p20 < minimum or p50 < minimum:
            return {**empty, "relevance": relevance, "status": "insufficient_in_mode_range_evidence"}
        target_candidate = round(p70, 2) if p70 > p50 else None
        return {"assurance": round(p20, 2), "reliability": round(p50, 2),
                "target_candidate": target_candidate, "relevance": relevance,
                "samples": n, "context_samples": len(nearest),
                "status": "empirical_context_matched" if target_candidate is not None else "target_order_not_supported"}
    except (KeyError, TypeError, ValueError, FloatingPointError):
        return {**empty, "status": "invalid_context_features"}


THRESHOLDS_BY_MODE = {
    "2X-10X": (2.0, 5.0, 10.0),
    "grosse": (2.0, 5.0, 10.0, 25.0, 30.0),
    "ultra": (5.0, 10.0, 25.0, 30.0, 100.0),
}

def _wilson_interval(hits, total, z=1.96):
    if total <= 0:
        return None
    rate = hits / total
    denom = 1.0 + (z * z / total)
    center = (rate + z * z / (2.0 * total)) / denom
    margin = z * math.sqrt((rate * (1.0 - rate) / total) + z * z / (4.0 * total * total)) / denom
    return [round(max(0.0, center - margin), 4), round(min(1.0, center + margin), 4)]

def _empirical_threshold_probabilities(mode, current_features, target, min_samples=20):
    """Estime les fréquences de seuil sur l'historique durable GameData365.

    Chaque observation historique est associée uniquement aux tours plus anciens
    disponibles avant elle. Les maxima >=10x restent des résultats valides pour les
    seuils hauts; ils sont exclus des features ordinaires de contexte.
    """
    keys = ("mean", "std", "volatility", "low_ratio", "high_ratio", "entropy", "trend", "momentum")
    observations = []
    try:
        with _db_lock:
            with _get_db() as conn:
                rows = conn.execute(
                    "SELECT multiplier,context_json FROM round_context_examples WHERE game_id=? AND context_sample_count>=5 ORDER BY round_timestamp DESC LIMIT 10000",
                    (GAMEDATA365_GAME_ID,)
                ).fetchall()
        for row in rows:
            try:
                feats = json.loads(row["context_json"] or "{}")
                vector = [float(feats[k]) for k in keys]
                actual = float(row["multiplier"])
                if all(math.isfinite(v) for v in vector) and math.isfinite(actual) and actual >= 1.0:
                    observations.append((actual, vector))
            except (KeyError, TypeError, ValueError):
                continue
    except sqlite3.Error as exc:
        logging.warning("[PROBABILITY] Historique GameData365 indisponible: %s", exc)
    thresholds = list(THRESHOLDS_BY_MODE.get(mode, (2.0, 5.0, 10.0)))
    result = {"thresholds": {}, "target": None, "samples": len(observations),
              "context_relevance": None, "status": "insufficient_evidence",
              "source": "GameData365_round_context_history"}
    if len(observations) < min_samples:
        for threshold in thresholds:
            result["thresholds"][str(int(threshold))] = {"probability": None, "samples": len(observations), "status": "insufficient_evidence"}
        return result
    try:
        current = np.asarray([float(current_features[k]) for k in keys], dtype=float)
        matrix = np.asarray([item[1] for item in observations], dtype=float)
        scales = np.maximum(np.std(matrix, axis=0), np.asarray([0.25, 0.25, 0.10, 0.10, 0.10, 0.10, 0.10, 0.10]))
        distances = np.mean(np.abs((matrix - current) / scales), axis=1)
        order = np.argsort(distances)
        nearest = order[:min(100, len(order))]
        relevance = float(np.mean(np.exp(-distances[nearest])) * 100.0)
        matched = [observations[int(i)][0] for i in nearest]
        result["context_relevance"] = round(relevance, 1)
        if len(matched) < min_samples or relevance < 20.0:
            result["status"] = "insufficient_context_evidence"
            for threshold in thresholds:
                result["thresholds"][str(int(threshold))] = {"probability": None, "samples": len(matched), "status": result["status"]}
            return result
        def estimate(threshold):
            hits = sum(1 for value in matched if value >= float(threshold))
            total = len(matched)
            # A priori Jeffreys Beta(1/2, 1/2), explicite et reproductible.
            a, b = hits + 0.5, total - hits + 0.5
            probability = float(a / (a + b))
            try:
                interval = [float(scipy_stats.beta.ppf(0.025, a, b)), float(scipy_stats.beta.ppf(0.975, a, b))]
                interval = [round(max(0.0, interval[0]), 4), round(min(1.0, interval[1]), 4)]
            except Exception:
                interval = _wilson_interval(hits, total)
            interval_width = (interval[1] - interval[0]) if interval else 1.0
            confidence_level = ("high" if total >= 100 and interval_width <= 0.20 else
                                "moderate" if total >= 50 and interval_width <= 0.30 else "low")
            return {"probability": round(probability, 4), "hits": hits, "samples": total,
                    "interval_95": interval, "confidence_level": confidence_level,
                    "status": "empirical_estimate_unvalidated"}
        for threshold in thresholds:
            result["thresholds"][str(int(threshold))] = estimate(threshold)
        result["target"] = estimate(target)
        result["status"] = "empirical_estimate_unvalidated"
        return result
    except (KeyError, TypeError, ValueError, FloatingPointError):
        result["status"] = "invalid_context_features"
        return result


def _ultra_event_context_evidence(current_features):
    """Compare le contexte courant aux contextes archivés avant des événements >=10x."""
    keys = ("mean", "std", "volatility", "low_ratio", "high_ratio", "entropy", "trend", "momentum")
    try:
        with _db_lock:
            with _get_db() as conn:
                rows = conn.execute("SELECT multiplier, context_json FROM ultra_event_examples WHERE context_json != '{}' ORDER BY received_at DESC LIMIT 1000").fetchall()
        observations = []
        for row in rows:
            try:
                features = json.loads(row["context_json"] or "{}")
                vector = [float(features[k]) for k in keys]
                if all(math.isfinite(v) for v in vector):
                    observations.append((float(row["multiplier"]), vector))
            except (KeyError, TypeError, ValueError, json.JSONDecodeError):
                continue
        if not observations:
            return {"similar_count": 0, "relevance": 0.0, "median_multiplier": None}
        current = np.asarray([float(current_features[k]) for k in keys], dtype=float)
        matrix = np.asarray([item[1] for item in observations], dtype=float)
        scales = np.maximum(np.std(matrix, axis=0), np.asarray([0.25, 0.25, 0.10, 0.10, 0.10, 0.10, 0.10, 0.10]))
        distances = np.mean(np.abs((matrix - current) / scales), axis=1)
        order = np.argsort(distances)
        nearest = order[:min(20, len(order))]
        relevance = float(np.mean(np.exp(-distances[nearest])) * 100.0)
        similar = [int(i) for i in order if distances[i] <= 1.0]
        values = [observations[i][0] for i in similar]
        return {"similar_count": len(values), "relevance": round(relevance, 1),
                "median_multiplier": float(np.median(values)) if len(values) >= 5 else None}
    except Exception as exc:
        logging.warning("Ultra event context evidence unavailable: %s", exc)
        return {"similar_count": 0, "relevance": 0.0, "median_multiplier": None}

def compute_predictions(cotes, mode, raw_selected=None, window_diagnostics=None):
    # cotes contient déjà uniquement les valeurs 1x–10x de la fenêtre raw sélectionnée.
    last = list(cotes[:20])
    raw_selected = list(raw_selected or cotes)
    window_size = len(raw_selected)
    window_diagnostics = window_diagnostics if isinstance(window_diagnostics, dict) else {}
    if len(last) < 5:
        # Cinq observations ordinaires minimum : pas de cible calculée sur un
        # échantillon trop court, même à titre provisoire.
        return None

    # --- Feature vectors (replaces raw mean/std/entropy calculations) ---
    features = extract_features(last)
    ultra_events = _ultra_event_context_evidence(features) if mode == "ultra" else {"similar_count": 0, "relevance": 0.0, "median_multiplier": None}
    moyenne = features["mean"]
    ecart = features["std"]
    entropy_val = features["entropy"]
    compression = max(0.0, 1.0 - features["volatility"])
    pressure = features["low_ratio"]

    serie_creuse = sum(1 for x in last if x < 2.0)
    pic_recent = any(float(x) >= 5.0 for x in last[:10])

    # --- Determine context label (cluster-based when possible, rule-based fallback) ---
    ctx_cluster = get_cluster_context(compression, entropy_val, features["volatility"])
    if ctx_cluster:
        context = ctx_cluster
    elif compression > 0.7 and entropy_val < 0.4:
        context = "COMPRESSED"
    elif features["volatility"] > 3:
        context = "VOLATILE"
    else:
        context = "NORMAL"

    # --- Anti-faux signaux ---
    recent_peaks = sum(1 for x in last[:10] if float(x) >= 5.0)

    # --- Markov multi-ordre ---
    markov_val = multi_markov_predict(last)

    # --- Bayes adaptatif ---
    dynamic_threshold = moyenne + ecart
    bayes_prob = bayes_predict(last, dynamic_threshold)

    # --- Détection de motifs pondérée ---
    pat = detect_patterns_weighted(last, mode)
    pattern_bonus = pat["pattern_bonus"]

    # --- Probabilistic pattern memory confidence ---
    pattern_key = pattern_key_from_features(features, mode)
    pat_confidence = pattern_success_rate(pattern_key, mode)

    # --- Drift detection ---
    drift_penalty = 0.0
    drift_records = _traceable_feedback_records(mode)
    known_avgs = []
    for rec in drift_records[-100:]:
        try:
            known_avgs.append(float((rec.get("prediction_context") or {}).get("features", {}).get("mean")))
        except (TypeError, ValueError):
            continue
    if len(known_avgs) >= 20:
        old_mean = float(np.median(known_avgs))
        if detect_drift(old_mean, moyenne):
            drift_penalty = 0.15
            logging.info(f"[DRIFT] mode={mode} mean={moyenne:.2f} vs contexte vérifié={old_mean:.2f}")

    # --- FALSE_SPIKES: dampen spike compression if similar context has failed before ---
    mode_state = get_mode_advanced_state(mode)
    false_spike_count = sum(
        1 for fs in mode_state["FALSE_SPIKES"][-50:]
        if abs(fs.get("compression", 0) - compression) < 0.2
        and abs(fs.get("entropy", 0) - entropy_val) < 0.2
    )
    eff_compression = compression * (0.65 if false_spike_count >= 2 else 1.0)

    # Les signaux décisionnels doivent provenir d'observations présentes.
    # Aucun 0.5 de remplacement n'est injecté lorsqu'un historique manque.
    stability = max(0.0, 1.0 - min(ecart / (moyenne + 1e-6), 1.0))
    markov_signal = min(1.0, max(0.0, (markov_val - moyenne) / (ecart + 1e-6) * 0.5 + 0.5))

    # Signaux diagnostiques calculés sur la fenêtre live.
    trend_signal = max(0.0, min(1.0, 0.5 + math.tanh(features.get("trend", 0.0) / (moyenne + 1e-6) * 3.0) * 0.5))
    momentum_signal = max(0.0, min(1.0, 0.5 + math.tanh(features.get("momentum", 0.0) / (moyenne + 1e-6) * 3.0) * 0.5))
    mode_records = _traceable_feedback_records(mode)[-100:]
    target_labeled_records = [r for r in mode_records if r.get("target_hit") is not None]
    history_rate = (sum(r.get("target_hit") is True for r in target_labeled_records) / len(target_labeled_records)) if len(target_labeled_records) >= 5 else None
    current_hour = now_wat().hour
    hour_records = []
    for rec in mode_records:
        stamp = str(rec.get("timestamp", ""))
        try:
            rec_hour = int(stamp[11:13])
            if rec_hour == current_hour:
                hour_records.append(rec)
        except (ValueError, IndexError):
            continue
    hour_target_records = [r for r in hour_records if r.get("target_hit") is not None]
    hour_rate = (sum(r.get("target_hit") is True for r in hour_target_records) / len(hour_target_records)) if len(hour_target_records) >= 5 else None
    history_loss_rate = (1.0 - history_rate) if history_rate is not None else None

    # Les pondérations de l'historique augmentent avec le nombre de preuves;
    # les modules non documentés ont un poids nul, pas une valeur fictive.
    pattern_evidence = [r for r in target_labeled_records
                        if (r.get("prediction_context") or {}).get("pattern_key") == pattern_key]
    pattern_evidence_count = len(pattern_evidence)
    pattern_signal = max(0.0, min(1.0, 0.5 + pattern_bonus))
    signals = {
        "stability": stability,
        "pattern": pattern_signal,
        "markov": markov_signal,
        "bays": max(0.0, min(1.0, float(bayes_prob))),
        "trend": trend_signal,
        "momentum": momentum_signal,
    }
    decision_values = {"stability": stability, "pattern": pattern_signal}
    decision_weights = {
        "stability": 1.0,
        "pattern": min(1.0, pattern_evidence_count / 20.0),
    }
    if history_rate is not None:
        signals["history"] = history_rate
        decision_values["history"] = history_rate
        decision_weights["history"] = len(target_labeled_records) / (len(target_labeled_records) + 10.0)
    if hour_rate is not None:
        signals["hour"] = hour_rate
        decision_values["hour"] = hour_rate
        decision_weights["hour"] = len(hour_target_records) / (len(hour_target_records) + 10.0)
    if mode == "ultra":
        signals["ultra_event"] = float(ultra_events.get("relevance", 0.0)) / 100.0

    decision_weight_sum = sum(decision_weights.values())
    weighted_score = (sum(decision_values[key] * decision_weights[key] for key in decision_values)
                      / decision_weight_sum if decision_weight_sum > 0 else stability)
    consensus_signals = [markov_signal, float(bayes_prob), trend_signal, momentum_signal]
    if history_rate is not None:
        consensus_signals.append(history_rate)
    if hour_rate is not None:
        consensus_signals.append(hour_rate)
    if mode == "ultra" and int(ultra_events.get("similar_count", 0) or 0) >= 5:
        consensus_signals.append(float(ultra_events.get("relevance", 0.0)) / 100.0)
    model_consensus = max(0.0, min(1.0, 1.0 - float(np.std(consensus_signals)) * 2.0))
    # Le taux de réussite d'un motif ne contribue qu'après cinq observations vérifiables.
    score = weighted_score
    if pattern_evidence_count >= 5:
        score += 0.05 * (float(pat_confidence) - 0.5)
    score -= drift_penalty
    if history_loss_rate is not None:
        score -= min(0.12, history_loss_rate * 0.12)
    score = max(0.0, min(1.0, score))
    module_signals = dict(signals)

    # --- Pénalité anti-faux signaux ---
    if recent_peaks >= 2:
        score *= 0.6
        score = round(score, 4)

    # --- Calcul de la cible ---
    min_target, max_target = TARGET_RANGES.get(mode, (2.0, 5.0))
    spike_risk = min(1.0, eff_compression * 0.7 + pressure * 0.5)

    # Distribution asymétrique : médiane + IQR, moins sensible aux pics isolés
    # que moyenne + écart-type. Score = ajustement heuristique borné, jamais probabilité.
    median_recent = float(np.median(last))
    q25, q75 = np.quantile(np.asarray(last, dtype=float), [0.25, 0.75])
    iqr = max(0.0, float(q75 - q25))
    # Les signaux Markov/Bayes/tendance/momentum restent diagnostiques tant qu'ils
    # n'ont pas prouvé, chacun, un gain walk-forward sur la référence simple.
    # Le score contextuel déjà calculé (stabilité, motif, historique vérifiable,
    # heure et pénalités) ajuste seulement le coefficient d'IQR; ce n'est pas une
    # probabilité ni une preuve de signal confirmé.
    target_score = max(0.0, min(1.0, float(score)))
    if mode == "2X-10X":
        engine_result = predict_2x10(median_recent, iqr, target_score, min_target, max_target)
    elif mode == "grosse":
        engine_result = predict_grosse(median_recent, iqr, target_score, min_target, max_target)
    else:  # Ultra : moteur dédié, plafonné par les observations récentes.
        engine_result = predict_ultra(median_recent, iqr, target_score, dynamic_ultra_cap(last), min_target, max_target, ultra_events)
    target = engine_result["target"]

    # --- Calibration automatique + correction d'erreur systématique ---
    # On n'applique la calibration que si le facteur est dans une plage raisonnable
    # (0.70–1.40). En dehors de cette plage, les données sont trop bruitées
    # pour corriger utilement (risque de verrouiller la prédiction au plafond).
    prior_validation = _mode_validation_summary(mode)
    prior_target_validation = prior_validation.get("target_probability_validation", {})
    target_calibration_validated = (prior_target_validation.get("evaluations", 0) >= 30
                                    and prior_target_validation.get("baseline_evaluations", 0) >= 30
                                    and prior_target_validation.get("beats_baseline") is True)
    cal = calibration_factor(mode) if target_calibration_validated else 1.0
    if 0.70 < cal < 1.40 and target_calibration_validated:
        target = round(target / cal, 2)
    # Le biais ne corrige la cible qu'après validation chronologique supérieure à la référence.
    bias = correction_bias(mode) if target_calibration_validated else 0.0
    max_bias = target * 0.25
    if abs(bias) > 0.0 and target_calibration_validated:
        bias = max(-max_bias, min(max_bias, bias))
        target = round(target + bias, 2)
    target = round(max(min_target, min(max_target, target)), 2)

    # --- Correction de dérive uniquement sur les erreurs V2 traçables du même contexte ---
    try:
        recent_errors = []
        for rec in mode_records:
            rec_context = rec.get("prediction_context") or {}
            if rec_context.get("context") != context:
                continue
            actual = float(rec.get("max_cote"))
            predicted = float(rec.get("target"))
            recent_errors.append("overestimate" if actual < predicted else "underestimate")
        if len(recent_errors) >= 5:
            overestimates = recent_errors.count("overestimate")
            if overestimates > len(recent_errors) * 0.6:
                target = round(max(min_target, min(max_target, target * 0.88)), 2)
            # Une sous-estimation observée ne suffit pas à augmenter la cible;
            # aucune hausse automatique sans validation hors échantillon.
    except (TypeError, ValueError):
        pass

    # Le plafond Ultra doit rester prioritaire après toute correction historique.
    if mode == "ultra" and engine_result.get("strategy") != "ultra_event_context_empirical":
        target = round(max(min_target, min(max_target, dynamic_ultra_cap(last), target)), 2)

    empirical = _empirical_mode_metrics(mode, features)
    assurance = empirical["assurance"]
    fiabilite = empirical["reliability"]
    # Les moteurs conservent la proposition issue de leurs signaux. Le P70 des
    # mêmes contextes sert de plafond empirique : si la cible des moteurs dépasse
    # ce repère, elle est ramenée au P70; si elle n'est pas au-dessus de la médiane,
    # on ne la relève pas artificiellement et le signal reste non confirmé.
    empirical_target_ceiling = empirical.get("target_candidate")
    if (empirical_target_ceiling is not None and fiabilite is not None
            and float(target) > float(fiabilite)):
        target = min(float(target), float(empirical_target_ceiling))
        target = round(max(min_target, min(max_target, target)), 2)
    threshold_probabilities = _empirical_threshold_probabilities(mode, features, target)
    pertinence = empirical["relevance"]
    # Assurance P20 et Fiabilité médiane sont exclusivement issues des retours
    # V2 traçables et comparables du même mode. Aucun remplacement par la fenêtre
    # live n'est autorisé : sans preuve suffisante, la mesure reste indisponible.
    provisional_window_metrics = False
    required_thresholds = tuple(int(x) for x in THRESHOLDS_BY_MODE.get(mode, (2.0, 5.0, 10.0)))
    threshold_evidence_ok = all(
        (lambda item: item.get("probability") is not None and item.get("samples", 0) >= 50
         and item.get("confidence_level") in ("moderate", "high"))(
            threshold_probabilities.get("thresholds", {}).get(str(t), {})
        ) for t in required_thresholds
    )
    target_probability = threshold_probabilities.get("target")
    target_probability_ok = (isinstance(target_probability, dict)
                             and target_probability.get("probability") is not None
                             and target_probability.get("samples", 0) >= 50
                             and target_probability.get("confidence_level") in ("moderate", "high"))
    window_diagnostics = window_diagnostics if isinstance(window_diagnostics, dict) else {}
    data_quality_ok = (len(last) >= 5
                       and float(window_diagnostics.get("data_quality", 0.0) or 0.0) >= 0.80
                       and float(window_diagnostics.get("source_completeness", 0.0) or 0.0) >= 0.80)
    ultra_event_ok = (mode != "ultra" or (int(ultra_events.get("similar_count", 0) or 0) >= 5 and float(ultra_events.get("relevance", 0.0) or 0.0) >= 50.0))
    if not threshold_evidence_ok or not target_probability_ok:
        recommendation_status = "signal_non_confirme_donnees_insuffisantes"
    elif not data_quality_ok:
        recommendation_status = "signal_non_confirme_qualite_donnees"
    elif bool(window_diagnostics.get("regime_shift", {}).get("detected", False)):
        recommendation_status = "signal_non_confirme_changement_regime"
    elif not ultra_event_ok:
        recommendation_status = "signal_non_confirme_evenements_ultra_insuffisants"
    elif assurance is None or fiabilite is None:
        recommendation_status = "signal_non_confirme_reperes_mode_insuffisants"
    elif not (float(assurance) < float(fiabilite) < float(target) <= max_target):
        recommendation_status = "signal_non_confirme_ordre_indicateurs_non_demontre"
    else:
        validation = _mode_validation_summary(mode)
        threshold_aggregate = validation.get("threshold_aggregate", {})
        threshold_validation_ok = (
            threshold_aggregate.get("evaluations_ready") is True
            and threshold_aggregate.get("beats_baseline") is True
            and threshold_aggregate.get("log_loss_not_worse") is True
            and threshold_aggregate.get("no_material_regression") is True
        )
        target_validation = validation.get("target_probability_validation", {})
        target_validation_ok = (target_validation.get("evaluations", 0) >= 30
                                and target_validation.get("baseline_evaluations", 0) >= 30
                                and target_validation.get("beats_baseline") is True)
        if not threshold_validation_ok or not target_validation_ok:
            recommendation_status = "signal_non_confirme_validation_en_cours"
        else:
            # L'accord brut des modules n'est pas une preuve; il reste affiché en diagnostic seulement.
            recommendation_status = "eligible_baseline_beaten"
    # Seuil opérationnel dynamique : min(cible candidate, Assurance P20),
    # borné dans la plage du mode. Sans P20, la cible candidate est le repli.
    operational_threshold, operational_threshold_basis = select_operational_threshold(
        mode, target, assurance
    )
    recommended = {"principale": target, "assurance_p20": assurance, "fiabilite_mediane": fiabilite, "conservative": assurance, "ambitieuse": fiabilite}

    return {
        "target": target,
        "engine_strategy": engine_result.get("strategy", mode),
        "model_consensus": round(model_consensus, 3),
        "ultra_event_samples": engine_result.get("event_samples", 0),
        "ultra_event_relevance": engine_result.get("event_context_relevance", 0.0),
        "dynamic_ultra_cap": engine_result.get("dynamic_cap_applied"),
        "assurance": assurance,
        "fiabilite": fiabilite,
        "operational_threshold": operational_threshold,
        "operational_threshold_basis": operational_threshold_basis,
        "operational_threshold_provisional": bool(assurance is None),
        "pertinence": pertinence,
        "calibration_samples": empirical["samples"],
        "calibration_status": empirical["status"],
        "provisional_window_metrics": provisional_window_metrics,
        "threshold_probabilities": threshold_probabilities.get("thresholds", {}),
        "target_probability": threshold_probabilities.get("target"),
        "probability_samples": threshold_probabilities.get("samples", 0),
        "probability_context_relevance": threshold_probabilities.get("context_relevance"),
        "probability_source": threshold_probabilities.get("source", "GameData365_round_context_history"),
        "probability_status": threshold_probabilities.get("status", "insufficient_evidence"),
        "recommendation_status": recommendation_status,
        "evidence_level": "low" if len(last) < 5 else "observational",
        "module_signals": module_signals,
        "decision_signal_weights": {k: round(float(v), 4) for k, v in decision_weights.items()},
        "pattern_evidence_count": pattern_evidence_count,
        "history_evidence_count": len(target_labeled_records),
        "history_success_pct": round(history_rate * 100.0, 1) if history_rate is not None else None,
        "hour_evidence_count": len(hour_target_records),
        "moyenne": round(moyenne, 2),
        "ecart": round(ecart, 3),
        "serie_creuse": serie_creuse,
        "score": round(score, 3),
        "pattern": pat,
        "pic_recent": pic_recent,
        "recent_peaks": recent_peaks,
        "markov_val": round(markov_val, 2),
        "bayes_prob": round(bayes_prob * 100, 1),
        "entropy_val": round(entropy_val, 3),
        "recommended": recommended,
        # Advanced AI fields
        "features": features,
        "pattern_key": pattern_key,
        "pat_confidence": round(pat_confidence * 100, 1),
        "context": context,
        "spike_risk": round(spike_risk, 3),
        "compression": round(compression, 3),
        "pressure": round(pressure, 3)
    }

# ================== MOMENT ==================
def calculate_deterministic_time(last, score, mode, preview=None):
    """Choisit 1, 2 ou 3 minutes depuis le contexte local et l'expérience, jamais depuis le score global."""
    preview = preview if isinstance(preview, dict) else {}
    ctx = preview.get("context") or "NORMAL"
    pkey = preview.get("pattern_key") or ""
    features = preview.get("features") or extract_features(last)

    # Mémoire propre au mode : les expériences d'un mode ne contaminent pas les autres.
    compound_key = f"{mode}|{ctx}_{pkey}" if pkey else None
    learned = DELAY_MEMORY.get(compound_key, {}) if compound_key else {}
    # Reprise non destructive des anciennes mémoires sans mode.
    if not learned and pkey:
        learned = DELAY_MEMORY.get(f"{ctx}_{pkey}", {})
    if not learned and pkey:
        legacy_ctx = pattern_memory_context.get(ctx, {})
        legacy_avg = legacy_ctx.get("delay_avg", {}).get(pkey)
        legacy_count = legacy_ctx.get("delay_count", {}).get(pkey, 0)
        if legacy_avg is not None:
            learned = {"avg_delay": legacy_avg, "count": legacy_count}
    learned_count = int(learned.get("count", 0) or 0)
    learned_avg = float(learned.get("avg_delay", 120) or 120)

    # Décision initiale équilibrée fondée sur le contexte courant, pas sur score.
    volatility = float(features.get("volatility", 0.0) or 0.0)
    entropy = float(features.get("entropy", 0.0) or 0.0)
    low_ratio = float(features.get("low_ratio", 0.5) or 0.0)
    trend = float(features.get("trend", 0.0) or 0.0)

    # 1 min : contexte instable ou changement rapide détecté.
    # 3 min : séquence comprimée/stable, sans signal de changement brutal.
    if volatility >= 1.8 or entropy >= 0.75 or abs(trend) >= 0.35:
        selected_minutes = 1
        reason = "contexte_instable_ou_changement_rapide"
    elif volatility <= 0.65 and entropy <= 0.45 and low_ratio >= 0.55:
        selected_minutes = 3
        reason = "sequence_stable_et_compressee"
    else:
        selected_minutes = 2
        reason = "contexte_intermediaire"

    # Après 3 observations fiables, la moyenne réellement observée devient
    # la source principale. Les seuils imposent strictement 1/2/3 minutes.
    if learned_count >= 3:
        bounded_delay = max(60.0, min(180.0, learned_avg))
        learned_minutes = 1 if bounded_delay < 90 else (2 if bounded_delay < 150 else 3)
        # Progression graduelle : les premières observations apprises corrigent
        # le contexte; avec 10+ retours, la mémoire prend totalement la main.
        learned_weight = min(1.0, learned_count / 10.0)
        if learned_weight >= 0.8:
            selected_minutes = learned_minutes
        elif learned_minutes != selected_minutes and learned_weight >= 0.3:
            selected_minutes = learned_minutes if learned_weight >= 0.5 else selected_minutes
        reason = f"memoire_apprise_n{learned_count}"

    # Une séquence basse dense impose une réévaluation plus rapprochée.
    # Ce délai court est une consigne de surveillance, pas une prédiction de rebond.
    loss_context = preview.get("live_loss_context") or {}
    live_risk = int(loss_context.get("risk_index", 0) or 0)
    if live_risk >= 70:
        selected_minutes = 1
        reason = "surveillance_renforcee_serie_basse"
    elif live_risk >= 50:
        selected_minutes = min(selected_minutes, 2)
        reason = "prudence_serie_basse"

    # Les corrections explicites -1/+1 minute sont apprises par mode,
    # contexte et motif. Les anciennes entrées sans mode ne sont pas mélangées.
    matching_feedback = []
    for bucket in ("minus1", "plus1"):
        for item in PLUS_MINUS_MEMORY.get(bucket, [])[-100:]:
            if (isinstance(item, dict)
                    and item.get("mode") == mode
                    and item.get("context") == ctx
                    and item.get("pattern") == pkey):
                matching_feedback.append(bucket)
    if len(matching_feedback) >= 2:
        minus_votes = matching_feedback.count("minus1")
        plus_votes = matching_feedback.count("plus1")
        if minus_votes >= plus_votes + 2:
            selected_minutes -= 1
        elif plus_votes >= minus_votes + 2:
            selected_minutes += 1

    if live_risk >= 70:
        selected_minutes = 1
    elif live_risk >= 50:
        selected_minutes = min(2, selected_minutes)
    selected_minutes = max(1, min(3, int(selected_minutes)))
    second = 0
    delay_pred = selected_minutes * 60
    logging.info(
        "[TIMING] mode=%s délai=%s min raison=%s contexte=%s pattern=%s observations=%s moyenne_apprise=%.1fs",
        mode, selected_minutes, reason, ctx, pkey, learned_count, learned_avg
    )
    return selected_minutes, second, delay_pred

# ================== ARCHIVAGE ==================
BACKUP_RETENTION_DAYS = 30

def archive_daily():
    import shutil
    today = now_wat().date()
    txt_path = os.path.join(ARCHIVES_DIR, f"history_{today}.txt")
    try:
        with open(txt_path, "w", encoding="utf-8") as f:
            f.write(f"📜 HISTORIQUE DU JOUR - {today}\n")
            f.write("=" * 60 + "\n")
            for cid, h in user_history.items():
                records = h.get("records", [])
                f.write(f"User {cid}: {len(records)} prédictions, gains={h.get('gains',0)}, pertes={h.get('pertes',0)}\n")
                for r in records[-20:]:
                    f.write(f"  [{r.get('timestamp','')}] {r.get('mode','')} cible={r.get('target','')}x seuil={r.get('operational_threshold', r.get('prediction_context', {}).get('operational_threshold', ''))}x max={r.get('max_cote','')}x heure_max={r.get('max_cote_time','')} résultat={r.get('outcome','pending')}\n")
            f.write("=" * 60 + "\n")
    except Exception as e:
        logging.error(f"archive_daily error (txt): {e}")

    # ---- DB backup ----
    db_backup_path = os.path.join(ARCHIVES_DIR, f"bot_data_{today}.db")
    try:
        if os.path.exists(DB_PATH):
            with _db_lock:
                src = sqlite3.connect(DB_PATH)
                dst = sqlite3.connect(db_backup_path)
                src.backup(dst)
                dst.close()
                src.close()
            logging.info(f"[BACKUP] DB sauvegardée → {db_backup_path}")
        else:
            logging.warning(f"[BACKUP] {DB_PATH} introuvable, backup ignoré")
    except Exception as e:
        logging.error(f"archive_daily error (db backup): {e}")

    # ---- Pruning des anciens backups ----
    try:
        cutoff = datetime.date.today() - datetime.timedelta(days=BACKUP_RETENTION_DAYS)
        for fname in os.listdir(ARCHIVES_DIR):
            if fname.startswith("bot_data_") and fname.endswith(".db"):
                date_str = fname[len("bot_data_"):-len(".db")]
                try:
                    file_date = datetime.date.fromisoformat(date_str)
                    if file_date < cutoff:
                        os.remove(os.path.join(ARCHIVES_DIR, fname))
                        logging.info(f"[BACKUP] Ancien backup supprimé: {fname}")
                except ValueError:
                    pass
    except Exception as e:
        logging.error(f"archive_daily error (pruning): {e}")

# ================== RÉENTRAÎNEMENT ADAPTATIF (par mode) ==================
def manual_retrain(mode_only=None):
    global _ai_state

    try:
        archive_daily()
    except Exception:
        pass

    summary_modes = {}

    for mode in MODES:
        if mode_only is not None and mode != mode_only:
            continue
        _ensure_mode_memory(mode)
        mm = pattern_memory[mode]

        counts = {L: {"g": 0, "p": 0} for L in SEQ_LENGTHS}
        moins1_count = len(mm.get("moins1", []))
        plus1_count = len(mm.get("plus1", []))
        # Seuls les retours directionnels traçables à une prédiction V2 entrent
        # dans les nouveaux poids. Les anciennes séquences restent stockées.
        for rec in _traceable_feedback_records(mode):
            sequence = rec.get("sequence") or []
            if rec.get("target_hit") is None:
                continue
            bucket = "g" if rec.get("target_hit") is True else "p"
            for L in SEQ_LENGTHS:
                if len(sequence) >= L:
                    counts[L][bucket] += 1

        for L in SEQ_LENGTHS:
            g_list = mm["gains"].get(L, [])
            p_list = mm["pertes"].get(L, [])
            if len(g_list) > MAX_PATTERNS:
                mm["gains"][L] = g_list[-MAX_PATTERNS:]
            if len(p_list) > MAX_PATTERNS:
                mm["pertes"][L] = p_list[-MAX_PATTERNS:]

        # Calcul des poids adaptatifs — séquence 20 reste secondaire (poids maxi 0.25)
        new_weights = {}
        max_weight_by_L = {L: 0.35 for L in SEQ_LENGTHS}
        for L in sorted(SEQ_LENGTHS):
            g = counts[L]["g"]
            p = counts[L]["p"]
            total = g + p
            ratio = g / total if total > 0 else 0.5
            base_w = DEFAULT_SEQ_WEIGHTS.get(L, 0.20)
            w = base_w * 0.5 + base_w * ratio
            new_weights[L] = round(w, 3)

        orig_sum = sum(DEFAULT_SEQ_WEIGHTS.values())
        new_sum = sum(new_weights.values())
        if new_sum > 0:
            scale = orig_sum / new_sum
            for L in new_weights:
                new_weights[L] = round(max(0.05, min(max_weight_by_L.get(L, 0.5), new_weights[L] * scale)), 3)

        ratios = []
        for L in SEQ_LENGTHS:
            g = counts[L]["g"]
            p = counts[L]["p"]
            total = g + p
            ratios.append(g / total if total > 0 else 0.5)
        avg_ratio = sum(ratios) / len(ratios)
        new_threshold = round(max(0.30, min(0.90, 0.35 + (0.4 * avg_ratio))), 3)

        # Les retours -1/+1 restent contextuels; l’offset global demeure inchangé.
        new_base = get_mode_minute_offset_base(mode)

        if "modes" not in _ai_state:
            _ai_state["modes"] = {}
        _ai_state["modes"][mode] = {
            "SEQ_WEIGHTS": new_weights,
            "PATTERN_THRESHOLD": new_threshold,
            "minute_offset_base": new_base
        }

        summary_modes[mode] = {
            "new_SEQ_WEIGHTS": new_weights,
            "new_PATTERN_THRESHOLD": new_threshold,
            "new_minute_offset_base": new_base,
            "counts": counts,
            "moins1": moins1_count,
            "plus1": plus1_count
        }

    # Pruning of advanced pattern memory
    try:
        prune_pattern_memory()
    except Exception as e:
        logging.error(f"[RETRAIN] prune_pattern_memory error: {e}")

    save_pattern_memory()
    save_advanced_ai()
    save_user_history()
    save_ai_state(_ai_state)

    logging.info(f"[RETRAIN] Réentraînement terminé à {wat_str()}: {summary_modes}")
    return summary_modes

# ================== RÉENTRAÎNEMENT AUTOMATIQUE PAR MODE ==================
RETRAIN_FEEDBACK_THRESHOLD = 60

def _count_directional_feedback(mode):
    # Le seuil de réentraînement compte les résultats de cible vérifiés, pas les seuls gains au seuil opérationnel.
    return sum(1 for r in _traceable_feedback_records(mode) if r.get("target_hit") is not None)

def _daily_retrain_scheduler():
    """Vérifie chaque minute le seuil de 60 atteintes/manques de cible traçables, indépendamment par mode."""
    while True:
        try:
            counters = _ai_state.setdefault("retrained_feedback_counts", {m: 0 for m in MODES})
            for mode in MODES:
                total = _count_directional_feedback(mode)
                trained = max(0, int(counters.get(mode, 0)))
                if trained > total:
                    trained = total
                    counters[mode] = trained
                    save_ai_state(_ai_state)
                while total - trained >= RETRAIN_FEEDBACK_THRESHOLD:
                    logging.info(f"[RETRAIN] Seuil atteint pour {mode}: {total-trained} nouveaux feedbacks admissibles")
                    manual_retrain(mode_only=mode)
                    trained += RETRAIN_FEEDBACK_THRESHOLD
                    counters[mode] = trained
                    save_ai_state(_ai_state)
        except Exception as exc:
            logging.exception(f"[RETRAIN] Scheduler par mode: {exc}")
        time.sleep(60)

def _store_user_mode_rounds(cid, mode, rounds):
    """Stocke les IDs sans doublons et renvoie l'historique newest-first."""
    received = wat_str()
    with _db_lock:
        with _get_db() as conn:
            cols = {row[1] for row in conn.execute("PRAGMA table_info(user_mode_rounds)").fetchall()}
            if "received_at" not in cols:
                conn.execute("ALTER TABLE user_mode_rounds ADD COLUMN received_at TEXT DEFAULT ''")
            if "source_position" not in cols:
                conn.execute("ALTER TABLE user_mode_rounds ADD COLUMN source_position INTEGER DEFAULT 0")
            for position, item in enumerate(rounds[:20]):
                conn.execute(
                    "INSERT OR IGNORE INTO user_mode_rounds(chat_id,mode,round_id,multiplier,round_timestamp,received_at,source_position) VALUES(?,?,?,?,?,?,?)",
                    (str(cid), mode, str(item["round_id"]), float(item["multiplier"]), str(item.get("timestamp") or ""), received, position)
                )
            rows = conn.execute(
                "SELECT multiplier FROM user_mode_rounds WHERE chat_id=? AND mode=? "
                "ORDER BY received_at DESC, source_position ASC, id DESC LIMIT 5000",
                (str(cid), mode)
            ).fetchall()
    return [float(row["multiplier"]) for row in rows]


# ================== ANALYSE & PRÉDICTION ==================
def run_prediction_pipeline(cotes, cid, mode, rounds=None):
    """Sélectionne la profondeur brute nécessaire pour N tours ordinaires, sans inclure >=10x dans les calculs."""
    if mode not in MODES:
        return "⚠️ Mode de prédiction invalide.", None
    raw_cotes = []
    for value in cotes:
        try:
            number = float(value)
            if 1.0 <= number <= 10000.0:
                raw_cotes.append(number)
        except (TypeError, ValueError):
            continue
    raw_cotes = raw_cotes[:20]
    if len(raw_cotes) < 1:
        return "⚠️ Aucun tour Lucky Jet valide reçu; prédiction indisponible.", None

    window_size, window_diagnostics = choose_analysis_window(raw_cotes)
    # La complétude est une mesure de qualité, pas une réduction arbitraire de la fenêtre brute.
    source_completeness = min(1.0, len(raw_cotes) / 20.0)
    window_diagnostics["source_completeness"] = round(source_completeness, 3)
    raw_selected = raw_cotes[:window_size]  # newest-first, sans inversion
    calculation_cotes = _filter_cotes(raw_selected, mode)  # >=10x exclus des calculs
    if len(calculation_cotes) < 1:
        return (f"⚠️ Analyse indisponible : aucun tour ordinaire (<10x) dans la fenêtre "
                f"sélectionnée de {window_size} tour(s). Aucun résultat n'est inventé."), None

    history = get_user_history(cid)
    history.setdefault("mode_cotes", {m: [] for m in MODES})
    if rounds:
        # Les tours GameData365 ont leur table ID-based dédiée. On ne fusionne
        # jamais ces tours avec les anciennes listes OCR/manuelles : cela évite
        # les doublons et préserve intégralement les anciennes valeurs en place.
        _store_user_mode_rounds(cid, mode, rounds)
    else:
        history["mode_cotes"].setdefault(mode, [])
        history["mode_cotes"][mode] = (list(raw_cotes) + history["mode_cotes"][mode])[:5000]
    user_history[str(cid)] = history
    save_user_history()

    meta = compute_predictions(calculation_cotes, mode, raw_selected=raw_selected, window_diagnostics=window_diagnostics)
    if meta is None:
        return "⚠️ Impossible d'extraire suffisamment de cotes exploitables.", None
    live_loss_context = _live_loss_context()
    meta["live_loss_context"] = live_loss_context
    meta["live_loss_feedback_similarity"] = _live_loss_feedback_similarity(mode, live_loss_context)
    meta.setdefault("module_signals", {})["live_loss_risk_diagnostic"] = round(float(live_loss_context.get("risk_index", 0))/100.0, 3)
    independent_model_forecasts = None
    if rounds and isinstance(rounds[0], dict) and rounds[0].get("round_id"):
        independent_model_forecasts = _save_model_forecast_snapshot(calculation_cotes, mode, rounds[0])
    if mode == "ultra":
        ultra_ok, ultra_message = filtre_ultra(calculation_cotes, raw_selected)
        if not ultra_ok:
            return ultra_message, None

    last = list(calculation_cotes[:20])  # séquence newest-first réellement utilisée
    timing_context = {
        "context": meta.get("context"),
        "pattern_key": meta.get("pattern_key"),
        "features": meta.get("features", {}),
        "live_loss_context": live_loss_context,
        "mode": mode
    }
    minute_offset, second, delay_pred = calculate_deterministic_time(last, meta["score"], mode, timing_context)
    now = now_wat()
    optimal_time = now + datetime.timedelta(seconds=delay_pred)
    optimal_time_str = optimal_time.strftime("%H:%M:%S")
    window_start_dt = now + datetime.timedelta(seconds=max(0, delay_pred - 30))
    window_end_dt = now + datetime.timedelta(seconds=delay_pred + 30)
    fen_start = window_start_dt.strftime("%H:%M:%S")
    fen_end = window_end_dt.strftime("%H:%M:%S")
    fen_grosse = f"<code>{fen_start} – {fen_end}</code>"
    used_values = ", ".join(f"{x:g}x" for x in last)
    raw_values = ", ".join(f"{x:g}x" for x in raw_selected)
    excluded_high_values = ", ".join(f"{x:g}x" for x in raw_selected if x >= 10.0) or "aucune"
    raw_high_count = sum(1 for x in raw_selected if x >= 10.0)

    if mode == "2X-10X":
        title = "🎯 <b>PRÉDICTION 2X–10X</b>"
    elif mode == "grosse":
        title = "🚨 <b>PRÉDICTION GROSSE CÔTE</b>"
    else:
        title = "🔮 <b>OPPORTUNITÉ ULTRA SÉLECTIONNÉE</b>"
    metric_suffix = ""
    assurance_text = (f"{meta['assurance']:.2f}x{metric_suffix}" if meta.get("assurance") is not None else "Non estimable")
    reliability_text = (f"{meta['fiabilite']:.2f}x{metric_suffix}" if meta.get("fiabilite") is not None else "Non estimable")
    relevance_text = f"{meta['pertinence']:.1f} %" if meta.get("pertinence") is not None else "Non mesurée"
    evidence_text = (f"{meta.get('calibration_samples', 0)} retours comparables" if meta.get("calibration_status") == "empirical_context_matched"
                     else f"Preuve faible / non calibrée ({meta.get('calibration_samples', 0)} retours traçables)")
    target_is_validated = meta.get("recommendation_status") == "eligible_baseline_beaten"
    target_display_line = (
        f"🎯 Cible {'validée' if target_is_validated else 'expérimentale (non validée)'} : <b>{meta['target']:.2f}x</b>\n"
        + ("" if target_is_validated else "⚠️ Estimation exploratoire : validation statistique encore insuffisante, ne constitue pas un signal confirmé.\n")
    )
    result = (
        f"{title}\n"
        + target_display_line
        + f"🛡️ Assurance empirique : <b>{assurance_text}</b>\n"
        f"📍 Seuil opérationnel dynamique : <b>{meta['operational_threshold']:.2f}x</b>"
        + (" · provisoire" if meta.get("operational_threshold_provisional") else "") + "\n"
        f"🔍 Fiabilité empirique : <b>{reliability_text}</b>\n"
        "ℹ️ Assurance P20 et Fiabilité médiane = repères historiques comparables calculés dans la plage de ce mode; si les preuves ne suffisent pas, ils restent non estimables.\n"
        f"💯 Pertinence contextuelle : <b>{relevance_text}</b>\n"
        f"📚 Niveau de preuve : <b>{evidence_text}</b>\n"
        f"🤝 Accord interne non validé (diagnostic) : <b>{meta.get('model_consensus', 0.0) * 100:.1f} %</b>\n"
        f"🧪 Qualité des données : <b>{float(window_diagnostics.get('data_quality', 0.0) or 0.0) * 100:.0f} %</b> · régime : <b>{window_diagnostics.get('regime_shift', {}).get('status', 'non évalué')}</b>\n"
        + f"🚦 Vigilance petites cotes (indice non probabiliste) : <b>{live_loss_context.get('risk_level','indisponible')} · {live_loss_context.get('risk_index',0)}/100</b> · &lt;1,99x : <b>{(live_loss_context.get('window_60') or {}).get('below_1_99_count',0)}</b> · &lt;2,00x : <b>{(live_loss_context.get('window_60') or {}).get('below_2_00_count',0)}</b> · séries max 3 min (&lt;1,99x/&lt;2,00x) : <b>{(live_loss_context.get('window_180') or {}).get('max_streak_below_1_99',0)}/{(live_loss_context.get('window_180') or {}).get('max_streak_below_2_00',0)}</b>\n"
        + "📊 Fréquences conditionnelles GameData365 (estimations non validées) : " + " · ".join(
            f"{t}x " + (f"{v.get('probability') * 100:.1f}% (n={v.get('samples', 0)})" if v.get("probability") is not None else "non estimable")
            for t, v in meta.get("threshold_probabilities", {}).items()
            if t in {str(int(x)) for x in THRESHOLDS_BY_MODE.get(mode, ())}
        ) + "\n"
        + (f"🧪 Statut : <b>{meta.get('recommendation_status')}</b>\n" if meta.get("recommendation_status") != "eligible_baseline_beaten" else "")
        + (f"🔭 Événements Ultra comparables : <b>{meta.get('ultra_event_samples', 0)} · pertinence {meta.get('ultra_event_relevance', 0.0):.1f} %</b>\n" if mode == "ultra" else "")
        + f"⏰ Moment optimal : <b>{optimal_time_str}</b>\n"
        + f"🕒 Fenêtre : {fen_grosse}\n"
        + f"📊 Tours sélectionnés : {window_size}/20 ; utilisés dans les calculs : {len(last)}\n"
        + f"📥 Tours bruts sélectionnés (plus récent → plus ancien) : <code>{raw_values}</code>\n"
        + f"🧮 Valeurs réellement calculées (<10x) : <code>{used_values}</code>\n"
        + f"🚫 Valeurs >=10x conservées en historique, exclues des calculs : <code>{excluded_high_values}</code> ({raw_high_count})\n"
        + f"🔁 Repères empiriques : conservatrice {assurance_text} — médiane {reliability_text}"
    )

    selected_rounds = []
    for i, value in enumerate(raw_selected):
        source_item = rounds[i] if rounds and i < len(rounds) else {}
        selected_rounds.append({
            "round_id": str(source_item.get("round_id", "")) if isinstance(source_item, dict) else "",
            "timestamp": source_item.get("timestamp") if isinstance(source_item, dict) else None,
            "multiplier": value, "selected_index": i,
            "used_in_calculation": value < 10.0,
            "excluded_reason": None if value < 10.0 else ">=10x"
        })
    prediction_context = {
        "mode": mode, "time": now.strftime("%H:%M:%S"),
        "context": meta.get("context", "NORMAL"), "pattern_key": meta.get("pattern_key", ""),
        "target": meta["target"], "assurance": meta["assurance"],
        "operational_threshold": meta["operational_threshold"],
        "operational_threshold_basis": meta.get("operational_threshold_basis"),
        "operational_threshold_provisional": meta.get("operational_threshold_provisional", False),
        "reliability": meta.get("fiabilite", 0), "pertinence": meta.get("pertinence", 0),
        "heuristic_score": meta.get("score", 0), "model_consensus": meta.get("model_consensus", 0),
        "ultra_event_samples": meta.get("ultra_event_samples", 0),
        "ultra_event_relevance": meta.get("ultra_event_relevance", 0.0),
        "engine_strategy": meta.get("engine_strategy", mode), "delay_pred": delay_pred,
        "prediction_window_start_epoch": window_start_dt.timestamp(),
        "prediction_window_end_epoch": window_end_dt.timestamp(),
        "prediction_window_start_at": window_start_dt.isoformat(),
        "prediction_window_end_at": window_end_dt.isoformat(),
        "live_loss_context": live_loss_context,
        "live_loss_feedback_similarity": meta.get("live_loss_feedback_similarity", {}),
        "evidence_level": meta.get("evidence_level", "low"),
        "calibration_samples": meta.get("calibration_samples", 0),
        "calibration_status": meta.get("calibration_status", "insufficient_evidence"),
        "provisional_window_metrics": bool(meta.get("provisional_window_metrics", False)),
        "threshold_probabilities": meta.get("threshold_probabilities", {}),
        "target_probability": meta.get("target_probability"),
        "probability_samples": meta.get("probability_samples", 0),
        "probability_context_relevance": meta.get("probability_context_relevance"),
        "probability_source": meta.get("probability_source", "GameData365_round_context_history"),
        "probability_status": meta.get("probability_status", "insufficient_evidence"),
        "recommendation_status": meta.get("recommendation_status", "signal_non_confirme_donnees_insuffisantes"),
        "recommended": meta.get("recommended", {}),
        "features": meta.get("features", {}), "module_signals": meta.get("module_signals", {}),
        "independent_model_forecasts": independent_model_forecasts,
        "sequence": list(last), "raw_selected": selected_rounds,
        "window_size": window_size, "calculation_count": len(last),
        "window_diagnostics": window_diagnostics,
        "rounds_received": len(rounds) if rounds else len(raw_cotes),
        "parameters_snapshot": {
            "target_range": list(TARGET_RANGES.get(mode, (2.0, 5.0))),
            "window_min": 5, "window_max": 20, "calculation_max_multiplier_exclusive": 10.0,
            "sequence_lengths": list(SEQ_LENGTHS), "round_order": "newest-first"
        },
        "spike_risk": meta.get("spike_risk", 0), "compression": meta.get("compression", 0),
        "pressure": meta.get("pressure", 0), "model_version": "Miguel IA Lucky Jet V2.2"
    }
    record = {
        "prediction_id": uuid.uuid4().hex,
        "timestamp": now.strftime("%Y-%m-%d %H:%M:%S.%f WAT"),
        "mode": mode, "target": meta["target"], "assurance": meta["assurance"],
        "operational_threshold": meta["operational_threshold"],
        "fiabilite": meta["fiabilite"], "pertinence": meta["pertinence"],
        "window_size": window_size, "calculation_count": len(last),
        "outcome": "pending", "max_cote": None, "max_cote_time": None,
        "sequence": list(last), "raw_selected": selected_rounds,
        "prediction_context": prediction_context
    }
    history["records"].append(record)
    user_history[str(cid)] = history
    save_user_history()
    LAST_PREDICTIONS[cid] = {
        "prediction_id": record["prediction_id"],
        **prediction_context,
        "reliability": meta["fiabilite"], "pertinence": meta["pertinence"],
        "window": window_size, "window_diagnostics": window_diagnostics,
        "optimal_time": optimal_time_str, "window_start": fen_start, "window_end": fen_end,
        "target": meta["target"], "assurance": meta["assurance"],
        "operational_threshold": meta["operational_threshold"]
    }
    return result, record


def _prediction_feedback_markup(record):
    pid = str(record.get("prediction_id", ""))
    markup = InlineKeyboardMarkup()
    markup.add(
        InlineKeyboardButton("✅ Gain", callback_data=f"fb:{pid}:gain"),
        InlineKeyboardButton("❌ Perte", callback_data=f"fb:{pid}:perte")
    )
    markup.add(
        InlineKeyboardButton("⏪ -1 min", callback_data=f"fb:{pid}:moins1"),
        InlineKeyboardButton("⏩ +1 min", callback_data=f"fb:{pid}:plus1")
    )
    return markup

def _process_cotes_async(cotes, cid, mode):
    try:
        result_text, record = run_prediction_pipeline(cotes, cid, mode)
        if record is not None:
            bot.send_message(cid, result_text, parse_mode="HTML", reply_markup=_prediction_feedback_markup(record))
        else:
            bot.send_message(cid, result_text, parse_mode="HTML")
    except Exception as e:
        logging.error(f"Erreur pendant analyse: {e}\n{traceback.format_exc()}")
        try:
            bot.send_message(cid, f"⚠️ Erreur lors de l'analyse: {e}")
        except Exception:
            pass



# ================== COMMANDES BOT ==================
@bot.message_handler(commands=['start'])
def start_cmd(msg):
    if WEBAPP_URL:
        markup = InlineKeyboardMarkup()
        markup.add(InlineKeyboardButton("Ouvrir Miguel IA Lucky Jet", web_app=WebAppInfo(url=WEBAPP_URL)))
        bot.send_message(msg.chat.id, "🎮 <b>Miguel IA Lucky Jet</b>\nAccède à la Mini App pour lancer une analyse en direct.", parse_mode="HTML", reply_markup=markup)
    else:
        bot.send_message(msg.chat.id, "🎮 Miguel IA Lucky Jet est prêt. Configure le secret WEBAPP_URL avec l'URL publique HTTPS de la Mini App.")

@bot.message_handler(func=lambda m: m.text in ["📈 Grosse Côte", "🔮 Ultra Grosse Côte", "🎯 2X-10X"])
def choose_mode(msg):
    mapping = {"📈 Grosse Côte": "grosse", "🔮 Ultra Grosse Côte": "ultra", "🎯 2X-10X": "2X-10X"}
    mode = mapping.get(msg.text, "grosse")
    cid = msg.chat.id
    if not _has_access(cid):
        bot.send_message(cid, "⛔ Accès non autorisé ou expiré. Ouvrez la Mini App ou contactez le propriétaire.")
        return
    user_mode[cid] = mode
    bot.send_message(cid, "☁️ Récupération des derniers tours Lucky Jet…")
    threading.Thread(target=_fetch_and_predict_for_bot, args=(cid, mode), daemon=True).start()

@bot.message_handler(func=lambda m: m.text == "📜 Historique")
def show_history(msg):
    cid = msg.chat.id
    if not _has_access(cid):
        bot.send_message(cid, "⛔ Accès non autorisé ou expiré.")
        return
    history = get_user_history(cid)
    records = history.get("records", [])
    if not records:
        bot.send_message(cid, "📜 <b>Historique</b>\n\nAucune prédiction enregistrée.", parse_mode="HTML")
        return
    lines = ["📜 <b>HISTORIQUE DES PRÉDICTIONS (20 DERNIÈRES)</b>\n"]
    for i, r in enumerate(records[-20:], 1):
        outcome_emoji = {"gain": "✅", "perte": "❌", "moins1": "⏪", "plus1": "⏩", "pending": "⏳"}.get(r.get("outcome", "pending"), "⏳")
        mc = r.get("max_cote")
        max_str = f"{mc}x" if mc is not None else "—"
        assurance_value = r.get("assurance")
        reliability_value = r.get("fiabilite")
        relevance_value = r.get("pertinence")
        try: assurance_str = f"{float(assurance_value):.2f}x" if assurance_value is not None else "Non calibrée"
        except (TypeError, ValueError): assurance_str = "Non calibrée"
        try: reliability_str = f"{float(reliability_value):.2f}x" if reliability_value is not None else "Non calibrée"
        except (TypeError, ValueError): reliability_str = "Non calibrée"
        try: relevance_str = f"{float(relevance_value):.1f}%" if relevance_value is not None else "Non mesurée"
        except (TypeError, ValueError): relevance_str = "Non mesurée"
        recommendation_status = (r.get("prediction_context") or {}).get("recommendation_status")
        target_display = (f"{float(r.get('target')):.2f}x" if r.get("target") is not None else "Non calculée")
        if recommendation_status != "eligible_baseline_beaten":
            target_display += " (expérimentale)"
        lines.append(
            f"{i}. [{r.get('timestamp', '?')}]\n"
            f"   Mode: {r.get('mode','?')} | Cible: {target_display} | Max réel: {max_str}\n"
            f"   Assurance P20: {assurance_str} | Fiabilité médiane: {reliability_str} | Pertinence: {relevance_str}\n"
            f"   Heure du max: {r.get('max_cote_time') or '—'} | Seuil: {r.get('operational_threshold') or r.get('prediction_context', {}).get('operational_threshold', '—')}x\n"
            f"   Résultat: {outcome_emoji} {r.get('outcome','pending')}"
        )
    bot.send_message(cid, "\n".join(lines), parse_mode="HTML")


@bot.message_handler(func=lambda m: m.text == "📊 Stats")
def show_stats(msg):
    cid = msg.chat.id
    if not _has_access(cid):
        bot.send_message(cid, "⛔ Accès non autorisé ou expiré.")
        return
    history = get_user_history(cid)
    records = history.get("records", [])
    traceable = _traceable_feedback_records(cid=cid)
    wins = sum(1 for r in traceable if r.get("outcome") == "gain")
    losses = sum(1 for r in traceable if r.get("outcome") == "perte")
    target_labeled = [r for r in traceable if r.get("target_hit") is not None]
    target_hits = sum(1 for r in target_labeled if r.get("target_hit") is True)
    target_rate = (target_hits / len(target_labeled) * 100.0) if target_labeled else None
    overestimation_risk = (100.0 - target_rate) if target_rate is not None else None
    timing = sum(1 for r in records if r.get("outcome") in ("moins1", "plus1")
                 and r.get("prediction_id") and isinstance(r.get("prediction_context"), dict)
                 and (r.get("prediction_context") or {}).get("mode") == r.get("mode"))
    unverified = max(0, len(records) - len(traceable) - timing)
    judged = wins + losses
    success_rate = round(wins / judged * 100, 1) if judged > 0 else 0.0
    target_rate_text = f"{target_rate:.1f}%" if target_rate is not None else "non mesuré"
    overestimation_text = f"{overestimation_risk:.1f}%" if overestimation_risk is not None else "non mesuré"
    text = (
        f"📊 <b>STATISTIQUES MIGUEL IA V2</b>\n\n"
        f"📚 Prédictions dans l'historique : {len(records)}\n"
        f"🔬 Retours directionnels V2 traçables : {len(traceable)}\n"
        f"✅ Gains au seuil opérationnel enregistré : {wins}\n"
        f"❌ Pertes au seuil opérationnel enregistré : {losses}\n"
        f"📈 Taux de gain au seuil opérationnel : {success_rate:.1f}%\n"
        f"🎯 Atteinte de la cible expérimentale : {target_hits}/{len(target_labeled)} ({target_rate_text})\n"
        f"⚠️ Risque de surestimation de la cible expérimentale : {overestimation_text}\n"
        f"⏱️ Feedbacks de timing : {timing}\n"
        f"🗂️ Retours non vérifiables : {unverified}\n\n"
        f"Les anciens retours sans séquence et contexte complets restent conservés, mais ne sont pas utilisés pour valider les performances du moteur."
    )
    bot.send_message(cid, text, parse_mode="HTML")


@bot.message_handler(func=lambda m: m.text == "🔄 Réentraînement IA")
def handle_retrain(message):
    cid = message.chat.id
    if not OWNER_TELEGRAM_ID or str(cid) != OWNER_TELEGRAM_ID:
        bot.reply_to(message, "⛔ Le réentraînement manuel est réservé au propriétaire.")
        return
    bot.send_message(cid, "🔄 Réajustement adaptatif en cours... Merci de patienter.")
    try:
        summary = manual_retrain()
        txt = "✅ <b>Réentraînement terminé.</b>\n\n"
        for mode in MODES:
            ms = summary.get(mode, {})
            weights = ms.get("new_SEQ_WEIGHTS", {})
            thresh = ms.get("new_PATTERN_THRESHOLD", "?")
            offset = ms.get("new_minute_offset_base", "?")
            counts = ms.get("counts", {})
            txt += f"<b>{mode}</b>:\n"
            for L in sorted(weights.keys()):
                g = counts.get(L, {}).get("g", 0)
                p = counts.get(L, {}).get("p", 0)
                txt += f"  • Seq{L}: {weights[L]} (g={g}/p={p})\n"
            txt += f"  • Seuil de motifs: {thresh} | Délai initial de secours (inchangé): {offset} min\n\n"
        txt += "Les changements ont été sauvegardés."
        bot.send_message(cid, txt, parse_mode="HTML")
    except Exception as e:
        bot.send_message(cid, f"⚠️ Erreur lors du réentraînement: {e}")

# ================== HANDLER PHOTO ==================
@bot.message_handler(content_types=['photo'])
def on_photo(m):
    bot.reply_to(m, "Les captures d'écran ne sont plus utilisées. Ouvre Miguel IA Lucky Jet : les tours sont récupérés via GameData365.")

# ================== CALLBACK FEEDBACK ==================
def _find_prediction_record(cid, prediction_id):
    history = get_user_history(cid)
    return next((r for r in reversed(history.get("records", []))
                 if r.get("prediction_id") == prediction_id), None)

@bot.callback_query_handler(func=lambda call: call.data in ["gain", "perte", "moins1", "plus1"] or str(call.data).startswith("fb:"))
def feedback_handler(call):
    cid = call.from_user.id
    parts = str(call.data).split(":")
    if len(parts) == 3 and parts[0] == "fb":
        prediction_id, outcome = parts[1], parts[2]
    else:
        outcome = str(call.data)
        pending = next((r for r in reversed(get_user_history(cid).get("records", []))
                        if r.get("outcome") == "pending"), None)
        prediction_id = pending.get("prediction_id") if pending else None
    if outcome not in ("gain", "perte", "moins1", "plus1") or not prediction_id:
        bot.answer_callback_query(call.id, "Prédiction introuvable ou feedback invalide.", show_alert=True)
        return
    record = _find_prediction_record(cid, prediction_id)
    if not record or record.get("outcome") != "pending":
        bot.answer_callback_query(call.id, "Cette prédiction a déjà reçu un retour.", show_alert=True)
        return
    if outcome in ("moins1", "plus1"):
        ok, message_text = _apply_feedback_record(cid, record, outcome, None, None)
        bot.answer_callback_query(call.id, "Retour de timing enregistré." if ok else message_text, show_alert=not ok)
        if ok:
            bot.send_message(cid, "✅ " + message_text)
        return
    bot.answer_callback_query(call.id, "Indiquez le maximum réellement atteint.")
    prompt = bot.send_message(cid, "Quel multiplicateur maximal a été atteint ? Exemple : 4.8x")
    bot.register_next_step_handler(prompt, _telegram_feedback_max_step, cid, prediction_id, outcome)

def _telegram_feedback_max_step(message, cid, prediction_id, outcome):
    value, _ = parse_manual_feedback(message.text or "")
    if value is None or not (1.0 <= value <= 10000.0):
        prompt = bot.send_message(cid, "Valeur invalide. Envoyez le maximum atteint, par exemple 4.8x.")
        bot.register_next_step_handler(prompt, _telegram_feedback_max_step, cid, prediction_id, outcome)
        return
    record = _find_prediction_record(cid, prediction_id)
    if not record:
        bot.send_message(cid, "⚠️ Prédiction introuvable.")
        return
    threshold = float(record.get("operational_threshold") or record.get("prediction_context", {}).get("operational_threshold") or record.get("target") or TARGET_RANGES[record.get("mode", "grosse")][0])
    if not validate_feedback(threshold, value, outcome):
        prompt = bot.send_message(cid, f"Retour incohérent avec le seuil opérationnel de {threshold:g}x. Vérifiez Gain/Perte et renvoyez le maximum réel.")
        bot.register_next_step_handler(prompt, _telegram_feedback_max_step, cid, prediction_id, outcome)
        return
    prompt = bot.send_message(cid, "Heure du maximum (facultatif) : HH:MM ou HH:MM:SS. Envoyez — si vous ne la connaissez pas.")
    bot.register_next_step_handler(prompt, _telegram_feedback_time_step, cid, prediction_id, outcome, value)

def _telegram_feedback_time_step(message, cid, prediction_id, outcome, max_cote):
    max_time = (message.text or "").strip()
    if max_time in ("—", "-", "0", "/skip", ""):
        max_time = ""
    elif not re.fullmatch(r"(?:[01]\d|2[0-3]):[0-5]\d(?::[0-5]\d)?", max_time):
        prompt = bot.send_message(cid, "Format invalide. Envoyez HH:MM ou HH:MM:SS, ou — si vous ne connaissez pas l'heure.")
        bot.register_next_step_handler(prompt, _telegram_feedback_time_step, cid, prediction_id, outcome, max_cote)
        return
    record = _find_prediction_record(cid, prediction_id)
    if not record:
        bot.send_message(cid, "⚠️ Prédiction introuvable.")
        return
    ok, message_text = _apply_feedback_record(cid, record, outcome, max_cote, max_time)
    bot.send_message(cid, ("✅ " if ok else "⚠️ ") + message_text)


# ================== GAMEDATA365 + MINI APP ==================
GAMEDATA365_API_KEY = os.getenv("GAMEDATA365_API_KEY", "").strip()
GAMEDATA365_GAME_ID = os.getenv("GAMEDATA365_GAME_ID", "lucky_jet").strip() or "lucky_jet"
GAMEDATA365_HISTORY_URL = os.getenv("GAMEDATA365_HISTORY_URL", "https://api.gamedata365.com/v1/crash/history").strip()
OWNER_TELEGRAM_ID = "5898261434"  # Propriétaire unique autorisé au collecteur GameData365
LIVE_LOSS_OWNER_PRESENCE_SECONDS = 90
TELEGRAM_INITDATA_MAX_AGE = int(os.getenv("TELEGRAM_INITDATA_MAX_AGE", "86400"))

with _db_lock:
    with _get_db() as conn:
        conn.executescript("""
        CREATE TABLE IF NOT EXISTS access_grants (
            telegram_id TEXT PRIMARY KEY,
            expires_at TEXT,
            revoked INTEGER DEFAULT 0,
            created_at TEXT NOT NULL,
            created_by TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS live_rounds (
            round_id TEXT PRIMARY KEY,
            game_id TEXT NOT NULL,
            multiplier REAL NOT NULL,
            round_timestamp TEXT,
            received_at TEXT NOT NULL,
            source_position INTEGER DEFAULT 0,
            first_seen_at TEXT DEFAULT ''
        );
        CREATE TABLE IF NOT EXISTS round_context_examples (
            round_id TEXT PRIMARY KEY, game_id TEXT NOT NULL, multiplier REAL NOT NULL,
            round_timestamp TEXT NOT NULL, received_at TEXT NOT NULL, source_position INTEGER DEFAULT 0,
            context_sample_count INTEGER NOT NULL, context_json TEXT NOT NULL
        );
        CREATE INDEX IF NOT EXISTS idx_live_rounds_game_time ON live_rounds(game_id, round_timestamp);
        CREATE INDEX IF NOT EXISTS idx_round_context_game_time ON round_context_examples(game_id, round_timestamp);
        CREATE TABLE IF NOT EXISTS model_forecast_snapshots (
            forecast_id TEXT PRIMARY KEY,
            anchor_round_id TEXT NOT NULL,
            game_id TEXT NOT NULL,
            mode TEXT NOT NULL,
            created_at REAL NOT NULL,
            features_json TEXT NOT NULL,
            forecasts_json TEXT NOT NULL,
            outcome_round_id TEXT,
            outcome_multiplier REAL,
            resolved_at REAL,
            UNIQUE(anchor_round_id, mode)
        );
        CREATE INDEX IF NOT EXISTS idx_model_forecasts_mode_time
            ON model_forecast_snapshots(mode, created_at, outcome_round_id);
        CREATE TABLE IF NOT EXISTS live_loss_events (
            round_id TEXT PRIMARY KEY, game_id TEXT NOT NULL, multiplier REAL NOT NULL,
            round_timestamp TEXT, event_epoch REAL NOT NULL, timestamp_source TEXT NOT NULL,
            observed_at TEXT NOT NULL, below_1_99 INTEGER NOT NULL, below_2_00 INTEGER NOT NULL,
            context_json TEXT NOT NULL DEFAULT '{}'
        );
        CREATE INDEX IF NOT EXISTS idx_live_loss_events_game_epoch
            ON live_loss_events(game_id, event_epoch);
        CREATE TABLE IF NOT EXISTS live_loss_windows (
            game_id TEXT NOT NULL, duration_seconds INTEGER NOT NULL, window_end_epoch INTEGER NOT NULL,
            window_start_epoch REAL NOT NULL, round_count INTEGER NOT NULL,
            below_1_99_count INTEGER NOT NULL, below_2_00_count INTEGER NOT NULL,
            below_1_99_ratio REAL NOT NULL, below_2_00_ratio REAL NOT NULL,
            trailing_streak_below_1_99 INTEGER NOT NULL, trailing_streak_below_2_00 INTEGER NOT NULL,
            max_streak_below_1_99 INTEGER NOT NULL, max_streak_below_2_00 INTEGER NOT NULL,
            volatility REAL, entropy REAL, trend REAL, momentum REAL,
            risk_index INTEGER NOT NULL, similar_windows INTEGER NOT NULL DEFAULT 0,
            similar_adverse_rate REAL, context_json TEXT NOT NULL DEFAULT '{}', created_at TEXT NOT NULL,
            PRIMARY KEY(game_id, duration_seconds, window_end_epoch)
        );
        CREATE INDEX IF NOT EXISTS idx_live_loss_windows_history
            ON live_loss_windows(game_id, duration_seconds, window_end_epoch);
        CREATE TABLE IF NOT EXISTS live_loss_prediction_rounds (
            prediction_id TEXT NOT NULL, round_id TEXT NOT NULL, chat_id TEXT NOT NULL,
            mode TEXT NOT NULL, multiplier REAL NOT NULL, event_epoch REAL NOT NULL,
            below_1_99 INTEGER NOT NULL, below_2_00 INTEGER NOT NULL,
            timestamp_source TEXT NOT NULL DEFAULT 'game_timestamp', linked_at TEXT NOT NULL,
            PRIMARY KEY(prediction_id, round_id)
        );
        CREATE INDEX IF NOT EXISTS idx_loss_prediction_id
            ON live_loss_prediction_rounds(prediction_id);
        CREATE TABLE IF NOT EXISTS live_loss_tracker_state (
            game_id TEXT PRIMARY KEY, last_poll_epoch REAL, last_success_epoch REAL,
            last_error TEXT, poll_count INTEGER NOT NULL DEFAULT 0,
            new_rounds_count INTEGER NOT NULL DEFAULT 0, coverage_warning TEXT,
            updated_at TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS live_loss_owner_presence (
            owner_id TEXT PRIMARY KEY, last_seen_epoch REAL NOT NULL,
            expires_at_epoch REAL NOT NULL, updated_at TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS service_leases (
            service_name TEXT PRIMARY KEY, owner_id TEXT NOT NULL, lease_until REAL NOT NULL,
            updated_at TEXT NOT NULL
        );
        """)
        live_cols = {row[1] for row in conn.execute("PRAGMA table_info(live_rounds)").fetchall()}
        if "source_position" not in live_cols:
            conn.execute("ALTER TABLE live_rounds ADD COLUMN source_position INTEGER DEFAULT 0")
        if "first_seen_at" not in live_cols:
            conn.execute("ALTER TABLE live_rounds ADD COLUMN first_seen_at TEXT DEFAULT ''")
        loss_link_cols = {row[1] for row in conn.execute("PRAGMA table_info(live_loss_prediction_rounds)").fetchall()}
        if "timestamp_source" not in loss_link_cols:
            conn.execute("ALTER TABLE live_loss_prediction_rounds ADD COLUMN timestamp_source TEXT NOT NULL DEFAULT 'game_timestamp'")

def _telegram_user_from_init_data(init_data):
    if not BOT_TOKEN or BOT_TOKEN == "TON_BOT_TOKEN_ICI":
        raise ValueError("BOT_TOKEN non configuré")
    parsed = urllib.parse.parse_qs(init_data, keep_blank_values=True)
    received_hash = parsed.pop("hash", [""])[0]
    if not received_hash:
        raise ValueError("Signature Telegram absente")
    pairs = [f"{k}={v[0]}" for k, v in parsed.items()]
    data_check_string = "\n".join(sorted(pairs))
    secret_key = hmac.new(b"WebAppData", BOT_TOKEN.encode(), hashlib.sha256).digest()
    expected = hmac.new(secret_key, data_check_string.encode(), hashlib.sha256).hexdigest()
    if not hmac.compare_digest(expected, received_hash):
        raise ValueError("Signature Telegram invalide")
    auth_date = int(parsed.get("auth_date", ["0"])[0])
    if auth_date <= 0 or auth_date > time.time() + 300 or time.time() - auth_date > TELEGRAM_INITDATA_MAX_AGE:
        raise ValueError("Session Telegram expirée")
    user = json.loads(parsed.get("user", ["{}"]) [0])
    if not user.get("id"):
        raise ValueError("Utilisateur Telegram absent")
    return user

def _has_access(telegram_id):
    tid = str(telegram_id)
    if OWNER_TELEGRAM_ID and tid == OWNER_TELEGRAM_ID:
        return True
    with _db_lock:
        with _get_db() as conn:
            row = conn.execute("SELECT expires_at, revoked FROM access_grants WHERE telegram_id=?", (tid,)).fetchone()
    if not row or row["revoked"]:
        return False
    try:
        expiry = datetime.datetime.fromisoformat(row["expires_at"])
        if expiry.tzinfo is None:
            expiry = expiry.replace(tzinfo=WAT)
        return expiry > now_wat()
    except Exception:
        return False

class MiniAppAuthenticationError(Exception):
    pass

def _require_miniapp_user():
    init_data = request.headers.get("X-Telegram-Init-Data", "") or request.args.get("initData", "")
    try:
        user = _telegram_user_from_init_data(init_data)
    except (ValueError, TypeError) as exc:
        raise MiniAppAuthenticationError(str(exc)) from exc
    if not _has_access(user["id"]):
        raise PermissionError("Accès non autorisé ou expiré")
    return user

def _game_timestamp_epoch(value):
    try:
        if isinstance(value, (int, float)) or (isinstance(value, str) and value.strip().replace(".", "", 1).isdigit()):
            epoch = float(value)
            if epoch > 1e12:
                epoch /= 1000.0
            return epoch
        parsed = datetime.datetime.fromisoformat(str(value).replace("Z", "+00:00"))
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=datetime.timezone.utc)
        return parsed.timestamp()
    except (TypeError, ValueError, OverflowError, OSError):
        return None

def _archive_round_context_examples():
    """Construit une mémoire durable de contextes pré-tour à partir de tous les tours archivés."""
    try:
        with _db_lock:
            with _get_db() as conn:
                rows = conn.execute(
                    "SELECT round_id,multiplier,round_timestamp,received_at,source_position FROM live_rounds WHERE game_id=? AND round_timestamp IS NOT NULL AND round_timestamp!=''",
                    (GAMEDATA365_GAME_ID,)
                ).fetchall()
                existing = {r[0] for r in conn.execute(
                    "SELECT round_id FROM round_context_examples WHERE game_id=?", (GAMEDATA365_GAME_ID,)
                ).fetchall()}
        ordered = []
        for row in rows:
            epoch = _game_timestamp_epoch(row["round_timestamp"])
            if epoch is not None:
                ordered.append((epoch, row))
        ordered.sort(key=lambda item: (item[0], str(item[1]["received_at"]), -int(item[1]["source_position"] or 0)), reverse=True)
        inserted = 0
        for index, (_, row) in enumerate(ordered):
            # Les contextes sont pré-tour : l'arrivée de tours plus récents ne change
            # jamais les 20 tours plus anciens d'un round déjà contextualisé.
            if row["round_id"] in existing:
                continue
            older_rows = ordered[index + 1:index + 21]
            older_values = []
            for _, older in older_rows:
                try:
                    value = float(older["multiplier"])
                    if 1.0 <= value < 10.0:
                        older_values.append(value)
                except (TypeError, ValueError):
                    continue
            if len(older_values) < 5:
                continue
            context = extract_features(older_values)
            with _db_lock:
                with _get_db() as conn:
                    conn.execute("""INSERT INTO round_context_examples
                        (round_id,game_id,multiplier,round_timestamp,received_at,source_position,context_sample_count,context_json)
                        VALUES(?,?,?,?,?,?,?,?) ON CONFLICT(round_id) DO UPDATE SET
                        context_json=CASE WHEN excluded.context_sample_count>round_context_examples.context_sample_count
                                          THEN excluded.context_json ELSE round_context_examples.context_json END,
                        context_sample_count=MAX(round_context_examples.context_sample_count,excluded.context_sample_count)""",
                        (row["round_id"], GAMEDATA365_GAME_ID, float(row["multiplier"]), str(row["round_timestamp"]),
                         str(row["received_at"]), int(row["source_position"] or 0), len(older_values),
                         json.dumps(context, ensure_ascii=False)))
            if row["round_id"] not in existing:
                inserted += 1
        logging.info("[ROUND CONTEXT] Exemples contextuels disponibles=%s nouveaux=%s", len(ordered), inserted)
        return {"total_rounds": len(ordered), "new_contexts": inserted}
    except Exception:
        logging.exception("[ROUND CONTEXT] Impossible de construire la mémoire historique")
        return {"total_rounds": 0, "new_contexts": 0, "error": True}


def _jeffreys_probability(hits, total):
    """Estimateur binomial Beta(1/2,1/2), retourné avec son effectif."""
    if total <= 0:
        return None
    return round((float(hits) + 0.5) / (float(total) + 1.0), 6)


def _build_independent_model_forecasts(cotes, mode, anchor_round):
    """Construit quatre probabilités distinctes à partir des seules données antérieures à l'ancre.

    Markov = transitions conditionnelles sur les trois derniers résultats;
    Bayes = fréquence a priori de chaque seuil;
    tendance/momentum = fréquences conditionnelles aux contextes historiques proches.
    Chaque estimateur produit les mêmes événements binaires (multiplicateur >= seuil).
    """
    if not isinstance(anchor_round, dict) or not anchor_round.get("round_id"):
        return {"status": "missing_anchor", "models": {}}
    anchor_epoch = _game_timestamp_epoch(anchor_round.get("timestamp"))
    if anchor_epoch is None:
        return {"status": "invalid_anchor_timestamp", "models": {}}
    try:
        with _db_lock:
            with _get_db() as conn:
                rows = conn.execute(
                    "SELECT round_id,multiplier,round_timestamp FROM live_rounds WHERE game_id=? AND round_timestamp IS NOT NULL AND round_timestamp!=''",
                    (GAMEDATA365_GAME_ID,)
                ).fetchall()
                context_rows = conn.execute(
                    "SELECT multiplier,round_timestamp,context_json FROM round_context_examples WHERE game_id=? AND context_sample_count>=5",
                    (GAMEDATA365_GAME_ID,)
                ).fetchall()
        history = []
        for row in rows:
            epoch = _game_timestamp_epoch(row["round_timestamp"])
            if epoch is None or epoch > anchor_epoch:
                continue
            try:
                value = float(row["multiplier"])
                if value >= 1.0 and math.isfinite(value):
                    history.append((epoch, str(row["round_id"]), value))
            except (TypeError, ValueError):
                continue
        history.sort(key=lambda item: (item[0], item[1]))
        anchor_index = next((i for i, item in enumerate(history)
                             if item[1] == str(anchor_round["round_id"])), None)
        if anchor_index is None:
            return {"status": "anchor_not_in_history", "models": {}}
        # Coupe explicitement toute ligne après l'ancre, y compris en cas d'horodatages égaux.
        history = history[:anchor_index + 1]
        values = [item[2] for item in history]
        thresholds = list(THRESHOLDS_BY_MODE.get(mode, (2.0, 5.0, 10.0)))
        current_features = extract_features(list(cotes or [])[:20])
        # Markov : l'état est formé des trois derniers tours ordinaires (<10x),
        # mais le résultat suivant reste étiqueté même s'il vaut >=10x.
        ordinary_current = [float(v) for v in list(cotes or [])[:20] if 1.0 <= float(v) < 10.0]
        current_state = tuple(round(v, 1) for v in reversed(ordinary_current[:3])) if len(ordinary_current) >= 3 else ()
        markov_outcomes = []
        ordinary_buffer = []
        if len(current_state) == 3:
            for outcome in values:
                if len(ordinary_buffer) >= 3 and tuple(round(v, 1) for v in ordinary_buffer[-3:]) == current_state:
                    markov_outcomes.append(outcome)
                # Les hautes cotes sont des issues valides, pas des variables d'état ordinaires.
                if 1.0 <= outcome < 10.0:
                    ordinary_buffer.append(outcome)
        # Contextes historiques : les features sont enregistrées avant le résultat ciblé.
        trend_obs, momentum_obs = [], []
        for row in context_rows:
            epoch = _game_timestamp_epoch(row["round_timestamp"])
            if epoch is None or epoch >= anchor_epoch:
                continue
            try:
                feats = json.loads(row["context_json"] or "{}")
                actual = float(row["multiplier"])
                if not math.isfinite(actual):
                    continue
                if feats.get("trend") is not None:
                    trend_obs.append((float(feats["trend"]), actual))
                if feats.get("momentum") is not None:
                    momentum_obs.append((float(feats["momentum"]), actual))
            except (TypeError, ValueError, json.JSONDecodeError):
                continue

        def conditional_nearest(observations, key):
            current = float(current_features.get(key, 0.0))
            if not observations:
                return []
            distances = sorted((abs(x-current), y) for x, y in observations)
            # Les 40 voisins sont sélectionnés exclusivement parmi les résultats antérieurs.
            return [y for _, y in distances[:min(40, len(distances))]]

        trend_outcomes = conditional_nearest(trend_obs, "trend")
        momentum_outcomes = conditional_nearest(momentum_obs, "momentum")
        models = {}
        for model_name, sample in (
            ("markov", markov_outcomes), ("bayes", values),
            ("trend", trend_outcomes), ("momentum", momentum_outcomes)
        ):
            by_threshold = {}
            for threshold in thresholds:
                hits = sum(1 for value in sample if value >= float(threshold))
                n = len(sample)
                by_threshold[str(int(threshold))] = {
                    "probability": _jeffreys_probability(hits, n) if n else None,
                    "hits": hits, "samples": n,
                    "status": "forecast_available" if n >= 20 else "insufficient_training_history"
                }
            models[model_name] = by_threshold
        return {
            "status": "forecast_created",
            "anchor_round_id": str(anchor_round["round_id"]),
            "history_rounds": len(values), "thresholds": [int(x) for x in thresholds],
            "models": models
        }
    except Exception as exc:
        logging.exception("[MODEL FORECAST] Construction impossible")
        return {"status": "forecast_error", "error": str(exc), "models": {}}


def _save_model_forecast_snapshot(cotes, mode, anchor_round):
    """Enregistre une prévision pré-résultat; l'issue sera liée à un tour futur observé."""
    forecast = _build_independent_model_forecasts(cotes, mode, anchor_round)
    if forecast.get("status") != "forecast_created":
        return forecast
    created_at = time.time()
    forecast_id = uuid.uuid4().hex
    features = extract_features(list(cotes or [])[:20])
    with _db_lock:
        with _get_db() as conn:
            conn.execute("""INSERT OR IGNORE INTO model_forecast_snapshots
                (forecast_id,anchor_round_id,game_id,mode,created_at,features_json,forecasts_json)
                VALUES(?,?,?,?,?,?,?)""",
                (forecast_id, str(anchor_round["round_id"]), GAMEDATA365_GAME_ID, mode,
                 created_at, json.dumps(features, ensure_ascii=False),
                 json.dumps(forecast["models"], ensure_ascii=False)))
            saved = conn.execute("SELECT forecast_id FROM model_forecast_snapshots WHERE anchor_round_id=? AND mode=?",
                                 (str(anchor_round["round_id"]), mode)).fetchone()
    forecast["forecast_id"] = saved[0] if saved else forecast_id
    forecast["status"] = "forecast_saved" if saved else "forecast_not_saved"
    return forecast


def _resolve_model_forecast_snapshots():
    """Associe chaque snapshot au premier tour réellement apparu après sa création."""
    resolved = 0
    try:
        with _db_lock:
            with _get_db() as conn:
                pending = conn.execute("SELECT forecast_id,created_at,anchor_round_id,mode FROM model_forecast_snapshots WHERE outcome_round_id IS NULL ORDER BY created_at").fetchall()
                rounds = conn.execute("SELECT round_id,multiplier,round_timestamp,first_seen_at,received_at FROM live_rounds WHERE game_id=?", (GAMEDATA365_GAME_ID,)).fetchall()
                parsed = []
                for row in rounds:
                    round_epoch = _game_timestamp_epoch(row["round_timestamp"])
                    seen_epoch = _game_timestamp_epoch(row["first_seen_at"] or row["received_at"])
                    if round_epoch is not None and seen_epoch is not None:
                        parsed.append((round_epoch, seen_epoch, str(row["round_id"]), float(row["multiplier"])))
                parsed.sort(key=lambda item: (item[0], item[2]))
                for forecast in pending:
                    anchor_row = next((r for r in parsed if r[2] == str(forecast["anchor_round_id"])), None)
                    anchor_epoch = anchor_row[0] if anchor_row else float("-inf")
                    candidates = [r for r in parsed if r[0] > anchor_epoch
                                  and r[1] > float(forecast["created_at"])
                                  and r[2] != str(forecast["anchor_round_id"])]
                    if not candidates:
                        continue
                    # Une issue ne valide qu'un snapshot par mode; évite les doublons si
                    # plusieurs prédictions ont été émises avant le round suivant.
                    candidate = candidates[0]
                    already = conn.execute("SELECT 1 FROM model_forecast_snapshots WHERE mode=? AND outcome_round_id=? LIMIT 1",
                                           (forecast["mode"], candidate[2])).fetchone()
                    if already:
                        continue
                    cur = conn.execute("UPDATE model_forecast_snapshots SET outcome_round_id=?,outcome_multiplier=?,resolved_at=? WHERE forecast_id=? AND outcome_round_id IS NULL",
                                       (candidate[2], candidate[3], time.time(), forecast["forecast_id"]))
                    resolved += max(0, cur.rowcount)
        if resolved:
            logging.info("[MODEL FORECAST] %s snapshots résolus avec un résultat GameData365 ultérieur", resolved)
        return {"resolved": resolved}
    except Exception as exc:
        logging.exception("[MODEL FORECAST] Résolution impossible")
        return {"resolved": resolved, "error": str(exc)}


def _model_forecast_validation_summary(mode):
    """Scores indépendants par modèle/seuil; comparaison à une fréquence historique walk-forward."""
    output = {"status": "insufficient_out_of_sample_evidence", "models": {}}
    try:
        with _db_lock:
            with _get_db() as conn:
                rows = conn.execute("SELECT created_at,forecasts_json,outcome_multiplier FROM model_forecast_snapshots WHERE mode=? AND outcome_round_id IS NOT NULL ORDER BY created_at",
                                    (mode,)).fetchall()
        thresholds = THRESHOLDS_BY_MODE.get(mode, (2.0, 5.0, 10.0))
        for model_name in ("markov", "bayes", "trend", "momentum"):
            model_result = {}
            for threshold in thresholds:
                key = str(int(threshold))
                pairs, baseline_brier, baseline_logloss, prior_labels = [], [], [], []
                for row in rows:
                    try:
                        forecasts = json.loads(row["forecasts_json"] or "{}")
                        item = forecasts.get(model_name, {}).get(key, {})
                        p = item.get("probability")
                        if p is None or item.get("status") != "forecast_available":
                            continue
                        p = min(1.0-1e-9, max(1e-9, float(p)))
                        y = 1.0 if float(row["outcome_multiplier"]) >= float(threshold) else 0.0
                        if len(prior_labels) >= 5:
                            p0 = min(1.0-1e-9, max(1e-9, (sum(prior_labels)+0.5)/(len(prior_labels)+1.0)))
                            baseline_brier.append((p0-y)**2)
                            baseline_logloss.append(-(y*math.log(p0)+(1-y)*math.log(1-p0)))
                        pairs.append((p,y))
                        prior_labels.append(y)
                    except (TypeError, ValueError, json.JSONDecodeError):
                        continue
                n = len(pairs)
                brier = sum((p-y)**2 for p,y in pairs)/n if n else None
                logloss = sum(-(y*math.log(p)+(1-y)*math.log(1-p)) for p,y in pairs)/n if n else None
                bins = []
                for b in range(5):
                    lo, hi = b/5.0, (b+1)/5.0
                    members = [(p,y) for p,y in pairs if lo <= p < hi or (b == 4 and p == 1.0)]
                    if members:
                        bins.append({"range":[round(lo,1),round(hi,1)],"count":len(members),
                                     "mean_predicted":round(sum(p for p,_ in members)/len(members),4),
                                     "observed_rate":round(sum(y for _,y in members)/len(members),4)})
                ece = (sum(x["count"]*abs(x["mean_predicted"]-x["observed_rate"]) for x in bins)/n) if n else None
                baseline_b = sum(baseline_brier)/len(baseline_brier) if baseline_brier else None
                baseline_l = sum(baseline_logloss)/len(baseline_logloss) if baseline_logloss else None
                ready = n >= 30 and len(baseline_brier) >= 30
                beats = bool(ready and brier + 0.005 < baseline_b and logloss <= baseline_l + 0.01 and ece <= 0.15)
                model_result[key] = {
                    "evaluations": n, "brier_score": round(brier,4) if brier is not None else None,
                    "log_loss": round(logloss,4) if logloss is not None else None,
                    "baseline_walk_forward_brier": round(baseline_b,4) if baseline_b is not None else None,
                    "baseline_walk_forward_log_loss": round(baseline_l,4) if baseline_l is not None else None,
                    "baseline_evaluations": len(baseline_brier), "expected_calibration_error": round(ece,4) if ece is not None else None,
                    "calibration_bins": bins, "beats_baseline": beats,
                    "status": "validated_against_baseline" if beats else ("evaluation_pending" if not ready else "does_not_beat_baseline")
                }
            output["models"][model_name] = model_result
        output["status"] = "evaluation_available" if any(
            v.get("evaluations",0) for model in output["models"].values() for v in model.values()
        ) else "insufficient_out_of_sample_evidence"
        output["forecast_rows"] = len(rows)
        return output
    except Exception as exc:
        logging.exception("[MODEL FORECAST] Validation summary impossible")
        output["error"] = str(exc)
        return output

def import_legacy_rounds_from_backups():
    """Fusionne uniquement les tours GameData365 des anciennes sauvegardes SQLite.

    Les anciennes prédictions, labels Gain/Perte et motifs ne sont pas importés dans
    l'apprentissage V2. Les tours sont dédupliqués par round_id dans live_rounds.
    """
    candidates = []
    for folder in (PROJECT_DIR, ARCHIVES_DIR):
        try:
            for filename in os.listdir(folder):
                lower = filename.lower()
                if filename.startswith("bot_data_") and lower.endswith((".db", ".sqlite", ".sqlite3")):
                    path = os.path.join(folder, filename)
                    if os.path.abspath(path) != os.path.abspath(DB_PATH) and os.path.isfile(path):
                        candidates.append(path)
        except OSError:
            continue
    imported = duplicates = sources = 0
    for path in sorted(set(candidates)):
        try:
            source = sqlite3.connect(f"file:{path}?mode=ro", uri=True)
            source.row_factory = sqlite3.Row
            table = source.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='live_rounds'").fetchone()
            if not table:
                source.close()
                continue
            columns = {r[1] for r in source.execute("PRAGMA table_info(live_rounds)").fetchall()}
            select_cols = ["round_id", "game_id", "multiplier", "round_timestamp", "received_at"]
            if "source_position" in columns:
                select_cols.append("source_position")
            rows = source.execute("SELECT " + ",".join(select_cols) + " FROM live_rounds").fetchall()
            source.close()
            source_imported = 0
            with _db_lock:
                with _get_db() as conn:
                    for row in rows:
                        round_id = row["round_id"]
                        if not round_id:
                            continue
                        game_id = row["game_id"] or GAMEDATA365_GAME_ID
                        if str(game_id) != str(GAMEDATA365_GAME_ID):
                            continue
                        try:
                            multiplier = float(row["multiplier"])
                        except (TypeError, ValueError):
                            continue
                        timestamp = str(row["round_timestamp"] or "")
                        if not timestamp or _game_timestamp_epoch(timestamp) is None:
                            continue
                        received = str(row["received_at"] or datetime.datetime.now(datetime.timezone.utc).isoformat())
                        position = int(row["source_position"] or 0) if "source_position" in columns else 0
                        cur = conn.execute("""INSERT OR IGNORE INTO live_rounds
                            (round_id,game_id,multiplier,round_timestamp,received_at,source_position)
                            VALUES(?,?,?,?,?,?)""",
                            (str(round_id), str(game_id), multiplier, timestamp, received, position))
                        if cur.rowcount:
                            imported += 1
                            source_imported += 1
                        else:
                            duplicates += 1
            if source_imported or rows:
                sources += 1
            logging.info("[LEGACY ROUNDS] %s : %s tours importés, %s lignes lues", os.path.basename(path), source_imported, len(rows))
        except Exception:
            logging.exception("[LEGACY ROUNDS] Échec import tours depuis %s", path)
    context_status = _archive_round_context_examples() if imported else {"new_contexts": 0}
    result = {"sources": sources, "imported": imported, "duplicates": duplicates,
              "context_examples_added": context_status.get("new_contexts", 0)}
    logging.info("[LEGACY ROUNDS] Résultat : %s", result)
    return result

LEGACY_ROUND_IMPORT_STATUS = import_legacy_rounds_from_backups()


def _claim_service_lease(service_name, owner_id, lease_seconds=LIVE_LOSS_LEASE_SECONDS):
    """Élection SQLite atomique : un seul collecteur actif même avec plusieurs workers WSGI."""
    now_epoch = time.time()
    try:
        with _db_lock:
            conn = _get_db()
            try:
                conn.execute("BEGIN IMMEDIATE")
                row = conn.execute(
                    "SELECT owner_id,lease_until FROM service_leases WHERE service_name=?",
                    (service_name,)
                ).fetchone()
                if row and float(row["lease_until"] or 0) > now_epoch and row["owner_id"] != owner_id:
                    conn.rollback()
                    return False
                conn.execute("""INSERT INTO service_leases(service_name,owner_id,lease_until,updated_at)
                    VALUES(?,?,?,?) ON CONFLICT(service_name) DO UPDATE SET
                    owner_id=excluded.owner_id,lease_until=excluded.lease_until,updated_at=excluded.updated_at""",
                    (service_name, owner_id, now_epoch + float(lease_seconds), wat_str()))
                conn.commit()
                return True
            finally:
                conn.close()
    except sqlite3.Error:
        logging.exception("[LIVE LOSS] Impossible d'obtenir le bail du collecteur")
        return False


def _record_live_loss_tracker_state(*, success=False, new_rounds=0, error=None, coverage_warning=None):
    now_epoch = time.time()
    with _db_lock:
        with _get_db() as conn:
            conn.execute("""INSERT INTO live_loss_tracker_state
                (game_id,last_poll_epoch,last_success_epoch,last_error,poll_count,new_rounds_count,coverage_warning,updated_at)
                VALUES(?,?,?,?,?,?,?,?) ON CONFLICT(game_id) DO UPDATE SET
                last_poll_epoch=excluded.last_poll_epoch,
                last_success_epoch=CASE WHEN excluded.last_success_epoch IS NOT NULL THEN excluded.last_success_epoch ELSE live_loss_tracker_state.last_success_epoch END,
                last_error=excluded.last_error,
                poll_count=live_loss_tracker_state.poll_count+1,
                new_rounds_count=excluded.new_rounds_count,
                coverage_warning=excluded.coverage_warning,
                updated_at=excluded.updated_at""",
                (GAMEDATA365_GAME_ID, now_epoch, now_epoch if success else None,
                 str(error)[:500] if error else None, 1, int(new_rounds), coverage_warning, wat_str()))


def _sync_live_loss_events():
    """Matérialise les deux seuils, les horodatages et les contextes dans une mémoire durable."""
    inserted = 0
    with _db_lock:
        with _get_db() as conn:
            rows = conn.execute("""SELECT l.round_id,l.multiplier,l.round_timestamp,l.first_seen_at,l.received_at,
                c.context_json FROM live_rounds l LEFT JOIN round_context_examples c ON c.round_id=l.round_id
                LEFT JOIN live_loss_events e ON e.round_id=l.round_id
                WHERE l.game_id=? AND (e.round_id IS NULL OR (e.context_json='{}' AND COALESCE(c.context_json,'{}')!='{}'))""",
                (GAMEDATA365_GAME_ID,)).fetchall()
            for row in rows:
                game_epoch = _game_timestamp_epoch(row["round_timestamp"])
                first_seen_epoch = _game_timestamp_epoch(row["first_seen_at"])
                event_epoch = game_epoch if game_epoch is not None else first_seen_epoch
                if event_epoch is None:
                    continue
                value = float(row["multiplier"])
                flags = classify_live_loss(value)
                cursor = conn.execute("""INSERT INTO live_loss_events
                    (round_id,game_id,multiplier,round_timestamp,event_epoch,timestamp_source,observed_at,
                     below_1_99,below_2_00,context_json)
                    VALUES(?,?,?,?,?,?,?,?,?,?) ON CONFLICT(round_id) DO UPDATE SET
                    context_json=CASE WHEN live_loss_events.context_json='{}' AND excluded.context_json!='{}'
                                      THEN excluded.context_json ELSE live_loss_events.context_json END""",
                    (str(row["round_id"]), GAMEDATA365_GAME_ID, value, str(row["round_timestamp"] or ""),
                     float(event_epoch), "game_timestamp" if game_epoch is not None else "first_seen_at",
                     str(row["received_at"] or wat_str()), int(flags["below_1_99"]), int(flags["below_2_00"]),
                     str(row["context_json"] or "{}")))
                inserted += max(0, cursor.rowcount)
    _refresh_live_loss_windows()
    _link_live_loss_events_to_predictions()
    return inserted


def _refresh_live_loss_windows(now_epoch=None):
    now_epoch = float(now_epoch if now_epoch is not None else time.time())
    bucket_end = int(now_epoch // LIVE_LOSS_TRACKER_INTERVAL_SECONDS * LIVE_LOSS_TRACKER_INTERVAL_SECONDS)
    with _db_lock:
        with _get_db() as conn:
            rows = conn.execute("""SELECT round_id,multiplier,event_epoch,context_json FROM live_loss_events
                WHERE game_id=? AND event_epoch>=? AND event_epoch<=? ORDER BY event_epoch ASC""",
                (GAMEDATA365_GAME_ID, bucket_end - max(LIVE_LOSS_WINDOW_SECONDS), bucket_end)).fetchall()
            history_rows = conn.execute("""SELECT duration_seconds,window_end_epoch,below_1_99_ratio,
                below_2_00_ratio,trailing_streak_below_1_99,volatility,entropy,trend,momentum,
                max_streak_below_1_99,below_1_99_count,max_streak_below_2_00,below_2_00_count FROM live_loss_windows
                WHERE game_id=? AND duration_seconds=180 AND window_end_epoch<=?
                ORDER BY window_end_epoch DESC LIMIT 1000""",
                (GAMEDATA365_GAME_ID, bucket_end - 180)).fetchall()
    event_items = [{"round_id": r["round_id"], "multiplier": float(r["multiplier"]),
                    "event_epoch": float(r["event_epoch"]), "context_json": r["context_json"] or "{}"}
                   for r in rows]
    for duration in LIVE_LOSS_WINDOW_SECONDS:
        start_epoch = bucket_end - duration
        metrics = live_loss_window_metrics(event_items, start_epoch, bucket_end)
        window_values = [item["multiplier"] for item in event_items
                         if start_epoch <= item["event_epoch"] <= bucket_end and 1.0 <= item["multiplier"] < 10.0]
        features = extract_features(list(reversed(window_values))) if len(window_values) >= 5 else {}
        # Similarité historique calculée uniquement sur des fenêtres antérieures non chevauchantes.
        similar, adverse = 0, 0
        if duration == 180 and features:
            eligible = []
            last_end = None
            for old in history_rows:
                old_end = int(old["window_end_epoch"])
                if last_end is not None and last_end - old_end < 180:
                    continue
                last_end = old_end
                try:
                    old_vector = [float(old[k] or 0) for k in ("below_1_99_ratio", "below_2_00_ratio",
                                  "volatility", "entropy", "trend", "momentum")]
                    cur_vector = [float(metrics["below_1_99_ratio"]), float(metrics["below_2_00_ratio"]),
                                  float(features.get("volatility", 0)), float(features.get("entropy", 0)),
                                  float(features.get("trend", 0)), float(features.get("momentum", 0))]
                    scales = [0.20, 0.20, 0.50, 0.50, 0.50, 0.50]
                    distance = sum(abs(a-b)/scale for a,b,scale in zip(old_vector,cur_vector,scales))/len(scales)
                    if distance <= 1.0:
                        eligible.append((distance,
                            int(old["max_streak_below_1_99"] or 0) >= 3
                            or int(old["below_1_99_count"] or 0) >= 3
                            or int(old["max_streak_below_2_00"] or 0) >= 4
                            or int(old["below_2_00_count"] or 0) >= 5))
                except (TypeError, ValueError):
                    continue
            similar = len(eligible)
            adverse = sum(1 for _, is_adverse in eligible if is_adverse)
        adverse_rate = (adverse / similar) if similar >= 5 else None
        strict_streak_component = min(1.0, metrics["max_streak_below_1_99"] / 5.0)
        broad_streak_component = min(1.0, metrics["max_streak_below_2_00"] / 6.0) * 0.80
        streak_component = max(strict_streak_component, broad_streak_component)
        strict_density_component = min(1.0, metrics["below_1_99_ratio"] / 0.60)
        broad_density_component = min(1.0, metrics["below_2_00_ratio"] / 0.75) * 0.80
        density_component = max(strict_density_component, broad_density_component)
        history_component = adverse_rate if adverse_rate is not None else 0.5
        risk_index = int(round(100 * (0.55*streak_component + 0.25*density_component + 0.20*history_component))) if metrics["round_count"] else 0
        context_payload = {
            "features": features, "historical_similar_windows": similar,
            "historical_adverse_rate": round(adverse_rate, 4) if adverse_rate is not None else None,
            "risk_index_is_probability": False,
        }
        with _db_lock:
            with _get_db() as conn:
                conn.execute("""INSERT INTO live_loss_windows
                    (game_id,duration_seconds,window_end_epoch,window_start_epoch,round_count,
                     below_1_99_count,below_2_00_count,below_1_99_ratio,below_2_00_ratio,
                     trailing_streak_below_1_99,trailing_streak_below_2_00,max_streak_below_1_99,
                     max_streak_below_2_00,volatility,entropy,trend,momentum,risk_index,similar_windows,
                     similar_adverse_rate,context_json,created_at)
                    VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
                    ON CONFLICT(game_id,duration_seconds,window_end_epoch) DO UPDATE SET
                    round_count=excluded.round_count,below_1_99_count=excluded.below_1_99_count,
                    below_2_00_count=excluded.below_2_00_count,below_1_99_ratio=excluded.below_1_99_ratio,
                    below_2_00_ratio=excluded.below_2_00_ratio,
                    trailing_streak_below_1_99=excluded.trailing_streak_below_1_99,
                    trailing_streak_below_2_00=excluded.trailing_streak_below_2_00,
                    max_streak_below_1_99=excluded.max_streak_below_1_99,
                    max_streak_below_2_00=excluded.max_streak_below_2_00,
                    volatility=excluded.volatility,entropy=excluded.entropy,trend=excluded.trend,
                    momentum=excluded.momentum,risk_index=excluded.risk_index,
                    similar_windows=excluded.similar_windows,similar_adverse_rate=excluded.similar_adverse_rate,
                    context_json=excluded.context_json""",
                    (GAMEDATA365_GAME_ID,duration,bucket_end,start_epoch,metrics["round_count"],
                     metrics["below_1_99_count"],metrics["below_2_00_count"],metrics["below_1_99_ratio"],
                     metrics["below_2_00_ratio"],metrics["trailing_streak_below_1_99"],
                     metrics["trailing_streak_below_2_00"],metrics["max_streak_below_1_99"],
                     metrics["max_streak_below_2_00"],features.get("volatility"),features.get("entropy"),
                     features.get("trend"),features.get("momentum"),risk_index,similar,adverse_rate,
                     json.dumps(context_payload,ensure_ascii=False),wat_str()))
    return True


def _link_live_loss_events_to_predictions():
    """Relie les tours observés aux fenêtres temporelles, y compris après un redémarrage."""
    linked = 0
    recovery_cutoff = time.time() - 7 * 86400
    for chat_id, history in list(user_history.items()):
        for record in (history.get("records") or [])[-500:]:
            prediction_id = str(record.get("prediction_id") or "")
            context = record.get("prediction_context") or {}
            if not prediction_id:
                continue
            try:
                start_epoch = float(context.get("prediction_window_start_epoch"))
                end_epoch = float(context.get("prediction_window_end_epoch"))
            except (TypeError, ValueError):
                continue
            if end_epoch < recovery_cutoff:
                continue
            with _db_lock:
                with _get_db() as conn:
                    events = conn.execute("""SELECT round_id,multiplier,event_epoch,below_1_99,below_2_00,timestamp_source
                        FROM live_loss_events WHERE game_id=? AND event_epoch>=? AND event_epoch<=?
                        ORDER BY event_epoch ASC,round_id ASC""",
                        (GAMEDATA365_GAME_ID,start_epoch,end_epoch)).fetchall()
                    for event in events:
                        cur = conn.execute("""INSERT OR IGNORE INTO live_loss_prediction_rounds
                            (prediction_id,round_id,chat_id,mode,multiplier,event_epoch,below_1_99,below_2_00,timestamp_source,linked_at)
                            VALUES(?,?,?,?,?,?,?,?,?,?)""",
                            (prediction_id,str(event["round_id"]),str(chat_id),str(record.get("mode") or ""),
                             float(event["multiplier"]),float(event["event_epoch"]),int(event["below_1_99"]),
                             int(event["below_2_00"]),str(event["timestamp_source"] or "first_seen_at"),wat_str()))
                        linked += max(0,cur.rowcount)
    return linked


def _prediction_live_loss_observation(prediction_id):
    with _db_lock:
        with _get_db() as conn:
            rows = conn.execute("""SELECT multiplier,event_epoch,below_1_99,below_2_00,timestamp_source
                FROM live_loss_prediction_rounds WHERE prediction_id=? ORDER BY event_epoch ASC,round_id ASC""",
                (str(prediction_id),)).fetchall()
    metrics = live_loss_window_metrics(
        [{"multiplier":r["multiplier"],"event_epoch":r["event_epoch"]} for r in rows],
        float(rows[0]["event_epoch"]) if rows else 0.0,
        float(rows[-1]["event_epoch"]) if rows else 0.0
    )
    exact_timestamps=sum(1 for row in rows if row["timestamp_source"]=="game_timestamp")
    fallback_timestamps=len(rows)-exact_timestamps
    return {**metrics,"observed_rounds":len(rows),"source":"GameData365","source_verified":True,
            "verified":fallback_timestamps==0,
            "exact_timestamp_rounds":exact_timestamps,"fallback_timestamp_rounds":fallback_timestamps,
            "timing_precision":"exact" if fallback_timestamps==0 else "observation_time_fallback"}


def _live_loss_context():
    with _db_lock:
        with _get_db() as conn:
            rows = conn.execute("""SELECT * FROM live_loss_windows WHERE game_id=?
                ORDER BY window_end_epoch DESC,duration_seconds ASC LIMIT 2""",(GAMEDATA365_GAME_ID,)).fetchall()
            state = conn.execute("SELECT * FROM live_loss_tracker_state WHERE game_id=?",(GAMEDATA365_GAME_ID,)).fetchone()
    windows = {str(r["duration_seconds"]): dict(r) for r in rows}
    w60, w180 = windows.get("60",{}), windows.get("180",{})
    raw_risk = max(int(w60.get("risk_index",0) or 0),int(w180.get("risk_index",0) or 0))
    has_observations = bool(int(w60.get("round_count",0) or 0) or int(w180.get("round_count",0) or 0))
    update_epochs = [int(w.get("window_end_epoch",0) or 0) for w in (w60,w180) if w]
    last_update_epoch = max(update_epochs) if update_epochs else None
    stale = last_update_epoch is None or (time.time() - last_update_epoch) > 90
    observations_available = has_observations and not stale
    risk = raw_risk if observations_available else 0
    level = ("données périmées" if stale and has_observations else
             "non évalué" if not has_observations else
             "élevé" if risk >= 70 else "modéré" if risk >= 45 else "faible")
    return {
        "enabled": bool(GAMEDATA365_API_KEY), "observations_available": observations_available and not stale,
        "stale": stale, "last_update_epoch": last_update_epoch,
        "interval_seconds": LIVE_LOSS_TRACKER_INTERVAL_SECONDS,
        "thresholds": {"strict_below_1_99": 1.99, "below_2_00": 2.00},
        "window_60": w60, "window_180": w180,
        "risk_index": risk, "last_known_risk_index": raw_risk, "risk_level": level,
        "risk_index_is_probability": False,
        "last_success_epoch": float(state["last_success_epoch"]) if state and state["last_success_epoch"] else None,
        "last_error": state["last_error"] if state else None,
        "coverage_warning": state["coverage_warning"] if state else None,
    }


def _live_loss_feedback_similarity(mode, current_context):
    """Retrouve les retours V2 du même mode dont le contexte de petites cotes est proche."""
    if (current_context or {}).get("stale"):
        return {"similar_count":0,"target_hit_rate":None,"status":"live_loss_context_stale"}
    current = (current_context or {}).get("window_180") or {}
    try:
        cur = [float(current.get("below_1_99_ratio",0)),float(current.get("below_2_00_ratio",0)),
               float(current.get("max_streak_below_1_99",0))/5.0,
               float(current.get("max_streak_below_2_00",0))/6.0]
    except (TypeError,ValueError):
        return {"similar_count":0,"target_hit_rate":None,"status":"insufficient_evidence"}
    matches=[]
    for rec in _traceable_feedback_records(mode):
        ctx=(rec.get("prediction_context") or {}).get("live_loss_context") or {}
        old=(ctx.get("window_180") or {})
        try:
            vec=[float(old.get("below_1_99_ratio",0)),float(old.get("below_2_00_ratio",0)),
                 float(old.get("max_streak_below_1_99",0))/5.0,
                 float(old.get("max_streak_below_2_00",0))/6.0]
            distance=sum(abs(a-b) for a,b in zip(cur,vec))/4.0
            if distance<=0.20 and rec.get("target_hit") is not None:
                matches.append(bool(rec.get("target_hit")))
        except (TypeError,ValueError):
            continue
    n=len(matches)
    return {"similar_count":n,"target_hits":sum(matches),
            "target_hit_rate":round(sum(matches)/n,4) if n>=5 else None,
            "status":"historical_similarity_available" if n>=5 else "insufficient_evidence"}


def _live_loss_tracker_status():
    with _db_lock:
        with _get_db() as conn:
            state=conn.execute("SELECT * FROM live_loss_tracker_state WHERE game_id=?",(GAMEDATA365_GAME_ID,)).fetchone()
            counts=conn.execute("""SELECT COUNT(*) AS total,
                SUM(below_1_99) AS below_199,SUM(below_2_00) AS below_200
                FROM live_loss_events WHERE game_id=?""",(GAMEDATA365_GAME_ID,)).fetchone()
    return {"enabled":bool(GAMEDATA365_API_KEY),"interval_seconds":LIVE_LOSS_TRACKER_INTERVAL_SECONDS,
            "total_observed_rounds":int(counts["total"] or 0),"below_1_99_total":int(counts["below_199"] or 0),
            "below_2_00_total":int(counts["below_200"] or 0),
            "last_success_epoch":float(state["last_success_epoch"]) if state and state["last_success_epoch"] else None,
            "last_error":state["last_error"] if state else None,
            "coverage_warning":state["coverage_warning"] if state else None,
            "poll_count":int(state["poll_count"] or 0) if state else 0}


def _owner_miniapp_is_active():
    """Le collecteur n'est actif que si le propriétaire a envoyé un heartbeat récent."""
    try:
        with _db_lock:
            with _get_db() as conn:
                row = conn.execute(
                    "SELECT expires_at_epoch FROM live_loss_owner_presence WHERE owner_id=?",
                    (OWNER_TELEGRAM_ID,)
                ).fetchone()
        return bool(row and float(row["expires_at_epoch"] or 0) > time.time())
    except Exception:
        logging.exception("[LIVE LOSS] Lecture de présence propriétaire impossible")
        return False


def _live_loss_tracker_loop():
    """Collecte toutes les 30 s uniquement pendant la présence Mini App du propriétaire."""
    if not GAMEDATA365_API_KEY:
        logging.warning("[LIVE LOSS] Collecteur en attente : GAMEDATA365_API_KEY absent")
        return
    while True:
        if not _owner_miniapp_is_active():
            time.sleep(5)
            continue
        cycle_start=time.monotonic()
        try:
            if _owner_miniapp_is_active() and _claim_service_lease("live_loss_tracker",LIVE_LOSS_COLLECTOR_ID):
                with _db_lock:
                    with _get_db() as conn:
                        before_ids={str(row[0]) for row in conn.execute(
                            "SELECT round_id FROM live_rounds WHERE game_id=? ORDER BY round_timestamp DESC LIMIT 20",
                            (GAMEDATA365_GAME_ID,)).fetchall()}
                rounds=fetch_gamedata365_rounds(20)
                new_rounds=sum(1 for r in rounds if str(r.get("round_id")) not in before_ids)
                previous=_live_loss_tracker_status()
                warning=("possible_round_gap_over_20_per_poll" if previous.get("last_success_epoch") and new_rounds>=18 else None)
                _record_live_loss_tracker_state(success=True,new_rounds=new_rounds,coverage_warning=warning)
                logging.info("[LIVE LOSS] Poll réussi: %s tours reçus; nouvelles observations estimées=%s",len(rounds),new_rounds)
            else:
                logging.debug("[LIVE LOSS] Un autre worker détient le bail du collecteur")
        except Exception as exc:
            logging.warning("[LIVE LOSS] Échec du cycle de surveillance: %s",exc)
            try: _record_live_loss_tracker_state(success=False,error=str(exc))
            except Exception: logging.exception("[LIVE LOSS] Échec d'écriture de l'état")
        elapsed=time.monotonic()-cycle_start
        # Si la Mini App est fermée pendant le cycle, aucun cycle suivant ne sera lancé.
        time.sleep(max(1.0,min(LIVE_LOSS_TRACKER_INTERVAL_SECONDS-elapsed,5.0 if not _owner_miniapp_is_active() else LIVE_LOSS_TRACKER_INTERVAL_SECONDS-elapsed)))


def _start_live_loss_tracker_once():
    global _live_loss_tracker_thread
    if not GAMEDATA365_API_KEY:
        logging.warning("[BOOT] Live Loss Tracker en attente : secret GAMEDATA365_API_KEY absent")
        return
    with _live_loss_tracker_start_lock:
        if _live_loss_tracker_thread is None or not _live_loss_tracker_thread.is_alive():
            _live_loss_tracker_thread=threading.Thread(target=_live_loss_tracker_loop,
                name="luckyjet-v2-live-loss-tracker",daemon=True)
            _live_loss_tracker_thread.start()
            logging.info("[BOOT] Worker Live Loss Tracker prêt mais dormant; collecte réservée au propriétaire %s, présence %ss, intervalle %ss",
                         OWNER_TELEGRAM_ID, LIVE_LOSS_OWNER_PRESENCE_SECONDS, LIVE_LOSS_TRACKER_INTERVAL_SECONDS)


_live_loss_tracker_thread=None
_live_loss_tracker_start_lock=threading.Lock()


def fetch_gamedata365_rounds(limit=20):
    """Récupère les tours GameData365 en conservant strictement l'ordre newest-first."""
    if not GAMEDATA365_API_KEY:
        raise RuntimeError("Secret GAMEDATA365_API_KEY manquant dans l’environnement de déploiement")
    requested = min(20, max(5, int(limit)))
    params = urllib.parse.urlencode({"game": GAMEDATA365_GAME_ID, "limit": requested})
    url = GAMEDATA365_HISTORY_URL + ("&" if "?" in GAMEDATA365_HISTORY_URL else "?") + params
    req = urllib.request.Request(url, headers={
        "X-API-Key": GAMEDATA365_API_KEY,
        "Accept": "application/json",
        "User-Agent": "MiguelIALuckyJet/2.2"
    })
    payload = None
    last_error = None
    for attempt in range(3):
        try:
            with urllib.request.urlopen(req, timeout=12) as response:
                payload = json.loads(response.read().decode("utf-8"))
            break
        except urllib.error.HTTPError as exc:
            last_error = exc
            retryable = exc.code in (408, 425, 429, 500, 502, 503, 504)
            if not retryable or attempt == 2:
                raise
            retry_after = exc.headers.get("Retry-After") if exc.headers else None
            try:
                wait_s = min(8.0, max(1.0, float(retry_after))) if retry_after else (2.0 * (attempt + 1))
            except (TypeError, ValueError):
                wait_s = 2.0 * (attempt + 1)
            logging.warning("GameData365 HTTP %s, tentative %s/3; nouvel essai dans %.1fs", exc.code, attempt + 1, wait_s)
            time.sleep(wait_s)
        except (urllib.error.URLError, TimeoutError, socket.timeout) as exc:
            last_error = exc
            if attempt == 2:
                raise
            wait_s = 2.0 * (attempt + 1)
            logging.warning("GameData365 réseau indisponible, tentative %s/3; nouvel essai dans %.1fs: %s", attempt + 1, wait_s, exc)
            time.sleep(wait_s)
    if payload is None:
        raise RuntimeError(f"GameData365 indisponible après 3 tentatives: {last_error}")

    rounds = payload.get("rounds", []) if isinstance(payload, dict) else []
    if not isinstance(rounds, list):
        raise ValueError("Format API inattendu: rounds absent")
    clean, seen_round_ids = [], set()
    # L'API garantit newest-first : pas de tri et surtout pas de reverse().
    for item in rounds:
        if not isinstance(item, dict):
            continue
        rid = item.get("round_id") or item.get("id")
        mult = item.get("multiplier")
        if mult is None:
            mult = item.get("cote") if item.get("cote") is not None else item.get("result")
        try:
            mult = float(str(mult).lower().replace("x", "").strip())
        except (TypeError, ValueError):
            continue
        if rid is None or not (1.0 <= mult <= 10000.0) or str(rid) in seen_round_ids:
            continue
        seen_round_ids.add(str(rid))
        clean.append({
            "round_id": str(rid),
            "multiplier": round(mult, 4),
            "timestamp": item.get("timestamp") or item.get("created_at")
        })
        if len(clean) >= requested:
            break
    clean = clean[:20]
    if len(clean) < 1:
        raise ValueError("Aucun tour GameData365 valide reçu; prédiction indisponible")

    # Contrôle de cohérence de la chronologie : les timestamps lisibles doivent décroître.
    parsed_times = []
    for item in clean:
        stamp = item.get("timestamp")
        parsed = None
        try:
            if isinstance(stamp, (int, float)) or (isinstance(stamp, str) and stamp.strip().replace(".", "", 1).isdigit()):
                epoch = float(stamp)
                if epoch > 1e12:
                    epoch /= 1000.0
                parsed = datetime.datetime.fromtimestamp(epoch, tz=datetime.timezone.utc)
            elif stamp:
                parsed = datetime.datetime.fromisoformat(str(stamp).replace("Z", "+00:00"))
                if parsed.tzinfo is None:
                    parsed = parsed.replace(tzinfo=datetime.timezone.utc)
                parsed = parsed.astimezone(datetime.timezone.utc)
        except (TypeError, ValueError, OverflowError, OSError):
            parsed = None
        if parsed is not None:
            parsed_times.append(parsed)
    if any(parsed_times[i] < parsed_times[i + 1] for i in range(len(parsed_times) - 1)):
        raise ValueError("Chronologie GameData365 incohérente : l'API ne renvoie pas les tours du plus récent au plus ancien. Aucune inversion automatique n'a été appliquée.")
    received = wat_str()
    with _db_lock:
        with _get_db() as conn:
            for event_index, r in enumerate(clean):
                conn.execute(
                    """INSERT INTO live_rounds(round_id,game_id,multiplier,round_timestamp,received_at,source_position,first_seen_at)
                    VALUES(?,?,?,?,?,?,?) ON CONFLICT(round_id) DO UPDATE SET
                    round_timestamp=CASE WHEN live_rounds.round_timestamp IS NULL OR live_rounds.round_timestamp=''
                                         THEN excluded.round_timestamp ELSE live_rounds.round_timestamp END,
                    received_at=excluded.received_at, source_position=excluded.source_position,
                    first_seen_at=CASE WHEN live_rounds.first_seen_at IS NULL OR live_rounds.first_seen_at=''
                                       THEN excluded.first_seen_at ELSE live_rounds.first_seen_at END""",
                    (r["round_id"], GAMEDATA365_GAME_ID, r["multiplier"], str(r["timestamp"] or ""), received, event_index,
                     datetime.datetime.now(datetime.timezone.utc).isoformat())
                )
                if r["multiplier"] >= 10.0:
                    older_values = [x["multiplier"] for x in clean[event_index + 1:event_index + 16]
                                    if 1.0 <= x["multiplier"] < 10.0]
                    event_context = extract_features(older_values) if len(older_values) >= 5 else {}
                    conn.execute("""INSERT INTO ultra_event_examples
                        (round_id,game_id,multiplier,round_timestamp,received_at,source,context_json)
                        VALUES(?,?,?,?,?,?,?) ON CONFLICT(round_id) DO UPDATE SET
                        context_json=CASE WHEN ultra_event_examples.context_json='{}' AND excluded.context_json!='{}'
                                          THEN excluded.context_json ELSE ultra_event_examples.context_json END""",
                        (r["round_id"], GAMEDATA365_GAME_ID, r["multiplier"], str(r["timestamp"] or ""),
                         received, "GameData365", json.dumps(event_context)))
    _archive_round_context_examples()
    _resolve_model_forecast_snapshots()
    try:
        _sync_live_loss_events()
    except Exception:
        logging.exception("[LIVE LOSS] Synchronisation des mémoires impossible")
    return clean


def _fetch_and_predict_for_bot(cid, mode):
    try:
        rounds = fetch_gamedata365_rounds(20)
        result, record = run_prediction_pipeline([r["multiplier"] for r in rounds], cid, mode, rounds=rounds)
        if record is not None:
            bot.send_message(cid, result, parse_mode="HTML", reply_markup=_prediction_feedback_markup(record))
        else:
            bot.send_message(cid, result, parse_mode="HTML")
    except Exception as exc:
        logging.exception("GameData365 prediction failed")
        try: bot.send_message(cid, f"⚠️ Impossible de récupérer/analyser Lucky Jet : {exc}")
        except Exception: pass

@app.route('/miniapp')
def miniapp_home():
    return app.send_static_file('index.html')

@app.route('/api/miniapp/live-loss/presence', methods=['POST'])
@app.route('/miniapp/api/live-loss/presence', methods=['POST'])
def miniapp_live_loss_presence():
    """Heartbeat strictement propriétaire; les autres comptes ne peuvent pas activer le collecteur."""
    try:
        user = _require_miniapp_user()
        if str(user["id"]) != OWNER_TELEGRAM_ID:
            return {"ok": False, "error": "Collecteur réservé au propriétaire."}, 403
        payload = request.get_json(silent=True) or {}
        active = payload.get("active", True) is not False
        now_epoch = time.time()
        with _db_lock:
            with _get_db() as conn:
                if active:
                    conn.execute("""INSERT INTO live_loss_owner_presence
                        (owner_id,last_seen_epoch,expires_at_epoch,updated_at) VALUES(?,?,?,?)
                        ON CONFLICT(owner_id) DO UPDATE SET last_seen_epoch=excluded.last_seen_epoch,
                        expires_at_epoch=excluded.expires_at_epoch,updated_at=excluded.updated_at""",
                        (OWNER_TELEGRAM_ID, now_epoch, now_epoch + LIVE_LOSS_OWNER_PRESENCE_SECONDS, wat_str()))
                else:
                    conn.execute("DELETE FROM live_loss_owner_presence WHERE owner_id=?", (OWNER_TELEGRAM_ID,))
        return {"ok": True, "collector_active": bool(active), "expires_in": LIVE_LOSS_OWNER_PRESENCE_SECONDS if active else 0}
    except MiniAppAuthenticationError as e:
        return {"ok": False, "error": str(e)}, 401
    except PermissionError as e:
        return {"ok": False, "error": str(e)}, 403
    except Exception as e:
        logging.exception("[LIVE LOSS] Heartbeat propriétaire échoué")
        return {"ok": False, "error": str(e)}, 500


@app.route('/api/miniapp/me', methods=['GET'])
@app.route('/miniapp/api/me', methods=['GET'])
def miniapp_me():
    try:
        user = _require_miniapp_user()
        return {"ok": True, "user": {"id": str(user["id"]), "first_name": user.get("first_name", "")}, "is_owner": bool(OWNER_TELEGRAM_ID and str(user["id"]) == OWNER_TELEGRAM_ID)}
    except MiniAppAuthenticationError as e:
        return {"ok": False, "error": str(e)}, 401
    except PermissionError as e:
        return {"ok": False, "error": str(e)}, 403
    except Exception as e:
        return {"ok": False, "error": str(e)}, 401

def _build_miniapp_prediction_payload(rounds, chat_id, mode):
    """Construit le même résultat Mini App depuis un worker d'arrière-plan."""
    values = [r["multiplier"] for r in rounds]
    result, record = run_prediction_pipeline(values, int(chat_id), mode, rounds=rounds)
    if record is None:
        raise RuntimeError(result or "Analyse indisponible.")
    details = LAST_PREDICTIONS.get(int(chat_id), {})
    if details.get("prediction_id") != record.get("prediction_id"):
        details = {}
    window_size = int(record.get("window_size", 0))
    rounds_for_display = []
    for index, item in enumerate(rounds):
        selected = index < window_size
        used = selected and float(item["multiplier"]) < 10.0
        rounds_for_display.append({
            "round_id": item["round_id"], "multiplier": item["multiplier"],
            "timestamp": item.get("timestamp"), "selected": selected,
            "used_in_calculation": used,
            "status": "utilisé" if used else ("exclu_10x" if selected else "hors_fenetre")
        })
    context = record.get("prediction_context") or {}
    recommendation_status = context.get("recommendation_status", "signal_non_confirme_donnees_insuffisantes")
    prediction = {
        "target": details.get("target", record.get("target")),
        "target_is_validated": recommendation_status == "eligible_baseline_beaten",
        "recommendation_status": recommendation_status,
        "threshold_probabilities": context.get("threshold_probabilities", {}),
        "target_probability": context.get("target_probability"),
        "probability_status": context.get("probability_status", "insufficient_evidence"),
        "probability_source": context.get("probability_source", "GameData365_round_context_history"),
        "probability_samples": context.get("probability_samples", 0),
        "assurance": details.get("assurance", record.get("assurance")),
        "operational_threshold": details.get("operational_threshold", record.get("operational_threshold")),
        "reliability": details.get("reliability", record.get("fiabilite")),
        "pertinence": details.get("pertinence", record.get("pertinence")),
        "recommended": details.get("recommended", {}),
        "window": window_size, "calculation_count": record.get("calculation_count"),
        "window_diagnostics": details.get("window_diagnostics"),
        "optimal_time": details.get("optimal_time"),
        "window_start": details.get("window_start"),
        "window_end": details.get("window_end"),
        "context": details.get("context"),
        "evidence_level": context.get("evidence_level", "low"),
        "calibration_samples": context.get("calibration_samples", 0),
        "calibration_status": context.get("calibration_status", "insufficient_evidence"),
        "provisional_window_metrics": bool(context.get("provisional_window_metrics", False)),
        "live_loss_context": context.get("live_loss_context", {}),
        "live_loss_feedback_similarity": context.get("live_loss_feedback_similarity", {}),
        "model_consensus": context.get("model_consensus"),
        "ultra_event_samples": context.get("ultra_event_samples", 0),
        "ultra_event_relevance": context.get("ultra_event_relevance", 0.0)
    }
    return {
        "ok": True, "mode": mode, "rounds_received": len(rounds),
        "rounds": rounds_for_display, "window": window_size,
        "calculation_count": record.get("calculation_count"),
        "result_html": result,
        "record": {k: v for k, v in record.items() if k != "_db_id"},
        "prediction": prediction
    }


def _set_prediction_job(job_id, **updates):
    """Met à jour le cache et l'état durable SQLite de la tâche."""
    now_ts = time.time()
    with MINIAPP_PREDICTION_JOBS_LOCK:
        job = MINIAPP_PREDICTION_JOBS.get(str(job_id))
        if job is not None:
            job.update(updates)
            job["updated_at"] = now_ts
            snapshot = dict(job)
        else:
            snapshot = None
    with _db_lock:
        with _get_db() as conn:
            if snapshot is None:
                row = conn.execute("SELECT * FROM prediction_jobs WHERE job_id=?", (str(job_id),)).fetchone()
                if not row:
                    return
                snapshot = {"status": row["status"], "message": row["message"], "error": row["error"],
                            "result": json.loads(row["result_json"]) if row["result_json"] else None}
                snapshot.update(updates)
            conn.execute("""UPDATE prediction_jobs SET status=?, message=?, error=?, result_json=?, updated_at=?
                WHERE job_id=?""", (snapshot.get("status", "waiting"), snapshot.get("message"),
                snapshot.get("error"), json.dumps(snapshot.get("result")) if snapshot.get("result") is not None else None,
                now_ts, str(job_id)))


def _run_miniapp_prediction_job(job_id, chat_id, mode):
    # Limite la concurrence pour ne pas saturer l'API GameData365 ni la base SQLite.
    with MINIAPP_PREDICTION_WORKER_SEMAPHORE:
        try:
            with _db_lock:
                with _get_db() as conn:
                    claimed = conn.execute(
                        "UPDATE prediction_jobs SET status='processing', updated_at=? WHERE job_id=? AND status IN ('waiting','queued')",
                        (time.time(), str(job_id))
                    ).rowcount
            if not claimed:
                return
            _set_prediction_job(job_id, status="processing", message="Récupération et analyse des 20 derniers tours GameData365…")
            rounds = fetch_gamedata365_rounds(20)
            payload = _build_miniapp_prediction_payload(rounds, int(chat_id), mode)
            evidence = payload.get("prediction", {}).get("evidence_level")
            message = "Analyse provisoire : moins de cinq valeurs ordinaires." if evidence == "low" else "Analyse terminée."
            _set_prediction_job(job_id, status="complete", result=payload, message=message)
        except Exception as exc:
            logging.exception("Mini App prediction job failed")
            _set_prediction_job(job_id, status="error", error=str(exc), message="Analyse indisponible.")


def _resume_pending_prediction_jobs():
    """Reprend au démarrage les tâches non terminées laissées dans SQLite."""
    try:
        now_ts = time.time()
        with _db_lock:
            with _get_db() as conn:
                # Instance/worker unique : les tâches processing appartiennent au processus précédent.
                conn.execute("UPDATE prediction_jobs SET status='waiting', updated_at=? WHERE status='processing'", (now_ts,))
                conn.execute("DELETE FROM prediction_jobs WHERE created_at<? AND status IN ('complete','error')", (now_ts - 7 * 86400,))
                rows = conn.execute("SELECT job_id, chat_id, mode FROM prediction_jobs WHERE status='waiting' ORDER BY created_at LIMIT 25").fetchall()
        for row in rows:
            job_id, chat_id, mode = row["job_id"], row["chat_id"], row["mode"]
            with MINIAPP_PREDICTION_JOBS_LOCK:
                MINIAPP_PREDICTION_JOBS.setdefault(job_id, {
                    "chat_id": str(chat_id), "mode": mode, "status": "waiting",
                    "message": "Reprise d'une tâche après redémarrage…", "created_at": now_ts,
                    "updated_at": now_ts, "result": None, "error": None
                })
            threading.Thread(target=_run_miniapp_prediction_job, args=(job_id, int(chat_id), mode),
                             name=f"miniapp-resume-{job_id[:8]}", daemon=True).start()
    except Exception:
        logging.exception("Impossible de reprendre les tâches Mini App persistées")


@app.route('/api/miniapp/predict', methods=['POST'])
@app.route('/miniapp/api/predict', methods=['POST'])
def miniapp_predict():
    try:
        user = _require_miniapp_user()
        body = request.get_json(silent=True) or {}
        if not isinstance(body, dict):
            return {"ok": False, "error": "Corps JSON invalide"}, 400
        mode = str(body.get("mode", ""))
        if mode not in MODES:
            return {"ok": False, "error": "Mode invalide"}, 400
        chat_id = int(user["id"])
        job_id = uuid.uuid4().hex
        now_ts = time.time()
        message = "Connexion à GameData365 et récupération des 20 derniers tours…"
        with _db_lock:
            with _get_db() as conn:
                existing = conn.execute("SELECT job_id,status,message FROM prediction_jobs WHERE chat_id=? AND status IN ('waiting','processing','queued') ORDER BY created_at DESC LIMIT 1", (str(chat_id),)).fetchone()
                if existing:
                    return {"ok": True, "job_id": existing["job_id"], "status": existing["status"],
                            "message": existing["message"] or "Une analyse est déjà en cours."}
                conn.execute("DELETE FROM prediction_jobs WHERE created_at<? AND status IN ('complete','error')", (now_ts - 7 * 86400,))
                conn.execute("""INSERT INTO prediction_jobs(job_id,chat_id,mode,status,message,created_at,updated_at)
                    VALUES(?,?,?,?,?,?,?)""", (job_id, str(chat_id), mode, "waiting", message, now_ts, now_ts))
        with MINIAPP_PREDICTION_JOBS_LOCK:
            if len(MINIAPP_PREDICTION_JOBS) > 500:
                for old_id in list(MINIAPP_PREDICTION_JOBS)[:100]:
                    if MINIAPP_PREDICTION_JOBS[old_id].get("status") in ("complete", "error"):
                        MINIAPP_PREDICTION_JOBS.pop(old_id, None)
            MINIAPP_PREDICTION_JOBS[job_id] = {
                "chat_id": str(chat_id), "mode": mode, "status": "waiting",
                "message": message, "created_at": now_ts, "updated_at": now_ts,
                "result": None, "error": None
            }
        threading.Thread(target=_run_miniapp_prediction_job, args=(job_id, chat_id, mode),
                         name=f"miniapp-predict-{job_id[:8]}", daemon=True).start()
        return {"ok": True, "job_id": job_id, "status": "waiting", "message": "Analyse démarrée."}
    except MiniAppAuthenticationError as e:
        return {"ok": False, "error": str(e)}, 401
    except PermissionError as e:
        return {"ok": False, "error": str(e)}, 403
    except Exception as e:
        logging.exception("Mini App prediction start error")
        return {"ok": False, "error": str(e)}, 500


@app.route('/api/miniapp/predict/status/<job_id>', methods=['GET'])
@app.route('/miniapp/api/predict/status/<job_id>', methods=['GET'])
def miniapp_predict_status(job_id):
    try:
        user = _require_miniapp_user()
        with MINIAPP_PREDICTION_JOBS_LOCK:
            job = MINIAPP_PREDICTION_JOBS.get(str(job_id))
            snapshot = dict(job) if job else None
        if snapshot is None:
            with _db_lock:
                with _get_db() as conn:
                    row = conn.execute("SELECT * FROM prediction_jobs WHERE job_id=? AND chat_id=?",
                                       (str(job_id), str(user["id"]))).fetchone()
            if row:
                snapshot = {"chat_id": row["chat_id"], "mode": row["mode"], "status": row["status"],
                            "message": row["message"], "error": row["error"],
                            "result": json.loads(row["result_json"]) if row["result_json"] else None,
                            "created_at": row["created_at"], "updated_at": row["updated_at"]}
        if not snapshot or snapshot.get("chat_id") != str(user["id"]):
            return {"ok": False, "error": "Tâche de prédiction introuvable."}, 404
        if snapshot.get("status") in ("waiting", "processing") and time.time() - float(snapshot.get("updated_at", snapshot.get("created_at", time.time()))) > 300:
            _set_prediction_job(str(job_id), status="error", error="La tâche a été interrompue. Relance l'analyse.", message="Tâche expirée.")
            return {"ok": True, "status": "error", "error": "La tâche a été interrompue. Relance l'analyse."}
        if snapshot.get("status") == "complete":
            return {"ok": True, "status": "complete", "result": snapshot.get("result")}
        if snapshot.get("status") == "error":
            return {"ok": True, "status": "error", "error": snapshot.get("error") or "Analyse indisponible."}
        return {"ok": True, "status": snapshot.get("status", "waiting"), "message": snapshot.get("message") or "Analyse en attente…"}
    except MiniAppAuthenticationError as e:
        return {"ok": False, "error": str(e)}, 401
    except PermissionError as e:
        return {"ok": False, "error": str(e)}, 403
    except Exception as e:
        logging.exception("Mini App prediction status error")
        return {"ok": False, "error": str(e)}, 500


@app.route('/api/miniapp/history', methods=['GET'])
@app.route('/miniapp/api/history', methods=['GET'])
def miniapp_history():
    try:
        user = _require_miniapp_user()
        scope = request.args.get("scope", "all")
        mode = request.args.get("mode", "")
        outcome = request.args.get("outcome", "")
        valid_outcomes = ("pending", "gain", "perte", "moins1", "plus1")
        if scope not in ("day", "all"):
            return {"ok": False, "error": "Période invalide"}, 400
        if mode and mode not in MODES:
            return {"ok": False, "error": "Mode invalide"}, 400
        if outcome and outcome not in valid_outcomes:
            return {"ok": False, "error": "Résultat invalide"}, 400
        records = get_user_history(user["id"]).get("records", [])
        if scope == "day":
            today = now_wat().date().isoformat()
            records = [r for r in records if str(r.get("timestamp", "")).startswith(today)]
        if mode:
            records = [r for r in records if r.get("mode") == mode]
        if outcome:
            records = [r for r in records if r.get("outcome", "pending") == outcome]
        # Historique cumulatif : aucune limite artificielle et ordre chronologique.
        records = sorted(records, key=lambda r: str(r.get("timestamp", "")))
        public_records = []
        for r in records:
            context = r.get("prediction_context") or {}
            public_records.append({
                "prediction_id": r.get("prediction_id"),
                "timestamp": r.get("timestamp"),
                "mode": r.get("mode"),
                "target": r.get("target"),
                "outcome": r.get("outcome", "pending"),
                "max_cote": r.get("max_cote"),
                "max_cote_time": r.get("max_cote_time"),
                "operational_threshold": r.get("operational_threshold") or context.get("operational_threshold"),
                "recommendation_status": context.get("recommendation_status", "signal_non_confirme_donnees_insuffisantes"),
                "target_hit": r.get("target_hit"),
                "thresholds_reached": context.get("thresholds_reached", {})
            })
        return {"ok": True, "records": public_records}
    except MiniAppAuthenticationError as e:
        return {"ok": False, "error": str(e)}, 401
    except PermissionError as e: return {"ok": False, "error": str(e)}, 403
    except Exception as e: return {"ok": False, "error": str(e)}, 500

def _mode_validation_summary(mode, cid=None):
    """Validation des cibles et seuils, avec snapshots probabilistes pré-résultat."""
    records = []
    for rec in _traceable_feedback_records(mode, cid):
        try:
            actual = float(rec["max_cote"])
            target = float(rec.get("target") or 0)
            context = rec.get("prediction_context") or {}
            threshold = float(rec.get("operational_threshold") or context.get("operational_threshold") or TARGET_RANGES[mode][0])
            if actual <= 0 or target <= 0 or threshold <= 0:
                continue
            assurance_value = rec.get("assurance")
            reliability_value = rec.get("fiabilite")
            records.append({"timestamp": str(rec.get("timestamp", "")), "actual": actual,
                            "target": target, "target_hit": rec.get("target_hit"),
                            "recommendation_status": context.get("recommendation_status"),
                            "operational_success": actual >= threshold,
                            "assurance_success": (actual >= float(assurance_value)) if assurance_value is not None else None,
                            "reliability_success": (actual >= float(reliability_value)) if reliability_value is not None else None,
                            "snapshot": context.get("threshold_probabilities", {}),
                            "target_probability": context.get("target_probability")})
        except (TypeError, ValueError):
            continue
    records.sort(key=lambda item: item["timestamp"])
    target_labeled = [r for r in records if r["target_hit"] is not None]
    target_hits = sum(bool(r["target_hit"]) for r in target_labeled)
    target_rate = target_hits / len(target_labeled) if target_labeled else None
    recommended_labeled = [r for r in target_labeled if r.get("recommendation_status") == "eligible_baseline_beaten"]
    recommended_hits = sum(bool(r["target_hit"]) for r in recommended_labeled)
    recommended_rate = recommended_hits / len(recommended_labeled) if recommended_labeled else None
    operational_hits = sum(r["operational_success"] for r in records)
    thresholds_summary = {}
    for threshold in THRESHOLDS_BY_MODE.get(mode, (2.0, 5.0, 10.0)):
        key = str(int(threshold))
        labels = [r["actual"] >= threshold for r in records]
        hits = sum(labels)
        n = len(labels)
        model_pairs, baseline_brier, baseline_logloss = [], [], []
        prior = []
        for r, label in zip(records, labels):
            raw = r["snapshot"].get(key, {}) if isinstance(r["snapshot"], dict) else {}
            p = raw.get("probability") if isinstance(raw, dict) else None
            if p is not None:
                try:
                    p = min(1.0 - 1e-9, max(1e-9, float(p)))
                    y = 1.0 if label else 0.0
                    model_pairs.append((p, y))
                except (TypeError, ValueError):
                    pass
            if len(prior) >= 5 and p is not None:
                p0 = min(1.0 - 1e-9, max(1e-9, sum(prior) / len(prior)))
                y = 1.0 if label else 0.0
                baseline_brier.append((p0 - y) ** 2)
                baseline_logloss.append(-(y * math.log(p0) + (1.0-y) * math.log(1.0-p0)))
            prior.append(1.0 if label else 0.0)
        model_brier = sum((p-y)**2 for p,y in model_pairs) / len(model_pairs) if model_pairs else None
        model_logloss = sum(-(y*math.log(p)+(1.0-y)*math.log(1.0-p)) for p,y in model_pairs) / len(model_pairs) if model_pairs else None
        bins = []
        for b in range(5):
            lo, hi = b/5.0, (b+1)/5.0
            members = [(p,y) for p,y in model_pairs if (lo <= p < hi or (b == 4 and p == 1.0))]
            if members:
                bins.append({"range": [round(lo,1), round(hi,1)], "count": len(members),
                             "mean_predicted": round(sum(p for p,_ in members)/len(members),4),
                             "observed_rate": round(sum(y for _,y in members)/len(members),4)})
        thresholds_summary[key] = {
            "samples": n, "hits": hits, "hit_rate": round(hits/n,4) if n else None,
            "wilson_95": _wilson_interval(hits,n),
            "brier_score": round(model_brier,4) if model_brier is not None else None,
            "log_loss": round(model_logloss,4) if model_logloss is not None else None,
            "baseline_walk_forward_brier": round(sum(baseline_brier)/len(baseline_brier),4) if baseline_brier else None,
            "baseline_walk_forward_log_loss": round(sum(baseline_logloss)/len(baseline_logloss),4) if baseline_logloss else None,
            "baseline_evaluations": len(baseline_brier),
            "beats_baseline": bool(model_brier is not None and baseline_brier and model_brier + 0.005 < sum(baseline_brier)/len(baseline_brier)
                                  and model_logloss is not None and baseline_logloss
                                  and model_logloss <= sum(baseline_logloss)/len(baseline_logloss) + 0.01),
            "probability_evaluations": len(model_pairs), "calibration_bins": bins
        }
    required_thresholds = ((2, 5, 10) if mode != "ultra" else (5, 10, 25))
    required_rows = [thresholds_summary.get(str(t), {}) for t in required_thresholds]
    evaluations_ready = all(row.get("probability_evaluations", 0) >= 30 and row.get("baseline_evaluations", 0) >= 30
                            and row.get("brier_score") is not None and row.get("baseline_walk_forward_brier") is not None
                            for row in required_rows)
    aggregate_model_brier = (sum(row["brier_score"] for row in required_rows)/len(required_rows)
                             if evaluations_ready and required_rows else None)
    aggregate_baseline_brier = (sum(row["baseline_walk_forward_brier"] for row in required_rows)/len(required_rows)
                                if evaluations_ready and required_rows else None)
    aggregate_model_logloss = (sum(row["log_loss"] for row in required_rows)/len(required_rows)
                               if evaluations_ready and all(row.get("log_loss") is not None for row in required_rows) else None)
    aggregate_baseline_logloss = (sum(row["baseline_walk_forward_log_loss"] for row in required_rows)/len(required_rows)
                                  if evaluations_ready and all(row.get("baseline_walk_forward_log_loss") is not None for row in required_rows) else None)
    no_material_regression = bool(evaluations_ready and all(
        row["brier_score"] <= row["baseline_walk_forward_brier"] + 0.05 for row in required_rows
    ))
    threshold_aggregate = {
        "required_thresholds": list(required_thresholds),
        "evaluations_ready": bool(evaluations_ready),
        "model_brier_mean": round(aggregate_model_brier,4) if aggregate_model_brier is not None else None,
        "baseline_brier_mean": round(aggregate_baseline_brier,4) if aggregate_baseline_brier is not None else None,
        "beats_baseline": bool(aggregate_model_brier is not None and aggregate_baseline_brier is not None
                                and aggregate_model_brier + 0.005 < aggregate_baseline_brier),
        "model_log_loss_mean": round(aggregate_model_logloss,4) if aggregate_model_logloss is not None else None,
        "baseline_log_loss_mean": round(aggregate_baseline_logloss,4) if aggregate_baseline_logloss is not None else None,
        "log_loss_not_worse": bool(aggregate_model_logloss is not None and aggregate_baseline_logloss is not None
                                   and aggregate_model_logloss <= aggregate_baseline_logloss + 0.01),
        "no_material_regression": no_material_regression
    }
    target_model_pairs, target_baseline_brier, target_baseline_logloss = [], [], []
    prior_target = []
    for r in records:
        # La probabilité de la cible est stockée séparément des probabilités
        # des seuils fixes (2x, 5x, 10x...). Le bon champ doit alimenter
        # Brier/log-loss et la validation chronologique de la cible.
        raw_target = r.get("target_probability")
        p_target = raw_target.get("probability") if isinstance(raw_target, dict) else None
        if p_target is not None and r.get("target_hit") is not None:
            try:
                p_target = min(1.0 - 1e-9, max(1e-9, float(p_target)))
                y_target = 1.0 if r["target_hit"] else 0.0
                target_model_pairs.append((p_target, y_target))
                if len(prior_target) >= 5:
                    p0 = min(1.0 - 1e-9, max(1e-9, sum(prior_target) / len(prior_target)))
                    target_baseline_brier.append((p0-y_target)**2)
                    target_baseline_logloss.append(-(y_target*math.log(p0)+(1.0-y_target)*math.log(1.0-p0)))
            except (TypeError, ValueError):
                pass
        if r.get("target_hit") is not None:
            prior_target.append(1.0 if r["target_hit"] else 0.0)
    target_model_brier = sum((p-y)**2 for p,y in target_model_pairs)/len(target_model_pairs) if target_model_pairs else None
    target_model_logloss = sum(-(y*math.log(p)+(1.0-y)*math.log(1.0-p)) for p,y in target_model_pairs)/len(target_model_pairs) if target_model_pairs else None
    target_baseline = sum(target_baseline_brier)/len(target_baseline_brier) if target_baseline_brier else None
    target_baseline_ll = sum(target_baseline_logloss)/len(target_baseline_logloss) if target_baseline_logloss else None
    target_calibration_bins = []
    for b in range(5):
        lo, hi = b/5.0, (b+1)/5.0
        members = [(p,y) for p,y in target_model_pairs if lo <= p < hi or (b == 4 and p == 1.0)]
        if members:
            target_calibration_bins.append({"range": [round(lo,1),round(hi,1)], "count": len(members),
                                            "mean_predicted": round(sum(p for p,_ in members)/len(members),4),
                                            "observed_rate": round(sum(y for _,y in members)/len(members),4)})
    target_ece = (sum(item["count"] * abs(item["mean_predicted"]-item["observed_rate"]) for item in target_calibration_bins)
                  / len(target_model_pairs)) if target_model_pairs else None
    target_probability_validation = {
        "evaluations": len(target_model_pairs),
        "brier_score": round(target_model_brier,4) if target_model_brier is not None else None,
        "log_loss": round(target_model_logloss,4) if target_model_logloss is not None else None,
        "baseline_walk_forward_brier": round(target_baseline,4) if target_baseline is not None else None,
        "baseline_walk_forward_log_loss": round(target_baseline_ll,4) if target_baseline_ll is not None else None,
        "baseline_evaluations": len(target_baseline_brier),
        "expected_calibration_error": round(target_ece,4) if target_ece is not None else None,
        "calibration_bins": target_calibration_bins,
        "beats_baseline": bool(target_model_brier is not None and target_baseline is not None
                                and target_model_brier + 0.005 < target_baseline
                                and target_model_logloss is not None and target_baseline_ll is not None
                                and target_model_logloss <= target_baseline_ll + 0.01
                                and target_ece is not None and target_ece <= 0.15)
    }
    drift = {"status": "insufficient_evidence", "previous_rate": None, "recent_rate": None}
    if len(target_labeled) >= 20:
        ordered = sorted(target_labeled, key=lambda r:r["timestamp"])
        previous, recent = ordered[-40:-20], ordered[-20:]
        if len(previous) >= 10 and len(recent) >= 10:
            p_rate = sum(bool(r["target_hit"]) for r in previous)/len(previous)
            r_rate = sum(bool(r["target_hit"]) for r in recent)/len(recent)
            drift = {"status": "possible_drift" if abs(r_rate-p_rate) >= 0.20 else "no_large_shift_detected",
                     "previous_rate": round(p_rate,4), "recent_rate": round(r_rate,4),
                     "previous_samples": len(previous), "recent_samples": len(recent)}
    return {
        "samples": len(records), "target_labeled_samples": len(target_labeled),
        "target_hits": target_hits, "target_hit_rate": round(target_rate,4) if target_rate is not None else None,
        "target_overestimation_risk": round(1.0-target_rate,4) if target_rate is not None else None,
        "recommended_target_samples": len(recommended_labeled),
        "recommended_target_hits": recommended_hits,
        "recommended_target_hit_rate": round(recommended_rate,4) if recommended_rate is not None else None,
        "operational_threshold_hits": operational_hits,
        "operational_threshold_hit_rate": round(operational_hits/len(records),4) if records else None,
        "assurance_evaluations": sum(1 for r in records if r.get("assurance_success") is not None),
        "assurance_hits": sum(1 for r in records if r.get("assurance_success") is True),
        "assurance_hit_rate": (round(sum(1 for r in records if r.get("assurance_success") is True) /
                                     sum(1 for r in records if r.get("assurance_success") is not None),4)
                               if any(r.get("assurance_success") is not None for r in records) else None),
        "reliability_evaluations": sum(1 for r in records if r.get("reliability_success") is not None),
        "reliability_hits": sum(1 for r in records if r.get("reliability_success") is True),
        "reliability_hit_rate": (round(sum(1 for r in records if r.get("reliability_success") is True) /
                                       sum(1 for r in records if r.get("reliability_success") is not None),4)
                                 if any(r.get("reliability_success") is not None for r in records) else None),
        "median_actual_max": round(float(np.median([r["actual"] for r in records])),2) if records else None,
        "median_absolute_target_error": round(float(np.median([abs(r["actual"]-r["target"]) for r in records])),2) if records else None,
        "thresholds": thresholds_summary, "threshold_aggregate": threshold_aggregate,
        "target_probability_validation": target_probability_validation,
        "target_drift": drift,
        "validation_status": "v2_probability_validation_pending" if not any(v["probability_evaluations"] for v in thresholds_summary.values()) else "v2_probability_validation_available"
    }


@app.route('/api/miniapp/stats', methods=['GET'])
@app.route('/miniapp/api/stats', methods=['GET'])
def miniapp_stats():
    try:
        user = _require_miniapp_user()
        records = get_user_history(user["id"]).get("records", [])
        traceable = []
        verified_ids = set()
        for mode in MODES:
            for rec in _traceable_feedback_records(mode, user["id"]):
                pid = str(rec.get("prediction_id") or "")
                if pid and pid not in verified_ids:
                    verified_ids.add(pid)
                    traceable.append(rec)

        def stats_for(items):
            wins = sum(r.get("outcome") == "gain" for r in items)
            losses = sum(r.get("outcome") == "perte" for r in items)
            resolved = wins + losses
            returns = sum(r.get("outcome") in ("gain", "perte", "moins1", "plus1") for r in items)
            return {"gains": wins, "pertes": losses, "retours": returns,
                    "taux_gain": round(100 * wins / resolved, 1) if resolved else 0}

        timing_records = [r for r in records if r.get("outcome") in ("moins1", "plus1")
                          and str(r.get("prediction_id") or "")
                          and isinstance(r.get("prediction_context"), dict)
                          and (r.get("prediction_context") or {}).get("mode") == r.get("mode")]
        verified_ids.update(str(r.get("prediction_id")) for r in timing_records)
        unverified = [r for r in records if not str(r.get("prediction_id") or "") or
                      str(r.get("prediction_id")) not in verified_ids]
        directional_stats = stats_for(traceable)
        return {
            "ok": True,
            "total": directional_stats,
            "by_mode": {m: stats_for([r for r in traceable if r.get("mode") == m]) for m in MODES},
            "validation_by_mode": {m: _mode_validation_summary(m, user["id"]) for m in MODES},
            "independent_model_validation_by_mode": {m: _model_forecast_validation_summary(m) for m in MODES},
            "feedbacks_totaux": directional_stats["retours"] + len(timing_records),
            "timing_feedbacks": len(timing_records),
            "live_loss_tracker": _live_loss_tracker_status(),
            "unverified_history": stats_for(unverified),
            "all_history": stats_for(records),
            "validation_basis": "Prédictions V2 avec prediction_id, contexte, séquence et maximum réel; les anciennes données non traçables restent archivées mais ne valident pas le moteur."
        }
    except MiniAppAuthenticationError as e:
        return {"ok": False, "error": str(e)}, 401
    except PermissionError as e: return {"ok": False, "error": str(e)}, 403
    except Exception as e: return {"ok": False, "error": str(e)}, 500


@app.route('/api/miniapp/settings', methods=['GET'])
@app.route('/miniapp/api/settings', methods=['GET'])
def miniapp_settings():
    try:
        user = _require_miniapp_user()
        labels = {"grosse": "Grosse Côte", "ultra": "Ultra", "2X-10X": "2X-10X"}
        modes = [
            {"id": mode, "label": labels[mode], "min_target": TARGET_RANGES[mode][0], "max_target": TARGET_RANGES[mode][1]}
            for mode in MODES
        ]
        adaptive_modes = {
            mode: {
                "pattern_threshold": get_mode_threshold(mode),
                "minute_offset_base": get_mode_minute_offset_base(mode)
            }
            for mode in MODES
        }
        return {
            "ok": True,
            "modes": modes,
            "analysis_window": {"min": 5, "max": 20},
            "sequence_lengths": list(SEQ_LENGTHS),
            "adaptive_modes": adaptive_modes,
            "data_source": "GameData365",
            "round_order": "newest-first",
            "excluded_from_calculation": ">=10x (conservé comme métadonnée)",
            "game_id": GAMEDATA365_GAME_ID,
            "rounds_limit": 20,
            "feedback_retrain_threshold": RETRAIN_FEEDBACK_THRESHOLD,
            "feedback_retrain_basis": "atteinte_de_la_cible_verifiee_par_mode",
            "is_owner": bool(OWNER_TELEGRAM_ID and str(user["id"]) == OWNER_TELEGRAM_ID)
        }
    except MiniAppAuthenticationError as e:
        return {"ok": False, "error": str(e)}, 401
    except PermissionError as e:
        return {"ok": False, "error": str(e)}, 403
    except Exception as e:
        return {"ok": False, "error": str(e)}, 500

def _feedback_delay_seconds(record, max_cote_time):
    """Calcule le délai réel entre la prédiction et l'heure du maximum (heure WAT)."""
    stamp = str(record.get("timestamp", ""))
    parsed = None
    for fmt in ("%Y-%m-%d %H:%M:%S.%f WAT", "%Y-%m-%d %H:%M:%S WAT"):
        try:
            parsed = datetime.datetime.strptime(stamp, fmt).replace(tzinfo=WAT)
            break
        except ValueError:
            continue
    if parsed is None:
        return None
    fmt = "%H:%M:%S" if max_cote_time.count(":") == 2 else "%H:%M"
    try:
        clock = datetime.datetime.strptime(max_cote_time, fmt).time()
    except ValueError:
        return None
    reached = datetime.datetime.combine(parsed.date(), clock, tzinfo=WAT)
    delay = (reached - parsed).total_seconds()
    if delay < 0:
        delay += 86400
    return int(delay) if 0 < delay <= 600 else None


def _apply_feedback_record(cid, record, outcome, max_cote=None, max_cote_time=None):
    """Sépare feedback directionnel (max réel) et feedback timing (-1/+1 min)."""
    if record.get("outcome", "pending") != "pending":
        return False, "Cette prédiction a déjà reçu un feedback."
    mode = record.get("mode")
    if mode not in MODES or outcome not in ("gain", "perte", "moins1", "plus1"):
        return False, "Feedback invalide."
    history = get_user_history(cid)
    _ensure_mode_memory(mode)
    mm = pattern_memory[mode]
    context = record.get("prediction_context") or {}

    if outcome in ("moins1", "plus1"):
        record["outcome"] = outcome
        record["feedback_type"] = "timing"
        record["feedback_timestamp"] = wat_str()
        mm[outcome].append(wat_str())
        mm[outcome] = mm[outcome][-MAX_PATTERNS:]
        if context:
            key = str(context.get("pattern_key", ""))
            ctx = str(context.get("context", "NORMAL"))
            PLUS_MINUS_MEMORY["minus1" if outcome == "moins1" else "plus1"].append({
                "time": time.time(), "pattern": key, "context": ctx, "mode": mode,
                "prediction_id": record.get("prediction_id")
            })
            PLUS_MINUS_MEMORY["minus1" if outcome == "moins1" else "plus1"] = PLUS_MINUS_MEMORY["minus1" if outcome == "moins1" else "plus1"][-1000:]
        user_history[str(cid)] = history
        save_user_history(); save_pattern_memory(); save_advanced_ai()
        return True, f"Feedback de timing {outcome} enregistré; aucun résultat de cote n'a été inventé."

    try:
        max_cote = float(max_cote)
    except (TypeError, ValueError):
        return False, "Multiplicateur maximal invalide."
    if not (1.0 <= max_cote <= 10000.0):
        return False, "Le maximum doit être compris entre 1x et 10000x."
    max_cote_time = str(max_cote_time or "").strip()
    if max_cote_time and not re.fullmatch(r"(?:[01]\d|2[0-3]):[0-5]\d(?::[0-5]\d)?", max_cote_time):
        return False, "Heure invalide. Utilisez HH:MM ou HH:MM:SS."
    threshold = float(record.get("operational_threshold") or context.get("operational_threshold") or record.get("target") or TARGET_RANGES[mode][0])
    if not validate_feedback(threshold, max_cote, outcome):
        return False, f"Retour incohérent avec le seuil opérationnel de {threshold:g}x."

    record["outcome"] = outcome  # issue du seuil opérationnel dynamique enregistré
    record["feedback_type"] = "directional"
    record["max_cote"] = round(max_cote, 4)
    record["target_hit"] = bool(max_cote >= float(record.get("target") or TARGET_RANGES[mode][0]))
    assurance_value = record.get("assurance")
    reliability_value = record.get("fiabilite")
    record["thresholds_reached"] = {
        "operational": bool(max_cote >= threshold),
        "assurance": (bool(max_cote >= float(assurance_value)) if assurance_value is not None else None),
        "reliability": (bool(max_cote >= float(reliability_value)) if reliability_value is not None else None),
        "target": record["target_hit"],
        "2x": bool(max_cote >= 2.0), "5x": bool(max_cote >= 5.0),
        "10x": bool(max_cote >= 10.0), "25x": bool(max_cote >= 25.0),
        "30x": bool(max_cote >= 30.0), "100x": bool(max_cote >= 100.0)
    }
    record["max_cote_time"] = max_cote_time or None
    record["feedback_timestamp"] = wat_str()
    context = dict(context)
    context["target_hit"] = record["target_hit"]
    context["thresholds_reached"] = record["thresholds_reached"]
    try:
        context["live_loss_observation"] = _prediction_live_loss_observation(record.get("prediction_id"))
    except Exception:
        logging.exception("[LIVE LOSS] Observation de la fenêtre de prédiction indisponible")
    record["prediction_context"] = context
    delay_real = _feedback_delay_seconds(record, max_cote_time) if max_cote_time else None
    if outcome == "gain":
        history["gains"] = int(history.get("gains", 0)) + 1
    else:
        history["pertes"] = int(history.get("pertes", 0)) + 1
    sequence = list(record.get("sequence", []))
    target_bucket = "gains" if record["target_hit"] else "pertes"
    for length in SEQ_LENGTHS:
        if len(sequence) >= length:
            seq = list(reversed(sequence[:length]))
            mm[target_bucket][length].append(seq)
            mm[target_bucket][length] = mm[target_bucket][length][-MAX_PATTERNS:]
            history.setdefault("feedback", []).append(("🎯" if record["target_hit"] else "↘") + f"{length}:{mode}")
    if context:
        context = dict(context); context.setdefault("mode", mode)
        learn_from_feedback(context, max_cote, delay_real, directional_outcome=outcome)
    user_history[str(cid)] = history
    save_user_history(); save_pattern_memory()
    return True, f"Feedback {outcome} enregistré : maximum {max_cote:g}x" + (f" à {max_cote_time}." if max_cote_time else "; heure non renseignée.")


@app.route('/api/miniapp/feedback', methods=['POST'])
@app.route('/miniapp/api/feedback', methods=['POST'])
def miniapp_feedback():
    try:
        user = _require_miniapp_user()
        body = request.get_json(silent=True) or {}
        if not isinstance(body, dict):
            return {"ok": False, "error": "Corps JSON invalide"}, 400
        mode = str(body.get("mode", ""))
        outcome = str(body.get("outcome", ""))
        prediction_id = str(body.get("prediction_id", "")).strip()
        raw_max = body.get("max_cote")
        max_time = str(body.get("max_cote_time", "")).strip()
        max_cote = None
        if outcome in ("gain", "perte"):
            try:
                max_cote = float(str(raw_max).lower().replace("x", "").replace(",", ".").strip())
            except (TypeError, ValueError):
                return {"ok": False, "error": "Multiplicateur maximal invalide."}, 400
        if mode not in MODES or not prediction_id:
            return {"ok": False, "error": "Feedback invalide ou identifiant de prédiction manquant."}, 400
        record = next((r for r in reversed(get_user_history(user["id"]).get("records", []))
                       if r.get("prediction_id") == prediction_id and r.get("mode") == mode), None)
        if not record:
            return {"ok": False, "error": "Prédiction introuvable."}, 404
        ok, message_text = _apply_feedback_record(user["id"], record, outcome, max_cote, max_time)
        if not ok:
            status = 409 if "déjà" in message_text.lower() else 400
            return {"ok": False, "error": message_text}, status
        return {"ok": True, "outcome": outcome, "mode": mode, "message": message_text}
    except MiniAppAuthenticationError as exc:
        return {"ok": False, "error": str(exc)}, 401
    except PermissionError as exc:
        return {"ok": False, "error": str(exc)}, 403
    except Exception as exc:
        logging.exception("Mini App feedback error")
        return {"ok": False, "error": str(exc)}, 500


@app.route('/api/miniapp/admin/access', methods=['GET'])
@app.route('/miniapp/api/admin/access', methods=['GET'])
def miniapp_admin_access():
    try:
        user = _require_miniapp_user()
        if not OWNER_TELEGRAM_ID or str(user["id"]) != OWNER_TELEGRAM_ID:
            return {"ok": False, "error": "Réservé au propriétaire"}, 403
        now = now_wat()
        with _db_lock:
            with _get_db() as conn:
                rows = conn.execute("SELECT telegram_id, expires_at, revoked, created_at, created_by FROM access_grants ORDER BY created_at DESC").fetchall()
        items = []
        for row in rows:
            expiry = None
            try:
                expiry = datetime.datetime.fromisoformat(row["expires_at"]) if row["expires_at"] else None
                if expiry and expiry.tzinfo is None:
                    expiry = expiry.replace(tzinfo=WAT)
            except (TypeError, ValueError):
                expiry = None
            status = "révoqué" if int(row["revoked"] or 0) else ("expiré" if expiry is None or expiry <= now else "actif")
            items.append({"telegram_id": str(row["telegram_id"]),
                          "expires_at": expiry.astimezone(WAT).strftime("%Y-%m-%d %H:%M:%S WAT") if expiry else "Date invalide",
                          "status": status, "created_at": row["created_at"], "created_by": row["created_by"]})
        if OWNER_TELEGRAM_ID:
            items.insert(0, {"telegram_id": OWNER_TELEGRAM_ID, "expires_at": "Permanent", "status": "propriétaire", "created_at": "—", "created_by": "—"})
        return {"ok": True, "access": items, "timezone": "Africa/Douala (WAT, UTC+1)"}
    except MiniAppAuthenticationError as e: return {"ok": False, "error": str(e)}, 401
    except PermissionError as e: return {"ok": False, "error": str(e)}, 403
    except Exception as e:
        logging.exception("Mini App admin access list error")
        return {"ok": False, "error": str(e)}, 500


@app.route('/api/miniapp/admin/grant', methods=['POST'])
@app.route('/miniapp/api/admin/grant', methods=['POST'])
def miniapp_admin_grant():
    try:
        user = _require_miniapp_user()
        if not OWNER_TELEGRAM_ID or str(user["id"]) != OWNER_TELEGRAM_ID:
            return {"ok": False, "error": "Réservé au propriétaire"}, 403
        body = request.get_json(silent=True) or {}
        if not isinstance(body, dict):
            return {"ok": False, "error": "Corps JSON invalide"}, 400
        target = str(body.get("telegram_id", "")).strip()
        days = int(body.get("days", 0))
        if not target.isdigit() or days < 1 or days > 366:
            return {"ok": False, "error": "ID ou durée invalide (1 à 366 jours)"}, 400
        if target == OWNER_TELEGRAM_ID:
            return {"ok": False, "error": "Le propriétaire possède un accès permanent."}, 400
        now = now_wat()
        with _db_lock:
            with _get_db() as conn:
                old = conn.execute("SELECT expires_at, revoked FROM access_grants WHERE telegram_id=?", (target,)).fetchone()
                base = now
                if old and not int(old["revoked"] or 0) and old["expires_at"]:
                    try:
                        prior = datetime.datetime.fromisoformat(old["expires_at"])
                        if prior.tzinfo is None: prior = prior.replace(tzinfo=WAT)
                        if prior > now: base = prior
                    except Exception: pass
                expiry = base + datetime.timedelta(days=days)
                conn.execute("INSERT OR REPLACE INTO access_grants(telegram_id,expires_at,revoked,created_at,created_by) VALUES(?,?,0,?,?)", (target, expiry.isoformat(), now.isoformat(), str(user["id"])))
        return {"ok": True, "telegram_id": target, "expires_at": expiry.isoformat()}
    except MiniAppAuthenticationError as e: return {"ok": False, "error": str(e)}, 401
    except PermissionError as e: return {"ok": False, "error": str(e)}, 403
    except Exception as e: return {"ok": False, "error": str(e)}, 400

@app.route('/api/miniapp/admin/revoke', methods=['POST'])
@app.route('/miniapp/api/admin/revoke', methods=['POST'])
def miniapp_admin_revoke():
    try:
        user = _require_miniapp_user()
        if not OWNER_TELEGRAM_ID or str(user["id"]) != OWNER_TELEGRAM_ID:
            return {"ok": False, "error": "Réservé au propriétaire"}, 403
        body = request.get_json(silent=True) or {}
        if not isinstance(body, dict):
            return {"ok": False, "error": "Corps JSON invalide"}, 400
        target = str(body.get("telegram_id", "")).strip()
        if not target.isdigit(): return {"ok": False, "error": "ID Telegram invalide"}, 400
        if target == OWNER_TELEGRAM_ID: return {"ok": False, "error": "Le propriétaire ne peut pas être révoqué."}, 400
        with _db_lock:
            with _get_db() as conn:
                conn.execute("UPDATE access_grants SET revoked=1 WHERE telegram_id=?", (target,))
        return {"ok": True, "telegram_id": target, "revoked": True}
    except MiniAppAuthenticationError as e: return {"ok": False, "error": str(e)}, 401
    except PermissionError as e: return {"ok": False, "error": str(e)}, 403
    except Exception as e: return {"ok": False, "error": str(e)}, 400


# ================== SERVEUR FLASK + WEBHOOK TELEGRAM ==================
@app.route("/" + BOT_TOKEN, methods=['POST'])
def receive_update():
    json_string = request.stream.read().decode("utf-8")
    update = telebot.types.Update.de_json(json_string)
    if update is not None:
        bot.process_new_updates([update])
    return {"ok": True}

@app.route('/')
def index():
    # L'URL publique de base ouvre directement la Mini App; le webhook reste sur /<BOT_TOKEN>.
    return app.send_static_file('index.html')

# ================== LANCEMENT ==================
_scheduler_thread = None
_scheduler_start_lock = threading.Lock()

def _start_retrain_scheduler_once():
    global _scheduler_thread
    with _scheduler_start_lock:
        if _scheduler_thread is None or not _scheduler_thread.is_alive():
            _scheduler_thread = threading.Thread(target=_daily_retrain_scheduler,
                                                 name="luckyjet-v2-retrain-scheduler", daemon=True)
            _scheduler_thread.start()
            logging.info("[BOOT] Scheduler V2 actif : 60 feedbacks directionnels traçables par mode.")

_start_retrain_scheduler_once()
_start_live_loss_tracker_once()
_resume_pending_prediction_jobs()

if __name__ == '__main__':
    logging.info(f"[BOOT] Vérification du réentraînement par seuil de 60 feedbacks. Heure WAT: {wat_str()}")

    webhook_url = os.getenv("WEBHOOK_URL", "").strip()
    port = int(os.getenv("PORT", "5000").strip() or "5000")
    if webhook_url:
        logging.info(f"[BOOT] Mode webhook: {webhook_url}, port {port}")
        bot.set_webhook(url=webhook_url.rstrip("/") + "/" + BOT_TOKEN)
    else:
        logging.info("[BOOT] Mode polling en arrière-plan; Flask reste actif pour la Mini App")
        bot.remove_webhook()
        threading.Thread(target=lambda: bot.infinity_polling(timeout=30, long_polling_timeout=20), daemon=True).start()

    app.run(host="0.0.0.0", port=port, threaded=True)
