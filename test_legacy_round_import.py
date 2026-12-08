import ast
import datetime
import json
import logging
import math
import os
import sqlite3
import tempfile
import threading
from pathlib import Path

import numpy as np

ROOT = Path(__file__).resolve().parents[1]
SOURCE = (ROOT / "main.py").read_text(encoding="utf-8")


def _helpers(project_dir, archives_dir, active_db):
    tree = ast.parse(SOURCE)
    wanted = {
        "entropy_score", "extract_features", "_game_timestamp_epoch",
        "_archive_round_context_examples", "import_legacy_rounds_from_backups"
    }
    nodes = [n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name in wanted]
    ns = {
        "np": np, "math": math, "json": json, "os": os, "sqlite3": sqlite3,
        "datetime": datetime, "logging": logging, "threading": threading,
        "GAMEDATA365_GAME_ID": "lucky_jet", "PROJECT_DIR": project_dir,
        "ARCHIVES_DIR": archives_dir, "DB_PATH": active_db, "_db_lock": threading.Lock(),
    }
    def get_db():
        conn = sqlite3.connect(active_db)
        conn.row_factory = sqlite3.Row
        return conn
    ns["_get_db"] = get_db
    exec(compile(ast.Module(body=nodes, type_ignores=[]), "main.py:legacy-round-import", "exec"), ns)
    return ns


def test_legacy_sqlite_backup_imports_only_deduplicated_game_rounds():
    with tempfile.TemporaryDirectory() as tmp:
        project = Path(tmp) / "project"
        archives = Path(tmp) / "archives"
        project.mkdir(); archives.mkdir()
        active_db = str(Path(tmp) / "active.db")
        legacy_db = project / "bot_data_2026-12-03.db"

        old = sqlite3.connect(legacy_db)
        old.execute("CREATE TABLE live_rounds(round_id TEXT PRIMARY KEY,game_id TEXT,multiplier REAL,round_timestamp TEXT,received_at TEXT)")
        now = datetime.datetime(2026, 12, 7, 12, 0, tzinfo=datetime.timezone.utc)
        for i in range(20):
            stamp = (now - datetime.timedelta(minutes=i)).isoformat()
            old.execute("INSERT INTO live_rounds VALUES(?,?,?,?,?)", (f"old-{i}", "lucky_jet", 1.2 + (i%5)*0.3, stamp, stamp))
        # Legacy prediction table must not be merged into the active V2 database.
        old.execute("CREATE TABLE prediction_records(id INTEGER PRIMARY KEY,target REAL,max_cote REAL,outcome TEXT)")
        old.execute("INSERT INTO prediction_records(target,max_cote,outcome) VALUES(10,12,'gain')")
        old.commit(); old.close()

        active = sqlite3.connect(active_db)
        active.executescript("""
            CREATE TABLE live_rounds(round_id TEXT PRIMARY KEY,game_id TEXT NOT NULL,multiplier REAL NOT NULL,
                round_timestamp TEXT,received_at TEXT NOT NULL,source_position INTEGER DEFAULT 0);
            CREATE TABLE round_context_examples(round_id TEXT PRIMARY KEY,game_id TEXT NOT NULL,multiplier REAL NOT NULL,
                round_timestamp TEXT NOT NULL,received_at TEXT NOT NULL,source_position INTEGER DEFAULT 0,
                context_sample_count INTEGER NOT NULL,context_json TEXT NOT NULL);
        """)
        active.commit(); active.close()

        ns = _helpers(str(project), str(archives), active_db)
        first = ns["import_legacy_rounds_from_backups"]()
        second = ns["import_legacy_rounds_from_backups"]()
        conn = sqlite3.connect(active_db)
        rounds = conn.execute("SELECT COUNT(*) FROM live_rounds").fetchone()[0]
        contexts = conn.execute("SELECT COUNT(*) FROM round_context_examples").fetchone()[0]
        has_prediction_table = conn.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='prediction_records'").fetchone()
        conn.close()

        assert first["imported"] == 20
        assert contexts == 15
        assert second["imported"] == 0 and second["duplicates"] == 20
        assert rounds == 20
        assert has_prediction_table is None
