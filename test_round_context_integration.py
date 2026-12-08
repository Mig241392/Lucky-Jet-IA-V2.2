import ast
import datetime
import json
import logging
import math
import sqlite3
import tempfile
import threading
from pathlib import Path

import numpy as np

ROOT = Path(__file__).resolve().parents[1]
SOURCE = (ROOT / "main.py").read_text(encoding="utf-8")


def _context_helpers(db_path):
    tree = ast.parse(SOURCE)
    wanted = {"entropy_score", "extract_features", "_game_timestamp_epoch", "_archive_round_context_examples"}
    nodes = [n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name in wanted]
    ns = {
        "np": np, "math": math, "json": json, "sqlite3": sqlite3,
        "datetime": datetime, "logging": logging,
        "GAMEDATA365_GAME_ID": "LuckyJet", "_db_lock": threading.Lock(),
    }
    def get_db():
        conn = sqlite3.connect(db_path)
        conn.row_factory = sqlite3.Row
        return conn
    ns["_get_db"] = get_db
    exec(compile(ast.Module(body=nodes, type_ignores=[]), "main.py:round-context", "exec"), ns)
    return ns


def test_round_contexts_are_built_only_from_older_rounds_and_keep_high_outcomes():
    with tempfile.TemporaryDirectory() as tmp:
        db = str(Path(tmp) / "rounds.db")
        conn = sqlite3.connect(db)
        conn.executescript("""
            CREATE TABLE live_rounds (
                round_id TEXT PRIMARY KEY, game_id TEXT NOT NULL, multiplier REAL NOT NULL,
                round_timestamp TEXT, received_at TEXT NOT NULL, source_position INTEGER DEFAULT 0
            );
            CREATE TABLE round_context_examples (
                round_id TEXT PRIMARY KEY, game_id TEXT NOT NULL, multiplier REAL NOT NULL,
                round_timestamp TEXT NOT NULL, received_at TEXT NOT NULL, source_position INTEGER DEFAULT 0,
                context_sample_count INTEGER NOT NULL, context_json TEXT NOT NULL
            );
        """)
        now = datetime.datetime(2026, 12, 7, 12, 0, tzinfo=datetime.timezone.utc)
        values = [1.2 + (i % 7) * 0.2 for i in range(25)]
        values[10] = 20.0  # haute cote : résultat conservé, exclu du contexte ordinaire
        for i, value in enumerate(values):
            stamp = (now - datetime.timedelta(minutes=i)).isoformat()
            conn.execute(
                "INSERT INTO live_rounds VALUES(?,?,?,?,?,?)",
                (f"r{i}", "LuckyJet", value, stamp, stamp, i),
            )
        conn.commit()
        conn.close()

        ns = _context_helpers(db)
        summary = ns["_archive_round_context_examples"]()
        assert summary["total_rounds"] == 25

        conn = sqlite3.connect(db)
        conn.row_factory = sqlite3.Row
        rows = {r["round_id"]: r for r in conn.execute("SELECT * FROM round_context_examples")}
        conn.close()
        assert "r0" in rows and "r19" in rows and "r20" not in rows
        # r0 uses r1..r20, excluding the 20x event r10 from its ordinary context.
        expected = [values[i] for i in range(1, 21) if 1.0 <= values[i] < 10.0]
        context = json.loads(rows["r0"]["context_json"])
        assert rows["r0"]["context_sample_count"] == len(expected) == 19
        assert context["mean"] == round(sum(expected) / len(expected), 3)
        # The high result itself remains a historical outcome for >=10x analysis.
        assert rows["r10"]["multiplier"] == 20.0
