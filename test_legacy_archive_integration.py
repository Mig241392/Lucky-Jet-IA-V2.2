import ast
import hashlib
import json
import logging
import os
import pickle
import sqlite3
import tempfile
import threading
import datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SOURCE = (ROOT / "main.py").read_text(encoding="utf-8")


def _load_archive_helpers(project_dir, db_path):
    tree = ast.parse(SOURCE)
    wanted = {"_restricted_pickle_load", "_legacy_record_fields", "archive_legacy_memory_files"}
    nodes = [n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name in wanted]
    nodes += [n for n in tree.body if isinstance(n, ast.Assign)
              and any(isinstance(t, ast.Name) and t.id == "LEGACY_MEMORY_FILENAMES" for t in n.targets)]
    ns = {
        "pickle": pickle, "hashlib": hashlib, "json": json, "os": os,
        "sqlite3": sqlite3, "datetime": datetime, "logging": logging,
        "_db_lock": threading.Lock(),
        "PROJECT_DIR": project_dir, "DB_PATH": db_path,
        "_project_path": lambda name: os.path.join(project_dir, name),
    }
    def get_db():
        conn = sqlite3.connect(db_path)
        conn.row_factory = sqlite3.Row
        return conn
    ns["_get_db"] = get_db
    exec(compile(ast.Module(body=nodes, type_ignores=[]), "main.py:legacy-archive", "exec"), ns)
    return ns


def test_archive_legacy_files_keeps_exact_bytes_and_source_files():
    with tempfile.TemporaryDirectory() as tmp:
        db_path = os.path.join(tmp, "test.db")
        conn = sqlite3.connect(db_path)
        conn.executescript("""
            CREATE TABLE legacy_memory_files (
                archive_id TEXT PRIMARY KEY, sha256 TEXT NOT NULL, source_name TEXT NOT NULL,
                size_bytes INTEGER NOT NULL, imported_at TEXT NOT NULL, item_count INTEGER,
                parse_status TEXT NOT NULL, raw_bytes BLOB NOT NULL, summary_json TEXT NOT NULL DEFAULT '{}',
                UNIQUE(source_name, sha256)
            );
            CREATE TABLE legacy_memory_records (
                archive_id TEXT NOT NULL, source_name TEXT NOT NULL, item_index INTEGER NOT NULL,
                record_id TEXT, mode TEXT, timestamp TEXT, outcome TEXT, target REAL,
                actual_max REAL, record_json TEXT NOT NULL,
                PRIMARY KEY(archive_id, item_index)
            );
        """)
        conn.close()
        feedback = [{
            "prediction_id": "pred-1", "mode": "grosse", "pred_time": "2026-10-01T10:00:00",
            "status": "gain", "prediction": {"target": 8.0}, "max_cote": 9.5
        }]
        feedback_path = os.path.join(tmp, "feedback.pkl")
        raw = pickle.dumps(feedback, protocol=5)
        Path(feedback_path).write_bytes(raw)
        pending_path = os.path.join(tmp, "pending_predictions.pkl")
        pending_raw = pickle.dumps({"job-1": {"mode": "ultra", "status": "pending"}}, protocol=5)
        Path(pending_path).write_bytes(pending_raw)
        empty_raw = pickle.dumps({}, protocol=5)
        empty_a = os.path.join(tmp, "delay_by_mode.pkl")
        empty_b = os.path.join(tmp, "delay_engine.pkl")
        Path(empty_a).write_bytes(empty_raw)
        Path(empty_b).write_bytes(empty_raw)
        ai_state_path = os.path.join(tmp, "ai_state.json")
        ai_state_raw = b'{"modes":{"grosse":{"SEQ_WEIGHTS":{"5":0.2}}}}'
        Path(ai_state_path).write_bytes(ai_state_raw)
        db_backup_path = os.path.join(tmp, "bot_data_2026-12-03.db")
        db_backup_raw = b"SQLITE-BACKUP-TEST-BYTES"
        Path(db_backup_path).write_bytes(db_backup_raw)

        ns = _load_archive_helpers(tmp, db_path)
        result = ns["archive_legacy_memory_files"]()
        assert {item["file"] for item in result} == {"feedback.pkl", "pending_predictions.pkl", "delay_by_mode.pkl", "delay_engine.pkl", "ai_state.json", "bot_data_2026-12-03.db"}
        assert all(item["status"] == "parsed" for item in result if item["file"] != "bot_data_2026-12-03.db")
        assert next(item for item in result if item["file"] == "bot_data_2026-12-03.db")["status"] == "archived_raw_database"
        assert Path(feedback_path).read_bytes() == raw
        assert Path(pending_path).read_bytes() == pending_raw
        assert Path(empty_a).read_bytes() == empty_raw and Path(empty_b).read_bytes() == empty_raw
        assert Path(ai_state_path).read_bytes() == ai_state_raw
        assert Path(db_backup_path).read_bytes() == db_backup_raw

        conn = sqlite3.connect(db_path)
        files = conn.execute("SELECT source_name,sha256,raw_bytes,item_count FROM legacy_memory_files").fetchall()
        rows = conn.execute("SELECT record_id,mode,outcome,target,actual_max FROM legacy_memory_records WHERE source_name='feedback.pkl'").fetchall()
        conn.close()
        assert len(files) == 6
        assert any(name == "feedback.pkl" and blob == raw and count == 1 for name, digest, blob, count in files)
        empty_entries = [entry for entry in files if entry[0] in ("delay_by_mode.pkl", "delay_engine.pkl")]
        assert len(empty_entries) == 2 and empty_entries[0][1] == empty_entries[1][1]
        assert any(name == "ai_state.json" and blob == ai_state_raw and count == 1 for name, digest, blob, count in files)
        assert any(name == "bot_data_2026-12-03.db" and blob == db_backup_raw and count is None for name, digest, blob, count in files)
        assert rows == [("pred-1", "grosse", "gain", 8.0, 9.5)]
