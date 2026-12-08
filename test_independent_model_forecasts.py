import ast
import datetime
import json
import logging
import math
import sqlite3
import tempfile
import threading
import time
import uuid
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SOURCE = (ROOT / "main.py").read_text(encoding="utf-8")


def _helpers(db_path):
    tree = ast.parse(SOURCE)
    wanted = {
        "_game_timestamp_epoch", "_jeffreys_probability",
        "_build_independent_model_forecasts", "_save_model_forecast_snapshot",
        "_resolve_model_forecast_snapshots", "_model_forecast_validation_summary",
    }
    nodes = [n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name in wanted]
    ns = {
        "datetime": datetime, "json": json, "logging": logging, "math": math,
        "sqlite3": sqlite3, "threading": threading, "time": time, "uuid": uuid,
        "GAMEDATA365_GAME_ID": "LuckyJet",
        "THRESHOLDS_BY_MODE": {"grosse": (2.0, 5.0, 10.0)},
        "_db_lock": threading.Lock(),
    }

    def get_db():
        conn = sqlite3.connect(db_path)
        conn.row_factory = sqlite3.Row
        return conn

    def extract_features(values):
        values = list(values)
        if not values:
            return {"trend": 0.0, "momentum": 0.0}
        return {"trend": round((values[0] - values[-1]) / max(1, len(values)-1), 4),
                "momentum": round(sum(values[:-1][i] - values[1:][i] for i in range(len(values)-1)) / max(1, len(values)-1), 4) if len(values)>1 else 0.0}

    ns["_get_db"] = get_db
    ns["extract_features"] = extract_features
    exec(compile(ast.Module(body=nodes, type_ignores=[]), "main.py:model-forecasts", "exec"), ns)
    return ns


def _make_db(path):
    conn = sqlite3.connect(path)
    conn.executescript("""
        CREATE TABLE live_rounds (
            round_id TEXT PRIMARY KEY, game_id TEXT NOT NULL, multiplier REAL NOT NULL,
            round_timestamp TEXT, received_at TEXT NOT NULL, source_position INTEGER DEFAULT 0, first_seen_at TEXT DEFAULT ''
        );
        CREATE TABLE round_context_examples (
            round_id TEXT PRIMARY KEY, game_id TEXT NOT NULL, multiplier REAL NOT NULL,
            round_timestamp TEXT NOT NULL, received_at TEXT NOT NULL, source_position INTEGER DEFAULT 0,
            context_sample_count INTEGER NOT NULL, context_json TEXT NOT NULL
        );
        CREATE TABLE model_forecast_snapshots (
            forecast_id TEXT PRIMARY KEY, anchor_round_id TEXT NOT NULL, game_id TEXT NOT NULL,
            mode TEXT NOT NULL, created_at REAL NOT NULL, features_json TEXT NOT NULL,
            forecasts_json TEXT NOT NULL, outcome_round_id TEXT, outcome_multiplier REAL,
            resolved_at REAL, UNIQUE(anchor_round_id, mode)
        );
    """)
    return conn


def test_forecasts_use_only_rounds_at_or_before_anchor_and_are_resolved_by_a_later_round():
    with tempfile.TemporaryDirectory() as tmp:
        db = str(Path(tmp) / "models.db")
        conn = _make_db(db)
        base = time.time() - 3600
        # Motif répétitif pour fournir des transitions Markov observables.
        values = [([1.2, 1.5, 2.5][i % 3]) for i in range(30)]
        values[18] = 20.0  # résultat haut conservé comme issue, pas comme état ordinaire
        for i, value in enumerate(values):
            stamp = datetime.datetime.fromtimestamp(base + i * 10, datetime.timezone.utc).isoformat()
            conn.execute("INSERT INTO live_rounds VALUES(?,?,?,?,?,?,?)",
                         (f"r{i}", "LuckyJet", value, stamp, stamp, i, stamp))
            if i >= 5:
                features = {"trend": (i % 4) / 10.0, "momentum": (i % 3) / 10.0}
                conn.execute("INSERT INTO round_context_examples VALUES(?,?,?,?,?,?,?,?)",
                             (f"r{i}", "LuckyJet", value, stamp, stamp, i, 5, json.dumps(features)))
        # Un résultat futur est déjà dans la base lors de l'audit : il ne doit pas
        # entrer dans l'entraînement du snapshot associé à r29.
        future_stamp = datetime.datetime.fromtimestamp(time.time() + 60, datetime.timezone.utc).isoformat()
        conn.execute("INSERT INTO live_rounds VALUES(?,?,?,?,?,?,?)",
                     ("r_future", "LuckyJet", 6.5, future_stamp, future_stamp, 0, future_stamp))
        conn.commit()
        conn.close()

        ns = _helpers(db)
        anchor_stamp = datetime.datetime.fromtimestamp(base + 29 * 10, datetime.timezone.utc).isoformat()
        anchor = {"round_id": "r29", "timestamp": anchor_stamp}
        ordinary_newest_first = [value for value in reversed(values) if 1.0 <= value < 10.0]
        forecast = ns["_build_independent_model_forecasts"](ordinary_newest_first, "grosse", anchor)
        assert forecast["status"] == "forecast_created"
        assert set(forecast["models"]) == {"markov", "bayes", "trend", "momentum"}
        assert forecast["models"]["markov"]["2"]["samples"] > 0
        assert forecast["models"]["markov"]["10"]["hits"] >= 1
        # Aucune observation postérieure à l'ancre ne peut être comptée.
        assert forecast["history_rounds"] == 30
        assert forecast["models"]["bayes"]["2"]["samples"] == 30

        saved = ns["_save_model_forecast_snapshot"](ordinary_newest_first, "grosse", anchor)
        assert saved["status"] == "forecast_saved"
        resolved = ns["_resolve_model_forecast_snapshots"]()
        assert resolved["resolved"] == 1
        conn = sqlite3.connect(db)
        row = conn.execute("SELECT outcome_round_id,outcome_multiplier FROM model_forecast_snapshots").fetchone()
        conn.close()
        assert row == ("r_future", 6.5)


def test_model_validation_reports_each_model_and_threshold_without_claiming_early_validation():
    with tempfile.TemporaryDirectory() as tmp:
        db = str(Path(tmp) / "models.db")
        conn = _make_db(db)
        conn.execute("INSERT INTO model_forecast_snapshots VALUES(?,?,?,?,?,?,?,?,?,?)",
                     ("f1", "r1", "LuckyJet", "grosse", time.time()-10, "{}",
                      json.dumps({name: {"2": {"probability": 0.5, "samples": 10, "status": "forecast_available"}}
                                  for name in ("markov", "bayes", "trend", "momentum")}),
                      "r2", 2.5, time.time()))
        conn.commit()
        conn.close()
        summary = _helpers(db)["_model_forecast_validation_summary"]("grosse")
        assert summary["status"] == "evaluation_available"
        assert summary["models"].keys() == {"markov", "bayes", "trend", "momentum"}
        for model in summary["models"].values():
            assert model["2"]["evaluations"] == 1
            assert model["2"]["status"] == "evaluation_pending"
            assert model["2"]["beats_baseline"] is False


def test_unvalidated_models_are_excluded_from_operational_score_and_timing():
    # Contrat de sécurité : les quatre signaux peuvent être consignés/affichés,
    # mais seuls les signaux décisionnels autorisés entrent dans weighted_score.
    assert 'decision_keys = ("urgency", "stability", "pattern", "history", "hour")' in SOURCE
    assert 'weighted_score = sum(signals[key] * max(0.0, weights[key]) for key in decision_keys)' in SOURCE
    assert 'score = 0.90 * weighted_score + 0.10 * model_consensus' not in SOURCE
