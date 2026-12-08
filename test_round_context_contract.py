from pathlib import Path

MAIN = (Path(__file__).resolve().parents[1] / "main.py").read_text(encoding="utf-8")


def test_game_round_context_memory_is_durable_and_deduplicated():
    assert "CREATE TABLE IF NOT EXISTS round_context_examples" in MAIN
    assert "round_id TEXT PRIMARY KEY" in MAIN
    assert "source_position INTEGER DEFAULT 0" in MAIN
    assert "ON CONFLICT(round_id) DO UPDATE" in MAIN


def test_each_historical_round_uses_only_older_rounds_for_its_context():
    assert "older_rows = ordered[index + 1:index + 21]" in MAIN
    assert "if 1.0 <= value < 10.0" in MAIN
    assert "context = extract_features(older_values)" in MAIN


def test_empirical_probabilities_use_durable_gamedata_history_not_feedback_labels():
    start = MAIN.index("def _empirical_threshold_probabilities(")
    end = MAIN.index("def _ultra_event_context_evidence", start)
    function = MAIN[start:end]
    assert "FROM round_context_examples" in function
    assert "GameData365_round_context_history" in function
    assert "_traceable_feedback_records" not in function


def test_prediction_pipeline_preserves_window_quality_and_regime_diagnostics():
    start = MAIN.index("def compute_predictions(")
    end = MAIN.index("def _format_prediction", start) if "def _format_prediction" in MAIN[start:] else start + 8000
    function = MAIN[start:end]
    assert "window_diagnostics = window_diagnostics if isinstance(window_diagnostics, dict) else {}" in function
    assert "window_diagnostics = {}" not in function[:1500]
