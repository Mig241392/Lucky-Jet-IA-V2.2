from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
MAIN = (ROOT / "main.py").read_text(encoding="utf-8")
HTML = (ROOT / "static" / "index.html").read_text(encoding="utf-8")


def test_three_mode_ranges_and_60_feedbacks():
    assert '"grosse": (2.0, 30.0)' in MAIN
    assert '"ultra": (5.0, 100.0)' in MAIN
    assert '"2X-10X": (2.0, 10.0)' in MAIN
    assert 'RETRAIN_FEEDBACK_THRESHOLD = 60' in MAIN


def test_exactly_10x_is_excluded_from_normal_calculations():
    assert 'if 1.0 <= number < 10.0:' in MAIN
    assert 'float(item["multiplier"]) < 10.0' in MAIN
    assert 'if x >= 10.0' in MAIN


def test_feedback_paths_are_separated():
    assert 'if outcome in ("moins1", "plus1"):' in MAIN
    assert 'max_cote_time = str(max_cote_time or "").strip()' in MAIN
    assert 'if max_cote_time and not re.fullmatch' in MAIN
    assert "if(outcome==='gain'||outcome==='perte')" in HTML


def test_history_defaults_to_all_time():
    assert "let historyScope = 'all';" in HTML
    assert 'scope = request.args.get("scope", "all")' in MAIN


def test_admin_access_listing_is_owner_only_and_wat():
    assert "def miniapp_admin_access():" in MAIN
    assert '"Africa/Douala (WAT, UTC+1)"' in MAIN
    assert "loadAccessList()" in HTML
    assert "Utilisateurs et échéances" in HTML


def test_calibration_is_empirical_not_target_fraction():
    assert 'def _empirical_mode_metrics(' in MAIN
    assert 'np.quantile(maxima, 0.20)' in MAIN
    assert 'np.median(maxima)' in MAIN
    assert 'assurance_pct =' not in MAIN
    assert 'fiabilite_pct =' not in MAIN


def test_legacy_mode_is_not_relabelled():
    assert "UPDATE prediction_records SET mode='2X-10X' WHERE mode='2X-5X'" not in MAIN
    assert '("2X-10X" if r.get("mode") == "2X-5X" else r.get("mode"))' not in MAIN


def test_low_streak_does_not_add_direct_target_bonus():
    assert '+ 1.5 * serie_creuse' not in MAIN
    assert '+ 4.0 * serie_creuse' not in MAIN
    assert 'urgency = 0.5' in MAIN


def test_existing_four_feedback_buttons_are_preserved():
    for test_id in (
        'button-feedback-gain', 'button-feedback-perte',
        'button-feedback-too-early', 'button-feedback-too-late'
    ):
        assert test_id in HTML
    assert 'button-feedback-max' not in HTML


def test_prediction_jobs_are_durable_and_polled_by_existing_miniapp():
    assert "CREATE TABLE IF NOT EXISTS prediction_jobs" in MAIN
    assert "def _resume_pending_prediction_jobs()" in MAIN
    assert "def miniapp_predict_status(job_id):" in MAIN
    assert "def _run_miniapp_prediction_job(job_id, chat_id, mode):" in MAIN
    assert "/predict/status/" in HTML
    assert "while(status.status==='waiting'||status.status==='processing')" in HTML


def test_ultra_event_memory_is_separate_and_gte_10x():
    assert "CREATE TABLE IF NOT EXISTS ultra_event_examples" in MAIN
    assert "def _ultra_event_context_evidence(current_features):" in MAIN
    assert 'if r["multiplier"] >= 10.0:' in MAIN
    assert '"ultra_event_context_empirical"' in MAIN


def test_legacy_export_is_archived_without_training_import():
    assert "CREATE TABLE IF NOT EXISTS legacy_imports" in MAIN
    assert "def import_legacy_json_archive_if_present():" in MAIN
    assert 'LEGACY_ARCHIVE_STATUS = import_legacy_json_archive_if_present()' in MAIN
    assert 'LEGACY_EXPORT_PATH' in MAIN


def test_stats_separate_verified_v2_from_unverified_legacy():
    assert 'traceable = []' in MAIN
    assert '"unverified_history": stats_for(unverified)' in MAIN
    assert '"validation_by_mode": {m: _mode_validation_summary(m, user["id"]) for m in MODES}' in MAIN
    assert 'Historique non vérifiable' in HTML


def test_window_excludes_high_events_and_keeps_all_rounds_for_provisional_samples():
    assert 'if 1.0 <= number < 10.0:' in MAIN
    assert 'elif number >= 10.0:' in MAIN
    assert 'return raw_count' in MAIN
    assert 'valid_positions[desired_ordinary - 1] + 1' in MAIN


def test_timing_context_is_local_per_prediction_job():
    assert 'def calculate_deterministic_time(last, score, mode, preview=None):' in MAIN
    assert 'preview = LAST_PREDICTIONS.get("preview", {})' not in MAIN
    assert 'calculate_deterministic_time(last, meta["score"], mode, timing_context)' in MAIN


def test_same_user_does_not_spawn_duplicate_active_prediction_jobs():
    assert "SELECT job_id,status,message FROM prediction_jobs WHERE chat_id=? AND status IN ('waiting','processing','queued')" in MAIN
    assert 'details.get("prediction_id") != record.get("prediction_id")' in MAIN
