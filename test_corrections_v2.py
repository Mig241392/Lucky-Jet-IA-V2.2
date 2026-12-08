from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
MAIN = (ROOT / "main.py").read_text(encoding="utf-8")
HTML = (ROOT / "static" / "index.html").read_text(encoding="utf-8")


def test_operational_threshold_is_explicit_and_independent_of_assurance():
    assert 'operational_threshold = float(min_target)' in MAIN
    assert 'math.floor(assurance)' not in MAIN


def test_target_learning_is_not_operational_gain_loss_learning():
    assert 'won = float(real_max) >= float(target)' in MAIN
    assert 'target_hit = rec.get("target_hit")' in MAIN
    assert 'if r.get("target_hit") is not None' in MAIN
    assert 'wins = sum(1 for r in matches if r.get("target_hit") is True)' in MAIN


def test_feedback_records_separate_all_four_success_objectives():
    for key in ('"operational"', '"assurance"', '"reliability"', '"target"'):
        assert key in MAIN
    assert 'record["target_hit"] = bool(max_cote >= float(record.get("target")' in MAIN


def test_retraining_counts_only_verified_target_outcomes():
    assert 'return sum(1 for r in _traceable_feedback_records(mode) if r.get("target_hit") is not None)' in MAIN
    assert 'verified_records = [r for r in _traceable_feedback_records(mode) if r.get("target_hit") is not None]' in MAIN


def test_empirical_threshold_estimates_use_explicit_jeffreys_prior_and_minimum_sample():
    assert 'def _empirical_threshold_probabilities(' in MAIN
    assert 'min_samples=20' in MAIN
    assert 'a, b = hits + 0.5, total - hits + 0.5' in MAIN
    assert 'scipy_stats.beta.ppf' in MAIN


def test_no_target_recommendation_before_walk_forward_beats_baseline():
    assert 'probability_evaluations", 0) >= 30' in MAIN
    assert 'baseline_evaluations", 0) >= 30' in MAIN
    assert 'beats_baseline") is True' in MAIN
    assert 'signal_non_confirme_validation_en_cours' in MAIN


def test_unconfirmed_candidate_target_is_hidden_in_bot_and_miniapp():
    assert 'aucune cible recommandée' in MAIN
    assert 'recommendation_status == "eligible_baseline_beaten" else None' in MAIN
    assert "'Signal non confirmé'" in HTML
    assert 'Expérimentale · non recommandée' in HTML


def test_regime_shift_detection_uses_robust_statistics_and_nonparametric_test():
    assert 'scipy_stats.mannwhitneyu(recent, prior' in MAIN
    assert 'regime_p <= 0.10 and regime_effect >= 0.80' in MAIN
    assert 'signal_non_confirme_changement_regime' in MAIN


def test_unvalidated_model_scores_do_not_drive_target():
    assert 'target_score = 0.5' in MAIN
    assert 'predict_grosse(median_recent, iqr, target_score' in MAIN
    assert 'target_calibration_validated' in MAIN


def test_validation_exposes_brier_logloss_calibration_bins_and_drift():
    assert '"brier_score"' in MAIN
    assert '"log_loss"' in MAIN
    assert '"calibration_bins"' in MAIN
    assert '"target_overestimation_risk"' in MAIN
    assert '"target_drift"' in MAIN


def test_legacy_memory_archive_is_non_destructive_and_hash_verified():
    assert 'CREATE TABLE IF NOT EXISTS legacy_memory_files' in MAIN
    assert 'raw_bytes BLOB NOT NULL' in MAIN
    assert 'hashlib.sha256(raw).hexdigest()' in MAIN
    assert 'LEGACY_MEMORY_FILENAMES' in MAIN
    assert 'archive_legacy_memory_files()' in MAIN
    assert 'os.remove(path)' not in MAIN


def test_unvalidated_raw_model_consensus_is_diagnostic_only():
    start = MAIN.index("def compute_predictions(")
    end = MAIN.index("def run_prediction_pipeline", start)
    function = MAIN[start:end]
    assert '"model_consensus": round(model_consensus, 3)' in function
    assert 'elif model_consensus < 0.35' not in function
    assert 'target_score = 0.5' in function


def test_target_recommendation_requires_at_least_50_context_matches():
    assert 'order[:min(100, len(order))]' in MAIN
    assert 'item.get("samples", 0) >= 50' in MAIN
    assert 'item.get("confidence_level") in ("moderate", "high")' in MAIN


def test_target_probability_validation_reads_its_own_snapshot_field():
    start = MAIN.index('def _mode_validation_summary(')
    end = MAIN.index("@app.route('/api/miniapp/stats'", start)
    section = MAIN[start:end]
    assert 'raw_target = r.get("target_probability")' in section
    assert '(r.get("snapshot") or {}).get("target")' not in section


def test_assurance_and_reliability_have_separate_historical_hit_rates():
    start = MAIN.index('def _mode_validation_summary(')
    end = MAIN.index("@app.route('/api/miniapp/stats'", start)
    section = MAIN[start:end]
    assert '"assurance_success"' in section
    assert '"reliability_success"' in section
    assert '"assurance_hit_rate"' in section
    assert '"reliability_hit_rate"' in section


def test_miniapp_displays_assurance_and_reliability_hit_rates_separately():
    assert 'validation.assurance_hit_rate' in HTML
    assert 'validation.reliability_hit_rate' in HTML
    assert 'Atteinte assurance' in HTML
    assert 'Atteinte fiabilité' in HTML
