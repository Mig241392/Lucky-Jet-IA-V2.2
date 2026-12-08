import math
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from engines_v2 import predict_2x10, predict_grosse, predict_ultra


def test_mode_engines_respect_business_ranges():
    assert 2.0 <= predict_2x10(8, 10, 1.0)["target"] <= 10.0
    assert 2.0 <= predict_grosse(20, 20, 1.0)["target"] <= 30.0
    assert 5.0 <= predict_ultra(90, 90, 1.0, 100)["target"] <= 100.0


def test_ultra_dynamic_cap_is_enforced():
    result = predict_ultra(80, 30, 1.0, 12.5)
    assert result["target"] <= 12.5
    assert result["dynamic_cap_applied"] == 12.5


def test_invalid_inputs_are_bounded_safely():
    assert predict_2x10(float("nan"), 1, 0.5)["target"] == 2.0
    assert predict_ultra(5, 1, 0.5, float("inf"))["target"] <= 100.0


def test_ultra_uses_similar_event_context_only_with_minimum_evidence():
    matched = predict_ultra(2.0, 1.0, 0.4, 8.0, event_context={
        "similar_count": 7, "relevance": 72.0, "median_multiplier": 54.0
    })
    assert matched["target"] == 54.0
    assert matched["strategy"] == "ultra_event_context_empirical"
    weak = predict_ultra(2.0, 1.0, 0.4, 8.0, event_context={
        "similar_count": 4, "relevance": 72.0, "median_multiplier": 54.0
    })
    assert weak["target"] <= 8.0
    assert weak["strategy"] == "robust_median_iqr_ultra_uncalibrated"
