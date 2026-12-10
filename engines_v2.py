"""Moteurs de cible spécialisés de Miguel IA Lucky Jet V2.
Le contexte, les signaux et les données sont calculés dans main.py. Chaque moteur
transforme ensuite les mêmes statistiques robustes en une cible bornée propre à
son mode. Les sorties sont des estimations heuristiques, pas des probabilités.
"""
from __future__ import annotations

import math


def _bounded_target(value: float, minimum: float, maximum: float) -> float:
    value = float(value)
    minimum = float(minimum)
    maximum = float(maximum)
    if minimum > maximum:
        raise ValueError("minimum must be <= maximum")
    if value != value or value in (float("inf"), float("-inf")):
        value = minimum
    return round(max(minimum, min(maximum, value)), 2)


def predict_2x10(median: float, iqr: float, score: float,
                 minimum: float = 2.0, maximum: float = 10.0) -> dict:
    score = max(0.0, min(1.0, float(score)))
    dispersion = max(0.0, float(iqr))
    target = float(median) + (0.35 + 0.35 * score) * dispersion
    return {"target": _bounded_target(target, minimum, maximum), "strategy": "robust_median_iqr_2x10"}


def predict_grosse(median: float, iqr: float, score: float,
                   minimum: float = 2.0, maximum: float = 30.0) -> dict:
    score = max(0.0, min(1.0, float(score)))
    dispersion = max(0.0, float(iqr))
    target = float(median) + (1.25 + 1.75 * score) * dispersion
    return {"target": _bounded_target(target, minimum, maximum), "strategy": "robust_median_iqr_grosse"}


def predict_ultra(median: float, iqr: float, score: float, dynamic_cap: float,
                  minimum: float = 5.0, maximum: float = 100.0,
                  event_context: dict | None = None) -> dict:
    """Moteur Ultra : historique d'événements similaires, sinon estimation prudente."""
    score = max(0.0, min(1.0, float(score)))
    dispersion = max(0.0, float(iqr))
    event_context = event_context if isinstance(event_context, dict) else {}
    try:
        similar_count = max(0, int(event_context.get("similar_count", 0) or 0))
        relevance = float(event_context.get("relevance", 0.0) or 0.0)
        event_median = event_context.get("median_multiplier")
    except (TypeError, ValueError, OverflowError):
        similar_count, relevance, event_median = 0, 0.0, None
    if not math.isfinite(relevance):
        relevance = 0.0
    relevance = max(0.0, min(100.0, relevance))
    cap = _bounded_target(dynamic_cap, minimum, maximum)
    if similar_count >= 5 and relevance >= 50.0 and event_median is not None:
        try:
            candidate = float(event_median)
            if math.isfinite(candidate) and candidate >= minimum:
                return {"target": _bounded_target(candidate, minimum, maximum),
                        "dynamic_cap_reference": cap, "event_samples": similar_count,
                        "event_context_relevance": round(relevance, 1),
                        "strategy": "ultra_event_context_empirical"}
        except (TypeError, ValueError, OverflowError):
            pass
    target = float(median) + (2.0 + 4.0 * score) * dispersion
    return {"target": _bounded_target(min(target, cap), minimum, maximum),
            "dynamic_cap_applied": cap, "event_samples": similar_count,
            "event_context_relevance": round(relevance, 1),
            "strategy": "robust_median_iqr_ultra_uncalibrated"}
