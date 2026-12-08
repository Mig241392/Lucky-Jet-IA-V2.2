import ast
from pathlib import Path
import numpy as np

ROOT = Path(__file__).resolve().parents[1]
TREE = ast.parse((ROOT / 'main.py').read_text(encoding='utf-8'))


def load_function(name):
    node = next(n for n in TREE.body if isinstance(n, ast.FunctionDef) and n.name == name)
    namespace = {'np': np}
    exec(compile(ast.Module(body=[node], type_ignores=[]), 'main.py', 'exec'), namespace)
    return namespace[name]


choose_analysis_window = load_function('choose_analysis_window')


def test_high_events_do_not_change_volatility_or_trend_window():
    base = [1.0, 1.87, 2.21, 1.35, 1.17, 1.07, 4.11, 1.80, 1.17, 1.07,
            4.84, 1.0, 6.93, 1.24, 6.13, 1.17, 1.0, 1.0]
    with_spikes = list(base)
    with_spikes.insert(2, 26.51)
    with_spikes.insert(13, 20.03)
    d1, diag1 = choose_analysis_window(base)
    d2, diag2 = choose_analysis_window(with_spikes)
    assert diag1['selected_ordinary_count'] == diag2['selected_ordinary_count']
    assert diag1['recent_volatility'] == diag2['recent_volatility']
    assert diag1['trend'] == diag2['trend']
    assert diag2['excluded_count'] == 2
    assert d2 >= d1


def test_one_to_four_ordinary_values_scan_all_received_rounds():
    rounds = [12.0, 15.0, 1.2, 18.0, 1.5, 22.0, 1.7, 25.0, 1.9]
    depth, diagnostics = choose_analysis_window(rounds)
    assert depth == len(rounds)
    assert diagnostics['valid_count'] == 4
    assert diagnostics['selected_ordinary_count'] == 4
