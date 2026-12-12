"""Checks for the Task 5 scoring helpers. Run: python test_scoring.py (or pytest)."""
import pandas as pd

from main import _load_health_model, _minmax

METRICS = ["pct_reviewed_within_7d", "merge_rate_external", "pct_open_stale", "top_author_share",
           "returning_contributor_share", "release_interval_cv", "contributor_trend_pct"]


def test_weights_sum_to_one():
    model = _load_health_model(METRICS)
    assert abs(model.weight.sum() - 1) < 1e-9
    assert abs(model.drop_duplicates("dimension").dim_weight.sum() - 1) < 1e-9


def test_minmax_direction_and_ties():
    v = pd.Series([1.0, 2.0, 3.0])
    assert list(_minmax(v, "higher")) == [0, 0.5, 1]
    assert list(_minmax(v, "lower")) == [1, 0.5, 0]
    assert list(_minmax(pd.Series([2.0, 2.0]), "higher")) == [0.5, 0.5]


if __name__ == "__main__":
    test_weights_sum_to_one()
    test_minmax_direction_and_ties()
    print("ok")
