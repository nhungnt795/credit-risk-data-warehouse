import numpy as np
import pandas as pd
import pytest

from credit_warehouse.ingest import select_cases
from credit_warehouse.modeling import credit_score, metrics, risk_band, temporal_split
from credit_warehouse.settings import features, identifier, settings


def test_selection_is_order_invariant_and_label_independent():
    base = pd.DataFrame({"case_id": range(1000), "WEEK_NUM": np.arange(1000) % 20, "target": 0})
    selected = select_cases(base, 101, 7)
    changed = base.sample(frac=1, random_state=3).assign(target=1)
    assert selected.case_id.tolist() == select_cases(changed, 101, 7).case_id.tolist()
    assert len(selected) == 101
    assert selected.WEEK_NUM.nunique() == 20


def test_duplicate_case_is_rejected():
    with pytest.raises(ValueError, match="unique"):
        select_cases(pd.DataFrame({"case_id": [1, 1], "WEEK_NUM": [0, 1]}), 1, 7)


def test_time_split_and_gap():
    frame = pd.DataFrame(
        [
            dict(week_num=w, date_decision=f"2020-{1 + w // 4:02d}-{1 + (w % 4) * 7:02d}", target=y)
            for w in range(24)
            for y in [0, 1]
        ]
    )
    split = temporal_split(frame, gap_weeks=2)
    assert split["train"].week_num.max() + 2 < split["validation"].week_num.min()
    assert split["validation"].week_num.max() + 2 < split["holdout"].week_num.min()
    assert set(split["train"].index).isdisjoint(split["holdout"].index)


def test_score_is_monotonic_and_anchored():
    cfg = settings()["scoring"]
    p = np.array([0, 1 / (cfg["base_good_bad_odds"] + 1), 0.5, 1])
    score = credit_score(p)
    assert np.isfinite(score).all()
    assert np.all(np.diff(score) < 0)
    assert score[1] == pytest.approx(cfg["base_score"])
    assert risk_band(np.array([0.0, 1.0])).tolist() == [cfg["risk_labels"][0], cfg["risk_labels"][-1]]


def test_metrics_single_class_is_explicitly_undefined():
    assert metrics([0, 0], [0.1, 0.2])["auc"] is None
    assert metrics([0, 1], [0.1, 0.9])["ks"] == 1


def test_contract_is_explicit_and_identifiers_safe():
    names = [f["name"] for f in features()]
    assert len(names) == len(set(names))
    assert not {"target", "case_id", "date_decision", "week_num"}.intersection(names)
    for value in ["../escape", "a/b", "x'; drop table x", ""]:
        with pytest.raises(ValueError):
            identifier(value)
