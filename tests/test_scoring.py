import pytest
from conftest import CONFIG_DIR

from kitchen_sink_lib import config as cfg
from kitchen_sink_lib.scoring import ScoringWeights, is_contactable, score_row, score_sql


def test_weights_from_repo_config():
    w = ScoringWeights.from_config(cfg.load_yaml(f"{CONFIG_DIR}/recruitment.yml"))
    assert w.research_opt_in == 25
    assert w.min_score_to_queue == 30


def test_unknown_weight_rejected():
    with pytest.raises(ValueError):
        ScoringWeights.from_config({"scoring": {"weights": {"astrology": 5}}})


def test_negative_weight_rejected():
    with pytest.raises(ValueError):
        ScoringWeights.from_config({"scoring": {"weights": {"research_opt_in": -1}}})


def test_score_row_caps_dx_evidence():
    w = ScoringWeights()
    assert score_row({"dx_claims_in_lookback": 100}, w) == w.dx_evidence_cap


def test_score_row_full():
    w = ScoringWeights()
    row = dict(dx_claims_in_lookback=3, has_upcoming_appointment=True, appointment_in_recruiting_department=True,
               research_preference="OPT_IN", trial_site_in_patient_state=False, expressed_research_interest=True)
    assert score_row(row, w) == 6 + 15 + 10 + 25 + 0 + 15


def test_sql_mentions_every_weight():
    sql = score_sql(ScoringWeights(research_opt_in=99.0))
    assert "99.0" in sql and "OPT_IN" in sql


def test_contactable():
    assert not is_contactable({"research_preference": "OPT_OUT"})
    assert not is_contactable({"research_preference": "OPT_IN", "is_deceased": True})
    assert is_contactable({"research_preference": "UNKNOWN"})
