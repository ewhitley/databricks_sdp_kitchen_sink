import pytest
from conftest import CONFIG_DIR

from kitchen_sink_lib import config as cfg


def test_repo_cohorts_parse():
    cohorts = cfg.parse_cohorts(cfg.load_yaml(f"{CONFIG_DIR}/cohorts.yml"))
    names = [c.name for c in cohorts]
    assert "type2_diabetes" in names
    assert "heart_failure" not in names  # disabled in the shipped config
    all_names = [c.name for c in cfg.parse_cohorts(cfg.load_yaml(f"{CONFIG_DIR}/cohorts.yml"), include_disabled=True)]
    assert "heart_failure" in all_names


def test_dx_predicate_with_exclusions():
    c = cfg.Cohort(name="mdd", title="x", icd10_prefixes=("F32", "F33"), exclude_icd10_prefixes=("F32.A",))
    assert c.dx_predicate("dx") == "((dx LIKE 'F32%' OR dx LIKE 'F33%') AND NOT (dx LIKE 'F32A%'))"


@pytest.mark.parametrize("bad", ["E11'; DROP TABLE x;--", "E 11"])
def test_dx_prefix_injection_rejected(bad):
    with pytest.raises(ValueError):
        cfg.Cohort(name="x", title="x", icd10_prefixes=(bad,)).dx_predicate()


def test_cohort_validation():
    with pytest.raises(ValueError):
        cfg.Cohort(name="Bad-Name", title="x", icd10_prefixes=("E11",))
    with pytest.raises(ValueError):
        cfg.Cohort(name="x", title="x", icd10_prefixes=("E11",), min_age=70, max_age=20)


def test_repo_quality_rules_parse_and_quarantine():
    rules = cfg.parse_quality_rules(cfg.load_yaml(f"{CONFIG_DIR}/quality_rules.yml"))
    t = rules["claim_lines_conformed"]
    assert t.quarantine
    assert set(t.by_action("drop")) == {"plausible_age", "icd10_format"}
    pred = t.quarantine_predicate()
    assert pred.count("NOT coalesce") == 2
    assert rules["reference_tables"].by_action("fail") == {"reference_not_empty": "row_count > 0"}


def test_rule_action_validated():
    with pytest.raises(ValueError):
        cfg.Rule(name="x", expr="1=1", action="explode")


def test_duplicate_rule_names_rejected():
    doc = {"tables": {"t": {"rules": [{"name": "a", "expr": "1=1"}, {"name": "a", "expr": "2=2"}]}}}
    with pytest.raises(ValueError):
        cfg.parse_quality_rules(doc)


def test_sources_parse():
    srcs = cfg.parse_sources(cfg.load_yaml(f"{CONFIG_DIR}/sources.yml"))
    assert {s.name for s in srcs} == {"icd10_chapters", "place_of_service", "research_departments"}


def test_sql_in_list_escapes():
    assert cfg.sql_in_list(["a", "O'Brien"]) == "('a', 'O''Brien')"
