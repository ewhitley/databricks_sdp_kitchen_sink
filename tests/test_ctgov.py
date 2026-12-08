import pytest

from kitchen_sink_lib.ctgov import parse_age_years, parse_conditions_option, study_to_row


@pytest.mark.parametrize("v,expected", [("18 Years", 18.0), ("6 Months", 0.5), ("N/A", None), (None, None), ("65 years", 65.0)])
def test_parse_age(v, expected):
    assert parse_age_years(v) == expected


def test_parse_conditions():
    assert parse_conditions_option("a=type 2 diabetes| b = COPD ") == [("a", "type 2 diabetes"), ("b", "COPD")]
    with pytest.raises(ValueError):
        parse_conditions_option("")
    with pytest.raises(ValueError):
        parse_conditions_option("no-equals-sign")


def test_study_to_row_flattens():
    study = {"protocolSection": {
        "identificationModule": {"nctId": "NCT0001", "briefTitle": "A trial"},
        "statusModule": {"overallStatus": "RECRUITING", "startDateStruct": {"date": "2026-01"}},
        "designModule": {"studyType": "INTERVENTIONAL", "phases": ["PHASE3"]},
        "eligibilityModule": {"sex": "ALL", "minimumAge": "18 Years", "eligibilityCriteria": "Inclusion: ..."},
        "contactsLocationsModule": {"locations": [
            {"country": "United States", "state": "Texas"}, {"country": "United States", "state": "Ohio"},
            {"country": "Canada", "state": "Ontario"}]},
    }}
    row = study_to_row("t2d", "type 2 diabetes", study)
    assert row[2] == "NCT0001"
    assert row[12] == 18.0 and row[13] is None
    assert row[16] == ["Ohio", "Texas"] and row[17] == 2
