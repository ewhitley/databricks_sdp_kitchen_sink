"""Pure-Python helpers for the ClinicalTrials.gov v2 API (no Spark import -> unit-testable anywhere)."""

from __future__ import annotations

import json
import re
from typing import Any

API_URL = "https://clinicaltrials.gov/api/v2/studies"

SCHEMA = """
    cohort STRING,
    search_term STRING,
    nct_id STRING,
    brief_title STRING,
    overall_status STRING,
    study_type STRING,
    phases ARRAY<STRING>,
    conditions ARRAY<STRING>,
    interventions ARRAY<STRING>,
    lead_sponsor STRING,
    start_date STRING,
    sex STRING,
    minimum_age_years DOUBLE,
    maximum_age_years DOUBLE,
    healthy_volunteers BOOLEAN,
    eligibility_criteria STRING,
    us_site_states ARRAY<STRING>,
    us_site_count INT,
    raw_json STRING
"""

_AGE = re.compile(r"^\s*(\d+(?:\.\d+)?)\s*(year|month|week|day|hour|minute)s?\s*$", re.IGNORECASE)
_UNIT_TO_YEARS = {"year": 1.0, "month": 1 / 12, "week": 1 / 52.1775, "day": 1 / 365.25, "hour": 1 / 8766, "minute": 1 / 525960}


def parse_age_years(value: str | None) -> float | None:
    """'18 Years' -> 18.0, '6 Months' -> 0.5, 'N/A' / None -> None."""
    if not value:
        return None
    m = _AGE.match(value)
    if not m:
        return None
    return round(float(m.group(1)) * _UNIT_TO_YEARS[m.group(2).lower()], 3)


def parse_conditions_option(value: str) -> list[tuple[str, str]]:
    """'cohort_a=term one|cohort_b=term two' -> [('cohort_a','term one'), ('cohort_b','term two')]"""
    pairs = []
    for chunk in (value or "").split("|"):
        chunk = chunk.strip()
        if not chunk:
            continue
        if "=" not in chunk:
            raise ValueError(f"conditions entry {chunk!r} must look like cohort=search term")
        cohort, term = chunk.split("=", 1)
        pairs.append((cohort.strip(), term.strip()))
    if not pairs:
        raise ValueError("option 'conditions' is required")
    return pairs


def study_to_row(cohort: str, term: str, study: dict[str, Any]) -> tuple:
    """Flatten one API study document into a row matching SCHEMA."""
    ps = study.get("protocolSection", {})
    ident = ps.get("identificationModule", {})
    status = ps.get("statusModule", {})
    design = ps.get("designModule", {})
    elig = ps.get("eligibilityModule", {})
    conds = ps.get("conditionsModule", {})
    arms = ps.get("armsInterventionsModule", {})
    sponsor = ps.get("sponsorCollaboratorsModule", {}).get("leadSponsor", {})
    locs = ps.get("contactsLocationsModule", {}).get("locations", []) or []
    us = [loc for loc in locs if loc.get("country") == "United States"]
    states = sorted({loc.get("state") for loc in us if loc.get("state")})
    return (
        cohort,
        term,
        ident.get("nctId"),
        ident.get("briefTitle"),
        status.get("overallStatus"),
        design.get("studyType"),
        design.get("phases") or [],
        conds.get("conditions") or [],
        [i.get("name") for i in (arms.get("interventions") or []) if i.get("name")],
        sponsor.get("name"),
        (status.get("startDateStruct") or {}).get("date"),
        elig.get("sex"),
        parse_age_years(elig.get("minimumAge")),
        parse_age_years(elig.get("maximumAge")),
        elig.get("healthyVolunteers"),
        elig.get("eligibilityCriteria"),
        states,
        len(us),
        json.dumps(study)[:200_000],
    )
