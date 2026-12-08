"""Research-candidate scoring, driven by config/recruitment.yml.

Two equivalent implementations:
  * `score_sql(weights)`  -> a Spark SQL expression the pipeline evaluates (vectorized, scales to millions)
  * `score_row(row, weights)` -> a pure-Python reference used by unit tests to pin the business logic

Keeping both in one tested module means a research coordinator can change weights in YAML and
the pipeline, tests, and documentation all stay in agreement.
"""

from __future__ import annotations

from dataclasses import dataclass, fields
from typing import Any, Mapping


@dataclass(frozen=True)
class ScoringWeights:
    dx_evidence_per_claim: float = 2.0
    dx_evidence_cap: float = 10.0
    upcoming_appointment: float = 15.0
    appointment_in_recruiting_department: float = 10.0
    research_opt_in: float = 25.0
    trial_site_in_patient_state: float = 10.0
    expressed_research_interest_in_notes: float = 15.0
    min_score_to_queue: float = 30.0

    @classmethod
    def from_config(cls, doc: Mapping[str, Any]) -> "ScoringWeights":
        raw = dict((doc.get("scoring") or {}).get("weights") or {})
        if "min_score_to_queue" in (doc.get("scoring") or {}):
            raw["min_score_to_queue"] = doc["scoring"]["min_score_to_queue"]
        known = {f.name for f in fields(cls)}
        unknown = set(raw) - known
        if unknown:
            raise ValueError(f"Unknown scoring weights in config: {sorted(unknown)}")
        for k, v in raw.items():
            if not isinstance(v, (int, float)) or v < 0:
                raise ValueError(f"Weight {k} must be a non-negative number, got {v!r}")
        return cls(**{k: float(v) for k, v in raw.items()})


# Column contract expected by score_sql / score_row
FEATURE_COLUMNS = (
    "dx_claims_in_lookback",  # int
    "has_upcoming_appointment",  # bool
    "appointment_in_recruiting_department",  # bool
    "research_preference",  # 'OPT_IN' | 'OPT_OUT' | 'UNKNOWN'
    "trial_site_in_patient_state",  # bool
    "expressed_research_interest",  # bool (AI-extracted from clinical notes)
)


def score_sql(w: ScoringWeights) -> str:
    """Spark SQL expression producing a 0..N score. Booleans may be NULL (treated as false)."""
    return f"""(
  least(coalesce(dx_claims_in_lookback, 0) * {w.dx_evidence_per_claim}, {w.dx_evidence_cap})
  + CASE WHEN coalesce(has_upcoming_appointment, false) THEN {w.upcoming_appointment} ELSE 0 END
  + CASE WHEN coalesce(appointment_in_recruiting_department, false) THEN {w.appointment_in_recruiting_department} ELSE 0 END
  + CASE WHEN research_preference = 'OPT_IN' THEN {w.research_opt_in} ELSE 0 END
  + CASE WHEN coalesce(trial_site_in_patient_state, false) THEN {w.trial_site_in_patient_state} ELSE 0 END
  + CASE WHEN coalesce(expressed_research_interest, false) THEN {w.expressed_research_interest_in_notes} ELSE 0 END
)"""


def score_explanation_sql(w: ScoringWeights) -> str:
    """Human-readable 'why was this patient queued' string for research coordinators."""
    return f"""concat_ws('; ',
  concat('dx evidence: ', cast(least(coalesce(dx_claims_in_lookback, 0) * {w.dx_evidence_per_claim}, {w.dx_evidence_cap}) as int)),
  CASE WHEN coalesce(has_upcoming_appointment, false) THEN 'upcoming appointment (+{int(w.upcoming_appointment)})' END,
  CASE WHEN coalesce(appointment_in_recruiting_department, false) THEN 'visit in recruiting dept (+{int(w.appointment_in_recruiting_department)})' END,
  CASE WHEN research_preference = 'OPT_IN' THEN 'opted in to research contact (+{int(w.research_opt_in)})' END,
  CASE WHEN coalesce(trial_site_in_patient_state, false) THEN 'trial site in patient state (+{int(w.trial_site_in_patient_state)})' END,
  CASE WHEN coalesce(expressed_research_interest, false) THEN 'expressed interest in notes (+{int(w.expressed_research_interest_in_notes)})' END
)"""


def score_row(row: Mapping[str, Any], w: ScoringWeights) -> float:
    """Pure-Python reference implementation of score_sql (used in tests)."""
    s = min((row.get("dx_claims_in_lookback") or 0) * w.dx_evidence_per_claim, w.dx_evidence_cap)
    s += w.upcoming_appointment if row.get("has_upcoming_appointment") else 0
    s += w.appointment_in_recruiting_department if row.get("appointment_in_recruiting_department") else 0
    s += w.research_opt_in if row.get("research_preference") == "OPT_IN" else 0
    s += w.trial_site_in_patient_state if row.get("trial_site_in_patient_state") else 0
    s += w.expressed_research_interest_in_notes if row.get("expressed_research_interest") else 0
    return float(s)


def is_contactable(row: Mapping[str, Any]) -> bool:
    """Hard rule: never queue a patient who opted out or is deceased."""
    return row.get("research_preference") != "OPT_OUT" and not row.get("is_deceased", False)
