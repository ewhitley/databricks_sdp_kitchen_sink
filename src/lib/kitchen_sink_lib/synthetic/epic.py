"""Synthetic Epic-style registration (ADT) and research-preference events.

The JSON envelope loosely mirrors what an integration engine emits from Epic ADT feeds / event APIs:

  ADT^A04  patient registered for an (upcoming) visit      -> carries demographics + visit
  ADT^A08  patient demographics updated                      -> carries demographics
  RESEARCH^PREF  research-contact preference recorded (e.g. MyChart opt-in/out)

A small fraction of events are deliberately *bad* (missing MRN, unknown event type, future timestamps,
re-sent duplicates, malformed phone numbers) so the pipeline's expectations have something to catch.
"""

from __future__ import annotations

import datetime as dt
import json
import os
import random
import uuid
from typing import Any, Iterable

from .common import DX_TO_DEPARTMENTS, SITES, VISIT_TYPES, fake_phone

_STREETS = ["Oak", "Maple", "Cedar", "Elm", "Pine", "Lake", "Hill", "Park", "River", "Sunset", "Ridge", "Willow"]
_SUFFIX = ["St", "Ave", "Rd", "Ln", "Dr", "Ct", "Blvd"]
_REASONS = {
    "Endocrinology": ["Diabetes follow-up", "A1c review", "Weight management", "Thyroid follow-up"],
    "Primary Care": ["Annual physical", "Follow-up chronic conditions", "Medication refill", "Blood pressure check"],
    "Cardiology": ["Hypertension follow-up", "Chest pain evaluation", "Heart failure follow-up"],
    "Pulmonology": ["COPD follow-up", "Shortness of breath", "Pulmonary function review"],
    "Behavioral Health": ["Depression follow-up", "Medication management", "Therapy intake"],
    "Physical Medicine & Rehab": ["Low back pain", "Physical therapy evaluation", "Spine follow-up"],
    "Nephrology": ["CKD follow-up"],
}


def _ts(d: dt.datetime) -> str:
    return d.replace(microsecond=0).isoformat() + "Z"


def _demographics(p: dict[str, Any]) -> dict[str, Any]:
    return {
        "mrn": p["mrn"],
        "name": {"given": p["first_name"], "family": p["last_name"]},
        "birth_date": p["birth_date"],
        "sex": p["sex"],
        "phone": p["phone"],
        "email": p["email"],
        "address": {"line": p["address_line"], "city": p["city"], "state": p["state"], "zip": p["zip"]},
        "preferred_language": p["preferred_language"],
        "confidentiality": "R" if p.get("is_restricted") else None,
        "deceased": bool(p.get("is_deceased")),
    }


def _envelope(event_type: str, ts: dt.datetime, site: str, patient: dict | None, **extra) -> dict[str, Any]:
    e = {
        "event_id": str(uuid.uuid4()),
        "event_type": event_type,
        "event_ts": _ts(ts),
        "source_system": f"EPIC_{site}",
        "facility": SITES[site],
        "patient": patient,
    }
    e.update(extra)
    return e


def _new_address(rng: random.Random, p: dict) -> dict:
    p = dict(p)
    p["address_line"] = f"{rng.randint(10, 9999)} {rng.choice(_STREETS)} {rng.choice(_SUFFIX)}"
    p["zip"] = p["zip"][:3] + f"{rng.randint(0, 99):02d}"
    return p


def _pick_department(rng: random.Random, dx3: list[str]) -> str:
    options = [d for code in dx3 for d in DX_TO_DEPARTMENTS.get(code, [])]
    if options and rng.random() < 0.8:
        return rng.choice(options)
    return rng.choice(["Primary Care", "Primary Care", "Cardiology", "Endocrinology", "Behavioral Health", "Pulmonology"])


def _visit(rng: random.Random, appt: dt.datetime, dept: str) -> dict:
    return {
        "csn": str(rng.randint(10**9, 10**10 - 1)),
        "appointment_ts": _ts(appt),
        "department": dept,
        "visit_type": rng.choice(VISIT_TYPES),
        "reason": rng.choice(_REASONS.get(dept, ["Office visit"])),
    }


def _corrupt(rng: random.Random, events: list[dict], now: dt.datetime) -> list[dict]:
    """Inject a realistic trickle of bad data."""
    out = []
    for e in events:
        r = rng.random()
        if r < 0.005 and e.get("patient"):
            e["patient"] = dict(e["patient"], mrn=None)  # missing MRN
        elif r < 0.008:
            e["event_type"] = "ADT^A99"  # unknown / unsupported type
        elif r < 0.010:
            e["event_ts"] = _ts(now + dt.timedelta(days=rng.randint(30, 400)))  # clock skew -> future
        elif r < 0.013 and e.get("patient"):
            e["patient"] = dict(e["patient"], phone="555-CALL-ME")  # malformed phone
        out.append(e)
        if rng.random() < 0.004:
            out.append(json.loads(json.dumps(e)))  # interface engine re-sent the same message
    return out


def backfill_events(
    patients: list[dict], patient_dx: dict[str, list[str]], now: dt.datetime, seed: int = 7
) -> list[dict]:
    """History: first registration for everyone, some demographic changes, research preferences."""
    rng = random.Random(seed)
    events: list[dict] = []
    start = now - dt.timedelta(days=3 * 365)
    for p in patients:
        site = p["home_site"]
        t0 = start + dt.timedelta(seconds=rng.randint(0, int((now - start).total_seconds() * 0.7)))
        dept = _pick_department(rng, patient_dx.get(p["mrn"], []))
        events.append(
            _envelope("ADT^A04", t0, site, _demographics(p), visit=_visit(rng, t0 + dt.timedelta(days=rng.randint(1, 20)), dept))
        )
        current, t = dict(p), t0
        for _ in range(rng.choices([0, 1, 2, 3], weights=[70, 20, 7, 3])[0]):
            t = t + dt.timedelta(days=rng.randint(20, 300))
            if t >= now:
                break
            change = rng.choices(["address", "phone", "name"], weights=[60, 35, 5])[0]
            if change == "address":
                current = _new_address(rng, current)
            elif change == "phone":
                current = dict(current, phone=fake_phone(rng))
            else:
                current = dict(current, last_name=current["last_name"] + "-" + rng.choice(["Lee", "Smith", "Garcia", "Nguyen"]))
            events.append(_envelope("ADT^A08", t, site, _demographics(current)))
        pref = rng.choices(["OPT_IN", "OPT_OUT", None], weights=[40, 12, 48])[0]
        if pref:
            tp = t0 + dt.timedelta(days=rng.randint(1, 400))
            if tp < now:
                events.append(_research_pref(rng, tp, site, p["mrn"], pref))
                if rng.random() < 0.08:  # changed their mind later
                    tp2 = tp + dt.timedelta(days=rng.randint(10, 200))
                    if tp2 < now:
                        flipped = "OPT_OUT" if pref == "OPT_IN" else "OPT_IN"
                        events.append(_research_pref(rng, tp2, site, p["mrn"], flipped))
    events.sort(key=lambda e: e["event_ts"])
    return _corrupt(rng, events, now)


def _research_pref(rng: random.Random, ts: dt.datetime, site: str, mrn: str, status: str) -> dict:
    return _envelope(
        "RESEARCH^PREF",
        ts,
        site,
        {"mrn": mrn},
        research_preference={
            "status": status,
            "channel": rng.choice(["MYCHART", "MYCHART", "CLINIC_FORM", "PHONE"]),
            "scope": "ALL_STUDIES",
        },
    )


def incremental_batch(
    patients: list[dict],
    patient_dx: dict[str, list[str]],
    now: dt.datetime,
    n_appointments: int = 150,
    seed: int | None = None,
) -> dict[str, list[dict]]:
    """A 'new' batch of real-time events: upcoming appointments plus a few updates and preference changes.

    Returns {site: [events]} so each site's feed lands in its own folder (two interface feeds).
    """
    rng = random.Random(seed)
    alive = [p for p in patients if not p.get("is_deceased")]
    # Bias toward patients with research-relevant conditions, as real schedules would be.
    weighted = [p for p in alive if patient_dx.get(p["mrn"])] * 3 + alive
    by_site: dict[str, list[dict]] = {s: [] for s in SITES}
    for _ in range(n_appointments):
        p = rng.choice(weighted)
        site = p["home_site"] if rng.random() < 0.85 else rng.choice(list(SITES))
        ts = now - dt.timedelta(minutes=rng.randint(0, 600))
        appt = now + dt.timedelta(days=rng.randint(1, 21), hours=rng.randint(8, 16))
        dept = _pick_department(rng, patient_dx.get(p["mrn"], []))
        by_site[site].append(_envelope("ADT^A04", ts, site, _demographics(p), visit=_visit(rng, appt, dept)))
    for _ in range(max(1, n_appointments // 10)):
        p = rng.choice(alive)
        by_site[p["home_site"]].append(
            _envelope("ADT^A08", now - dt.timedelta(minutes=rng.randint(0, 600)), p["home_site"], _demographics(_new_address(rng, p)))
        )
    for _ in range(max(1, n_appointments // 8)):
        p = rng.choice(alive)
        status = rng.choices(["OPT_IN", "OPT_OUT"], weights=[60, 40])[0]
        by_site[p["home_site"]].append(
            _research_pref(rng, now - dt.timedelta(minutes=rng.randint(0, 300)), p["home_site"], p["mrn"], status)
        )
    return {s: _corrupt(rng, sorted(ev, key=lambda e: e["event_ts"]), now) for s, ev in by_site.items()}


def write_jsonl(events: Iterable[dict], path: str) -> int:
    os.makedirs(os.path.dirname(path), exist_ok=True)
    n = 0
    with open(path, "w", encoding="utf-8") as fh:
        for e in events:
            fh.write(json.dumps(e) + "\n")
            n += 1
    return n
