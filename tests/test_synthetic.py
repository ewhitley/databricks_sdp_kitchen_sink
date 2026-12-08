import datetime as dt
import json

import pytest

faker = pytest.importorskip("faker")

from kitchen_sink_lib.synthetic import epic, notes, patients, providers  # noqa: E402

NOW = dt.datetime(2026, 12, 1, 12, 0, 0)


@pytest.fixture(scope="module")
def pts():
    rows = [{"hvid": str(i), "patient_gender": "F" if i % 2 else "M", "patient_year_of_birth": str(1950 + i % 50),
             "patient_zip3": "761", "patient_state": "TX"} for i in range(300)]
    return [p.as_dict() for p in patients.build_patients(rows, seed=1)]


def test_patients_unique_mrn(pts):
    assert len({p["mrn"] for p in pts}) == len(pts)


def test_patients_deterministic():
    rows = [{"hvid": "1", "patient_gender": "F", "patient_year_of_birth": "1980", "patient_zip3": "100", "patient_state": "NY"}]
    a = patients.build_patients(rows, seed=5)[0].as_dict()
    b = patients.build_patients(rows, seed=5)[0].as_dict()
    assert a == b


def test_backfill_events_shape(pts):
    dx = {p["mrn"]: ["E11"] for p in pts[:100]}
    ev = epic.backfill_events(pts, dx, NOW, seed=2)
    types = {e["event_type"] for e in ev}
    assert {"ADT^A04", "ADT^A08", "RESEARCH^PREF"} <= types
    json.dumps(ev)  # serializable
    a04 = [e for e in ev if e["event_type"] == "ADT^A04"]
    assert all("visit" in e for e in a04)


def test_incremental_batch_future_appointments(pts):
    out = epic.incremental_batch(pts, {}, NOW, n_appointments=50, seed=3)
    appts = [e for evs in out.values() for e in evs if e["event_type"] == "ADT^A04"]
    assert len(appts) >= 45
    assert all(e["visit"]["appointment_ts"] > NOW.isoformat() for e in appts)


def test_notes_have_ground_truth(pts):
    dx = {p["mrn"]: ["E11", "I10"] for p in pts}
    ns = notes.build_notes(pts, dx, NOW, max_patients=50, seed=4)
    assert ns
    for n in ns[:20]:
        t = n.truth()
        if t["hba1c_pct"] is not None:
            assert str(t["hba1c_pct"]) in n.text
        assert n.mrn in n.text  # PHI present on purpose (de-identification demo)


def test_provider_snapshots_scd_behaviour():
    months = providers.month_starts(dt.date(2025, 1, 1), 12)
    plist = [{"npi": str(i), "taxonomy": "207R00000X", "first_month": months[0], "provider_name": f"P{i}"} for i in range(2000)]
    snaps = providers.build_snapshots(plist, months, seed=9)
    first, last = snaps[months[0]], snaps[months[-1]]
    assert len(last) < len(first)  # some providers left
    by_npi_first = {r["npi"]: r for r in first}
    changed = [r for r in last if r["department"] != by_npi_first[r["npi"]]["department"]]
    assert changed  # some transferred departments


def test_fake_phone_uses_reserved_fictional_range():
    import random
    import re

    from kitchen_sink_lib.synthetic.common import fake_phone

    rng = random.Random(1)
    for _ in range(500):
        assert re.fullmatch(r"\(\d{3}\) 555-01\d{2}", fake_phone(rng))
