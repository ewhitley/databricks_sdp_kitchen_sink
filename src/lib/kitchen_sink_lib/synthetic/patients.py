"""Synthetic patient registry (an EMPI-style crosswalk) built on top of the public claims sample.

The claims sample identifies patients only by `hvid` plus gender / year of birth / zip3 / state.
We invent an MRN and demographics (Faker) for each so we can simulate Epic registration events
that join back to claims history - just like a real EMPI crosswalk.
"""

from __future__ import annotations

import datetime as dt
import random
from dataclasses import asdict, dataclass
from typing import Iterable

from .common import LANGUAGES, SITES, fake_phone


@dataclass
class Patient:
    hvid: str
    mrn: str
    first_name: str
    last_name: str
    sex: str
    birth_date: str
    phone: str
    email: str
    address_line: str
    city: str
    state: str
    zip: str
    preferred_language: str
    home_site: str
    is_restricted: bool  # "break-the-glass" patients (VIPs, employees) - see row filters
    is_deceased: bool

    def as_dict(self) -> dict:
        return asdict(self)


def _faker(seed: int):
    try:
        from faker import Faker
    except ImportError as e:  # pragma: no cover - message for people running without the extra
        raise ImportError("Install kitchen_sink_lib[synthetic] (Faker) to generate synthetic patients") from e
    fk = Faker("en_US")
    Faker.seed(seed)
    return fk


def build_patients(claims_patients: Iterable[dict], seed: int = 42) -> list[Patient]:
    """claims_patients: dicts with hvid, patient_gender, patient_year_of_birth, patient_zip3, patient_state."""
    fk = _faker(seed)
    rng = random.Random(seed)
    out: list[Patient] = []
    used_mrns: set[str] = set()
    for row in sorted(claims_patients, key=lambda r: int(r["hvid"])):
        sex = row.get("patient_gender") or rng.choice(["F", "M"])
        yob = int(row.get("patient_year_of_birth") or rng.randint(1940, 2005))
        # The sample caps very old ages; keep birth dates realistic.
        yob = max(yob, 1930)
        birth = dt.date(yob, rng.randint(1, 12), rng.randint(1, 28))
        first = fk.first_name_female() if sex == "F" else fk.first_name_male()
        last = fk.last_name()
        while True:
            mrn = f"MRN{rng.randint(10_000_000, 99_999_999)}"
            if mrn not in used_mrns:
                used_mrns.add(mrn)
                break
        zip3 = (row.get("patient_zip3") or "000").zfill(3)
        out.append(
            Patient(
                hvid=str(row["hvid"]),
                mrn=mrn,
                first_name=first,
                last_name=last,
                sex=sex,
                birth_date=birth.isoformat(),
                phone=fake_phone(rng),
                email=f"{first}.{last}{rng.randint(1, 99)}@example.org".lower(),
                address_line=fk.street_address(),
                city=fk.city(),
                state=row.get("patient_state") or fk.state_abbr(),
                zip=f"{zip3}{rng.randint(0, 99):02d}",
                preferred_language=rng.choice(LANGUAGES),
                home_site=rng.choices(list(SITES), weights=[0.6, 0.4])[0],
                is_restricted=rng.random() < 0.02,
                is_deceased=rng.random() < 0.01,
            )
        )
    return out
