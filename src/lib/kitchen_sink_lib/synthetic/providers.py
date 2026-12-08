"""Monthly provider-roster snapshots (the kind of full extract HR / credentialing sends every month).

Each snapshot is a COMPLETE list of active providers. Between snapshots some providers transfer
departments, change affiliation, or leave (disappear from the file). Turning a series of full snapshots
into an SCD Type 2 history is exactly what `AUTO CDC ... FROM SNAPSHOT` does declaratively.
"""

from __future__ import annotations

import csv
import datetime as dt
import os
import random
from typing import Iterable

from .common import DEPARTMENTS, taxonomy_lookup

# snapshot_date is NOT a column: it comes from the folder name (snapshot_date=YYYY-MM-DD), like a real extract drop.
COLUMNS = ["npi", "provider_name", "specialty", "department", "affiliation", "employment_type"]


def month_starts(first: dt.date, n: int) -> list[dt.date]:
    out, y, m = [], first.year, first.month
    for _ in range(n):
        out.append(dt.date(y, m, 1))
        m += 1
        if m == 13:
            y, m = y + 1, 1
    return out


def build_snapshots(providers: Iterable[dict], months: list[dt.date], seed: int = 3) -> dict[dt.date, list[dict]]:
    """providers: dicts with npi, taxonomy, first_month (date), provider_name."""
    rng = random.Random(seed)
    state: dict[str, dict] = {}
    left: set[str] = set()
    snapshots: dict[dt.date, list[dict]] = {}
    plist = list(providers)
    for month in months:
        for p in plist:
            npi = p["npi"]
            if npi in left or p["first_month"] > month:
                continue
            if npi not in state:
                specialty, dept = taxonomy_lookup(p.get("taxonomy"))
                state[npi] = {
                    "npi": npi,
                    "provider_name": p["provider_name"],
                    "specialty": specialty,
                    "department": dept,
                    "affiliation": rng.choices(["Academic Faculty", "Community Affiliate"], weights=[55, 45])[0],
                    "employment_type": rng.choices(["Employed", "Contracted"], weights=[75, 25])[0],
                }
                continue
            r = rng.random()
            cur = state[npi]
            if r < 0.006:
                left.add(npi)  # left the organization -> absent from future snapshots (a delete)
                del state[npi]
            elif r < 0.020:
                cur["department"] = rng.choice([d for d in DEPARTMENTS if d != cur["department"]])
            elif r < 0.030:
                cur["affiliation"] = "Community Affiliate" if cur["affiliation"] == "Academic Faculty" else "Academic Faculty"
            elif r < 0.034:
                cur["employment_type"] = "Contracted" if cur["employment_type"] == "Employed" else "Employed"
        snapshots[month] = [dict(v) for v in state.values()]
    return snapshots


def write_snapshot_csv(rows: list[dict], root: str, month: dt.date) -> str:
    folder = os.path.join(root, f"snapshot_date={month.isoformat()}")
    os.makedirs(folder, exist_ok=True)
    path = os.path.join(folder, "provider_roster.csv")
    with open(path, "w", newline="", encoding="utf-8") as fh:
        w = csv.DictWriter(fh, fieldnames=COLUMNS)
        w.writeheader()
        w.writerows(rows)
    return path
