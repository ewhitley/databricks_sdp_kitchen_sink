"""Simulate 'right now' activity from the EHR: drop a new batch of Epic events into the landing volume.

Run it during the demo (resources/11_simulator.job.yml). The file-arrival-triggered job
(resources/31_research_on_arrival.job.yml) notices the new files and refreshes the research pipeline,
so the outreach queue updates without anyone clicking "run".

Options:
  --appointments N              upcoming appointments to register (default 120)
  --release-provider-snapshot   move the held-back month of the provider roster into the live folder
                                (watch AUTO CDC FROM SNAPSHOT close out / open SCD2 rows)
  --new-notes N                 also write N new clinical notes (the AI pipeline extracts only the new ones)
"""

from __future__ import annotations

import argparse
import datetime as dt
import os
import random
import shutil

from pyspark.sql import SparkSession

from kitchen_sink_lib.synthetic import epic, notes
from kitchen_sink_lib.synthetic.common import DX_TO_DEPARTMENTS


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--catalog", required=True)
    p.add_argument("--raw-schema", required=True)
    p.add_argument("--volume", default="landing")
    p.add_argument("--claims-table", default="samples.healthverity.claims_sample_synthetic")
    p.add_argument("--appointments", type=int, default=120)
    p.add_argument("--release-provider-snapshot", default="false")
    p.add_argument("--new-notes", type=int, default=0)
    a = p.parse_args()

    spark = SparkSession.builder.getOrCreate()
    raw = f"`{a.catalog}`.`{a.raw_schema}`"
    landing = f"/Volumes/{a.catalog}/{a.raw_schema}/{a.volume}"
    now = dt.datetime.now(dt.timezone.utc).replace(tzinfo=None)
    stamp = now.strftime("%Y%m%dT%H%M%S")

    pts = [r.asDict() for r in spark.table(f"{raw}.patient_registry").collect()]
    in_list = ",".join(f"'{d}'" for d in sorted(set(DX_TO_DEPARTMENTS) | {"E78"}))
    patient_dx = {
        r["mrn"]: list(r["dx3"])
        for r in spark.sql(
            f"""SELECT x.mrn, collect_set(substr(c.diagnosis_code, 1, 3)) AS dx3
                FROM {a.claims_table} c JOIN {raw}.empi_crosswalk x ON c.hvid = x.hvid
                WHERE substr(c.diagnosis_code, 1, 3) IN ({in_list}) GROUP BY x.mrn"""
        ).collect()
    }

    for site, events in epic.incremental_batch(pts, patient_dx, now, n_appointments=a.appointments).items():
        n = epic.write_jsonl(events, f"{landing}/epic_events/{site.lower()}/batch_{stamp}.jsonl")
        print(f"{site}: wrote {n} events")

    if a.release_provider_snapshot.lower() == "true":
        pending = f"{landing}/provider_roster_pending"
        folders = sorted(os.listdir(pending)) if os.path.isdir(pending) else []
        if folders:
            shutil.move(os.path.join(pending, folders[0]), os.path.join(f"{landing}/provider_roster", folders[0]))
            print(f"released provider snapshot {folders[0]}")
        else:
            print("no pending provider snapshots left")

    if a.new_notes > 0:
        rng = random.Random()
        candidates = [x for x in pts if any(d in notes.DEPT_FOR_DX for d in patient_dx.get(x["mrn"], []))]
        new = [notes.build_note(rng, x, patient_dx[x["mrn"]], now - dt.timedelta(hours=rng.randint(0, 48)))
               for x in rng.sample(candidates, k=min(a.new_notes, len(candidates)))]
        epic.write_jsonl((nt.record() for nt in new), f"{landing}/clinical_notes/notes_{stamp}.jsonl")
        spark.createDataFrame([nt.truth() for nt in new], spark.table(f"{raw}.notes_ground_truth").schema) \
            .write.mode("append").saveAsTable(f"{raw}.notes_ground_truth")
        print(f"wrote {len(new)} new notes")


if __name__ == "__main__":
    main()
