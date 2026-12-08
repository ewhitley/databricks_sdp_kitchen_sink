"""Generate all synthetic demo data and governance functions.

Runs as a serverless job task (see resources/10_setup.job.yml) with an environment that installs
`kitchen_sink_lib[synthetic]` (our wheel + Faker). Idempotent: re-running with --reset rewrites files.

Produces (all fictional):
  <raw>.empi_crosswalk          hvid (claims id) <-> MRN (EHR id)
  <raw>.patient_registry        "source of truth" demographics (used ONLY to simulate the EHR feed)
  <raw>.notes_ground_truth      the facts each synthetic note was generated from (for AI evaluation)
  /Volumes/.../landing/epic_events/{backfill,main_campus,community_clinics}/*.jsonl
  /Volumes/.../landing/clinical_notes/*.jsonl
  /Volumes/.../landing/provider_roster/snapshot_date=YYYY-MM-01/provider_roster.csv  (+ one held back in provider_roster_pending/)
  /Volumes/.../landing/reference/payer_contracts/payer_contracts.csv
  <raw>.mask_phi(), <raw>.restricted_patient_filter()   Unity Catalog column-mask / row-filter functions
"""

from __future__ import annotations

import argparse
import csv
import datetime as dt
import os
import random
import shutil

from pyspark.sql import SparkSession

from kitchen_sink_lib.synthetic import epic, notes, patients, providers
from kitchen_sink_lib.synthetic.common import DEFAULT_DATE_SHIFT_YEARS, DX_TO_DEPARTMENTS

RELEVANT_DX3 = sorted(set(DX_TO_DEPARTMENTS) | {"E78"})


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser()
    p.add_argument("--catalog", required=True)
    p.add_argument("--raw-schema", required=True)
    p.add_argument("--volume", default="landing")
    p.add_argument("--claims-table", default="samples.healthverity.claims_sample_synthetic")
    p.add_argument("--phi-reader-group", required=True)
    p.add_argument("--date-shift-years", type=int, default=DEFAULT_DATE_SHIFT_YEARS)
    p.add_argument("--seed", type=int, default=42)
    p.add_argument("--reset", default="true")
    return p.parse_args()


def main() -> None:
    a = parse_args()
    spark = SparkSession.builder.getOrCreate()
    raw = f"`{a.catalog}`.`{a.raw_schema}`"
    landing = f"/Volumes/{a.catalog}/{a.raw_schema}/{a.volume}"
    now = dt.datetime.now(dt.timezone.utc).replace(tzinfo=None)

    if a.reset.lower() == "true":
        for sub in ["epic_events", "clinical_notes", "provider_roster", "provider_roster_pending", "reference"]:
            shutil.rmtree(os.path.join(landing, sub), ignore_errors=True)

    # ---- 1. Patients: one per claims patient, with an invented MRN + demographics ----------------
    claims_patients = [
        r.asDict()
        for r in spark.sql(
            f"""
            SELECT hvid,
                   max_by(patient_gender, cnt)        AS patient_gender,
                   max_by(patient_year_of_birth, cnt) AS patient_year_of_birth,
                   max_by(patient_zip3, cnt)          AS patient_zip3,
                   max_by(patient_state, cnt)         AS patient_state
            FROM (SELECT hvid, patient_gender, patient_year_of_birth, patient_zip3, patient_state, count(*) cnt
                  FROM {a.claims_table} WHERE hvid IS NOT NULL AND hvid <> ''
                  GROUP BY ALL)
            GROUP BY hvid"""
        ).collect()
    ]
    pts = [p.as_dict() for p in patients.build_patients(claims_patients, seed=a.seed)]
    pdf = spark.createDataFrame(pts)
    pdf.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{raw}.patient_registry")
    pdf.select("hvid", "mrn").write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{raw}.empi_crosswalk")
    spark.sql(f"COMMENT ON TABLE {raw}.patient_registry IS 'SYNTHETIC. Simulated EHR demographics used only to generate Epic events.'")
    spark.sql(f"COMMENT ON TABLE {raw}.empi_crosswalk IS 'SYNTHETIC. Enterprise master patient index: claims hvid <-> EHR MRN.'")
    print(f"patients: {len(pts)}")

    # ---- 2. Relevant diagnoses per MRN (drives appointment departments and note content) ---------
    in_list = ",".join(f"'{d}'" for d in RELEVANT_DX3)
    patient_dx = {
        r["mrn"]: list(r["dx3"])
        for r in spark.sql(
            f"""SELECT x.mrn, collect_set(substr(c.diagnosis_code, 1, 3)) AS dx3
                FROM {a.claims_table} c JOIN {raw}.empi_crosswalk x ON c.hvid = x.hvid
                WHERE substr(c.diagnosis_code, 1, 3) IN ({in_list})
                GROUP BY x.mrn"""
        ).collect()
    }

    # ---- 3. Epic events: history (backfill) + one "live" batch per site --------------------------
    n = epic.write_jsonl(epic.backfill_events(pts, patient_dx, now, seed=a.seed), f"{landing}/epic_events/backfill/backfill_0000.jsonl")
    print(f"backfill events: {n}")
    stamp = now.strftime("%Y%m%dT%H%M%S")
    for site, events in epic.incremental_batch(pts, patient_dx, now, n_appointments=250, seed=a.seed + 1).items():
        n = epic.write_jsonl(events, f"{landing}/epic_events/{site.lower()}/batch_{stamp}.jsonl")
        print(f"{site} live events: {n}")

    # ---- 4. Clinical notes + ground truth ---------------------------------------------------------
    by_mrn = {p["mrn"]: p for p in pts}
    note_list = notes.build_notes(pts, patient_dx, now, max_patients=400, seed=a.seed + 2)
    epic.write_jsonl((nt.record() for nt in note_list), f"{landing}/clinical_notes/notes_{stamp}.jsonl")
    truth = spark.createDataFrame(
        [nt.truth() for nt in note_list],
        "note_id string, mrn string, smoking_status string, hba1c_pct double, bmi double, bp_systolic int, "
        "bp_diastolic int, lvef_pct int, medications array<string>, is_pregnant boolean, research_interest boolean",
    )
    truth.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{raw}.notes_ground_truth")
    print(f"notes: {len(note_list)} for {len({nt.mrn for nt in note_list})} patients (of {len(by_mrn)})")

    # ---- 5. Provider roster monthly snapshots (claims dates shifted forward) ----------------------
    prov_rows = spark.sql(
        f"""SELECT prov_rendering_npi AS npi,
                   max_by(prov_rendering_std_taxonomy, cnt) AS taxonomy,
                   min(first_dos) AS first_dos
            FROM (SELECT prov_rendering_npi, prov_rendering_std_taxonomy, count(*) cnt, min(date_service) first_dos
                  FROM {a.claims_table}
                  WHERE prov_rendering_npi <> '' GROUP BY ALL)
            GROUP BY prov_rendering_npi"""
    ).collect()
    from faker import Faker

    fk = Faker("en_US")
    Faker.seed(a.seed)
    rng = random.Random(a.seed)
    first = dt.date(2020 + a.date_shift_years, 1, 1)
    months = providers.month_starts(first, 24)
    prov_input = []
    for r in prov_rows:
        d = dt.date.fromisoformat(r["first_dos"]) if r["first_dos"] else first
        shifted = dt.date(min(d.year + a.date_shift_years, months[-1].year), d.month, 1)
        # Most providers were on the roster before their first claim in the sample.
        start = months[0] if rng.random() < 0.85 else min(max(shifted, months[0]), months[-1])
        prov_input.append({"npi": r["npi"], "taxonomy": r["taxonomy"], "first_month": start,
                           "provider_name": f"{fk.first_name()} {fk.last_name()}, {rng.choice(['MD', 'DO', 'NP', 'PA', 'MD', 'PT', 'LCSW'])}"})
    snaps = providers.build_snapshots(prov_input, months, seed=a.seed)
    for m in months[:-1]:
        providers.write_snapshot_csv(snaps[m], f"{landing}/provider_roster", m)
    providers.write_snapshot_csv(snaps[months[-1]], f"{landing}/provider_roster_pending", months[-1])
    print(f"provider snapshots: {len(months) - 1} live + 1 pending; providers in latest: {len(snaps[months[-1]])}")

    # ---- 6. Payer contracts (expected allowed-to-charge ratios, two contract periods) -------------
    contracts = [
        # payer_type, claim_type, 2025 expected, 2026 expected
        ("COMMERCIAL", "P", 0.26, 0.27), ("COMMERCIAL", "I", 0.50, 0.52),
        ("MEDICAID", "P", 0.19, 0.19), ("MEDICAID", "I", 0.26, 0.25),
        ("MEDICARE", "P", 0.42, 0.43), ("MEDICARE", "I", 0.20, 0.21),
        ("MEDICARE SUPPLEMENT", "P", 0.18, 0.18), ("MEDICARE SUPPLEMENT", "I", 0.40, 0.41),
        ("UNSPECIFIED", "P", 0.10, 0.10), ("UNSPECIFIED", "I", 0.10, 0.10),
    ]
    os.makedirs(f"{landing}/reference/payer_contracts", exist_ok=True)
    y0 = 2020 + a.date_shift_years
    with open(f"{landing}/reference/payer_contracts/payer_contracts.csv", "w", newline="") as fh:
        w = csv.writer(fh)
        w.writerow(["contract_id", "payer_type", "claim_type", "effective_from", "effective_to", "expected_allowed_pct"])
        for i, (payer, ctype, r1, r2) in enumerate(contracts):
            w.writerow([f"C{i:03d}-{y0}", payer, ctype, f"{y0}-01-01", f"{y0}-12-31", r1])
            w.writerow([f"C{i:03d}-{y0 + 1}", payer, ctype, f"{y0 + 1}-01-01", f"{y0 + 1}-12-31", r2])

    # ---- 7. Unity Catalog governance functions used by pipeline column masks / row filters --------
    g = a.phi_reader_group.replace("'", "")
    spark.sql(f"""
        CREATE OR REPLACE FUNCTION {raw}.mask_phi(value STRING)
        RETURNS STRING
        COMMENT 'Column mask: PHI visible only to members of the {g} group.'
        RETURN CASE WHEN is_account_group_member('{g}') THEN value
                    WHEN value IS NULL THEN NULL
                    ELSE '[REDACTED]' END""")
    spark.sql(f"""
        CREATE OR REPLACE FUNCTION {raw}.restricted_patient_filter(is_restricted BOOLEAN)
        RETURNS BOOLEAN
        COMMENT 'Row filter: hide restricted (VIP / employee) patients unless the reader is in {g}.'
        RETURN NOT coalesce(is_restricted, false) OR is_account_group_member('{g}')""")
    print("done")


if __name__ == "__main__":
    main()
