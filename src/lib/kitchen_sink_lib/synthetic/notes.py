"""Synthetic clinical progress notes WITH ground truth.

Every note is generated from a set of discrete facts, then rendered with varied phrasing, synonyms,
negations, unit conversions, and distractors (e.g. "goal A1c < 7%"). Because we keep the facts, the
pipeline can measure how accurately an LLM extracts them - an evaluation loop most teams skip.
"""

from __future__ import annotations

import datetime as dt
import random
import uuid
from dataclasses import asdict, dataclass, field
from typing import Any

MED_POOLS = {
    "E11": ["metformin", "empagliflozin", "semaglutide", "insulin glargine", "sitagliptin"],
    "E66": ["semaglutide", "phentermine"],
    "I10": ["lisinopril", "amlodipine", "hydrochlorothiazide", "losartan"],
    "J44": ["tiotropium", "albuterol", "budesonide-formoterol"],
    "F32": ["sertraline", "escitalopram", "bupropion"],
    "F33": ["sertraline", "escitalopram", "bupropion", "venlafaxine"],
    "M54": ["ibuprofen", "cyclobenzaprine", "gabapentin"],
    "E78": ["atorvastatin", "rosuvastatin"],
}

DEPT_FOR_DX = {
    "E11": "Endocrinology",
    "E66": "Endocrinology",
    "I10": "Cardiology",
    "J44": "Pulmonology",
    "F32": "Behavioral Health",
    "F33": "Behavioral Health",
    "M54": "Physical Medicine & Rehab",
}

CONDITION_PHRASES = {
    "E11": ["type 2 diabetes mellitus", "T2DM", "non-insulin-dependent diabetes"],
    "E66": ["obesity", "class II obesity"],
    "I10": ["essential hypertension", "HTN", "high blood pressure"],
    "J44": ["COPD", "chronic obstructive pulmonary disease"],
    "F32": ["major depressive disorder", "MDD, single episode"],
    "F33": ["recurrent major depression", "MDD, recurrent"],
    "M54": ["chronic low back pain", "lumbago"],
    "E78": ["hyperlipidemia", "elevated cholesterol"],
}


@dataclass
class NoteFacts:
    smoking_status: str  # current | former | never | unknown
    hba1c_pct: float | None = None
    bmi: float | None = None
    bp_systolic: int | None = None
    bp_diastolic: int | None = None
    lvef_pct: int | None = None
    medications: list[str] = field(default_factory=list)
    is_pregnant: bool = False
    research_interest: bool = False


@dataclass
class Note:
    note_id: str
    mrn: str
    note_ts: str
    department: str
    note_type: str
    author: str
    text: str
    facts: NoteFacts

    def record(self) -> dict[str, Any]:
        d = asdict(self)
        d.pop("facts")
        return d

    def truth(self) -> dict[str, Any]:
        return {"note_id": self.note_id, "mrn": self.mrn, **asdict(self.facts)}


def _smoking(rng: random.Random) -> tuple[str, str | None]:
    status = rng.choices(["current", "former", "never", "unknown"], weights=[18, 27, 45, 10])[0]
    phrases = {
        "current": ["Current smoker, about {n} pack(s) per day.", "Active tobacco use (cigarettes).", "Smokes roughly half a pack daily; not ready to quit."],
        "former": ["Former smoker, quit in {y}.", "Ex-smoker - quit about {k} years ago.", "Remote history of tobacco use, none since {y}."],
        "never": ["Never smoker.", "Denies tobacco, vaping, or other nicotine use.", "Lifetime non-smoker."],
        "unknown": [None],
    }
    p = rng.choice(phrases[status])
    if p:
        p = p.format(n=rng.choice([1, 2]), y=rng.randint(2000, 2023), k=rng.randint(2, 25))
    return status, p


def build_note(rng: random.Random, patient: dict[str, Any], dx3: list[str], when: dt.datetime) -> Note:
    primary = next((d for d in dx3 if d in DEPT_FOR_DX), rng.choice(list(DEPT_FOR_DX)))
    dept = DEPT_FOR_DX[primary]
    facts = NoteFacts(smoking_status="unknown")
    lines: list[str] = []
    age = when.year - int(patient["birth_date"][:4])
    pronoun = "She" if patient["sex"] == "F" else "He"
    name = f"{patient['first_name']} {patient['last_name']}"
    conds = [rng.choice(CONDITION_PHRASES[d]) for d in dx3 if d in CONDITION_PHRASES][:3] or [rng.choice(CONDITION_PHRASES[primary])]

    lines.append(f"PROGRESS NOTE - {dept}")
    lines.append(f"Date of service: {when:%m/%d/%Y}   Patient: {name}   MRN: {patient['mrn']}   DOB: {patient['birth_date']}")
    lines.append("")
    lines.append(f"HPI: {age} y/o {'female' if patient['sex'] == 'F' else 'male'} with history of {', '.join(conds)} presenting for follow-up.")

    facts.smoking_status, sp = _smoking(rng)
    social = [sp] if sp else []
    if rng.random() < 0.5:
        social.append(rng.choice(["Drinks alcohol socially.", "No alcohol use.", "Works as a teacher.", "Lives with spouse."]))
    if rng.random() < 0.12:  # HARD: someone else's smoking history
        social.append(rng.choice(["Father was a heavy smoker (died of lung cancer).", "Spouse smokes outdoors."]))
    if social:
        lines.append("Social history: " + " ".join(social))

    vitals = []
    if rng.random() < 0.85:
        facts.bp_systolic, facts.bp_diastolic = rng.randint(104, 172), rng.randint(62, 104)
        vitals.append(rng.choice(["BP {s}/{d}", "Blood pressure today {s} over {d}", "BP: {s}/{d} mmHg (seated)"]).format(s=facts.bp_systolic, d=facts.bp_diastolic))
    if rng.random() < 0.8:
        bmi = round(rng.uniform(19.0, 46.0), 1)
        r_bmi = rng.random()
        if r_bmi < 0.2:  # make the model do arithmetic: weight + height
            h_cm = rng.randint(152, 193)
            w_kg = round(bmi * (h_cm / 100) ** 2, 1)
            facts.bmi = round(w_kg / (h_cm / 100) ** 2, 1)
            vitals.append(f"Weight {w_kg} kg, height {h_cm} cm")
        elif r_bmi < 0.3:  # HARD: US units, BMI = 703 * lb / in^2
            h_in = rng.randint(60, 76)
            w_lb = round(bmi * h_in**2 / 703)
            facts.bmi = round(703 * w_lb / h_in**2, 1)
            vitals.append(f"Wt {w_lb} lb, Ht {h_in // 12}'{h_in % 12}\"")
        else:
            facts.bmi = bmi
            vitals.append(rng.choice(["BMI {b} kg/m2", "BMI: {b}", "Body mass index {b}"]).format(b=bmi))
    if vitals:
        lines.append("Vitals: " + "; ".join(vitals) + ".")

    if primary in ("E11", "E66") or "E11" in dx3:
        if rng.random() < 0.9:
            facts.hba1c_pct = round(rng.uniform(5.6, 11.8), 1)
            lines.append(rng.choice([
                "Labs: HbA1c {a}% (goal < 7%).",
                "Most recent hemoglobin A1c was {a} percent, up from last visit.",
                "A1C {a}. Discussed target of 7.0 or below.",
                # HARD: an older value appears first; the current one is the answer
                "A1c trend: {p}% in the spring -> {a}% today.",
                "Prior HbA1c {p} (outside lab); repeat in clinic {a}.",
            ]).format(a=facts.hba1c_pct, p=round(min(13.5, max(5.0, facts.hba1c_pct + rng.choice([-1.8, -0.9, 1.1, 2.3]))), 1)))
    if primary == "I10" and rng.random() < 0.35:
        facts.lvef_pct = rng.choice([25, 30, 35, 40, 45, 50, 55, 60, 65])
        lines.append(rng.choice(["Echo shows LVEF {e}%.", "Ejection fraction estimated at {e}% on recent echocardiogram."]).format(e=facts.lvef_pct))

    meds = sorted({m for d in dx3 for m in rng.sample(MED_POOLS.get(d, []), k=min(len(MED_POOLS.get(d, [])), rng.randint(0, 2)))})
    facts.medications = meds
    if meds:
        lines.append("Current medications: " + ", ".join(meds) + ".")
    else:
        lines.append("No current prescription medications.")
    if rng.random() < 0.2:  # HARD: medications mentioned that are NOT current
        stopped = [m for m in ("metformin", "lisinopril", "sertraline", "atorvastatin") if m not in meds]
        lines.append(rng.choice([
            f"Previously tried {stopped[0]} - stopped due to side effects." if stopped else "Allergic to penicillin (rash).",
            "Allergic to penicillin (rash).",
            f"Discussed starting {rng.choice(['semaglutide', 'empagliflozin', 'statin therapy'])}; patient will think about it.",
        ]))

    if patient["sex"] == "F" and 18 <= age <= 45:
        if rng.random() < 0.07:
            facts.is_pregnant = True
            lines.append(f"{pronoun} is currently pregnant, approximately {rng.randint(8, 32)} weeks gestation.")
        elif rng.random() < 0.3:
            lines.append("LMP 2 weeks ago; pregnancy test negative today.")

    r = rng.random()
    if r < 0.15:
        facts.research_interest = True
        lines.append(rng.choice([
            f"{pronoun} asked whether there are any research studies {pronoun.lower()} could join.",
            "Patient is interested in clinical trials for this condition and would like to be contacted.",
            "Expressed interest in participating in research.",
        ]))
    elif r < 0.22:
        lines.append("Patient declines participation in research studies at this time.")

    lines.append(f"Assessment/Plan: {conds[0].capitalize()} - continue current regimen, follow up in {rng.choice([1, 3, 6])} months.")
    return Note(
        note_id=str(uuid.uuid4()),
        mrn=patient["mrn"],
        note_ts=when.replace(microsecond=0).isoformat() + "Z",
        department=dept,
        note_type="Progress Note",
        author=f"Dr. {rng.choice(['A.', 'J.', 'M.', 'R.', 'S.'])} {rng.choice(['Patel', 'Kim', 'Okafor', 'Rossi', 'Haddad', 'Larsen'])}",
        text="\n".join(lines),
        facts=facts,
    )


def build_notes(
    patients: list[dict], patient_dx: dict[str, list[str]], now: dt.datetime, max_patients: int = 400, seed: int = 11
) -> list[Note]:
    rng = random.Random(seed)
    eligible = [p for p in patients if any(d in DEPT_FOR_DX for d in patient_dx.get(p["mrn"], []))]
    rng.shuffle(eligible)
    notes = []
    for p in eligible[:max_patients]:
        for _ in range(rng.choices([1, 2], weights=[75, 25])[0]):
            when = now - dt.timedelta(days=rng.randint(1, 360), hours=rng.randint(0, 10))
            notes.append(build_note(rng, p, patient_dx[p["mrn"]], when))
    return notes
