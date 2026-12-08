"""Shared constants for synthetic data. 100% fictional; no real patients, providers, or organizations."""

from __future__ import annotations

# The public claims sample covers 2020-01..2021-12. The demo shifts claim dates forward by this many
# years (in the pipeline, configurable) so claims history lines up with "today's" Epic events.
DEFAULT_DATE_SHIFT_YEARS = 5

SITES = {
    "MAIN_CAMPUS": "University Medical Center - Main Campus",
    "COMMUNITY_CLINICS": "Community Health Clinics Network",
}

# NUCC taxonomy code -> (specialty, department). Unlisted codes fall back to ("Other", "Other").
TAXONOMY = {
    "207Q00000X": ("Family Medicine", "Primary Care"),
    "207R00000X": ("Internal Medicine", "Primary Care"),
    "208D00000X": ("General Practice", "Primary Care"),
    "207RG0300X": ("Geriatric Medicine", "Primary Care"),
    "207RC0000X": ("Cardiovascular Disease", "Cardiology"),
    "207RE0101X": ("Endocrinology, Diabetes & Metabolism", "Endocrinology"),
    "207RP1001X": ("Pulmonary Disease", "Pulmonology"),
    "2084P0800X": ("Psychiatry", "Behavioral Health"),
    "261QM0801X": ("Mental Health Clinic", "Behavioral Health"),
    "1041C0700X": ("Clinical Social Worker", "Behavioral Health"),
    "103T00000X": ("Psychologist", "Behavioral Health"),
    "225100000X": ("Physical Therapist", "Physical Medicine & Rehab"),
    "111N00000X": ("Chiropractor", "Physical Medicine & Rehab"),
    "208100000X": ("Physical Medicine & Rehabilitation", "Physical Medicine & Rehab"),
    "2085R0202X": ("Diagnostic Radiology", "Radiology"),
    "291U00000X": ("Clinical Medical Laboratory", "Laboratory"),
    "207P00000X": ("Emergency Medicine", "Emergency"),
    "208M00000X": ("Hospitalist", "Hospital Medicine"),
    "282N00000X": ("General Acute Care Hospital", "Hospital Medicine"),
    "207W00000X": ("Ophthalmology", "Ophthalmology"),
    "207RN0300X": ("Nephrology", "Nephrology"),
    "208000000X": ("Pediatrics", "Pediatrics"),
    "213E00000X": ("Podiatrist", "Podiatry"),
    "213ES0103X": ("Podiatrist - Foot & Ankle Surgery", "Podiatry"),
}

DEPARTMENTS = sorted({d for _, d in TAXONOMY.values()} | {"Other"})

# 3-char ICD-10 category -> departments where such a patient is likely to have an appointment
DX_TO_DEPARTMENTS = {
    "E11": ["Endocrinology", "Primary Care"],
    "E66": ["Endocrinology", "Primary Care"],
    "I10": ["Cardiology", "Primary Care"],
    "I50": ["Cardiology"],
    "J44": ["Pulmonology", "Primary Care"],
    "J45": ["Pulmonology"],
    "F32": ["Behavioral Health", "Primary Care"],
    "F33": ["Behavioral Health"],
    "F41": ["Behavioral Health"],
    "M54": ["Physical Medicine & Rehab", "Primary Care"],
    "N18": ["Nephrology"],
}

VISIT_TYPES = ["OFFICE VISIT", "FOLLOW UP", "NEW PATIENT", "TELEHEALTH", "ANNUAL WELLNESS"]
LANGUAGES = ["English"] * 17 + ["Spanish"] * 2 + ["Vietnamese", "Somali", "Mandarin"]


def taxonomy_lookup(code: str | None) -> tuple[str, str]:
    return TAXONOMY.get(code or "", ("Other", "Other"))


def fake_phone(rng) -> str:
    """A US-format phone number in the 555-0100..555-0199 range, which is reserved for fiction.

    Draws three numbers from ``rng`` (like the original implementation) so that every other
    generated value stays identical for a given seed.
    """
    area = rng.randint(201, 989)
    rng.randint(200, 999)  # unused exchange draw, kept for reproducibility
    line = rng.randint(1000, 9999)
    return f"({area}) 555-01{line % 100:02d}"
