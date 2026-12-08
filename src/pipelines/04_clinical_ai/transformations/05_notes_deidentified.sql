-- =============================================================================
-- DE-IDENTIFICATION for research data sharing: ai_mask() redacts PHI entities
-- in free text. A regex expectation double-checks no MRNs leaked through.
-- STREAMING TABLE again -> each note is masked once.
-- =============================================================================
CREATE OR REFRESH STREAMING TABLE clinical_notes_deidentified (
  CONSTRAINT no_mrn_leak   EXPECT (NOT deidentified_text RLIKE 'MRN[0-9]{6,}'),
  CONSTRAINT no_email_leak EXPECT (NOT deidentified_text RLIKE '[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\\.[a-z]{2,}')
)
COMMENT 'Clinical notes with PHI masked by ai_mask(); patient key is a salted hash, not the MRN.'
AS SELECT
  sha2(concat('${deid_salt}', mrn), 256)  AS research_patient_key,
  note_id,
  date_trunc('MONTH', note_ts)            AS note_month,   -- date generalization (HIPAA-style)
  department,
  ai_mask(text, array('person', 'date', 'phone number', 'email', 'address', 'medical record number')) AS deidentified_text
FROM STREAM(clinical_notes_raw);
