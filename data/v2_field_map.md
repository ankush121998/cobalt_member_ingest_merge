# Orchard member export: v1 → v2

| v1 | v2 | Notes |
|---|---|---|
| member_key | member_id | Same SYN-M- values |
| first_name / last_name | given_name / family_name | May be null in partial updates; null means unchanged |
| risk_level | risk_tier | Now uppercase enum: LOW, MEDIUM, HIGH |
| phone | phone_e164 | E.164 format; empty string means unknown |
| open_gaps | gaps | Array of measure codes |
| last_contact_at, last_contact_outcome | last_contact.at, last_contact.outcome | Nested object; may be null |
| enrollment_status | status | Same values |
| (consent as in v1; see what you learned at kickoff) | consent.outreach, consent.updated_at | granted / revoked |
| — | source_updated_at | New: when Orchard last changed the record |
| — | schema_version | Envelope field |

Fields not listed (sex, birth_year, preferred_language, care_manager) keep their names. They may be omitted in v2 partial updates.

v1 delivery stops after 2026-12-28.
