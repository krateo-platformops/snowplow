## 2026-12-24 — the lists of a rights record are bounded in bytes

An entry has at most 512 bytes and a list at most 32,768. What is left out is counted. A write that
is not known to be accepted is read up to 196,608 bytes; beyond the limits its rights are marked as not known. See
"What a record may cost" in `docs/architecture/audit-coverage.md`, and "How to read these records" there
for what a record does not say.
