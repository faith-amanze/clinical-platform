# Executive Summary — Mini Clinical Data Platform

Vectorized ingestion, deterministic privacy transformations, and read-only analytical querying over ~1.88 million clinical records (3,539 patients, 35,874 conditions, 362,661 medications, and 1,471,367 observations) using Python, DuckDB, Pandas, FastAPI, and Pytest.

## Highlights

- **Vectorized pipeline:** Pandas chunking with DuckDB DataFrame registration cuts ingestion from 30+ minutes to roughly 1–4 minutes.
- **Pseudonymization & date shifting:** Strips direct identifiers, maps IDs with HMAC-SHA256 (`subj_<hash>`, keyed by `CLINICAL_PSEUDONYM_SALT`), and applies per-subject date offsets in `[-180, +180]` days while preserving longitudinal intervals.
- **Audit quarantine & normalization:** Routes invalid dates, out-of-range labs, orphan IDs, and duplicates (8,549 medications and 9,042 observations quarantined) into `audit_rejections`, normalizes HbA1c to `%` (including IFCC-to-NGSP conversion), and cleans medication names.
- **Cohort invariance:** Shared SQL CTE for adult T2D + Metformin + post-index HbA1c yields **66** subjects on both `clinical.duckdb` and `clinical_shifted.duckdb` (`mean: 6.17%`, `min: 5.8%`, `max: 9.55%`).
- **API gating & CI:** Read-only FastAPI endpoints enforce `min_k` (returning `403` when suppressed), and GitHub Actions runs Pytest on Python 3.12 while skipping `test_real_dbs_cohort_parity`.

## Known Caveats

1. Single-query $k \ge 10$ gating does not stop multi-query differencing or intersection attacks on its own (mitigations: query budgets/audit logging, differential privacy noise, complement suppression).
2. CI omits `test_real_dbs_cohort_parity` because local `clinical.duckdb` and `clinical_shifted.duckdb` binaries are not tracked in Git.
