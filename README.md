# Mini Clinical Data Platform

Privacy-aware clinical data ingestion, validation, and cohort-query platform built with **Python**, **DuckDB**, **Pandas**, **FastAPI**, and **Pytest**.

## Architecture

- **Ingestion & Normalization (src/clinical_platform/pipeline.py)**: Reads Coherent Clinical Data CSVs in chunks, applies HMAC-SHA256 pseudonymization, optionally shifts patient dates (--shift-dates), quarantines anomalies into audit_rejections, deduplicates records, and records normalization_stats.
- **Cohort & Stats Queries (src/clinical_platform/queries.py)**: Uses a shared cohort CTE across research_cohort_count() and cohort_summary() so counts and summary metrics stay aligned.
- **REST API (src/clinical_platform/api.py)**: Read-only FastAPI service enforcing a k-anonymity threshold (min_k, default 10).
- **CLI (src/clinical_platform/cli.py)**: Entry point (clinical-platform run) for baseline and date-shifted builds.
- **Tests (tests/test_platform.py)**: Unit, quarantine/deduping, parity, and API tests.

## Cohort Definition (T2D + Metformin + HbA1c)

1. **T2D condition**: fact_conditions.code = '44054006'.
2. **Metformin index date**: earliest start_date per subject_id in fact_medications matching metformin.
3. **Adult at index**: age >= 18 at index date using dim_patients.birth_date.
4. **Post-index HbA1c**: fact_observations with code = '4548-4', normalized % unit, value_num > 5.7, after index date.
5. **k-anonymity guard**: GET /cohort/t2d-metformin-hba1c returns 403 when cohort_size < min_k.

## Verified Baseline & Shifted Parity

- Patients: 3,539 loaded (0 rejected)
- Conditions: 35,874 loaded (0 orphan, 0 deduped)
- Medications: 362,661 loaded (0 orphan, 8,549 deduped)
- Observations: 1,471,367 loaded (0 orphan, 0 unit/range rejected, 9,042 deduped)
- Cohort (min_k=10): 66 (mean_hba1c: 6.17, min_hba1c: 5.8, max_hba1c: 9.55)

## Handover Summary & Known Caveats

Vectorized CSV-to-DuckDB ingestion (~1.88M rows across patients, conditions, medications, and observations) with HMAC-SHA256 pseudonymization, bounded date shifting ([-180, +180] days), audit_rejections quarantine, shared cohort CTE parity (66 subjects across baseline and shifted DBs), FastAPI min_k gating (403 on suppression), and GitHub Actions CI.

1. Single-query k >= 10 gating does not prevent multi-query differencing or intersection attacks on its own (mitigations: query budgets/audit logging, differential privacy noise, complement suppression).
2. CI skips test_real_dbs_cohort_parity because local clinical.duckdb and clinical_shifted.duckdb binaries are not tracked in Git.
