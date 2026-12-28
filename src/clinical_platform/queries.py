from __future__ import annotations

import duckdb

from .pipeline import HBA1C_LOINC, MIN_COHORT_K, T2D_SNOMED


def research_cohort_count(con: duckdb.DuckDBPyConnection) -> int:
    row = con.execute(
        """
        WITH first_metformin AS (
            SELECT subject_id, MIN(start_date) AS first_met_date
            FROM fact_medications
            WHERE drug_generic LIKE '%metformin%'
            GROUP BY subject_id
        ),
        t2d_patients AS (
            SELECT DISTINCT subject_id
            FROM fact_conditions
            WHERE code = ?
        ),
        eligible_adults AS (
            SELECT m.subject_id, m.first_met_date
            FROM first_metformin m
            JOIN dim_patients p ON p.subject_id = m.subject_id
            JOIN t2d_patients t ON t.subject_id = m.subject_id
            WHERE p.birth_date IS NOT NULL
              AND (
                  YEAR(m.first_met_date) - YEAR(p.birth_date)
                  - CASE WHEN STRFTIME(m.first_met_date, '%m%d') < STRFTIME(p.birth_date, '%m%d') THEN 1 ELSE 0 END
              ) >= 18
        )
        SELECT COUNT(DISTINCT e.subject_id)
        FROM eligible_adults e
        JOIN fact_observations o
          ON o.subject_id = e.subject_id
         AND o.code = ?
         AND o.unit = '%'
         AND o.value_num > 5.7
         AND o.obs_date > e.first_met_date
        """,
        [T2D_SNOMED, HBA1C_LOINC],
    ).fetchone()
    return int(row[0]) if row else 0

def cohort_summary(con) -> dict[str, object]:
    row = con.execute(
        """
        WITH t2d_subjects AS (
            SELECT DISTINCT subject_id
            FROM fact_conditions
            WHERE code = '44054006'
        ),
        metformin_subjects AS (
            SELECT DISTINCT subject_id
            FROM fact_medications
            WHERE LOWER(drug_generic) LIKE '%metformin%'
        ),
        hba1c_obs AS (
            SELECT subject_id, value_num
            FROM fact_observations
            WHERE code = '4548-4' AND value_num IS NOT NULL
        ),
        cohort AS (
            SELECT h.subject_id, AVG(h.value_num) AS mean_hba1c
            FROM hba1c_obs h
            JOIN t2d_subjects t ON t.subject_id = h.subject_id
            JOIN metformin_subjects m ON m.subject_id = h.subject_id
            GROUP BY h.subject_id
        )
        SELECT
            COUNT(*) AS cohort_size,
            ROUND(AVG(mean_hba1c), 2) AS mean_hba1c,
            ROUND(MIN(mean_hba1c), 2) AS min_hba1c,
            ROUND(MAX(mean_hba1c), 2) AS max_hba1c
        FROM cohort
        """
    ).fetchone()
    return {
        "cohort_size": int(row[0] or 0),
        "mean_hba1c": row[1],
        "min_hba1c": row[2],
        "max_hba1c": row[3],
    }


def normalization_stats(con) -> dict[str, int]:
    rows = con.execute(
        "SELECT metric, count FROM normalization_stats ORDER BY metric"
    ).fetchall()
    return {str(metric): int(count) for metric, count in rows}
