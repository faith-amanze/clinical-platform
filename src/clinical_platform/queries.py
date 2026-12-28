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