from __future__ import annotations

from pathlib import Path

import duckdb
import pytest
from fastapi.testclient import TestClient

from clinical_platform.api import app
from clinical_platform.pipeline import (
    PipelineConfig,
    patient_shift_days,
    pseudonymize_id,
    run_pipeline,
)
from clinical_platform.queries import normalization_stats, research_cohort_count


def test_pseudonymization_is_deterministic_and_salted() -> None:
    p1 = pseudonymize_id("patient-123", "salt-value-123456")
    p2 = pseudonymize_id("patient-123", "salt-value-123456")
    p3 = pseudonymize_id("patient-123", "other-salt-123456")
    assert p1 == p2
    assert p1 != p3
    assert p1.startswith("subj_")


def test_shift_days_bounded() -> None:
    subj = pseudonymize_id("patient-123", "salt-value-123456")
    shift = patient_shift_days(subj, 180)
    assert -180 <= shift <= 180


def test_synthetic_pipeline_and_quarantine(tmp_path: Path) -> None:
    data_dir = tmp_path / "data"
    data_dir.mkdir()

    (data_dir / "patients.csv").write_text(
        "Id,BIRTHDATE,DEATHDATE,GENDER,RACE,ETHNICITY\n"
        "p1,1970-01-01,,F,white,nonhispanic\n"
        "p_bad,2099-01-01,,M,white,nonhispanic\n",
        encoding="utf-8",
    )
    (data_dir / "conditions.csv").write_text(
        "START,STOP,PATIENT,CODE,DESCRIPTION\n"
        "2020-01-01,,p1,44054006,Diabetes\n"
        "2020-01-01,,orphan,44054006,Diabetes\n",
        encoding="utf-8",
    )
    (data_dir / "medications.csv").write_text(
        "START,STOP,PATIENT,CODE,DESCRIPTION\n"
        "2020-02-01,,p1,860975,Metformin 500 MG Oral Tablet\n",
        encoding="utf-8",
    )
    (data_dir / "observations.csv").write_text(
        "DATE,PATIENT,CODE,VALUE,UNITS\n"
        "2020-03-01,p1,4548-4,7.2,%\n"
        "2020-03-01,p1,4548-4,7.2,%\n",
        encoding="utf-8",
    )

    db_path = tmp_path / "test.duckdb"
    stats = run_pipeline(
        PipelineConfig(
            data_dir=data_dir,
            db_path=db_path,
            pseudonym_salt="test-salt-1234567890",
            shift_dates=True,
        )
    )
    assert stats["patients_loaded"] == 1
    assert stats["patients_rejected"] == 1
    assert stats["conditions_rejected_orphan"] == 1
    assert stats["observations_deduped"] == 1

    con = duckdb.connect(str(db_path), read_only=True)
    try:
        assert research_cohort_count(con) == 1
        assert normalization_stats(con)["observations_loaded"] == 1
    finally:
        con.close()


def test_real_dbs_cohort_parity(monkeypatch: pytest.MonkeyPatch) -> None:
    base_db = Path("clinical.duckdb")
    shifted_db = Path("clinical_shifted.duckdb")
    if not (base_db.exists() and shifted_db.exists()):
        pytest.skip("Real DuckDB files not built yet.")

    c_base = duckdb.connect(str(base_db), read_only=True)
    c_shift = duckdb.connect(str(shifted_db), read_only=True)
    try:
        assert research_cohort_count(c_base) == 66
        assert research_cohort_count(c_shift) == 66
    finally:
        c_base.close()
        c_shift.close()

    monkeypatch.setenv("CLINICAL_DB_PATH", str(base_db))
    client = TestClient(app)
    resp = client.get("/cohort/t2d-metformin-hba1c")
    assert resp.status_code == 200
    assert resp.json()["cohort_size"] == 66

def test_cohort_endpoint_enforces_min_k_403(monkeypatch, tmp_path: Path) -> None:
    db_path = tmp_path / "small.duckdb"
    con = duckdb.connect(str(db_path))
    con.execute(
        """
        CREATE TABLE normalization_stats (metric VARCHAR, count BIGINT);
        CREATE TABLE dim_patients (subject_id VARCHAR, birth_date DATE);
        CREATE TABLE fact_conditions (subject_id VARCHAR, code VARCHAR);
        CREATE TABLE fact_medications (subject_id VARCHAR, drug_generic VARCHAR, start_date DATE);
        CREATE TABLE fact_observations (subject_id VARCHAR, code VARCHAR, unit VARCHAR, value_num DOUBLE, obs_date DATE);
        """
    )
    con.close()

    monkeypatch.setenv("CLINICAL_DB_PATH", str(db_path))
    client = TestClient(app)
    resp = client.get("/cohort/t2d-metformin-hba1c?min_k=10")
    assert resp.status_code == 403
