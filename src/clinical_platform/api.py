from __future__ import annotations

import os
from pathlib import Path

import duckdb
from fastapi import FastAPI, HTTPException, Query

from clinical_platform.pipeline import MIN_COHORT_K
from clinical_platform.queries import (
    cohort_summary,
    normalization_stats,
    research_cohort_count,
)

app = FastAPI(title="Mini Clinical Data Platform API", version="0.1.0")


def _db_path() -> Path:
    return Path(os.environ.get("CLINICAL_DB_PATH", "clinical.duckdb"))


def _connect_ro() -> duckdb.DuckDBPyConnection:
    path = _db_path()
    if not path.exists():
        raise HTTPException(status_code=503, detail=f"Database not found: {path}")
    return duckdb.connect(str(path), read_only=True)


@app.get("/health")
def health() -> dict[str, object]:
    path = _db_path()
    return {"status": "ok", "db_path": str(path), "db_exists": path.exists()}


@app.get("/stats")
def get_stats() -> dict[str, int]:
    con = _connect_ro()
    try:
        return normalization_stats(con)
    finally:
        con.close()


@app.get("/cohort/t2d-metformin-hba1c")
def get_cohort(min_k: int = Query(default=MIN_COHORT_K, ge=1)) -> dict[str, object]:
    con = _connect_ro()
    try:
        count = research_cohort_count(con)
        if count < min_k:
            raise HTTPException(
                status_code=403,
                detail=f"Cohort size ({count}) below k-anonymity threshold ({min_k}).",
            )
        summary = cohort_summary(con)
        return {
            "cohort_size": count,
            "min_k": min_k,
            "summary": summary,
        }
    finally:
        con.close()