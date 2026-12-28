from __future__ import annotations

import hashlib
import hmac
import json
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from pathlib import Path

import duckdb
import pandas as pd

T2D_SNOMED = "44054006"
HBA1C_LOINC = "4548-4"
MIN_COHORT_K = 10


@dataclass(frozen=True)
class PipelineConfig:
    data_dir: Path
    db_path: Path
    pseudonym_salt: str
    shift_dates: bool = False
    max_shift_days: int = 180


def _parse_date(val: object) -> date | None:
    if val is None or (isinstance(val, float) and pd.isna(val)):
        return None
    s = str(val).strip()
    if not s:
        return None
    for fmt in ("%Y-%m-%d", "%Y-%m-%dT%H:%M:%SZ", "%Y-%m-%d %H:%M:%S%z", "%Y-%m-%d %H:%M:%S"):
        try:
            return datetime.strptime(s[:26], fmt).date()
        except ValueError:
            continue
    try:
        return datetime.fromisoformat(s.replace("Z", "+00:00")).date()
    except ValueError:
        return None


def _parse_dates_series(series: pd.Series) -> pd.Series:
    cleaned = series.fillna("").astype(str).str.strip()
    parsed = pd.to_datetime(cleaned, format="ISO8601", utc=True, errors="coerce")
    dates = parsed.dt.date.astype(object)
    dates[parsed.isna() & (cleaned != "")] = cleaned[parsed.isna() & (cleaned != "")].map(_parse_date)
    dates[cleaned == ""] = None
    return dates


def pseudonymize_id(raw_id: str, salt: str) -> str:
    digest = hmac.new(salt.encode("utf-8"), raw_id.encode("utf-8"), hashlib.sha256).hexdigest()[:16]
    return f"subj_{digest}"


def patient_shift_days(pseudo_id: str, max_shift: int) -> int:
    h = int(hashlib.sha256(pseudo_id.encode("utf-8")).hexdigest(), 16)
    return (h % (2 * max_shift + 1)) - max_shift


def _normalize_drug(name: object) -> str:
    if not name:
        return ""
    s = str(name).strip().lower()
    for sep in (" 500 mg", " 850 mg", " 1000 mg", " oral tablet", " extended release"):
        s = s.split(sep)[0]
    return s.strip()


def _normalize_hba1c_unit(value_raw: object, unit_raw: object) -> tuple[float | None, str | None]:
    if value_raw is None or str(value_raw).strip() == "":
        return None, "missing_value"
    try:
        val = float(str(value_raw).strip())
    except ValueError:
        return None, "non_numeric_value"

    unit = (str(unit_raw or "").strip()).lower()
    if unit in {"%", "percent"}:
        norm_val = val
    elif unit in {"mmol/mol"}:
        norm_val = round(0.09148 * val + 2.152, 2)
    else:
        return None, f"unsupported_unit:{unit or 'blank'}"

    if not (2.0 <= norm_val <= 25.0):
        return None, f"out_of_range_hba1c:{norm_val}"
    return norm_val, None


def _init_schema(con: duckdb.DuckDBPyConnection) -> None:
    con.execute("""
        CREATE TABLE IF NOT EXISTS audit_rejections (
            id BIGINT,
            table_name VARCHAR,
            reason VARCHAR,
            raw_payload VARCHAR
        );
        CREATE TABLE IF NOT EXISTS normalization_stats (
            metric VARCHAR PRIMARY KEY,
            count BIGINT
        );
        CREATE TABLE IF NOT EXISTS dim_patients (
            subject_id VARCHAR PRIMARY KEY,
            birth_date DATE,
            gender VARCHAR,
            race VARCHAR,
            ethnicity VARCHAR,
            date_shift_days INTEGER
        );
        CREATE TABLE IF NOT EXISTS fact_conditions (
            subject_id VARCHAR,
            code VARCHAR,
            description VARCHAR,
            start_date DATE,
            stop_date DATE
        );
        CREATE TABLE IF NOT EXISTS fact_medications (
            subject_id VARCHAR,
            code VARCHAR,
            drug_generic VARCHAR,
            start_date DATE,
            stop_date DATE
        );
        CREATE TABLE IF NOT EXISTS fact_observations (
            subject_id VARCHAR,
            code VARCHAR,
            value_num DOUBLE,
            unit VARCHAR,
            obs_date DATE
        );
    """)
    for tbl in (
        "audit_rejections",
        "normalization_stats",
        "dim_patients",
        "fact_conditions",
        "fact_medications",
        "fact_observations",
    ):
        con.execute(f"DELETE FROM {tbl};")


def run_pipeline(cfg: PipelineConfig) -> dict[str, int]:
    if not cfg.pseudonym_salt or len(cfg.pseudonym_salt) < 16:
        raise ValueError("CLINICAL_PSEUDONYM_SALT must be set and at least 16 characters.")

    con = duckdb.connect(str(cfg.db_path))
    _init_schema(con)

    reject_id = 0
    stats: dict[str, int] = {
        "patients_loaded": 0,
        "patients_rejected": 0,
        "conditions_loaded": 0,
        "conditions_rejected_orphan": 0,
        "conditions_deduped": 0,
        "medications_loaded": 0,
        "medications_rejected_orphan": 0,
        "medications_deduped": 0,
        "observations_loaded": 0,
        "observations_rejected_orphan": 0,
        "observations_rejected_unit_or_range": 0,
        "observations_deduped": 0,
    }

    def flush_rejections(batch: list[tuple[str, str, str]]) -> None:
        nonlocal reject_id
        if not batch:
            return
        rows = [(reject_id + i + 1, t, r, p) for i, (t, r, p) in enumerate(batch)]
        reject_id += len(rows)
        con.executemany(
            "INSERT INTO audit_rejections (id, table_name, reason, raw_payload) VALUES (?, ?, ?, ?)",
            rows,
        )

    # 1. Patients
    patients_df = pd.read_csv(cfg.data_dir / "patients.csv", dtype=str)
    id_map: dict[str, str] = {}
    shift_map: dict[str, int] = {}
    patient_rows: list[tuple] = []
    patient_rejects: list[tuple[str, str, str]] = []

    births = _parse_dates_series(patients_df["BIRTHDATE"])
    deaths = _parse_dates_series(patients_df["DEATHDATE"])
    today = date.today()

    for idx, rec in enumerate(patients_df.to_dict(orient="records")):
        raw_id = (rec.get("Id") or "").strip()
        birth = births.iloc[idx]
        death = deaths.iloc[idx]
        if not raw_id or birth is None or birth > today:
            patient_rejects.append(("patients", "missing_or_invalid_id_or_birthdate", json.dumps(rec, default=str)))
            stats["patients_rejected"] += 1
            continue
        if death is not None and death < birth:
            patient_rejects.append(("patients", "death_before_birth", json.dumps(rec, default=str)))
            stats["patients_rejected"] += 1
            continue

        subj = pseudonymize_id(raw_id, cfg.pseudonym_salt)
        shift = patient_shift_days(subj, cfg.max_shift_days) if cfg.shift_dates else 0
        id_map[raw_id] = subj
        shift_map[subj] = shift
        patient_rows.append((
            subj,
            birth + timedelta(days=shift),
            (rec.get("GENDER") or "").strip() or "UNKNOWN",
            (rec.get("RACE") or "").strip() or "UNKNOWN",
            (rec.get("ETHNICITY") or "").strip() or "UNKNOWN",
            shift,
        ))

    if patient_rows:
        df_pat = pd.DataFrame(
            patient_rows,
            columns=["subject_id", "birth_date", "gender", "race", "ethnicity", "date_shift_days"],
        )
        con.register("df_pat", df_pat)
        con.execute("INSERT INTO dim_patients SELECT * FROM df_pat")
        con.unregister("df_pat")
    flush_rejections(patient_rejects)
    stats["patients_loaded"] = len(patient_rows)

    # 2. Conditions
    cond_seen: set[tuple] = set()
    for chunk in pd.read_csv(cfg.data_dir / "conditions.csv", dtype=str, chunksize=100_000):
        starts = _parse_dates_series(chunk["START"])
        stops = _parse_dates_series(chunk["STOP"])
        cond_rows: list[tuple] = []
        cond_rejects: list[tuple[str, str, str]] = []
        for idx, rec in enumerate(chunk.to_dict(orient="records")):
            raw_pid = (rec.get("PATIENT") or "").strip()
            subj = id_map.get(raw_pid)
            if not subj:
                cond_rejects.append(("conditions", "unknown_patient", json.dumps(rec, default=str)))
                stats["conditions_rejected_orphan"] += 1
                continue
            start = starts.iloc[idx]
            stop = stops.iloc[idx]
            if start is None:
                cond_rejects.append(("conditions", "missing_start_date", json.dumps(rec, default=str)))
                continue
            if stop is not None and stop < start:
                cond_rejects.append(("conditions", "stop_before_start", json.dumps(rec, default=str)))
                continue
            shift = timedelta(days=shift_map[subj])
            code = (rec.get("CODE") or "").strip()
            desc = (rec.get("DESCRIPTION") or "").strip()
            shifted_start = start + shift
            key = (subj, code, shifted_start)
            if key in cond_seen:
                stats["conditions_deduped"] += 1
                cond_rejects.append(("conditions", "duplicate_row", f"{subj}|{code}|{shifted_start}"))
                continue
            cond_seen.add(key)
            cond_rows.append((subj, code, desc, shifted_start, (stop + shift) if stop else None))
        if cond_rows:
            df_cond = pd.DataFrame(cond_rows, columns=["subject_id", "code", "description", "start_date", "stop_date"])
            con.register("df_cond", df_cond)
            con.execute("INSERT INTO fact_conditions SELECT * FROM df_cond")
            con.unregister("df_cond")
            stats["conditions_loaded"] += len(cond_rows)
        flush_rejections(cond_rejects)

    # 3. Medications
    med_seen: set[tuple] = set()
    for chunk in pd.read_csv(cfg.data_dir / "medications.csv", dtype=str, chunksize=200_000):
        starts = _parse_dates_series(chunk["START"])
        stops = _parse_dates_series(chunk["STOP"])
        med_rows: list[tuple] = []
        med_rejects: list[tuple[str, str, str]] = []
        for idx, rec in enumerate(chunk.to_dict(orient="records")):
            raw_pid = (rec.get("PATIENT") or "").strip()
            subj = id_map.get(raw_pid)
            if not subj:
                med_rejects.append(("medications", "unknown_patient", json.dumps(rec, default=str)))
                stats["medications_rejected_orphan"] += 1
                continue
            start = starts.iloc[idx]
            stop = stops.iloc[idx]
            if start is None:
                med_rejects.append(("medications", "missing_start_date", json.dumps(rec, default=str)))
                continue
            shift = timedelta(days=shift_map[subj])
            code = (rec.get("CODE") or "").strip()
            generic = _normalize_drug(rec.get("DESCRIPTION"))
            shifted_start = start + shift
            key = (subj, code, generic, shifted_start)
            if key in med_seen:
                stats["medications_deduped"] += 1
                med_rejects.append(("medications", "duplicate_row", f"{subj}|{code}|{generic}|{shifted_start}"))
                continue
            med_seen.add(key)
            med_rows.append((subj, code, generic, shifted_start, (stop + shift) if stop else None))
        if med_rows:
            df_med = pd.DataFrame(med_rows, columns=["subject_id", "code", "drug_generic", "start_date", "stop_date"])
            con.register("df_med", df_med)
            con.execute("INSERT INTO fact_medications SELECT * FROM df_med")
            con.unregister("df_med")
            stats["medications_loaded"] += len(med_rows)
        flush_rejections(med_rejects)

    # 4. Observations
    obs_seen: set[tuple] = set()
    for chunk in pd.read_csv(cfg.data_dir / "observations.csv", dtype=str, chunksize=250_000):
        dates = _parse_dates_series(chunk["DATE"])
        obs_rows: list[tuple] = []
        obs_rejects: list[tuple[str, str, str]] = []
        for idx, rec in enumerate(chunk.to_dict(orient="records")):
            raw_pid = (rec.get("PATIENT") or "").strip()
            subj = id_map.get(raw_pid)
            if not subj:
                obs_rejects.append(("observations", "unknown_patient", json.dumps(rec, default=str)))
                stats["observations_rejected_orphan"] += 1
                continue
            obs_date = dates.iloc[idx]
            if obs_date is None:
                obs_rejects.append(("observations", "invalid_date", json.dumps(rec, default=str)))
                continue
            code = (rec.get("CODE") or "").strip()
            val_raw = rec.get("VALUE")
            unit_raw = rec.get("UNITS")

            if code == HBA1C_LOINC:
                val_num, err = _normalize_hba1c_unit(val_raw, unit_raw)
                if err:
                    obs_rejects.append(("observations", err, json.dumps(rec, default=str)))
                    stats["observations_rejected_unit_or_range"] += 1
                    continue
                unit_norm = "%"
            else:
                try:
                    val_num = float(str(val_raw).strip()) if val_raw is not None and str(val_raw).strip() != "" else None
                except ValueError:
                    val_num = None
                unit_norm = (str(unit_raw or "").strip())

            shift = timedelta(days=shift_map[subj])
            shifted_date = obs_date + shift
            key = (subj, code, shifted_date, val_num)
            if key in obs_seen:
                stats["observations_deduped"] += 1
                obs_rejects.append(("observations", "duplicate_row", f"{subj}|{code}|{shifted_date}|{val_num}"))
                continue
            obs_seen.add(key)
            obs_rows.append((subj, code, val_num, unit_norm, shifted_date))
        if obs_rows:
            df_obs = pd.DataFrame(obs_rows, columns=["subject_id", "code", "value_num", "unit", "obs_date"])
            con.register("df_obs", df_obs)
            con.execute("INSERT INTO fact_observations SELECT * FROM df_obs")
            con.unregister("df_obs")
            stats["observations_loaded"] += len(obs_rows)
        flush_rejections(obs_rejects)

    con.executemany(
        "INSERT INTO normalization_stats (metric, count) VALUES (?, ?)",
        list(stats.items()),
    )
    con.execute("CHECKPOINT;")
    con.close()
    return stats