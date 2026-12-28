import os
from pathlib import Path
import pandas as pd

data_dir = Path(os.environ["CLINICAL_DATA_DIR"])
files = ["patients.csv", "conditions.csv", "medications.csv", "observations.csv"]

patients = pd.read_csv(data_dir / "patients.csv", dtype=str)
patient_ids = set(patients["Id"].dropna().str.strip())
print(f"patients.csv: rows={len(patients)}, cols={list(patients.columns)}, exact_dups={patients.duplicated().sum()}")

for name in files[1:]:
    df = pd.read_csv(data_dir / name, dtype=str, low_memory=False)
    orphans = (~df["PATIENT"].str.strip().isin(patient_ids)).sum()
    print(f"{name}: rows={len(df)}, cols={list(df.columns)}, exact_dups={df.duplicated().sum()}, orphans={orphans}")

cond = pd.read_csv(data_dir / "conditions.csv", dtype=str, low_memory=False)
print("T2D 44054006 descriptions:", cond.loc[cond["CODE"] == "44054006", "DESCRIPTION"].value_counts().to_dict())

meds = pd.read_csv(data_dir / "medications.csv", dtype=str, low_memory=False)
met = meds[meds["DESCRIPTION"].str.contains("metformin", case=False, na=False)]
print("Metformin rows:", len(met), "START sample:", met["START"].head(3).tolist())

obs = pd.read_csv(data_dir / "observations.csv", dtype=str, low_memory=False)
hba1c = obs[obs["CODE"] == "4548-4"]
print("HbA1c units:", hba1c["UNITS"].value_counts(dropna=False).to_dict(), "DATE sample:", hba1c["DATE"].head(3).tolist())
