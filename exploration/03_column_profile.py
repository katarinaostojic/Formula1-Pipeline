import pandas as pd

df = pd.read_csv(
    "data/formula1DataEngineeringDataset.csv",
    na_values=["\\N"], index_col=0, low_memory=False,
)

out = []

# 1) Per-column profile: type, nulls, distinct values, min/max, examples
out.append("=== COLUMN PROFILE ===")
for col in df.columns:
    s = df[col]
    line = f"{col} | dtype={s.dtype} | nulls={s.isna().sum()} | distinct={s.nunique()}"
    if pd.api.types.is_numeric_dtype(s):
        line += f" | min={s.min()} | max={s.max()}"
    else:
        line += f" | examples={s.dropna().astype(str).unique()[:3].tolist()}"
    out.append(line)

# 2) All distinct values for low-cardinality columns
out.append("\n=== ALL VALUES (columns with <= 70 distinct) ===")
for col in df.columns:
    if df[col].nunique() <= 70:
        out.append(f"{col}: {sorted(df[col].dropna().astype(str).unique())}")

# 3) Dimension check: does each key always map to ONE value per attribute?
out.append("\n=== DIMENSION CONSISTENCY (0 = consistent) ===")
dims = {
    "driverId": ["driverRef", "code", "forename", "surname", "dob", "nationality"],
    "constructorId": ["constructorRef", "name", "nationality_constructors"],
    "circuitId": ["circuitRef", "name_y", "location", "country", "lat", "lng", "alt"],
    "raceId": ["year", "round", "circuitId", "name_x", "date", "time_races"],
    "statusId": ["status"],
}
for key, attrs in dims.items():
    for a in attrs:
        bad = (df.groupby(key)[a].nunique(dropna=False) > 1).sum()
        out.append(f"{key} -> {a}: {bad}")

# 4) Does the number of rows per key look right?
out.append("\n=== KEY UNIQUENESS ===")
out.append(f"resultId distinct: {df['resultId'].nunique()}")
out.append(f"(raceId, driverId) distinct: {df.drop_duplicates(['raceId','driverId']).shape[0]}")

with open("profile.txt", "w", encoding="utf-8") as f:
    f.write("\n".join(out))
print("Done -> profile.txt")