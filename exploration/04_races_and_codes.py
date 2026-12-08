import pandas as pd

df = pd.read_csv("data/formula1DataEngineeringDataset.csv",
                 na_values=["\\N"], index_col=0, low_memory=False)

print("Races per year:")
print(df.drop_duplicates("raceId").groupby("year").size())

res = df.drop_duplicates("resultId")
print("\nResults per race:")
print(res.groupby("raceId").size().describe())

print("\nDrivers sharing the same code:")
d = df.drop_duplicates("driverId")
print(d[d.duplicated("code", keep=False)][["driverId", "code", "forename", "surname"]])

print("\nrank == 0 vs fastestLap empty:")
print(pd.crosstab(res["rank"] == 0, res["fastestLap"].isna()))

print("\nLongest pit stops:")
pits = df.drop_duplicates(["raceId", "driverId", "stop"])
print(pits.nlargest(5, "milliseconds_pitstops")[["year", "name_x", "driverRef", "milliseconds_pitstops"]])