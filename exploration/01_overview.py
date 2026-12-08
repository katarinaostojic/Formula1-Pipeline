import pandas as pd

df = pd.read_csv("data/formula1DataEngineeringDataset.csv", na_values=["\\N"], index_col=0)

print("Dimensions:", df.shape)
print()
print("Number of unique values:")
print(df[["resultId", "raceId", "driverId", "constructorId", "circuitId"]].nunique())
print()
print("Rows by race and driver:")
print(df.groupby(["raceId", "driverId"]).size().describe())
print()
print("Empty values by column:")
print(df.isna().sum().sort_values(ascending=False).head(15))
