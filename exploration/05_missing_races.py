import pandas as pd

df = pd.read_csv("data/formula1DataEngineeringDataset.csv",
                 na_values=["\\N"], index_col=0, low_memory=False)
races = df.drop_duplicates("raceId")
res = df.drop_duplicates("resultId")

print("2021 races:")
print(races[races.year == 2021][["round", "name_x"]].sort_values("round").to_string(index=False))

print("\n2023 races:")
print(races[races.year == 2023][["round", "name_x"]].sort_values("round").to_string(index=False))

print("\nAverage results per race, by year:")
print((res.groupby("year").size() / races.groupby("year").size()).round(1))

print("\nRaces with the fewest results:")
per_race = res.groupby(["year", "round", "name_x"]).size().reset_index(name="n")
print(per_race.nsmallest(8, "n").to_string(index=False))

# If a driver's lap rows are complete, max lap should equal laps completed
maxlap = df.groupby("resultId")["lap"].max()
laps_done = res.set_index("resultId")["laps"].reindex(maxlap.index)
print("\nresults where max(lap) != laps:", int((maxlap != laps_done).sum()), "of", len(laps_done))