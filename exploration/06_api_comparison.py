import json
import urllib.request

import pandas as pd

# How many results does the API have for a given race?
def api_results(year, rnd):
    url = f"https://api.jolpi.ca/ergast/f1/{year}/{rnd}/results.json"
    with urllib.request.urlopen(url) as r:
        races = json.load(r)["MRData"]["RaceTable"]["Races"]
    return len(races[0]["Results"]) if races else 0

df = pd.read_csv("data/formula1DataEngineeringDataset.csv",
                 na_values=["\\N"], index_col=0, low_memory=False)
res = df.drop_duplicates("resultId")
in_file = res.groupby(["year", "round"]).size()

print("year round  in_file  in_api")
for y, r in [(2012, 1), (2015, 1), (2017, 1), (2021, 12), (2023, 13)]:
    print(y, r, in_file.get((y, r), 0), api_results(y, r))

# The 28 odd results: lap rows vs laps completed
maxlap = df.groupby("resultId")["lap"].max()
laps_done = res.set_index("resultId")["laps"].reindex(maxlap.index)
odd = maxlap[maxlap != laps_done].index
print("\nOdd results:")
print(res[res.resultId.isin(odd)][["year", "name_x", "driverRef", "laps", "status"]]
      .assign(max_lap=maxlap.loc[res[res.resultId.isin(odd)].resultId].values)
      .to_string(index=False))