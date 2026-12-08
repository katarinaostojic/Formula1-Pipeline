import json
import time
import urllib.request

import pandas as pd

def api_results(year, rnd):
    url = f"https://api.jolpi.ca/ergast/f1/{year}/{rnd}/results.json"
    with urllib.request.urlopen(url) as r:
        races = json.load(r)["MRData"]["RaceTable"]["Races"]
    return races[0]["Results"] if races else []

df = pd.read_csv("data/formula1DataEngineeringDataset.csv",
                 na_values=["\\N"], index_col=0, low_memory=False)
res = df.drop_duplicates("resultId")

# grid = 0 check: Kubica, Belgian GP 2019, should have grid 0
kub = res[(res.driverRef == "kubica") & (res.year == 2019) & (res.name_x == "Belgian Grand Prix")]
print("Kubica Spa 2019:\n", kub[["grid", "positionOrder", "status"]].to_string(index=False), "\n")

# Which drivers are in the API but not in the file, and how did they finish?
for year, rnd in [(2012, 1), (2015, 1), (2017, 1), (2014, 17), (2018, 5)]:
    in_file = set(res[(res.year == year) & (res["round"] == rnd)].driverRef)
    print(f"--- {year} round {rnd} ---")
    for row in api_results(year, rnd):
        ref = row["Driver"]["driverId"]
        if ref not in in_file:
            print(f"missing: {ref:<18} laps={row['laps']:<3} status={row['status']}")
    time.sleep(1)