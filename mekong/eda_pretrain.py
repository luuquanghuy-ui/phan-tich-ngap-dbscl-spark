"""Audit complete-case cohorts before fitting any estimator."""
from collections import defaultdict
from itertools import combinations
import json
import numpy as np
import pandas as pd
import pyarrow.parquet as pq
from mekong.eda_features import OUT, SOURCE, FEATURES, YEARS


def audit():
    locations = pd.read_csv(SOURCE / "grid_locations.csv").set_index(["gx", "gy"])
    assert locations.index.is_unique
    regions = locations.province_2020.fillna("Centre unassigned").to_numpy()
    days = defaultdict(set)
    cells = defaultdict(set)
    # Boolean arrays indexed by the location table avoid retaining millions of tuples.
    observations = {}
    summaries = []
    file = pq.ParquetFile(OUT / "model_complete.parquet")
    assert set(file.schema_arrow.names) == set(FEATURES + ["gx","gy","date","policy","label","split"])
    for batch in file.iter_batches(batch_size=150000):
        frame = batch.to_pandas()
        assert np.isfinite(frame[FEATURES].to_numpy()).all()
        dates = pd.to_datetime(frame.date)
        assert dates.dt.year.map(YEARS).equals(frame.split)
        ids = locations.index.get_indexer(pd.MultiIndex.from_frame(frame[["gx","gy"]]))
        assert (ids >= 0).all()
        frame["cell"] = ids
        frame["province"] = regions[ids]
        for (split, date, policy), part in frame.groupby(["split","date","policy"]):
            assert policy in ("standard","strict")
            idx = part.cell.to_numpy()
            key = (split,date,policy)
            if key not in observations:
                observations[key] = np.zeros(len(locations), dtype=bool)
            seen = observations[key]
            assert len(np.unique(idx)) == len(idx) and not seen[idx].any()
            seen[idx] = True
            days[split].add(date)
            cells[split].update(np.unique(idx))
        train = frame[frame.split == "train"].copy()
        train["month"] = train.date.str[:7]
        summaries.append(train.groupby(["policy","month","province","label"]).agg(
            n=("label","size"),rain_sum=("rain7_mm","sum"),dsm_sum=("dsm_center_m","sum")))
    overlaps = {}
    for a,b in combinations(sorted(days),2):
        assert days[a].isdisjoint(days[b])
        overlaps[a+"_"+b] = len(cells[a] & cells[b])
    common = {}
    for split, dates in days.items():
        common[split] = sum(np.count_nonzero(observations.get((split,d,"standard"),False)
                            & observations.get((split,d,"strict"),False)) for d in dates)
    profile = pd.concat(summaries).groupby(level=[0,1,2,3]).sum()
    profile["mean_rain7_mm"] = profile.rain_sum / profile.n
    profile["mean_dsm_m"] = profile.dsm_sum / profile.n
    profile[["n","mean_rain7_mm","mean_dsm_m"]].to_csv(OUT / "train_region_month_label.csv")
    result = dict(verified_complete_rows=file.metadata.num_rows,duplicate_keys=0,
        overlapping_dates=0,shared_cells_between_splits=overlaps,
        shared_cell_days_between_policies=common,allowed_predictors=FEATURES)
    (OUT / "pretrain_checks.json").write_text(json.dumps(result,indent=2))
    print(result)


if __name__ == "__main__":
    audit()
