"""Audit the complete-case cohort, spatial missingness and train-only outlier flags."""
import json
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
import pyarrow.parquet as pq
from mekong.eda_features import OUT, SOURCE, FEATURES


def summarize():
    locations = pd.read_csv(SOURCE / "grid_locations.csv")
    assert not locations.duplicated(["gx","gy"]).any()
    distributions = pd.read_csv(OUT / "train_distributions.csv")
    limits = {}
    for row in distributions.itertuples():
        quartiles = np.fromstring(row.quantiles.strip("[]").replace(","," "), sep=" ")
        assert len(quartiles) == 4
        low, high = quartiles[0], quartiles[2]
        limits[row.policy,row.feature] = (low-1.5*(high-low), high+1.5*(high-low))
    parts = []
    flags = []
    for batch in pq.ParquetFile(OUT / "model_features.parquet").iter_batches(batch_size=200000):
        frame = batch.to_pandas().merge(locations[["gx","gy","province_2020"]], how="left",
                                        on=["gx","gy"], validate="many_to_one")
        frame["province_2020"] = frame.province_2020.fillna("Centre unassigned")
        frame["month"] = frame.date.str[:7]
        frame["complete"] = frame[FEATURES].notna().all(axis=1)
        parts.append(frame.groupby(["split","month","policy","province_2020"]).complete.agg(
            rows="size", complete="sum"))
        for policy, group in frame[frame.split=="train"].groupby("policy"):
            for feature in FEATURES[2:]:
                low, high = limits[policy,feature]
                flags.append((policy,feature,int(((group[feature]<low)|(group[feature]>high)).sum())))
    cohort = pd.concat(parts).groupby(level=[0,1,2,3]).sum()
    cohort.to_csv(OUT / "cohort_by_region_month.csv")
    pd.DataFrame(flags,columns=["policy","feature","flagged_rows"]).groupby(
        ["policy","feature"]).sum().to_csv(OUT / "train_iqr_flags.csv")
    monthly = pd.read_csv(OUT / "train_month.csv")
    fig, axes = plt.subplots(2,2,figsize=(10,6),sharex="col")
    for col, year in enumerate([2018,2020]):
        for policy, group in monthly[monthly.month.str.startswith(str(year))].groupby("policy"):
            months = group.month.str[-2:].astype(int)
            axes[0,col].plot(months,100*group.positive_rate,"o-",label=policy)
            axes[1,col].plot(months,group.n,"o-",label=policy)
        axes[0,col].set_title(str(year))
        axes[1,col].set_xlabel("Tháng")
    axes[0,0].set_ylabel("Ô–ngày có nhãn ngập (%)")
    axes[1,0].set_ylabel("Số ô–ngày đủ điều kiện")
    axes[0,1].legend()
    fig.tight_layout()
    fig.savefig(OUT / "train_month.png",dpi=150)
    print(cohort.groupby(level=[0,2]).sum().to_string())


if __name__ == "__main__":
    summarize()
