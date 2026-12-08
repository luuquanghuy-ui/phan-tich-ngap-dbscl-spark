"""Build retrospective cell-day features and profile the training years with Spark SQL."""
from pathlib import Path
import json
import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import rasterio
from pyproj import Transformer
from mekong.spark import create_spark

ROOT = Path(__file__).resolve().parents[1]
SOURCE = ROOT / "outputs/analysis"
COV = ROOT / "data/covariates"
OUT = ROOT / "outputs/eda_v1"
FEATURES = ["season_sin", "season_cos", "dsm_center_m", "rain7_mm", "rain14_mm", "rain30_mm"]
YEARS = {2018: "train", 2020: "train", 2024: "validation", 2025: "test"}


def prepare_cells():
    cells = pd.read_parquet(SOURCE / "grid_areas.parquet")
    assert not cells.duplicated(["gx", "gy"]).any()
    lon, lat = Transformer.from_crs(6933, 4326, always_xy=True).transform(
        (cells.gx + .5) * 1000, (cells.gy + .5) * 1000)
    dem = np.full(len(cells), np.nan, dtype="float32")
    for path in sorted((COV / "dem/vietnam_delta").glob("*.tif")):
        with rasterio.open(path) as src:
            assert src.crs.to_epsg() == 4326
            rows, cols = map(np.asarray, rasterio.transform.rowcol(src.transform, lon, lat))
            inside = (rows >= 0) & (rows < src.height) & (cols >= 0) & (cols < src.width)
            values = src.read(1, masked=True).astype("float32").filled(np.nan)
            sample = values[rows[inside], cols[inside]]
            valid = np.flatnonzero(inside)[np.isfinite(sample)]
            assert not np.isfinite(dem[valid]).any()
            dem[valid] = sample[np.isfinite(sample)]
    cells["dsm_center_m"] = dem
    return cells, lon, lat


def rain_windows(year, lon, lat):
    dates = pd.date_range(f"{year}-05-02", f"{year}-12-31")
    with rasterio.open(COV / f"chirps/vietnam_delta_chirps_v2_daily_{year}.tif") as src:
        assert src.crs.to_epsg() == 4326
        assert tuple(dates.strftime("%Y-%m-%d")) == src.descriptions
        rows, cols = map(np.asarray, rasterio.transform.rowcol(src.transform, lon, lat))
        valid = (rows >= 0) & (rows < src.height) & (cols >= 0) & (cols < src.width)
        pixels = np.where(valid, rows * src.width + cols, -1)
        rain = src.read(masked=True).astype("float32").filled(np.nan).reshape(len(dates), -1)
    assert np.nanmin(rain) >= 0
    history = pd.DataFrame(rain).shift(1)
    windows = {}
    for days in (7, 14, 30):
        values = history.rolling(days, min_periods=days).sum().to_numpy(dtype="float32")
        np.testing.assert_allclose(values[30], rain[30-days:30].astype("float64").sum(axis=0),
                                   equal_nan=True, rtol=1e-6)
        windows[days] = np.column_stack((values, np.full(len(dates), np.nan, dtype="float32")))
    return dates, pixels, windows


def build():
    OUT.mkdir(parents=True, exist_ok=True)
    cells, lon, lat = prepare_cells()
    keys = pd.MultiIndex.from_frame(cells[["gx", "gy"]])
    rain = {y: rain_windows(y, lon, lat) for y in YEARS}
    table_path = OUT / "model_features.parquet"
    tmp = table_path.with_suffix(".tmp")
    writer = None
    num_in = num_out = 0
    try:
        for batch in pq.ParquetFile(SOURCE / "daily_cells.parquet").iter_batches(batch_size=120000):
            raw = batch.to_pandas()
            num_in += len(raw)
            keep = raw.eligible & (raw.aoi_m2 >= 100000)
            frame = raw.loc[keep, ["gx", "gy", "date", "policy"]].copy()
            if frame.empty:
                continue
            fraction = raw.loc[keep, "flood_fraction"]
            assert fraction.between(0, 1).all()
            frame["label"] = (fraction >= .01).astype("int8")
            date = pd.to_datetime(frame.date, format="%Y-%m-%d")
            frame["split"] = date.dt.year.map(YEARS)
            assert frame.split.notna().all()
            angle = 2 * np.pi * (date.dt.dayofyear - 1) / np.where(date.dt.is_leap_year, 366, 365)
            frame["season_sin"] = np.sin(angle).astype("float32")
            frame["season_cos"] = np.cos(angle).astype("float32")
            idx = keys.get_indexer(pd.MultiIndex.from_frame(frame[["gx", "gy"]]))
            assert (idx >= 0).all()
            frame["dsm_center_m"] = cells.dsm_center_m.to_numpy()[idx]
            for year in date.dt.year.unique():
                select = date.dt.year == year
                dates, pixels, windows = rain[year]
                d = dates.get_indexer(date[select])
                assert (d >= 30).all()
                for n, values in windows.items():
                    frame.loc[select, f"rain{n}_mm"] = values[d, pixels[idx[select]]]
            table = pa.Table.from_pandas(frame, preserve_index=False)
            if writer is None:
                writer = pq.ParquetWriter(tmp, table.schema, compression="zstd")
            writer.write_table(table)
            num_out += len(frame)
    finally:
        if writer:
            writer.close()
    assert pq.ParquetFile(tmp).metadata.num_rows == num_out
    tmp.replace(table_path)
    (OUT / "contract.json").write_text(json.dumps(dict(input_rows=num_in, eligible_rows=num_out,
        excluded_rows=num_in-num_out, features=FEATURES, years=YEARS, freeze=json.loads(
        (ROOT/"outputs/foundation/current_freeze.json").read_text(encoding="utf-8-sig"))), indent=2))


def profile():
    spark = create_spark("local[4]", 32)
    try:
        frame = spark.read.parquet((OUT / "model_features.parquet").as_posix())
        frame.createOrReplaceTempView("model_features")
        queries = {
            "quality": """SELECT split,policy,count(*) AS n,count(distinct date) AS dates,
                count(*)-count(dsm_center_m) AS missing_dsm,count(*)-count(rain7_mm) AS missing_rain7,
                count(*)-count(rain14_mm) AS missing_rain14,count(*)-count(rain30_mm) AS missing_rain30
                FROM model_features GROUP BY split,policy ORDER BY split,policy""",
            "duplicates": """SELECT count(*) AS duplicate_keys FROM
                (SELECT gx,gy,date,policy FROM model_features GROUP BY gx,gy,date,policy HAVING count(*)>1)""",
            "train_month": """SELECT substr(date,1,7) AS month,policy,count(*) AS n,avg(label) AS positive_rate,
                avg(rain7_mm) AS mean_rain7_mm FROM model_features WHERE split='train'
                GROUP BY month,policy ORDER BY month,policy""",
            "train_distributions": " UNION ALL ".join(
                f"SELECT '{f}' AS feature, policy, count({f}) AS n,min({f}) AS min, "
                f"percentile_approx({f},array(0.25D,0.5D,0.75D,0.99D)) AS quantiles,max({f}) AS max "
                f"FROM model_features WHERE split='train' GROUP BY policy" for f in FEATURES),
            "train_associations": """SELECT policy,label,count(*) AS n,avg(dsm_center_m) AS mean_dsm_m,
                avg(rain7_mm) AS mean_rain7_mm,corr(rain7_mm,rain14_mm) AS corr_7_14
                FROM model_features WHERE split='train' GROUP BY policy,label"""
        }
        for name, sql in queries.items():
            (OUT / (name+".sql")).write_text(sql, encoding="utf-8")
            result = spark.sql(sql).toPandas()
            result.to_csv(OUT / (name+".csv"), index=False)
            if name == "duplicates":
                assert result.iloc[0,0] == 0
    finally:
        spark.stop()


if __name__ == "__main__":
    build()
    profile()

