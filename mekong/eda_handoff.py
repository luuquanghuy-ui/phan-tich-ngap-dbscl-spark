"""Verify eligibility and labels independently, then export the complete-case cohort."""
from contextlib import ExitStack
import json
import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import rasterio
from pyproj import Transformer
from mekong.eda_features import SOURCE, OUT, COV, FEATURES, YEARS


def run():
    source = pq.ParquetFile(SOURCE / "daily_cells.parquet")
    features = pq.ParquetFile(OUT / "model_features.parquet")
    keys = ["gx", "gy", "date", "policy"]
    group = complete = checked = samples = 0
    transform = Transformer.from_crs(6933, 4326, always_xy=True)
    tmp = OUT / "model_complete.tmp"
    with ExitStack() as stack:
        writer = stack.enter_context(pq.ParquetWriter(tmp, features.schema_arrow, compression="zstd"))
        rains = {year: stack.enter_context(rasterio.open(COV / f"chirps/vietnam_delta_chirps_v2_daily_{year}.tif")) for year in YEARS}
        tiles = [stack.enter_context(rasterio.open(p)) for p in (COV / "dem/vietnam_delta").glob("*.tif")]
        for batch in source.iter_batches(batch_size=120000):
            raw = batch.to_pandas()
            expected = raw[(raw.valid_m2 / raw.aoi_m2 >= .5) & (raw.aoi_m2 >= 100000)]
            if expected.empty:
                continue
            table = features.read_row_group(group)
            group += 1
            frame = table.to_pandas()
            pd.testing.assert_frame_equal(expected[keys].reset_index(drop=True), frame[keys])
            np.testing.assert_array_equal(frame.label, expected.flood_m2 / expected.valid_m2 >= .01)
            np.testing.assert_array_equal(frame.split, frame.date.str[:4].astype(int).map(YEARS))
            for row in frame.iloc[[len(frame)//2]].itertuples():
                xy = transform.transform((row.gx+.5)*1000, (row.gy+.5)*1000)
                rain = rains[int(row.date[:4])]
                band = rain.descriptions.index(row.date)
                for days in (7,14,30):
                    values = next(rain.sample([xy], indexes=list(range(band-days+1,band+1)), masked=True))
                    value = np.nan if np.ma.getmaskarray(values).any() else values.sum(dtype="float64")
                    np.testing.assert_allclose(getattr(row,f"rain{days}_mm"),value,rtol=1e-6,equal_nan=True)
                heights = [next(tile.sample([xy],masked=True))[0] for tile in tiles if tile.bounds.left <= xy[0] < tile.bounds.right and tile.bounds.bottom < xy[1] <= tile.bounds.top]
                valid = [float(h) for h in heights if not np.ma.is_masked(h)]
                np.testing.assert_allclose(row.dsm_center_m,valid[0] if valid else np.nan,equal_nan=True)
                samples += 1
            x = frame[FEATURES]
            assert not np.isinf(x.to_numpy()).any()
            mask = x.notna().all(axis=1)
            assert (frame.loc[mask,"rain30_mm"] >= frame.loc[mask,"rain14_mm"]).all()
            assert (frame.loc[mask,"rain14_mm"] >= frame.loc[mask,"rain7_mm"]).all()
            writer.write_table(table.filter(pa.array(mask)))
            complete += int(mask.sum())
            checked += len(frame)
    assert group == features.num_row_groups and checked == features.metadata.num_rows
    assert pq.ParquetFile(tmp).metadata.num_rows == complete
    tmp.replace(OUT / "model_complete.parquet")
    result = dict(verified_labels_keys_splits=checked,complete_rows=complete,
                  excluded_missing=checked-complete,raster_spot_checks=samples)
    (OUT / "handoff_audit.json").write_text(json.dumps(result,indent=2))
    print(result)


if __name__ == "__main__":
    run()
