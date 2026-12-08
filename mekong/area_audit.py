"""Verify the area-feature export independently of the model fitting."""
import hashlib
import json
from pathlib import Path
import numpy as np
import pandas as pd
import pyarrow.parquet as pq
import rasterio
from mekong.area_features import OUT, FEATURES, YEARS, ROOT

def main():
    reference_mask = None
    for year in YEARS:
        with rasterio.open(ROOT/f'data/covariates/chirps/vietnam_delta_chirps_v2_daily_{year}.tif') as src:
            mask = src.read_masks()>0
            assert (mask==mask[0]).all()
            if reference_mask is None:
                reference_mask = mask[0]
            else:
                assert np.array_equal(mask[0],reference_mask)
    contract = json.loads((OUT/'contract.json').read_text(encoding='utf-8'))
    n = 0
    missing = {c:0 for c in FEATURES}
    for batch in pq.ParquetFile(OUT/'model_features.parquet').iter_batches(batch_size=100000):
        frame = batch.to_pandas()
        n += len(frame)
        np.testing.assert_array_equal(frame.split,frame.date.str[:4].astype(int).map(YEARS))
        assert frame.label.isin([0,1]).all()
        assert not np.isinf(frame[FEATURES].to_numpy()).any()
        assert frame.dsm_coverage.between(0,1.00001).all()
        assert (frame.dsm_std_m.dropna()>=0).all()
        valid = frame[['rain7_mm','rain14_mm','rain30_mm']].dropna()
        assert (valid.rain7_mm>=0).all()
        assert (valid.rain14_mm+1e-3>=valid.rain7_mm).all()
        assert (valid.rain30_mm+1e-3>=valid.rain14_mm).all()
        for c in FEATURES:
            missing[c] += int(frame[c].isna().sum())
    assert n==contract['rows']
    complete = pq.ParquetFile(OUT/'model_complete.parquet')
    assert complete.metadata.num_rows==contract['complete']
    for batch in complete.iter_batches(batch_size=100000):
        frame = batch.to_pandas()
        assert np.isfinite(frame[FEATURES].to_numpy()).all()
    terrain = pd.read_parquet(OUT/'cell_terrain.parquet')
    assert not terrain.duplicated(['gx','gy']).any()
    evidence = dict(passed=True,rows=n,complete=contract['complete'],missing=missing,
                    cells=len(terrain),dem_valid_cells=int(terrain.dsm_mean_m.notna().sum()),
                    checks=['finite features','year mapping','rain window monotonicity',
                            'positive coverage and nonnegative std','terrain keys unique','CHIRPS spatial masks stable across days and years'],
                    test_disclosure='all evaluation years already seen during EDA/earlier experiments')
    hashes = {}
    for rel in ['mekong/area_features.py','mekong/model_area.py','outputs/eda_v1/model_features.parquet',
                'outputs/eda_area_v2/model_features.parquet','outputs/eda_area_v2/model_complete.parquet']:
        with (ROOT/rel).open('rb') as handle:
            hashes[rel] = hashlib.file_digest(handle,'sha256').hexdigest()
    evidence['sha256'] = hashes
    (OUT/'verification.json').write_text(json.dumps(evidence,indent=2),encoding='utf-8')
    print(json.dumps(evidence,indent=2))

if __name__=='__main__':
    main()
