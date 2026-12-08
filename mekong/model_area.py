"""Model comparison on identical complete-case observations for centre and area features."""
import argparse
from pathlib import Path
import pyarrow as pa
import pyarrow.parquet as pq
import pandas as pd
import numpy as np
from mekong import model_final as experiment
from mekong.area_features import OUT as AREA, FEATURES

ROOT = Path(__file__).resolve().parents[1]
COMMON = AREA/'comparison_complete.parquet'


def build_common():
    old = pq.ParquetFile(ROOT/'outputs/eda_v1/model_features.parquet')
    new = pq.ParquetFile(AREA/'model_features.parquet')
    # Both inputs preserve the same original ordering, regardless of row group size.
    old_iter = old.iter_batches(batch_size=100000)
    writer = None
    counts = {}
    try:
        for batch in new.iter_batches(batch_size=100000):
            frame = batch.to_pandas()
            original = next(old_iter).to_pandas()
            pd.testing.assert_frame_equal(frame[['gx','gy','date','policy','label']],
                                          original[['gx','gy','date','policy','label']])
            for col in ['dsm_center_m','rain7_mm','rain14_mm','rain30_mm']:
                frame['old_'+col] = original[col].to_numpy()
            old_features = ['old_dsm_center_m','old_rain7_mm','old_rain14_mm','old_rain30_mm']
            take = frame[FEATURES+old_features].notna().all(axis=1)
            frame = frame.loc[take]
            assert np.isfinite(frame[FEATURES+old_features].to_numpy()).all()
            for key,n in frame.groupby(['split','policy']).size().items():
                name = '_'.join(key)
                counts[name] = counts.get(name,0)+int(n)
            tab = pa.Table.from_pandas(frame,preserve_index=False)
            if writer is None:
                writer = pq.ParquetWriter(COMMON.with_suffix('.tmp'),tab.schema,compression='zstd')
            writer.write_table(tab)
    finally:
        if writer:
            writer.close()
    assert next(old_iter,None) is None
    COMMON.with_suffix('.tmp').replace(COMMON)
    experiment.OUT = AREA
    experiment.save('comparison_cohort',counts)


def configure():
    experiment.OUT = ROOT/'outputs/model_area_v2'
    experiment.FULL = FEATURES
    season = ['season_sin','season_cos']
    experiment.GROUPS = {
        'constant':[],
        'season':season,
        'old_full':season+['old_dsm_center_m','old_rain7_mm','old_rain14_mm','old_rain30_mm'],
        'new_terrain_old_rain':season+['dsm_mean_m','dsm_std_m','old_rain7_mm','old_rain14_mm','old_rain30_mm'],
        'new_full':FEATURES,
        'forest':FEATURES,
        'gbt':FEATURES,
    }


if __name__=='__main__':
    p = argparse.ArgumentParser()
    p.add_argument('--master')
    p.add_argument('--source')
    p.add_argument('--build',action='store_true')
    args = p.parse_args()
    if args.build:
        build_common()
    else:
        if not args.master or not args.source:
            p.error('--master and --source required for training')
        configure()
        experiment.run(args.master,args.source)
