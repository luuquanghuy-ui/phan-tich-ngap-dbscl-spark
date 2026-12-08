import json
from pathlib import Path
import numpy as np
import pandas as pd
import pyarrow.parquet as pq
from .acquire import ROOT,dump


def verify():
    out=ROOT/'outputs/analysis'
    meta=json.loads((out/'run_metadata.json').read_text(encoding='utf-8'))
    inv=json.loads((out/'dataset_inventory.json').read_text(encoding='utf-8'))
    screening=json.loads((ROOT/'outputs/screening.json').read_text(encoding='utf-8'))
    checks={}
    checks['selected_catalog_matches_inventory']=inv['selected_items']==screening['accepted']
    checks['daily_rows_match_run']=pq.read_metadata(out/'daily_cells.parquet').num_rows==meta['daily_cell_rows']
    checks['flood_area_not_greater_than_valid']=True
    checks['pixel_counts_and_date_fields']=True
    for b in pq.ParquetFile(out/'daily_cells.parquet').iter_batches(batch_size=65536,
           columns=['date','year','valid_pixels','flood_pixels','valid_m2','flood_m2']):
        df=b.to_pandas()
        checks['flood_area_not_greater_than_valid'] &= bool(((df.flood_m2>=0)&(df.flood_m2<=df.valid_m2+1e-5)).all())
        checks['pixel_counts_and_date_fields'] &= bool(((df.flood_pixels>=0)&(df.flood_pixels<=df.valid_pixels)&
          (df.valid_pixels>0)&(df.date.str[:4]==df.year)).all())
    annual=pd.read_parquet(out/'annual_cells.parquet')
    checks['annual_rows_match_run']=len(annual)==meta['annual_rows']
    checks['annual_keys_unique']=not annual.duplicated(['year','policy','gx','gy','flood_threshold']).any()
    checks['days_in_bounds']=bool(((annual.flood_days>=0)&(annual.flood_days<=annual.valid_days)).all())
    checks['qualification_matches_config']=bool((annual.qualifies==(annual.valid_days>=meta['min_days'])).all())
    checks['rates_in_bounds']=all(bool(annual[c].dropna().between(0,1).all()) for c in ['day_occurrence','pixel_observation_occurrence'])
    checks['missing_denominator_not_zero_rate']=bool(annual.loc[annual.valid_days==0,'day_occurrence'].isna().all())
    keys=['year','gx','gy','flood_threshold']
    strict=annual[annual.policy=='strict'][keys+['valid_days']]
    standard=annual[annual.policy=='standard'][keys+['valid_days']]
    paired=strict.merge(standard,on=keys,how='left',suffixes=('_strict','_standard'),validate='one_to_one')
    checks['strict_observation_days_subset_standard']=bool((paired.valid_days_strict<=paired.valid_days_standard).all())
    validation=json.loads((ROOT/'outputs/validation/independent_sample.json').read_text(encoding='utf-8'))
    checks['independent_count_check']=validation['passed'] and validation['actual']==validation['expected']
    benchmark=pd.read_csv(ROOT/'outputs/validation/benchmark_runs.csv')
    checks['benchmark_repeats_and_matching']=bool(benchmark.matching.all()) and benchmark.groupby(['workload','mode']).size().min()>=3
    checks['benchmark_workloads_and_modes']=set(benchmark.workload)=={'small_roi','native_tile'} and set(benchmark['mode'])=={'serial','spark_p1','spark_p2','spark_p4'}
    checks['viewer_and_report_present']=(out/'viewer.html').exists() and (out/'BAO_CAO_KET_QUA.md').exists()
    checks['vietnam_delta_scope']=False
    if (out/'country_scope.json').exists():
        country=json.loads((out/'country_scope.json').read_text(encoding='utf-8'))
        checks['vietnam_delta_scope']=country['passed'] and country['country_iso3']=='VNM' and country['province_count']==13
    result={'passed':all(checks.values()),'checks':{k:bool(v) for k,v in checks.items()},
            'scope':'implementation and data consistency; not independent flood truth or proof of novelty'}
    dump(out/'verification.json',result)
    print(json.dumps(result,indent=2),flush=True)
    if not result['passed']:raise AssertionError('Verification failed')


if __name__=='__main__':verify()
