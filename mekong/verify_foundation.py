"""Verify a sealed foundation snapshot; --rehash optionally rereads raw assets."""
import argparse
import hashlib
import json
from pathlib import Path
from concurrent.futures import ThreadPoolExecutor

import pyarrow.parquet as pq

from .acquire import ROOT, dump
from .foundation import digest


def run(rehash=False):
    out=ROOT/'outputs/foundation'
    pointer=json.loads((out/'current_freeze.json').read_text(encoding='utf-8'))
    frozen=ROOT/pointer['path']
    rows=pq.read_table(frozen/'asset_manifest.parquet').to_pylist()
    seal=json.loads((frozen/'seal.json').read_text(encoding='utf-8'))['files']
    fingerprint=hashlib.sha256('\n'.join('{}:{}'.format(r['path'],r['sha256']) for r in rows).encode()).hexdigest()
    checks={
        'sealed_artifact_hashes_match':all(digest(frozen/p)==h for p,h in seal.items()),
        'asset_paths_unique':len(rows)==len({r['path'] for r in rows}),
        'manifest_fingerprint_matches':fingerprint==pointer['input_fingerprint_sha256'],
        'all_source_files_exist':all((ROOT/r['path']).is_file() for r in rows),
        'all_source_sizes_match':all((ROOT/r['path']).stat().st_size==r['bytes'] for r in rows),
        'gfm_asset_count':sum(r['dataset']=='GFM' for r in rows)==5020,
        'bad_noaa_response_excluded':sum(r['status']=='excluded_incomplete_time_axis' for r in rows)==1,
        'reference_mask_usage_not_mislabelled':all(r['observation_start'] is None and r['linked_scene_start'] is not None for r in rows if r['layer']=='reference_water_mask'),
        'retrospective_contract':not json.loads((frozen/'label_contract.json').read_text())['operational_as_of_date_claim_permitted']}
    if rehash:
        with ThreadPoolExecutor(max_workers=4) as pool:
            checks['fresh_raw_checksums_match']=all(pool.map(lambda r:digest(ROOT/r['path'])==r['sha256'],rows))
    result={'passed':all(checks.values()),'checks':checks,'asset_count':len(rows),
        'raw_rehashed_this_check':rehash,'raw_rehashed_during_initial_foundation_run':True,
        'scope':'Source inventory integrity only; not novelty, physical accuracy, temporal independence or model readiness'}
    dump(out/'integrity_check.json',result)
    print(json.dumps(result,indent=2),flush=True)
    if not result['passed']:raise RuntimeError('Foundation integrity check failed')


if __name__=='__main__':
    parser=argparse.ArgumentParser();parser.add_argument('--rehash',action='store_true')
    run(parser.parse_args().rehash)
