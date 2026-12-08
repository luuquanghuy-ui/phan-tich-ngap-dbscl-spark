"""Freeze a reproducible source inventory and an explicit retrospective label contract.

This is source governance, not EDA, feature engineering or model training.
"""
import hashlib
import json
import re
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import rasterio

from .acquire import ROOT, LAYERS, asset_path, dump

OUT=ROOT/'outputs/foundation'


def read(path):
    return json.loads((ROOT/path).read_text(encoding='utf-8'))


def digest(path):
    h=hashlib.sha256()
    with path.open('rb') as f:
        for block in iter(lambda:f.read(1024*1024),b''):h.update(block)
    return h.hexdigest()


def run():
    OUT.mkdir(parents=True,exist_ok=True)
    items=read('data/catalog/selected_items.json')
    prior=read('outputs/analysis/dataset_inventory.json')
    cov=read('data/covariates/download_inventory.json')
    comp=read('data/comparison/download_inventory.json')
    qa=read('data/covariates/verification.json')
    scope=read('outputs/analysis/country_scope.json')
    references=read('outputs/analysis/leakage_review.json')
    assert cov['complete'] and comp['complete'] and qa['passed'] and scope['passed']
    assert scope['country_iso3']=='VNM' and scope['province_count']==13
    expected={x['file']:x for x in prior['assets']}
    by_file={};links=defaultdict(list)
    for item in items:
        for layer in LAYERS:
            url=item['assets'][layer]['href'];path=asset_path(url)
            info=expected[path.name]
            relative=path.relative_to(ROOT).as_posix()
            by_file[relative]={'dataset':'GFM','role':'retrospective_product_label_and_quality',
                'path':relative,'url':url,'bytes':info['bytes'],'sha256':info['sha256'],
                'layer':layer,'license_id':'other: Copernicus CEMS conditions; not assumed CC-BY',
                'license_url':'https://global-flood.emergency.copernicus.eu/terms-of-service/',
                'provider_version':None,'observation_start':None,'observation_end':None,
                'original_download_timestamp':None,'status':'accepted_retrospective_source'}
            links[relative].append({'item_id':item['id'],'date':item['properties']['datetime'],
                'processing_datetime':item['properties'].get('processing:datetime'),
                'processing_version':item['properties'].get('processing:version')})
    assert len(by_file)==prior['unique_assets']

    def add(dataset,role,rec,license_id,license_url,status='accepted_source'):
        row={k:rec[k] for k in ['path','url','bytes','sha256']}
        row.update(dataset=dataset,role=role,license_id=license_id,license_url=license_url,
                   layer=None,provider_version=None,observation_start=None,observation_end=None,
                   original_download_timestamp=None,status=status)
        by_file[row['path']]=row
        return row

    for rec in cov['records']['chirps']:
        if rec.get('excluded_mirror_response'):
            rejected=read('data/covariates/chirps/raw/rejected_noaa_2018.json')
            add('CHIRPS','rejected_mirror_response',rejected,'Public domain per provider/NOAA metadata',
                'https://www.chc.ucsb.edu/data/chirps','excluded_incomplete_time_axis')
            source_files=rec['direct_source_files']
        else:source_files=[rec]
        for source in source_files:
            row=add('CHIRPS','rainfall_covariate_source',source,'Public domain per provider/NOAA metadata',
                'https://www.chc.ucsb.edu/data/chirps')
            row['provider_version']='v2.0 daily final archive'
            row['observation_start']=rec['first_date'] if source is rec else Path(source['path']).name[12:22].replace('.','-')
            row['observation_end']=rec['last_date'] if source is rec else row['observation_start']
    for rec in cov['records']['dem']:
        row=add('COP_DEM','surface_elevation_covariate_source',rec,'Copernicus GLO-30 free licence with attribution',
            'https://dataspace.copernicus.eu/explore-data/data-collections/copernicus-contributing-missions/collections-description/COP-DEM')
        row['provider_version']='GLO-30 Public AWS COG; tile release not established'
    for rec in comp['modis']:
        row=add('MODIS_VU','comparison_candidate_not_training_label',rec,'CC-BY-4.0','https://doi.org/10.17632/kpftzmsyyz.2')
        row['provider_version']='Mendeley dataset version 2'
        if rec.get('header_sidecar'):
            add('MODIS_VU','required_header_sidecar',rec['header_sidecar'],'CC-BY-4.0','https://doi.org/10.17632/kpftzmsyyz.2')
    for rec in comp['unosat']:
        add('UNOSAT','quarantined_comparison_source',rec,'CC-BY-NC-3.0 stated on published map',
            'https://unosat.org/products/2681','quarantined_duplicate_geometry_not_for_scoring')

    # Freeze both raw assets and the already generated covariate/AOI products.
    for p in list((ROOT/'data/covariates/chirps').glob('vietnam_delta_*.tif'))+list((ROOT/'data/covariates/dem/vietnam_delta').glob('*.tif')):
        rel=p.relative_to(ROOT).as_posix()
        by_file[rel]={'dataset':'CHIRPS_DERIVED' if 'chirps' in rel else 'COP_DEM_DERIVED',
            'role':'spatially_subset_covariate_not_feature_table','path':rel,'url':None,
            'bytes':p.stat().st_size,'sha256':None,'layer':None,'license_id':'inherits_source',
            'license_url':None,'provider_version':'local crop; see download_covariates.py',
            'observation_start':None,'observation_end':None,'original_download_timestamp':None,
            'status':'derived_source_not_training_table'}
    for name in ['data/aoi/mekong_2020.geojson','data/aoi/provinces_2020.geojson',
                 'data/source_metadata/boundary_gbHumanitarian.geojson','data/source_metadata/boundary_gbHumanitarian.json']:
        p=ROOT/name
        by_file[name]={'dataset':'BOUNDARY','role':'vietnam_aoi_and_source','path':name,'url':'https://data.humdata.org/dataset/cod-ab-vnm',
            'bytes':p.stat().st_size,'sha256':None,'layer':None,'license_id':'CC-BY-3.0-IGO',
            'license_url':'https://data.humdata.org/dataset/cod-ab-vnm','provider_version':'boundary represents 2020',
            'observation_start':None,'observation_end':None,'original_download_timestamp':None,'status':'accepted_reference'}

    def verify(row):
        row=dict(row);p=ROOT/row['path']
        assert p.exists() and p.stat().st_size==row['bytes'],row['path']
        actual=digest(p)
        if row['sha256']:assert actual==row['sha256'],f'Checksum mismatch: {p}'
        row['sha256']=actual
        row['filesystem_mtime_utc']=datetime.fromtimestamp(p.stat().st_mtime,timezone.utc).isoformat()
        row['raster_crs']=None;row['raster_resolution']=None;row['raster_nodata']=None
        row['width']=None;row['height']=None;row['bands']=None
        row.update(linked_scene_start=None,linked_scene_end=None,
                   reference_epoch_start=None,reference_epoch_end=None,
                   reference_epoch_inferred_from_filename=False)
        if p.suffix.lower() in ['.tif','.tiff']:
            with rasterio.open(p) as src:
                row.update(raster_crs=str(src.crs),raster_resolution=json.dumps(src.res),
                           raster_nodata=str(src.nodata),width=src.width,height=src.height,bands=src.count)
                assert src.crs is not None and src.count>0
        uses=links.get(row['path'],[])
        if uses:
            row['linked_scene_start']=min(x['date'] for x in uses)
            row['linked_scene_end']=max(x['date'] for x in uses)
            row['observation_start']=row['linked_scene_start']
            row['observation_end']=row['linked_scene_end']
            row['provider_version']='; '.join(sorted({x['processing_version'] or 'unknown' for x in uses}))
            if row['layer']=='reference_water_mask':
                row['observation_start']=row['observation_end']=None
                stamps=re.findall(r'(20\d{6})T\d{6}',p.name)
                if len(stamps)>=2:
                    row['reference_epoch_start']=stamps[0]
                    row['reference_epoch_end']=stamps[1]
                    row['reference_epoch_inferred_from_filename']=True
        return row

    rows=[]
    with ThreadPoolExecutor(max_workers=4) as pool:
        jobs=[pool.submit(verify,row) for row in by_file.values()]
        for n,future in enumerate(as_completed(jobs),1):
            rows.append(future.result())
            if n%500==0:print('FOUNDATION_HASHED',n,'/',len(jobs),flush=True)
    rows.sort(key=lambda x:x['path'])
    fingerprint=hashlib.sha256('\n'.join(f"{r['path']}:{r['sha256']}" for r in rows).encode()).hexdigest()
    frozen=OUT/f'freeze_{fingerprint[:12]}'
    if frozen.exists():
        print('FREEZE_ALREADY_EXISTS',frozen,flush=True)
        return
    frozen.mkdir()
    pq.write_table(pa.Table.from_pylist(rows),frozen/'asset_manifest.parquet',compression='zstd')
    dump(frozen/'gfm_item_asset_links.json',dict(links))
    snapshots={}
    for name in ['analysis_plan.json','outputs/analysis/run_metadata.json','outputs/analysis/data_audit.json',
                 'outputs/analysis/leakage_review.json','outputs/analysis/country_scope.json',
                 'data/covariates/download_inventory.json','data/covariates/verification.json',
                 'data/comparison/download_inventory.json','outputs/metadata_repairs.json',
                 'outputs/missing_assets.json','data/catalog/selected_items.json']:
        p=ROOT/name;target=frozen/'metadata'/name;target.parent.mkdir(parents=True,exist_ok=True)
        target.write_bytes(p.read_bytes());snapshots[name]=digest(target)
    totals={}
    for row in rows:
        a=totals.setdefault(row['dataset'],{'files':0,'bytes':0})
        a['files']+=1;a['bytes']+=row['bytes']
    spec={'spec_version':'retrospective_label_v1','country_scope':'Vietnam Mekong Delta',
        'years':[2018,2020,2024,2025],'months':[6,7,8,9,10,11,12],
        'observation_unit':'1 km EPSG:6933 cell and UTC date; per-policy tables kept separate',
        'same_day_rule':'OR union of valid pixels within each native tile; not a single overpass instant',
        'minimum_aoi_area_m2':100000,'minimum_valid_coverage':.5,
        'label_positive_if_flood_fraction_at_least':.01,
        'label_negative_if':'valid observation and flood fraction <0.01; not missing observations',
        'label_missing_if':'No valid denominator, inadequate coverage or excluded observation',
        'sensitivity_label_thresholds':[.05,.10],
        'primary_target_policy':'strict product-derived proxy for a fixed common evaluation; not field truth',
        'training_policies':['standard','strict'],
        'standard':'flood in {0,1}, exclusion=0, reference=0, advisory !=255',
        'strict':'standard and advisory=0',
        'ranking_min_days':10,'ranking_min_days_is_not_daily_label_requirement':True,
        'rain_history_cutoff':'D-1 UTC; example 7 day window is [D-7,D-1]',
        'rain_daily_support':'UTC-labelled estimates disaggregated from pentad totals; not daily gauge truth',
        'rain_feature_preference':'7/14/30 day totals as primary candidates; 3 day and wet-day/extreme features require sensitivity review',
        'feature_allowlist_pending_eda':True,
        'forbidden_predictors':['same_day_GFM_flood_area','same_day_GFM_flood_fraction',
            'annual_GFM_flood_frequency','label','split','GFM_quality_layers_used_to_create_labels'],
        'forecast_horizon':None,'operational_as_of_date_claim_permitted':False,
        'model_training_performed':False,'external_ground_truth':False,
        'temporal_split_proposal_not_executed':{'train':[2018,2020],'validation':[2024],'test':[2025]},
        'test_blinded_from_prior_analysis':False,
        'model_protocol_freeze_pending_eda':True}
    dump(frozen/'label_contract.json',spec)
    summary={'source_inventory_verified':True,'input_fingerprint_sha256':fingerprint,
        'verified_at_utc':datetime.now(timezone.utc).isoformat(),'files':len(rows),'dataset_totals':totals,
        'snapshot_hashes':snapshots,'gfm_items':len(items),'rain_days':sum(r['dates'] for r in cov['records']['chirps']),
        'gfm_future_reference_items':references['items_with_future_reference'],
        'original_download_timestamps':'Not recorded per asset; filesystem mtime is not treated as download timestamp',
        'phase_02_technical_preparation_allowed':True,
        'model_training_ready':False,'scientific_novelty_confirmed':False,
        'publication_rights_review_complete':False,
        'pending':['Afifi full text not accessible; do not claim full-text review',
            'Broader novelty verification remains open; no universal no-overlap claim',
            'Check final attribution notices and any redistribution packaging against the retained provider terms before publication',
            'EDA, joins, missing-value decisions, model feature table and split manifest not implemented',
            'No independent field flood labels; no operational forecasting claim']}
    dump(frozen/'summary.json',summary)
    dump(OUT/'current_freeze.json',{'path':frozen.relative_to(ROOT).as_posix(),
        'input_fingerprint_sha256':fingerprint,'summary':summary})
    print('FOUNDATION_FREEZE_COMPLETE',frozen,'FILES',len(rows),flush=True)


if __name__=='__main__':run()
