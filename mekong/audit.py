"""Dataset inventory, temporal provenance and independent native-pixel checks."""
import argparse
from collections import Counter
import hashlib
import json
import re
import time
from pathlib import Path
import numpy as np
import rasterio
from rasterio.mask import mask
from rasterio.warp import transform_geom
from .acquire import ROOT, asset_path, dump


def audit(sample=False):
    catalog=ROOT/('data/catalog/sample_items.json' if sample else 'data/catalog/selected_items.json')
    items=json.loads(catalog.read_text(encoding='utf-8'))
    out=ROOT/('outputs/pilot' if sample else 'outputs/analysis')
    versions=Counter();references={};risk=[];paths={}
    for item in items:
        date=item['properties']['datetime'][:10]
        versions[(date[:4],item['properties'].get('processing:version','unknown'))]+=1
        ref=item['assets']['reference_water_mask']['href']
        dates=re.findall(r'(20\d{6})T\d{6}',ref.rsplit('/',1)[-1])
        reference_end=dates[-1] if len(dates)>=2 else None
        entry=references.setdefault(ref,{'reference_end':reference_end,
            'epoch_inferred_from_filename':True,'scene_dates':[], 'future_scene_items':[]})
        entry['scene_dates'].append(date)
        if reference_end and reference_end>date.replace('-',''):
            risk.append(item['id']);entry['future_scene_items'].append(item['id'])
        for key in ['ensemble_flood_extent','exclusion_mask','advisory_flags','reference_water_mask']:
            p=asset_path(item['assets'][key]['href'])
            paths[str(p)]=key
    inventory=[]
    for filename,layer in paths.items():
        path=Path(filename)
        with rasterio.open(path) as src:
            if src.count!=1 or src.nodata!=255:raise AssertionError(f'Unexpected raster metadata: {path}')
            inventory.append({'file':path.name,'layer':layer,'bytes':path.stat().st_size,
               'width':src.width,'height':src.height,'count':src.count,
               'logical_band_bytes':src.width*src.height*np.dtype(src.dtypes[0]).itemsize,
               'sha256':hashlib.sha256(path.read_bytes()).hexdigest()})
    result={'selected_items':len(items),'unique_assets':len(paths),'disk_bytes':sum(x['bytes'] for x in inventory),
            'all_downloaded_raw_bytes':sum(p.stat().st_size for p in (ROOT/'data/raw').glob('*.tif')),
            'logical_full_tile_band_bytes':sum(x['logical_band_bytes'] for x in inventory),
            'note':'Logical full-tile bytes include pixels outside AOI and NoData; not unique physical observations.',
            'assets':inventory}
    dump(out/'dataset_inventory.json',result)
    dump(out/'data_audit.json',{'analysis_type':'retrospective','training_model':False,
        'processing_versions':[{'year':k[0],'version':k[1],'items':v} for k,v in versions.items()],
        'references':references,'items_with_reference_end_after_scene':risk,
        'interpretation':'Future reference epochs are reported, not hidden. These archived products cannot establish as-of-date predictive performance.',
        'independent_ground_truth_validation':False,
        'policies':'standard excludes NoData, exclusion and reference water; strict additionally requires advisory=0',
        'reference_codes':{'0':'non-reference water','1':'permanent water','2':'seasonal water','255':'nodata'}})
    dump(out/'leakage_review.json',{'scope':'Retrospective description only; no forecasting model is implemented',
        'training_test_leakage':'not_applicable_no_training_model',
        'future_reference_free':not bool(risk),
        'items_with_future_reference':len(risk),
        'as_of_date_predictive_evaluation':'not_established_and_not_permitted_by_this_audit',
        'independent_flood_truth_validated':False,
        'interpretation':'Implementation checks do not certify temporal independence, geophysical accuracy or scientific novelty.'})
    print('AUDIT_COMPLETE',len(items),'items',len(paths),'assets',result['disk_bytes'],'bytes',flush=True)
    return result


def independent_sample_check():
    """Independent whole-AOI masked-array calculation; not the block implementation."""
    from .raster import make_tasks, process_task
    item=json.loads((ROOT/'data/catalog/sample_items.json').read_text(encoding='utf-8'))[0]
    full=json.loads((ROOT/'data/aoi/mekong_2020.geojson').read_text(encoding='utf-8'))['features'][0]['geometry']
    # Explicit small fixed geographic rectangle, intersected with AOI; no result-driven selection.
    from shapely.geometry import shape,box,mapping
    aoi=mapping(shape(full).intersection(box(105.0,10.0,105.2,10.2)))
    if shape(aoi).is_empty:raise ValueError('Validation AOI empty')
    arrays={}
    for key in ['ensemble_flood_extent','exclusion_mask','advisory_flags','reference_water_mask']:
        with rasterio.open(asset_path(item['assets'][key]['href'])) as src:
            geom=transform_geom(4326,src.crs,aoi)
            values,_=mask(src,[geom],crop=True,filled=True,nodata=255)
            arrays[key]=values[0]
    f=arrays['ensemble_flood_extent'];e=arrays['exclusion_mask'];a=arrays['advisory_flags'];r=arrays['reference_water_mask']
    base=((f==0)|(f==1))&(e==0)&(r==0)&(a!=255)
    expected={}
    for policy,v in [('standard',base),('strict',base&(a==0))]:
        expected[policy]={'valid_pixels':int(np.sum(v)),'flood_pixels':int(np.sum(v&(f==1)))}
    tasks=make_tasks([item],aoi,ROOT,block=512)
    rows=process_task(tasks[0])
    actual={policy:{k:sum(x[k] for x in rows if x['policy']==policy) for k in ['valid_pixels','flood_pixels']} for policy in expected}
    assert actual==expected,(actual,expected)
    from .spatial import prepare_grid
    tasks[0]['grid']=prepare_grid(tasks[0]['scenes'][0]['ensemble_flood_extent'],aoi,ROOT,512)
    fast=process_task(tasks[0])
    fast_counts={policy:{k:sum(x[k] for x in fast if x['policy']==policy) for k in ['valid_pixels','flood_pixels']} for policy in expected}
    assert fast_counts==expected,(fast_counts,expected)
    dump(ROOT/'outputs/validation/independent_sample.json',{'passed':True,'method':'whole-ROI rasterio.mask vs block-based daily implementation',
        'bbox_wgs84':[105.,10.,105.2,10.2],'expected':expected,'actual':actual,'lookup_actual':fast_counts,
        'limitation':'Tests implementation counts, not external flood classification accuracy.'})
    print('INDEPENDENT_SAMPLE_CHECK',actual,flush=True)


if __name__=='__main__':
    p=argparse.ArgumentParser();p.add_argument('--sample',action='store_true');p.add_argument('--validate',action='store_true')
    args=p.parse_args()
    if args.validate:independent_sample_check()
    else:audit(args.sample)
