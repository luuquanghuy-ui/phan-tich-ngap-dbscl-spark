import hashlib
import json
import time
import threading
from concurrent.futures import ThreadPoolExecutor, as_completed, wait, FIRST_COMPLETED
from datetime import datetime, timezone
from pathlib import Path
import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry
from shapely.geometry import shape, mapping
from shapely.ops import unary_union

ROOT = Path(__file__).resolve().parents[1]
PROVINCES = ['Long An', 'Dong Thap', 'An Giang', 'Tien Giang', 'Vinh Long',
             'Ben Tre', 'Kien Giang', 'Can Tho city', 'Hau Giang', 'Tra Vinh',
             'Soc Trang', 'Bac Lieu', 'Ca Mau']
LAYERS = ['ensemble_flood_extent', 'exclusion_mask', 'advisory_flags', 'reference_water_mask']


def session():
    s = requests.Session()
    s.headers['User-Agent'] = 'UIT-Mekong-course-project/0.1 (public data research)'
    s.mount('https://', HTTPAdapter(max_retries=Retry(total=4, backoff_factor=1,
            status_forcelist=[429, 500, 502, 503, 504], allowed_methods=['GET', 'HEAD'])))
    return s


def dump(path, obj):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(obj, ensure_ascii=False, indent=2), encoding='utf-8')


def setup():
    source = ROOT / 'data/source_metadata/boundary_gbHumanitarian.geojson'
    doc = json.loads(source.read_text(encoding='utf-8'))
    features = [f for f in doc['features'] if f['properties']['shapeName'] in PROVINCES]
    assert len(features) == 13, 'Must match all 13 historical provinces'
    assert all(f['properties']['shapeGroup']=='VNM' for f in features), 'AOI must contain Vietnam units only'
    geom = unary_union([shape(f['geometry']) for f in features])
    assert geom.is_valid
    dump(ROOT / 'data/aoi/provinces_2020.geojson', {'type': 'FeatureCollection', 'features': features})
    dump(ROOT / 'data/aoi/mekong_2020.geojson', {'type': 'FeatureCollection', 'features': [{
        'type': 'Feature', 'properties': {'name': 'Vietnam Mekong Delta',
        'country_iso3':'VNM', 'boundary_year': 2020, 'source': 'Government of Viet Nam / HDX via geoBoundaries gbHumanitarian',
        'license': 'CC BY 3.0 IGO', 'province_names': PROVINCES}, 'geometry': mapping(geom)}]})
    print('AOI', geom.bounds, 'provinces', len(features), flush=True)
    return geom


def catalog(years):
    geom = setup()
    s = session()
    all_items = {}
    stats = []
    for year in years:
        cache = ROOT / f'data/catalog/{year}.json'
        if cache.exists():
            items = json.loads(cache.read_text(encoding='utf-8'))['items']
        else:
            url = 'https://stac.eodc.eu/api/v1/collections/GFM/items'
            params = {'bbox': ','.join(map(str, geom.bounds)), 'limit': 1000,
                      'datetime': f'{year}-06-01T00:00:00Z/{year}-12-31T23:59:59Z'}
            items = []
            visited = set()
            while url:
                r = s.get(url, params=params, timeout=120)
                r.raise_for_status()
                if r.url in visited:
                    raise RuntimeError('STAC pagination loop')
                visited.add(r.url)
                body = r.json()
                items.extend(body['features'])
                nxt = next((x for x in body.get('links', []) if x['rel'] == 'next'), None)
                if nxt and nxt.get('method', 'GET') != 'GET':
                    raise RuntimeError('Unexpected STAC pagination method')
                url = nxt['href'] if nxt else None
                params = None
                print('catalog', year, len(items), flush=True)
            items = list({f['id']: f for f in items}.values())
            dump(cache, {'queried_at': datetime.now(timezone.utc).isoformat(),
                 'bbox': list(geom.bounds), 'time_months': [6, 12], 'items': items})
        keep = [f for f in items if shape(f['geometry']).intersects(geom)]
        stats.append({'year': year, 'bbox_items': len(items), 'aoi_footprint_items': len(keep),
                      'dates': len({f['properties']['datetime'][:10] for f in keep})})
        all_items.update({f['id']: f for f in keep})
    dump(ROOT / 'data/catalog/items.json', list(all_items.values()))
    dump(ROOT / 'outputs/catalog_summary.json', stats)
    print(stats, flush=True)
    return list(all_items.values())


def asset_path(url):
    return ROOT / 'data/raw' / (hashlib.sha256(url.encode()).hexdigest()[:12] + '_' + url.rsplit('/', 1)[-1])


def download(items, workers=3, max_gb=25, layers=None):
    unique = {}
    for item in items:
        for layer in (layers or LAYERS):
            if layer not in item['assets']:
                raise ValueError(f'Missing required layer {layer} in {item["id"]}')
            url = item['assets'][layer]['href']
            unique[url] = layer
    dest = ROOT / 'data/raw'
    dest.mkdir(parents=True, exist_ok=True)
    budget = int(max_gb * 1024**3)
    existing = sum(p.stat().st_size for p in dest.glob('*.tif'))
    if existing > budget:
        raise RuntimeError('Existing raw data already exceed configured storage budget')
    local=threading.local()

    def get(url):
        path = asset_path(url)
        if path.exists():
            # Validate actual cached files; do not silently accept interrupted downloads.
            with path.open('rb') as f:
                if f.read(2) not in [b'II', b'MM']:
                    raise ValueError(f'Invalid TIFF {path}')
            return {'url': url, 'layer': unique[url], 'path': str(path),
                    'bytes': path.stat().st_size, 'status': 'cached'}
        if not hasattr(local,'session'):local.session=session()
        r = local.session.get(url, stream=True, timeout=(20, 180))
        r.raise_for_status()
        temp = path.with_suffix('.part')
        try:
            with temp.open('wb') as f:
                for block in r.iter_content(1024**2):
                    f.write(block)
            with temp.open('rb') as f:
                if f.read(2) not in [b'II', b'MM']:
                    raise ValueError(f'Non-TIFF response from {url}')
            digest = hashlib.sha256(temp.read_bytes()).hexdigest()
            temp.replace(path)
            return {'url': url, 'layer': unique[url], 'path': str(path),
                    'bytes': path.stat().st_size, 'sha256': digest, 'status': 'downloaded'}
        finally:
            r.close()

    manifest = ROOT / 'data/download_manifest.jsonl'
    # Schedule a bounded wave, measure actual bytes, and only then schedule the next wave.
    urls = list(unique)
    errors = []
    iterator=iter(urls)
    completed=0
    with ThreadPoolExecutor(max_workers=workers) as pool:
        futures={pool.submit(get,u):u for u in [next(iterator,None) for _ in range(workers)] if u}
        while futures:
            done,_=wait(futures,return_when=FIRST_COMPLETED)
            for f in done:
                url=futures.pop(f)
                try:
                    row = f.result()
                    if row['status'] == 'downloaded':
                        existing += row['bytes']
                except Exception as e:
                    row = {'url': url, 'status': 'error', 'error': str(e)}
                    errors.append(row)
                with manifest.open('a', encoding='utf-8') as out:
                    out.write(json.dumps(row, ensure_ascii=False) + '\n')
                completed+=1
                if completed%60==0:
                    print(f'download {completed}/{len(urls)} storage={existing/1024**3:.3f}GiB errors={len(errors)}',flush=True)
                if existing>=budget:
                    raise RuntimeError('Storage budget reached; explicit larger --max-gb required')
                nxt=next(iterator,None)
                if nxt:futures[pool.submit(get,nxt)]=nxt
    if errors:
        dump(ROOT / 'outputs/download_errors.json', errors)
        raise RuntimeError(f'{len(errors)} assets failed; rerun resumes successful downloads')
    print('DOWNLOAD_COMPLETE', len(urls), existing, flush=True)


def screen(items):
    """Exact pixel check, no overview/downsampling-based negative decisions."""
    import numpy as np
    import rasterio
    from rasterio.features import geometry_mask, geometry_window
    from rasterio.warp import transform_geom
    from rasterio.windows import Window
    aoi = json.loads((ROOT/'data/aoi/mekong_2020.geojson').read_text(encoding='utf-8'))['features'][0]['geometry']
    from .spatial import prepare_grid
    grids={}
    for item in items:
        tile=item['properties']['Equi7Tile']
        if tile not in grids:
            grids[tile]=prepare_grid(asset_path(item['assets']['ensemble_flood_extent']['href']),aoi,ROOT)
            print('screen grid ready',tile,flush=True)
    cache_file=ROOT/'data/catalog/screen_cache.jsonl'
    cache={}
    if cache_file.exists():
        for line in cache_file.read_text(encoding='utf-8').splitlines():
            try:
                obj=json.loads(line);cache[obj['key']]=obj['valid']
            except json.JSONDecodeError:pass
    def check(item):
        path=asset_path(item['assets']['ensemble_flood_extent']['href'])
        grid=grids[item['properties']['Equi7Tile']]
        stat=path.stat()
        key=f'{path.name}:{stat.st_size}:{stat.st_mtime_ns}:{Path(grid["path"]).name}'
        if key in cache:return item,key,cache[key]
        with rasterio.open(path) as src,rasterio.open(grid['path']) as mask_src:
            if src.transform!=mask_src.transform or src.crs!=mask_src.crs:raise ValueError('Screen grid mismatch')
            good=False
            for block in grid['blocks']:
                win=Window(*block['window']);arr=src.read(1,window=win)
                valid=(arr==0)|(arr==1)
                if not valid.any():continue
                if np.any(valid & (mask_src.read(1,window=win)>0)):good=True;break
            return item,key,good
    accepted,rejected=[],[]
    with ThreadPoolExecutor(max_workers=8) as pool:
        for i,(item,key,good) in enumerate(pool.map(check,items)):
            if good:accepted.append(item)
            else:rejected.append(item['id'])
            if key not in cache:
                with cache_file.open('a',encoding='utf-8') as f:f.write(json.dumps({'key':key,'valid':good})+'\n')
            if i%100==0:print('screen',i,'accepted',len(accepted),flush=True)
    dump(ROOT/'data/catalog/selected_items.json',accepted)
    dump(ROOT/'outputs/screening.json',{'input':len(items),'accepted':len(accepted),'nodata_in_aoi':rejected})
    return accepted


def complete_assets(items):
    """Recover only verified provider files; otherwise record complete-case exclusions."""
    import copy
    good=[];excluded=[]
    repair_file=ROOT/'outputs/metadata_repairs.json'
    repairs=json.loads(repair_file.read_text(encoding='utf-8')) if repair_file.exists() else []
    s=session()
    for source in items:
        item=copy.deepcopy(source)
        missing=[layer for layer in LAYERS if layer not in item['assets']]
        if missing==['exclusion_mask']:
            original=item['assets']['ensemble_flood_extent']['href']
            candidate=original.replace('/flood_extent/','/exlusion_mask/').replace('/ENSEMBLE_FLOOD_','/ENSEMBLE_EXCLAYER_')
            response=s.head(candidate,timeout=45)
            if response.ok:
                asset=copy.deepcopy(item['assets']['ensemble_flood_extent'])
                asset.update(href=candidate,title='exclusion_mask',description='Verified provider exclusion asset missing from original STAC item')
                item['assets']['exclusion_mask']=asset
                repairs.append({'item':item['id'],'layer':'exclusion_mask','url':candidate,
                  'verification':'HTTP HEAD success; raster class/grid validation is enforced during processing'})
                missing=[]
        for layer,asset in list(item['assets'].items()):
            if '*' in asset.get('href','') and layer=='advisory_flags':
                candidate=item['assets']['ensemble_flood_extent']['href'].replace('/flood_extent/','/advisory_flags/').replace('/ENSEMBLE_FLOOD_','/ADVFLAG_')
                if s.head(candidate,timeout=45).ok:
                    item['assets'][layer]['href']=candidate
                    repairs.append({'item':item['id'],'layer':layer,'url':candidate,
                        'original_url':asset.get('href'),'verification':'Literal wildcard URL replaced by verified same-acquisition provider filename'})
                else:missing.append(layer+' (unresolved wildcard URL)')
        if missing:excluded.append({'item':item['id'],'missing_layers':missing})
        else:good.append(item)
    repairs=list({(x['item'],x['layer']):x for x in repairs}.values())
    dump(ROOT/'outputs/metadata_repairs.json',repairs)
    dump(ROOT/'outputs/missing_assets.json',excluded)
    dump(ROOT/'data/catalog/selected_items.json',good)
    path=ROOT/'outputs/screening.json'
    summary=json.loads(path.read_text(encoding='utf-8'))
    summary.setdefault('valid_pixel_items',summary['accepted'])
    summary['accepted']=len(good)
    summary['missing_required_layers']=len(excluded)
    summary['recovered_metadata_assets']=len(repairs)
    dump(path,summary)
    print('COMPLETE_CASES',len(good),'missing',len(excluded),'repaired',len(repairs),flush=True)
    return good


if __name__ == '__main__':
    import argparse
    parser = argparse.ArgumentParser()
    parser.add_argument('command', choices=['catalog', 'download', 'sample', 'screen'])
    parser.add_argument('--years', nargs='+', type=int, default=[2018, 2020, 2024, 2025])
    parser.add_argument('--workers', type=int, default=3)
    parser.add_argument('--max-gb', type=float, default=25)
    args = parser.parse_args()
    if args.command == 'catalog':
        catalog(args.years)
    elif args.command == 'sample':
        setup()
        item = json.loads((ROOT.parent / 'data/gfm_samples/ENSEMBLE_FLOOD_20201016T224513_VV_AS020M_E054N006T3_stac.json').read_text(encoding='utf-8'))
        dump(ROOT / 'data/catalog/sample_items.json', [item])
        download([item], args.workers, args.max_gb)
    elif args.command == 'screen':
        items=json.loads((ROOT/'data/catalog/items.json').read_text(encoding='utf-8'))
        screen(items)
    else:
        items = json.loads((ROOT / 'data/catalog/items.json').read_text(encoding='utf-8'))
        download(items, args.workers, args.max_gb, ['ensemble_flood_extent'])
        items=screen(items)
        items=complete_assets(items)
        download(items, args.workers, args.max_gb)
