"""Download public covariates; retain provider files, exact URLs and checksums.

CHIRPS is a spatial subset served by NOAA ERDDAP, not a global-file download.
Copernicus GLO-30 is a DSM, not a bare-earth terrain survey.
No model training or independent ground-truth claim is made here.
"""
import hashlib
import gzip
import json
import math
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta, timezone
from pathlib import Path

import numpy as np
import rasterio
from rasterio.features import geometry_mask
from rasterio.mask import mask
from scipy.io import netcdf_file
from shapely.geometry import shape, box, mapping

from .acquire import ROOT, dump, session

BASE = ROOT / 'data/covariates'
ERDDAP = 'https://upwell.pfeg.noaa.gov/erddap'
DEM = 'https://copernicus-dem-30m.s3.eu-central-1.amazonaws.com'
CHC = 'https://data.chc.ucsb.edu/products/CHIRPS/v2.0/global_daily/tifs/p05'


def download(url, path):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    if not path.exists():
        part = path.with_suffix(path.suffix + '.part')
        with session().get(url, stream=True, timeout=(30, 240)) as response:
            response.raise_for_status()
            count = 0
            with part.open('wb') as f:
                for chunk in response.iter_content(1024 * 1024):
                    f.write(chunk)
                    count += len(chunk)
                    if count > 256 * 1024**2:
                        raise RuntimeError('Single asset exceeded 256 MiB safety bound')
            if response.headers.get('Content-Length'):
                assert count == int(response.headers['Content-Length'])
        part.replace(path)
    digest = hashlib.sha256()
    with path.open('rb') as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b''):
            digest.update(chunk)
    return {'url': url, 'path': path.relative_to(ROOT).as_posix(),
            'bytes': path.stat().st_size, 'sha256': digest.hexdigest()}


def chirps_year(year, geom):
    # 30 complete preceding days for the first June target; no same-day rainfall.
    first = datetime(year, 6, 1) - timedelta(days=30)
    last = datetime(year, 12, 31)
    west, south, east, north = geom.bounds
    query = (f'precip[({first:%Y-%m-%d}T00:00:00Z):1:({last:%Y-%m-%d}T00:00:00Z)]'
             f'[({south-.05:.5f}):1:({north+.05:.5f})]'
             f'[({west-.05:.5f}):1:({east+.05:.5f})]')
    raw = BASE / f'chirps/raw/chirps_v2_daily_bbox_{year}.nc'
    record = download(f'{ERDDAP}/griddap/chirps20GlobalDailyP05.nc?{query}', raw)
    with netcdf_file(raw, 'r', mmap=False) as ds:
        rain = ds.variables['precip'].data.copy().astype('float32')
        lat = ds.variables['latitude'].data.copy().astype('float64')
        lon = ds.variables['longitude'].data.copy().astype('float64')
        times = ds.variables['time'].data.copy().astype('float64')
        fill = getattr(ds.variables['precip'], '_FillValue', -9999.)
        units = ds.variables['time'].units.decode()
        assert units.startswith('seconds since 1970-01-01'), units
        assert ds.variables['precip'].units.decode() == 'mm/day'
    dates = [datetime.fromtimestamp(float(t), timezone.utc).strftime('%Y-%m-%d') for t in times]
    expected = [(first + timedelta(days=i)).strftime('%Y-%m-%d')
                for i in range((last-first).days+1)]
    if dates != expected:
        print('CHIRPS_MIRROR_GAP', year, 'FALLBACK_UCSB_DAILY', flush=True)
        dump(BASE/f'chirps/raw/rejected_noaa_{year}.json', {
            **record, 'reason':'Requested daily time axis not returned by mirror',
            'returned_dates':dates, 'excluded_from_derived_data':True})
        dates, rain, lat, lon, fill, source_files = chirps_direct(year, first, last, geom)
        record['excluded_mirror_response'] = True
        record['direct_source_files'] = source_files
        record['bytes'] += sum(x['bytes'] for x in source_files)
        assert dates == expected
    assert rain.shape == (len(dates), len(lat), len(lon))
    if lat[0] < lat[-1]:
        lat = lat[::-1]
        rain = rain[:, ::-1, :]
    assert np.all(np.diff(lon) > 0)
    # NOAA returns float32 geographic coordinates: median differences alone
    # accumulate rounding drift. Reconstruct the documented 0.05 degree grid.
    dx = dy = .05
    west_centre, north_centre = round(float(lon[0]), 3), round(float(lat[0]), 3)
    assert np.allclose(lon, west_centre+np.arange(len(lon))*dx, atol=2e-5, rtol=0)
    assert np.allclose(lat, north_centre-np.arange(len(lat))*dy, atol=2e-5, rtol=0)
    transform = rasterio.transform.from_origin(west_centre-dx/2, north_centre+dy/2, dx, dy)
    # Retain intersecting coarse cells, not only centre-in-AOI. Exact AOI must
    # still be applied when assigning rainfall to the Vietnamese analysis grid.
    inside = geometry_mask([mapping(geom)], rain.shape[1:], transform,
                           invert=True, all_touched=True)
    missing = (~np.isfinite(rain)) | (rain == fill) | (rain < 0)
    negative = int(((rain < 0) & (rain != fill)).sum())
    if negative:
        raise ValueError(f'Unexpected negative precipitation: {negative}')
    rain[missing | ~inside[None, :, :]] = -9999.
    target = BASE / f'chirps/vietnam_delta_chirps_v2_daily_{year}.tif'
    with rasterio.open(target, 'w', driver='GTiff', width=len(lon), height=len(lat),
                       count=len(dates), dtype='float32', crs='EPSG:4326',
                       transform=transform, nodata=-9999., compress='deflate',
                       predictor=3, tiled=True) as dst:
        dst.write(rain)
        for i, date in enumerate(dates, 1):
            dst.set_band_description(i, date)
            dst.update_tags(i, date=date, units='mm/day')
        dst.update_tags(source='UCSB CHIRPS v2.0 via NOAA ERDDAP',
                        spatial_mask='all_touched coarse cells; partial border cells retained',
                        interpretation='Retrospective final analysis, not as-of-date operational rainfall')
    valid = rain != -9999.
    per_day = valid.sum(axis=(1, 2))
    assert (per_day > 0).all()
    record.update({'year': year, 'dates': len(dates), 'first_date': dates[0],
                   'last_date': dates[-1], 'coarse_cells_intersecting_aoi': int(inside.sum()),
                   'missing_cell_days_inside_aoi': int((missing & inside[None]).sum()),
                   'min_mm': float(rain[valid].min()), 'max_mm': float(rain[valid].max()),
                   'derived_path': target.relative_to(ROOT).as_posix(),
                   'grid_resolution_degrees': [dx, dy]})
    print('CHIRPS_OK', year, len(dates), record['bytes'], flush=True)
    return record


def chirps_direct(year, first, last, geom):
    """Official daily gzip fallback when the NOAA mirror has missing years."""
    from rasterio.io import MemoryFile
    from rasterio.windows import from_bounds, Window
    dates = [first + timedelta(days=i) for i in range((last-first).days+1)]
    west, south, east, north = geom.bounds
    def fetch(date):
        name = f'chirps-v2.0.{date:%Y.%m.%d}.tif.gz'
        path = BASE/f'chirps/raw/ucsb_{year}'/name
        rec = download(f'{CHC}/{year}/{name}', path)
        with gzip.open(path,'rb') as zipped, MemoryFile(zipped.read()) as memory:
            with memory.open() as src:
                assert src.crs.to_epsg() == 4326 and src.count == 1
                w = from_bounds(west-.05,south-.05,east+.05,north+.05,src.transform)
                col,row = math.floor(w.col_off),math.floor(w.row_off)
                win = Window(col,row,math.ceil(w.col_off+w.width)-col,
                             math.ceil(w.row_off+w.height)-row)
                a = src.read(1,window=win).astype('float32')
                t = src.window_transform(win)
                lat = t.f+(np.arange(a.shape[0])+.5)*t.e
                lon = t.c+(np.arange(a.shape[1])+.5)*t.a
                fill = src.nodata if src.nodata is not None else -9999.
        return date.strftime('%Y-%m-%d'),a,lat,lon,fill,rec
    result = []
    failures = []
    with ThreadPoolExecutor(max_workers=8) as pool:
        futures = {pool.submit(fetch,date):date for date in dates}
        for future in as_completed(futures):
            try:
                result.append(future.result())
                if len(result)%20==0:
                    print('UCSB_DAILY',year,len(result),'/',len(dates),flush=True)
            except Exception as exc:
                failures.append(futures[future])
                print('UCSB_RETRY_AFTER_BATCH',futures[future].strftime('%Y-%m-%d'),repr(exc),flush=True)
    # Retry transient streaming failures after the simultaneous batch is done.
    for date in failures:
        result.append(fetch(date))
    result.sort(key=lambda x:x[0])
    first_result = result[0]
    assert all(np.array_equal(x[2],first_result[2]) and
               np.array_equal(x[3],first_result[3]) for x in result)
    return ([x[0] for x in result], np.stack([x[1] for x in result]),
            first_result[2],first_result[3],first_result[4],[x[5] for x in result])


def dem_tile(tile, geom):
    name = f'Copernicus_DSM_COG_10_N{tile[1]:02d}_00_E{tile[0]:03d}_00_DEM'
    raw = BASE / f'dem/raw/{name}.tif'
    record = download(f'{DEM}/{name}/{name}.tif', raw)
    with rasterio.open(raw) as src:
        assert src.crs.to_epsg() == 4326
        assert src.count == 1 and src.dtypes[0] == 'float32'
        clipped, transform = mask(src, [mapping(geom)], crop=True,
                                   nodata=-9999., all_touched=False)
        profile = src.profile.copy()
        profile.update(height=clipped.shape[1], width=clipped.shape[2],
                       transform=transform, nodata=-9999., compress='deflate', predictor=3)
    valid = clipped[0] != -9999.
    assert valid.any(), name
    assert np.isfinite(clipped[0][valid]).all()
    target = BASE / f'dem/vietnam_delta/{name}_VN.tif'
    target.parent.mkdir(parents=True, exist_ok=True)
    with rasterio.open(target, 'w', **profile) as dst:
        dst.write(clipped)
        dst.update_tags(source='Copernicus DEM GLO-30 Public via AWS',
                        type='DSM includes vegetation and buildings; not bare-earth DTM',
                        spatial_mask='Vietnam Mekong Delta polygon, pixel centre',
                        vertical_reference='EGM2008, metres')
    record.update({'valid_pixels_in_aoi': int(valid.sum()),
                   'min_m': float(clipped[0][valid].min()),
                   'max_m': float(clipped[0][valid].max()),
                   'derived_path': target.relative_to(ROOT).as_posix()})
    print('DEM_OK', tile, record['bytes'], flush=True)
    return record


def run():
    started = time.perf_counter()
    BASE.mkdir(parents=True, exist_ok=True)
    geom = shape(json.loads((ROOT/'data/aoi/mekong_2020.geojson').read_text(encoding='utf-8'))['features'][0]['geometry'])
    source_records = []
    for url, name in [
        (f'{ERDDAP}/info/chirps20GlobalDailyP05/index.json', 'chirps_noaa_metadata.json'),
        (f'{DEM}/readme.html', 'copernicus_dem_readme.html'),
        (f'{DEM}/tileList.txt', 'copernicus_dem_tileList.txt')]:
        source_records.append(download(url, BASE/'metadata'/name))
    available = (BASE/'metadata/copernicus_dem_tileList.txt').read_text()
    tiles = []
    west, south, east, north = geom.bounds
    for x in range(math.floor(west), math.ceil(east)):
        for y in range(math.floor(south), math.ceil(north)):
            if geom.intersection(box(x, y, x+1, y+1)).area > 1e-8:
                name = f'Copernicus_DSM_COG_10_N{y:02d}_00_E{x:03d}_00_DEM'
                if name not in available:
                    raise RuntimeError(f'No public DEM tile covering AOI: {name}')
                tiles.append((x,y))
    plan = {'years': [2018,2020,2024,2025], 'rain_start': '30 days before June 1',
            'rain_end': 'December 31', 'bbox': list(geom.bounds), 'dem_tiles': tiles,
            'rain_source': ERDDAP, 'dem_source': DEM, 'country_scope': 'Vietnam Mekong Delta',
            'fees': 'Public anonymous HTTPS; no account, API key or paid service used'}
    dump(BASE/'download_plan.json', plan)
    records = {'chirps': [], 'dem': [], 'metadata': source_records}
    errors = []
    # NOAA limited to two requests; primary daily fallback uses eight bounded
    # transfers with retry/backoff, only for a missing mirror year.
    with ThreadPoolExecutor(max_workers=2) as rain_pool, ThreadPoolExecutor(max_workers=2) as dem_pool:
        jobs = {rain_pool.submit(chirps_year,y,geom): ('chirps',y) for y in plan['years']}
        jobs.update({dem_pool.submit(dem_tile,t,geom): ('dem',t) for t in tiles})
        for future in as_completed(jobs):
            kind, key = jobs[future]
            try:
                records[kind].append(future.result())
            except Exception as exc:
                error = {'kind':kind, 'key':key, 'error':repr(exc)}
                errors.append(error)
                print('FAILED', error, flush=True)
            dump(BASE/'download_inventory.json', {'records':records, 'errors':errors})
    result = {'complete': not errors and len(records['chirps'])==4 and len(records['dem'])==len(tiles),
              'country_scope':'Vietnam Mekong Delta', 'records':records, 'errors':errors,
              'raw_download_bytes':sum(r['bytes'] for a in records.values() for r in a),
              'seconds':time.perf_counter()-started,
              'independent_field_labels_available':False,
              'limitations':[
                  'CHIRPS grid ~5 km; sharing with 1 km cells does not create 1 km rainfall observations.',
                  'CHIRPS final archived analysis is not proof of availability at historical prediction time.',
                  'Copernicus GLO-30 is DSM; low relief Delta elevation/slope requires sensitivity assessment.',
                  'No rain/terrain features have been joined to training rows and no model has been trained.',
                  'Existing GFM future-reference and ground-truth limitations remain unresolved.']}
    dump(BASE/'download_inventory.json', result)
    print('COVARIATES_COMPLETE', result['complete'], 'BYTES', result['raw_download_bytes'], flush=True)
    if not result['complete']:
        raise RuntimeError('Some covariate assets failed; see download_inventory.json')


if __name__ == '__main__':
    run()
