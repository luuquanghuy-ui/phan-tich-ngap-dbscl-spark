"""Independent post-download checks; does not certify physical label accuracy."""
import json
from pathlib import Path

import numpy as np
import pandas as pd
import rasterio
from pyproj import Transformer
from shapely.geometry import shape
from shapely import contains_xy

from .acquire import ROOT, dump


def run():
    base=ROOT/'data/covariates'
    inventory=json.loads((base/'download_inventory.json').read_text(encoding='utf-8'))
    comparison=json.loads((ROOT/'data/comparison/download_inventory.json').read_text(encoding='utf-8'))
    checks={'covariates_download_complete':inventory.get('complete',False),
            'comparison_download_complete':comparison.get('complete',False)}
    aoi=shape(json.loads((ROOT/'data/aoi/mekong_2020.geojson').read_text(encoding='utf-8'))['features'][0]['geometry'])
    grid=pd.read_parquet(ROOT/'outputs/analysis/grid_areas.parquet')
    grid=grid[grid.aoi_m2>=100000].copy()
    to_ll=Transformer.from_crs(6933,4326,always_xy=True)
    lon,lat=to_ll.transform((grid.gx.to_numpy()+.5)*1000,(grid.gy.to_numpy()+.5)*1000)
    retained=contains_xy(aoi,lon,lat)
    lon,lat=lon[retained],lat[retained]
    grid=grid.loc[retained].copy()
    coords=list(zip(lon,lat))
    rain=[];rain_complete={}
    for year in [2018,2020,2024,2025]:
        p=base/f'chirps/vietnam_delta_chirps_v2_daily_{year}.tif'
        if not p.exists():
            checks[f'chirps_{year}_exists']=False
            continue
        with rasterio.open(p) as src:
            a=src.read();valid=a!=src.nodata
            dates=list(src.descriptions)
            expected=pd.date_range(f'{year}-05-02',f'{year}-12-31').strftime('%Y-%m-%d').tolist()
            checks[f'chirps_{year}_244_dates']=dates==expected and src.count==244
            checks[f'chirps_{year}_grid']=src.crs.to_epsg()==4326 and np.allclose(src.res,[.05,.05],rtol=0,atol=1e-10)
            checks[f'chirps_{year}_values']=bool(np.isfinite(a[valid]).all() and (a[valid]>=0).all())
            # Only assess coverage here. Do not materialize features or infer
            # rainfall at a finer resolution than the provider grid.
            rows,cols=rasterio.transform.rowcol(src.transform,lon,lat)
            rows,cols=np.asarray(rows),np.asarray(cols)
            assert ((rows>=0)&(rows<src.height)&(cols>=0)&(cols<src.width)).all()
            at_cells=a[:,rows,cols]
            complete=(at_cells!=src.nodata).all(axis=0)
            rain_complete[str(year)]=complete
            rain.append({'year':year,'dates':src.count,'grid_centres_in_vietnam_delta':len(coords),
                         'grid_centres_with_complete_rainfall':int(complete.sum()),
                         'grid_centres_with_missing_rainfall':int((~complete).sum()),
                         'minimum_mm':float(a[valid].min()),'maximum_mm':float(a[valid].max())})
    dem_paths=list((base/'dem/vietnam_delta').glob('*.tif'))
    checks['twelve_dem_tiles']=len(dem_paths)==12
    dem_values=np.full(len(coords),np.nan)
    dem_extent_covered=np.zeros(len(coords),dtype=bool)
    # Read each clipped tile once. Sampling uses centres inside the AOI, so
    # partially intersecting boundary cells are not wrongly counted missing.
    for p in dem_paths:
        with rasterio.open(p) as src:
            hit=(lon>=src.bounds.left)&(lon<src.bounds.right)&(lat>src.bounds.bottom)&(lat<=src.bounds.top)
            indices=np.flatnonzero(hit)
            if not len(indices):continue
            dem_extent_covered[indices]=True
            rr,cc=rasterio.transform.rowcol(src.transform,lon[indices],lat[indices])
            values=src.read(1)[rr,cc]
            good=(values!=src.nodata)&np.isfinite(values)
            dem_values[indices[good]]=values[good]
    checks['dem_tile_extents_cover_vietnam_grid_centres']=bool(dem_extent_covered.all())
    missing_dem=~np.isfinite(dem_values)
    grid['dem_missing']=missing_dem
    annual=pd.read_parquet(ROOT/'outputs/analysis/annual_cells.parquet')
    annual=annual[(annual.flood_threshold==.01)&annual.qualifies]
    eligible_coverage=[]
    for (year,policy),group in annual.groupby(['year','policy']):
        if str(year) not in rain_complete:continue
        flags=grid[['gx','gy','dem_missing']].copy()
        flags['rain_missing']=~rain_complete[str(year)]
        joined=group[['gx','gy']].merge(flags,on=['gx','gy'],how='left',validate='one_to_one',indicator=True)
        assessed=joined['_merge']=='both'
        eligible_coverage.append({'year':str(year),'policy':policy,'eligible_gfm_cells':len(joined),
            'centres_in_aoi_assessed':int(assessed.sum()),
            'boundary_cell_centres_not_in_aoi':int((~assessed).sum()),
            'assessed_centres_missing_rain':int(joined.loc[assessed,'rain_missing'].sum()),
            'assessed_centres_missing_dem':int(joined.loc[assessed,'dem_missing'].sum())})
    result={'passed':all(checks.values()),'checks':{k:bool(v) for k,v in checks.items()},
            'rain_coverage':rain,'dem_grid_centres':len(coords),
            'eligible_gfm_centre_coverage':eligible_coverage,
            'dem_missing_grid_centres':int((~np.isfinite(dem_values)).sum()),
            'complete_covariate_coverage':not missing_dem.any() and all(x['grid_centres_with_missing_rainfall']==0 for x in rain),
            'dem_missing_locations':[{'longitude':float(x),'latitude':float(y)} for x,y in zip(lon[missing_dem],lat[missing_dem])],
            'scope':'Downloaded-file time axes, grid, value sanity and centre coverage; no training or flood accuracy evaluation',
            'field_ground_truth_available':False,
            'rain_missing_handling':'Keep NoData; no zero filling or unreported imputation',
            'dem_missing_handling':'Boundary pixel-centre mask may leave missing centre samples; keep missing, assess cell aggregates or exclude before training',
            'training_table_built':False,'model_trained':False}
    dump(base/'verification.json',result)
    print(json.dumps(result,indent=2),flush=True)
    if not result['passed']:raise RuntimeError('Covariate checks failed')


if __name__=='__main__':run()
