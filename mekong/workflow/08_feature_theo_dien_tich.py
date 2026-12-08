
RUN_OUT=globals().get('RUN_DIR',OUT)
CENTER_OUT=RUN_OUT/'features_center'
AREA_OUT=RUN_OUT/'features_area'
spark.catalog.clearCache()

from mekong import eda_features
# build() gốc giữ cách lấy tâm làm đối chứng và tạo nhãn từ daily_cells vừa ghi.
# Mã đầy đủ nằm trong mekong/eda_features.py.
eda_features.SOURCE=RUN_OUT
eda_features.OUT=CENTER_OUT
eda_features.build()

"""Area-based covariates on a shared EPSG:6933 analysis grid.

Source rasters retain their native pixels. Polygon/pixel intersections are measured
in EPSG:6933; clipped DSM rasters are avoided so AOI-edge pixels remain available.
"""
from pathlib import Path
import json
import hashlib
import time

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import rasterio
from pyproj import Transformer
import shapely
from shapely.geometry import shape, mapping, box
from shapely.ops import transform
from exactextract import exact_extract
from exactextract.feature import JSONFeatureSource
from exactextract.raster import RasterioRasterSource
from scipy.sparse import csr_matrix

ROOT = Path(__file__).resolve().parents[2]
OUT = ROOT/'outputs/eda_area_v2'
COV = ROOT/'data/covariates'
YEARS = {2018:'train',2020:'validation',2024:'primary',2025:'transfer'}
FEATURES = ['season_sin','season_cos','dsm_mean_m','dsm_std_m','rain7_mm','rain14_mm','rain30_mm']
TO_M = Transformer.from_crs(4326,6933,always_xy=True)
TO_LL = Transformer.from_crs(6933,4326,always_xy=True)
MIN_COVERAGE = .95


def write_json(name, value):
    path = OUT/(name+'.json')
    tmp = path.with_suffix('.tmp')
    tmp.write_text(json.dumps(value,indent=2,ensure_ascii=False,allow_nan=False),encoding='utf-8')
    tmp.replace(path)


# Tạo đa giác phần ô thuộc AOI, dùng diện tích của lượt xử lý vừa chạy.
def cells_and_shapes():
    cells = pd.read_parquet(RUN_OUT/'grid_areas.parquet')
    assert not cells.duplicated(['gx','gy']).any()
    doc = json.loads((ROOT/'data/aoi/mekong_2020.geojson').read_text(encoding='utf-8'))
    boundary = transform(TO_M.transform,shape(doc['features'][0]['geometry']))
    shapely.prepare(boundary)
    polygons = []
    for i,r in enumerate(cells.itertuples()):
        cell = box(r.gx*1000,r.gy*1000,(r.gx+1)*1000,(r.gy+1)*1000)
        polygons.append(cell if boundary.covers(cell) else cell.intersection(boundary))
        if i%5000==0:
            print('AOI cells',i,flush=True)
    area = np.array([p.area for p in polygons])
    np.testing.assert_allclose(area,cells.aoi_m2,rtol=1e-8,atol=.01)
    return cells, polygons, area


# Ánh xạ pixel nguồn vào ô 1 km bằng diện tích giao trên EPSG:6933.
def pixel_weights(src, polygons):
    """Return sparse cell-to-pixel physical intersection areas."""
    assert src.crs.to_epsg()==4326
    assert src.transform.b==src.transform.d==0
    footprint = box(*src.bounds)
    features = []
    source_bounds = transform(TO_M.transform,footprint)
    for i,p in enumerate(polygons):
        if not p.intersects(source_bounds):
            continue
        ll = transform(TO_LL.transform,p)
        if ll.intersects(footprint):
            features.append({'type':'Feature','properties':{'cell':i},'geometry':mapping(ll)})
    collection = JSONFeatureSource(features,srs_wkt=src.crs.to_wkt())
    print('Extract candidates',Path(src.name).name,len(features),flush=True)
    records = exact_extract(RasterioRasterSource(src),collection,['cell_id','coverage'],
                            include_cols=['cell'])
    row_ids, pixel_ids, areas = [],[],[]
    print('Extract records',len(records),flush=True)
    for number,record in enumerate(records):
        props = record['properties']
        i = props['cell']
        pix = np.asarray(props['cell_id'],dtype='int64')
        if not len(pix):
            continue
        rr,cc = np.divmod(pix,src.width)
        left = src.transform.c + cc*src.transform.a
        right = left + src.transform.a
        top = src.transform.f + rr*src.transform.e
        bottom = top + src.transform.e
        x0,y0 = TO_M.transform(left,bottom)
        x1,y1 = TO_M.transform(right,top)
        weights = (np.asarray(x1)-x0)*(np.asarray(y1)-y0)
        partial = np.asarray(props['coverage']) < 1-1e-12
        if partial.any():
            rectangles = shapely.box(np.asarray(x0)[partial],np.asarray(y0)[partial],
                                     np.asarray(x1)[partial],np.asarray(y1)[partial])
            weights[partial] = shapely.area(shapely.intersection(rectangles,polygons[i]))
        if number%5000==0:
            print('Weight records',number,flush=True)
        valid = weights>0
        row_ids.extend([i]*int(valid.sum()))
        pixel_ids.extend(pix[valid])
        areas.extend(weights[valid])
    matrix = csr_matrix((areas,(row_ids,pixel_ids)),shape=(len(polygons),src.width*src.height))
    assert np.isfinite(matrix.data).all() and (matrix.data>0).all()
    return matrix


# Gom pixel cao độ thành trung bình và độ lệch chuẩn, giữ tỷ lệ dữ liệu hợp lệ.
def dem_features(cells,polygons,area):
    n = len(cells)
    mass = np.zeros(n)
    first = np.zeros(n)
    second = np.zeros(n)
    for path in sorted((COV/'dem/raw').glob('*.tif')):
        with rasterio.open(path) as src:
            weights = pixel_weights(src,polygons)
            values = src.read(1,masked=True).astype('float64').filled(np.nan).ravel()
            finite = np.isfinite(values)
            safe = np.where(finite,values,0)
            mass += weights @ finite.astype('float64')
            first += weights @ safe
            second += weights @ (safe*safe)
        print('DEM',path.name,flush=True)
    coverage = mass/area
    assert coverage.max()<=1.00001, 'Overlapping DEM source pixels'
    mean = np.divide(first,mass,out=np.full(n,np.nan),where=mass>0)
    variance = np.divide(second,mass,out=np.full(n,np.nan),where=mass>0)-mean**2
    assert np.nanmin(variance)>-1e-6
    std = np.sqrt(np.maximum(variance,0))
    mean[coverage<MIN_COVERAGE] = np.nan
    std[coverage<MIN_COVERAGE] = np.nan
    cells['dsm_mean_m'] = mean.astype('float32')
    cells['dsm_std_m'] = std.astype('float32')
    cells['dsm_coverage'] = coverage
    cells.to_parquet(OUT/'cell_terrain.parquet',index=False)
    return cells


# Gom mưa theo diện tích và chỉ cộng những ngày trước ngày quan sát.
def rain_features(polygons,area):
    outputs = {}
    signature = None
    for year in YEARS:
        path = COV/f'chirps/vietnam_delta_chirps_v2_daily_{year}.tif'
        dates = pd.date_range(f'{year}-05-02',f'{year}-12-31')
        with rasterio.open(path) as src:
            assert tuple(dates.strftime('%Y-%m-%d'))==src.descriptions
            current = (src.transform,src.shape,src.crs)
            if signature is None:
                signature = current
                weights = pixel_weights(src,polygons)
                from scipy.sparse import save_npz
                save_npz(OUT/'rain_pixel_area_weights.npz',weights)
            assert current==signature
            daily = src.read(masked=True).astype('float64').filled(np.nan).reshape(len(dates),-1)
        assert np.nanmin(daily)>=0
        finite = np.isfinite(daily)
        # The geometry map is built from the first source band and reused by year.
        assert (finite==finite[0]).all(), 'Daily spatial masks differ; rebuild maps per mask'
        if year==2018:
            reference_mask = finite[0].copy()
        else:
            assert np.array_equal(finite[0],reference_mask), 'Yearly spatial masks differ'
        valid_area = np.asarray(weights @ finite.T).T
        numerator = np.asarray(weights @ np.where(finite,daily,0).T).T
        rain = np.divide(numerator,valid_area,out=np.full_like(numerator,np.nan),where=valid_area>0)
        coverage = valid_area/area[None,:]
        assert coverage.max()<=1.00001
        rain[coverage<MIN_COVERAGE] = np.nan
        windows = {}
        for days in (7,14,30):
            rolled = pd.DataFrame(rain).shift(1).rolling(days,min_periods=days).sum().to_numpy()
            for d in [30,80,150,243]:
                expected = rain[d-days:d].sum(axis=0)
                np.testing.assert_allclose(rolled[d],expected,rtol=1e-6,atol=1e-5,equal_nan=True)
            windows[days] = rolled.astype('float32')
        outputs[year] = dates,windows
        write_json(f'rain_quality_{year}',dict(min_coverage=float(coverage.min()),
                   max_coverage=float(coverage.max()),missing_cell_days=int(np.isnan(rain).sum())))
        print('RAIN',year,flush=True)
    return outputs



def terrain_recipe():
    paths = [ROOT/'data/aoi/mekong_2020.geojson',RUN_OUT/'grid_areas.parquet',
             Path(__file__)] + sorted((COV/'dem/raw').glob('*.tif'))
    hashes = {}
    for path in paths:
        with path.open('rb') as handle:
            hashes[path.relative_to(ROOT).as_posix()] = hashlib.file_digest(handle,'sha256').hexdigest()
    return dict(inputs_sha256=hashes,coverage=MIN_COVERAGE)

# Ghép toàn bộ feature theo cùng khóa ô–ngày, không lấy mẫu.
def build():
    OUT.mkdir(exist_ok=True,parents=True)
    start = time.perf_counter()
    cells,polygons,area = cells_and_shapes()
    terrain = OUT/'cell_terrain.parquet'
    recipe = terrain_recipe()
    recipe_file = OUT/'terrain_recipe.json'
    reusable = recipe_file.exists() and json.loads(recipe_file.read_text(encoding='utf-8'))==recipe
    if terrain.exists() and reusable:
        cells = pd.read_parquet(terrain)
        assert len(cells)==len(polygons)
    else:
        cells = dem_features(cells,polygons,area)
        write_json('terrain_recipe',recipe)
    rains = rain_features(polygons,area)
    keys = pd.MultiIndex.from_frame(cells[['gx','gy']])
    target = OUT/'model_features.parquet'
    complete_target = OUT/'model_complete.parquet'
    writer = complete_writer = None
    counts = {}
    total = complete = 0
    try:
        for batch in pq.ParquetFile(CENTER_OUT/'model_features.parquet').iter_batches(batch_size=100000):
            frame = batch.to_pandas()
            idx = keys.get_indexer(pd.MultiIndex.from_frame(frame[['gx','gy']]))
            assert (idx>=0).all()
            date = pd.to_datetime(frame.date)
            frame['split'] = date.dt.year.map(YEARS)
            frame = frame.drop(columns='dsm_center_m')
            for name in ['dsm_mean_m','dsm_std_m','dsm_coverage']:
                frame[name] = cells[name].to_numpy()[idx]
            for year in YEARS:
                take = (date.dt.year==year).to_numpy()
                dates,windows = rains[year]
                positions = dates.get_indexer(date[take])
                assert (positions>=30).all()
                for days,values in windows.items():
                    frame.loc[take,f'rain{days}_mm'] = values[positions,idx[take]]
            assert not np.isinf(frame[FEATURES].to_numpy()).any()
            assert (frame.dsm_std_m.dropna()>=0).all()
            ok = frame[FEATURES].notna().all(axis=1)
            tab = pa.Table.from_pandas(frame,preserve_index=False)
            if writer is None:
                writer = pq.ParquetWriter(target.with_suffix('.tmp'),tab.schema,compression='zstd')
                complete_writer = pq.ParquetWriter(complete_target.with_suffix('.tmp'),tab.schema,compression='zstd')
            writer.write_table(tab)
            complete_writer.write_table(pa.Table.from_pandas(frame.loc[ok],preserve_index=False,schema=tab.schema))
            total += len(frame)
            complete += int(ok.sum())
            for (split,policy),group in frame.assign(complete=ok).groupby(['split','policy']):
                key = split+'_'+policy
                row = counts.setdefault(key,dict(rows=0,complete=0,positive=0))
                row['rows'] += len(group)
                row['complete'] += int(group.complete.sum())
                row['positive'] += int(group.label.sum())
    finally:
        if writer:
            writer.close()
            complete_writer.close()
    assert total==7998699
    target.with_suffix('.tmp').replace(target)
    complete_target.with_suffix('.tmp').replace(complete_target)
    write_json('contract',dict(rows=total,complete=complete,counts=counts,features=FEATURES,years=YEARS,
        min_valid_area_coverage=MIN_COVERAGE,area_crs='EPSG:6933',
        dem='native GLO-30 raw pixels, area-weighted population mean and standard deviation',
        rain='native CHIRPS pixels, area-weighted daily mean; previous 7/14/30 days, exclude current day',
        area_geometry='source pixel corners projected to EPSG:6933; AOI clipped cell polygons',
        inherited_labels='unchanged keys, eligibility, season and labels from eda_v1/model_features',
        split_disclosure='all years previously inspected during EDA and earlier experiments',
        seconds=time.perf_counter()-start))
    print('AREA_FEATURES_DONE',total,complete,flush=True)



def build_common():
    old = pq.ParquetFile(CENTER_OUT/'model_features.parquet')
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

# Những hàm phía trên là đầy đủ phần tạo feature theo diện tích của bản chính.
OUT=AREA_OUT
build()

# Kiểm tra schema, missing, cửa sổ mưa và tính hữu hạn bằng audit gốc.
from mekong import area_audit
area_audit.OUT=AREA_OUT
area_audit.main()

# Lưu nguồn bảng nhãn thực sự dùng ở lượt này vào kiểm tra provenance.
verification=json.loads((AREA_OUT/'verification.json').read_text(encoding='utf-8'))
verification['sha256']={}
for actual in [CENTER_OUT/'model_features.parquet',AREA_OUT/'model_features.parquet',
               AREA_OUT/'model_complete.parquet',Path(__file__),
               HERE/'09_mllib_day_du.py']:
    with actual.open('rb') as handle:
        verification['sha256'][str(actual)]=hashlib.file_digest(handle,'sha256').hexdigest()
verification['label_source']=str(RUN_OUT/'daily_cells.parquet')
(AREA_OUT/'verification.json').write_text(json.dumps(verification,indent=2),encoding='utf-8')

# Ghép bản tại tâm và bản diện tích trên cùng dòng để so công bằng.
from mekong import model_final as experiment
AREA=AREA_OUT
COMMON=AREA_OUT/'comparison_complete.parquet'
build_common()
print('Feature day du',json.loads((AREA_OUT/'contract.json').read_text(encoding='utf-8'))['complete'])
