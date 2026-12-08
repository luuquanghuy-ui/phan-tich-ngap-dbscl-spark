import argparse
import hashlib
import json
import os
import platform
import sys
import time
from pathlib import Path
import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from shapely.geometry import shape, box, mapping
from shapely.ops import transform
from pyproj import Transformer
from .acquire import ROOT, dump, asset_path
from .raster import make_tasks, process_task

FIELDS=['date','tile','policy','gx','gy','valid_pixels','flood_pixels','valid_m2','flood_m2','max_scale_spread']
SCHEMA=pa.schema([(k,pa.string() if k in ['date','tile','policy'] else
                   pa.int64() if k in ['gx','gy','valid_pixels','flood_pixels'] else pa.float64()) for k in FIELDS])


def extract_partition(tasks):
    import rasterio
    with rasterio.Env(GDAL_CACHEMAX=64*1024*1024,GDAL_NUM_THREADS='1'):
        for task in tasks:
            output=Path(task['output'])
            start=time.perf_counter()
            cached=output.exists()
            if not cached:
                try:
                    rows=process_task(task)
                except Exception as exc:
                    error={'date':task['date'],'tile':task['tile'],'item_ids':task['item_ids'],
                           'error':repr(exc),'scenes':task['scenes']}
                    output.parent.mkdir(parents=True,exist_ok=True)
                    output.with_suffix('.error.json').write_text(json.dumps(error,indent=2),encoding='utf-8')
                    raise RuntimeError(f'{task["date"]} {task["tile"]}: {exc}') from exc
                output.parent.mkdir(parents=True,exist_ok=True)
                tmp=output.with_suffix('.part')
                pq.write_table(pa.Table.from_pylist(rows,schema=SCHEMA),tmp,compression='zstd')
                tmp.replace(output)
            n=pq.read_metadata(output).num_rows
            result={'date':task['date'],'tile':task['tile'],'rows':n,'cached':cached,
                    'seconds':time.perf_counter()-start,'path':str(output)}
            output.with_suffix('.metrics.json').write_text(json.dumps(result),encoding='utf-8')
            yield result


def read_partition(paths):
    # PyArrow reads local Parquet directly, avoiding native Hadoop dependencies on Windows.
    for path in paths:
        yield from pq.read_table(path).to_pylist()


def write_stream(df,path):
    """Bound driver memory even for millions of daily cell records."""
    out=Path(path)
    out.parent.mkdir(parents=True,exist_ok=True)
    writer=None;buffer=[];n=0
    try:
        for row in df.toLocalIterator():
            buffer.append(row.asDict())
            if len(buffer)>=10000:
                tab=pa.Table.from_pylist(buffer)
                if writer is None:writer=pq.ParquetWriter(out,tab.schema,compression='zstd')
                writer.write_table(tab);n+=len(buffer);buffer=[]
        if buffer:
            tab=pa.Table.from_pylist(buffer)
            if writer is None:writer=pq.ParquetWriter(out,tab.schema,compression='zstd')
            writer.write_table(tab);n+=len(buffer)
    finally:
        if writer:writer.close()
    return n


def selected_tasks(sample=False,limit_days=None,block=512):
    source=ROOT/('data/catalog/sample_items.json' if sample else 'data/catalog/selected_items.json')
    items=json.loads(source.read_text(encoding='utf-8'))
    aoi=json.loads((ROOT/'data/aoi/mekong_2020.geojson').read_text(encoding='utf-8'))['features'][0]['geometry']
    if limit_days:
        # Deterministic temporal sample, not cherry-picked by observed flood extent.
        days=sorted({x['properties']['datetime'][:10] for x in items})
        chosen={days[i] for i in np.linspace(0,len(days)-1,min(limit_days,len(days)),dtype=int)}
        items=[x for x in items if x['properties']['datetime'][:10] in chosen]
    fingerprint=hashlib.sha256()
    for name in ['raster.py','spatial.py']:
        fingerprint.update((ROOT/'mekong'/name).read_bytes())
    fingerprint.update(json.dumps(aoi,sort_keys=True).encode())
    for item in sorted(items,key=lambda x:x['id']):
        fingerprint.update(item['id'].encode())
        for layer in ['ensemble_flood_extent','exclusion_mask','advisory_flags','reference_water_mask']:
            p=asset_path(item['assets'][layer]['href'])
            st=p.stat()  # Fail before starting Spark if any required asset is missing.
            fingerprint.update(f'{p.name}:{st.st_size}:{st.st_mtime_ns}'.encode())
    fingerprint.update(str(block).encode())
    run_id=fingerprint.hexdigest()[:12]
    tasks=make_tasks(items,aoi,ROOT,block)
    from .spatial import prepare_grid
    grids={}
    for task in tasks:
        if task['tile'] not in grids:
            grids[task['tile']]=prepare_grid(task['scenes'][0]['ensemble_flood_extent'],aoi,ROOT,block)
        task['grid']=grids[task['tile']]
    output=ROOT/('outputs/pilot' if sample else 'outputs/analysis')
    cache=ROOT/'data/processed'/run_id
    for task in tasks:task['output']=str(cache/(task['date']+'_'+task['tile']+'.parquet'))
    output.mkdir(parents=True,exist_ok=True)
    dump(output/'input_tasks.json',[dict({k:v for k,v in t.items() if k not in ['aoi','scenes','grid']},
                                       grid_path=t['grid']['path']) for t in tasks])
    return tasks,aoi,output,run_id


def run(args):
    from .spark import create_spark
    from pyspark.sql import functions as F
    from pyspark.sql import types as T
    if not 0<args.min_coverage<=1 or args.min_days<1 or args.block<16 or args.partitions<1:
        raise ValueError('Invalid coverage/min-days/block/partition configuration')
    tasks,aoi,out,run_id=selected_tasks(args.sample,args.limit_days,args.block)
    print('RUN',run_id,'tasks',len(tasks),flush=True)
    spark=create_spark(args.master,args.partitions)
    started=time.perf_counter()
    try:
        # Serialize source through inherited PYTHONPATH; no addPyFile/winutils needed locally.
        summaries=spark.sparkContext.parallelize(tasks,args.partitions).mapPartitions(extract_partition).collect()
        print('EXTRACTION_COMPLETE',len(summaries),flush=True)
        dump(out/'extraction_tasks.json',summaries)
        paths=[x['path'] for x in summaries if x['rows']]
        if not paths:raise RuntimeError('No valid non-reference observations in AOI')
        schema=T.StructType([T.StructField(k,T.StringType() if k in ['date','tile','policy'] else
                        T.LongType() if k in ['gx','gy','valid_pixels','flood_pixels'] else T.DoubleType(),False) for k in FIELDS])
        raw=spark.createDataFrame(spark.sparkContext.parallelize(paths,args.partitions).mapPartitions(read_partition),schema).cache()
        cells=raw.select('gx','gy').distinct()
        print('CELLS',cells.count(),flush=True)
        aoi_proj=transform(Transformer.from_crs(4326,6933,always_xy=True).transform,shape(aoi))
        cells=cells.withColumn('cell_geom',F.expr('ST_PolygonFromEnvelope(gx*1000.0,gy*1000.0,(gx+1)*1000.0,(gy+1)*1000.0)'))
        boundary=spark.range(1).selectExpr("ST_GeomFromWKT('"+aoi_proj.wkt+"') AS aoi_geom").cache()
        boundary.count()
        print('AOI_GEOMETRY_READY',flush=True)
        areas=(cells.crossJoin(F.broadcast(boundary))
               .withColumn('aoi_m2',F.expr('ST_Area(ST_Intersection(cell_geom, aoi_geom))'))
               .select('gx','gy','aoi_m2').filter(F.col('aoi_m2')>=args.min_cell_area).cache())
        # Sedona computes exact equal-area cell/AOI intersections; native pixel area is approximated per block.
        area_pd=areas.toPandas()
        print('GRID_AREAS_COMPLETE',len(area_pd),flush=True)
        area_pd.to_parquet(out/'grid_areas.parquet',index=False)
        daily=(raw.groupBy('date','policy','gx','gy').agg(
            F.sum('valid_pixels').alias('valid_pixels'),F.sum('flood_pixels').alias('flood_pixels'),
            F.sum('valid_m2').alias('valid_m2'),F.sum('flood_m2').alias('flood_m2'),
            F.max('max_scale_spread').alias('max_scale_spread'))
            .join(areas,['gx','gy']).withColumn('year',F.substring('date',1,4))
            .withColumn('coverage',F.col('valid_m2')/F.col('aoi_m2'))
            .withColumn('flood_fraction',F.col('flood_m2')/F.col('valid_m2'))
            .withColumn('eligible',F.col('coverage')>=args.min_coverage).cache())
        # Save in a memory-bounded manner instead of collecting pixel/date data on the driver.
        rows=write_stream(daily,out/'daily_cells.parquet')
        annual_parts=[]
        for threshold in [0.01,0.05,0.10]:
            stats=(daily.groupBy('year','policy','gx','gy').agg(
                F.sum(F.when(F.col('eligible'),1).otherwise(0)).alias('valid_days'),
                F.sum(F.when(F.col('eligible') & (F.col('flood_fraction')>=threshold),1).otherwise(0)).alias('flood_days'),
                F.sum(F.when(F.col('eligible'),F.col('valid_m2')).otherwise(0.0)).alias('valid_area_observations_m2'),
                F.sum(F.when(F.col('eligible'),F.col('flood_m2')).otherwise(0.0)).alias('flood_area_observations_m2'))
                .withColumn('day_occurrence',F.when(F.col('valid_days')>0,F.col('flood_days')/F.col('valid_days')))
                .withColumn('pixel_observation_occurrence',F.when(F.col('valid_area_observations_m2')>0,
                  F.col('flood_area_observations_m2')/F.col('valid_area_observations_m2')))
                .withColumn('qualifies',F.col('valid_days')>=args.min_days)
                .withColumn('flood_threshold',F.lit(threshold)))
            annual_parts.append(stats.toPandas())
        annual=pd.concat(annual_parts,ignore_index=True)
        annual.to_parquet(out/'annual_cells.parquet',index=False)
        daily_summary=(daily.groupBy('date','year','policy').agg(
            F.sum('flood_m2').alias('observed_flood_m2'),F.sum('valid_m2').alias('observed_valid_m2'),
            F.sum(F.when(F.col('eligible'),1).otherwise(0)).alias('eligible_grid_cells'),
            F.max('max_scale_spread').alias('max_scale_spread')).orderBy('date','policy').toPandas())
        daily_summary.to_csv(out/'daily_summary.csv',index=False)
        primary=annual[(annual.flood_threshold==0.01)&annual.qualifies&(annual.flood_days>0)].copy()
        primary.sort_values(['year','policy','day_occurrence','valid_days','gx','gy'],
            ascending=[True,True,False,False,True,True]).groupby(['year','policy']).head(20).to_csv(out/'hotspots_top20.csv',index=False)
        # Coverage >1 near AOI/cell edges is possible from centre-based pixel allocation; quantify it.
        qa=daily.agg(F.max('coverage').alias('max_coverage'),F.max('max_scale_spread').alias('max_scale_spread'),
            F.sum(F.when(F.col('flood_m2')>F.col('valid_m2')+1e-5,1).otherwise(0)).alias('invalid_area_rows')).first().asDict()
        if qa['invalid_area_rows']:raise AssertionError('Flood area exceeds valid area')
        metadata={'run_id':run_id,'tasks':len(tasks),'dates':len({t['date'] for t in tasks}),
                  'daily_cell_rows':rows,'annual_rows':len(annual),'python':sys.version,'spark':spark.version,
                  'master':args.master,'partitions':args.partitions,'min_coverage':args.min_coverage,
                  'min_days':args.min_days,'thresholds':[0.01,0.05,0.10],'block':args.block,
                  'min_cell_area_m2':args.min_cell_area,
                  'seconds':time.perf_counter()-started,'platform':platform.platform(),'qa':qa,
                  'analysis_type':'retrospective; not an as-of-date forecast',
                  'area_method':'native pixel projected area / areal scale at processing-block centre',
                  'temporal_unit':'UTC day, OR union of valid flood observations within each native tile'}
        dump(out/'run_metadata.json',metadata)
        print('ANALYSIS_COMPLETE',metadata,flush=True)
    finally:
        spark.stop()


if __name__=='__main__':
    parser=argparse.ArgumentParser()
    parser.add_argument('--sample',action='store_true')
    parser.add_argument('--limit-days',type=int)
    parser.add_argument('--block',type=int,default=512)
    parser.add_argument('--partitions',type=int,default=8)
    parser.add_argument('--master',default='local[2]')
    parser.add_argument('--min-coverage',type=float,default=0.5)
    parser.add_argument('--min-days',type=int,default=10)
    parser.add_argument('--min-cell-area',type=float,default=100000)
    run(parser.parse_args())
