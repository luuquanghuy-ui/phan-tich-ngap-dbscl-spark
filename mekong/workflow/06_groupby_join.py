

from pyspark.sql import functions as F
from shapely.geometry import shape
from shapely.ops import transform
from pyproj import Transformer
from pathlib import Path
import pyarrow as pa
import pyarrow.parquet as pq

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

# These calculations follow pipeline.run().
# Giữ toàn bộ ô phân tích. Tính diện tích giao AOI bằng Sedona như pipeline chính.
cells = raw.select('gx','gy').distinct()
aoi_proj = transform(Transformer.from_crs(4326,6933,always_xy=True).transform,shape(aoi))
cells = cells.withColumn('cell_geom',F.expr(
    'ST_PolygonFromEnvelope(gx*1000.0,gy*1000.0,(gx+1)*1000.0,(gy+1)*1000.0)'
))
boundary = spark.range(1).selectExpr("ST_GeomFromWKT('"+aoi_proj.wkt+"') AS aoi_geom").cache()
boundary.count()
areas = (cells.crossJoin(F.broadcast(boundary))
    .withColumn('aoi_m2',F.expr('ST_Area(ST_Intersection(cell_geom,aoi_geom))'))
    .select('gx','gy','aoi_m2').filter(F.col('aoi_m2')>=100000).cache())
# Lưu kết quả diện tích của chính lượt này để bước feature dùng tiếp.
areas.toPandas().to_parquet(OUT/'grid_areas.parquet',index=False)
daily = (raw.groupBy('date','policy','gx','gy').agg(
    F.sum('valid_pixels').alias('valid_pixels'),F.sum('flood_pixels').alias('flood_pixels'),
    F.sum('valid_m2').alias('valid_m2'),F.sum('flood_m2').alias('flood_m2'),
    F.max('max_scale_spread').alias('max_scale_spread'))
    .join(areas,['gx','gy']).withColumn('year',F.substring('date',1,4))
    .withColumn('coverage',F.col('valid_m2')/F.col('aoi_m2'))
    .withColumn('flood_fraction',F.col('flood_m2')/F.col('valid_m2'))
    .withColumn('eligible',F.col('coverage')>=.5).cache())
daily.show(5,truncate=False)
daily.explain('formatted')
rows_written = write_stream(daily,OUT/'daily_cells.parquet')
print('So dong da ghi',rows_written)
assert rows_written>0
assert not daily.filter(F.col('flood_m2')>F.col('valid_m2')+1e-5).take(1)
daily.createOrReplaceTempView('daily_ngap')
