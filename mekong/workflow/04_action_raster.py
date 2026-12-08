

import json
import time
from pathlib import Path
import pyarrow as pa
import pyarrow.parquet as pq
# process_task() and its complete raster implementation are in mekong/raster.py.
from mekong.raster import process_task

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

# The original mapPartitions function reads rasters and writes task Parquet files.
# Transformation chỉ đăng ký hàm; collect() phía sau mới gửi task đến executor.
extraction_rdd = task_rdd.mapPartitions(extract_partition)
print('Transformation da tao. Collect ben duoi kich hoat xu ly.')
print(extraction_rdd.toDebugString().decode())
# Chỉ thu bản tóm tắt nhỏ về driver; dữ liệu raster đã ghi Parquet theo task.
summaries = extraction_rdd.collect()
# Chỉ rút gọn phần in; summaries vẫn chứa đủ toàn bộ task.
for summary in summaries[:3]:
    print(summary)
assert len(summaries)==len(tasks)
paths = [summary['path'] for summary in summaries if summary['rows']]
assert paths

# Repeated action calls the transformation again; task files provide a separate
# application-level cache. This is distinct from Spark's cache()/persist().
second_summaries = extraction_rdd.collect()
assert all(summary['cached'] for summary in second_summaries)
print('So task lan hai',len(second_summaries))
print('Ba ket qua dau',second_summaries[:3])
