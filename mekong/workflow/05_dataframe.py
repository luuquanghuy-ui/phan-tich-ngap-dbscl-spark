

from pyspark.sql import types as T
import pyarrow.parquet as pq
from mekong.pipeline import FIELDS

def read_partition(paths):
    # PyArrow reads local Parquet directly, avoiding native Hadoop dependencies on Windows.
    for path in paths:
        yield from pq.read_table(path).to_pylist()

schema = T.StructType([
    T.StructField(k,T.StringType() if k in ['date','tile','policy'] else
                  T.LongType() if k in ['gx','gy','valid_pixels','flood_pixels'] else T.DoubleType(),False)
    for k in FIELDS
])
# Executor đọc Parquet từng task và tạo bảng có schema rõ ràng.
raw = spark.createDataFrame(
    spark.sparkContext.parallelize(paths,PARTITIONS).mapPartitions(read_partition),schema
).cache()
# count() tính dữ liệu và đưa vào cache; các action sau có thể dùng lại.
raw.printSchema()
print('So dong',raw.count())
raw.show(5,truncate=False)
print('RDD partitions cua DataFrame',raw.rdd.getNumPartitions())
raw.explain('formatted')
# This view is available in the interactive prompt immediately.
raw.createOrReplaceTempView('raw_ngap')
