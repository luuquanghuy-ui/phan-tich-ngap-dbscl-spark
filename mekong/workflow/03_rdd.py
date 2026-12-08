

# Tạo RDD từ toàn bộ task, chia thành 16 partition để Spark phân phối.
task_rdd = spark.sparkContext.parallelize(tasks,PARTITIONS)
print('RDD id',task_rdd.id())
print('Partitions',task_rdd.getNumPartitions())
print('Lineage',task_rdd.toDebugString().decode())
print('Chua goi action cho RDD task.')
