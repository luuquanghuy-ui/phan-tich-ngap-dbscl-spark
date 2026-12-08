

daily.createOrReplaceTempView('daily_ngap')
queries = [
    """SELECT date,policy,COUNT(*) AS so_o,
              SUM(CASE WHEN eligible THEN 1 ELSE 0 END) AS so_o_du_quan_sat
       FROM daily_ngap GROUP BY date,policy ORDER BY date,policy""",
    """SELECT policy,AVG(flood_fraction) AS ty_le_ngap_trung_binh
       FROM daily_ngap WHERE eligible GROUP BY policy""",
    """SELECT COUNT(*) AS so_khoa_trung FROM (
           SELECT date,policy,gx,gy FROM daily_ngap
           GROUP BY date,policy,gx,gy HAVING COUNT(*)>1)""",
]
for number,query in enumerate(queries,1):
    (OUT/f'query_{number}.sql').write_text(query,encoding='utf-8')
    result = spark.sql(query)
    result.show(truncate=False)
    result.toPandas().to_csv(OUT/f'query_{number}.csv',index=False)
assert spark.sql(queries[2]).first()[0]==0

# Tổng hợp toàn bộ các năm, giữ điều kiện ít nhất 10 ngày hợp lệ của đồ án.
annual = spark.sql("""
SELECT year,policy,gx,gy,
       SUM(CASE WHEN eligible THEN 1 ELSE 0 END) AS valid_days,
       SUM(CASE WHEN eligible AND flood_fraction>=0.01 THEN 1 ELSE 0 END) AS flood_days
FROM daily_ngap GROUP BY year,policy,gx,gy
""")
annual = annual.withColumn('day_occurrence',
    F.when(F.col('valid_days')>0,F.col('flood_days')/F.col('valid_days'))
).withColumn('qualifies',F.col('valid_days')>=10)
annual.show(5,truncate=False)
print('Bang SQL co san: raw_ngap, daily_ngap. Thu spark.sql("SELECT * FROM daily_ngap LIMIT 5").show()')

# Ghi đầy đủ bảng năm theo cả ba ngưỡng của bản phân tích chính.
import pandas as pd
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
        .withColumn('qualifies',F.col('valid_days')>=10)
        .withColumn('flood_threshold',F.lit(threshold)))
    annual_parts.append(stats.toPandas())
pd.concat(annual_parts,ignore_index=True).to_parquet(OUT/'annual_cells.parquet',index=False)
