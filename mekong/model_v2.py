"""Retrospective temporal ablation on a fixed complete-case standard-policy cohort."""
import argparse
import json
from pathlib import Path

from pyspark.ml.classification import LogisticRegression, RandomForestClassifier
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.functions import vector_to_array
from pyspark.sql import functions as F

from mekong.spark import create_spark

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / 'outputs/model_v2'
YEARS = {'2018': 'train', '2020': 'validation', '2024': 'primary', '2025': 'transfer'}
SEASON = ['season_sin', 'season_cos']
RAIN = ['rain7_mm', 'rain14_mm', 'rain30_mm']
GROUPS = {'season': SEASON, 'season_rain': SEASON + RAIN,
          'full': SEASON + RAIN + ['dsm_center_m']}


def save(name, data):
    path = OUT / name
    pending = path.with_suffix('.tmp')
    pending.write_text(json.dumps(data, indent=2, ensure_ascii=False), encoding='utf-8')
    pending.replace(path)


def run(master, source):
    OUT.mkdir(parents=True, exist_ok=True)
    spark = create_spark(master, partitions=8)
    try:
        frame = (spark.read.parquet(source).filter("policy = 'standard'")
                 .drop('split').withColumn('year', F.substring('date', 1, 4)))
        counts = [r.asDict() for r in frame.groupBy('year','label').count().collect()]
        assert {(r['year'], r['label']) for r in counts} == {(y,l) for y in YEARS for l in (0,1)}
        save('manifest.json', dict(years=YEARS, counts=counts, groups=GROUPS,
                                   master=spark.sparkContext.master, policy='standard',
                                   source=source))
        results = []
        for name, columns in list(GROUPS.items()) + [('forest', GROUPS['full'])]:
            vectors = VectorAssembler(inputCols=columns, outputCol='features').transform(frame)
            train = vectors.filter("year='2018'").select('features','label').repartition(8)
            estimator = (RandomForestClassifier(numTrees=20,maxDepth=5,seed=405)
                         if name == 'forest' else LogisticRegression(maxIter=40,regParam=0.01))
            model = estimator.fit(train)
            if name != 'forest':
                save(name+'.json', dict(columns=columns, intercept=model.intercept,
                                        coefficients=model.coefficients.toArray().tolist()))
            else:
                (OUT/'forest_rules.txt').write_text(model.toDebugString,encoding='utf-8')
            for year in ['2020','2024','2025']:
                pred = model.transform(vectors.filter(F.col('year')==year)).select(
                    'label', vector_to_array('probability')[1].alias('score')).cache()
                try:
                    record = dict(model=name,year=year)
                    for metric in ['areaUnderPR','areaUnderROC']:
                        record[metric] = BinaryClassificationEvaluator(
                            rawPredictionCol='score', metricName=metric).evaluate(pred)
                    record.update(pred.agg(F.avg('label').alias('prevalence'),
                                           F.avg((F.col('score')-F.col('label'))**2).alias('brier')).first().asDict())
                    results.append(record)
                    save('metrics.json', results)
                finally:
                    pred.unpersist()
    finally:
        spark.stop()


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--master', required=True)
    parser.add_argument('--source', default=(ROOT/'outputs/eda_v1/model_complete.parquet').as_posix())
    args = parser.parse_args()
    run(args.master, args.source)
