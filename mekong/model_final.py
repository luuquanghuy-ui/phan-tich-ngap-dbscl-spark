"""Locked temporal evaluation for Vietnamese Mekong Delta GFM observations."""
import argparse
import json
import math
from pathlib import Path

from pyspark.ml.classification import GBTClassifier, LogisticRegression, RandomForestClassifier
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.functions import vector_to_array
from pyspark.sql import functions as F

from mekong.spark import create_spark

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT/'outputs/final'
YEARS = {2018:'train', 2020:'validation', 2024:'primary', 2025:'transfer'}
SEASON = ['season_sin','season_cos']
FULL = SEASON + ['dsm_center_m','rain7_mm','rain14_mm','rain30_mm']
GROUPS = {'constant':[], 'season':SEASON, 'season_dsm':FULL[:3], 'full':FULL,
          'forest':FULL, 'gbt':FULL}
KEY = ['gx','gy','date']


def save(name, data):
    path = OUT/(name+'.json')
    tmp = path.with_suffix('.tmp')
    tmp.write_text(json.dumps(data,indent=2,ensure_ascii=False,allow_nan=False),encoding='utf-8')
    tmp.replace(path)


def distribution(df):
    return df.groupBy(F.floor(F.col('score')*1000).alias('bin')).agg(
        F.sum('label').alias('p'),F.count('*').alias('n'),
        F.sum((F.col('score')-F.col('label'))**2).alias('sse')).collect()


def evaluate(rows, threshold=None):
    positives = sum(r.p for r in rows)
    total = sum(r.n for r in rows)
    tp = fp = ap = auc = 0
    best = None
    at = (0,0)
    for r in sorted(rows,key=lambda r:-r.bin):
        old_tp = tp
        tp += r.p
        fp += r.n-r.p
        ap += r.p/positives*tp/(tp+fp)
        auc += (old_tp+tp)/2/positives*(r.n-r.p)/(total-positives)
        f1 = 2*tp/(positives+tp+fp)
        if best is None or f1>best[0]:
            best = (f1,r.bin)
        if threshold is not None and r.bin>=threshold:
            at = tp,fp
    if threshold is None:
        return evaluate(rows,best[1])
    tp,fp = at
    return dict(n=total,prevalence=positives/total,average_precision=ap,roc_auc=auc,
                brier=sum(r.sse for r in rows)/total,threshold=threshold/1000,
                tp=tp,fp=fp,fn=positives-tp,tn=total-positives-fp,
                precision=tp/max(1,tp+fp),recall=tp/positives,f1=2*tp/(positives+tp+fp))


def run(master,source):
    OUT.mkdir(exist_ok=True, parents=True)
    spark = create_spark(master,8)
    try:
        data = (spark.read.parquet(source).drop('split')
                .withColumn('year',F.year('date')).withColumn('label',F.col('label').cast('double')))
        standard = data.filter("policy='standard'")
        counts = [r.asDict() for r in standard.groupBy('year','label').count().collect()]
        assert {(r['year'],r['label']) for r in counts} == {(y,l) for y in YEARS for l in (0,1)}
        assert not data.groupBy(*KEY,'policy').count().filter('count>1').take(1)
        save('manifest',dict(master=master,source=source,app=spark.sparkContext.applicationId,
                             years=YEARS,counts=counts,features=GROUPS,score_resolution=0.001))
        train = standard.filter('year=2018')
        stats = train.select(*[F.mean(c).alias(c) for c in FULL+['label']]).first().asDict()
        save('train_means',stats)
        models = {}
        def scored(name, df):
            if name=='constant':
                return df.withColumn('score',F.lit(stats['label']))
            vectors = VectorAssembler(inputCols=GROUPS[name],outputCol='features').transform(df)
            return models[name].transform(vectors).withColumn('score',vector_to_array('probability')[1])
        val = {}
        for name,cols in GROUPS.items():
            if cols:
                estimator = LogisticRegression(regParam=0.01,maxIter=40)
                if name=='forest':
                    estimator = RandomForestClassifier(numTrees=20,maxDepth=5,seed=405)
                if name=='gbt':
                    estimator = GBTClassifier(maxIter=8,maxDepth=3,seed=405)
                training = VectorAssembler(inputCols=cols,outputCol='features').transform(train)
                models[name] = estimator.fit(training.select('features','label').repartition(8))
            val[name] = evaluate(distribution(scored(name,standard.filter('year=2020'))))
            save('validation',val)
        winner = max(val,key=lambda n:val[n]['average_precision'])
        save('decision',dict(model=winner,metric='validation average precision',threshold=val[winner]['threshold']))
        if source.startswith('s3a:') and winner in models:
            model_uri = 's3a://mekong/runs/'+spark.sparkContext.applicationId+'/model'
            models[winner].write().save(model_uri)
            save('model_location',dict(uri=model_uri,features=GROUPS[winner]))
        metrics = {}
        for year in [2024,2025]:
            cohort = standard.filter(F.col('year')==year)
            for name in GROUPS:
                pred = scored(name,cohort)
                threshold = round(val[name]['threshold']*1000)
                metrics[f'{year}_{name}'] = evaluate(distribution(pred),threshold)
                save('test_metrics',metrics)
                if name==winner:
                    strict = data.filter((F.col('year')==year)&(F.col('policy')=='strict')).select(
                        *KEY,F.col('label').alias('strict_label'))
                    matched = pred.select(*KEY,'score','label').join(strict,KEY).cache()
                    try:
                        for label in ['label','strict_label']:
                            subset = matched.select('score',F.col(label).alias('label'))
                            metrics[f'{year}_matched_{label}'] = evaluate(distribution(subset),threshold)
                        if source.startswith('s3a:'):
                            uri = f's3a://mekong/runs/{spark.sparkContext.applicationId}/scores/{year}'
                            pred.select(*KEY,'score','label').write.parquet(uri)
                    finally:
                        matched.unpersist()
                    save('test_metrics',metrics)
    finally:
        spark.stop()


if __name__=='__main__':
    p = argparse.ArgumentParser()
    p.add_argument('--master',required=True)
    p.add_argument('--source',required=True)
    args = p.parse_args()
    run(args.master,args.source)
