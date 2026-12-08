"""Warm-cache local extraction benchmark; does not assert cluster scale-out."""
import argparse
import hashlib
import json
import time
from pathlib import Path
import pandas as pd
from shapely.geometry import shape,box,mapping
from .acquire import ROOT,dump
from .pipeline import selected_tasks
from .raster import process_task, process_partition
from .spark import create_spark


def digest(rows):
    clean=sorted(rows,key=lambda x:(x['date'],x['tile'],x['policy'],x['gx'],x['gy']))
    return hashlib.sha256(json.dumps(clean,sort_keys=True).encode()).hexdigest()


def run(sample=False,repeats=3):
    tasks,aoi,_,_=selected_tasks(sample=sample)
    # Predefined small common ROI; identical inputs for every configuration.
    roi=shape(aoi).intersection(box(105.0,10.0,105.2,10.2))
    candidates=[t for t in tasks if t['tile']=='AS020M_E054N006T3'] or tasks
    indexes=sorted({0,len(candidates)//2,len(candidates)-1})
    chosen=[dict(candidates[i],aoi=mapping(roi)) for i in indexes]
    from .spatial import prepare_grid
    for task in chosen:
        task['grid']=prepare_grid(task['scenes'][0]['ensemble_flood_extent'],mapping(roi),ROOT,512)
    out=ROOT/'outputs/validation';out.mkdir(parents=True,exist_ok=True)
    native_indexes=sorted(set(int(x) for x in __import__('numpy').linspace(0,len(candidates)-1,min(6,len(candidates)))))
    scenarios={'small_roi':chosen,'native_tile':[candidates[i] for i in native_indexes]}
    dump(out/'benchmark_inputs.json',{name:[dict({k:v for k,v in t.items() if k not in ['aoi','grid']},
                         grid_path=t['grid']['path']) for t in group] for name,group in scenarios.items()})
    spark=create_spark('local[4]',4)
    results=[]
    try:
        orders=[['serial','spark_p1','spark_p2','spark_p4'],['spark_p4','spark_p2','spark_p1','serial'],
                ['spark_p2','serial','spark_p4','spark_p1']]
        for workload,group in scenarios.items():
            expected=digest(list(process_partition(group)))
            # Warm scheduler/files; initialization is outside the measured interval.
            assert digest(spark.sparkContext.parallelize(group,2).mapPartitions(process_partition).collect())==expected
            for repeat in range(repeats):
                for mode in orders[repeat%len(orders)]:
                    start=time.perf_counter()
                    if mode=='serial':rows=list(process_partition(group))
                    else:
                        n=int(mode[-1])
                        rows=spark.sparkContext.parallelize(group,n).mapPartitions(process_partition).collect()
                    seconds=time.perf_counter()-start
                    actual=digest(rows)
                    if actual!=expected:raise AssertionError(f'Nonmatching output in {mode}')
                    results.append({'workload':workload,'repeat':repeat+1,'mode':mode,'seconds':seconds,'matching':True,
                                    'rows':len(rows),'input_tasks':len(group),'output_sha256':actual})
                    del rows
                    print('BENCHMARK',results[-1],flush=True)
                    pd.DataFrame(results).to_csv(out/'benchmark_runs_partial.csv',index=False)
        frame=pd.DataFrame(results)
        frame.to_csv(out/'benchmark_runs.csv',index=False)
        summary=frame.groupby(['workload','mode']).seconds.agg(['median','min','max','std']).reset_index()
        summary.to_csv(out/'benchmark_summary.csv',index=False)
        dump(out/'benchmark_context.json',{'spark':spark.version,'master':'local[4]','repeats':repeats,
           'roi_wgs84':[105,10,105.2,10.2],'cache':'OS/files warmed; no Spark RDD result cache',
           'timed':'native raster extraction + scheduling + collecting cell aggregates; excludes JVM startup and network',
           'scope':'single-machine partition/concurrency experiment, not multi-machine scalability',
           'workloads':{'small_roi':len(chosen),'native_tile':len(scenarios['native_tile'])},
           'caveat':'Small ROI and selected native tiles are workloads, not full-delta throughput estimates; Python worker launch overhead included'})
    finally:spark.stop()


if __name__=='__main__':
    p=argparse.ArgumentParser();p.add_argument('--sample',action='store_true');p.add_argument('--repeats',type=int,default=3)
    args=p.parse_args();run(args.sample,args.repeats)
