import os
import sys
from pathlib import Path


def create_spark(master='local[2]', partitions=8):
    root=Path(__file__).resolve().parents[1]
    runtime=root/'runtime'
    for name in ['tmp','spark','warehouse']:(runtime/name).mkdir(parents=True,exist_ok=True)
    def short(path):
        if os.name!='nt':return str(path)
        import ctypes
        buf=ctypes.create_unicode_buffer(32768)
        n=ctypes.windll.kernel32.GetShortPathNameW(str(path),buf,len(buf))
        return buf.value if n else str(path)
    os.environ['PYSPARK_PYTHON']=short(sys.executable)
    os.environ['PYSPARK_DRIVER_PYTHON']=short(sys.executable)
    os.environ['PYTHONPATH']=str(root)+os.pathsep+os.environ.get('PYTHONPATH','')
    import pyspark
    os.environ['SPARK_HOME']=short(Path(pyspark.__file__).parent)
    os.environ['SPARK_LOCAL_IP']='127.0.0.1'
    os.environ['TEMP']=str(runtime/'tmp')
    os.environ['TMP']=str(runtime/'tmp')
    os.environ['SPARK_LOCAL_DIRS']=str(runtime/'spark')
    # JDK 23 on this host; allow Subject.getSubject used by Hadoop.
    os.environ['_JAVA_OPTIONS']=(os.environ.get('_JAVA_OPTIONS','')+' -Djava.security.manager=allow').strip()
    from pyspark.sql import SparkSession
    from sedona.spark import SedonaContext
    jars=list((runtime/'jars').glob('*.jar'))
    endpoint = os.environ.get('MEKONG_S3_ENDPOINT')
    if endpoint:
        jars.extend((runtime/'s3jars').glob('*.jar'))
    if len(jars)<2:raise RuntimeError('Run scripts/bootstrap_jars.py first')
    builder = SparkSession.builder
    if endpoint:
        builder = (builder.config('spark.hadoop.fs.s3a.endpoint', endpoint)
                   .config('spark.hadoop.fs.s3a.endpoint.region','us-east-1')
                   .config('spark.hadoop.fs.s3a.connection.ssl.enabled','false')
                   .config('spark.hadoop.fs.s3a.path.style.access','true')
                   .config('spark.hadoop.fs.s3a.fast.upload.buffer','array')
                   .config('spark.hadoop.fs.s3a.aws.credentials.provider',
                           'org.apache.hadoop.fs.s3a.AnonymousAWSCredentialsProvider')
                   .config('spark.executor.memory','2g').config('spark.cores.max','4'))
    spark=(builder.appName('MekongFloodRetrospective').master(master)
           .config('spark.driver.memory','3g')

           # Local classpath avoids Hadoop chmod/fetchFile requiring external winutils.exe.
           .config('spark.driver.extraClassPath',os.pathsep.join([short(Path(pyspark.__file__).parent/'jars')+'/*']+[short(p) for p in jars]))
           .config('spark.executor.extraClassPath',os.pathsep.join([short(Path(pyspark.__file__).parent/'jars')+'/*']+[short(p) for p in jars]))
           .config('spark.sql.shuffle.partitions',str(partitions))
           .config('spark.sql.adaptive.enabled','true')
           .config('spark.sql.warehouse.dir',(runtime/'warehouse').as_uri())
           .config('spark.driver.extraJavaOptions','-Djava.security.manager=allow')
           .config('spark.executor.extraJavaOptions','-Djava.security.manager=allow')
           .config('spark.python.worker.reuse','false')
           .config('spark.python.worker.faulthandler.enabled','true')
           .config('spark.sql.execution.pyspark.udf.faulthandler.enabled','true')
           .config('spark.ui.showConsoleProgress','false')
           .getOrCreate())
    spark.sparkContext.setLogLevel('WARN')
    SedonaContext.create(spark)
    return spark


if __name__=='__main__':
    s=create_spark()
    print(s.version,s.sql('SELECT ST_AsText(ST_Point(105.0,10.0)) AS point').first(),flush=True)
    print(s.sparkContext.parallelize([1,2,3],2).map(lambda x:x*x).collect(),flush=True)
    s.stop()
