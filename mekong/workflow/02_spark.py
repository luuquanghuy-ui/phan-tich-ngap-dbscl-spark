

# Full create_spark() implementation copied verbatim from mekong/spark.py.
# Read its body before the call below. Sedona is registered inside this function.
import os
import sys
from pathlib import Path


def create_spark(master='local[2]', partitions=8):
    root=Path(__file__).resolve().parents[2]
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
    if len(jars)<2:raise RuntimeError('Run bootstrap_jars.py first')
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
           # Executor là tiến trình riêng, cần biết Python và mã dự án ở đâu.
           .config('spark.pyspark.python',short(sys.executable))
           .config('spark.executorEnv.PYTHONPATH',str(root))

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



# Kiến trúc đầy đủ trên máy hiện tại gồm kho S3, master, worker và driver.
# Các hàm bên dưới khởi động tiến trình thật; SERVICES giữ chúng để runner dừng khi thoát.
import subprocess
import time
import json
from urllib.request import urlopen
import pyspark
import pyarrow.fs as fs

MASTER='spark://127.0.0.1:17082'
MASTER_UI='http://127.0.0.1:18090'
WORKER_UI='http://127.0.0.1:18091'
S3_ENDPOINT='127.0.0.1:18339'
SERVICE_DIR=SERVICE_ROOT
SERVICE_DIR.mkdir(parents=True,exist_ok=True)
(SERVICE_DIR/'objects').mkdir(exist_ok=True)
(SERVICE_DIR/'temp').mkdir(exist_ok=True)
os.environ['MEKONG_S3_ENDPOINT']='http://'+S3_ENDPOINT
service_env=dict(os.environ,SPARK_HOME=str(Path(pyspark.__file__).parent),
                 SPARK_LOCAL_IP='127.0.0.1',SPARK_SCALA_VERSION='2.13',
                 TEMP=str(SERVICE_DIR/'temp'),TMP=str(SERVICE_DIR/'temp'))
java_home=Path(os.environ['JAVA_HOME'])
java=[str(java_home/'bin/java.exe'),'-Djava.security.manager=allow','-Xmx384m',
      '-cp',str(Path(pyspark.__file__).parent/'jars/*')]

def start_service(name,command):
    # Mỗi dịch vụ ghi log riêng, không trộn với bảng kết quả trong terminal.
    log=(SERVICE_DIR/(name+'.log')).open('a',encoding='utf-8')
    process=subprocess.Popen(command,cwd=SERVICE_DIR,env=service_env,
                             stdout=log,stderr=subprocess.STDOUT)
    SERVICES.append((process,log))
    return process

def wait_service(probe,process):
    for attempt in range(100):
        if process.poll() is not None:
            raise RuntimeError('Dich vu da dung; xem log trong runtime/.')
        try:
            if probe():
                return
        except (OSError,ValueError):
            pass
        time.sleep(1)
    raise TimeoutError('Dich vu chua san sang sau 100 lan kiem tra')

def master_status():
    with urlopen(MASTER_UI+'/json/',timeout=2) as response:
        return json.load(response)

# SeaweedFS cung cấp giao thức S3 để Spark đọc bảng feature và ghi model/dự đoán.
store=fs.S3FileSystem(anonymous=True,endpoint_override=S3_ENDPOINT,scheme='http',region='us-east-1')
weed=start_service('seaweedfs',[
    str(ROOT/'runtime/seaweed/weed.exe'),'mini','-dir=objects',
    '-ip=127.0.0.1','-ip.bind=127.0.0.1','-admin.ui=false',
    '-s3.port=18339','-bucket=mekong','-volume.max=3'])
wait_service(lambda: store.get_file_info('mekong').type==fs.FileType.Directory,weed)

# Master nhận đăng ký worker và cấp tài nguyên cho ứng dụng.
master_process=start_service('master',java+[
    'org.apache.spark.deploy.master.Master','--host','127.0.0.1',
    '--port','17082','--webui-port','18090'])
wait_service(master_status,master_process)

# Worker có bốn core và 3 GiB để khởi chạy executor; tất cả tiến trình cùng máy.
worker_process=start_service('worker',java+[
    'org.apache.spark.deploy.worker.Worker','--host','127.0.0.1',
    '--cores','4','--memory','3g','--webui-port','18091',
    '--work-dir',str(SERVICE_DIR/'work'),MASTER])
wait_service(lambda: master_status()['aliveworkers']==1,worker_process)

# Driver kết nối master, nhận executor rồi mới gửi các task xử lý dữ liệu.
spark=create_spark(MASTER,PARTITIONS)
spark.sparkContext.setJobGroup('02_kien_truc','Kiem tra executor JVM va Python')
assert spark.range(2).count()==2
assert spark.sparkContext.parallelize([1,2],2).map(lambda value:value*value).collect()==[1,4]
print('Master UI',MASTER_UI)
print('Worker UI',WORKER_UI)
print('S3 endpoint','http://'+S3_ENDPOINT)

spark.sparkContext.setJobGroup('02_spark','Khoi tao Spark')
print('Spark',spark.version)
print('Master',spark.sparkContext.master)
print('UI',spark.sparkContext.uiWebUrl)
print('Shuffle partitions',spark.conf.get('spark.sql.shuffle.partitions'))
print('Default parallelism',spark.sparkContext.defaultParallelism)
