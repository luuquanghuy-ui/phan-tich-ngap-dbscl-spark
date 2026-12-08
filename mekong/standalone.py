"""Single-host Spark Standalone lab with a private loopback S3 endpoint."""
import argparse
import contextlib
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import time
from urllib.request import urlopen

import requests
import pyarrow.fs as fs
import pyspark

ROOT = Path(__file__).resolve().parents[1]
LAB = ROOT/'runtime/standalone_v5'
HOME = Path(pyspark.__file__).parent
ENDPOINT = '127.0.0.1:18337'
MASTER = 'spark://127.0.0.1:17080'
SOURCE = 'mekong/analysis/model_complete.parquet'


def wait(fn, process):
    for _ in range(100):
        if process.poll() is not None:
            raise RuntimeError(f'Service stopped: {process.args[0]}')
        try:
            if fn():
                return
        except (OSError, ValueError):
            pass
        time.sleep(1)
    raise TimeoutError('Service readiness timeout')


def master_state():
    port = 18088 if MASTER.endswith(':17081') else 18086
    with urlopen(f'http://127.0.0.1:{port}/json/', timeout=2) as response:
        return json.load(response)


def main(inspect=False, area=False):
    LAB.mkdir(parents=True, exist_ok=True)
    (LAB/'objects').mkdir(exist_ok=True)
    (LAB/'temp').mkdir(exist_ok=True)
    env = dict(os.environ, TEMP=str(LAB/'temp'), TMP=str(LAB/'temp'), SPARK_HOME=str(HOME), SPARK_LOCAL_IP='127.0.0.1',
               MEKONG_S3_ENDPOINT='http://'+ENDPOINT, SPARK_SCALA_VERSION='2.13')
    java_bin = str(Path(env['JAVA_HOME'])/'bin/java.exe') if env.get('JAVA_HOME') else 'java'
    java = [java_bin, '-Djava.security.manager=allow', '-Xmx384m', '-cp', str(HOME/'jars/*')]
    store = fs.S3FileSystem(anonymous=True, endpoint_override=ENDPOINT, scheme='http', region='us-east-1')
    with contextlib.ExitStack() as stack:
        def start(name, args):
            log = stack.enter_context((LAB/(name+'.log')).open('w'))
            proc = subprocess.Popen(args, env=env, cwd=LAB, stdout=log, stderr=subprocess.STDOUT)
            def stop():
                if proc.poll() is None:
                    proc.terminate()
                    proc.wait(timeout=20)
            stack.callback(stop)
            return proc
        weed = start('store', [str(ROOT/'runtime/seaweed/weed.exe'), 'mini','-dir=objects',
                               '-ip=127.0.0.1','-ip.bind=127.0.0.1','-admin.ui=false',
                               '-s3.port='+ENDPOINT.rsplit(':',1)[1],'-bucket=mekong'])
        wait(lambda: store.get_file_info('mekong').type == fs.FileType.Directory, weed)
        path = ROOT/('outputs/eda_area_v2/comparison_complete.parquet' if area else 'outputs/eda_v1/model_complete.parquet')
        local_hash = hashlib.sha256()
        with path.open('rb') as src:
            local_hash = hashlib.file_digest(src, 'sha256')
        with path.open('rb') as src:
            response = requests.put('http://'+ENDPOINT+'/'+SOURCE, data=src, timeout=120)
            response.raise_for_status()
        remote_hash = hashlib.sha256()
        with store.open_input_stream(SOURCE) as src:
            for chunk in iter(lambda: src.read(1<<20), b''):
                remote_hash.update(chunk)
        assert local_hash.digest() == remote_hash.digest()
        master = start('master', java+['org.apache.spark.deploy.master.Master',
                             '--host','127.0.0.1','--port',MASTER.rsplit(':',1)[1],'--webui-port',str(18088 if area else 18086)])
        wait(master_state, master)
        worker = start('worker', java+['org.apache.spark.deploy.worker.Worker','--host','127.0.0.1',
                             '--cores','4','--memory','3g','--webui-port',str(18089 if area else 18087),
                             '--work-dir',str(LAB/'work'),MASTER])
        wait(lambda: master_state()['aliveworkers'] == 1, worker)
        evidence = dict(master=MASTER, workers=master_state()['aliveworkers'], cores=4,
                        sha256=remote_hash.hexdigest(), bytes=path.stat().st_size)
        (LAB/'ready.json').write_text(json.dumps(evidence,indent=2))
        module = 'mekong.inspect_spark' if inspect else ('mekong.model_area' if area else 'mekong.model_final')
        subprocess.run([sys.executable,'-m',module,'--master',MASTER,
                        '--source','s3a://'+SOURCE],cwd=ROOT,env=env,check=True)


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--inspect', action='store_true')
    parser.add_argument('--area', action='store_true')
    args = parser.parse_args()
    if args.area:
        LAB = ROOT/'runtime/standalone_area'
        ENDPOINT = '127.0.0.1:18338'
        MASTER = 'spark://127.0.0.1:17081'
        SOURCE = 'mekong/analysis/area_comparison.parquet'
    main(args.inspect, args.area)
