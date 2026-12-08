"""Run the complete Standalone workflow on all project inputs."""
import argparse
from datetime import datetime
import hashlib
import json
import os
from pathlib import Path
import runpy
import sys

HERE=Path(__file__).resolve().parent
ROOT=HERE.parents[1]
sys.path.insert(0,str(ROOT))
STEPS=sorted(HERE.glob('[0-9][0-9]_*.py'))


def main():
    parser=argparse.ArgumentParser()
    parser.add_argument('--until',type=int,default=10,choices=range(1,11))
    parser.add_argument('--recompute-raster',action='store_true',
                        help='Tinh lai toan bo raster thay vi dung cache day du da co')
    args=parser.parse_args()
    if os.name=='nt' and not os.environ.get('JAVA_HOME'):
        import winreg
        with winreg.OpenKey(winreg.HKEY_LOCAL_MACHINE,r'SOFTWARE\JavaSoft\JDK') as key:
            version=winreg.EnumKey(key,0)
        with winreg.OpenKey(winreg.HKEY_LOCAL_MACHINE,'SOFTWARE\\JavaSoft\\JDK\\'+version) as key:
            os.environ['JAVA_HOME']=winreg.QueryValueEx(key,'JavaHome')[0]
    output=ROOT/'outputs/full'/datetime.now().strftime('%Y%m%d_%H%M%S_%f')
    output.mkdir(parents=True)
    hashes={p.name:hashlib.sha256(p.read_bytes()).hexdigest() for p in (ROOT/'mekong').glob('*.py')}
    services=[]
    state=dict(ROOT=ROOT,HERE=HERE,OUT=output,RUN_DIR=output,SERVICE_ROOT=ROOT/'runtime/full_workflow',PARTITIONS=16,
               RECOMPUTE_RASTER=args.recompute_raster,SERVICES=services)
    completed=[]
    try:
        for step in STEPS[:args.until]:
            print('\n'+step.name,flush=True)
            spark=state.get('spark')
            if spark and not spark.sparkContext._jsc is None:
                spark.sparkContext.setJobGroup(step.stem,step.stem)
            state=runpy.run_path(str(step),init_globals=state,run_name='__main__')
            completed.append(step.name)
    finally:
        spark=state.get('spark')
        if spark:
            spark.stop()
        # Dừng dịch vụ theo thứ tự ngược sau khi driver đã dừng.
        for process,log in reversed(services):
            if process.poll() is None:
                process.terminate()
                process.wait(timeout=30)
            log.close()
        unchanged=all(hashlib.sha256((ROOT/'mekong'/name).read_bytes()).hexdigest()==digest
                      for name,digest in hashes.items())
        result=dict(completed=completed,production_python_unchanged=unchanged,
                    mode='Spark Standalone',full_catalog=True,recompute_raster=args.recompute_raster,
                    output=str(output))
        (output/'run_check.json').write_text(json.dumps(result,indent=2),encoding='utf-8')
        print('Ket qua',output,flush=True)
        assert unchanged


if __name__=='__main__':
    main()
