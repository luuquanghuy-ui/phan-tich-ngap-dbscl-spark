"""Record reproducibility context; total RAM is not peak process memory."""
from datetime import datetime,timezone
from importlib.metadata import version,PackageNotFoundError
import os
import platform
import subprocess
import sys
from .acquire import ROOT,dump


def capture(out=None):
    info={'captured_utc':datetime.now(timezone.utc).isoformat(),'python':sys.version,
          'executable':sys.executable,'platform':platform.platform(),'logical_cpus':os.cpu_count(),
          'memory_scope':'Installed physical RAM only; peak process memory not measured.'}
    if os.name=='nt':
        import ctypes
        class Memory(ctypes.Structure):
            _fields_=[('length',ctypes.c_ulong),('load',ctypes.c_ulong)]+[(x,ctypes.c_ulonglong) for x in
                       ['total_phys','available_phys','total_page','available_page','total_virtual','available_virtual','extended']]
        m=Memory();m.length=ctypes.sizeof(m)
        if ctypes.windll.kernel32.GlobalMemoryStatusEx(ctypes.byref(m)):
            info['physical_ram_bytes']=m.total_phys
    packages={}
    for name in ['pyspark','apache-sedona','rasterio','shapely','pyproj','numpy','pandas','pyarrow','matplotlib','requests']:
        try:packages[name]=version(name)
        except PackageNotFoundError:packages[name]=None
    info['packages']=packages
    try:
        r=subprocess.run(['java','-version'],capture_output=True,text=True,timeout=15)
        info['java_version']=(r.stderr or r.stdout).strip()
    except Exception as e:info['java_version_error']=str(e)
    dump((out or ROOT/'outputs/analysis')/'environment.json',info)
    return info


if __name__=='__main__':print(capture())
