from pathlib import Path
import hashlib
import json
import requests

root=Path(__file__).resolve().parents[1]
dest=root/'runtime/jars'
dest.mkdir(parents=True,exist_ok=True)
artifacts=[('org/apache/sedona','sedona-spark-shaded-4.0_2.13','1.9.1'),
           ('org/datasyslab','geotools-wrapper','1.9.1-33.5')]
manifest=[]
for group,name,version in artifacts:
    filename=f'{name}-{version}.jar'
    path=dest/filename
    url=f'https://repo.maven.apache.org/maven2/{group}/{name}/{version}/{filename}'
    if not path.exists():
        r=requests.get(url,timeout=180);r.raise_for_status();path.write_bytes(r.content)
    manifest.append({'name':name,'version':version,'url':url,'bytes':path.stat().st_size,
                     'sha256':hashlib.sha256(path.read_bytes()).hexdigest()})
    print(filename,path.stat().st_size,flush=True)
(dest/'manifest.json').write_text(json.dumps(manifest,indent=2),encoding='utf-8')
