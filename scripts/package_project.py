"""Bundle source, provenance and report; omit raw rasters, venv, jars and large tables."""
from pathlib import Path
from zipfile import ZipFile,ZIP_DEFLATED
import json
import hashlib

root=Path(__file__).resolve().parents[1]
out=root/'outputs/analysis'
verification=json.loads((out/'verification.json').read_text(encoding='utf-8'))
if not verification['passed']:raise RuntimeError('Cannot package a failed analysis')
files=set()
for directory in [root/'mekong',root/'tests',root/'scripts',root/'docs',root/'assets',root/'results',root/'data/aoi',root/'data/source_metadata',out/'figures',root/'outputs/validation']:
    for p in directory.rglob('*'):
        if p.is_file() and '__pycache__' not in p.parts and p.suffix.lower() in ['.py','.mjs','.ps1','.json','.geojson','.md','.csv','.png','.html']:
            files.add(p)
for p in root.iterdir():
    if p.is_file() and p.name!='PACKAGE_MANIFEST.json' and p.suffix.lower() in ['.py','.mjs','.ps1','.txt','.md','.json','.html']:files.add(p)
for p in out.iterdir():
    if p.is_file() and p.suffix.lower() in ['.docx','.md','.json','.csv','.html']:files.add(p)
for name in ['selected_items.json','sample_items.json','2018.json','2020.json','2024.json','2025.json']:
    p=root/'data/catalog'/name
    if p.exists():files.add(p)
for name in ['screening.json','metadata_repairs.json','missing_assets.json','catalog_summary.json']:
    p=root/'outputs'/name
    if p.exists():files.add(p)
jar_manifest=root/'runtime/jars/manifest.json'
if jar_manifest.exists():files.add(jar_manifest)
bundle=root/'outputs/archive/DO_AN_MEKONG_MA_NGUON_VA_BAO_CAO.zip'
bundle.parent.mkdir(parents=True,exist_ok=True)
with ZipFile(bundle,'w',compression=ZIP_DEFLATED,compresslevel=6) as z:
    for p in sorted(files):z.write(p,'mekong_flood/'+p.relative_to(root).as_posix())
record={'file':bundle.name,'bytes':bundle.stat().st_size,
        'sha256':hashlib.sha256(bundle.read_bytes()).hexdigest(),'files':len(files),
        'omitted':'raw TIFF, processed Parquet, annual/daily Parquet, venv, JAR binaries; use run.ps1 to reproduce'}
(root/'outputs/archive/PACKAGE_MANIFEST.json').write_text(json.dumps(record,indent=2),encoding='utf-8')
print(json.dumps(record,indent=2))
