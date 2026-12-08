"""Read public metadata and product definitions before implementing class decoding."""
import json
import re
from pathlib import Path
import requests
import sys
sys.stdout.reconfigure(encoding='utf-8')
import argparse
parser=argparse.ArgumentParser()
parser.add_argument('--refresh',action='store_true')
args=parser.parse_args()

root = Path(__file__).resolve().parents[1]
out = root / 'data' / 'source_metadata'
out.mkdir(parents=True, exist_ok=True)
session = requests.Session()
for release in ['gbHumanitarian', 'gbOpen']:
    if not args.refresh and (out/f'boundary_{release}.json').exists() and (out/f'boundary_{release}.geojson').exists():
        print(release,'using frozen cached boundary',flush=True)
        continue
    url = f'https://www.geoboundaries.org/api/current/{release}/VNM/ADM1/'
    r = session.get(url, timeout=60)
    print(release, r.status_code, flush=True)
    if r.ok:
        meta = r.json()
        (out / f'boundary_{release}.json').write_text(json.dumps(meta, indent=2), encoding='utf-8')
        if isinstance(meta, dict) and 'gjDownloadURL' in meta:
            g = session.get(meta['gjDownloadURL'], timeout=90)
            g.raise_for_status()
            (out / f'boundary_{release}.geojson').write_bytes(g.content)
            print(meta.get('boundaryYearRepresented'), meta.get('boundarySource'), meta.get('boundaryLicense'), flush=True)
            print([f['properties'] for f in g.json()['features']][:2], flush=True)
url='https://extwiki.eodc.eu/en/GFM/PUM/Products'
if args.refresh or not (out/'gfm_products.html').exists():
    r=session.get(url, timeout=60)
    r.raise_for_status()
    (out/'gfm_products.html').write_text(r.text, encoding='utf-8')
text=re.sub('<[^>]+>', ' ', (out/'gfm_products.html').read_text(encoding='utf-8'))
text=re.sub(r'\s+', ' ', text)
for term in ['3.3.', '3.4.', '3.5.', '3.6.', 'Reference Water Mask', '255', 'Advisory Flags']:
    for m in list(re.finditer(re.escape(term), text))[-3:]:
        print(term, text[max(0,m.start()-100):m.start()+2100], flush=True)
