"""Acquire independent *satellite products*, never label them field truth."""
import json
import zipfile
import hashlib
import struct
from collections import Counter
from concurrent.futures import ThreadPoolExecutor, as_completed

import numpy as np
import rasterio

from .acquire import ROOT, dump, session
from .download_covariates import download


def download_ranges(url, target):
    """Bounded, resumable HTTP range transfer for the large public GIS archive."""
    if target.exists():return download(url,target)
    s=session();head=s.head(url,timeout=30);head.raise_for_status()
    total=int(head.headers['Content-Length'])
    assert total<256*1024**2
    parts=target.parent/(target.name+'.chunks');parts.mkdir(parents=True,exist_ok=True)
    step=2*1024**2
    def fetch(start):
        end=min(total-1,start+step-1)
        p=parts/f'{start:012d}.bin'
        if p.exists() and p.stat().st_size==end-start+1:return p
        with session().get(url,headers={'Range':f'bytes={start}-{end}'},timeout=(20,90)) as r:
            assert r.status_code==206,(r.status_code,url)
            assert r.headers['Content-Range']==f'bytes {start}-{end}/{total}'
            data=r.content
            assert len(data)==end-start+1
            p.write_bytes(data)
        return p
    starts=list(range(0,total,step))
    with ThreadPoolExecutor(max_workers=6) as pool:
        futures=[pool.submit(fetch,i) for i in starts]
        for n,future in enumerate(as_completed(futures),1):
            future.result()
            if n%10==0:print('UNOSAT_PARTS',n,'/',len(starts),flush=True)
    part=target.with_suffix('.zip.part')
    with part.open('wb') as dst:
        for start in starts:dst.write((parts/f'{start:012d}.bin').read_bytes())
    assert part.stat().st_size==total
    part.replace(target)
    return download(url,target)


def inspect_unosat(target):
    import pyogrio
    uri='/vsizip/'+target.resolve().as_posix()+'/FL20180830VNM.gdb'
    infos=[];attributes=[];geometry_hashes=[]
    for name,kind in pyogrio.list_layers(uri):
        info=pyogrio.read_info(uri,layer=name)
        infos.append({k:(v.tolist() if hasattr(v,'tolist') else v) for k,v in info.items()})
        if not kind or 'Analysis_Extent' in name:continue
        _,tab=pyogrio.read_arrow(uri,layer=name,
            columns=['Sensor_Date','Water_Class','Water_StatusID','Field_Validation'],read_geometry=False)
        attributes.append({'layer':name,'rows':tab.num_rows,
            **{col:dict(Counter(str(v) for v in tab[col].to_pylist())) for col in tab.column_names}})
        if 'DongThapAnGiang' in name:
            h=hashlib.sha256();count=0
            with pyogrio.open_arrow(uri,layer=name,columns=[],use_pyarrow=True,batch_size=10000) as (meta,reader):
                for batch in reader:
                    for wkb in batch.column(meta['geometry_name']).to_pylist():
                        if wkb is None:h.update(b'NULL');continue
                        h.update(struct.pack('<Q',len(wkb)));h.update(wkb);count+=1
            geometry_hashes.append({'layer':name,'features':count,'ordered_geometry_sha256':h.hexdigest()})
    duplicate=len(geometry_hashes)==2 and geometry_hashes[0]['ordered_geometry_sha256']==geometry_hashes[1]['ordered_geometry_sha256']
    dump(target.parent/'layer_inventory.json',{'layers':infos,'pyogrio':pyogrio.__version__,'field_truth':False})
    dump(target.parent/'attribute_audit.json',attributes)
    audit={'layers':geometry_hashes,'identical_ordered_geometry':duplicate,
           'interpretation':'Do not count matching geometries across dates as independent observations. Origin of duplication unverified.',
           'use_for_accuracy_scoring':False,'use_for_training':False}
    dump(target.parent/'geometry_duplicate_audit.json',audit)
    return audit


def run():
    base=ROOT/'data/comparison'
    meta=base/'metadata'
    listing_url=('https://data.mendeley.com/public-api/datasets/kpftzmsyyz/files'
                 '?folder_id=529ade76-636e-433f-9392-01f60ff549bd&version=2&$start=0&$limit=1000')
    metadata=[download(listing_url,meta/'modis_mendeley_files_v2.json'),
              download('https://unosat.org/our_products/2681',meta/'unosat_2681.json')]
    entries=json.loads((meta/'modis_mendeley_files_v2.json').read_text(encoding='utf-8'))
    selected=[x for x in entries if x['filename'].startswith(('Flood_2018_','Flood_2020_'))
              and x['filename'].lower().endswith(('.tif','.tiff'))]
    by_name={x['filename']:x for x in entries}
    assert len(selected)==54, len(selected)
    def modis(entry):
        path=base/'modis'/entry['filename']
        rec=download(entry['content_details']['download_url'],path)
        assert rec['bytes']==entry['content_details']['size']
        assert rec['sha256']==entry['content_details']['sha256_hash'], 'Provider checksum mismatch'
        hdr=by_name.get(path.stem+'.hdr')
        if hdr:
            side=download(hdr['content_details']['download_url'],path.with_suffix('.hdr'))
            assert side['sha256']==hdr['content_details']['sha256_hash']
            rec['header_sidecar']=side
        with rasterio.open(path) as src:
            assert src.count==1 and src.crs is not None
            a=src.read(1)
            codes={str(float(k)):int(v) for k,v in zip(*np.unique(a,return_counts=True))}
            rec.update({'crs':str(src.crs),'width':src.width,'height':src.height,
                        'resolution':list(src.res),'nodata':src.nodata,'code_counts':codes})
        print('MODIS_OK',entry['filename'],flush=True)
        return rec
    records=[];errors=[]
    with ThreadPoolExecutor(max_workers=2) as pool:
        jobs={pool.submit(modis,e):e['filename'] for e in selected}
        for future in as_completed(jobs):
            try:records.append(future.result())
            except Exception as exc:errors.append({'file':jobs[future],'error':repr(exc)})
            dump(base/'download_inventory.json',{'modis':records,'errors':errors,'complete':False})
    event=json.loads((meta/'unosat_2681.json').read_text(encoding='utf-8'))['map_event']
    unosat=[]
    # GDB and SHP encode the same study; use the smaller 92 MB GDB archive.
    for key in ['gdp_link']:
        url=event.get(key)
        if not url:continue
        if url.startswith('/'):url='https://unosat.org'+url
        try:
            target=base/'unosat'/url.rsplit('/',1)[-1]
            rec=download_ranges(url,target)
            with zipfile.ZipFile(target) as z:
                assert z.testzip() is None
                rec['archive_members']=z.namelist()
            rec['geometry_audit']=inspect_unosat(target)
            unosat.append(rec)
            print('UNOSAT_OK',target.name,rec['bytes'],flush=True)
        except Exception as exc:errors.append({'file':url,'error':repr(exc)})
    result={'complete':len(records)==54 and bool(unosat) and not errors,
            'complete_means':'Download and file readability only; not scientific suitability for validation or training',
            'approved_training_labels':False,
            'approved_accuracy_reference':False,
            'modis':sorted(records,key=lambda x:x['path']),'unosat':unosat,
            'metadata':metadata,'errors':errors,
            'raw_download_bytes':sum(r['bytes']+r.get('header_sidecar',{}).get('bytes',0) for r in records+unosat+metadata),
            'field_ground_truth':False,
            'modis_dataset_doi':'10.17632/kpftzmsyyz.2',
            'modis_paper_doi':'10.1016/j.dib.2022.108268',
            'modis_license':'CC BY 4.0',
            'unosat_license':'CC BY-NC 3.0 according to published map',
            'limitations':[
                'MODIS: water class includes flood, lakes and ponds; not equivalent to GFM flood after reference water exclusion.',
                'MODIS class 2 is mixed water; code 0 combines non-water and outside-study NoData. Requires explicit study mask.',
                'MODIS filename DOY does not establish exact temporal support/availability; verify compositing before matching GFM dates.',
                'MODIS grid and cloud/interpolation effects require quality review; these are not field labels.',
                'UNOSAT 2018-08-16/28 is preliminary and explicitly not validated in the field.',
                'UNOSAT and GFM both use Sentinel-1; distinct producer is not full sensor/error independence.',
                'Downloaded UNOSAT DongThapAnGiang layers dated Aug 16 and Aug 28 have identical ordered geometry hashes; do not use as independent dates or ground truth. See geometry_duplicate_audit.json.',
                'Do not convert all territory outside positive polygons into negative labels without valid analysis footprint.',
                'Comparison files are downloaded only; not joined, scored or used to train any model.']}
    dump(base/'download_inventory.json',result)
    print('COMPARISON_COMPLETE',result['complete'],'BYTES',result['raw_download_bytes'],flush=True)
    if not result['complete']:raise RuntimeError('Incomplete comparison files; see inventory')


if __name__=='__main__':run()
