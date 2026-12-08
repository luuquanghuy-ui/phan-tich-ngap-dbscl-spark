"""Static AOI/grid lookup built once per native tile, reused by every date.

Only boundary and georeferencing enter this lookup; no flood labels or dates.
"""
import hashlib
import json
from pathlib import Path
import numpy as np
import rasterio
from rasterio.features import geometry_mask,geometry_window
from rasterio.windows import Window
from rasterio.warp import transform_geom
from pyproj import Transformer,Proj


def prepare_grid(template_path,aoi,root,block=512):
    with rasterio.open(template_path) as src:
        descriptor={'aoi':aoi,'crs':src.crs.to_wkt(),'transform':list(src.transform),
                    'shape':src.shape,'block':block,'implementation':hashlib.sha256(Path(__file__).read_bytes()).hexdigest()}
        tag=hashlib.sha256(json.dumps(descriptor,sort_keys=True).encode()).hexdigest()[:16]
        folder=Path(root)/'data/spatial';folder.mkdir(parents=True,exist_ok=True)
        path=folder/(tag+'.tif');meta_path=folder/(tag+'.json')
        if path.exists() and meta_path.exists():return json.loads(meta_path.read_text(encoding='utf-8'))
        geom=transform_geom(4326,src.crs,aoi)
        b=geometry_window(src,[geom]).intersection(Window(0,0,src.width,src.height))
        col0=int(b.col_off)//block*block;row0=int(b.row_off)//block*block
        to_grid=Transformer.from_crs(src.crs,6933,always_xy=True)
        to_geo=Transformer.from_crs(src.crs,4326,always_xy=True)
        proj=Proj(src.crs)
        native_area=abs(src.transform.a*src.transform.e-src.transform.b*src.transform.d)
        blocks=[]
        profile=src.profile.copy()
        profile.update(driver='GTiff',dtype='uint32',count=1,nodata=0,tiled=True,
                       blockxsize=512,blockysize=512,compress='LZW',BIGTIFF='IF_SAFER')
        temp=path.with_suffix('.part.tif')
        with rasterio.open(temp,'w',**profile) as dst:
            for row in range(row0,min(src.height,int(b.row_off+b.height)),block):
                for col in range(col0,min(src.width,int(b.col_off+b.width)),block):
                    w=Window(col,row,min(block,src.width-col),min(block,src.height-row))
                    inside=geometry_mask([geom],(int(w.height),int(w.width)),src.window_transform(w),invert=True)
                    if not inside.any():continue
                    rr,cc=np.nonzero(inside)
                    xx,yy=src.transform @ (col+cc+.5,row+rr+.5)
                    x,y=to_grid.transform(xx,yy)
                    labels=np.floor(np.asarray(x)/1000).astype('int64')*100000+np.floor(np.asarray(y)/1000).astype('int64')
                    if np.any((labels<=0)|(labels>=2**32)):raise ValueError('Grid encoding not valid outside this AOI')
                    grid=np.zeros(inside.shape,dtype='uint32');grid[inside]=labels.astype('uint32')
                    dst.write(grid,1,window=w)
                    xc,yc=src.transform @ (col+w.width/2,row+w.height/2)
                    lon,lat=to_geo.transform(xc,yc);scale=float(proj.get_factors(lon,lat).areal_scale)
                    corners=[src.transform @ (col+dx,row+dy) for dx,dy in [(0,0),(w.width,0),(0,w.height),(w.width,w.height)]]
                    ls,bs=to_geo.transform(*zip(*corners))
                    spread=float(np.max(abs(np.asarray(proj.get_factors(ls,bs).areal_scale)/scale-1)))
                    blocks.append({'window':[col,row,int(w.width),int(w.height)],'area':native_area/scale,'spread':spread})
        temp.replace(path)
        result={'path':str(path),'blocks':blocks,'crs':src.crs.to_wkt(),'transform':list(src.transform),'shape':list(src.shape)}
        meta_path.write_text(json.dumps(result),encoding='utf-8')
        return result
