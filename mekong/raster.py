"""Daily native-grid union, explicit observation masks, and equal-area cell indexing.

Area is corrected using the native projection areal scale at each block centre;
the within-block scale spread is recorded, rather than claiming exact geodesic area.
"""
from contextlib import ExitStack
from collections import defaultdict
import json
import math
from pathlib import Path
import numpy as np
import rasterio
from rasterio.features import geometry_mask, geometry_window
from rasterio.windows import Window
from rasterio.warp import transform_geom
from pyproj import CRS, Proj, Transformer


def decode(flood, exclusion, advisory, reference):
    """Standard retains advisory flags; strict removes all flagged observations."""
    for arr, allowed in [(flood, [0, 1, 255]), (exclusion, [0, 1, 255]),
                         (advisory, [0, 1, 2, 3, 255]), (reference, [0, 1, 2, 255])]:
        unexpected = np.setdiff1d(np.unique(arr), allowed)
        if unexpected.size:
            raise ValueError(f'Unrecognised class values: {unexpected.tolist()}')
    standard = np.isin(flood, [0, 1]) & (exclusion == 0) & (reference == 0) & (advisory != 255)
    strict = standard & (advisory == 0)
    return standard, strict


def paths_for_item(item, root):
    from .acquire import asset_path
    # asset_path uses the project root; each path is serialized for local Spark workers.
    return {k: str(asset_path(item['assets'][k]['href'])) for k in
            ['ensemble_flood_extent', 'exclusion_mask', 'advisory_flags', 'reference_water_mask']}


def make_tasks(items, aoi, root, block=512):
    groups = defaultdict(list)
    for item in items:
        groups[(item['properties']['datetime'][:10], item['properties']['Equi7Tile'])].append(item)
    tasks = []
    for (date, tile), group in sorted(groups.items()):
        tasks.append({'date': date, 'tile': tile, 'aoi': aoi, 'block': block,
                      'scenes': [paths_for_item(x, root) for x in group],
                      'item_ids': [x['id'] for x in group]})
    return tasks


def process_task(task):
    """Return one additive cell record per date/tile/policy; disjoint tiles merge later."""
    if 'grid' in task:return process_lut_task(task)
    with ExitStack() as stack:
        scenes = [{k: stack.enter_context(rasterio.open(v)) for k, v in scene.items()}
                  for scene in task['scenes']]
        template = scenes[0]['ensemble_flood_extent']
        for scene in scenes:
            for src in scene.values():
                if src.count != 1 or src.crs != template.crs or src.transform != template.transform or src.shape != template.shape:
                    raise ValueError('Layer grid mismatch; explicit reprojection required, cannot silently combine')
        geom = transform_geom('EPSG:4326', template.crs, task['aoi'])
        try:
            bounds = geometry_window(template, [geom]).intersection(Window(0, 0, template.width, template.height))
        except rasterio.errors.WindowError:
            return []
        to_grid = Transformer.from_crs(template.crs, 6933, always_xy=True)
        to_geo = Transformer.from_crs(template.crs, 4326, always_xy=True)
        native_proj = Proj(template.crs)
        native_area = abs(template.transform.a * template.transform.e - template.transform.b * template.transform.d)
        if template.crs.is_geographic or native_area <= 0:
            raise ValueError('Expected projected native grid with metre units')
        totals = defaultdict(lambda: np.zeros(4, dtype='float64'))
        largest_scale_spread = 0.0
        block_size = task.get('block', 512)
        for row in range(int(bounds.row_off), int(bounds.row_off+bounds.height), block_size):
            for col in range(int(bounds.col_off), int(bounds.col_off+bounds.width), block_size):
                win=Window(col, row, min(block_size, int(bounds.col_off+bounds.width)-col),
                           min(block_size, int(bounds.row_off+bounds.height)-row))
                sh=(int(win.height), int(win.width))
                inside=geometry_mask([geom], sh, template.window_transform(win), invert=True)
                if not inside.any(): continue
                valid = [np.zeros(sh, dtype=bool), np.zeros(sh, dtype=bool)]
                wet = [np.zeros(sh, dtype=bool), np.zeros(sh, dtype=bool)]
                for scene in scenes:
                    flood=scene['ensemble_flood_extent'].read(1, window=win)
                    if not np.any((flood != 255) & inside): continue
                    standard, strict=decode(flood, scene['exclusion_mask'].read(1,window=win),
                        scene['advisory_flags'].read(1,window=win), scene['reference_water_mask'].read(1,window=win))
                    for index,mask in enumerate([standard,strict]):
                        mask &= inside
                        valid[index] |= mask
                        wet[index] |= (flood == 1) & mask
                union=valid[0]
                if not union.any():continue
                rr,cc=np.nonzero(union)
                xx,yy=template.transform * (cc+col+0.5,rr+row+0.5)
                gx,gy=to_grid.transform(xx,yy)
                ix=np.floor(np.asarray(gx)/1000).astype('int64')
                iy=np.floor(np.asarray(gy)/1000).astype('int64')
                keys=ix*100000+iy
                # Correction evaluated at block centre; spread quantifies approximation.
                xc,yc=template.transform * (col+win.width/2,row+win.height/2)
                lon,lat=to_geo.transform(xc,yc)
                scale=float(native_proj.get_factors(lon,lat).areal_scale)
                area=native_area/scale
                corners=[template.transform*(col+dx,row+dy) for dx,dy in
                         [(0,0),(win.width,0),(0,win.height),(win.width,win.height)]]
                ls,bs=to_geo.transform(*zip(*corners))
                corner_scales=np.asarray(native_proj.get_factors(ls,bs).areal_scale)
                largest_scale_spread=max(largest_scale_spread,float(np.max(abs(corner_scales/scale-1))))
                for policy_index,policy in enumerate(['standard','strict']):
                    keep=valid[policy_index][rr,cc]
                    if not keep.any():continue
                    unique,inverse=np.unique(keys[keep],return_inverse=True)
                    counts=np.bincount(inverse)
                    floods=np.bincount(inverse,weights=wet[policy_index][rr,cc][keep])
                    for key,n,f in zip(unique,counts,floods):
                        totals[(policy,int(key))] += [n,f,n*area,f*area]
        return [{'date':task['date'],'tile':task['tile'],'policy':policy,
                 'gx':key//100000,'gy':key%100000,
                 'valid_pixels':int(v[0]),'flood_pixels':int(v[1]),
                 'valid_m2':float(v[2]),'flood_m2':float(v[3]),
                 'max_scale_spread':largest_scale_spread}
                for (policy,key),v in totals.items()]


def process_lut_task(task):
    with ExitStack() as stack:
        grid=stack.enter_context(rasterio.open(task['grid']['path']))
        scenes=[{k:stack.enter_context(rasterio.open(v)) for k,v in scene.items()} for scene in task['scenes']]
        for scene in scenes:
            for src in scene.values():
                if src.count!=1 or src.crs!=grid.crs or src.transform!=grid.transform or src.shape!=grid.shape:
                    raise ValueError('Layer/grid lookup misalignment')
        totals=defaultdict(lambda:np.zeros(4,dtype='float64'))
        spread=0.0
        for block in task['grid']['blocks']:
            win=Window(*block['window']);labels=grid.read(1,window=win);inside=labels>0
            valid=[np.zeros(labels.shape,dtype=bool),np.zeros(labels.shape,dtype=bool)]
            wet=[np.zeros(labels.shape,dtype=bool),np.zeros(labels.shape,dtype=bool)]
            for scene in scenes:
                f=scene['ensemble_flood_extent'].read(1,window=win)
                if not np.any((f!=255)&inside):continue
                masks=decode(f,scene['exclusion_mask'].read(1,window=win),
                    scene['advisory_flags'].read(1,window=win),scene['reference_water_mask'].read(1,window=win))
                for i,m in enumerate(masks):
                    m &= inside;valid[i] |= m;wet[i] |= m&(f==1)
            if not valid[0].any():continue
            spread=max(spread,block['spread'])
            for i,policy in enumerate(['standard','strict']):
                if not valid[i].any():continue
                keys,inverse=np.unique(labels[valid[i]],return_inverse=True)
                counts=np.bincount(inverse);floods=np.bincount(inverse,weights=wet[i][valid[i]])
                for key,n,f in zip(keys,counts,floods):
                    totals[(policy,int(key))]+=[n,f,n*block['area'],f*block['area']]
        return [{'date':task['date'],'tile':task['tile'],'policy':policy,'gx':key//100000,'gy':key%100000,
                 'valid_pixels':int(v[0]),'flood_pixels':int(v[1]),'valid_m2':float(v[2]),'flood_m2':float(v[3]),
                 'max_scale_spread':spread} for (policy,key),v in totals.items()]


def process_partition(tasks):
    # Bound GDAL cache separately from Spark executor memory, retain no image stack.
    with rasterio.Env(GDAL_CACHEMAX=64*1024*1024, GDAL_NUM_THREADS='1'):
        for task in tasks:
            yield from process_task(task)
