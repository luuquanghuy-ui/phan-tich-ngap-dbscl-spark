import numpy as np
import pytest
import rasterio
from rasterio.transform import from_origin
from pyproj import Transformer
from mekong.raster import decode, process_task


def test_nodata_excluded_and_reference_never_count_as_dry():
    flood=np.array([[1,0,255,1,1,1,1]],dtype='uint8')
    excluded=np.array([[0,0,0,1,0,0,0]],dtype='uint8')
    reference=np.array([[0,0,0,0,1,2,0]],dtype='uint8')
    flags=np.array([[0,0,0,0,0,0,2]],dtype='uint8')
    standard,strict=decode(flood,excluded,flags,reference)
    assert standard.tolist()==[[True,True,False,False,False,False,True]]
    assert strict.tolist()==[[True,True,False,False,False,False,False]]


def test_unknown_class_fails_instead_of_silently_counting():
    x=np.zeros((1,1),dtype='uint8')
    with pytest.raises(ValueError):decode(x+9,x,x,x)


def test_daily_union_no_duplicate_and_block_invariance(tmp_path):
    tr=from_origin(500000,1100000,20,20)
    togeo=Transformer.from_crs(32648,4326,always_xy=True)
    corners=[togeo.transform(x,y) for x,y in [(499999,1099919),(500081,1099919),(500081,1100001),(499999,1100001),(499999,1099919)]]
    aoi={'type':'Polygon','coordinates':[corners]}
    scene={}
    for name in ['ensemble_flood_extent','exclusion_mask','advisory_flags','reference_water_mask']:
        arr=np.zeros((4,4),dtype='uint8')
        if name=='ensemble_flood_extent':arr[0,0]=1;arr[0,1]=255
        path=tmp_path/(name+'.tif')
        with rasterio.open(path,'w',driver='GTiff',width=4,height=4,count=1,dtype='uint8',crs='EPSG:32648',transform=tr,nodata=255) as dst:dst.write(arr,1)
        scene[name]=str(path)
    task={'date':'2020-01-01','tile':'test','aoi':aoi,'scenes':[scene,scene],'block':2}
    rows=process_task(task)
    for policy in ['standard','strict']:
        r=[x for x in rows if x['policy']==policy]
        assert sum(x['valid_pixels'] for x in r)==15
        assert sum(x['flood_pixels'] for x in r)==1
    task['block']=4
    other=process_task(task)
    assert sum(r['valid_pixels'] for r in rows)==sum(r['valid_pixels'] for r in other)
    assert sum(r['flood_m2'] for r in rows)==pytest.approx(sum(r['flood_m2'] for r in other),rel=1e-4)
    from mekong.spatial import prepare_grid
    task['grid']=prepare_grid(scene['ensemble_flood_extent'],aoi,tmp_path,block=2)
    fast=process_task(task)
    for policy in ['standard','strict']:
        subset=[r for r in fast if r['policy']==policy]
        assert sum(r['valid_pixels'] for r in subset)==15
        assert sum(r['flood_pixels'] for r in subset)==1
    assert sum(r['flood_m2'] for r in fast)==pytest.approx(sum(r['flood_m2'] for r in rows),rel=1e-8)
