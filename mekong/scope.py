"""Verify Vietnam-only administrative scope and negative controls in actual raster masks."""
import json
from contextlib import ExitStack
from shapely.geometry import shape,Point
from pyproj import Transformer
import rasterio
from .acquire import ROOT,PROVINCES,dump

def check():
    provinces=json.loads((ROOT/'data/aoi/provinces_2020.geojson').read_text(encoding='utf-8'))['features']
    aoi_doc=json.loads((ROOT/'data/aoi/mekong_2020.geojson').read_text(encoding='utf-8'))
    aoi=shape(aoi_doc['features'][0]['geometry'])
    assert len(provinces)==13
    assert {x['properties']['shapeName'] for x in provinces}==set(PROVINCES)
    assert {x['properties']['shapeGroup'] for x in provinces}=={'VNM'}
    inputs=json.loads((ROOT/'outputs/analysis/input_tasks.json').read_text(encoding='utf-8'))
    paths=sorted({x['grid_path'] for x in inputs})
    controls=[('Phnom Penh, Cambodia',104.92,11.56,False),
              ('Outside Vietnam AOI in Cambodia',104.80,11.80,False),
              ('Ho Chi Minh City outside selected Delta AOI',106.70,10.77,False),
              ('Can Tho, Vietnam',105.785,10.045,True)]
    results=[]
    with ExitStack() as stack:
        grids=[stack.enter_context(rasterio.open(p)) for p in paths]
        for label,lon,lat,expected_inside in controls:
            geometric=bool(aoi.covers(Point(lon,lat)))
            samples=[]
            for src in grids:
                x,y=Transformer.from_crs(4326,src.crs,always_xy=True).transform(lon,lat)
                row,col=src.index(x,y)
                if 0<=row<src.height and 0<=col<src.width:
                    samples.append(int(src.read(1,window=rasterio.windows.Window(col,row,1,1))[0,0]))
            retained=any(v>0 for v in samples)
            assert geometric==expected_inside and retained==expected_inside,(label,geometric,samples)
            results.append({'location':label,'longitude':lon,'latitude':lat,'expected_inside':expected_inside,
                            'inside_polygon':geometric,'grid_labels':samples,'retained_by_lookup':retained})
    result={'passed':True,'country_iso3':'VNM','boundary_year':2020,'province_count':13,
            'province_names':PROVINCES,'controls':results,
            'scope':'Vietnam Mekong Delta only, not entire Vietnam or transboundary Mekong basin',
            'limitation':'Pixel-centre masking of the selected historical boundary; not a legal border survey or exact fractional clipping of boundary pixels.'}
    dump(ROOT/'outputs/analysis/country_scope.json',result)
    print(json.dumps(result,ensure_ascii=True))

if __name__=='__main__':check()
