"""Focused regression check for physical-area pixel weights."""
import tempfile
from pathlib import Path
import numpy as np
import rasterio
from rasterio.transform import from_origin
from shapely.geometry import box
from mekong.area_features import pixel_weights, TO_M

with tempfile.TemporaryDirectory() as folder:
    path = Path(folder)/'rain.tif'
    with rasterio.open(path,'w',driver='GTiff',height=1,width=2,count=1,
                       dtype='float32',crs='EPSG:4326',transform=from_origin(105,11,.05,.05)) as dst:
        dst.write(np.array([[10,20]],dtype='float32'),1)
    x0,y0 = TO_M.transform(105,10.95)
    x1,y1 = TO_M.transform(105.1,11)
    middle = (x0+x1)/2
    width = (x1-x0)*.3
    region = box(middle-.7*width,y0,middle+.3*width,y1)
    with rasterio.open(path) as src:
        weights = pixel_weights(src,[region]).toarray()[0]
        full_region = box(x0,y0,x1,y1)
        full_weights = pixel_weights(src,[full_region]).toarray()[0]
        np.testing.assert_allclose(full_weights.sum(),full_region.area,rtol=1e-9)
        np.testing.assert_allclose(full_weights @ np.array([10.,20.])/full_weights.sum(),15,rtol=1e-9)
    np.testing.assert_allclose(weights.sum(),region.area,rtol=1e-9)
    np.testing.assert_allclose(weights/weights.sum(),[.7,.3],rtol=1e-9)
    mean = weights@np.array([10.,20.])/weights.sum()
    np.testing.assert_allclose(mean,13,rtol=1e-9)
    variance = weights@np.array([100.,400.])/weights.sum()-mean**2
    np.testing.assert_allclose(variance,21,rtol=1e-9)
    print('PASS: physical intersection areas, 70/30 weights, mean 13, variance 21')
