

import json
from pathlib import Path
import shutil
from mekong.acquire import dump
from collections import defaultdict

# Original helper functions from mekong/raster.py.
def paths_for_item(item, root):
    from mekong.acquire import asset_path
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


# Đọc toàn bộ danh mục đã chọn; giữ tất cả ngày, cảnh và task của bản phân tích.
items = json.loads((ROOT/'data/catalog/selected_items.json').read_text(encoding='utf-8'))
aoi = json.loads((ROOT/'data/aoi/mekong_2020.geojson').read_text(encoding='utf-8'))['features'][0]['geometry']
chosen_days = sorted({item['properties']['datetime'][:10] for item in items})
items = [item for item in items if item['properties']['datetime'][:10] in chosen_days]
tasks = make_tasks(items,aoi,ROOT,512)

# Reuse the frozen lookup metadata; source TIFFs and lookups are read only.
frozen = json.loads((ROOT/'outputs/analysis/input_tasks.json').read_text(encoding='utf-8'))
grid_paths = {task['tile']:task['grid_path'] for task in frozen}
frozen_outputs = {(t['date'],t['tile']):t['output'] for t in frozen}
loaded_grids={}
for task in tasks:
    metadata = Path(grid_paths[task['tile']]).with_suffix('.json')
    # Các ngày cùng tile dùng chung một dictionary lookup trong bộ nhớ.
    if task['tile'] not in loaded_grids:
        loaded_grids[task['tile']]=json.loads(metadata.read_text(encoding='utf-8'))
    task['grid']=loaded_grids[task['tile']]
    task['output'] = str(OUT/'extraction'/(task['date']+'_'+task['tile']+'.parquet'))
    # Dùng lại toàn bộ kết quả raster đã có như cơ chế cache của pipeline gốc.
    # Sao chép cache vào lượt mới; mọi file kết quả và metrics ghi trong folder mới.
    target=Path(task['output'])
    original=Path(frozen_outputs[(task['date'],task['tile'])])
    if not RECOMPUTE_RASTER and original.exists() and not target.exists():
        target.parent.mkdir(parents=True,exist_ok=True)
        shutil.copy2(original,target)
# Giống input_tasks.json của pipeline, chỉ ghi thông tin tóm tắt để tránh
# lặp lại hình AOI và danh sách block hàng nghìn lần trong file JSON.
dump(OUT/'tasks.json',[
    dict({k:v for k,v in task.items() if k not in ['aoi','scenes','grid']},
         grid_path=task['grid']['path']) for task in tasks
])
print('So task',len(tasks))
print('Ngay',chosen_days)
print('Task dau', {k:v for k,v in tasks[0].items() if k not in ['aoi','scenes','grid']})
print('Mot scene',tasks[0]['scenes'][0])
assert tasks and all(Path(path).exists() for task in tasks for scene in task['scenes'] for path in scene.values())
