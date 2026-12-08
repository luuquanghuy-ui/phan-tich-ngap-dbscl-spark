"""Assemble a reproducible student hand-in with the executed results."""
import csv
import hashlib
import json
from pathlib import Path
from zipfile import ZipFile, ZIP_DEFLATED

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT/'outputs/final'
def load(path):
    return json.loads(path.read_text(encoding='utf-8-sig'))


def main():
    manifest = load(OUT/'manifest.json')
    winner = load(OUT/'decision.json')['model']
    val = load(OUT/'validation.json')
    test = load(OUT/'test_metrics.json')
    analysis = ROOT/'outputs/analysis'
    assert load(analysis/'verification.json')['passed']
    counts = {y: sum(r['count'] for r in manifest['counts'] if r['year']==y) for y in (2018,2020,2024,2025)}
    for key,m in test.items():
        assert m['tp']+m['tn']+m['fn']+m['fp']==m['n']
        assert 0<=m['average_precision']<=1 and 0<=m['roc_auc']<=1
        if 'matched' not in key:
            assert m['n']==counts[int(key[:4])]
    lines = ['# Phân tích ngập tại Đồng bằng sông Cửu Long bằng Apache Spark','',
             'IS405','',
             '## Câu hỏi và đóng góp','',
             'Ở những ô có đủ diện tích quan sát, nơi nào thường xuyên được vệ tinh ghi nhận ngập? Khi chuyển sang năm khác trong cùng vùng, mưa trước ngày quan sát và cao độ bề mặt giúp ước lượng nhãn ngập GFM tốt đến đâu so với chỉ dùng mùa?', '',
             'Afifi và Magdy (2024) nghiên cứu lập bản đồ ngập bằng Global Flood Mapper. Nhóm sử dụng sản phẩm Copernicus Global Flood Monitoring, tổng hợp số ngày ngập trên số ngày quan sát hợp lệ, kiểm tra độ nhạy của mặt nạ và đo đóng góp của từng nhóm biến trên cùng tập ô–ngày. Đây là đóng góp thực nghiệm trong phạm vi ĐBSCL. [Bài tham khảo chính](https://doi.org/10.1080/2150704X.2024.2388846)', '',
             '## Từ dữ liệu gốc đến bản đồ','',
             'Ranh giới 13 tỉnh, thành năm 2020 xác định phần lãnh thổ Việt Nam. Pipeline xử lý 5.020 tài sản raster GFM (6,23 GB) theo 1.079 tác vụ ngày–ô ảnh. Rasterio đọc các khối pixel. Spark gom các cảnh trùng ngày, tổng hợp diện tích theo lưới 1 km và tính tần suất. Lượt dựng bảng gốc chạy Spark local[4], 16 partition, tạo 13.124.044 dòng ô–ngày–chính sách trên 387 ngày quan sát tháng 6–12 của bốn năm.', '',
             'Một ô được xét khi phần giao với ĐBSCL đạt 100.000 m² và diện tích quan sát hợp lệ trong ngày đạt 50% phần giao. Nhãn bằng 1 khi ít nhất 1% diện tích hợp lệ được GFM ghi nhận ngập. Xếp hạng năm yêu cầu ít nhất 10 ngày hợp lệ. Ví dụ ô (10176, 1362) tại Đồng Tháp ghi nhận ngập 48/49 ngày hợp lệ năm 2018 theo chính sách chuẩn.', '',
             '## Mô hình và cách kiểm tra','',
             'Bảng đặc trưng ghép CHIRPS v2 (tổng mưa 7, 14, 30 ngày kết thúc ở ngày trước quan sát), cao độ bề mặt GLO-30 tại tâm ô và hai biến chu kỳ mùa. Có 7.998.699 dòng đủ điều kiện quan sát ở cả hai chính sách, trong đó 7.935.838 dòng đủ đặc trưng. Các thí nghiệm chính dùng riêng chính sách standard. Dữ liệu thiếu ở biên và vùng ven biển có thể làm thay đổi thành phần mẫu.', '',
             f"Train 2018 gồm {counts[2018]:,} dòng, validation 2020 gồm {counts[2020]:,}, test chính 2024 gồm {counts[2024]:,}, chuyển phiên bản 2025 gồm {counts[2025]:,}. Các năm đã xuất hiện trong EDA. Mô hình chỉ học trên 2018. Danh sách biến đầu vào loại bỏ khóa vị trí, năm, diện tích ngập và độ bao phủ cùng ngày.", '',
             'Hồi quy logistic (LR) đo phần cải thiện khi thêm từng nhóm biến. Random Forest và GBT thử quan hệ phi tuyến. Baseline hằng lấy tỷ lệ dương của train. Chọn mô hình bằng average precision (AP) trên validation và chọn ngưỡng theo F1 trên cùng năm. Điểm được gom thành mức rộng 0,001 khi tính AP, ROC-AUC và chọn ngưỡng. Brier càng thấp càng tốt.', '',
             '| Mô hình | AP 2020 | AP 2024 | ROC-AUC 2024 | Brier 2024 | AP 2025 |','|---|---:|---:|---:|---:|---:|']
    for name in val:
        a,b=test['2024_'+name],test['2025_'+name]
        lines.append(f"| {name} | {val[name]['average_precision']:.4f} | {a['average_precision']:.4f} | {a['roc_auc']:.4f} | {a['brier']:.4f} | {b['average_precision']:.4f} |")
    delta = test['2024_full']['average_precision']-test['2024_season']['average_precision']
    main_score = test['2024_'+winner]
    lines += ['',f"Trên 2024, chênh lệch AP của LR đầy đủ so với LR chỉ dùng mùa là {delta:+.4f}. Mô hình được chọn trên validation là **{winner}**. Với ngưỡng khóa ở {main_score['threshold']:.3f}, precision đạt {main_score['precision']:.3f}, recall {main_score['recall']:.3f} và F1 {main_score['f1']:.3f}.", '',
              '## Kiểm tra độ nhạy và giới hạn','']
    for y in [2024,2025]:
        a,b=test[f'{y}_matched_label'],test[f'{y}_matched_strict_label']
        lines.append(f"- {y} có {a['n']:,} khóa ô–ngày chung giữa hai chính sách. Cùng điểm mô hình, AP bằng {a['average_precision']:.4f} với nhãn chuẩn và {b['average_precision']:.4f} với nhãn strict.")
    lines += ['', 'Các ô có thể tái xuất hiện giữa các năm. Mưa CHIRPS có lưới thô hơn ô 1 km và các ô gần nhau phụ thuộc không gian. Mưa địa phương, địa hình, thủy triều và dòng chảy thượng nguồn có thể đồng biến. Kết quả đo khả năng khớp nhãn sản phẩm trong vùng đã biết. Chúng chưa xác lập tác động nhân quả, khả năng dự báo vận hành hoặc độ chính xác so với thực địa. Năm 2025 dùng GFM v4/v4.1, khác v3.1 của ba năm trước. Tỷ lệ dương khác qua các năm cũng làm AP thay đổi.', '',
              '## Hệ thống và cách xem kết quả','',
              f"Lượt huấn luyện sử dụng master `{manifest['master']}`, ứng dụng `{manifest['app']}`, nguồn `{manifest['source']}`. Cấu hình Standalone trên một máy có các tiến trình master, worker và executor riêng. Kết quả benchmark raster trong báo cáo mô tả thuộc lượt chạy local trước đó.", '',
              'Mở [bản đồ tương tác](../analysis/viewer.html) và [báo cáo bản đồ](../analysis/BAO_CAO_KET_QUA.md). Xem manifest.json, decision.json, validation.json và test_metrics.json cùng thư mục để truy vết từng kết quả.']
    (OUT/'BAO_CAO.md').write_text('\n'.join(lines)+'\n',encoding='utf-8')
    package = ROOT/'outputs/archive/DO_AN_IS405_MEKONG_FINAL.zip'
    package.parent.mkdir(parents=True,exist_ok=True)
    files = set()
    for folder in ['mekong','tests','scripts','docs','assets','results','outputs/final','outputs/analysis','outputs/eda_v1',
                   'outputs/validation','data/aoi','data/catalog','data/covariates','data/comparison']:
        for p in (ROOT/folder).rglob('*'):
            if p.is_file() and p.suffix.lower() in {'.py','.md','.json','.csv','.sql','.png','.html','.geojson'} and '__pycache__' not in p.parts:
                files.add(p)
    for p in ROOT.iterdir():
        if p.suffix.lower() in {'.md','.ps1','.txt','.py','.html'}:
            files.add(p)
    for p in [ROOT/'analysis_plan.json',ROOT/'runtime/standalone/ready.json',ROOT/'runtime/jars/manifest.json']:
        if p.exists():
            files.add(p)
    with ZipFile(package,'w',ZIP_DEFLATED,compresslevel=5) as z:
        for p in sorted(files):
            z.write(p,p.relative_to(ROOT))
    with ZipFile(package) as z:
        assert z.testzip() is None
        assert 'outputs/final/BAO_CAO.md' in z.namelist()
    print(package,len(files),hashlib.sha256(package.read_bytes()).hexdigest())


if __name__=='__main__':
    main()
