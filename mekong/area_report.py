"""Write the area-feature comparison from completed experiment artifacts."""
import json
from pathlib import Path
import pandas as pd
import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt

ROOT = Path(__file__).resolve().parents[1]
AREA = ROOT/'outputs/eda_area_v2'
MODEL = ROOT/'outputs/model_area_v2'


def load(path):
    return json.loads(path.read_text(encoding='utf-8'))


def main():
    contract = load(AREA/'contract.json')
    cohort = load(AREA/'comparison_cohort.json')
    validation = load(MODEL/'validation.json')
    scores = load(MODEL/'test_metrics.json')
    decision = load(MODEL/'decision.json')
    assert len(validation)==7
    for year in [2024,2025]:
        for name in validation:
            metric = scores[f'{year}_{name}']
            assert metric['n']==cohort[('primary' if year==2024 else 'transfer')+'_standard']
            assert metric['n']==metric['tp']+metric['tn']+metric['fp']+metric['fn']
    rows = []
    for name in validation:
        row = dict(model=name,AP_2020=validation[name]['average_precision'])
        for year in [2024,2025]:
            for key in ['average_precision','roc_auc','brier','precision','recall','f1']:
                row[f'{key}_{year}'] = scores[f'{year}_{name}'][key]
        rows.append(row)
    table = pd.DataFrame(rows)
    table.to_csv(MODEL/'comparison.csv',index=False)
    terrain = pd.read_parquet(AREA/'cell_terrain.parquet')
    text = [
        '# Feature tổng hợp theo diện tích ô 1 km','',
        '## Phương pháp và dữ liệu','',
        'Cao độ GLO-30 được tổng hợp thành trung bình và độ lệch chuẩn tổng thể trên phần ô 1 km thuộc AOI. Giá trị pixel đóng góp theo diện tích giao đo trên EPSG:6933. Pixel bị cắt biên dùng phần diện tích thực giao. Dữ liệu cao độ gốc được sử dụng để giữ pixel ven ranh giới. Cao độ nguồn là bề mặt có thể gồm cây và công trình.',
        '',
        'CHIRPS v2 được tổng hợp theo diện tích giao ở từng ngày, rồi cộng 7, 14, 30 ngày trước ngày quan sát. Ngày quan sát được loại khỏi các cửa sổ mưa. Phương pháp giả định giá trị đồng nhất trong mỗi pixel nguồn. Độ phân giải thông tin mưa giữ theo CHIRPS. Phép chiếu góc pixel và nối cạnh thẳng tạo một xấp xỉ hình học cần công bố.',
        '',
        'Pixel NoData bị loại khỏi mẫu số. Mỗi nguồn cần dữ liệu hợp lệ phủ ít nhất 95% phần ô thuộc AOI. Đây là ngưỡng kiểm soát chất lượng do nhóm chọn trước lượt đánh giá mới.',
        '',
        f"Bảng giữ {contract['rows']:,} dòng ô–ngày–policy đủ điều kiện quan sát; {contract['complete']:,} dòng đủ feature mới. Cao độ đủ ngưỡng tại {int(terrain.dsm_mean_m.notna().sum()):,}/{len(terrain):,} ô. Bản lấy tâm có 7.935.838 dòng đủ feature. Khác biệt cỡ mẫu được kiểm soát bằng phép so trên giao của hai cohort.",
        '',
        '## Thiết kế thí nghiệm','',
        'Điểm dự đoán được gom theo bước 0,001 khi tính AP, ROC-AUC và ngưỡng. Các metric là phép xấp xỉ trên điểm đã gom. Chênh lệch được báo dưới dạng mô tả, chưa có khoảng tin cậy theo cụm không gian–thời gian.', '',
        'Train 2018, validation 2020, đánh giá chính 2024 và chuyển phiên bản 2025. Các năm đã được xem trong EDA và các thực nghiệm trước. Mô hình fit trên train. Chọn mô hình theo AP và ngưỡng theo F1 trên validation. Feature tọa độ, coverage và đại lượng ngập cùng ngày được loại khỏi đầu vào.',
        '',
        'Nhóm old_full dùng cao độ và mưa tại tâm. Nhóm new_terrain_old_rain chỉ thay cao độ. Nhóm new_full thay cả cao độ và mưa. RF và GBT dùng feature mới với ngân sách cố định. Tất cả nhóm dùng cùng dòng đánh giá và cùng nhãn standard.',
        '',
        '| Nhóm | AP validation 2020 | AP 2024 | ROC-AUC 2024 | Brier 2024 | AP 2025 |',
        '|---|---:|---:|---:|---:|---:|'
    ]
    for row in rows:
        text.append(f"| {row['model']} | {row['AP_2020']:.4f} | {row['average_precision_2024']:.4f} | {row['roc_auc_2024']:.4f} | {row['brier_2024']:.4f} | {row['average_precision_2025']:.4f} |")
    delta = scores['2024_new_full']['average_precision']-scores['2024_old_full']['average_precision']
    text += ['',f"Mô hình được chọn theo validation là {decision['model']}. Chênh lệch AP 2024 giữa LR new_full và LR old_full là {delta:+.4f}. Kết quả này đánh giá phần thay đổi feature trên cùng dữ liệu.",'',
             '## Giới hạn và cách học lại','',
             'So sánh new_terrain_old_rain với old_full đo phần thay đổi cao độ. So new_full với new_terrain_old_rain đo riêng thay đổi mưa. Kết quả 2024 trong lượt này cho thấy phần cải thiện chủ yếu đi cùng cách tổng hợp cao độ; thay đổi mưa rất nhỏ. RF và GBT chỉ được chạy với feature mới trong lượt so sánh này, nên phép quy kết cải thiện feature dựa vào các nhóm LR.',
             '',
             'Các ô tái xuất hiện giữa các năm, mưa nguồn có tương quan không gian và nhãn phụ thuộc thuật toán GFM. Kết quả phục vụ ước lượng nhãn sản phẩm hồi cứu trong vùng đã biết. Giới hạn mặt nạ nước tham chiếu, chất lượng quan sát và thay đổi GFM 2025 tiếp tục được giữ trong diễn giải. Độ lệch chuẩn cao độ mô tả chênh lệch trong ô. Độ dốc chưa được tạo trong bản này.',
             '',
             'Mã dựng feature ở mekong/area_features.py. Mã so trên cùng cohort ở mekong/model_area.py. Đọc outputs/eda_area_v2/HUONG_DAN_DOC_CODE.md để theo luồng chạy. Khâu dựng feature chạy Python trên driver; lượt mô hình dùng PySpark MLlib, Spark Standalone và SeaweedFS.',
             '',
             'Chi tiết số dòng, tham số và kiểm tra nằm trong contract.json, verification.json, comparison_cohort.json, manifest.json, validation.json, decision.json và test_metrics.json.']
    (MODEL/'KET_QUA_FEATURE_MOI.md').write_text('\n'.join(text)+'\n',encoding='utf-8')
    fig,ax = plt.subplots(figsize=(9,4.8))
    pos = range(len(table))
    ax.bar(pos,table.average_precision_2024,color='#287c8e')
    ax.set_xticks(list(pos),table.model,rotation=25,ha='right')
    ax.set_ylabel('Average precision (2024)')
    ax.set_ylim(0,max(table.average_precision_2024)*1.25)
    ax.spines[['top','right']].set_visible(False)
    fig.tight_layout()
    fig.savefig(MODEL/'comparison_AP_2024.png',dpi=180)
    plt.close(fig)
    print('AREA_COMPARISON_REPORT_DONE')


if __name__=='__main__':
    main()
