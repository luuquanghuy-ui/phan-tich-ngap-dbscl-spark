# Feature tổng hợp theo diện tích ô 1 km

## Phương pháp và dữ liệu

Cao độ GLO-30 được tổng hợp thành trung bình và độ lệch chuẩn tổng thể trên phần ô 1 km thuộc AOI. Giá trị pixel đóng góp theo diện tích giao đo trên EPSG:6933. Pixel bị cắt biên dùng phần diện tích thực giao. Dữ liệu cao độ gốc được sử dụng để giữ pixel ven ranh giới. Cao độ nguồn là bề mặt có thể gồm cây và công trình.

CHIRPS v2 được tổng hợp theo diện tích giao ở từng ngày, rồi cộng 7, 14, 30 ngày trước ngày quan sát. Ngày quan sát được loại khỏi các cửa sổ mưa. Phương pháp giả định giá trị đồng nhất trong mỗi pixel nguồn. Độ phân giải thông tin mưa giữ theo CHIRPS. Phép chiếu góc pixel và nối cạnh thẳng tạo một xấp xỉ hình học cần công bố.

Pixel NoData bị loại khỏi mẫu số. Mỗi nguồn cần dữ liệu hợp lệ phủ ít nhất 95% phần ô thuộc AOI. Đây là ngưỡng kiểm soát chất lượng do nhóm chọn trước lượt đánh giá mới.

Bảng giữ 7,998,699 dòng ô–ngày–policy đủ điều kiện quan sát; 7,991,946 dòng đủ feature mới. Cao độ đủ ngưỡng tại 40,341/40,341 ô. Bản lấy tâm có 7.935.838 dòng đủ feature. Khác biệt cỡ mẫu được kiểm soát bằng phép so trên giao của hai cohort.

## Thiết kế thí nghiệm

Điểm dự đoán được gom theo bước 0,001 khi tính AP, ROC-AUC và ngưỡng. Các metric là phép xấp xỉ trên điểm đã gom. Chênh lệch được báo dưới dạng mô tả, chưa có khoảng tin cậy theo cụm không gian–thời gian.

Train 2018, validation 2020, đánh giá chính 2024 và chuyển phiên bản 2025. Các năm đã được xem trong EDA và các thực nghiệm trước. Mô hình fit trên train. Chọn mô hình theo AP và ngưỡng theo F1 trên validation. Feature tọa độ, coverage và đại lượng ngập cùng ngày được loại khỏi đầu vào.

Nhóm old_full dùng cao độ và mưa tại tâm. Nhóm new_terrain_old_rain chỉ thay cao độ. Nhóm new_full thay cả cao độ và mưa. RF và GBT dùng feature mới với ngân sách cố định. Tất cả nhóm dùng cùng dòng đánh giá và cùng nhãn standard.

| Nhóm | AP validation 2020 | AP 2024 | ROC-AUC 2024 | Brier 2024 | AP 2025 |
|---|---:|---:|---:|---:|---:|
| constant | 0.0983 | 0.1248 | 0.5000 | 0.1092 | 0.3099 |
| season | 0.1123 | 0.1569 | 0.5858 | 0.1085 | 0.3427 |
| old_full | 0.0887 | 0.1600 | 0.5914 | 0.1093 | 0.3222 |
| new_terrain_old_rain | 0.0983 | 0.1765 | 0.6231 | 0.1079 | 0.3588 |
| new_full | 0.0982 | 0.1765 | 0.6230 | 0.1080 | 0.3588 |
| forest | 0.1279 | 0.1904 | 0.6278 | 0.1070 | 0.3652 |
| gbt | 0.1201 | 0.1969 | 0.6499 | 0.1082 | 0.3677 |

Mô hình được chọn theo validation là forest. Chênh lệch AP 2024 giữa LR new_full và LR old_full là +0.0165. Kết quả này đánh giá phần thay đổi feature trên cùng dữ liệu.

## Giới hạn và cách học lại

So sánh new_terrain_old_rain với old_full đo phần thay đổi cao độ. So new_full với new_terrain_old_rain đo riêng thay đổi mưa. Kết quả 2024 trong lượt này cho thấy phần cải thiện chủ yếu đi cùng cách tổng hợp cao độ; thay đổi mưa rất nhỏ. RF và GBT chỉ được chạy với feature mới trong lượt so sánh này, nên phép quy kết cải thiện feature dựa vào các nhóm LR.

Các ô tái xuất hiện giữa các năm, mưa nguồn có tương quan không gian và nhãn phụ thuộc thuật toán GFM. Kết quả phục vụ ước lượng nhãn sản phẩm hồi cứu trong vùng đã biết. Giới hạn mặt nạ nước tham chiếu, chất lượng quan sát và thay đổi GFM 2025 tiếp tục được giữ trong diễn giải. Độ lệch chuẩn cao độ mô tả chênh lệch trong ô. Độ dốc chưa được tạo trong bản này.

Mã dựng feature ở mekong/area_features.py. Mã so trên cùng cohort ở mekong/model_area.py. Luồng chạy đầy đủ nằm trong mekong/workflow/. Khâu dựng feature chạy Python trên driver; lượt mô hình dùng PySpark MLlib, Spark Standalone và SeaweedFS.

Chi tiết số dòng, tham số và kiểm tra nằm trong contract.json, verification.json, comparison_cohort.json, manifest.json, validation.json, decision.json và test_metrics.json.

Các file công khai cùng thư mục gồm [bảng metric](comparison.csv), [biểu đồ AP](comparison_AP_2024.png) và [quyết định mô hình](decision.json). Hướng dẫn chạy nằm trong [README chính](../README.md).
