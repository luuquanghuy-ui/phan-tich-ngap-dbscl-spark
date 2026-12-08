# Phân tích ngập tại Đồng bằng sông Cửu Long bằng Apache Spark

Pipeline phân tích hồi cứu ngập quan sát được từ Copernicus Global Flood Monitoring (GFM), kết hợp mưa CHIRPS v2 và cao độ bề mặt GLO-30. Phạm vi là Đồng bằng sông Cửu Long thuộc Việt Nam theo ranh giới 13 tỉnh, thành năm 2020. Dữ liệu GFM gồm tháng 6–12 các năm 2018, 2020, 2024 và 2025.

Bài toán gồm tổng hợp tần suất ghi nhận ngập trên các ngày quan sát hợp lệ và đánh giá đóng góp của mưa, cao độ khi ước lượng nhãn GFM qua các năm.

## Cấu trúc

```text
mekong_flood/
├── mekong/                 Mã thu thập, raster, Spark, feature, mô hình và kiểm tra
│   └── workflow/           Luồng đầy đủ trên Standalone
├── scripts/                Công cụ cài JAR, kiểm tra nguồn, tạo Word và đóng gói
├── assets/                 Template bản đồ tương tác
├── docs/                   Tài liệu phương pháp, cài đặt và hướng dẫn
├── results/                Bảng metric, biểu đồ và báo cáo nhỏ để đưa lên Git
├── tests/                  Kiểm tra xử lý raster và phép trọng số diện tích
├── data/                   Dữ liệu cục bộ, được Git bỏ qua
├── outputs/                Artifact và log cục bộ, được Git bỏ qua
├── runtime/                JAR, dịch vụ và file tạm, được Git bỏ qua
├── requirements-lock.txt   Phiên bản thư viện của môi trường đã chạy
├── requirements.txt        Các phụ thuộc của dự án
├── analysis_plan.json      Quy tắc phân tích
├── run.ps1                 Lệnh chạy các giai đoạn
└── Mo_Spark.ps1             Mở phiên Spark tương tác
```


## Kiến trúc

| Thành phần | Triển khai đã kiểm tra |
|---|---|
| Driver | Chương trình PySpark trong terminal |
| Quản lý tài nguyên | Spark Standalone master và một worker |
| Xử lý | RDD, DataFrame, Spark SQL, MLlib; Sedona tính hình học |
| Kho S3 | SeaweedFS lưu bảng mô hình, model và dự đoán |
| Raster nguồn | TIFF và cache Parquet trên ổ đĩa máy |
| Feature cao độ và mưa | Python/Rasterio/Shapely/exactextract trên driver |

Các dịch vụ hiện chạy trên cùng một máy. Lượt đầy đủ mới chạy các bước Spark trên Standalone. Benchmark cũ trong outputs/validation dùng chế độ local; đánh giá hiệu năng có hệ thống cho kiến trúc mới còn phải bổ sung.

## Chạy chương trình

Mở PowerShell tại thư mục dự án. Môi trường đã có dữ liệu và runtime có thể chạy toàn luồng bằng

```powershell
.
un.ps1 -Stage full
```

Luồng đầy đủ nằm trong mekong/workflow/. Địa chỉ Spark UI, master UI và worker UI được in khi khởi động.

Để xử lý lại TIFF thay vì dùng cache raster

    .\.venv\Scripts\python.exe -m mekong.workflow --recompute-raster

Máy mới cần chuẩn bị dữ liệu, Java, Python và các file runtime trước khi chạy. Xem [cài đặt và đầu vào](docs/SETUP.md). Các stage download, analyze, benchmark, report trong run.ps1 phục vụ pipeline gốc và kết quả lịch sử; stage full chạy luồng Standalone hiện tại.

## Dữ liệu và quy tắc

- GFM cung cấp nhãn phát hiện ngập và các mặt nạ chất lượng. Các cảnh trùng ngày và ô ảnh được hợp nhất để hạn chế đếm lặp.
- Ô phân tích là 1 km trong EPSG:6933, chỉ xét ô có ít nhất 100.000 m² nằm trong AOI.
- Một ô–ngày đủ điều kiện khi diện tích quan sát hợp lệ đạt 50% phần ô thuộc AOI.
- Ngưỡng ngập chính là 1% diện tích quan sát hợp lệ; đánh giá độ nhạy thêm 5% và 10%.
- Tần suất năm yêu cầu ít nhất 10 ngày quan sát hợp lệ.
- Cao độ dùng trung bình và độ lệch chuẩn theo diện tích giao pixel–ô. Mưa dùng trung bình diện tích từng ngày rồi tổng 7, 14 và 30 ngày trước ngày quan sát.
- Feature mới yêu cầu dữ liệu hợp lệ phủ ít nhất 95% phần ô thuộc AOI. Pixel NoData được xử lý là thiếu.
- Nhóm standard và strict thể hiện hai cách xử lý cờ chất lượng GFM.

## Thí nghiệm và kết quả

Train 2018, chọn mô hình và ngưỡng trên validation 2020, đánh giá chính 2024 và đánh giá chuyển phiên bản 2025. Các nhóm gồm baseline hằng, LR theo mùa, LR với feature tại tâm, LR thay cao độ, LR đầy đủ feature mới, Random Forest và GBT.

Lượt kiểm tra đầy đủ có 1.079 task, 13.124.044 dòng bảng ngày, 40.341 ô và 7.991.946 dòng đủ feature mới, bao gồm hai chính sách. Các phép so mô hình chính dùng standard và cùng tập ô–ngày đủ cả feature cũ lẫn mới.

| Nhóm | AP validation 2020 | AP 2024 | ROC-AUC 2024 |
|---|---:|---:|---:|
| Baseline hằng | 0,0983 | 0,1248 | 0,5000 |
| LR chỉ mùa | 0,1123 | 0,1569 | 0,5858 |
| LR feature tại tâm | 0,0887 | 0,1600 | 0,5914 |
| LR cao độ mới, mưa cũ | 0,0983 | 0,1765 | 0,6231 |
| LR feature diện tích | 0,0982 | 0,1765 | 0,6230 |
| Random Forest | 0,1279 | 0,1904 | 0,6278 |
| GBT | 0,1201 | 0,1969 | 0,6499 |

Random Forest được chọn theo AP validation, với ngưỡng 0,15. Mức cải thiện của LR chủ yếu đi cùng cách tổng hợp cao độ. Chênh lệch do thay cách lấy mưa rất nhỏ trong lượt này.

Xem [bảng metric](results/comparison.csv), [biểu đồ](results/comparison_AP_2024.png) và [báo cáo thực nghiệm](results/KET_QUA_FEATURE_MOI.md).

## Kiểm tra

```powershell
..venvScriptspython.exe -m pytest -q
..venvScriptspython.exe -m tests.check_area_weights
```

Sau mỗi lượt đầy đủ, run_check.json ghi các bước đã hoàn thành và đối chiếu hash mã Python chính. Các kiểm tra feature và mô hình lưu cùng artifact của lượt chạy. Mỗi lượt ghi vào thư mục outputs riêng.

## Giới hạn

Nhãn GFM là đầu ra sản phẩm vệ tinh, chưa có nhãn ngập thực địa độc lập. Một số mặt nạ tham chiếu có thông tin thời gian cần công bố khi diễn giải. CHIRPS thô hơn ô 1 km. GLO-30 là cao độ bề mặt, có thể gồm cây và công trình. Hình học pixel có xấp xỉ phép chiếu.

Các ô tái xuất hiện qua các năm và có phụ thuộc không gian. Các năm đánh giá đã được xem trong EDA/thí nghiệm trước. AP và ROC-AUC của lượt mô hình được tính từ điểm gom theo bước 0,001. Kết quả hiện tại là phân tích hồi cứu trong vùng đã biết. Chưa có khoảng tin cậy theo cụm và đánh giá dự báo vận hành.

Nguồn dữ liệu và tài liệu phương pháp được liệt kê trong [tài liệu tham khảo](docs/REFERENCES.md).

## Dữ liệu cục bộ và Git

Repo chứa mã nguồn, tài liệu, kiểm tra và kết quả nhỏ trong results/. Dữ liệu thô, bảng Parquet lớn, runtime, log, gói ZIP và Word cục bộ được .gitignore loại khỏi Git. Mã và dữ liệu nguồn cần được dẫn theo điều kiện của từng nhà cung cấp.
