# Cài đặt và đầu vào

## Môi trường đã kiểm tra

Lượt chạy hiện tại dùng Python 3.11, PySpark 4.0.1, Sedona 1.9.1 và Java 23 với cấu hình tương thích trong factory. requirements-lock.txt lưu các phiên bản Python đã dùng. Việc chuyển phiên bản Java hoặc thư viện cần được kiểm tra lại trên máy triển khai.

Tại thư mục dự án

    python -m venv .venv
    .\.venv\Scripts\python.exe -m pip install -r requirements-lock.txt
    .\.venv\Scripts\python.exe scripts/bootstrap_jars.py

Stage setup trong run.ps1 thực hiện ba việc tương ứng. Script bootstrap hiện chuẩn bị JAR Sedona và GeoTools; các thành phần Standalone/S3 dưới đây cũng phải có trước khi chạy luồng đầy đủ.

## Runtime Standalone và S3

Các file sau đang được sử dụng trong môi trường đã kiểm tra

| Vị trí | Thành phần |
|---|---|
| runtime/jars/ | sedona-spark-shaded-4.0_2.13-1.9.1.jar và geotools-wrapper-1.9.1-33.5.jar |
| runtime/seaweed/weed.exe | SeaweedFS 4.56 cho Windows amd64 |
| runtime/s3jars/hadoop-aws-3.4.1.jar | Connector S3A tương ứng Hadoop client trong PySpark hiện tại |
| runtime/s3jars/bundle-2.24.6.jar | AWS SDK v2 dùng cùng connector |

Nguồn tải cố định của môi trường

- [SeaweedFS 4.56 Windows amd64](https://github.com/seaweedfs/seaweedfs/releases/download/4.56/windows_amd64.zip)
- [Hadoop AWS 3.4.1](https://repo.maven.apache.org/maven2/org/apache/hadoop/hadoop-aws/3.4.1/hadoop-aws-3.4.1.jar)
- [AWS SDK bundle 2.24.6](https://repo.maven.apache.org/maven2/software/amazon/awssdk/bundle/2.24.6/bundle-2.24.6.jar)

Trong môi trường Windows này, hai JAR S3A/SDK cũng đã được đặt vào .venv/Lib/site-packages/pyspark/jars/ để classloader driver và executor nhìn thấy chúng. Giữ các phiên bản khớp với Hadoop client của bản Spark cài đặt.

Các file nhị phân nằm trong runtime/ và .venv/, được Git bỏ qua. Repo chưa có trình cài tự động trọn bộ SeaweedFS và các JAR S3A. Máy mới cần chuẩn bị đủ các file trên; chỉ chạy pip install chưa đủ.

## Dữ liệu cục bộ

Luồng đầy đủ bắt đầu sau khi đã thu thập và kiểm tra dữ liệu. Cần các đầu vào hiện có của dự án

- data/catalog/selected_items.json chứa danh sách cảnh GFM đã chọn.
- data/aoi/mekong_2020.geojson chứa AOI hợp nhất.
- data/raw/ chứa các lớp TIFF GFM.
- data/spatial/ chứa raster lookup và JSON mô tả.
- data/covariates/ chứa CHIRPS và các tile GLO-30.
- outputs/analysis/input_tasks.json chứa danh sách task và vị trí lookup của lượt phân tích gốc.
- Cache đầy đủ ở data/processed/ được dùng mặc định nếu còn tồn tại. Có thể dùng --recompute-raster với module mekong.workflow để xử lý lại TIFF.

Các artifact này được Git bỏ qua. Repo cần được dùng cùng bộ dữ liệu/manifest đã chuẩn bị, hoặc thực hiện các bước thu thập ban đầu. Xem acquire.py, download_covariates.py, spatial.py và pipeline.py trong mekong/ để theo dõi cách tạo đầu vào.

Công cụ kiểm tra nguồn và lệnh thu thập gốc

    .\.venv\Scripts\python.exe scripts/probe_sources.py
    .\.venv\Scripts\python.exe -m mekong.acquire --help

Các công cụ tải có thể ghi lại danh mục và manifest trong data/. Giữ bản đầu vào đã dùng cho báo cáo nếu thực hiện lượt thu thập mới.

## Luồng hiện tại và công cụ phụ trợ

    .\run.ps1 -Stage full

Luồng trên gọi mekong.workflow với toàn bộ dữ liệu và chạy đến báo cáo mô hình. 

Các công cụ phụ trợ

| Lệnh | Mục đích |
|---|---|
| python scripts/bootstrap_jars.py | Chuẩn bị JAR Sedona/GeoTools |
| python scripts/probe_sources.py | Kiểm tra và lưu metadata nguồn |
| python scripts/build_report_docx.py | Tạo Word từ báo cáo GFM gốc đã kiểm tra |
| python scripts/package_project.py | Đóng gói các artifact phân tích gốc vào outputs/archive |
| node scripts/check_viewer.mjs | Kiểm tra viewer khi profile browser headless chuyên dụng đã chạy |

Dùng Python của .venv cho các lệnh Python. Các công cụ Word/đóng gói gốc chưa thay thế phần paper cuối cùng của thí nghiệm feature diện tích.
