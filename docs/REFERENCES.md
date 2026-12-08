# Nguồn dữ liệu và tài liệu tham khảo

## Dữ liệu

| Nguồn | Vai trò |
|---|---|
| [Copernicus Global Flood Monitoring](https://global-flood.emergency.copernicus.eu/) | Phát hiện ngập và các lớp chất lượng của quan sát Sentinel-1 |
| [CHIRPS v2](https://www.chc.ucsb.edu/data/chirps) | Lượng mưa ngày trên lưới 0,05 độ |
| [Copernicus DEM GLO-30](https://registry.opendata.aws/copernicus-dem/) | Cao độ bề mặt |
| [geoBoundaries gbHumanitarian VNM ADM1](https://www.geoboundaries.org/api/current/gbHumanitarian/VNM/ADM1/) | Metadata ranh giới hành chính Việt Nam dùng để xác định AOI |

Phiên bản đầu vào, các cảnh được chọn và thông tin nguồn nằm trong manifest cục bộ của lượt chạy. Ranh giới nghiên cứu cố định theo bộ dữ liệu năm 2020. Khi phân phối dữ liệu, giữ thông tin nhà cung cấp và điều kiện sử dụng tương ứng.

## Phương pháp

- Afifi và Magdy (2024), Remote Sensing Letters. Nghiên cứu lập bản đồ ngập ở An Giang từ Sentinel-1. Phạm vi đối chiếu dựa trên tóm tắt công khai. [DOI](https://doi.org/10.1080/2150704X.2024.2388846)
- Wagner và cộng sự, The fully-automatic Sentinel-1 Global Flood Monitoring service, Remote Sensing of Environment. Mô tả dịch vụ GFM và chất lượng sản phẩm. [DOI](https://doi.org/10.1016/j.rse.2025.115108)
- Apache Spark 4.0.1. Kiến trúc driver, executor và cluster manager. [Tài liệu](https://spark.apache.org/docs/4.0.1/cluster-overview.html)
- Apache Sedona. Xử lý dữ liệu không gian trong Spark. [Tài liệu](https://sedona.apache.org/)
- exactextract. Tổng hợp raster theo vùng và tỷ lệ diện tích pixel giao với đa giác. [Các phép tính](https://isciences.github.io/exactextract/operations.html)

Global Flood Mapper trong nghiên cứu Afifi–Magdy và sản phẩm Copernicus Global Flood Monitoring là hai hệ thống khác nhau. Dự án sử dụng nhãn sản phẩm GFM cùng các phương pháp tổng hợp và học máy tiêu chuẩn. Kết quả thí nghiệm được trình bày trong results/KET_QUA_FEATURE_MOI.md.
