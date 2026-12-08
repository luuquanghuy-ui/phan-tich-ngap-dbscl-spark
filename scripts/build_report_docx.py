"""Build the GFM analysis report from verified artifacts."""
import csv
import json
from collections import Counter
from pathlib import Path
from datetime import datetime
from docx import Document
from docx.shared import Inches,Pt,RGBColor
from docx.enum.text import WD_ALIGN_PARAGRAPH
from docx.enum.table import WD_CELL_VERTICAL_ALIGNMENT
from docx.oxml import OxmlElement
from docx.oxml.ns import qn

ROOT=Path(__file__).resolve().parents[1]
OUT=ROOT/'outputs/analysis'
def read_json(name):return json.loads((OUT/name).read_text(encoding='utf-8'))
def read_csv(path):
    with Path(path).open(encoding='utf-8-sig',newline='') as f:return list(csv.DictReader(f))
meta=read_json('run_metadata.json');inventory=read_json('dataset_inventory.json')
audit=read_json('data_audit.json');verification=read_json('verification.json')
if not verification['passed']:raise RuntimeError('Final checks must pass before report authoring')
selected=json.loads((ROOT/'data/catalog/selected_items.json').read_text(encoding='utf-8'))
summary=read_json('result_summary.json')
comparison=read_csv(OUT/'quality_policy_comparison.csv')
matched_years=read_csv(OUT/'year_comparison_common_cells.csv')
benchmark=read_csv(ROOT/'outputs/validation/benchmark_summary.csv')
independent=json.loads((ROOT/'outputs/validation/independent_sample.json').read_text(encoding='utf-8'))
screening=json.loads((ROOT/'outputs/screening.json').read_text(encoding='utf-8'))
environment=read_json('environment.json')
excluded=json.loads((ROOT/'outputs/missing_assets.json').read_text(encoding='utf-8'))
stamps=sorted({x['item'].split('_')[2][:8] for x in excluded})
excluded_dates=', '.join(x[6:8]+'/'+x[4:6]+'/'+x[:4] for x in stamps) or 'không có'
doc=Document();sec=doc.sections[0]
sec.page_width=Inches(8.5);sec.page_height=Inches(11)
sec.top_margin=sec.bottom_margin=Inches(.72);sec.left_margin=sec.right_margin=Inches(.8)
normal=doc.styles['Normal'];normal.font.name='Arial';normal.font.size=Pt(11)
normal.paragraph_format.line_spacing=1.1;normal.paragraph_format.space_after=Pt(7)
for name,size in [('Title',21),('Heading 1',14),('Heading 2',11.5)]:
    style=doc.styles[name];style.font.name='Arial';style.font.size=Pt(size);style.font.bold=True
    style.font.color.rgb=RGBColor.from_string('000000')
    style.paragraph_format.keep_with_next=True;style.paragraph_format.space_after=Pt(7)
    style.paragraph_format.space_before=Pt(11)
for border in list(doc.styles.element.iter(qn('w:pBdr'))):border.getparent().remove(border)
footer=sec.footer.paragraphs[0];footer.alignment=WD_ALIGN_PARAGRAPH.RIGHT
run=footer.add_run('IS405 · Trang ');run.font.size=Pt(8)
field=OxmlElement('w:fldSimple');field.set(qn('w:instr'),'PAGE');footer._p.append(field)

def p(s):return doc.add_paragraph(s)
def h(s,l=1):return doc.add_heading(s,l)
def page():doc.add_page_break()
def f(x,d=3):
    if x is None or str(x).lower() in ['nan','','none']:return '—'
    return f'{float(x):,.{d}f}'
def table(headers,rows,widths=None):
    t=doc.add_table(rows=1,cols=len(headers));t.autofit=False
    if widths:
        for col,w in zip(t.columns,widths):col.width=Inches(w)
    for j,vals in enumerate([headers]+rows):
        cells=t.rows[0].cells if j==0 else t.add_row().cells
        for i,(cell,value) in enumerate(zip(cells,vals)):
            if widths:cell.width=Inches(widths[i])
            cell.text=str(value);cell.vertical_alignment=WD_CELL_VERTICAL_ALIGNMENT.CENTER
            props=cell._tc.get_or_add_tcPr();m=OxmlElement('w:tcMar')
            for side in ['top','bottom','left','right']:
                a=OxmlElement('w:'+side);a.set(qn('w:w'),'105');a.set(qn('w:type'),'dxa');m.append(a)
            props.append(m)
            borders=OxmlElement('w:tcBorders')
            for side in ['top','bottom','left','right']:
                a=OxmlElement('w:'+side);a.set(qn('w:val'),'single');a.set(qn('w:sz'),'4');a.set(qn('w:color'),'D9D9D9');borders.append(a)
            props.append(borders)
            for par in cell.paragraphs:
                par.paragraph_format.space_after=Pt(0);par.paragraph_format.line_spacing=1.05
                if i>0 and len(str(value))<34:par.alignment=WD_ALIGN_PARAGRAPH.CENTER
                for run in par.runs:run.font.size=Pt(9.5);run.bold=j==0
            if j==0:
                shade=OxmlElement('w:shd');shade.set(qn('w:fill'),'E8EFF5');props.append(shade)
        if j==0:t.rows[0]._tr.get_or_add_trPr().append(OxmlElement('w:tblHeader'))
    doc.add_paragraph().paragraph_format.space_after=Pt(0)
    return t
def image(name,width=6.7):
    par=doc.add_paragraph();par.alignment=WD_ALIGN_PARAGRAPH.CENTER
    pic=par.add_run().add_picture(str(OUT/'figures'/name),width=Inches(width))
    descriptions={
        'observed_area_and_coverage.png':'Diện tích ngập và diện tích quan sát hợp lệ theo ngày, so sánh hai chính sách chất lượng.',
        'occurrence_standard.png':'Bản đồ tỷ lệ ngày ghi nhận ngập trong bốn năm theo chính sách standard; vùng không đủ điều kiện để trống.',
        'occurrence_strict.png':'Bản đồ tỷ lệ ngày ghi nhận ngập trong bốn năm sau khi loại advisory; vùng không đủ điều kiện để trống.',
        'benchmark.png':'Trung vị và khoảng min–max thời gian chạy của bốn cấu hình trên hai tập thử.'}
    pic._inline.docPr.set('descr',descriptions.get(name,name))
def caption(s):
    par=p(s);par.paragraph_format.space_after=Pt(8)
    for run in par.runs:run.italic=True;run.font.size=Pt(9)

p('BÁO CÁO ĐỒ ÁN MÔN DỮ LIỆU LỚN')
doc.add_paragraph('Xây dựng hệ thống phân tích biến động ngập lụt và xác định khu vực ngập thường xuyên tại Đồng bằng sông Cửu Long',style='Title')
p('Môn học IS405')
h('1 Mục tiêu và dữ liệu')
p('Đồ án triển khai quy trình phân tích hồi cứu phạm vi ngập tại Đồng bằng sông Cửu Long thuộc Việt Nam. Nhóm sử dụng sản phẩm Copernicus Global Flood Monitoring, xử lý raster theo khối trên PySpark, tính giao không gian bằng Apache Sedona và phân tích sự thay đổi kết quả khi áp dụng hai chính sách chất lượng dữ liệu.')
p(f'Tập phân tích gồm {inventory["selected_items"]:,} mục ảnh đủ các lớp cần thiết, tương ứng {inventory["unique_assets"]:,} tệp GeoTIFF duy nhất và {inventory["disk_bytes"]/1e9:.2f} GB dữ liệu nén dùng trong phân tích. Tổng dung lượng thư mục tải, bao gồm tệp bị loại khỏi phân tích, là {inventory["all_downloaded_raw_bytes"]/1e9:.2f} GB. Các số liệu này được tính từ tệp thực trên máy.')
rows=[]
for year in ['2018','2020','2024','2025']:
    items=[x for x in selected if x['properties']['datetime'].startswith(year)]
    rows.append([year,len(items),len({x['properties']['datetime'][:10] for x in items}),
                 len({(x['properties']['datetime'][:10],x['properties']['Equi7Tile']) for x in items})])
table(['Năm','Mục ảnh chọn','Ngày thu nhận','Tác vụ ngày và ô ảnh'],rows,[.7,1.6,1.6,3.0])
p('Thời gian nghiên cứu là tháng 6–12 của bốn năm được chọn; không bao gồm tất cả các năm giữa 2018 và 2025. Vùng nghiên cứu là hợp 13 tỉnh, thành theo ranh giới năm 2020 do Government of Viet Nam/HDX cung cấp qua geoBoundaries. Ranh giới này được giữ cố định để so sánh, không đại diện địa giới hiện hành sau sắp xếp.')
p(f'Catalog ban đầu có {screening["input"]:,} mục giao phạm vi ô ảnh. Sau kiểm tra pixel thực tế có {screening.get("valid_pixel_items",1667):,} mục có dữ liệu trong AOI. {screening.get("missing_required_layers",0)} mục có liên kết cờ chất lượng không sử dụng được bị loại; các khôi phục liên kết đã kiểm tra và các loại bỏ đều được lưu nhật ký.')
page()
h('2 Phương pháp và kiểm soát dữ liệu')
table(['Thành phần','Vai trò'],[
['Thu nhận và truy vết','Truy vấn STAC, lưu siêu dữ liệu, checksum, phiên bản và nhật ký tải.'],
['Xử lý raster','Python worker của Spark đọc GeoTIFF bằng rasterio; không tập trung toàn bộ pixel về driver.'],
['Tổng hợp không gian','Bảng ánh xạ từ lưới gốc sang lưới EPSG:6933 1 km; Sedona tính diện tích giao với AOI.'],
['Tổng hợp thời gian','Hợp nhất pixel theo ngày UTC trong cùng ô ảnh; tổng hợp theo năm và chính sách.']],[1.8,5.1])
p('Trong cùng ngày và ô ảnh gốc, phép OR hợp nhất các quan sát ngập hợp lệ để không đếm trùng các cảnh chồng lấn. Những ngày khác nhau được giữ riêng. Mặt nạ không gian được tính một lần từ ranh giới và hệ quy chiếu, không sử dụng nhãn ngập hoặc dữ liệu thời gian để tạo bảng ánh xạ.')
p('Chính sách standard loại NoData, vùng loại trừ và nước tham chiếu nhưng giữ quan sát có advisory flag. Chính sách strict loại thêm tất cả pixel có advisory flag. Hai chính sách có mẫu số riêng. Sản phẩm GFM đã sử dụng nước tham chiếu, bao gồm nước thường xuyên và theo mùa; kết quả không được diễn giải là toàn bộ mặt nước hoặc toàn bộ ngập theo mùa.')
p(f'Chỉ giữ ô có ít nhất {meta["min_cell_area_m2"]/1e6:.1f} km² trong AOI. Một ngày đủ điều kiện nếu diện tích quan sát hợp lệ đạt {meta["min_coverage"]:.0%} diện tích ô trong vùng nghiên cứu. Một ô được ghi nhận có ngập khi diện tích ngập đạt ít nhất 1% diện tích hợp lệ; nhóm kiểm tra độ nhạy thêm với ngưỡng 5% và 10%. Chỉ xếp hạng ô có ít nhất {meta["min_days"]} ngày đủ điều kiện.')
p('Tỷ lệ ngày ghi nhận ngập bằng số ngày đủ điều kiện có ngập chia cho số ngày đủ điều kiện. Chỉ số ngập theo diện tích–quan sát bằng tổng diện tích ngập chia cho tổng diện tích hợp lệ trên các ngày đủ điều kiện. Khi không có mẫu số, kết quả giữ là thiếu dữ liệu thay vì gán bằng 0.')
h('Kiểm tra tính đúng và leakage',2)
v=independent['actual']
p(f'Phép tính theo khối khớp cách kiểm tra độc lập bằng rasterio.mask trên vùng mẫu 105,0–105,2°Đ và 10,0–10,2°B: standard có {v["standard"]["valid_pixels"]:,} pixel hợp lệ và {v["standard"]["flood_pixels"]:,} pixel ngập; strict có {v["strict"]["valid_pixels"]:,} và {v["strict"]["flood_pixels"]:,} pixel tương ứng. Kiểm tra này xác minh triển khai, không xác nhận độ chính xác ngập ngoài thực địa.')
p(f'Nhóm không huấn luyện mô hình dự báo trong phần lõi. Có {len(audit["items_with_reference_end_after_scene"]):,} mục có mốc kết thúc tham chiếu được nhận diện là sau ngày ảnh. Vì vậy, sản phẩm lưu trữ được sử dụng cho hồi cứu; không dùng kết quả để tuyên bố hiệu năng dự báo tại ngày quá khứ.')
p(f'Diện tích pixel được hiệu chỉnh theo hệ số diện tích phép chiếu tại tâm khối; biến thiên hệ số lớn nhất trong khối là {meta["qa"]["max_scale_spread"]:.4%}. Phân ô theo tâm pixel gây sai số biên, với tỷ lệ bao phủ lớn nhất {meta["qa"]["max_coverage"]:.4f}. Đây là phép xấp xỉ được công bố, không phải diện tích geodesic chính xác từng pixel.')
page()
h('3 Kết quả quan sát theo thời gian')
table(['Năm','Chính sách','Ô đủ điều kiện','Tỷ lệ ngày ngập trung bình','Trung vị ngày hợp lệ'],[
 [str(x['year']),x['policy'],f(x['eligible_cells'],0),f(x['mean_day_occurrence'],4),f(x['median_valid_days'],1)] for x in summary],
 [.65,1.0,1.25,2.1,1.9])
p('Giá trị trung bình trong bảng được tính trên các ô đủ điều kiện của từng chính sách. Tập ô này có thể khác nhau, nên không xem chênh lệch trung bình là tác động nhân quả của bộ lọc. Phần tiếp theo đối chiếu riêng các ô cùng đủ điều kiện.')
image('observed_area_and_coverage.png')
caption('Hình 1. Diện tích ngập và diện tích quan sát hợp lệ ở các ngày có ảnh. Đồ thị không nội suy qua khoảng trống giữa các năm; biến động độ bao phủ phải được đọc cùng biến động ngập.')
p('Đồ án mô tả sản phẩm vệ tinh tại những thời điểm có quan sát. Các cực trị diện tích không tự xác định số trận lũ, số ngày ngập liên tục, độ sâu hoặc mức độ thiệt hại.')
page()
h('4 Phân bố không gian với chính sách standard')
image('occurrence_standard.png',6.25)
caption('Hình 2. Tỷ lệ ngày ghi nhận ngập ở các ô đủ điều kiện; lưới 1 km, ngưỡng diện tích ngập 1%. Vùng trống không được xem là không ngập. Mỗi năm có mức độ bao phủ riêng.')
page()
h('5 Phân bố không gian với chính sách strict')
image('occurrence_strict.png',6.25)
caption('Hình 3. Kết quả sau khi loại thêm pixel có advisory flag. Tập quan sát hợp lệ thay đổi, vì vậy tỷ lệ ngập có thể tăng hoặc giảm so với standard.')
page()
h('6 Độ ổn định của kết quả theo chính sách')
table(['Năm','Ô cùng đủ điều kiện','Chênh lệch trung vị tỷ lệ','Tương quan thứ hạng','Jaccard top 20'],[
 [x['year'],x['common_qualified_cells'],f(x['median_occurrence_change'],4),f(x['spearman_on_common_cells'],4),f(x['top20_jaccard'],4)] for x in comparison],
 [.65,1.5,1.8,1.5,1.45])
p('Chênh lệch được tính bằng strict trừ standard trên các ô cùng đủ điều kiện. Tương quan thứ hạng cho biết mức ổn định của thứ tự các ô; Jaccard bằng số ô giao nhau chia cho số ô hợp của hai tập tối đa 20 ô có tỷ lệ cao và có ngày ngập. Các chỉ số này đánh giá độ nhạy của kết quả đối với lựa chọn dữ liệu, không phải độ chính xác ngập.')
rho=[float(x['spearman_on_common_cells']) for x in comparison if x['spearman_on_common_cells']]
jaccard=[float(x['top20_jaccard']) for x in comparison if x['top20_jaccard']]
p(f'Tương quan thứ hạng nằm trong khoảng {min(rho):.3f}–{max(rho):.3f}, nhưng Jaccard top 20 chỉ đạt {min(jaccard):.3f}–{max(jaccard):.3f}. Như vậy, thứ hạng toàn vùng khá tương đồng trong khi danh sách ô ưu tiên vẫn nhạy với chính sách dữ liệu. Chưa có kiểm chứng độc lập để kết luận chính sách nào chính xác hơn.')
p('Tệp threshold_sensitivity.csv trình bày kết quả ở ba ngưỡng diện tích 1%, 5% và 10%. Tệp hotspots_top20.csv bổ sung tọa độ tâm ô và tên tỉnh theo ranh giới 2020. Tên tỉnh được gán theo tâm ô; ô giao ranh giới cần đối chiếu trực tiếp bản đồ trước khi sử dụng.')
h('So sánh trên lưới chung giữa các năm',2)
table(['Năm','Chính sách','Ô chung','Tỷ lệ ngày ngập trung bình','Trung vị ngày hợp lệ'],[
 [x['year'],x['policy'],x['common_cells'],f(x['mean_day_occurrence'],4),f(x['median_valid_days'],1)] for x in matched_years],
 [.65,1.0,1.25,2.1,1.9])
p('Phân tích bổ sung này giữ cố định tập ô cùng đủ điều kiện trong mọi năm của từng chính sách. Khác biệt lịch thu nhận và tính không ngẫu nhiên của ảnh thiếu vẫn còn; không suy ra xu thế khí hậu hoặc tác động công trình từ chênh lệch tỷ lệ.')
page()
h('7 Đánh giá hiệu năng trên một máy')
p(f'Môi trường ghi nhận {environment["logical_cpus"]} CPU logic và {environment.get("physical_ram_bytes",0)/1e9:.2f} GB RAM vật lý. Spark được cấp tối đa bốn luồng tác vụ trong local[4]; RAM cài đặt không phải bộ nhớ đỉnh của chương trình. Phiên bản thư viện và Java được lưu trong environment.json.')
table(['Tập thử','Cách chạy','Trung vị giây','Min giây','Max giây'],[
 [x['workload'],x['mode'],f(x['median']),f(x['min']),f(x['max'])] for x in benchmark],
 [1.4,1.2,1.45,1.35,1.35])
p('Mỗi cấu hình được chạy ba lần trên cùng đầu vào của từng tập thử. Thời gian đo gồm xử lý raster, lập lịch và thu thập bảng tổng hợp; không gồm tải mạng hoặc khởi tạo JVM. Hệ thống và tệp đầu vào được làm nóng trước, không lưu kết quả RDD để tái sử dụng. Đầu ra giữa các cấu hình được so khớp checksum sau sắp xếp.')
bm={(x['workload'],x['mode']):float(x['median']) for x in benchmark}
p(f'Với tập ô ảnh gốc, Spark bốn phân vùng có trung vị {bm[("native_tile","spark_p4")]:.3f} giây so với {bm[("native_tile","serial")]:.3f} giây của serial, nhanh hơn khoảng {bm[("native_tile","serial")]/bm[("native_tile","spark_p4")]:.2f} lần. Ở vùng mẫu nhỏ, cùng cấu hình Spark lại chậm hơn khoảng {bm[("small_roi","spark_p4")]/bm[("small_roi","serial")]:.2f} lần. Khoảng min–max của hai và bốn phân vùng chồng lấn, nên chưa khẳng định khác biệt có ý nghĩa thống kê.')
image('benchmark.png')
caption('Hình 4. Trung vị và khoảng min–max. serial chạy tuần tự; spark_p1, spark_p2, spark_p4 thay đổi số phân vùng trong local[4]. Đây là thí nghiệm đồng thời trên một máy, không chứng minh mở rộng cụm nhiều máy.')
page()
h('8 Đối chiếu nghiên cứu và đóng góp')
p('Bài báo nền là Afifi và Magdy (2024), nghiên cứu lập bản đồ ngập tại An Giang bằng Sentinel-1 SAR. Theo bản tóm tắt công khai, tác giả so sánh Global Flood Mapper trên Google Earth Engine với Otsu kết hợp phát hiện thay đổi. Global Flood Mapper trong bài khác Copernicus Global Flood Monitoring được sử dụng trong đồ án. Nhóm chưa tuyên bố tái lập toàn văn nghiên cứu này.')
p('Đồ án kế thừa bài toán phân tích ngập trong khu vực. Đóng góp thực hiện ở phạm vi môn học gồm quy trình thu nhận có truy vết, xử lý raster theo khối trên Spark, tổng hợp có xét độ bao phủ, đối chiếu chính sách advisory trên cùng các ô đủ điều kiện và thí nghiệm hiệu năng có kiểm tra đầu ra. Việc đổi dữ liệu, thêm Spark hoặc ghép ảnh không tự tạo tính mới khoa học.')
p('OCHA đã có triển khai tổng hợp GFM theo thời gian và truy vết ngày nguồn; nhóm ghi nhận tiền lệ này, không nhận các ý tưởng đó là sáng kiến riêng. Những nhận xét về vùng nghiên cứu và độ nhạy chính sách phải dựa vào kết quả thực nghiệm đã lưu, không thay thế một tổng quan tài liệu đầy đủ.')
h('9 Giới hạn và khả năng tái lập')
p('Sản phẩm GFM là phân loại hỗ trợ bởi mô hình từ vệ tinh; chất lượng chịu ảnh hưởng mặt phủ, hình học radar, tham chiếu và phiên bản xử lý. Không có số đo trạm hay nhãn ngập độc lập trong thực nghiệm hiện tại. Các năm có cấu hình vệ tinh và số lần quan sát khác nhau. Kết quả không xác định nguyên nhân do mưa, triều hoặc vận hành công trình.')
p('Bộ dữ liệu hiện tại không đạt điều kiện không có tham chiếu tương lai đối với ngày ảnh. Không dùng các kiểm tra triển khai đã đạt để chứng nhận tính độc lập theo thời gian hoặc hiệu năng dự báo. Nếu bổ sung dự báo, cần thiết kế lại nguồn tham chiếu theo thời điểm sẵn có và kiểm tra cả các tham số nguồn, không chỉ tách train/test.')
p(f'Các mục thiếu lớp chất lượng bị loại thuộc ngày {excluded_dates}. Không xem sự thiếu dữ liệu này là ngẫu nhiên hoặc là không ngập. Chuẩn hóa theo số lần quan sát hợp lệ không loại được toàn bộ sai lệch lấy mẫu; danh sách loại bỏ được giữ để truy vết.')
p(f'Lần chạy chính dùng Spark {meta["spark"]}, {meta["master"]}, {meta["partitions"]} phân vùng và khối {meta["block"]} pixel. Tổng thời gian bước phân tích sau khi khởi tạo Spark là {meta["seconds"]:.1f} giây; bước này có thể tái sử dụng các tệp trung gian hợp lệ. Dấu vết đầu vào và bộ xử lý raster: {meta["run_id"]}. Tệp verification.json ghi {sum(verification["checks"].values())} kiểm tra đạt; phạm vi là tính nhất quán dữ liệu và triển khai, không chứng minh tính mới tuyệt đối hoặc độ đúng thực địa.')
p('Mã nguồn, phiên bản thư viện, siêu dữ liệu, checksum và lệnh thực thi nằm trong thư mục mekong_flood. Mở viewer.html để xem bản đồ không cần mạng, chọn năm/chính sách và xem tọa độ ô. Lệnh run.ps1 chạy các bước download, analyze, benchmark, report và verify.')
h('Tài liệu tham khảo',2)
for text in [
'[1] Afifi và Magdy (2024). https://doi.org/10.1080/2150704X.2024.2388846',
'[2] Copernicus GFM/EODC, lớp sản phẩm. https://extwiki.eodc.eu/en/GFM/PUM/Products',
'[3] JRC, đánh giá chất lượng và quy ước mã raster. https://publications.jrc.ec.europa.eu/repository/handle/JRC142154',
'[4] Government of Viet Nam/HDX qua geoBoundaries gbHumanitarian, ranh giới 2020, CC BY 3.0 IGO. https://www.geoboundaries.org/api.html',
'[5] Apache Sedona. https://sedona.apache.org/latest/tutorial/raster/',
'[6] OCHA, tổng hợp GFM và nguồn gốc quan sát. https://ocha-dap.github.io/ds-flood-gfm/gfm-exploration/02_temporal_compositing.html']:
    start=text.index('https://');url=text[start:]
    par=p(text[:start])
    rid=doc.part.relate_to(url,'http://schemas.openxmlformats.org/officeDocument/2006/relationships/hyperlink',is_external=True)
    anchor=OxmlElement('w:hyperlink');anchor.set(qn('r:id'),rid)
    rr=OxmlElement('w:r');props=OxmlElement('w:rPr')
    color=OxmlElement('w:color');color.set(qn('w:val'),'245B7A');props.append(color)
    size=OxmlElement('w:sz');size.set(qn('w:val'),'18');props.append(size);rr.append(props)
    value=OxmlElement('w:t');value.text=url;rr.append(value);anchor.append(rr);par._p.append(anchor)
    for run in par.runs:run.font.size=Pt(9)
doc.core_properties.title='Báo cáo đồ án phân tích ngập quan sát được tại Đồng bằng sông Cửu Long'
doc.core_properties.author=''
path=OUT/'BAO_CAO_DO_AN_MEKONG.docx';doc.save(path)
print(path)
