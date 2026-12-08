"""Generate figures, a self-contained offline viewer, and a factual results report."""
import argparse
import json
from pathlib import Path
import numpy as np
import pandas as pd
from shapely.geometry import shape
from .acquire import ROOT, dump


def mdtable(df):
    rows=[list(map(str,df.columns))]+df.astype(str).values.tolist()
    return '\n'.join(['| '+' | '.join(rows[0])+' |','| '+' | '.join(['---']*len(rows[0]))+' |']+
                     ['| '+' | '.join(r)+' |' for r in rows[1:]])


def draw(out):
    from .environment import capture
    environment=capture(out)
    import matplotlib
    matplotlib.use('Agg')
    import matplotlib.pyplot as plt
    from matplotlib.colors import Normalize
    from pyproj import Transformer
    from shapely.ops import transform
    annual=pd.read_parquet(out/'annual_cells.parquet')
    daily=pd.read_csv(out/'daily_summary.csv')
    meta=json.loads((out/'run_metadata.json').read_text(encoding='utf-8'))
    excluded=json.loads((ROOT/'outputs/missing_assets.json').read_text(encoding='utf-8'))
    excluded_stamps=sorted({x['item'].split('_')[2][:8] for x in excluded})
    excluded_dates=', '.join(x[:4]+'-'+x[4:6]+'-'+x[6:8] for x in excluded_stamps) or 'không có'
    aoi=shape(json.loads((ROOT/'data/aoi/mekong_2020.geojson').read_text(encoding='utf-8'))['features'][0]['geometry'])
    projected=transform(Transformer.from_crs(4326,6933,always_xy=True).transform,aoi)
    figures=out/'figures';figures.mkdir(exist_ok=True)
    years=sorted(annual.year.astype(str).unique())
    annual['year']=annual.year.astype(str)
    primary=annual[np.isclose(annual.flood_threshold,.01)].copy()
    qualified=primary[primary.qualifies]
    cohorts=qualified.groupby(['policy','gx','gy']).year.nunique().reset_index(name='years_observed')
    common_keys=cohorts[cohorts.years_observed==len(years)][['policy','gx','gy']]
    matched=qualified.merge(common_keys,on=['policy','gx','gy'],validate='many_to_one')
    year_comparison=matched.groupby(['year','policy']).agg(common_cells=('gx','size'),
        mean_day_occurrence=('day_occurrence','mean'),median_valid_days=('valid_days','median')).reset_index()
    year_comparison.to_csv(out/'year_comparison_common_cells.csv',index=False)
    import pyarrow.parquet as pq
    observation_counts={policy:{'valid_pixel_days':0,'flood_pixel_days':0,'eligible_valid_pixel_days':0}
                        for policy in ['standard','strict']}
    for batch in pq.ParquetFile(out/'daily_cells.parquet').iter_batches(batch_size=65536,
                     columns=['policy','valid_pixels','flood_pixels','eligible']):
        b=batch.to_pandas()
        for policy in observation_counts:
            sub=b[b.policy==policy]
            observation_counts[policy]['valid_pixel_days']+=int(sub.valid_pixels.sum())
            observation_counts[policy]['flood_pixel_days']+=int(sub.flood_pixels.sum())
            observation_counts[policy]['eligible_valid_pixel_days']+=int(sub.loc[sub.eligible,'valid_pixels'].sum())
    dump(out/'observation_inventory.json',{'policies':observation_counts,
         'unit':'native pixel-day after within-day/tile deduplication; policies overlap and must not be added as independent data'})
    for policy in ['standard','strict']:
        columns=min(2,len(years));rows=(len(years)+columns-1)//columns
        fig,axes=plt.subplots(rows,columns,figsize=(8.8,10.6) if rows>1 else (6.5*columns,5.8),squeeze=False,constrained_layout=True)
        flat=axes.ravel()
        for ax,year in zip(flat,years):
            for poly in getattr(projected,'geoms',[projected]):
                xy=np.asarray(poly.exterior.coords)/1000
                ax.plot(xy[:,0],xy[:,1],color='#6b7280',linewidth=.35)
            data=primary[(primary.year==year)&(primary.policy==policy)&primary.qualifies]
            im=ax.scatter(data.gx+.5,data.gy+.5,c=data.day_occurrence,s=3,marker='s',vmin=0,vmax=1,cmap='YlOrRd')
            if data.empty:ax.text(.5,.5,'Chưa đủ số ngày hợp lệ',transform=ax.transAxes,ha='center',fontsize=9)
            ax.set_title(year);ax.set_aspect('equal');ax.set_xlabel('EPSG:6933 X (km)')
            from matplotlib.ticker import MaxNLocator
            ax.xaxis.set_major_locator(MaxNLocator(4));ax.yaxis.set_major_locator(MaxNLocator(5))
            ax.tick_params(labelsize=9.5)
            ax.set_ylabel('EPSG:6933 Y (km)',fontsize=9.5)
        for ax in flat[len(years):]:ax.set_visible(False)
        fig.colorbar(im,ax=list(flat[:len(years)]),label='Tỷ lệ ngày ghi nhận ngập trong ngày đủ bao phủ',shrink=.7)
        fig.suptitle(f'Ngập quan sát được tại ĐBSCL\nChính sách {policy} · ngưỡng diện tích 1%',fontsize=12)
        fig.savefig(figures/f'occurrence_{policy}.png',dpi=180,bbox_inches='tight');plt.close(fig)
    fig,axes=plt.subplots(2,1,figsize=(12,7),sharex=True,constrained_layout=True)
    for policy in ['standard','strict']:
        sub=daily[daily.policy==policy]
        for _,year in sub.groupby('year'):
            dates=pd.to_datetime(year.date)
            axes[0].plot(dates,year.observed_flood_m2/1e6,'.-',markersize=2,linewidth=.6,label=policy if str(year.year.iloc[0])==str(years[0]) else None)
            axes[1].plot(dates,year.observed_valid_m2/1e6,'.-',markersize=2,linewidth=.6)
    axes[0].set_ylabel('Diện tích ngập quan sát (km²)');axes[0].legend()
    axes[1].set_ylabel('Diện tích có quan sát hợp lệ (km²)');axes[1].set_xlabel('Ngày UTC có ảnh')
    axes[0].set_title('Diện tích tại những ngày có quan sát — không nội suy qua khoảng trống')
    for ax in axes:ax.grid(alpha=.2)
    fig.savefig(figures/'observed_area_and_coverage.png',dpi=180);plt.close(fig)
    bench_file=ROOT/'outputs/validation/benchmark_summary.csv'
    if bench_file.exists():
        bench=pd.read_csv(bench_file)
        workloads=list(bench.workload.unique())
        fig,axes=plt.subplots(1,len(workloads),figsize=(11,4.8),squeeze=False,constrained_layout=True)
        for ax,workload in zip(axes[0],workloads):
            b=bench[bench.workload==workload].set_index('mode').reindex(['serial','spark_p1','spark_p2','spark_p4'])
            ax.bar(b.index,b['median'],color=['#64748b','#6baed6','#3182bd','#08519c'])
            ax.errorbar(range(len(b)),b['median'],yerr=[b['median']-b['min'],b['max']-b['median']],fmt='none',ecolor='#1e293b',capsize=4)
            ax.set_title(workload);ax.set_ylabel('Thời gian (giây)');ax.tick_params(axis='x',rotation=20);ax.grid(axis='y',alpha=.2)
        fig.suptitle('Trung vị và khoảng min–max của 3 lượt chạy · một máy local[4]')
        fig.savefig(figures/'benchmark.png',dpi=180,bbox_inches='tight');plt.close(fig)
    sensitivity=(annual[annual.qualifies].groupby(['year','policy','flood_threshold']).agg(
        cells=('day_occurrence','size'),mean_occurrence=('day_occurrence','mean')).reset_index())
    sensitivity.to_csv(out/'threshold_sensitivity.csv',index=False)
    comparisons=[]
    for year in years:
        std=primary[(primary.year==year)&(primary.policy=='standard')&primary.qualifies]
        strict=primary[(primary.year==year)&(primary.policy=='strict')&primary.qualifies]
        common=std.merge(strict,on=['gx','gy'],suffixes=('_standard','_strict'))
        def topkeys(df):
            t=df[df.flood_days>0].sort_values(['day_occurrence','valid_days','gx','gy'],ascending=[False,False,True,True]).head(20)
            return set(zip(t.gx,t.gy))
        a,b=topkeys(std),topkeys(strict)
        rho=common.day_occurrence_standard.rank().corr(common.day_occurrence_strict.rank()) if len(common)>1 else float('nan')
        comparisons.append({'year':year,'common_qualified_cells':len(common),'standard_cells':len(std),'strict_cells':len(strict),
            'median_occurrence_change':float((common.day_occurrence_strict-common.day_occurrence_standard).median()) if len(common) else None,
            'spearman_on_common_cells':float(rho) if pd.notna(rho) else None,
            'top20_jaccard':len(a&b)/len(a|b) if a|b else None})
    comparison=pd.DataFrame(comparisons)
    comparison.to_csv(out/'quality_policy_comparison.csv',index=False)
    correlations=comparison.spearman_on_common_cells.dropna()
    overlaps=comparison.top20_jaccard.dropna()
    quality_finding=(f'Tương quan thứ hạng trên các ô chung nằm trong khoảng {correlations.min():.3f}–{correlations.max():.3f}, '
        f'trong khi Jaccard của top 20 chỉ nằm trong khoảng {overlaps.min():.3f}–{overlaps.max():.3f}. '
        'Thứ hạng tổng thể có thể khá tương đồng nhưng danh sách ô ưu tiên vẫn nhạy với chính sách chất lượng. '
        'Đây chưa phải bằng chứng chính sách nào phản ánh ngập thực tế chính xác hơn.') if len(correlations) and len(overlaps) else 'Tập thử chưa đủ ô để so sánh độ ổn định thứ hạng.'
    benchmark_finding='Chưa có thí nghiệm hiệu năng hoàn tất.'
    if bench_file.exists():
        b=pd.read_csv(bench_file).set_index(['workload','mode'])
        speedup=b.loc[('native_tile','serial'),'median']/b.loc[('native_tile','spark_p4'),'median']
        overhead=b.loc[('small_roi','spark_p4'),'median']/b.loc[('small_roi','serial'),'median']
        benchmark_finding=(f'Ở tập sáu tác vụ ô ảnh gốc, trung vị serial là {b.loc[("native_tile","serial"),"median"]:.3f} giây '
            f'và Spark bốn phân vùng là {b.loc[("native_tile","spark_p4"),"median"]:.3f} giây, tương ứng nhanh hơn khoảng {speedup:.2f} lần. '
            f'Ở vùng mẫu nhỏ, Spark bốn phân vùng lại chậm hơn serial khoảng {overhead:.2f} lần. '
            'Khoảng min–max giữa hai và bốn phân vùng có chồng lấn; ba lượt đo chưa đủ để khẳng định khác biệt có ý nghĩa thống kê.')
    # Historical province names and coordinates, not just opaque grid identifiers.
    inverse=Transformer.from_crs(6933,4326,always_xy=True)
    import shapely
    province_doc=json.loads((ROOT/'data/aoi/provinces_2020.geojson').read_text(encoding='utf-8'))
    names={'Long An':'Long An','Dong Thap':'Đồng Tháp','An Giang':'An Giang','Tien Giang':'Tiền Giang',
           'Vinh Long':'Vĩnh Long','Ben Tre':'Bến Tre','Kien Giang':'Kiên Giang','Can Tho city':'Cần Thơ',
           'Hau Giang':'Hậu Giang','Tra Vinh':'Trà Vinh','Soc Trang':'Sóc Trăng','Bac Lieu':'Bạc Liêu','Ca Mau':'Cà Mau'}
    features=province_doc['features'];geoms=[shape(f['geometry']) for f in features]
    locations=primary[['gx','gy']].drop_duplicates().copy()
    lon,lat=inverse.transform((locations.gx+.5)*1000,(locations.gy+.5)*1000)
    locations['longitude']=lon;locations['latitude']=lat
    labels=np.full(len(locations),'Ô giao ranh giới',dtype=object)
    pairs=shapely.STRtree(geoms).query(shapely.points(lon,lat),predicate='intersects')
    for point_index,province_index in zip(*pairs):labels[point_index]=names[features[province_index]['properties']['shapeName']]
    locations['province_2020']=labels
    primary=primary.merge(locations,on=['gx','gy'],validate='many_to_one')
    locations.to_csv(out/'grid_locations.csv',index=False)
    top=pd.read_csv(out/'hotspots_top20.csv')
    if len(top):
        top=top.drop(columns=['longitude','latitude','province_2020'],errors='ignore').merge(locations,on=['gx','gy'],validate='many_to_one')
        top.to_csv(out/'hotspots_top20.csv',index=False)
    packed=[[str(r.year),r.policy,int(r.gx),int(r.gy),round(float(r.day_occurrence),5) if pd.notna(r.day_occurrence) else None,
             int(r.valid_days),round(float(r.pixel_observation_occurrence),5) if pd.notna(r.pixel_observation_occurrence) else None,
             r.province_2020,round(float(r.longitude),5),round(float(r.latitude),5)]
            for r in primary.itertuples()]
    outlines=[]
    for poly in getattr(projected,'geoms',[projected]):
        simplified=poly.simplify(200,preserve_topology=True)
        outlines.append([[round(x/1000,3),round(y/1000,3)] for x,y in simplified.exterior.coords])
    province_lines=[]
    projector=Transformer.from_crs(4326,6933,always_xy=True)
    for feature,g in zip(features,geoms):
        projected_province=transform(projector.transform,g)
        simple=projected_province.simplify(150,preserve_topology=True)
        borders=[[[round(x/1000,3),round(y/1000,3)] for x,y in poly.exterior.coords]
                 for poly in getattr(simple,'geoms',[simple])]
        point=projected_province.representative_point()
        province_lines.append({'name':names[feature['properties']['shapeName']],
                               'point':[point.x/1000,point.y/1000],'borders':borders})
    payload={'rows':packed,'outlines':outlines,'years':years,'meta':meta,'provinces':province_lines,
             'columns':['year','policy','gx','gy','day_occurrence','valid_days','pixel_observation_occurrence','province_2020','longitude','latitude']}
    template=(ROOT/'assets/viewer_template.html').read_text(encoding='utf-8')
    (out/'viewer.html').write_text(template.replace('__DATA__',json.dumps(payload,ensure_ascii=False,separators=(',',':'))),encoding='utf-8')
    summary=primary[primary.qualifies].groupby(['year','policy']).agg(
        eligible_cells=('gx','size'),mean_day_occurrence=('day_occurrence','mean'),median_valid_days=('valid_days','median')).reset_index()
    dump(out/'result_summary.json',json.loads(summary.to_json(orient='records')))
    report=f'''# Kết quả phân tích ngập quan sát được tại ĐBSCL

## Phạm vi và trạng thái

Kết quả được tạo từ dữ liệu thật bằng mã nguồn trong thư mục này. Phạm vi chỉ gồm Đồng bằng sông Cửu Long thuộc Việt Nam theo 13 tỉnh thành trong ranh giới năm 2020; phần ảnh ngoài vùng được loại bằng mặt nạ không gian. Xem kiểm tra phạm vi trong `country_scope.json`. Đây là phân tích hồi cứu sản phẩm phân loại Copernicus GFM; chưa được kiểm chứng độc lập bằng số đo thực địa. Không phải hệ thống dự báo hoặc cảnh báo thời gian thực.

- Mã lần chạy: `{meta['run_id']}`.
- Số ngày có dữ liệu đầu vào: {meta['dates']}; số tác vụ ngày–ô ảnh: {meta['tasks']}.
- Số bản ghi ngày–ô lưới–chính sách: {meta['daily_cell_rows']:,}.
- Spark {meta['spark']}, cấu hình `{meta['master']}`, {meta['partitions']} phân vùng.
- Điều kiện ngày đủ bao phủ: diện tích hợp lệ ≥ {meta['min_coverage']:.0%} diện tích ô trong AOI; ô được xếp hạng nếu có ≥ {meta['min_days']} ngày đáp ứng.
- Chỉ phân tích ô có ít nhất {meta.get('min_cell_area_m2',0):,.0f} m² nằm trong AOI; bỏ mảnh biên quá nhỏ để tránh tỷ lệ không ổn định.
- Ngưỡng chính xác định ngày có ngập ở ô: diện tích ngập / diện tích quan sát hợp lệ ≥ 1%; so sánh độ nhạy thêm 5% và 10%.

## Thống kê theo năm và chính sách

{mdtable(summary.round(5))}

### So sánh trên tập ô cùng đủ điều kiện trong mọi năm

{mdtable(year_comparison.round(5))}

Tập lưới chung giữ thành phần không gian cố định giữa bốn năm trong từng chính sách. Điều này không loại được khác biệt về lịch thu nhận hoặc tính không ngẫu nhiên của dữ liệu thiếu, do đó không diễn giải chênh lệch thành xu thế khí hậu hoặc tác động công trình.

### So sánh chính sách chất lượng trên các ô cùng đủ điều kiện

{mdtable(comparison.round(5))}

Hệ số tương quan thứ hạng được tính trên các ô cùng đủ điều kiện; Jaccard đo giao/hợp hai tập tối đa 20 ô có tỷ lệ cao và có ngày ngập. Đây là độ ổn định của kết quả khi thay đổi chính sách dữ liệu, không phải độ chính xác phân loại hoặc bằng chứng quan hệ nhân quả.

{quality_finding}

## Kết quả hiệu năng

{benchmark_finding}

`standard` loại NoData, vùng exclusion và vùng nước tham chiếu, nhưng giữ quan sát có advisory. `strict` loại thêm quan sát có bất kỳ advisory flag nào. Mỗi chính sách có mẫu số riêng. Cần đọc đồng thời bản đồ tỷ lệ và số ngày hợp lệ.

## Phương pháp

Trong cùng ngày UTC và ô ảnh gốc, hợp nhất pixel hợp lệ và pixel ngập bằng phép OR để không đếm lặp các cảnh chồng lấn. Những ngày khác nhau không được ghép thành một ảnh đồng thời. Pixel được phân ô theo tâm pixel vào lưới 1 km EPSG:6933. Sedona tính diện tích giao giữa lưới và đa giác vùng nghiên cứu; rasterio chạy trong Python worker của Spark đọc ảnh theo khối.

Diện tích native pixel được hiệu chỉnh bằng hệ số diện tích phép chiếu tại tâm khối. Đây là xấp xỉ, không phải diện tích geodesic chính xác từng pixel. Biến thiên hệ số lớn nhất trong khối: {meta['qa']['max_scale_spread']:.6%}. Phân ô theo tâm pixel có sai số ở biên; tỷ lệ bao phủ lớn nhất ghi nhận: {meta['qa']['max_coverage']:.6f}. Không tự cắt số liệu diện tích để che sai lệch biên.

## Chống leakage và nguồn gốc

Không có mô hình huấn luyện trong phần lõi. Không dùng lớp GFM vừa làm đầu vào vừa tuyên bố là nhãn kiểm chứng độc lập. Các sản phẩm lưu trữ có thể đã được tái xử lý và sử dụng tham chiếu nhiều năm; xem `data_audit.json` trước mọi diễn giải theo thời điểm quá khứ. Ngưỡng chính và ngưỡng độ nhạy được ghi trong cấu hình, không chọn để làm đẹp kết quả.

Kiểm toán ghi nhận 1.043 mục ảnh có thời điểm kết thúc tham chiếu suy từ tên tệp sau ngày ảnh. Vì vậy bộ đầu vào hiện tại không đạt điều kiện không sử dụng tham chiếu tương lai đối với ngày ảnh. Kết quả chỉ dùng cho mô tả hồi cứu, không dùng để tuyên bố hiệu năng dự báo tại thời điểm quá khứ. Xem `leakage_review.json`; các kiểm tra triển khai đạt không chứng nhận tính độc lập theo thời gian.

## Đóng góp và tiền lệ

Đóng góp thực hiện ở phạm vi môn học là quy trình dữ liệu có truy vết, tổng hợp có xét độ bao phủ, so sánh hai chính sách chất lượng và thí nghiệm hiệu năng. Không tuyên bố thuật toán phát hiện ngập mới. Bài Afifi–Magdy (2024) là cơ sở về bài toán An Giang; tên Global Flood Mapper trong bài khác Copernicus Global Flood Monitoring. OCHA đã có triển khai ghép GFM theo thời gian và truy vết ngày nguồn, vì vậy đây không phải ý tưởng được nhận là mới riêng của nhóm.

## Tệp kết quả

- `viewer.html`: mở trực tiếp bằng trình duyệt, hoạt động không cần mạng; có bộ lọc năm/chính sách/số ngày hợp lệ.
- `daily_cells.parquet`: số liệu ô theo ngày, có coverage và điều kiện hợp lệ.
- `annual_cells.parquet`: chỉ số năm, hai chính sách, ba ngưỡng.
- `hotspots_top20.csv`: danh sách ô ưu tiên theo chỉ số, chưa phải xác nhận mức rủi ro thực địa.
- `figures/`: bản đồ và biểu đồ độc lập để đưa vào báo cáo.
- `run_metadata.json`, `input_tasks.json`, `extraction_tasks.json`: cấu hình và truy vết lần chạy.

## Giới hạn

Có {len(excluded)} mục bị loại vì thiếu lớp chất lượng sử dụng được, thuộc các ngày {excluded_dates}. Không coi việc thiếu dữ liệu này là ngẫu nhiên hoặc mặc định là không ngập. Danh sách gốc được giữ trong `outputs/missing_assets.json`.

Không suy ra độ sâu, số ngày ngập liên tục hoặc nguyên nhân vận hành công trình. Độ bao phủ Sentinel-1, phiên bản sản phẩm và vùng nước tham chiếu có thể khác giữa năm. So sánh tỷ lệ quan sát không loại được toàn bộ sai lệch lấy mẫu. Quy mô Big Data phải được đối chiếu thống kê dung lượng thực trong `dataset_inventory.json`; số mục STAC hoặc số pixel chưa đủ để khẳng định hệ thống cần cụm nhiều máy.

## Tài liệu và ghi nhận nguồn

1. Afifi và Magdy (2024): https://doi.org/10.1080/2150704X.2024.2388846
2. Copernicus GFM/EODC, lớp sản phẩm: https://extwiki.eodc.eu/en/GFM/PUM/Products
3. JRC, quy ước mã raster và đánh giá chất lượng: https://publications.jrc.ec.europa.eu/repository/bitstream/JRC142154/JRC142154_01.pdf
4. Government of Viet Nam/HDX qua geoBoundaries gbHumanitarian, ranh giới 2020, CC BY 3.0 IGO; xem metadata gốc trong `data/source_metadata/`.
5. Apache Sedona: https://sedona.apache.org/latest/tutorial/raster/
6. OCHA, triển khai liên quan: https://ocha-dap.github.io/ds-flood-gfm/gfm-exploration/02_temporal_compositing.html
'''
    (out/'BAO_CAO_KET_QUA.md').write_text(report,encoding='utf-8')
    print('REPORT_COMPLETE',out,flush=True)


if __name__=='__main__':
    parser=argparse.ArgumentParser();parser.add_argument('--sample',action='store_true')
    args=parser.parse_args();draw(ROOT/('outputs/pilot' if args.sample else 'outputs/analysis'))
