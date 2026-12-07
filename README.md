# E-Commerce Intel Platform

## Note sau 2 ngày đầu cào Tiki (05/12 & 06/12) — Ae nhớ đọc để né bẫy ở GĐ sau

Sau 2 ngày chạy cào Tiki (`400` sản phẩm/ngày, chia đều `80` SP × `5` ngành), dữ liệu `products.parquet` khớp sạch schema không lỗi và đã bắt đầu thấy biến động thật (`20` SP đổi giá sau 24h). Tuy nhiên lúc soi kỹ data gốc thì lòi ra **4 điểm hơi dị** dễ làm gãy code ở tầng dbt, BI và ML, tao note lại đây để tụi mày làm GĐ sau chú ý né:

### 1. `spid` có thể đổi qua đêm → làm `quantity_sold` tụt âm hoặc nhảy vọt ảo
-  Giữa ngày 05/12 và 06/12 có **9/400 sản phẩm** vẫn giữ nguyên `product_id` nhưng đổi `spid` (do Tiki đổi sang biến thể mặc định khác của shop). Đi kèm với nó là `quantity_sold` nhảy theo biến thể mới: có con tụt ngược từ `14 -> 12` (`-2`), `65 -> 60` (`-5`), hoặc nhảy một phát `778 -> 2,890` (`+2,112`) chỉ sau 1 đêm. Ngoài ra có 1 shop đổi `is_official_store` từ `False -> True` dù `seller_id` vẫn y nguyên.
- **Ae chú ý:**
  - **TV3 làm dbt (`fact_price_daily`):** đừng lấy `spid` làm khóa chính, cứ giữ đúng bộ 4 cột `(source, product_id, seller_id, crawl_date)` như đặc tả.
  - **TV2 làm ML / tính lượt bán theo ngày (`delta_sold = hôm nay - hôm qua`):** phải check thêm điều kiện **`spid` không đổi** và **chặn âm (`>= 0`)**, đừng trừ thẳng tay kẻo ra số bán âm hoặc spike ảo.

### 2. Hàng chưa có đánh giá đang mang `rating_average = 0.0` (chứ không phải `NULL`)
-  Có tới **173/400 sản phẩm (`43.25%`)** có `review_count = 0`, và cột `rating_average` của tụi nó đang ghi là `0.0`.
- **Ae chú ý:** Trong SQL/Pandas, hàm `AVG()` bỏ qua `NULL` chứ **không bỏ qua `0.0`**. Nếu để nguyên mà tính trung bình sao theo ngành hay theo shop là điểm bị kéo tụt xuống đáy ngay. Lúc viết `stg_tiki_products.sql` nhớ ép lại:
  ```sql
  CASE WHEN review_count = 0 THEN NULL ELSE rating_average END AS rating_average
  ```

### 3. `quantity_sold` khuyết ~24% (`NULL`) & `discount_rate = 0` chiếm ~76%
- `97/400` sản phẩm không hiện lượt bán (`NULL` — hàng mới/bán ít nên Tiki ẩn), và `306/400` sản phẩm đang bán nguyên giá (`discount_rate = 0`).
- **Ae chú ý:** Đây là trạng thái bình thường của data chứ không phải lỗi cào, **tuyệt đối đừng drop dòng**. Tới GĐ3 chạy `KMeans` hay `IsolationForest` thì nhớ xử lý `NULL` ở `quantity_sold` trước (tạo cột cờ hoặc impute hợp lý), và đừng dùng Z-score thường trên `discount_rate` vì phân phối lệch hết về `0` (cứ dùng Robust Z-Score / Isolation Forest như kế hoạch).

### 4. Đọc file `crawl_date=YYYY-MM-DD/*.parquet` bằng Python dễ văng lỗi kiểu
-Thư mục chứa file đặt tên là `crawl_date=2026-12-05/`, trùng tên với cột `crawl_date` (kiểu `date32`) nằm bên trong file. Nếu chạy `pd.read_parquet(".../crawl_date=2026-12-05/products.parquet")` hay `pq.read_table(...)` trực tiếp thì PyArrow tự suy luận partition thành string rồi đụng với `date32` trong file và văng `ArrowTypeError`.
- **Ae chú ý:**
  - Cần đọc lẻ 1 file bằng Python: dùng `pq.ParquetFile(path).read().to_pandas()`.
  - Cần đọc gộp nhiều ngày cho dbt / BI / ML: dùng **DuckDB** (`read_parquet('data/bronze/tiki/crawl_date=*/products.parquet')`), đã test chạy mượt và giữ đúng kiểu `DATE`.

---

## Quy ước nhanh về 2 luồng file Tiki
- `products.parquet`: GitHub Actions tự cào mỗi sáng (`--skip-reviews`).
- `reviews.parquet`: Cào bổ sung theo đợt trên máy; khi nối với sản phẩm ở tầng Silver/ML/RAG thì join theo `product_id` và khử trùng bằng `review_id` (không ép join `spid` hay `seller_id` vì `seller_id` trong review có thể là `NULL`).

---

## Sau khi chỉnh theo đặc tả v3 (06/12) — TV2 & TV3 đọc kỹ

Tao đã sửa xong GĐ1 trên nhánh PR #6 (`sua-lai-giai-doan-1-ung-voi-dac-ta-v3`) và migrate sẵn data `05–06/12` sang nhãn v3. Tụi mày bám đúng các chốt dưới đây để tránh lệch schema ở GĐ sau:

1. **5 nhãn ngành v3 & ID Tiki:** `wireless_earbuds` (`1811`), `power_bank` (`1821`), `wireless_mouse` (`1838`), `mechanical_keyboard` (`5267`), `mini_bluetooth_speaker` (`2324`). Data `05–06/12` đã migrate hết sang nhãn v3 nên `accepted_values` bên dbt chỉ cần liệt kê đúng 5 nhãn này (máy ai còn giữ file cũ mang `keyboard`/`bluetooth_speaker` thì `CASE`-map lại ở `stg_tiki_products.sql`).
2. **Tầng Bronze không lọc nhiễu, Silver tự lọc:** ID `5267` vẫn lẫn phím màng/giả cơ, ID `2324` vẫn lẫn soundbar/loa lớn. Soi file `2026-12-06` sau migrate có `72/400` dòng ngoài khung giá `200k–5M` (`48` dòng `< 200k`, `24` dòng `> 5M`), `7` dòng `mechanical_keyboard` chứa `"giả cơ"` trong tên, và `2` dòng `mini_bluetooth_speaker` chứa `"soundbar"` trong tên. Silver phải lọc theo tên sản phẩm và khung giá `200k–5M`.
3. **`is_official_store` thành nullable sau PR #6:** Khi Tiki không trả cờ rõ thì code mới ghi `NULL` thay vì đoán theo tên shop. Riêng data `05–06/12` cào bằng heuristic cũ nên có `0` dòng `NULL` (ngày `06/12` có `63` dòng `is_official_store = True` với `seller_id != 1` và tên shop chứa `"official"`) và dễ dính ca đoán lệch (vd: `NIKKO Official`, `seller_id = 60182`, `product_id = 275170776` đổi `False -> True`). ML phải impute hoặc tách 3 trạng thái (`True` / `False` / `Unknown`); KPI `tiki_official_price` cần tính tới `NULL` và sai số heuristic ở 2 ngày đầu.
4. **Chốt cho TV2 (`RetailProduct`):** `in_stock_status` dùng kiểu `bool` (`True`/`False`, khớp `StrictBool` trong `schemas.py`), `listed_price <= 0` đổi thành `None`, `category` dùng đúng 5 nhãn v3, `retail_source` là `cellphones` hoặc `fptshop`.
5. **Chốt cho TV3 (`fact_price_daily` & lấy file Parquet):** Khóa chính `fact_price_daily` là `(source, product_id, seller_id, crawl_date)`. File `.parquet` bị gitignore nên lấy `05–06/12` bằng cách giải nén `bronze_tiki_2026-12-05_06_v3.zip` thẳng vào thư mục gốc repo (ra đúng `data/bronze/tiki/crawl_date=*/products.parquet`); các ngày sau tải từ Actions bằng `gh run download <run_id> -n bronze-tiki-<run_id> -D data/bronze/tiki` (artifact giữ 45 ngày).
6. **Merge PR #6 trước 08:17 sáng 07/12:** Nhớ merge vào `main` trước giờ cron chạy để ngày mai tự xuất đúng 5 nhãn v3.

### Cào `reviews.parquet` an toàn (không đè `products.parquet` trong repo)

CLI `tiki_extractor` chưa có `--output-dir` và luôn ghi vào `./data/bronze/tiki`, nên chạy từ thư mục cha của repo (hoặc tự sửa `$repo`) khi repo local đang ở nhánh PR #6 / v3 để cào vào thư mục tạm rồi chỉ copy `reviews.parquet` sang repo:

```powershell
$repo = (Resolve-Path .\ecommerce-intel-platform).Path
$work = New-Item -ItemType Directory -Force .\tiki_crawl\_review_run
$date = [DateTimeOffset]::UtcNow.ToOffset([TimeSpan]::FromHours(7)).ToString('yyyy-MM-dd')
Push-Location $work.FullName
try {
    $env:PYTHONPATH = $repo
    & "$repo\.venv\Scripts\python.exe" -m src.ingestion.tiki_extractor --crawl-date $date
    if ($LASTEXITCODE -ne 0) { throw "Crawl failed (exit $LASTEXITCODE)" }
    $src = ".\data\bronze\tiki\crawl_date=$date\reviews.parquet"
    if (-not (Test-Path $src)) { throw "Missing $src" }
    $rows = & "$repo\.venv\Scripts\python.exe" -c "import sys, pyarrow.parquet as pq; print(pq.ParquetFile(sys.argv[1]).metadata.num_rows)" $src
    if ($LASTEXITCODE -ne 0 -or [int]$rows -le 0) { throw "Invalid reviews.parquet ($rows rows)" }
    $dstDir = "$repo\data\bronze\tiki\crawl_date=$date"
    New-Item -ItemType Directory -Force $dstDir | Out-Null
    Copy-Item $src "$dstDir\reviews.parquet" -Force
    Write-Host "Copied $rows reviews -> $dstDir\reviews.parquet"
} finally {
    Pop-Location
    Remove-Item Env:PYTHONPATH -ErrorAction SilentlyContinue
}
```

Lưu ý lúc cào review: không truyền `--skip-reviews` (bỏ `--crawl-date` thì mặc định lấy ngày hôm nay UTC+7); mỗi đợt chạy ~30–45 phút, tối đa 50 review/SP (3 trang), bỏ qua SP có `review_count = 0` và đã che PII (email/SĐT/CCCD). Gặp 403 liên tiếp tool sẽ dừng sớm (`exit 1`), chờ lát rồi chạy lại. File lưu tại `data/bronze/tiki/crawl_date=YYYY-MM-DD/reviews.parquet` (`products.parquet` trong `_review_run` để nguyên, không copy đè vào repo); tầng sau join theo `product_id` và khử trùng theo `review_id` (không join `spid`/`seller_id` vì `seller_id` có thể `NULL`).

---

## Kho dữ liệu dbt + DuckDB (Giai đoạn 1 — TV3)

### Yêu cầu đầu vào
- Đã có file Parquet tại `data/bronze/tiki/crawl_date=*/{products,reviews}.parquet` và `data/bronze/retail/crawl_date=*/retail_product*.parquet`.
- Đã có bảng ánh xạ `data/mapping/dim_product_mapping.csv`.
- Chi tiết toàn bộ schema, grain và kiểu dữ liệu xem tại [docs/data_contract.md](docs/data_contract.md).

### Chạy build & kiểm thử dbt
```powershell
cd src/dbt_project
..\..\.venv\Scripts\dbt.exe debug --profiles-dir .
..\..\.venv\Scripts\dbt.exe build --full-refresh --profiles-dir .
cd ../..
```

- Kho dữ liệu đầu ra lưu tại `data/warehouse/ecommerce.duckdb` gồm:
  - **Tầng Silver (`staging`):** `stg_tiki_products`, `stg_retail_products`, `stg_reviews`.
  - **Tầng Gold Core (`core`):** `dim_product_mapping`, `dim_canonical_product`, `dim_seller`, `fact_price_daily` (grain 4 cột), `fact_reviews`, `dim_price_history_scd2` (SCD Type 2 bằng SQL Window `LAG()`/`LEAD()`).
- Bộ kiểm thử tự động gồm **43 bài `dbt test`** (schema tests + 5 custom SQL tests trong `src/dbt_project/tests/`).
