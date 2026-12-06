# E-Commerce Intel Platform

Repo đồ án theo dõi giá & đánh giá phụ kiện công nghệ (Tiki + CellphoneS / FPT Shop).

---

## Note sau 2 ngày đầu cào Tiki (05/12 & 06/12) — Ae nhớ đọc để né bẫy ở GĐ sau

Sau 2 ngày chạy cào Tiki (`400` sản phẩm/ngày, chia đều `80` SP × `5` ngành), dữ liệu `products.parquet` khớp sạch schema không lỗi và đã bắt đầu thấy biến động thật (`20` SP đổi giá sau 24h). Tuy nhiên lúc soi kỹ data gốc thì lòi ra **4 điểm hơi dị** dễ làm gãy code ở tầng dbt, BI và ML, tao note lại đây để tụi mày làm GĐ sau chú ý né:

### 1. `spid` có thể đổi qua đêm → làm `quantity_sold` tụt âm hoặc nhảy vọt ảo
- **Tao thấy gì:** Giữa ngày 05/12 và 06/12 có **9/400 sản phẩm** vẫn giữ nguyên `product_id` nhưng đổi `spid` (do Tiki đổi sang biến thể mặc định khác của shop). Đi kèm với nó là `quantity_sold` nhảy theo biến thể mới: có con tụt ngược từ `14 -> 12` (`-2`), `65 -> 60` (`-5`), hoặc nhảy một phát `778 -> 2,890` (`+2,112`) chỉ sau 1 đêm. Ngoài ra có 1 shop đổi `is_official_store` từ `False -> True` dù `seller_id` vẫn y nguyên.
- **Ae chú ý:**
  - **TV3 làm dbt (`fact_price_daily`):** đừng lấy `spid` làm khóa chính, cứ giữ đúng bộ 4 cột `(source, product_id, seller_id, crawl_date)` như đặc tả.
  - **TV2 làm ML / tính lượt bán theo ngày (`delta_sold = hôm nay - hôm qua`):** phải check thêm điều kiện **`spid` không đổi** và **chặn âm (`>= 0`)**, đừng trừ thẳng tay kẻo ra số bán âm hoặc spike ảo.

### 2. Hàng chưa có đánh giá đang mang `rating_average = 0.0` (chứ không phải `NULL`)
- **Tao thấy gì:** Có tới **173/400 sản phẩm (`43.25%`)** có `review_count = 0`, và cột `rating_average` của tụi nó đang ghi là `0.0`.
- **Ae chú ý:** Trong SQL/Pandas, hàm `AVG()` bỏ qua `NULL` chứ **không bỏ qua `0.0`**. Nếu để nguyên mà tính trung bình sao theo ngành hay theo shop là điểm bị kéo tụt xuống đáy ngay. Lúc viết `stg_tiki_products.sql` nhớ ép lại:
  ```sql
  CASE WHEN review_count = 0 THEN NULL ELSE rating_average END AS rating_average
  ```

### 3. `quantity_sold` khuyết ~24% (`NULL`) & `discount_rate = 0` chiếm ~76%
- **Tao thấy gì:** `97/400` sản phẩm không hiện lượt bán (`NULL` — hàng mới/bán ít nên Tiki ẩn), và `306/400` sản phẩm đang bán nguyên giá (`discount_rate = 0`).
- **Ae chú ý:** Đây là trạng thái bình thường của data chứ không phải lỗi cào, **tuyệt đối đừng drop dòng**. Tới GĐ3 chạy `KMeans` hay `IsolationForest` thì nhớ xử lý `NULL` ở `quantity_sold` trước (tạo cột cờ hoặc impute hợp lý), và đừng dùng Z-score thường trên `discount_rate` vì phân phối lệch hết về `0` (cứ dùng Robust Z-Score / Isolation Forest như kế hoạch).

### 4. Đọc file `crawl_date=YYYY-MM-DD/*.parquet` bằng Python dễ văng lỗi kiểu
- **Tao thấy gì:** Thư mục chứa file đặt tên là `crawl_date=2026-12-05/`, trùng tên với cột `crawl_date` (kiểu `date32`) nằm bên trong file. Nếu chạy `pd.read_parquet(".../crawl_date=2026-12-05/products.parquet")` hay `pq.read_table(...)` trực tiếp thì PyArrow tự suy luận partition thành string rồi đụng với `date32` trong file và văng `ArrowTypeError`.
- **Ae chú ý:**
  - Cần đọc lẻ 1 file bằng Python: dùng `pq.ParquetFile(path).read().to_pandas()`.
  - Cần đọc gộp nhiều ngày cho dbt / BI / ML: dùng **DuckDB** (`read_parquet('data/bronze/tiki/crawl_date=*/products.parquet')`), đã test chạy mượt và giữ đúng kiểu `DATE`.

---

## Quy ước nhanh về 2 luồng file Tiki
- `products.parquet`: GitHub Actions tự cào mỗi sáng (`--skip-reviews`).
- `reviews.parquet`: Cào bổ sung theo đợt trên máy; khi nối với sản phẩm ở tầng Silver/ML/RAG thì join theo `product_id` và khử trùng bằng `review_id` (không ép join `spid` hay `seller_id` vì `seller_id` trong review có thể là `NULL`).
