# WS-10 | Ánh xạ nguồn và thiết kế Redshift v1

Phạm vi gồm 11 CSV, 10 dimension, 4 fact và nhật ký commit. Áp dụng cho V3 Minimal tại Singapore. DDL tạo cấu trúc trống. Chạy 01_schema.sql trong database dành cho workshop. IF NOT EXISTS không sửa bảng đã tồn tại. Sau khi có ETL, chạy 02_checks.sql để đối soát. Không có thao tác xóa database.

## CSV → Glue → stg

Đọc CSV UTF-8 có tiêu đề. Mỗi dòng dưới đây liệt kê cột theo thứ tự đưa vào Parquet, sau đó thêm batch_id VARCHAR(64) từ manifest ở cuối mỗi bảng. Tên trước dấu → là cột CSV. Tên giữ nguyên nếu không có dấu →. ID và quantity là số nguyên 32 bit, ngày theo YYYY-MM-DD. Giờ dùng chuỗi HH:mm để đưa qua Parquet, chuyển sang TIME khi nạp dimension. Kiểm tra giá trị trước khi ép kiểu, không tự cắt chuỗi. Các trường nguồn đều bắt buộc trong v1.

- **customer.csv → stg.customer**  `customer_id INTEGER`, `full_name VARCHAR(256)`, `age INTEGER`, `gender VARCHAR(256)`, `location VARCHAR(256)`, `customer_membership VARCHAR(256)`
- **customer_visit.csv → stg.customer_visit**  `visit_id INTEGER`, `customer_id INTEGER`, `store_id INTEGER`, `date → visit_date DATE`, `entry_timestamp → entry_time VARCHAR(5)`, `exit_timestamp → exit_time VARCHAR(5)`
- **employee.csv → stg.employee**  `employee_id INTEGER`, `name → employee_name VARCHAR(256)`, `age INTEGER`, `gender VARCHAR(256)`, `schedule_id INTEGER`, `store_id INTEGER`
- **event.csv → stg.event**  `event_id INTEGER`, `store_id INTEGER`, `event_name VARCHAR(256)`, `start_date DATE`, `finish_date DATE`
- **payment_method.csv → stg.payment_method**  `payment_method_id INTEGER`, `name → method_name VARCHAR(256)`
- **product.csv → stg.product**  `product_id INTEGER`, `name → product_name VARCHAR(256)`, `price DECIMAL(12,2)`, `main_ingredient VARCHAR(256)`
- **sales.csv → stg.sales**  `sales_id INTEGER`, `visit_id INTEGER`, `employee_id INTEGER`, `payment_method_id INTEGER`
- **sales_detail.csv → stg.sales_detail**  `sales_id INTEGER`, `product_id INTEGER`, `quantity INTEGER`
- **schedule.csv → stg.schedule**  `schedule_id INTEGER`, `day_1 → work_day_1 VARCHAR(256)`, `day_2 → work_day_2 VARCHAR(256)`, `day_3 → work_day_3 VARCHAR(256)`, `day_4 → work_day_4 VARCHAR(256)`, `day_5 → work_day_5 VARCHAR(256)`, `entry_hour VARCHAR(5)`, `exit_hour VARCHAR(5)`
- **store.csv → stg.store**  `store_id INTEGER`, `location VARCHAR(256)`
- **weather_store.csv → stg.weather_store**  `weather_id INTEGER`, `store_id INTEGER`, `weather_condition VARCHAR(256)`, `date → weather_date DATE`

## Mốc đối soát từ CSV gốc

| Batch | Dòng nguồn | Lượt ghé | Hóa đơn | Dòng bán | Sự kiện | Cửa hàng-ngày | Số lượng bán | Doanh thu quy ước |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| B001 | 176124 | 20650 | 14512 | 43393 | 2880 | 87660 | 86786 | 5375027.24 |
| B002 | 41773 | 5063 | 3541 | 10549 | 720 | 21900 | 20972 | 1311851.56 |
| B003 | 42248 | 5176 | 3593 | 10799 | 720 | 21960 | 21512 | 1341827.50 |

B001 gồm 6 danh mục và dữ liệu 2019–2022. B002 là 2023, B003 là 2024. Hai batch sau chỉ có customer_visit, sales, sales_detail, event và weather_store. Chia lượt ghé và thời tiết theo ngày, sự kiện theo start_date. Hóa đơn đi theo visit_id và chi tiết theo sales_id. Mỗi batch có đủ chuỗi visit → sales → detail cho các giao dịch mới. Glue kiểm tra quan hệ trong batch. Redshift kiểm tra khóa tham chiếu với danh mục tích lũy trước khi commit.

## Thứ tự và quy tắc nạp dw

Tên cột trùng staging được giữ nguyên. Mỗi khóa *_key của dimension nghiệp vụ do IDENTITY sinh một lần cho từng bản ghi hoặc phiên bản. Mỗi fact dùng khóa nghiệp vụ ghi dưới đây để kiểm tra trùng. last_batch_id và updated_at ghi lần thay đổi gần nhất theo UTC. Không đổi metadata khi dữ liệu giữ nguyên.

1. **dim_date, dim_time**. Sinh lịch 2019–2025 như SSIS, mở rộng khi cần. date_key = YYYYMMDD. Dùng tuần và năm ISO, thứ Hai là 1, cuối tuần là 6–7. Tên ngày và tháng tiếng Anh, quý Q1–Q4, month_year dạng YYYY-MM. Sinh 1.440 phút với time_key = giờ × 100 + phút. Morning 05–11h, Afternoon 12–16h, Evening 17–20h, còn lại Night. Giờ cao điểm 11, 12, 17, 18.
2. **dim_store, dim_schedule, dim_payment_method, dim_event**. Nạp từ bảng stg cùng tên sau khi bỏ dim_. SCD1 theo ID nguồn, cập nhật tại chỗ khi thuộc tính thay đổi. Lưu store_id trong dim_event để tính lại sự kiện sau khi staging hết hạn. event_duration_days = số ngày chênh lệch + 1. Từ chối ngày kết thúc trước ngày bắt đầu. **dim_weather** lấy DISTINCT TRIM(weather_condition) từ weather_store, chỉ thêm điều kiện mới.
3. **dim_customer, dim_employee, dim_product**. SCD2 theo customer_id, employee_id, product_id. So sánh toàn bộ thuộc tính nghiệp vụ. Nhân viên tra schedule_key và store_key từ ID nguồn. Giả định snapshot ban đầu có hiệu lực từ 2019-01-01. Với thay đổi mô phỏng dùng effective_date của batch, đóng bản cũ tại ngày đó và mở bản mới đến 9999-12-31. Lưu version_batch_id của bản mới, change_reason ghi Initial hoặc tên cột đổi. Mỗi ID có đúng một bản hiện hành. Khoảng hiệu lực gồm ngày đầu, loại ngày cuối. V1 từ chối thay đổi lùi ngày hoặc nhiều thay đổi cùng ID trong ngày.
4. **fact_customer_visit**. Một dòng mỗi visit_id. Tra date_key theo visit_date, store_key theo store_id và hai time_key theo giờ vào, ra. Chọn đúng một phiên bản customer theo ngày ghé. Tính phút ra trừ phút vào trong ngày, từ chối giá trị âm.
5. **fact_sales**. Một dòng mỗi (sales_id, product_id) theo bộ CSV này. Nối sales_detail với sales theo sales_id và với customer_visit theo visit_id. Giữ visit_id. Lấy cửa hàng, ngày và khách từ lượt ghé. Tra phương thức thanh toán theo ID. Tra phiên bản sản phẩm và nhân viên tại ngày ghé với valid_from <= ngày ghé < valid_to. Lưu unit_price từ dim_product.price tại phiên bản đó, revenue = quantity × unit_price. Giá lịch sử là giả định vì CSV thiếu giá lúc bán. Đếm hóa đơn bằng COUNT(DISTINCT sales_id). Với cả hai fact chi tiết, bỏ qua bản giống hệt và chặn khóa trùng có nội dung khác để điều tra.
6. **fact_event_performance**. Một dòng mỗi (event_key, store_key). Lấy ngày bắt đầu, kết thúc và cửa hàng từ dim_event. Tổng hợp độc lập lượt ghé và doanh số theo cửa hàng trong khoảng ngày bao gồm hai đầu. Đếm khách mua lần đầu tại cửa hàng theo MIN(full_date) trên toàn bộ lịch sử bán, nhóm theo customer_id ổn định và store_key. Đếm mỗi khách một lần trong sự kiện. Nếu sự kiện chồng lấn, tránh cộng doanh thu sự kiện thành tổng doanh thu chuỗi.
7. **fact_weather_impact**. Một dòng mỗi (store_key, date_key) từ weather_store, giữ weather_id để truy vết, tra weather_key theo chuỗi đã trim. Tổng hợp lượt ghé, AVG thời lượng dạng decimal theo cửa hàng và ngày trước khi ghép tổng bán. Cả hai fact tổng hợp đều dùng LEFT JOIN từ tập khóa gốc, đếm visit_id, hóa đơn phân biệt, cộng quantity và revenue đã lưu. Khi thiếu giao dịch, điền 0 cho các tổng. Không có lượt ghé thì thời lượng trung bình là NULL. Tính lại các nhóm bị ảnh hưởng từ lịch sử đã nạp, kể cả sự kiện kéo dài qua nhiều batch.

## Kiểm soát commit

Chỉ một workflow ghi kho tại một thời điểm. Kiểm tra audit.batch_commit trước khi nạp. Cùng batch_id và cùng SHA-256 manifest đã commit thì bỏ qua ghi kho, chỉ thử lại BI nếu cần. Cùng ID khác hash thì từ chối. Batch mới phải đúng sequence_no tiếp theo. Tách staging theo batch_id, tránh COPY chồng dữ liệu khi retry. Ghi thay đổi dw và một dòng audit trong cùng giao dịch. Nếu mất phản hồi, xác minh trạng thái câu lệnh và audit trước khi chạy lại. Batch lỗi không tăng thứ tự đã commit.

Redshift không cưỡng chế tính duy nhất của PK, FK hay UNIQUE. DDL v1 dùng NOT NULL cho trường bắt buộc, giao ETL kiểm tra tính duy nhất, khóa ngoại và số phiên bản khớp. Truy vấn đối soát đi kèm là các phép kiểm tra sau nạp, chưa tự động rollback.
https://docs.aws.amazon.com/redshift/latest/dg/t_Defining_constraints.html
