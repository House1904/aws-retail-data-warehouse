# WS 06.5 — Kiểm thử 10 dimension trước giao dịch nạp kho

B001 đã qua đối soát staging. Theo Mapping.md, thay đổi dw và audit.batch_commit phải cùng giao dịch. Phase này kiểm thử SQL trên bảng tạm. Bước nạp chính thức sẽ ghép SQL dimension với SQL fact và kiểm soát batch trong Phase 06.6. Không bật Scheduler hoặc chạy lại COPY.

## Kiểm tra

Từ gốc repository, dùng python trên Windows hoặc python3 trên CloudShell.

- `python redshift/dimensions.py preview` tạo kế hoạch 33 câu lệnh tại máy. Không gọi AWS.
- Tùy chọn khi có DuckDB và data/demo, chạy `python tests/probe_dimensions_local.py`. Dùng CSV local, thay cú pháp IDENTITY, DISTSTYLE và hàm ngày giờ để kiểm tra B001–B004, chạy lại batch và mô phỏng SCD1. Không gửi B004 lên AWS.
- Trên CloudShell AdminUser Singapore, kiểm tra danh tính rồi chạy `python3 redshift/dimensions.py probe`. Lệnh có phí compute. Script kiểm tra hạn mức, dùng Redshift Data API trong một batch, đọc stg và dùng 10 bảng tạm cùng một bảng kiểm tra. Không ghi dw, stg, audit, S3 hay SQS. Nếu lỗi, giữ Statement ID và thông báo lỗi con.
- Kết quả DIMENSION_PROBE_OK xác nhận số dòng và số khóa phân biệt của từng bảng tạm với B001. Không xác nhận mọi thuộc tính, không ghi nhận B001 đã commit. Sau khi session kết thúc, không thể xem các bảng tạm trong Query Editor khác.

## Quy tắc

Lịch 2019–2025, tuần ISO, tháng và ngày tiếng Anh, month_year dạng YYYY-MM, quý dạng Q1–Q4. Khung giờ Morning 05–11h, Afternoon 12–16h, Evening 17–20h, Night còn lại. Có 240 phút cao điểm mỗi ngày. Weather chỉ thêm giá trị mới. Store, schedule, payment_method, event cập nhật tại chỗ. Customer, employee, product giữ phiên bản lịch sử theo khoảng ngày bao gồm đầu và loại cuối. Nhân viên lưu khóa thay thế của lịch và cửa hàng. B004 ngày 2025-01-01 đổi customer_membership, schedule_key và price.

Hàm dimensions dùng cho dữ liệu demo đã kiểm tra khóa ở staging, cần chạy theo thứ tự, trong giao dịch có bảng tạm ws_dim_guard (ok INTEGER NOT NULL). Caller phải kiểm tra batch, khóa nguồn, thứ tự, đối soát và ghi audit khi nạp chính thức. B005 không được đưa vào hàm. CLI không có chế độ apply.
