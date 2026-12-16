# WS-10 | Batch đầu vào v1

Dùng Python 3.10 trở lên, không cần thư viện ngoài hoặc tài khoản AWS. Mở terminal tại thư mục chứa batches.py sau khi giải nén.

```powershell
python batches.py verify --root demo
```

Để tạo lại từ thư mục chứa 11 CSV gốc, mỗi tên đúng một file, chạy lệnh sau với thư mục đích chưa tồn tại. Không đặt demo trong thư mục nguồn.

```powershell
python batches.py build --source ./source_csv --root ./rebuild
python batches.py verify --root ./rebuild
```

Đây là bộ kiểm thử cố định cho CSV của đồ án. Build tự kiểm tra các tổng dự kiến. Nếu đổi dữ liệu nguồn cần điều chỉnh PLAN, dữ liệu giả lập và số đối soát trong mã. Giữ riêng demo và source_csv khi đưa mã lên GitHub vì dữ liệu chứa tên và thuộc tính cá nhân. Không đưa expected.json vào S3 Raw.

## Quy trình demo

| Thứ tự | Dữ liệu | Kết quả cần kiểm tra khi triển khai |
|---|---|---|
| B001 | 2019–2022 và sáu danh mục | Nạp lần đầu 176.124 dòng nguồn |
| B002 | 2023 | Thêm 41.773 dòng nguồn |
| B003 | 2024 | Thêm 42.248 dòng nguồn. Đối soát 64.741 dòng bán và 8.028.706,30 doanh thu quy ước |
| B004 | 01/01/2025, giả lập | ID 1 của customer đổi Silver thành Platinum, employee đổi schedule 21 thành 1, product đổi giá 19,44 thành 20,44. Mỗi ID thêm một phiên bản, đóng phiên bản cũ, không đổi doanh thu đã nạp |
| Replay B003 | Dùng lại cùng manifest | Bỏ qua ghi kho dù đã qua B004. Nếu cùng ID nhưng đổi hash thì từ chối |
| B005 | 02/01/2025, giả lập | Cách ly toàn batch. Không commit, không tăng sequence, không refresh BI |

B005 là tình huống kết thúc demo. Nếu muốn tiếp tục sau lỗi, thiết kế quy trình nộp bản sửa với ID mới và cùng số thứ tự chưa commit. Không ghi đè B005. Xem demo/expected.json để biết dòng lỗi và mã lỗi. Bản local kiểm tra fixture SCD, mô phỏng audit trong RAM và trả kết quả kỳ vọng. Chưa thực thi SQL SCD2 hoặc ghi S3.

## Quy ước S3 đề xuất

Các đường dẫn dưới đây tính từ gốc từng bucket riêng tư tương ứng. Trong bộ demo, thư mục raw đại diện cho bucket Raw.

```text
Raw         B001/customer.csv
Raw         B001/manifest.json
Validated   customer/batch_partition=B001/part-00000.parquet
Quarantine  B005/<run_id>/errors.json
Quarantine  B005/<run_id>/sales_detail/rejected.csv
```

Với DDL v1, batch_id phải có trong dữ liệu Parquet để COPY vào staging. Dùng batch_partition làm tên partition Glue để tránh trùng tên với cột trong file. Giữ cột theo thứ tự target trong contract rồi thêm batch_id cuối cùng.

## Quy tắc manifest và chất lượng

- Python CLI chỉ tải CSV qua presigned PUT. Lambda Ingestion tạo manifest sau khi xác minh các đối tượng đã tải. Manifest trong demo là mẫu đối chiếu. EventBridge chỉ nhận sự kiện tạo manifest.json. Khi replay dùng lại tham chiếu S3 cũ, không tạo lại file.
- contract.json định nghĩa bộ bảng bắt buộc theo profile, thứ tự header, cột đích, kiểu, khóa và các tham chiếu. Manifest v1 dùng các trường trong hàm metadata. effective_date và period_end bao gồm hai đầu. simulated chỉ đánh dấu dữ liệu bổ sung mô phỏng. source_rows không tính header.
- Mỗi phần tử files ghi key tương đối với bucket Raw, rows, bytes và SHA-256 trên byte CSV thực tế. Tên bảng sắp xếp tăng dần. Ghi manifest bằng hàm encoded để ổn định hash, UTF-8, LF cuối file. Tính hash của toàn bộ manifest bên ngoài file cho audit. Không đổi line ending sau khi sinh.
- Kiểm tra bộ file, header, kích thước, số dòng và hash trước DQ. CSV đầu ra dùng dấu phẩy, UTF-8, LF. Tất cả trường bắt buộc. Số nguyên dương 32 bit, giá dương tối đa hai chữ số thập phân, ngày ISO, giờ HH:mm, chuỗi tối đa 256 byte. Kiểm tra khóa duy nhất trong batch, ngày theo kỳ, giờ ra, khoảng sự kiện và mỗi cửa hàng một thời tiết mỗi ngày.
- Glue kiểm tra quan hệ có đủ hai đầu trong batch. Khi triển khai, Redshift phải tra khóa còn lại trong danh mục tích lũy và kiểm tra xung đột giữa các batch trước commit. Bản local dùng danh mục B001 để phát hiện cả lỗi product_id không tồn tại. Do đó 5 lỗi là tổng kiểm tra local, số lỗi tại riêng Glue có thể thấp hơn nếu dừng sớm.
- Từ chối toàn batch khi phát hiện lỗi. Ghi mã lỗi, tên bảng và số dòng vào báo cáo. Bảo toàn file gốc. Chỉ publish dữ liệu đạt DQ. Bản local so sánh với expected.json có sẵn, không xác thực chữ ký hay thay thế cơ chế bảo vệ đối tượng S3.
