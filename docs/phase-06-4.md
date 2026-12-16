# WS 06.4 — Nạp snapshot B001 vào staging

Chỉ dùng cho B001 ban đầu, trước khi ghi audit.batch_commit. Giữ Scheduler tắt, không chạy song song với các tác vụ ghi kho. Dùng CloudShell Singapore của AdminUser trong thư mục gốc repo. RUN là quality.run của workflow thành công, không phải JobRunId hay execution ID.

1. Đặt biến RUN bằng UUID trong quality.run. Chạy `python3 redshift/stage_b001.py preview --run "$RUN"`. Chỉ đọc S3 và nhận dạng tài khoản. Đối chiếu report với manifest đúng phiên bản, số dòng theo bảng và SHA-256 từng Parquet. Không ghi S3 hay chạy SQL.
2. Khi STAGING_PLAN_OK xác nhận 11 file và 176124 dòng, chạy một lần `python3 redshift/stage_b001.py apply --run "$RUN"`. Có phí compute. Script dùng role mặc định của namespace cho COPY, Data API dùng secret quản trị của lab. Bước này ghi 11 JSON manifest dưới tables/_copy/B001/<run>/ trong Validated, mỗi file trỏ đúng một Parquet. Không quét prefix tables/ khi truy vấn hoặc nạp. Không sửa Parquet trong khi COPY. S3 không thuộc giao dịch Redshift, nên manifest vẫn có thể tồn tại sau lỗi. Lần thử sau chỉ sử dụng lại file có nội dung khớp.
3. Kiểm tra COPY_FINISHED và STAGING_B001_OK. Đối chiếu số dòng từng bảng, tổng số lượng bán 86786, doanh thu quy ước 5375027.24 và audit còn trống. Không ghi dw hoặc audit. Số dòng và tổng số không chứng minh mọi giá trị trong kho đều giống file nguồn.
4. Khi mất kết nối, xem trạng thái theo ID đã in bằng `aws redshift-data describe-statement --id ID --region ap-southeast-1 --query '[Status,Error]'`. Không chạy lại khi batch còn hoạt động. Nếu đã FINISHED, chạy `python3 redshift/stage_b001.py verify --run "$RUN"` để đọc S3 và đối chiếu SQL. Không chạy lại apply để xác minh.

Trong một giao dịch, script khóa audit và 11 bảng staging, kiểm tra chưa có B001 và audit trống, COPY rồi đối chiếu lại. Nếu số liệu sai, ràng buộc NOT NULL của bảng tạm ws_b001_guard chặn giao dịch. Nếu gặp lỗi, xem Statement ID và lỗi câu lệnh con trước khi xử lý. Không xóa dữ liệu tự động.
