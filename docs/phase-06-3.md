# WS 06.3 — Khởi tạo schema Redshift

Từ gốc repo, chạy python redshift/setup_schema.py preview để đọc 01_schema.sql tại máy. Lệnh này kiểm tra cấu trúc file theo định dạng của dự án, chưa kiểm tra cú pháp trên Redshift.

Trong CloudShell Singapore, xác nhận tài khoản bằng aws sts get-caller-identity. Dùng AdminUser của lab. Chạy python3 redshift/setup_schema.py apply một lần. Script kiểm tra cấu hình và hạn mức compute trước khi gửi SQL. Data API dùng ARN của secret do Redshift quản lý cho wsadmin. Không dán mật khẩu vào CloudShell.

29 câu CREATE IF NOT EXISTS chạy trong một giao dịch. Sau DDL_FINISHED, truy vấn danh mục kiểm tra tên và thứ tự 210 cột thuộc 26 bảng. Không kiểm tra kiểu, ràng buộc, identity hoặc dữ liệu hiện có. Script không sửa bảng đã có, không COPY, không chạy Glue.

Nếu mất kết nối, kiểm tra trạng thái với aws redshift-data describe-statement --id ID --region ap-southeast-1 --query '[Status,Error]' (thay ID bằng Statement ID đã in). Khi DDL đã FINISHED, chạy python3 redshift/setup_schema.py verify để kiểm tra lại. Nếu bảng sai cấu trúc, xem lại trước khi tiếp tục. Không xóa bảng tự động. Cả apply và verify đều có thể phát sinh phí compute.
