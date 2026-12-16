# Phase 06.7 — Đồng bộ B001 từ Redshift

Chạy ở thư mục gốc trên CloudShell, tài khoản workshop tại Singapore. Giữ Scheduler DISABLED, Dispatcher PAUSED và tạm dừng mọi tác vụ ghi khác trong lúc đối soát.

1. `python3 -m redshift.reconcile_b001 preview` đọc cấu hình, khóa, ledger, audit và các chỉ tiêu kho. Truy vấn Redshift có thể tiêu tốn compute.
2. Sau khi thấy RECONCILE_PREVIEW_OK và đúng kế hoạch, `python3 -m redshift.reconcile_b001 apply` kiểm tra lại rồi tạo STATE#PIPELINE nếu chưa tồn tại. Giao dịch DynamoDB yêu cầu đồng thời không có LOCK#PIPELINE và chưa có ledger. Nếu gặp xung đột, kiểm tra lại bằng preview, không xóa khóa hoặc ghi đè.
3. `python3 -m redshift.reconcile_b001 verify` chỉ đọc. Kỳ vọng B001 REPLAY, B002 READY và RECONCILE_B001_OK.

Chỉ dùng khi kho mới commit riêng B001. Ledger dùng một lần ghi nên rev bắt đầu từ 1. Không có giao dịch phân tán giữa Redshift và DynamoDB. Lệnh không nhận hoặc xóa message SQS. READY chỉ mô tả thứ tự batch. Dispatcher hiện tại chưa đọc ledger, cần tích hợp kiểm tra replay trước khi bật lịch.
