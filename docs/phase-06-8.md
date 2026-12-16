# Phase 06.8 — Đối chiếu sự kiện B001

Dùng một lần khi mới commit B001. Giữ Scheduler DISABLED, Dispatcher PAUSED, không chạy tác vụ ghi song song. Không chạy Glue hoặc COPY lại. Công cụ này không thay đổi Lambda.

Trong CloudShell tại thư mục gốc, chạy một lần `python3 -m redshift.replay_b001 preview`. Lệnh đọc audit Redshift (có sử dụng compute), DynamoDB và tối đa một message. ReceiveMessage tăng số lần nhận và tạm ẩn message trong 60 giây. Cấu hình dự án đặt maxReceiveCount bằng 5. Tránh polling qua Console hoặc chạy lặp. Nếu NO_MESSAGE_RECEIVED, lỗi, hoặc ReceiveCount gần ngưỡng, dừng lại kiểm tra hàng đợi và DLQ.

Chỉ khi đã kiểm tra B001_MANIFEST_OK, PREVIEW_TOKEN và REPLAY_B001_PREVIEW_OK, chờ ít nhất 60 giây sau preview. Nếu quyết định xóa thông báo đã xử lý, chạy riêng `python3 -m redshift.replay_b001 ack --token TOKEN`, thay TOKEN bằng 64 ký tự từ preview. Mã đối chiếu ràng buộc ARN hàng đợi, MessageId và nội dung. Lệnh nhận lại tối đa một message, kiểm tra lại và chỉ yêu cầu xóa đúng thông báo khớp bằng receipt handle mới. Không dùng purge. Nếu có lỗi mạng, kiểm tra trạng thái trước khi thử lại.

Sau B001_DELETE_REQUEST_OK, kiểm tra số lượng message chờ, đang xử lý và trì hoãn trên cả hai hàng đợi. Đây là số gần đúng. SQS có thể phát lại sự kiện. Vẫn cần tích hợp kiểm tra ledger trong Dispatcher trước khi bật Scheduler.
