# Lambda dự kiến

- Ingestion cấp URL PUT và xác minh bộ file khi complete. Tạo manifest từ phiên bản đối tượng đã kiểm tra. Ràng buộc checksum khi đọc lại để tránh ghi đè sau xác minh.
- Dispatcher được Scheduler gọi mỗi phút. Giữ chỗ trước khi nhận SQS, kiểm tra batch và chỉ xóa message khi đã xác nhận bàn giao cho Step Functions. Đối chiếu execution trước khi thu hồi lock.
- Validator kiểm tra manifest, profile, key, hash, số file và phiên bản contract. Chỉ nhận bucket do hệ thống cấu hình.
