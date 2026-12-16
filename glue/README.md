# Glue ETL dự kiến

Đọc đúng danh sách file trong manifest. Dùng producer/contract.json để xác định kiểu, thứ tự cột và khóa. Kiểm tra quan hệ trong batch. Lỗi thì ghi báo cáo và cách ly batch. Khi đạt, ghi Parquet theo bảng và batch_partition, thêm batch_id cuối mỗi dòng. Bàn giao danh sách file đầu ra của đúng lần chạy cho Redshift.
