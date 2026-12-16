# Workflow Standard dự kiến

Validate → Glue → kiểm tra sequence → Redshift Data API → xác minh commit → refresh SPICE → giải phóng lock.

Kiểm tra replay trước sequence. Chỉ tăng sequence khi commit. Khi trạng thái commit chưa rõ, đối chiếu câu lệnh và audit trước khi retry. Nếu refresh lỗi sau commit, chỉ retry BI. Mọi nhánh kết thúc phải xử lý lock theo chủ sở hữu.
