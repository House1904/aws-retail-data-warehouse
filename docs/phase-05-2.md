# WS · Phase 05.2 – Kiểm thử trạng thái batch

Phạm vi gồm bộ quy tắc và kiểm thử tích hợp DynamoDB. Không triển khai lại Dispatcher ở bước này. Giữ Schedule DISABLED và Lambda PAUSED. Sự kiện B001 vẫn chịu giới hạn lưu 7 ngày của SQS.

## Chạy trong CloudShell của AdminUser tại Singapore

Xác nhận đúng tài khoản trước khi chạy. Có thể dùng role được cấp GetItem, PutItem và DeleteItem cho các khóa PROBE#STATE#* của ws-retail-control. Script cần boto3 và không cần CSV.

```bash
cd ~/aws-retail-data-warehouse
git pull --ff-only
aws sts get-caller-identity --query Arn --output text
aws scheduler get-schedule --region ap-southeast-1 --name ws-retail-dispatcher --query State
python3 -m unittest discover -s tests -v
```

Khi lịch tắt và đủ 24 test đạt, chạy riêng lệnh sau.

```bash
python3 tests/probe_state.py
```

Mỗi lượt thử dùng một item riêng có khóa PROBE#STATE# kèm UUID. Script xóa có điều kiện đúng item thử và đọc lại nhất quán trước khi in STATE_PROBE_OK. Nếu phiên bị ngắt, kiểm tra đúng khóa in ở đầu log. Không xóa LOCK#PIPELINE hoặc dữ liệu khác.

## Quy tắc

- Kiểm tra hash theo dữ liệu tham chiếu và lịch sử trước khi xét thứ tự. Hash khác trả CONFLICT. Batch đã commit trả REPLAY. Batch đang xử lý trả BUSY.
- Batch kế tiếp mới có thể chuyển sang IN_PROGRESS. Nếu đến sớm trả WAIT. Khi hai lượt nhận đồng thời, chỉ lượt ghi đúng revision thắng.
- Chỉ chủ sở hữu được kết thúc batch. FAILED cần REVIEW, QUARANTINED giữ nguyên mốc commit. B005 do script chủ động mô phỏng, chưa chạy Glue.
- Mô hình gộp mốc commit và lịch sử trong một item giới hạn cho 5 batch demo, thay đổi bằng ghi có điều kiện. Với lịch sử dài cần tách item theo batch và cập nhật mốc cùng giao dịch.
- Khi tích hợp, chỉ ghi COMMITTED sau khi đối chiếu audit Redshift. Dispatcher cần xử lý WAIT, replay, trạng thái chưa rõ và giải phóng khóa trước khi bật lịch. Bản thử không đọc hàng đợi, xác minh file S3 hay nạp kho dữ liệu.
