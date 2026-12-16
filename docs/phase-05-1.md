# WS · 05.1 – Kiểm tra Dispatcher và khóa DynamoDB

Mục tiêu là chạy thử khóa trên AWS mà vẫn giữ sự kiện B001 trong SQS. Theo V3, Scheduler gọi Dispatcher mỗi phút khi được bật. Dispatcher phải giữ được khóa trước khi đọc tối đa một message. Giai đoạn này tắt lịch, khóa chế độ PAUSED và chỉ cho phép Lambda thao tác với khóa PROBE#LOCK và ghi log. Không cần thay đổi stack Storage, Ingestion hoặc Events.

## Xem trước bằng AdminUser trong CloudShell Singapore

Sau khi đẩy patch lên main, đối chiếu commit và chạy lại 19 test.

```bash
export AWS_REGION=ap-southeast-1
aws sts get-caller-identity --query Arn --output text
cd ~/aws-retail-data-warehouse
git pull --ff-only
git log -1 --oneline
python3 -m unittest discover -s tests -v
aws cloudformation validate-template --template-body file://infrastructure/dispatcher.json
```

Hai role không đặt tên cố định, dùng CAPABILITY_IAM. Dừng nếu test hoặc validate lỗi.

```bash
export STACK=ws-retail-dispatcher
export CS=ws-dispatcher-initial
aws cloudformation create-change-set --stack-name "$STACK" --change-set-name "$CS" \
  --change-set-type CREATE --capabilities CAPABILITY_IAM \
  --template-body file://infrastructure/dispatcher.json &&
aws cloudformation wait change-set-create-complete --stack-name "$STACK" --change-set-name "$CS" &&
aws cloudformation describe-change-set --stack-name "$STACK" --change-set-name "$CS" \
  --query 'Changes[].ResourceChange.[Action,LogicalResourceId,ResourceType]' --output table
```

Dự kiến 6 Add gồm Control, Logs, DispatcherRole, Dispatcher, ScheduleRole và Schedule. Nếu khác, xem chi tiết trước khi tiếp tục.

## Triển khai và kiểm tra

```bash
aws cloudformation execute-change-set --stack-name "$STACK" --change-set-name "$CS" &&
aws cloudformation wait stack-create-complete --stack-name "$STACK" &&
aws cloudformation describe-stacks --stack-name "$STACK" --query 'Stacks[0].StackStatus'
aws scheduler get-schedule --name ws-retail-dispatcher --query State
```

Kỳ vọng CREATE_COMPLETE và DISABLED. Chạy thử trong cùng phiên.

```bash
for action in tick probe; do
  aws lambda invoke --function-name ws-retail-dispatcher \
    --cli-binary-format raw-in-base64-out --payload "$(printf '{"action":"%s"}' "$action")" \
    "/tmp/ws-$action.json" && cat "/tmp/ws-$action.json"
  echo
done
aws dynamodb get-item --table-name ws-retail-control --consistent-read \
  --key '{"pk":{"S":"PROBE#LOCK"}}' --query 'Item.pk.S' --output json
url=$(aws sqs get-queue-url --queue-name ws-retail-manifests --query QueueUrl --output text) &&
aws sqs get-queue-attributes --queue-url "$url" --attribute-names ApproximateNumberOfMessages ApproximateNumberOfMessagesNotVisible
```

Kỳ vọng tick trả PAUSED, probe trả PROBE_OK, khóa thử đã xóa (null), SQS vẫn có một message sẵn sàng và không có message đang xử lý nếu không có tác nhân khác. Kiểm tra nội dung phản hồi Lambda kể cả khi HTTP 200. Nếu có FunctionError, xem CloudWatch Logs của /aws/lambda/ws-retail-dispatcher. PROBE_BUSY có thể xuất hiện khi hai lượt thử trùng nhau. Chờ hơn 120 giây nếu lượt thử cũ bị ngắt rồi thử lại.

## Điều kiện trước khi bật xử lý thật

- Không tự bật lịch. Chỉ cập nhật bằng CloudFormation sau khi có workflow Standard và cơ chế đối chiếu execution. Phiên bản này không cấp quyền truy cập SQS, StartExecution hay khóa thật. Message chính chỉ lưu 7 ngày kể từ lúc vào queue.
- Nhánh dispatch đang được kiểm thử bằng mock. Khóa LOCK#PIPELINE ở RESERVED có thể thu hồi sau 120 giây, dài hơn timeout Lambda 30 giây. STARTING giữ owner, execution_name và payload_json. Nếu StartExecution timeout hoặc tên đã tồn tại, không xóa message hoặc giải phóng khóa mù quáng. Cần đối chiếu execution và lịch sử batch trước khi chạy lại.
- Bước kế tiếp cần thêm sổ trạng thái từng batch, đối chiếu replay và xung đột, kiểm tra sequence khi commit và giải phóng khóa đúng owner ở mọi nhánh kết thúc. Validator phải đọc đúng version_id và xác minh expected_sha256. Tên execution xác định theo batch và hash chưa đủ để chống xử lý trùng.
- Khi sửa Lambda, chạy python3 infrastructure/build_dispatcher.py rồi chạy lại test và commit cả template.
- Dọn lab sau khi hoàn tất bằng cách xóa riêng stack ws-retail-dispatcher nếu không cần giữ bảng và log. Stack này không quản lý queue.
