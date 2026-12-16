# WS · Phase 04 – Sự kiện hoàn tất batch

Dùng phiên triển khai có quyền CloudFormation, S3, EventBridge và SQS (ví dụ AdminUser với MFA). WS-Developer vẫn dùng để gọi API. Không thêm quyền quản trị vào nhóm. Các lệnh dưới đây dùng Bash trong CloudShell Singapore.

## 1. Kiểm tra cấu hình hiện tại

```bash
export AWS_REGION=ap-southeast-1
cd ~/aws-retail-data-warehouse
git pull --ff-only
python3 -m unittest discover -s tests -v
RAW_BUCKET="ws-retail-raw-$(aws sts get-caller-identity --query Account --output text)"
aws s3api get-bucket-notification-configuration --bucket "$RAW_BUCKET" \
  --query '[EventBridgeConfiguration,QueueConfigurations,TopicConfigurations,LambdaFunctionConfigurations]' --output json
aws cloudformation validate-template --template-body file://infrastructure/events.json
aws cloudformation validate-template --template-body file://infrastructure/storage.json
```

Chỉ tiếp tục nếu test và validate thành công. Bốn null nghĩa là chưa có thông báo. Nếu có cấu hình khác, dừng để đưa cấu hình cần giữ vào template trước khi cập nhật. Nếu phần tử đầu là {} thì EventBridge đã bật, cần đối chiếu stack và cấu hình thực tế. Không gọi put-bucket-notification-configuration thủ công.

## 2. Xem trước và triển khai hàng đợi trước

```bash
preview_ws_change() {
  aws cloudformation create-change-set --stack-name "$1" --change-set-name "$2" \
    --change-set-type "$3" --template-body "file://infrastructure/$4.json" &&
  aws cloudformation wait change-set-create-complete --stack-name "$1" --change-set-name "$2" &&
  aws cloudformation describe-change-set --stack-name "$1" --change-set-name "$2" \
    --query 'Changes[].ResourceChange.[Action,LogicalResourceId,ResourceType,Replacement]' --output table
}
preview_ws_change ws-retail-events ws-events-initial CREATE events
```

Dự kiến 4 Add gồm ManifestQueue, DeadLetterQueue, ManifestRule và EventDeliveryPolicy. Nếu khác hoặc wait lỗi, kiểm tra StatusReason bằng describe-change-set rồi dừng. Sau khi xác nhận 4 Add, chạy riêng khối sau.

```bash
aws cloudformation execute-change-set --stack-name ws-retail-events --change-set-name ws-events-initial &&
aws cloudformation wait stack-create-complete --stack-name ws-retail-events &&
aws cloudformation describe-stacks --stack-name ws-retail-events --query 'Stacks[0].[StackStatus,Outputs]'
```

## 3. Cập nhật stack Storage hiện tại trong cùng phiên

Sau CREATE_COMPLETE của stack events, chạy lệnh sau.

```bash
preview_ws_change ws-retail-storage ws-enable-events UPDATE storage
```

Chỉ thực thi nếu duy nhất Raw có Modify và Replacement là False. Nếu có Remove hoặc thay thế bucket, dừng. Giữ nguyên 11 CSV đã có.

```bash
aws cloudformation execute-change-set --stack-name ws-retail-storage --change-set-name ws-enable-events &&
aws cloudformation wait stack-update-complete --stack-name ws-retail-storage &&
aws s3api get-bucket-notification-configuration --bucket "$RAW_BUCKET" --output json
aws events describe-rule --name ws-retail-manifest-created --query '[State,EventPattern]'
aws events list-targets-by-rule --rule ws-retail-manifest-created --query 'Targets[].Arn'
```

Cần thấy EventBridgeConfiguration là {}, rule ENABLED và target ws-retail-manifests. Chờ ít nhất 5 phút sau khi bật EventBridge. Kiểm tra quy tắc bằng sự kiện giả lập, không ghi dữ liệu vào S3.

```bash
PATTERN=$(aws events describe-rule --name ws-retail-manifest-created --query EventPattern --output text)
ACCOUNT=$(aws sts get-caller-identity --query Account --output text)
for key in B001/customer.csv B001/manifest.json; do
  echo "$key"
  aws events test-event-pattern --event-pattern "$PATTERN" --event "$(printf '{"version":"0","id":"00000000-0000-4000-8000-000000000001","account":"%s","source":"aws.s3","time":"2026-12-16T09:13:18Z","region":"ap-southeast-1","resources":["arn:aws:s3:::%s"],"detail-type":"Object Created","detail":{"bucket":{"name":"%s"},"object":{"key":"%s"}}}' "$ACCOUNT" "$RAW_BUCKET" "$RAW_BUCKET" "$key")"
done
```

Kỳ vọng false cho CSV và true cho manifest. Đây chỉ là kiểm tra mẫu. Chưa chạy complete khi chưa xác nhận các bước trên.

## 4. Kiểm tra thực tế sau khi sẵn sàng

Trong phiên WS-Developer tại thư mục dự án, đặt API_URL bằng ApiUrl của ingestion stack. Chỉ chạy khi sẵn sàng nhận sự kiện trong vòng 7 ngày lưu message.

```bash
python3 producer/upload.py complete --api "$API_URL" --batch B001
```

Kỳ vọng COMPLETE và 12 object trong B001. Gọi lại chỉ trả ALREADY_COMPLETE. Trong phiên triển khai, kiểm tra số message mà không lấy message ra khỏi queue.

```bash
for q in ws-retail-manifests ws-retail-manifest-dlq; do
  echo "$q"
  url=$(aws sqs get-queue-url --queue-name "$q" --query QueueUrl --output text) &&
  aws sqs get-queue-attributes --queue-url "$url" --attribute-names ApproximateNumberOfMessages
done
```

Khi chưa có consumer, mong đợi queue chính có ít nhất một message và DLQ trống. Số lượng có thể cập nhật chậm. Nếu trống kéo dài, kiểm tra EventBridge MatchedEvents, Invocations, FailedInvocations và DLQ. Không xóa manifest để thử lại. SQS Standard có thể giao trùng hoặc sai thứ tự. Consumer ở phase sau cần kiểm tra batch ID, hash và thứ tự trước khi xử lý.

Rule chỉ nhận 5 key demo. DLQ chung lưu 14 ngày cho cả sự kiện EventBridge không gửi được và message xử lý lỗi sau ngưỡng 5 lần nhận. Để dọn dẹp, dừng producer, xử lý hết message cần giữ, hoàn nguyên phần NotificationConfiguration trong stack Storage, sau đó xóa stack events nếu không cần giữ message nữa.
