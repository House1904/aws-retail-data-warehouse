# WS · 05.3 và 05.4 – Step Functions và xác minh manifest

Workflow Standard chạy thủ công. Chỉ đọc Raw, không chạm SQS, DynamoDB, Glue hay Redshift. Giữ Scheduler DISABLED và Dispatcher PAUSED. Message SQS vẫn tuân theo thời hạn lưu 7 ngày.

## Xem trước trên CloudShell của AdminUser

```bash
export AWS_REGION=ap-southeast-1
cd ~/aws-retail-data-warehouse
git pull --ff-only
git log -1 --oneline
aws sts get-caller-identity --query Arn --output text
aws scheduler get-schedule --name ws-retail-dispatcher --query State
python3 -m unittest discover -s tests -v
aws cloudformation validate-template --template-body file://infrastructure/workflow.json
```

Chỉ tiếp tục khi đúng tài khoản, lịch tắt, 30 test đạt và template hợp lệ. Kiểm tra ASL với ARN dự kiến trước khi tạo stack.

```bash
account=$(aws sts get-caller-identity --query Account --output text)
sed 's/${ValidatorArn}/arn:aws:lambda:ap-southeast-1:'"$account"':function:ws-retail-validator/g' step-functions/validate.asl.json > /tmp/ws-validation.asl.json
aws stepfunctions validate-state-machine-definition --type STANDARD --definition file:///tmp/ws-validation.asl.json
```

Cần result OK. Nếu có lỗi, đọc diagnostics và dừng trước khi triển khai.

```bash
export STACK=ws-retail-workflow
export CS=ws-workflow-initial
aws cloudformation create-change-set --stack-name "$STACK" --change-set-name "$CS" \
  --change-set-type CREATE --capabilities CAPABILITY_IAM \
  --template-body file://infrastructure/workflow.json &&
aws cloudformation wait change-set-create-complete --stack-name "$STACK" --change-set-name "$CS" &&
aws cloudformation describe-change-set --stack-name "$STACK" --change-set-name "$CS" \
  --query 'Changes[].ResourceChange.[Action,LogicalResourceId,ResourceType]' --output table
```

Chờ đúng 5 Add gồm ValidatorLogs, ValidatorRole, Validator, WorkflowRole và Workflow. Workflow chỉ được gọi Validator. Validator có quyền ghi log và đọc object cùng phiên bản trong 5 prefix demo của Raw. Nếu khác, xem lại trước khi thực thi.

## Triển khai sau khi kiểm tra

```bash
aws cloudformation execute-change-set --stack-name "$STACK" --change-set-name "$CS" &&
aws cloudformation wait stack-create-complete --stack-name "$STACK" &&
aws cloudformation describe-stacks --stack-name "$STACK" --query 'Stacks[0].[StackStatus,Outputs]'
```

Chỉ chạy probe sau CREATE_COMPLETE. Dùng CloudShell với boto3, quyền đọc metadata manifest, mô tả stack và chạy, xem execution.

```bash
python3 tests/probe_workflow.py
```

Script chủ đích tạo hai execution. Lượt đầu cần SUCCEEDED, VALIDATED, 11 file và 176124 dòng khai báo. Lượt thứ hai đưa hash sai vào input và phải FAILED với ManifestRejected và INPUT_HASH. Lượt lỗi có chủ đích xuất hiện trên Console. Cả hai đúng mới có WORKFLOW_PROBE_OK. Không sửa hay tải lại B001.

Xem Step Functions → ws-retail-workflow → Executions. Chụp graph và output của lần đầu, cùng lý do từ chối của lần hai. Nếu ValidatorError, xem TaskFailed trong execution history và log /aws/lambda/ws-retail-validator. Kiểm tra quyền, bucket, version ID khi gặp lỗi S3. Không coi lỗi dịch vụ là lỗi dữ liệu.

## Giới hạn

Validator so hash manifest với danh sách demo cố định, đọc phiên bản manifest chỉ định, kiểm tra contract, bộ tên file và tính SHA-256 trên từng CSV hiện tại. Output lưu version ID đã đọc. Số dòng lấy từ manifest, không đếm lại CSV. B005 có thể qua bước này vì lỗi nghiệp vụ thuộc Glue. Bước xử lý sau cần dùng phiên bản hoặc kiểm tra lại hash trước khi dùng dữ liệu. Chưa tự động ghi trạng thái batch, giải phóng khóa hay ghi Validated.

Sau khi sửa ASL, Lambda, contract hoặc dữ liệu tham chiếu, chạy python3 infrastructure/build_workflow.py rồi chạy lại unit test. Nếu dọn lab sau khi ngừng các thành phần phụ thuộc, xóa stack ws-retail-workflow sẽ xóa cả log group do stack tạo. Raw và hàng đợi thuộc stack khác.
