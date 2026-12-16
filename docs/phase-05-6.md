# WS 05.6 — Step Functions điều phối Glue

Cập nhật stack ws-retail-workflow hiện có sau khi ws-retail-etl chạy B001 thành công.
Giữ Scheduler DISABLED và Dispatcher PAUSED. Phiên bản này chưa xử lý SQS, DynamoDB hoặc Redshift.

## Kiểm tra trên CloudShell với AdminUser

```bash
cd ~/aws-retail-data-warehouse
export AWS_REGION=ap-southeast-1
export STACK_NAME=ws-retail-workflow
export CHANGE_SET=ws-workflow-glue
git pull --ff-only
python3 -m unittest discover -s tests -v
python3 infrastructure/build_workflow.py
git diff --exit-code -- infrastructure/workflow.json
aws cloudformation validate-template --template-body file://infrastructure/workflow.json
ACCOUNT_ID=$(aws sts get-caller-identity --query Account --output text)
sed -e 's/${ValidatorArn}/arn:aws:lambda:ap-southeast-1:'"$ACCOUNT_ID"':function:ws-retail-validator/g' \
    -e 's/${ReaderArn}/arn:aws:lambda:ap-southeast-1:'"$ACCOUNT_ID"':function:ws-retail-quality-report/g' \
    step-functions/validate.asl.json > /tmp/ws-56.asl.json
aws stepfunctions validate-state-machine-definition --type STANDARD --definition file:///tmp/ws-56.asl.json
```

Chỉ tiếp tục khi test đạt, template đồng bộ và ASL trả về OK.

```bash
aws cloudformation create-change-set --stack-name "$STACK_NAME" --change-set-name "$CHANGE_SET" \
  --change-set-type UPDATE --capabilities CAPABILITY_IAM --template-body file://infrastructure/workflow.json &&
aws cloudformation wait change-set-create-complete --stack-name "$STACK_NAME" --change-set-name "$CHANGE_SET" &&
aws cloudformation describe-change-set --stack-name "$STACK_NAME" --change-set-name "$CHANGE_SET" \
  --query 'Changes[].ResourceChange.[Action,LogicalResourceId,ResourceType,Replacement]' --output table
```

Dự kiến thêm ReaderLogs, ReaderRole, Reader và sửa WorkflowRole, Workflow.
Dừng kiểm tra nếu có Remove hoặc thay thế tài nguyên. Sau khi xem quyền IAM và change set, triển khai bằng lệnh sau.

```bash
aws cloudformation execute-change-set --stack-name "$STACK_NAME" --change-set-name "$CHANGE_SET" &&
aws cloudformation wait stack-update-complete --stack-name "$STACK_NAME"
```

## Chạy thử

Sau UPDATE_COMPLETE, lệnh dưới đây thử hash sai rồi chạy B001 hợp lệ một lần, có phí Glue.
Nếu chỉ cần kiểm tra từ chối, bỏ --run-glue. Probe yêu cầu B001 có trong Raw.
Không chạy lại khi mất kết nối. Kiểm tra ARN đã in trong Step Functions trước.

```bash
python3 tests/probe_workflow.py --run-glue
```

Mong đợi EXPECTED_REJECTION INPUT_HASH, ETL_B001_OK và WORKFLOW_PROBE_OK.
Workflow dùng UUID mới mỗi lần. B001 tạo thêm 11 file và 1 báo cáo, giữ kết quả thủ công.
Chỉ lấy danh sách files từ quality.report_bucket và quality.report_key của đúng lần chạy.
Không nạp toàn bộ prefix. Reader xác minh metadata báo cáo, không tải lại Parquet.
ETL đọc phiên bản manifest đã xác thực và kiểm tra checksum CSV hiện hành.
Quarantined kết thúc SUCCEEDED với quality.state bằng QUARANTINED. Chỉ VALIDATED được phép nạp kho.
Không redrive từ RunGlueJob vì có thể dùng lại token. Nếu lỗi, xem lịch sử và log trước khi tạo execution mới.
