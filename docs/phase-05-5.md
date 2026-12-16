# WS · 05.5 – Kiểm tra chất lượng và chuyển đổi CSV sang Parquet

## Phạm vi

Chạy riêng AWS Glue 5.0 trên dữ liệu demo. Phiên bản này dùng Python và PyArrow trong tiến trình driver của Glue, đọc theo batch vào bộ nhớ, chưa xử lý phân tán bằng Spark. Giới hạn 2 G.1X, 10 phút, 0 retry. Chạy job phát sinh phí. Giữ Dispatcher PAUSED và Scheduler DISABLED. Không sử dụng queue, ghi trạng thái commit hoặc tự động sửa workflow.

Script được đóng gói với đúng quy tắc DQ từ producer, contract và 5 checksum cố định. Với B002–B005, B001 cung cấp các mã tham chiếu gốc, phù hợp bộ demo chỉ thay đổi thuộc tính ở B004. Script đọc phiên bản manifest đã chỉ định, xác minh lại hash từng CSV hiện tại rồi đếm dòng và kiểm tra khóa, tham chiếu, kiểu và khoảng thời gian. Khi lỗi nghiệp vụ, chỉ ghi báo cáo vào Quarantine, giữ CSV trong Raw. Lỗi toàn vẹn hoặc sự cố dịch vụ làm job thất bại.

## Chạy thử local tùy chọn

Từ gốc repo với Python 3.11 hoặc 3.12, PyArrow 17 và data/demo, chạy python tests/probe_etl_local.py. Không cần AWS. B001–B004 có 11, 5, 5, 3 file. B005 có 5 lỗi, không có Parquet. Các file được ghi và đọc lại trong bộ nhớ.

## Tạo change set ở Singapore bằng AdminUser

```bash
cd ~/aws-retail-data-warehouse
export AWS_REGION=ap-southeast-1
git pull --ff-only
aws sts get-caller-identity --query Arn --output text
python3 -m unittest discover -s tests -v
python3 infrastructure/build_etl.py
aws cloudformation validate-template --template-body file://infrastructure/glue.json
```

Sau 35 test đạt, sử dụng prefix glue/scripts riêng trong bucket QueryResults. Chỉ cho người triển khai tin cậy ghi vào prefix này. Khi thay đổi mã phải chạy lại builder và đồng bộ script.

```bash
ACCOUNT_ID=$(aws sts get-caller-identity --query Account --output text)
export STACK=ws-retail-glue
export CS=ws-glue-initial
aws s3 cp data/retail_etl.py "s3://ws-retail-query-results-$ACCOUNT_ID/glue/scripts/retail_etl.py" &&
aws cloudformation create-change-set --stack-name "$STACK" --change-set-name "$CS" \
  --change-set-type CREATE --capabilities CAPABILITY_IAM --template-body file://infrastructure/glue.json &&
aws cloudformation wait change-set-create-complete --stack-name "$STACK" --change-set-name "$CS" &&
aws cloudformation describe-change-set --stack-name "$STACK" --change-set-name "$CS" \
  --query 'Changes[].ResourceChange.[Action,LogicalResourceId,ResourceType]' --output table
```

Dự kiến Add GlueRole và RetailJob. Xem quyền trong template trước khi thực thi.

```bash
aws cloudformation execute-change-set --stack-name "$STACK" --change-set-name "$CS" &&
aws cloudformation wait stack-create-complete --stack-name "$STACK"
```

## Chạy B001 thủ công sau CREATE_COMPLETE

Dùng phiên bản từ execution thành công và tạo run token mới cho mỗi lần chạy. Không dùng lại token nếu chạy lại.

```bash
EXECUTION="arn:aws:states:ap-southeast-1:$ACCOUNT_ID:execution:ws-retail-workflow:01b8bd6c-63db-42df-bb57-b939bb7689bc"
VERSION=$(aws stepfunctions describe-execution --execution-arn "$EXECUTION" --query output --output text | python3 -c 'import sys,json; v=json.load(sys.stdin)["validation"]; assert v["state"]=="VALIDATED" and v["batch_id"]=="B001"; print(v["manifest_version"])')
TOKEN=$(python3 -c 'import uuid; print(uuid.uuid4().hex)')
echo "$VERSION $TOKEN"
if [ -n "$VERSION" ] && [ -n "$TOKEN" ]; then
  RUN=$(aws glue start-job-run --job-name ws-retail-etl --arguments "{\"--BATCH_ID\":\"B001\",\"--MANIFEST_VERSION\":\"$VERSION\",\"--RUN_TOKEN\":\"$TOKEN\"}" --query JobRunId --output text)
  echo "$RUN"
fi
```

Với tài khoản khác, đặt EXECUTION bằng ARN lượt thành công tương ứng. Kiểm tra trạng thái bằng cách chạy lại lệnh dưới đây, không gọi lại start-job-run.

```bash
aws glue get-job-run --job-name ws-retail-etl --run-id "$RUN" --query 'JobRun.[JobRunState,ErrorMessage,ExecutionTime]'
```

Khi SUCCEEDED, kiểm tra báo cáo của đúng token.

```bash
aws s3 cp "s3://ws-retail-validated-$ACCOUNT_ID/reports/B001/$TOKEN.json" -
```

Cần VALIDATED, 176124 dòng và 11 file. Nếu báo cáo vắng mặt, kiểm tra cùng key trong bucket Quarantine. Job SUCCEEDED có thể là xử lý xong một batch QUARANTINED. Không COPY toàn bộ prefix vì chạy lại tạo thêm phiên bản đầu ra theo token. Chỉ sử dụng danh sách file trong báo cáo thành công. Khi dọn lab, xóa stack Glue sau khi job dừng và dọn đúng prefix của lần chạy, script, temp và log theo nhu cầu lưu trữ.
