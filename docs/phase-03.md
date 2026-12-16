# WS · Phase 03 – Nạp dữ liệu vào S3 Raw

Mục tiêu là đưa 11 CSV của B001 vào Raw và giữ lại manifest trên máy cho đến khi Phase 04 sẵn sàng. Dùng Singapore cho cả hai phiên CloudShell. Không cần tạo access key.

## 1. Xem trước thay đổi bằng phiên có quyền triển khai IAM

Dùng role triển khai có quyền cần thiết hoặc AdminUser có MFA trong cửa sổ riêng. Tránh dùng root. WS-DeploymentPolicy hiện chỉ quản lý stack Storage. Xem mã trước khi triển khai, nhất là Lambda và các quyền IAM.

```bash
export AWS_REGION=ap-southeast-1
aws sts get-caller-identity --query Arn --output text
cd ~
if [ ! -d aws-retail-data-warehouse ]; then
  git clone https://github.com/House1904/aws-retail-data-warehouse.git
fi
cd ~/aws-retail-data-warehouse
git pull --ff-only
git log -1 --oneline
python3 -m unittest discover -s tests -v
aws cloudformation validate-template --template-body file://infrastructure/ingestion.json
```

Nếu có lỗi, dừng lại. Nếu thành công, tạo change set lần đầu.

```bash
export STACK=ws-retail-ingestion
export CHANGE=ws-ingestion-initial
aws cloudformation create-change-set --stack-name "$STACK" \
  --change-set-name "$CHANGE" --change-set-type CREATE \
  --capabilities CAPABILITY_NAMED_IAM \
  --template-body file://infrastructure/ingestion.json
aws cloudformation wait change-set-create-complete --stack-name "$STACK" --change-set-name "$CHANGE"
aws cloudformation describe-change-set --stack-name "$STACK" --change-set-name "$CHANGE" \
  --query 'Changes[].ResourceChange.[Action,LogicalResourceId,ResourceType]' --output table
```

Dự kiến 11 Add gồm Logs, Role, Handler, Api, Integration, InitRoute, CompleteRoute, InitPermission, CompletePermission, Stage và InvokePolicy. Kiểm tra nhóm WS-Deployers tồn tại và chưa có inline policy trùng tên WS-RetailInvoke. Policy này cho mọi thành viên nhóm gọi hai route POST. Lambda được liệt kê bucket Raw, đọc và ghi trong B001–B005, ghi log lưu 7 ngày. Không cấp quyền quản trị cho nhóm. Nếu wait lỗi, xem StatusReason bằng describe-change-set trước khi tiếp tục.

## 2. Triển khai trong cùng phiên sau khi rà soát

```bash
aws cloudformation execute-change-set --stack-name "$STACK" --change-set-name "$CHANGE"
aws cloudformation wait stack-create-complete --stack-name "$STACK"
aws cloudformation describe-stacks --stack-name "$STACK" \
  --query 'Stacks[0].[StackStatus,Outputs]' --output json
```

Chỉ tiếp tục khi CREATE_COMPLETE. Sao chép giá trị ApiUrl. Nếu lỗi, xem Events trong CloudFormation. Đăng xuất phiên quản trị.

## 3. Tải dữ liệu bằng WS-Developer

Mở CloudShell của WS-Developer. Đổi tên bản ZIP chứa demo/raw trên máy thành batches.zip và dùng Actions → Upload file. Giữ nguyên byte CSV, tránh lưu lại qua Excel. Nếu đã có data/demo đúng phiên bản, bỏ qua bước giải nén.

```bash
export AWS_REGION=ap-southeast-1
aws sts get-caller-identity --query Arn --output text
cd ~/aws-retail-data-warehouse
git pull --ff-only
mkdir -p data
unzip -n ~/batches.zip 'demo/*' -d data
python3 -c 'import boto3' || python3 -m pip install --user boto3
python3 producer/batches.py verify --root data/demo
```

Chờ PASS. B005 có 5 lỗi nghiệp vụ theo thiết kế. Dán ApiUrl khi được hỏi.

```bash
read -r -p 'ApiUrl = ' API_URL
python3 producer/upload.py upload --api "$API_URL" --batch B001
RAW="ws-retail-raw-$(aws sts get-caller-identity --query Account --output text)"
aws s3api list-objects-v2 --bucket "$RAW" --prefix B001/ \
  --query '{Count:KeyCount,Keys:Contents[].Key}' --output json
```

Cần thấy 11 CSV, chưa có B001/manifest.json. Nếu gián đoạn, chạy lại upload để lấy URL mới cho các file còn thiếu. Không chia sẻ URL ký sẵn. Nếu API trả 403, kiểm tra đúng user, nhóm, ApiUrl và Region. Với 409, kiểm tra đúng ZIP và checksum trước khi xử lý xung đột. Không tự xóa dữ liệu.

## 4. Sau khi Phase 04 đã nhận được sự kiện tạo manifest

Chỉ lúc đó mới chạy trong phiên WS-Developer với API_URL đã đặt.

```bash
python3 producer/upload.py complete --api "$API_URL" --batch B001
```

Kỳ vọng COMPLETE và 12 object. Gọi lại trả ALREADY_COMPLETE và không ghi manifest mới. Nếu đã hoàn tất trước khi cấu hình sự kiện, cần xử lý lại sự kiện riêng. Tính năng này chưa có trong patch.

## Giới hạn và dọn dẹp

Bản demo chỉ cho phép các manifest B001–B005 đã đăng ký qua SHA-256. API kiểm tra tính toàn vẹn, chưa kiểm tra thứ tự hay chất lượng nghiệp vụ. Không tải B002–B005 trong bước này. Khi sửa Lambda hoặc dữ liệu tham chiếu, chạy python3 infrastructure/build_ingestion.py rồi chạy lại test và commit template. Không commit data/.

Khi kết thúc WS, sau khi ngừng các thành phần phụ thuộc, có thể xóa stack ws-retail-ingestion trong CloudFormation bằng phiên triển khai. Việc này xóa cả log group và quyền gọi API do stack tạo. Bucket và dữ liệu của stack Storage vẫn còn và cần dọn riêng.
