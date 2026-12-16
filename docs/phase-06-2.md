# WS 06.2 — Redshift Serverless ở Singapore

Sử dụng VPC sẵn có với ba subnet ở ba AZ khác nhau. Địa chỉ IP công khai tự động của subnet không quyết định thuộc tính PubliclyAccessible của workgroup. Stack tạo SG riêng không có inbound, không sửa route, không tạo NAT. Enhanced VPC Routing tắt. Dự kiến gửi SQL qua Redshift Data API, kết nối ứng dụng riêng sẽ cần đánh giá quyền mạng sau.

## Xem trước bằng CloudShell với AdminUser

Đặt VPC_ID, SUBNET_A, SUBNET_B, SUBNET_C theo kết quả describe-subnets của tài khoản. Kiểm tra lại danh tính trước khi thực thi.

```bash
cd ~/aws-retail-data-warehouse
export AWS_REGION=ap-southeast-1
git pull --ff-only
aws sts get-caller-identity --query Arn --output text
python3 -m unittest discover -s tests -v
python3 infrastructure/redshift_setup.py preview --vpc "$VPC_ID" --subnets "$SUBNET_A" "$SUBNET_B" "$SUBNET_C"
```

Lệnh preview tạo change set CREATE. Dự kiến bốn Add gồm WarehouseSG, CopyRole, WarehouseNamespace, WarehouseWorkgroup. Nếu đã có change set, dùng describe-change-set để xem lại. Chưa tạo compute ở bước này.

## Triển khai sau khi rà soát

Có thể phát sinh chi phí lưu trữ, Secrets Manager và compute khi sử dụng. Cấu hình 4 RPU cơ sở, tối đa 8 RPU. Namespace ws-retail-ns, database retail, workgroup ws-retail-wg. Redshift quản lý mật khẩu wsadmin bằng Secrets Manager. Không lưu mật khẩu vào Git.

```bash
aws cloudformation execute-change-set --stack-name ws-retail-redshift --change-set-name ws-redshift-initial &&
aws cloudformation wait stack-create-complete --stack-name ws-retail-redshift &&
python3 infrastructure/redshift_setup.py limit
```

Chờ DAILY_LIMIT_OK trước khi chạy SQL. Lệnh limit dùng API riêng sau khi tạo stack, kiểm tra lại cấu hình và chỉ tạo hạn mức nếu chưa có. Hạn mức 4 RPU-giờ/ngày, hành động deactivate khi vượt mức. Đây là giới hạn sử dụng compute, không đảm bảo trần chi phí tiền tệ. Nếu lệnh limit lỗi, kiểm tra workgroup và chạy lại riêng lệnh limit, không execute lại change set.

```bash
aws redshift-serverless get-workgroup --workgroup-name ws-retail-wg --query 'workgroup.[status,publiclyAccessible,baseCapacity,maxCapacity,subnetIds,securityGroupIds]'
aws redshift-serverless get-namespace --namespace-name ws-retail-ns --query 'namespace.[status,dbName,defaultIamRoleArn]'
```

## Phạm vi và dọn lab

Chưa chạy DDL hay COPY. COPY role được liệt kê bucket Validated và chỉ đọc object dưới tables/. Khi nạp, lấy 11 key chính xác từ báo cáo của một run B001 đã chọn. Không quét cả prefix chứa nhiều run. Không bật Scheduler hay thay đổi SQS.
Khi kết thúc lab, kiểm tra dữ liệu cần lưu, tạo và xác minh snapshot nếu cần trước khi xóa stack. Template không yêu cầu snapshot cuối. Kiểm tra các hạn mức, secret và snapshot còn lại sau khi xóa.
