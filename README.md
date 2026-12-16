# Automated and Reliable Retail Data Warehouse on AWS

WS · Singapore (ap-southeast-1) · [Sơ đồ V3 Minimal](docs/architecture-v3.drawio)

## Chạy thử trên máy

Python 3.10+, chỉ dùng thư viện chuẩn. Chạy từ thư mục gốc.

```powershell
python -m unittest discover -s tests -v
```

Để chạy đủ 5 batch, chép thư mục demo từ bộ dữ liệu đã giải nén vào data/demo. Đường dẫn đúng là data/demo/raw/B001/manifest.json.

```powershell
python producer/batches.py verify --root data/demo
```

Hoặc chép 11 CSV gốc vào data/source_csv rồi tạo thư mục mới.

```powershell
python producer/batches.py build --source data/source_csv --root data/rebuild
```

Xem [quy tắc batch](producer/README.md) và [mapping](redshift/Mapping.md). B005 phải trả QUARANTINE với 5 lỗi. Doanh thu tham chiếu sau B003 là 8.028.706,30 theo giá snapshot.

## Triển khai theo giai đoạn

- infrastructure/storage.json là mẫu CloudFormation tạo bốn bucket riêng tư với tên theo vùng dữ liệu và ID tài khoản. Raw bật versioning. Các bucket được giữ lại khi xóa stack. Khi dọn lab, xóa cả các phiên bản và delete marker sau khi xác minh không cần dữ liệu. Mẫu chưa được triển khai.
- redshift/01_schema.sql tạo cấu trúc bảng trống. Chạy 02_checks.sql sau khi hoàn thành nạp B003. SQL nạp dữ liệu, SCD và commit chưa có trong bản này.
- lambdas, glue và step-functions mô tả giao diện dự kiến. Chưa nối API, hàng đợi, workflow hay QuickSight. CLI hiện chỉ hoạt động local.

## GitHub

Giữ dữ liệu ở data/ và kiểm tra git status trước khi commit. Từ bản ZIP, chạy git init -b main, git add . rồi git diff --cached --name-only để kiểm tra danh sách. Sau đó chạy git commit -m "Initialize WS retail warehouse". Chỉ cấu hình remote khi đã tạo repo GitHub trống của bạn. Không đưa khóa AWS vào mã nguồn.
