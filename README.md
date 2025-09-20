Tính năng của Pipeline:(kết hợp với ETL và Apache Airflow tựu động hóa quy trình Craw dữ liệu và dẩy dữ liệu vào DB)
Xử lý lỗi mạnh mẽ: Tự động phát hiện và xử lý lỗi, di chuyển file lỗi vào thư mục riêng.

Logging đầy đủ: Ghi log chi tiết cả ra console và file.

Lập lịch: Hỗ trợ chạy một lần hoặc chế độ daemon với khoảng thời gian tùy chỉnh.

Lưu trữ file: Tự động lưu trữ file đã xử lý với timestamp.

Thông báo: Có thể mở rộng để gửi thông báo qua email hoặc Slack.

Cấu hình linh hoạt: Sử dụng file YAML để cấu hình các tham số.

Kiểm tra dữ liệu: Validate dữ liệu trước khi load vào database.

Hướng dẫn sử dụng:
Cài đặt các thư viện cần thiết:

bash
pip install pandas psycopg2-binary sqlalchemy pyyaml
Tạo file cấu hình config.yaml như trên và điều chỉnh theo nhu cầu.

Tạo cấu trúc thư mục:

text
project/
├── etl_pipeline.py
├── config.yaml
└── data/
├── input/ # Đặt file CSV vào đây
├── archive/ # File đã xử lý
└── error/ # File lỗi
Chạy pipeline:

Chạy một lần:

bash
python etl_pipeline.py --config config.yaml
Chạy ở chế độ daemon (liên tục):

bash
python etl_pipeline.py --config config.yaml --daemon
