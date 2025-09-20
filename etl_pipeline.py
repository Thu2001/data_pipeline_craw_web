import pandas as pd
import psycopg2
from sqlalchemy import create_engine
import logging
import argparse
import yaml
from datetime import datetime
import time
from pathlib import Path
import sys

# Thiết lập logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler("etl_pipeline.log"),
        logging.StreamHandler(sys.stdout)
    ]
)
logger = logging.getLogger(__name__)

class ETLPipeline:
    def __init__(self, config_path):
        """
        Khởi tạo ETL Pipeline với file cấu hình
        :param config_path: Đường dẫn đến file cấu hình YAML
        """
        self.config = self.load_config(config_path)
        self.setup_directories()
        
        # Thiết lập kết nối database
        db_config = self.config['database']
        self.connection_string = f"postgresql+psycopg2://{db_config['user']}:{db_config['password']}@{db_config['host']}:{db_config['port']}/{db_config['dbname']}"
        
        # Biến để lưu trữ dữ liệu
        self.df = None
        self.categories_df = None
        self.brands_df = None
        self.products_df = None
        
        # Thống kê quá trình ETL
        self.stats = {
            'start_time': None,
            'end_time': None,
            'duration': None,
            'rows_processed': 0,
            'status': 'not_started'
        }
    
    def load_config(self, config_path):
        """
        Đọc file cấu hình YAML
        """
        try:
            with open(config_path, 'r') as file:
                config = yaml.safe_load(file)
            logger.info(f"Đã tải file cấu hình từ {config_path}")
            return config
        except Exception as e:
            logger.error(f"Lỗi khi đọc file cấu hình: {str(e)}")
            raise
    
    def setup_directories(self):
        """
        Thiết lập các thư mục cần thiết cho pipeline
        """
        # Tạo thư mục input nếu chưa tồn tại
        Path(self.config['directories']['input']).mkdir(parents=True, exist_ok=True)
        # Tạo thư mục archive nếu chưa tồn tại
        Path(self.config['directories']['archive']).mkdir(parents=True, exist_ok=True)
        # Tạo thư mục error nếu chưa tồn tại
        Path(self.config['directories']['error']).mkdir(parents=True, exist_ok=True)
        logger.info("Đã thiết lập các thư mục cần thiết")
    
    def extract(self):
        """
        Bước Extract: Đọc dữ liệu từ file CSV
        """
        try:
            input_dir = self.config['directories']['input']
            csv_pattern = self.config['files']['pattern']
            
            # Tìm file CSV mới nhất trong thư mục input
            input_path = Path(input_dir)
            csv_files = list(input_path.glob(csv_pattern))
            
            if not csv_files:
                logger.error(f"Không tìm thấy file nào với pattern: {csv_pattern}")
                return False
            
            # Lấy file mới nhất
            latest_file = max(csv_files, key=lambda x: x.stat().st_mtime)
            logger.info(f"Đang đọc file CSV: {latest_file}")
            
            # Đọc file CSV
            self.df = pd.read_csv(latest_file)
            self.stats['rows_processed'] = len(self.df)
            logger.info(f"Đọc thành công. Tổng số dòng: {len(self.df)}")
            
            # Lưu thông tin file để archive sau này
            self.current_file = latest_file
            return True
            
        except Exception as e:
            logger.error(f"Lỗi khi đọc file CSV: {str(e)}")
            return False
    
    def transform(self):
        """
        Bước Transform: Làm sạch và biến đổi dữ liệu
        """
        try:
            logger.info("Bắt đầu quá trình biến đổi dữ liệu")
            
            # Kiểm tra các cột bắt buộc
            required_columns = ['category_id', 'category_name', 'brand_id', 'brand_name', 
                               'product_id', 'product_name', 'description', 'download_link']
            
            missing_columns = [col for col in required_columns if col not in self.df.columns]
            if missing_columns:
                logger.error(f"Thiếu các cột bắt buộc: {missing_columns}")
                return False
            
            # Tạo bảng Categories
            self.categories_df = self.df[['category_id', 'category_name']].drop_duplicates()
            logger.info(f"Tạo bảng Categories với {len(self.categories_df)} bản ghi")
            
            # Tạo bảng Brands
            self.brands_df = self.df[['brand_id', 'brand_name']].drop_duplicates()
            logger.info(f"Tạo bảng Brands với {len(self.brands_df)} bản ghi")
            
            # Tạo bảng Products
            product_columns = ['product_id', 'product_name', 'description', 'download_link', 'category_id', 'brand_id']
            self.products_df = self.df[product_columns].copy()
            
            # Làm sạch dữ liệu cho bảng Products
            # Xử lý giá trị null
            self.products_df['description'] = self.products_df['description'].fillna('Không có mô tả')
            self.products_df['download_link'] = self.products_df['download_link'].fillna('')
            
            # Chuẩn hóa tên sản phẩm (viết hoa chữ cái đầu)
            self.products_df['product_name'] = self.products_df['product_name'].apply(
                lambda x: x.title() if isinstance(x, str) else x
            )
            
            # Kiểm tra và làm sạch các link không hợp lệ
            def clean_link(link):
                if pd.isna(link) or link == '':
                    return ''
                # Kiểm tra nếu link bắt đầu với http hoặc https
                if isinstance(link, str) and not link.startswith(('http://', 'https://')):
                    return f'https://{link}'
                return link
            
            self.products_df['download_link'] = self.products_df['download_link'].apply(clean_link)
            
            # Validate dữ liệu
            if self.products_df['product_id'].isnull().any():
                logger.error("Có giá trị null trong cột product_id")
                return False
                
            logger.info(f"Tạo bảng Products với {len(self.products_df)} bản ghi")
            return True
            
        except Exception as e:
            logger.error(f"Lỗi trong quá trình biến đổi dữ liệu: {str(e)}")
            return False
    
    def load(self):
        """
        Bước Load: Tải dữ liệu đã biến đổi lên PostgreSQL
        """
        try:
            # Kết nối đến PostgreSQL
            engine = create_engine(self.connection_string)
            logger.info("Kết nối đến PostgreSQL thành công")
            
            # Tải dữ liệu lên database
            with engine.begin() as connection:
                # Tải Categories
                self.categories_df.to_sql(
                    'categories', 
                    connection, 
                    if_exists=self.config['database']['load_mode'],
                    index=False
                )
                logger.info("Đã tải xong bảng Categories")
                
                # Tải Brands
                self.brands_df.to_sql(
                    'brands', 
                    connection, 
                    if_exists=self.config['database']['load_mode'],
                    index=False
                )
                logger.info("Đã tải xong bảng Brands")
                
                # Tải Products
                self.products_df.to_sql(
                    'products', 
                    connection, 
                    if_exists=self.config['database']['load_mode'],
                    index=False
                )
                logger.info("Đã tải xong bảng Products")
            
            logger.info("Hoàn thành quá trình tải dữ liệu lên PostgreSQL")
            return True
            
        except Exception as e:
            logger.error(f"Lỗi khi tải dữ liệu lên PostgreSQL: {str(e)}")
            return False
    
    def archive_file(self):
        """
        Lưu trữ file đã xử lý
        """
        try:
            if hasattr(self, 'current_file'):
                archive_dir = Path(self.config['directories']['archive'])
                timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
                archive_path = archive_dir / f"{self.current_file.stem}_{timestamp}{self.current_file.suffix}"
                
                # Di chuyển file đến thư mục archive
                self.current_file.rename(archive_path)
                logger.info(f"Đã lưu trữ file: {archive_path}")
        except Exception as e:
            logger.error(f"Lỗi khi lưu trữ file: {str(e)}")
    
    def handle_error(self):
        """
        Xử lý lỗi bằng cách di chuyển file đến thư mục error
        """
        try:
            if hasattr(self, 'current_file'):
                error_dir = Path(self.config['directories']['error'])
                timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
                error_path = error_dir / f"{self.current_file.stem}_{timestamp}{self.current_file.suffix}"
                
                # Di chuyển file đến thư mục error
                self.current_file.rename(error_path)
                logger.info(f"Đã chuyển file lỗi đến: {error_path}")
        except Exception as e:
            logger.error(f"Lỗi khi xử lý file lỗi: {str(e)}")
    
    def send_notification(self, success=True):
        """
        Gửi thông báo về kết quả ETL (có thể mở rộng để gửi email, Slack, etc.)
        """
        if success:
            message = f"ETL Pipeline thành công. Đã xử lý {self.stats['rows_processed']} dòng dữ liệu."
            logger.info(message)
            # Ở đây có thể thêm code để gửi email, Slack notification, etc.
        else:
            message = "ETL Pipeline thất bại. Vui lòng kiểm tra log để biết chi tiết."
            logger.error(message)
            # Ở đây có thể thêm code để gửi cảnh báo
    
    def run_pipeline(self):
        """
        Chạy toàn bộ quy trình ETL pipeline
        """
        self.stats['start_time'] = datetime.now()
        self.stats['status'] = 'running'
        
        logger.info("Bắt đầu ETL Pipeline")
        
        try:
            # Bước Extract
            if not self.extract():
                self.stats['status'] = 'failed'
                self.handle_error()
                self.send_notification(False)
                return False
            
            # Bước Transform
            if not self.transform():
                self.stats['status'] = 'failed'
                self.handle_error()
                self.send_notification(False)
                return False
            
            # Bước Load
            if not self.load():
                self.stats['status'] = 'failed'
                self.handle_error()
                self.send_notification(False)
                return False
            
            # Lưu trữ file đã xử lý thành công
            self.archive_file()
            
            # Cập nhật thống kê
            self.stats['end_time'] = datetime.now()
            self.stats['duration'] = self.stats['end_time'] - self.stats['start_time']
            self.stats['status'] = 'completed'
            
            # Gửi thông báo thành công
            self.send_notification(True)
            
            logger.info(f"ETL Pipeline hoàn thành trong {self.stats['duration']}")
            return True
            
        except Exception as e:
            self.stats['status'] = 'failed'
            logger.error(f"Lỗi không mong đợi trong ETL Pipeline: {str(e)}")
            self.handle_error()
            self.send_notification(False)
            return False

def main():
    """
    Hàm chính để chạy ETL Pipeline
    """
    # Parse arguments
    parser = argparse.ArgumentParser(description='ETL Pipeline for CSV to PostgreSQL')
    parser.add_argument('--config', type=str, default='config.yaml', 
                        help='Path to configuration file (default: config.yaml)')
    parser.add_argument('--daemon', action='store_true', 
                        help='Run in daemon mode (continuous execution)')
    
    args = parser.parse_args()
    
    # Khởi tạo pipeline
    pipeline = ETLPipeline(args.config)
    
    if args.daemon:
        # Chế độ daemon - chạy liên tục
        logger.info("Khởi động ETL Pipeline ở chế độ daemon")
        poll_interval = pipeline.config['scheduler'].get('poll_interval', 60)
        
        while True:
            pipeline.run_pipeline()
            logger.info(f"Chờ {poll_interval} giây trước khi chạy tiếp...")
            time.sleep(poll_interval)
    else:
        # Chạy một lần
        pipeline.run_pipeline()

if __name__ == "__main__":
    main()