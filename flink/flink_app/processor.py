from pyflink.table import EnvironmentSettings, StreamTableEnvironment

def start_job():
    # 1. Khởi tạo Table Environment
    settings = EnvironmentSettings.new_instance().in_streaming_mode().build()
    t_env = StreamTableEnvironment.create(environment_settings=settings)
    
    # Ép dùng python3
    t_env.get_config().set("pipeline.jars", "file:///opt/flink/lib/flink-sql-connector-kafka-3.2.0-1.19.jar")
    t_env.get_config().set("python.executable", "/usr/bin/python3")

    # 2. Định nghĩa bảng Kafka (Thay cho Source)
    # Đây là cách "né" lỗi NoSuchMethod cực kỳ hiệu quả
    t_env.execute_sql("""
        CREATE TABLE kafka_source (
            msg STRING
        ) WITH (
            'connector' = 'kafka',
            'topic' = 'sensor_data',
            'properties.bootstrap.servers' = 'kafka:9092',
            'properties.group.id' = 'luyen_sql_group',
            'scan.startup.mode' = 'latest-offset',
            'format' = 'raw'
        )
    """)

    # 3. In dữ liệu ra (Thay cho ds.print)
    print("🚀 Flink SQL 2.2.0 đang ngóng data từ Kafka...")
    t_env.execute_sql("SELECT * FROM kafka_source").print()

if __name__ == '__main__':
    start_job()