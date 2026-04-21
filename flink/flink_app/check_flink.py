# check_kafka.py
from pyflink.datastream import StreamExecutionEnvironment

def check():
    env = StreamExecutionEnvironment.get_execution_environment()
    print("--- Đang khởi tạo môi trường Flink nội bộ ---")
    # Thử in một dòng đơn giản
    ds = env.from_collection(["Kết nối Kafka sắp bắt đầu..."])
    ds.print()
    env.execute("Check_Flink")

if __name__ == '__main__':
    check()