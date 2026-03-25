# flink_job/analysis.py
from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.connectors import FlinkKafkaConsumer
from pyflink.common.serialization import SimpleStringSchema
from pyflink.common.typeinfo import Types
from pyflink.common.time import Time
from pyflink.datastream.window import TumblingProcessingTimeWindows
from pyflink.datastream.functions import RichSinkFunction, AllWindowFunction
import json
import redis

# 1. 创建执行环境
env = StreamExecutionEnvironment.get_execution_environment()
env.set_parallelism(1)

# 2. Kafka 源
kafka_source = FlinkKafkaConsumer(
    'user_behavior',
    SimpleStringSchema(),
    {'bootstrap.servers': 'docker-kafka-1:9092', 'group.id': 'flink-redis-group'}
)
stream = env.add_source(kafka_source)

# 3. 解析 JSON
parsed = stream.map(lambda x: json.loads(x), output_type=Types.ROW_NAMED(
    ['user_id', 'product_id', 'action', 'timestamp'],
    [Types.STRING(), Types.STRING(), Types.STRING(), Types.LONG()]
))

# 4. 只保留点击事件
clicks = parsed.filter(lambda x: x['action'] == 'click')

# 5. 按商品统计点击量（滚动窗口 10 秒）
product_counts = clicks \
    .map(lambda x: (x['product_id'], 1)) \
    .key_by(lambda x: x[0]) \
    .window(TumblingProcessingTimeWindows.of(Time.seconds(10))) \
    .reduce(lambda a, b: (a[0], a[1] + b[1]))

# 6. 全窗口 Top5
class Top5WindowFunction(AllWindowFunction):
    def apply(self, window, values, out):
        sorted_vals = sorted(values, key=lambda x: -x[1])[:5]
        out.collect(('top5', window.get_end(), sorted_vals))

top5_stream = product_counts \
    .window_all(TumblingProcessingTimeWindows.of(Time.seconds(10))) \
    .apply(Top5WindowFunction(), output_type=Types.TUPLE([Types.STRING(), Types.LONG(), Types.LIST(Types.TUPLE([Types.STRING(), Types.LONG()]))]))

# 7. 自定义 Redis Sink
class RedisSink(RichSinkFunction):
    def __init__(self, host='docker-redis-1', port=6379):
        self.host = host
        self.port = port
        self.client = None

    def open(self, parameters):
        self.client = redis.Redis(host=self.host, port=self.port, decode_responses=True)

    def invoke(self, value, context):
        window_end = value[1]
        top5_list = value[2]
        key = 'top5_ranking'
        self.client.delete(key)
        for product_id, count in top5_list:
            self.client.hset(key, product_id, count)
        self.client.hset(key, 'update_time', window_end)

    def close(self):
        if self.client:
            self.client.close()

# 8. 添加 Sink 并执行
top5_stream.add_sink(RedisSink())
env.execute("Real-time Top5 Products with Redis")