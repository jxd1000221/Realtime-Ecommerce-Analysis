# scripts/mock_data.py
import json
import random
import time
from datetime import datetime
from kafka import KafkaProducer

# Kafka 配置
producer = KafkaProducer(
    bootstrap_servers=['localhost:9092'],
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

# 模拟数据范围
user_ids = list(range(1, 1001))
product_ids = list(range(1, 501))
actions = ['click', 'add_to_cart', 'purchase']

print("开始生成用户行为数据...")
while True:
    event = {
        'user_id': random.choice(user_ids),
        'product_id': random.choice(product_ids),
        'action': random.choice(actions),
        'timestamp': int(time.time() * 1000),
        'date': datetime.now().strftime('%Y-%m-%d %H:%M:%S')
    }
    producer.send('user_behavior', event)
    print(f"Sent: {event}")
    time.sleep(random.uniform(0.1, 0.5))  # 约 3-5 条/秒