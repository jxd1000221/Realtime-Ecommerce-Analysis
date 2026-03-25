from flask import Flask, render_template
from flask_socketio import SocketIO, emit
import redis
import threading
import time

app = Flask(__name__)
socketio = SocketIO(app)
redis_client = redis.Redis(host='docker-redis-1', port=6379, decode_responses=True)

def fetch_and_push():
    while True:
        # 从 Redis 获取热门商品 Top5
        top5_data = redis_client.hgetall('top5_ranking')
        update_time = top5_data.pop('update_time', '')
        # 转为列表并按点击量降序排序
        items = sorted([(k, int(v)) for k, v in top5_data.items()], key=lambda x: -x[1])
        data = {
            'top5': items[:5],
            'time': time.strftime('%H:%M:%S'),
            'update_time': update_time
        }
        socketio.emit('update', data)
        time.sleep(5)

@socketio.on('connect')
def handle_connect():
    threading.Thread(target=fetch_and_push, daemon=True).start()
    emit('connected', {'data': 'Connected'})

@app.route('/')
def index():
    return render_template('index.html')

if __name__ == '__main__':
    socketio.run(app, host='0.0.0.0', port=5000)