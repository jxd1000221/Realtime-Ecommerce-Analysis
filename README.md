# 实时电商用户行为分析平台

基于 **Kafka + Flink + Redis + Flask** 构建的实时数据处理平台，实现用户点击流模拟、实时热门商品 Top5 计算，并通过 WebSocket 推送至前端大屏展示。
![alt text](视图1-2.png)
## 技术栈

- **消息队列**：Kafka（数据接入）
- **流计算引擎**：Flink（PyFlink DataStream API）
- **结果缓存**：Redis（Hash 结构存储 Top5）
- **后端服务**：Flask + SocketIO（WebSocket 实时推送）
- **前端可视化**：ECharts（动态柱状图）
- **容器化**：Docker & Docker Compose（一键部署）

## 项目架构
数据模拟 (Python) → Kafka → Flink (滚动窗口 Top5) → Redis → Flask + WebSocket → 前端 ECharts

text

## 快速启动

### 前置要求

- Docker & Docker Compose（已安装）

### 运行步骤

1. **克隆项目**  
   ```bash
   git clone https://github.com/jxd1000221/realtime-ecommerce-analysis.git
   cd realtime-ecommerce-analysis
启动所有服务

bash
docker-compose up -d
该命令会自动启动 Kafka、Zookeeper、Flink JobManager/TaskManager、Redis、Flask 大屏服务。

查看大屏
打开浏览器访问 http://localhost:5000，即可看到实时更新的热门商品 Top5 柱状图。

数据模拟
数据生成器 scripts/mock_data.py 会自动运行（容器 ecommerce-producer 已启动），向 Kafka 写入模拟用户点击流数据。

停止服务

bash
docker-compose down
关键实现
数据模拟
Python 脚本均匀生成用户点击行为（用户ID、商品ID、行为类型、时间戳），写入 Kafka 的 user_behavior 主题，速率约 5 条/秒。

实时计算
PyFlink 消费 Kafka 数据，过滤点击事件，采用滚动窗口（10 秒）统计各商品点击量，实时计算 Top5，结果通过自定义 Sink 写入 Redis Hash 键 top5_ranking。

可视化大屏
Flask 后端定时从 Redis 读取最新 Top5 数据，通过 SocketIO WebSocket 推送至前端；前端使用 ECharts 动态绘制柱状图，每 5 秒自动刷新。

运行效果截图
![alt text](视图1-1.png)
![alt text](视图2-1.png)

目录结构
text
.
├── docker-compose.yml          # 服务编排
├── README.md                   # 项目说明
├── 视图1，2.png                # 运行截图
├── flink_job/
│   └── analysis.py             # Flink 作业（Top5 计算 + Redis Sink）
├── scripts/
│   └── mock_data.py            # 数据生成器（Python）
└── web_display/
    ├── Dockerfile
    ├── requirements.txt
    ├── app.py                  # Flask + SocketIO 后端
    └── templates/
        └── index.html          # 大屏前端页面