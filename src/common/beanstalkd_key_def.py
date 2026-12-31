"""Beanstalkd 业务队列定义：命名连接、任务名及业务入队限制。

生产者与消费者按同一连接名选取队列，避免路由或消息协议不一致。
每个连接的主机、端口和 Tube 由配置文件 `BEANSTALKD_<连接名>_HOST/PORT/TUBE`
提供并在启动时校验，代码不写死 Tube；此处不创建队列客户端。
"""

# 告警队列的连接名，对应 BEANSTALKD_ALARM_*；自动异常和手动告警共用，
# 告警 Worker 消费同一连接。不接受外部请求指定队列。
ALARM_QUEUE = "alarm"
# 告警任务的消息协议标识；生产者写入，消费者校验。
ALARM_TASK_NAME = "alarm.feishu"
# 单次入队总预算，单位秒，包含等待并发名额、连接、写入和关闭。
# 超时只记录本地失败，不盲目重发结果不明的消息。
ALARM_ENQUEUE_TIMEOUT_SECONDS = 3
# 每个进程共享告警工具最多并发入队的条数；排队等待计入总预算。
ALARM_ENQUEUE_CONCURRENCY = 4
