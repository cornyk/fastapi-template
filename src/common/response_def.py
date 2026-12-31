"""项目响应码与对外消息；0 表示成功，负数表示失败，消息保持英文。"""

# 请求成功。
RESPCODE_SUCCESS = 0
RESPMSG_SUCCESS = "success"

# 未预期的内部错误，对外不暴露底层异常。
RESPCODE_INTERNAL_ERROR = -1000
RESPMSG_INTERNAL_ERROR = "Internal server error"

# 请求参数格式或取值不符合接口约定。
RESPCODE_INVALID_REQUEST = -1001
RESPMSG_INVALID_REQUEST = "Invalid request parameters"

# 请求的资源不存在或不可见。
RESPCODE_NOT_FOUND = -1002
RESPMSG_NOT_FOUND = "Resource not found"

# 当前资源状态与操作要求冲突。
RESPCODE_CONFLICT = -1003
RESPMSG_CONFLICT = "Resource state conflict"

# 请求频率超过限制。
RESPCODE_RATE_LIMITED = -1004
RESPMSG_RATE_LIMITED = "Too many requests"

# 必要依赖暂时不可用，当前操作无法完成。
RESPCODE_SERVICE_UNAVAILABLE = -1005
RESPMSG_SERVICE_UNAVAILABLE = "Service temporarily unavailable"

# 未提供有效的认证凭据。
RESPCODE_UNAUTHENTICATED = -2001
RESPMSG_UNAUTHENTICATED = "Authentication required"

# 会话已过期、已撤销或校验无效。
RESPCODE_SESSION_EXPIRED = -2002
RESPMSG_SESSION_EXPIRED = "Session expired or invalid"

# 已认证，但无权执行当前操作。
RESPCODE_FORBIDDEN = -2003
RESPMSG_FORBIDDEN = "Permission denied"

# 告警明确未送达或被限流；供诊断分类，当前消费者记录后丢弃。
RESPCODE_ALARM_RETRYABLE = -3001
RESPMSG_ALARM_RETRYABLE = "Alarm delivery temporarily unavailable"

# 飞书明确拒绝消息，需要修正配置或内容后人工处理埋藏任务。
RESPCODE_ALARM_REJECTED = -3002
RESPMSG_ALARM_REJECTED = "Alarm delivery rejected"

# 已发送但无法确认结果；不自动重试，避免把未知结果当作未送达。
RESPCODE_ALARM_UNKNOWN = -3003
RESPMSG_ALARM_UNKNOWN = "Alarm delivery outcome unknown"
