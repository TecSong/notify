# API 通知系统 (Go + Redis Streams)

该项目提供统一的 HTTP API，用于将内部系统的通知请求异步投递到外部 HTTP 端点，并由 worker 保证尽可能可靠地送达。

## 技术选型

- Go：并发性能稳定、部署简单，适合高并发 I/O 投递场景。
- Redis Streams + Consumer Group：轻量队列，支持 ACK、消费组与 backlog 观测，适合第一版快速落地。
- PostgreSQL：可靠持久化，支持幂等校验与状态查询。
- JWT RS256：内部服务只需校验签名与 claims，公钥分发简单、安全性高。

## 设计要点

- 统一 API 接入：业务系统只需提交目标地址与请求内容。
- 异步投递：API 仅负责入库与入队，worker 异步发起外部 HTTP 请求。
- 幂等控制：`idempotency_key` 作为唯一索引，避免重复入队。
- 失败重试：指数退避 + jitter，写回队列前记录 `next_retry_at`。
- 背压控制：基于 Streams backlog（`pending + lag`）超过阈值时返回 429。
- 状态查询：提供 `GET /notify/{id}` 查询投递结果与重试信息。

## 接口说明

- `POST /notify` (JWT required)
  - Body:
    - `target_url` (string, required)
    - `method` (string, default POST)
    - `headers` (object, optional)
    - `body` (json, optional)
    - `timeout_ms` (int, optional)
    - `max_retries` (int, optional)
    - `idempotency_key` (string, optional)
  - Response: `{ "request_id": "...", "status": "pending" }`

- `GET /notify/{id}` (JWT required)
  - Response: status, attempts, last_error, timestamps

## 示例

```bash
curl -X POST "http://localhost:8080/notify" \
  -H "Authorization: Bearer <JWT>" \
  -H "Content-Type: application/json" \
  -d '{
    "target_url": "https://example.com/webhook",
    "method": "POST",
    "headers": {"X-Trace": "demo"},
    "body": {"order_id": "123"},
    "idempotency_key": "order-123"
  }'
```

```bash
curl -X GET "http://localhost:8080/notify/<request_id>" \
  -H "Authorization: Bearer <JWT>"
```

## 背压

设置 `QUEUE_MAX_BACKLOG` 即可启用背压。API 会读取 Redis Streams 的 `pending + lag`，超过阈值时返回 `429`。

## 环境变量

- `DATABASE_URL` (required)
- `REDIS_URL` (required)
- `JWT_PUBLIC_KEY` (required, RS256 PEM)
- `JWT_ISSUER` (optional)
- `JWT_AUDIENCE` (optional)
- `HTTP_ADDR` (default `:8080`)

- `QUEUE_STREAM` (default `notify_stream`)
- `QUEUE_GROUP` (default `notify_group`)
- `QUEUE_CONSUMER` (default `notify_consumer`)
- `QUEUE_MAX_BACKLOG` (default `0`, disabled)
- `QUEUE_READ_COUNT` (default `1`)

- `REQUEST_TIMEOUT_DEFAULT_MS` (default `5000`)
- `MAX_RETRIES_DEFAULT` (default `3`)

- `WORKER_CONCURRENCY` (default `4`)
- `WORKER_READ_BLOCK_MS` (default `5000`)
- `RETRY_SWEEP_INTERVAL_MS` (default `1000`)
- `RETRY_SWEEP_BATCH` (default `100`)
- `RETRY_BASE_DELAY_MS` (default `500`)
- `RETRY_MAX_DELAY_MS` (default `30000`)

## 运行

```bash
go run ./cmd/api
```

```bash
go run ./cmd/worker
```

## 数据库结构

数据库结构见 `schema.sql`。
