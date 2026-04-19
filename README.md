# EVM链上数据索引系统 (Go)

一个面向 EVM 链的高性能索引服务，包含：

- 高并发区块扫描（批次 + worker pool）
- 交易与 Event 日志解析
- 断点续扫（本地状态快照）
- Reorg 检测与回滚
- 数据服务接口与幂等设计（`Idempotency-Key`）

上线参考清单见：`docs/go-live-checklist.md`。

## 快速启动

```bash
go run ./cmd/indexer
```

默认会连接公共以太坊 RPC：`https://ethereum-rpc.publicnode.com`。

## 配置加载规则

程序按以下优先级加载配置：

1. 默认值（内置）
2. `config/config.yaml`
3. 环境变量（最高优先级，覆盖 YAML）

也就是你可以用 `config.yaml` 管理大部分参数，再通过环境变量临时覆盖。
如需切换配置文件路径，可设置 `INDEXER_CONFIG_PATH`（例如 `config/prod.yaml`）。
项目已提供 `config/dev.yaml` 与 `config/prod.yaml` 两份模板。

## 使用 Makefile

```bash
make build
make test
make run
make run-dev
make run-prod
```

如果希望直接使用 `.env.example` 的环境变量启动（Windows PowerShell 场景）：

```bash
make run-env
```

- `make run-dev`：自动设置 `INDEXER_CONFIG_PATH=config/dev.yaml`
- `make run-prod`：自动设置 `INDEXER_CONFIG_PATH=config/prod.yaml`

## 本地依赖一键启动（Docker Compose）

项目已内置 `docker-compose.yml`，包含：

- PostgreSQL（`localhost:5432`）
- Zookeeper（`localhost:2181`）
- Kafka（`localhost:9092`）

启动与关闭：

```bash
make deps-up
make deps-down
```

## 推荐本地开发流程

1. 执行 `make deps-up` 启动 PostgreSQL/Kafka
2. 编辑 `config/config.yaml`（或复制 `.env.example` 并按需修改）
3. 先执行 `make test` 验证编译
4. 执行 `make run` / `make run-dev` / `make run-prod` / `make run-env` 启动服务

## 环境变量

- `INDEXER_CONFIG_PATH`：YAML 配置路径（默认 `config/config.yaml`）
- `INDEXER_RPC_ENDPOINT`：RPC 节点地址
- `INDEXER_WS_RPC_URL`：WebSocket RPC 地址（可选，启用 `newHeads` 订阅）
- `INDEXER_START_BLOCK`：起始扫描区块
- `INDEXER_BATCH_SIZE`：每批扫描区块数
- `INDEXER_CONCURRENCY`：区块并发抓取 worker 数
- `INDEXER_RECEIPT_PARALLEL`：单区块内 receipt 并发数
- `INDEXER_CONFIRMATIONS`：确认块数（防止扫描未最终确认区块）
- `INDEXER_POLL_INTERVAL`：轮询间隔（如 `3s`）
- `INDEXER_STORE_BACKEND`：`file` 或 `postgres`
- `INDEXER_STORE_PATH`：状态文件路径（默认 `data/indexer_state.json`）
- `INDEXER_POSTGRES_DSN`：PostgreSQL 连接串（`postgres` 后端必填）
- `INDEXER_HTTP_ADDR`：HTTP 监听地址（默认 `:8080`）
- `INDEXER_RPC_TIMEOUT`：RPC 请求超时（如 `15s`）
- `INDEXER_KAFKA_BROKERS`：Kafka brokers（逗号分隔，配置后启用发布）
- `INDEXER_KAFKA_TOPIC`：Kafka topic（默认 `evm.indexed.blocks`）

## 接口

- `GET /health`：健康检查
- `GET /v1/blocks/{number}`：查询区块及其交易/日志
- `GET /v1/tx/{hash}`：查询交易
- `GET /v1/events?address=...&topic0=...&from=...&to=...&limit=...`：查询事件
- `POST /v1/index/range`：触发区间补扫（支持幂等）

`POST /v1/index/range` 请求示例：

```json
{
  "start": 21000000,
  "end": 21000100
}
```

可选请求头：

```text
Idempotency-Key: replay-21000000-21000100
```

## 生产建议配置示例

```bash
INDEXER_STORE_BACKEND=postgres
INDEXER_POSTGRES_DSN=postgres://postgres:postgres@127.0.0.1:5432/indexer?sslmode=disable
INDEXER_WS_RPC_URL=wss://mainnet.infura.io/ws/v3/<key>
INDEXER_KAFKA_BROKERS=127.0.0.1:9092
INDEXER_KAFKA_TOPIC=evm.indexed.blocks
make run
```
