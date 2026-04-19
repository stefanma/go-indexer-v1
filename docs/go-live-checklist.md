# go-indexer-v1 上线检查清单

## 1) 上线前（T-7 ~ T-1）

- [ ] **版本冻结**：确认本次发布分支已冻结，避免临时高风险改动。
- [ ] **配置确认**：`config/prod.yaml` 与生产环境变量一致，特别是：
  - `rpc_endpoint`
  - `ws_rpc_url`
  - `store_backend=postgres`
  - `postgres_dsn`
  - `kafka_brokers`
  - `kafka_topic`
  - `confirmations`
- [ ] **配置优先级确认**：明确是否使用 `INDEXER_CONFIG_PATH`，并检查环境变量是否覆盖了 YAML 关键项。
- [ ] **密钥与敏感信息**：RPC Key、DB 密码、Kafka 凭据不写入仓库，使用安全注入方式（CI secret / K8s secret / Vault）。
- [ ] **数据库连通性**：生产 PostgreSQL 可连通，索引服务账号具备建表与读写权限。
- [ ] **Kafka 连通性**：生产 Kafka broker/topic 可写，ACL 权限与保留策略已确认。
- [ ] **容量评估**：估算目标链数据量、写入 QPS、磁盘增长速率与 retention 策略。
- [ ] **回溯策略**：确认 `start_block` 与历史补扫范围，避免上线后遗漏历史区块。
- [ ] **Reorg 策略确认**：`confirmations` 依据目标链稳定性设置（主网建议更保守）。
- [ ] **健康探针准备**：`/health` 已接入部署探针（liveness/readiness）。
- [ ] **构建校验**：执行 `make test`、`make build`，产物可运行。
- [ ] **灰度方案**：定义灰度比例/单实例先行策略，预设回滚条件。

## 2) 预发演练（T-1）

- [ ] **依赖服务演练**：在预发环境联通 PostgreSQL、Kafka、RPC、WS。
- [ ] **端到端链路演练**：
  - 扫块 -> 入库 -> API 查询
  - Kafka 发布消息可被消费
- [ ] **断点续扫验证**：重启服务后 checkpoint 生效且可继续扫描。
- [ ] **Reorg 回滚验证**：模拟分叉后可回滚并重建 canonical 数据。
- [ ] **幂等接口验证**：`POST /v1/index/range` 使用相同 `Idempotency-Key` 行为正确。
- [ ] **错误告警演练**：模拟 RPC 超时、DB 不可用、Kafka 不可用，确认告警触发。

## 3) 发布窗口（T0）

- [ ] **发布公告**：通知相关方上线窗口、影响范围、回滚负责人。
- [ ] **先启动依赖**：确认 PostgreSQL / Kafka / 网络策略已就绪。
- [ ] **部署服务**：加载生产配置，启动 `go-indexer-v1`。
- [ ] **启动即检**：
  - `/health` 返回 200
  - 日志中无持续错误（RPC/DB/Kafka）
  - checkpoint 正常推进
- [ ] **业务抽检**：
  - 抽查最近区块数据是否落库
  - 抽查几笔交易与事件日志 API 返回
  - 抽查 Kafka 主题消息是否持续产出

## 4) 发布后观察（T+0 ~ T+1d）

- [ ] **监控观察**（至少 1-2 小时）：
  - 扫描延迟（链头高度 - 本地高度）
  - RPC 错误率与超时率
  - DB 写入延迟与连接池
  - Kafka publish 失败率
- [ ] **资源观察**：
  - CPU / 内存
  - PostgreSQL 磁盘与索引增长
  - Kafka topic 积压
- [ ] **数据一致性抽样**：对比链上与库内样本（区块哈希、tx 数、事件数）。
- [ ] **告警阈值微调**：根据真实流量调整阈值，减少误报漏报。

## 5) 回滚预案（必须预先确认）

- [ ] **回滚触发条件明确**（例如持续高错误率、数据错写、扫描滞后不可恢复）。
- [ ] **回滚步骤文档化**：
  - 回滚到上一个稳定版本
  - 恢复上一个稳定配置
  - 必要时从 checkpoint 或指定区块重扫
- [ ] **数据修复方案**：
  - 明确是否执行 `RollbackFrom` 对应的数据回退
  - 明确回退后重扫区间
- [ ] **负责人和沟通链路**：技术负责人、DBA、运维、业务通知人已明确。

## 6) 建议的上线门禁（可放 CI）

- [ ] `go test ./...` 必须通过
- [ ] 配置文件 schema 校验通过（至少做关键字段非空校验）
- [ ] 生产配置与 `.env.example` 字段对齐检查通过
- [ ] 镜像/制品版本号可追溯（commit SHA / tag）

## 7) 快速执行命令（参考）

```bash
make test
make build
make run-prod
```

> 说明：`run-prod` 依赖 `INDEXER_CONFIG_PATH=config/prod.yaml`，实际生产建议由部署系统注入配置与环境变量，而非手工运行。
