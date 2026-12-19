# 09 · Operation API、临时查询与业务集成

## 1. 统一运行入口

外部系统可不安装 Platform，直接通过 Host REST/gRPC/SDK 调用采集能力。Spider 不写 Controller；只显式标记可公开 Operation、输入输出契约与授权范围。临时查询、计划和批量 Run 使用同一版本固定、Task、Attempt、RequestExecutor、配额及交付；不是两个爬虫引擎。Invocation 是可查询调用/关联记录，映射 Run/Task，不能维护独立成功真相。单条请求可等待结果，等待超时不等同取消业务任务。

| API | 语义 |
|---|---|
| POST/GET /v1/spiders | 注册已验证 artifact、查询版本能力 |
| POST /v1/spiders/{id}/versions/{version}/activate /drain /unload | 异步版本控制，查询 operation |
| GET /v1/spiders/{id}/operations | 查询公开能力及 schema、有效版本 |
| POST /v1/spiders/{id}/operations/{operation}/invoke | 校验输入、权限、idempotency，提交一次 invocation；可选有界等待 |
| GET /v1/invocations/{id} | 调用、Run、Task、结果与错误 |
| POST /v1/runs | 版本、输入模式、计划、并发预算、业务键 |
| POST /v1/runs/{id}/tasks | 批量/流式动态输入，逐批确认、seal |
| GET /v1/runs/{id}/tasks /results /progress /events | 分页、过滤、SSE cursor、结果引用 |
| GET /v1/tasks/{id}/attempts | 历次尝试、错误类别、节点、耗时、重试时间 |
| POST /v1/tasks/{id}/replay | 有权限的重放，保留历史 |
| POST /v1/runs/{id}/pause /resume /cancel | durable revision 与异步屏障 |
| GET/PATCH /v1/resource-policies/{scope}/{id} | 动态资源控制，见08 |

其余计划、订阅、节点、分区、健康接口见总体§13；不删除。版本默认路由在接收时固定 hash；所有外部 ID 使用字符串、时间 UTC，分页 keyset cursor、ProblemDetails、幂等键（同 key 不同 body 拒绝）、权限过滤。BusinessKey（SKU/订单号/客户业务 ID）支持按租户、来源、Run、Operation、状态查询，不默认作为全局唯一键。

```http
POST /v1/spiders/catalog/operations/price.query/invoke
Idempotency-Key: demo-001
Content-Type: application/json
```
```json
{"input":{"sku":"123"},"businessKey":"sku-123","waitTimeoutMs":5000}
```

已持久化接收且等待内成功返回200与结果；未完成返回202、invocationId、runId、状态及查询地址；未接收/校验失败返回明确错误；HTTP 断开不自动取消已接收任务。结果较大返回授权引用。真实同步 SLA 不承诺5秒必完成，等待上限由服务配置。调用结果与事件 delivery 分开，Webhook/MQ 可重发，消费者幂等。

## 2. 数据交付与租户

统一结果 schema、业务关联、数据时效、版本；支持通用结果查询/导出、同库或 Outbox 外部 sink；业务不读取框架内部表、不抓日志推算状态。不同客户共享 Spider 代码和 Worker 基础设施，但权限、授权、会话、数据、配额隔离。跨客户等价采集合并仅作为实验：同授权、同表示、同区域/价格口径、同数据时效才可合并，默认不跨租户去重；不做计费平台、无代码编辑器、任意代码 API。若验证收益再 ADR，不为了中心化创造共享错误。

D09：独立 Python/Java/HTTP 客户端不安装 Platform，通过 API 查询能力、调用单条、批量提交、查询 SKU 与 Attempt、暂停恢复、失败重放、订阅；在超时后查询结果；同幂等键无重复业务副作用；客户端断连后任务仍可追踪；不同租户查询拒绝；无直接 DB/日志绕过 API。


审查补充：跨租户物理请求合并不纳入默认实现，只有未来所有者明确批准并证明数据授权、表示、时效、幂等与独立交付完全等价才可 ADR；作用域内精确去重仍必做。

## 3. 凭据管理、严格信封与导出语义（设计补充）

- **租户密钥托管与保留回调引用**：提供 `PUT /v1/secrets/{secretRef}` 将长期凭据写入加密 Vault（`runtime.tenant_secret`），业务接口仅接受 `secretRef` 并校验与数据源绑定一致；平台 Webhook 的保留引用（如 `platform-webhook-signing`、`platform-webhook*`、`platform:*`）与缺省签名密钥均须先通过可信回调 Origin 精确校验（协议 + IDN 主机 + 端口 + 规范化路径相等，无 Query/Fragment/UserInfo），未配置可信 Origin 时 fail-closed。
- **动态策略规范键**：`GET/PATCH /v1/resource-policies/{scope}/{id}` 严格执行 `08-CONCURRENCY-OPTIONS.md` §4.4 规范键语法与租户/管理员权限校验，拒绝无法匹配的别名。
- **严格 JSON 请求信封与错误契约**：写接口在 DTO 绑定前递归校验原始 JSON（拒绝顶层及任意嵌套对象中的大小写重复键，返回 `400`）；超出请求体上限统一返回 `413 Payload Too Large` RFC 7807 `ProblemDetails`（零副作用）；零字节必填请求体应统一明确错误语义并与允许空体的控制端点区分。
- **结果导出契约**：CSV 导出须对公式前缀字符执行防注入转义；基于 keyset 游标的流式导出需向调用方明确不承诺导出期间的全表事务快照一致性。
