# 07 · 本地开发、云端联调与测试

## 1. 用户体验硬要求

本地源码 C#、Rider/VS/VS Code 正常运行和断点；不能为了中心化而要求开发者复制数据库、代理池、MQ、对象存储配置。使用已有 SSH/IDE 调试、dotnet watch、MSBuild 等，不自研 debugger、远程桌面或网络隧道产品。开发不要求启动 Platform。

| 模式 | 代码执行 | 数据/网络 | 用途 |
|---|---|---|---|
| local | 本地轻量 Host，F5 | fixture/mock 或授权测试源；SQLite/内存测试模式 | 单元、解析与 SDK 开发 |
| cloud-dev（核心） | 云端专用 Development Worker | 使用云端授权代理、session、transport、隔离测试 schema/配额 | 真正的端到端联调、IDE SSH/远程 attach |
| remote-transport（按需求） | 本地代码 | 云端受限传输网关返回响应 | 小响应解析方便；不能替代真实云端测试 |

local 模式不伪装成生产持久化验收。remote-transport 有响应回传、签名/凭据位置和延迟限制；只有真实需求且云端专用 Worker 无法满足时才实现该适配器，首版不要求另建开放代理网关。不要通过公网暴露任意 URL 转发或泄露云端凭据。

## 2. Cloud-dev 流程

```mermaid
sequenceDiagram
  participant IDE as 本地IDE
  participant CLI as Host CLI / SSH
  participant DEV as 云端DevWorker
  participant INF as 云端受控基础设施
  IDE->>CLI: 修改源代码 / build
  CLI->>DEV: 同步 DLL PDB deps manifest
  DEV->>DEV: staging 校验 / 加载 dev 版本
  IDE->>DEV: SSH attach debugger
  CLI->>DEV: invoke fixture or test input
  DEV->>INF: 真实授权请求与隔离数据提交
  DEV-->>IDE: 断点 / 日志 / 脱敏结果
```

`maguire dev --project . --remote <profile> --watch` 为拟议命令；配置只保存连接端点、开发身份引用、项目及调试参数，不保存明文生产秘密。优先复用 Rider SSH remote attach 或 VS Code Remote SSH，实际 IDE 调试按平台 PoC；CLI 做标准构建、同步、版本注册、启动/复用专用 Worker、调用与日志。不要承诺任意 IDE/OS 都可无配置一键断点。PDB 与源文件映射需可验证。

DevelopmentSession 拥有独立版本命名、测试数据命名空间、运行配额、TTL、操作身份及清理；不领取正式任务，不提交正式结果，不覆盖正式路由。可共享云端授权代理/网络设施与测试用 credentials，按租户/源额度计量；调试暂停不无限占用全局配额：有独立限额、deadline、租约策略，暂停超时取消或只执行隔离任务；不修改生产 lease 规则。临时数据保留/清理可查询。

## 3. Watch、调试、测试

监听源码/csproj/依赖变更，防抖及合并；依赖已恢复时增量 build；成功后拷贝到不可变版本目录并注册，失败显示原始编译诊断且旧版本保留。原生 .NET Hot Reload 仅用于 IDE 开发支持的编辑，不能把其结果当正式可复现版本。完整 DLL reload 处理结构变化、依赖变化；生产 hot deployment 用 06 协议。禁止服务端执行任意上传源码。

测试入口至少：`maguire test --spider catalog --operation price.query --input input.json`；离线 fixture、真实本地模拟源、云端授权联调。显示版本、输入、实际请求阶段/等待、脱敏头、状态码、解析结果、派生任务、结果/错误；大响应默认引用/限长，禁止全量日志。开发工具可以 CLI/API 完成，不强制先建设 Playground GUI。

D07：本地 F5 和远程 IDE 真实断点（保存截图/日志）；使用云端代理/会话，无本地配置数据库和代理池；修改方法、编译失败、增加依赖、重新执行；正式 Worker/数据不受影响。小插件依赖已恢复时改一方法到新版本可用 P95≤3s 为挑战，至少20轮报告编译、同步、装载、网络耗时分开；远端 RTT 与依赖 restore 不混入本地基准。真实环境无法运行标 NOT_RUN，不伪造调试证据。
