# 06 · 插件装载、热部署与卸载

## 1. 边界与选型

保持既定的 30 Framework + 6 Platform 工程。插件实现置于 `Maguire.Hosting/Plugins/{Discovery,Packaging,Registry,Loading,Lifecycle,Development}`；Abstractions 定义 IPluginLoader/IPluginRegistry，Runtime 依端口取得固定版本执行句柄，SDK/Generators 负责业务注册。Hosting 现有组合根负责具体实现，禁止 Runtime 引用 Hosting。单独 Maguire.Plugins.csproj 不是本版必须项；以后确有独立依赖/发布理由才 ADR。插件版本及活动状态持久化到 runtime schema；节点加载缓存不成为第二权威。

| 方案 | 能力 | 代价/门禁 |
|---|---|---|
| 原生 collectible ALC + AssemblyDependencyResolver | .NET 底层隔离、装载、协作卸载 | 需实现依赖解析、生命周期；对照基线 |
| Natasha Domain / DynamicLoad | 项目报告提供域/插件管理、热拔插；另有 Roslyn 编译 | 优先验证真实 DLL 装载、依赖、net11、卸载；不要强制动态源码编译 |
| McMaster.NETCore.Plugins | DLL 插件装载封装 | 候选对照，验证版本/维护/卸载 |
| MSBuild/dotnet watch | 标准工程增量构建/部分热更新 | 编译工具，不是加载器 |
| 独立受限进程 | 强故障隔离、可强制退出 | IPC/复制成本；不默认每请求或每插件进程 |

已核实公开资料：[Natasha](https://github.com/dotnetcore/Natasha)、[NuGet Domain](https://www.nuget.org/packages/DotNetCore.Natasha.Domain)、[McMaster](https://github.com/natemcmaster/DotNetCorePlugins)、[ALC 卸载](https://learn.microsoft.com/dotnet/standard/assembly/unloadability)。未实际运行 .NET 11 及上述候选，不预宣胜者。MSBuild 是默认编译路径。PoC 先用原生 ALC 完成契约，同时 Natasha 优先候选、McMaster 对照；选维护成本/正确性/内存表现最优的一个正式加载器，不永久维护三套。Natasha 仅通过 ADR 后加入白名单；动态源码编译非生产能力。

## 2. 生命周期及多节点

```mermaid
stateDiagram-v2
  [*] --> Discovered
  Discovered --> Validated
  Validated --> Loaded
  Loaded --> Active
  Active --> Draining
  Draining --> Unloading
  Unloading --> Unloaded
  Unloading --> UnloadFailed
  UnloadFailed --> Unloading
```

另有 ValidationFailed、LoadFailed、Frozen 状态/原因，状态变化可查询。正式新版本装载与自检成功且有可调度 Worker 后才可原子切换默认路由；Run 固定 package hash、operation ID/schema，不被最新版本悄然替换。加载成功不等于激活成功；集群 registry 记录所需 artifact、节点可用版本与 revision，Worker 领取前核验，不具备版本则等待/重新路由，不用另一版本执行。分布式操作返回 Accepted/operation ID，达到规定节点屏障才报生效。

排空策略：停止旧版本接受新 Invocation/Run/新种子输入，已经接受的输入与旧 Run 必要派生任务继续正常执行。默认 Graceful Drain；禁止中途丢弃必要子任务并标成功。Freeze 停止新 claim、保存待执行状态、等待在途完成或围栏释放，包保留以恢复；Cancel 显式取消并审计；持续 Run 由业务定义检查点、封存或取消，不承诺自然结束。新旧并存是默认，另支持 operator 选择独占切换（先完成/冻结/取消旧 Run，才启用新版本），适用于互斥资源；不默认让新版无限等待。

回滚只影响新请求路由；旧 Run 固定旧版本，不能将不兼容状态无声迁移。卸载内存与删除磁盘 artifact 分离；存在暂停、延迟、重试或引用任务时必须保留可恢复包。卸载前停止新借用、清理注册与 DI scope、事件/Timer/background task、响应 owner、native handle；ALC.Unload 仅发起协作回收，用 WeakReference/诊断验证，不能靠强制 GC 循环掩盖泄漏。无法回收时标 UnloadFailed，隔离该版本，必要时 drain/滚动重启专用 Worker。ALC 不是安全沙箱。

## 3. PoC / D06

100 个测试插件（同名依赖冲突）、1000 次逐次装载/卸载循环，检查 weak ref、managed heap/RSS 趋势、文件句柄、线程、正确性；故意保留宿主强引用应检测失败；PDB 能绑定断点；多版本并发执行、暂停后重启并恢复原版本。报告装载时间、分配、维护代码量、失败原因；必须真实运行，不把 GC 后 RSS 未立即下降直接等同泄漏。生产强制版本切换前做金样本测试，失败保持旧版可用。
