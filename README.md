# dsh-subagent-queue

DSH（DeepSeek Harness）的**子代理并发排队闸门**插件。

DSH 的子代理上限是硬闸：超过 `maxActiveSubagents` 时新建 activation 直接抛
`subagent limit reached (active child limit: N)`（`ACTIVATION_LIMIT_REACHED`），
服务端明确**不排队**。于是出现两类实际损失：

- 一次并发开太多 → **整批失败**（没有部分成功，也不重试）；
- 上层只能靠"少开一点"的经验值降低并发，机器与机器之间上限还不同（同一台机器
  换 profile / 换宿主版本也可能变）。

本插件把"排队"搬到**工具 dispatch 阶段**（`tools/execute` 拦截缝）：委派调用在闸门处
**等待**而不是失败；名额按 `subagent/start` / `subagent/end` 生命周期事件归还；
`workflow` 这类一次扇出多个子代理的工具按**独占**处理。

> 注：`workflow` 与 `ralph` 工具自 DSH **0.3.0-rc.4** 起已被移除（见 0.4.0 安装包内升级指南 `v0.3.0-rc.3/workflow-ralph-removal`）。`workflowTools` / `workflowConcurrency` 配置与独占逻辑**保留**，只为兼容仍在使用旧版 DSH、宿主还提供 `workflow` 工具的部署；在 0.4.x 上这些选项没有对象，状态里的 `workflow` 计数恒为 0。

> **为什么不是 `tools/pre-execute`**（0.1.3 修正）：宿主 agent loop 的并行调度器是单车道——
> 它先 `await startCall`（内含 `await prepare` = pre-execute），再 `await commitReady`
> （才发 `tools/post-execute`/`tools/result`）。在 pre-execute 排队会阻塞 `prepare`，让
> **同批**已放行调用的结果永远提交不了（而结果正是名额释放信号）→ 整批自锁到超时。
> `tools/execute` 在 dispatch 阶段（`startCall` 只创建 dispatch promise、不 await），
> 在此排队不会阻塞 prepare/commit 循环。

## 它如何工作

```
模型调用 subagent / subagent_fork / workflow
        │
        ▼
tools/execute ──► 排队闸门（capacity 名额，FIFO）
        │                    │
        │ 有名额              │ 无名额 → 等待（可被取消 / 超时）
        ▼                    ▼
    放行工具调用         tools/result（调用结束）或 subagent/end（子代理结束）
        │                    │
        ▼                    ▼
subagent/start … subagent/end  归还名额 → 放行下一个等待者
```

计数口径（三者相加视为已占用）：

| 计数 | 来源 | 作用 |
|---|---|---|
| `activeChildren` | `subagent/start` / `subagent/end` | 真实在线子代理数（真正的容量消耗者） |
| `pending` | 已放行、尚未收到 `tools/result` 的委派调用 | 防止并发的放行抢同一个名额 |
| `graceHolds` | 工具结束后保留 `graceMs` | 给迟到的 `subagent/start` 事件留时间，避免瞬时超额 |

`workflow` 例外（仅旧版 DSH 仍有 workflow 工具时）：它会一次扇出多个子代理，无法从外部按槽计数，因此按
`workflowConcurrency`（默认 1）**独占**——运行期间不再放行任何其它委派。

### 唤醒 inactive 团队成员（0.2.0 起）

给 inactive 的队友或 continuable 子代理发 `send_message` 会让宿主冷恢复它、消耗同一棵树的子代理名额。
现行 DSH（0.3.0-rc.2 源码实测）里这条路径仍是标准 `send_message` 工具 → `tools/execute` → `subagents.sendMessage`，
所以能在这里排队。插件在 `resumeTools`（默认 `['send_message']`）命中时，用宿主公开的 `subagents`
服务做三件事：`resolveName(sender, args.agent, signal)` 解出目标 → `rootOf(sender)` 找树根 →
`listDescendants(root.id)` 读目标的真实 `activity`。

- **目标是 `inactive` 的后代**：按单槽 `delegate` 申请名额，与 `subagent`／`subagent_fork` 共用同一个
  FIFO 队列、容量、`nestedPolicy` 与超时规则；正在运行的目标与无法确认的目标不排队。
- **目标正在运行（`running`）或目标是根代理**：直接放行，不占新名额、也不推迟对运行中成员的 steer。
- **服务读不到、名字解析失败、目标不在列表里**：fail-open 直通，由 `send_message` 自己返回成功或原始错误。

### 嵌套委派与死锁防护

子代理自己也能委派（Host `maxDepth > 1` 时）。这类**嵌套委派不排队**：
`nestedPolicy: deny`（默认）下，池满时立即拒绝并给出理由——因为祖先可能正占着名额
等这个子代理结束，若子代理再排队等名额，两者互等＝死锁。有空位时嵌套委派直接占用
（`tryAcquire`，绝不入队）。若你确知自己的编排不会形成互等（例如父级用
`delivery: 'caller'` 且不等待），可设 `nestedPolicy: queue` 恢复排队语义。

### 容量从哪来

优先级：`config.capacity` > `subagents` 服务的实时 `maxActiveSubagents`
（`ctx.get('subagents').config.maxActiveSubagents`，用户可在「插件 → 子智能体」
页面修改）> `config.fallbackCapacity`（默认 8，DSH 的默认值）。
每次放行前、以及每次调用 `subagent_queue_status` 时都会重读；插件 apply 后 1.5 秒还会延迟
重读一次——**改上限不需要重启插件**。启动早期若宿主服务尚未就绪会先回落 fallback，稍后自动校正。

> 注意：容量是"每棵 activation 树"的服务端语义，本插件按**宿主全局**保守计数
> （同一时刻所有会话合计不超过名额）。单会话场景完全等价；多会话并行时偏保守。

### 失效姿态：fail-open

排队机制自身出任何问题（读配置异常、监听器异常、调度器已释放）都**只记日志并放行**，
绝不阻塞正常工具调用。`next()` 严格只调用一次（判定整段在 try 内、放行在 try 外）。

## 安装

> DSH 版本兼容：`engines.dsh` 声明 `>=0.2.0-rc.2 <0.5.0`，`peerDependencies` 的 `@deepseek-ai/dsh-tools` 同步声明为 `^0.2.0-rc.2 || ^0.3.0-rc.1 || ^0.4.0-rc.2`，两者都覆盖 0.2、0.3、0.4 三条宿主线（2026-12-29 补 peer 范围）。

### 方式 A：从 npm 安装（推荐）

```bash
# 桌面端形态 = desktop；CLI 形态（无 DSH_PROFILE）为 web
dsh plugin --profile desktop add @caesarloo/dsh-subagent-queue
```

`plugin add` 会把包加入 profile 的 `dsh.dependencies` 与 `dsh.profile.bundles`，本包的
`cordis.patch.yml` 随之生效。实测桌面端安装后**热生效**（无需重启）；即便需要重启，
bundle 已在 profile 中，重启后照常加载。

### 方式 B：本地源码安装（开发调试用）

```bash
cd <插件目录>
pnpm install && pnpm run build
dsh plugin --profile desktop add <插件目录绝对路径>
```

> 本地安装用于开发调试，改动源码后需重新 build 并重启宿主；正式使用建议方式 A。

### 方式 C：profile patch 直接 insert（指到包名或构建产物）

```yaml
- insert:
    - id: tool-subagent-queue
      name: '@caesarloo/dsh-subagent-queue'   # 或 '<插件目录>/dist/index.js'
      config:
        fallbackCapacity: 8
```

patch 层的 `config` 热生效；插件**代码**改动不会热重载，需要重启宿主。

## 配置

| 键 | 默认 | 说明 |
|---|---|---|
| `enabled` | `true` | 总开关；false 时委派全部直通 |
| `capacity` | `0` | 0 = 自动读 `subagents.maxActiveSubagents` |
| `fallbackCapacity` | `8` | 自动读取失败时的保守名额 |
| `watchTools` | `[subagent, subagent_fork]` | 按单槽排队处理的工具名 |
| `resumeTools` | `[send_message]` | 可能冷恢复 inactive 子代理的工具名；只在目标确认为 inactive 后代时按单槽排队（空数组关闭） |
| `workflowTools` | `[workflow]` | 按独占处理的工具名（仅旧版 DSH 的 workflow 工具；0.4.x 上无对象） |
| `workflowConcurrency` | `1` | 允许同时运行的 workflow 数（仅旧版 DSH） |
| `nestedPolicy` | `deny` | 嵌套委派（depth>0）无空位时：`deny` 立即拒绝不排队（防死锁）／`queue` 照常排队（有死锁风险） |
| `queueTimeoutMs` | `600000` | 排队超时（0 = 不超时），默认 10 分钟 |
| `onTimeout` | `deny` | 超时策略：`deny` 拒绝 / `allow` 放行（可能超额） |
| `graceMs` | `3000` | 工具结束后的容量保留时间 |
| `pendingTtlMs` | `300000` | pending 兜底释放（结束信号丢失时防永久占槽），默认 5 分钟 |
| `stuckChildWarnMs` | `1800000` | 活跃子代理超时告警阈值（疑似僵尸占槽） |
| `childStaleTtlMs` | `21600000` | 活跃子代理强制回收 TTL（默认 6 小时，丢失 `end` 事件时释放名额） |
| `monitorIntervalMs` | `30000` | 巡检间隔（0 = 关闭） |
| `registerStatusTool` | `true` | 注册 `subagent_queue_status` 工具 |

## 状态工具

模型可调用 `subagent_queue_status`，返回：

```
capacity=8(subagents.config) active=2 pending=0 workflow=0 queued=1 over=0
```

每次调用都会先重读宿主 `subagents` 服务的 `maxActiveSubagents`，不会停留在启动时的 fallback 值；
插件启动后 1.5 秒还会延迟重读一次（覆盖「未发起委派就直接查状态」的场景）。

`over = max(0, active - capacity)`：大于 0 说明有**未经本插件放行**的 spawn。0.2.0 起模型工具的
`send_message` 唤醒已覆盖；仍出现的话检查非工具通道（浏览器／Remote 直接唤醒）或生命周期漏配对，
见「已知边界」第 8 条。

以及完整快照（队列成员、等待时长、活跃子代理运行时长、累计计数、最近 60 条事件）。

## 已知边界

1. **排队期间工具调用显示为运行中**：这是设计（等价于"等子代理完成"）。默认 10 分钟
   超时兜底，可按需调整；超时以工具错误返回可读原因。
2. **计数是近似而不是服务端计数**：`subagent/start` 事件与工具调用结束之间存在毫秒级
   窗口，用 `graceMs` 保守补偿；`pending` 与 `activeChildren` 对同一子代理存在**双计窗口**，
   因此有效并发可能略低于 `capacity`（不会高于）；最终兜底仍是服务端硬闸。
3. **workflow 只能粗粒度独占**（仅旧版 DSH 的 workflow 工具）：脚本内部的并发由脚本自身决定，插件无法按子代理槽拆解。
4. **嵌套委派默认直接拒绝而非等待**：`nestedPolicy: deny` 下，多级委派在池满时立即失败并说明原因——这是有意的死锁防护，不是缺陷；确知无互等时可设 `queue`。
5. **外部 provider 的子代理**同样会发 `subagent/start|end`，纳入计数；若某后端不发
   生命周期事件，只能按 `pending`（工具调用期间）计数——检测到漂移会告警；丢失 `end` 的
   子代理会按 `childStaleTtlMs`（默认 6 小时）强制回收名额。
6. **工具名按精确匹配**：宿主把 subagent 工具改成别名时，需同步修改 `watchTools` / `resumeTools` /
   `workflowTools`，否则闸门会静默不生效（启动日志会打印当前生效名单）。
7. **不修改工具参数**（拦截缝明确禁止改写 `exec.arguments`），也不做审批交互——排队是
   时间维度的等待，不是权限判定。
8. **非工具通道仍覆盖不到（0.2.0 更新）**：模型调用给 inactive 成员发 `send_message` 已经纳入排队；
   但宿主浏览器／Remote 直接调用 `subagents.prompt`／`deliverPrompt` 做冷恢复时不经过 `tools/execute`，
   本插件仍拦不到；另有非模型通道或生命周期事件漏配对时，`over=N` 告警与 `overCapacity` 仍作为兜底可见性。
9. **「创建失败的队友永久占注册槽」是旧版团队注册表的边界，DSH 0.3.0-rc.2 已不适用**：当前 Team 不维护
   第二套成员注册表；`dsh-subagent` 的 `materialize()` 在启动失败时 `catch` 里释放名额、`rollbackUnpublished()`
   在 `finally` 释放名额，`finishDisposal()` 在自然结束和失败结束都调用 `releaseSlot()`，名字预留也在
   `startLocal()`／`startExternal()` 的 `finally` 释放。本插件不再把它列为待解决边界；旧版可能影响仅限历史记录。

## 与同类插件的关系（2026-11-02 同类检索）

DSH 官方明确「满池拒绝、不排队」（`ACTIVATION_LIMIT_REACHED`），所以排队只能由第三方补。检索 8281 条公开目录 + web 补漏后，同题同层只有两家，且都**未发布 npm**：

| 插件 | 形态 | 与本插件的差异 |
|---|---|---|
| `dsh-subagent-concurrency-limit`（GitHub） | 拦截缝 `tools/execute`；**固定进程级池，默认 2**；嵌套满则抛错 | 它不读 Host 配置、无 workflow 独占、无 TTL/僵尸兜底；本插件容量随 Host `maxActiveSubagents`、自动接管原生调用 |
| `dsh-tool-subagent-batch`（GitHub） | **新增工具** `subagent_batch`（模型主动传任务队列） | 它不接管原生 `subagent` 调用，但提供批量汇总报告与异步状态——属另一形态，不是替代关系 |

相邻层 **不是同类**：`dsh-concurrency-guard`（npm 已发布）管 `llm/stream` 模型请求并发（防 429/锁号），与子代理槽位无关，二者可共存。完整对比见备份仓 `vet/audits/similar-plugins-caesarloo-dsh-subagent-queue-20261102.md`。

## 开发

```bash
pnpm install
pnpm run build     # tsc -> dist/
pnpm test          # 43 例：调度核心 17 + 插件层 24 + 宿主 ToolRuntime 时序集成 1 + cordis 加载冒烟 1
```

- `src/scheduler.ts`：纯逻辑调度核心（无 DSH 依赖，可独立单测）。
- `src/index.ts`：cordis 插件外壳（事件接线、配置解析、状态工具、fail-open）。
- 事件契约取源自 DSH 源码：`tools/execute` 为 dispatch 阶段 waterfall `(exec, next)`（排队放在
  这里，避免阻塞宿主 prepare/commit 单车道）；`tools/result` 为 emit `(exec, result)`；
  `subagent/start|end` 为 scoped 生命周期事件。
- `test/host-order.test.mjs`：真实 `@deepseek-ai/dsh-tools` `ToolRuntime` 按 `runGroup` 顺序
  （prepare → dispatch → commit）驱动，防止闸门被放回 `tools/pre-execute`。

## License

MIT
