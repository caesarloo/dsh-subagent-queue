# CHANGELOG

## [0.2.3] — 2026-12-29

**补齐 `peerDependencies` 的 DSH 0.3／0.4 兼容范围（patch）。**

- 兼容声明：`peerDependencies` 中的 `@deepseek-ai/dsh-tools` 由 `^0.2.0-rc.2` 改为 `^0.2.0-rc.2 || ^0.3.0-rc.1 || ^0.4.0-rc.2`，保留 0.2 线并补上 0.3、0.4，与 `engines.dsh`（`>=0.2.0-rc.2 <0.5.0`）覆盖的宿主线一致。按 0.x 的 SemVer，原来的 `^0.2.0-rc.2` 只覆盖 0.2 线；当前 DSH 因 `engines.dsh` 存在而忽略 peer，若将来移除 `engines.dsh`，原范围会把 0.3／0.4 宿主误判为不兼容。
- 不改业务代码、不改 `engines.dsh`、不改排队行为与测试；版本号 0.2.2 → 0.2.3（依赖声明补充，patch）。

## [0.2.2] — 2026-12-28

**放宽 DSH 兼容上界覆盖 0.4.0 线；清理 workflow 过时文案（patch）。**

- 兼容声明：`engines.dsh` 由 `>=0.2.0-rc.2 <0.4.0` 放宽为 `>=0.2.0-rc.2 <0.5.0`。依据（2026-12-28，DSH 0.4.0-rc.1）：`tools/execute`、`tools/post-execute`、`tools/result`、`subagent/start`、`subagent/end` 的事件签名与 payload（`runId`、`parentSessionId` 等）一致；`subagents` 服务的 `maxActiveSubagents` / `rootOf` / `resolveName` / `listDescendants` 仍在；在 0.4.0-rc.1 上实测 `subagent_queue_status` 可调用（返回 capacity=8、来源 subagents.config）。0.4.0 的破坏性变更未命中本插件。
- 文档/配置说明：`workflow` 与 `ralph` 工具自 DSH **0.3.0-rc.4** 起已移除（升级指南 `v0.3.0-rc.3/workflow-ralph-removal`）。`workflowTools` / `workflowConcurrency` 配置与独占逻辑保留，以兼容仍在使用旧版 DSH 的部署；在 0.4.x 上这些选项没有对象、`workflow` 计数恒为 0。同步更新 `package.json` 描述、配置说明、`subagent_queue_status` 工具描述与 README（含已知边界第 3 条）。
- 不改排队行为与测试；版本号 0.2.1 → 0.2.2（声明修正＋文案清理，patch）。

## [0.2.1] — 2026-12-21

**补插件目录的中英文显示元数据（patch）。**

- 新增 `locale/zh.json` 与 `locale/en.json` 的 `meta.title`、`meta.description`，并在 `package.json` 的 `exports` 与 `files` 中导出、打包：DSH 插件目录在中文界面显示「子代理排队」，英文界面显示 "Subagent queue"，不再显示包名。
- 仅影响插件目录与设置里的显示名称和说明；排队行为、配置项与工具名不变。版本号 0.2.0 → 0.2.1（显示元数据补充，patch）。

## [0.2.0] — 2026-12-16

**把 inactive 团队成员的 `send_message` 唤醒纳入同一条 FIFO 排队闸门（新增能力 → minor）。**

- 背景：此前 README 已知边界第 8 条记「团队唤醒由团队层直接起进程、不经过 `tools/execute`，插件只能
  告警」。现行 DSH 0.3.0-rc.2 源码里，`dsh-tool-subagent-control` 的 `send_message` 仍是标准工具，
  `tools/execute` 能看到；其工具体调用 `subagents.sendMessage()` → 冷恢复 `materialize()` →
  `rootPool(root).reserve(maxActiveSubagents())`。因此这条路径现在可以在插件里拦截并排队。
- 新增配置 `resumeTools`（默认 `['send_message']`；空数组关闭）。工具命中时调用宿主的公开服务：
  `resolveName(sender, args.agent, signal)` → `rootOf(sender)` → `listDescendants(root.id)`，读取目标的真实
  `activity`。仅当目标是 `inactive` 的后代时才以 `delegate` 身份申请名额，与 `subagent`／`subagent_fork`
  共用 FIFO、容量、`nestedPolicy` 与超时；发给 `running` 目标或 `lead` 直接放行，不占新名额、不阻塞 steer。
- 目标判定整段在 try/catch 内，服务不可用／解析失败／不在后代列表里都 fail-open 直通，由原工具返回
  成功或原始错误；调度器仍在 `tools/execute` dispatcher 阶段等待，不会回到 `pre-execute` 的自锁路线。
- 更新 `subagent/start` 超容量告警：模型工具的 `send_message` 唤醒已覆盖，`over=N` 改为兜底检查非工具通道
  （浏览器／Remote 直接 `subagents.prompt`／`deliverPrompt`）或生命周期事件漏配对。
- 修正 README「已知边界」第 9 条：DSH 0.3.0-rc.2 里 Team 已由 subagent runtime 统一管理，不存在旧的
  团队注册表占槽。`dsh-subagent/src/manager.ts`：`materialize()` 的启动失败 `catch` 调 `releaseSlot()`；
  `rollbackUnpublished()` 的 `finally` 调 `releaseSlot()`；`finishDisposal()` 无论正常结束还是失败结束都调
  `releaseSlot()`；`startLocal()`／`startExternal()` 在 `finally` 释放名字预留。故旧待办「创建失败的队友
  永久占注册槽」在现行宿主的这条实现里已不成立，本插件无待修项。
- 验证：`npm test` 通过，测试由 44 → **50 例**（调度核心 17＋插件层 32＋真实 ToolRuntime 时序 1），新增 6 个
  插件层用例：inactive 满池排队、running 直通、lead 直通、`resumeTools: []` 关闭、服务异常 fail-open、
  嵌套 inactive 唤醒遵守 `nestedPolicy=deny`。
- 版本号 0.1.7 → 0.2.0（新增一整个能力＝唤醒路径准入，minor）。

## [0.1.7] — 2026-12-13

补 `engines.dsh` 声明，修 0.3.0 线被拒载（无业务行为变更）。

- 现象：升级到 DSH **0.3.0-rc.1** 后，宿主按版本要求拒载本插件，插件注册的工具全部消失。
  宿主报 `code=incompatible-version`，`requirements = { "@deepseek-ai/dsh-tools": "^0.2.0-rc.2" }`。
- 根因：本包此前**没有 `engines.dsh`**，宿主退到 Peer 依赖判定；`^0.2.0-rc.2` 等价于
  `>=0.2.0-rc.2 <0.3.0`，不含 `0.3.0-rc.1`。同批另外几个自研插件因为写了 `engines.dsh`
  走了另一条判定路径，所以只有本包被拒。属于**声明写窄了**，不是用到了被改的接口。
- 修法：新增 `engines.dsh = ">=0.2.0-rc.2 <0.4.0"`。宿主优先看 `engines.dsh`，覆盖 0.2 与 0.3 两条线；
  上界给到 `<0.4.0`，避免 0.3.0 正式版发布时再次被拒。
- 版本号 0.1.6 → 0.1.7。

## [0.1.6] — 2026-11-28

修状态工具的容量读数滞后（无排队行为变更）。

- **`subagent_queue_status` 调用前重读容量**：此前状态工具只读 scheduler 快照。插件启动早期读到宿主
  `subagents` 服务的默认 0（服务尚未就绪）而回落 fallback 后，只要没发起过委派，读数就会一直显示旧
  fallback（实测：实际配置 8，界面长期显示 `capacity=8(fallback)`；一次委派后变为
  `8(subagents.config)`）。现在每次查询先 `refreshCapacity()`，立即反映宿主当前配置。
- **启动后延迟重读一次**：插件 apply 后 1.5 秒再读一次，覆盖「未触发委派就直接查状态」的场景；定时器
  unref 并随 fiber 清理，不影响进程退出。
- 版本号 0.1.5 → 0.1.6；测试集 44 → **45 例**（新增：服务配置从 0 改为 8 后，状态工具立即读到
  `subagents.config`）。

## [0.1.5] — 2026-11-19

两处对齐 + 一处可见性补强（均无行为变更）。

- **`schemastery` peer 放宽**：`peerDependencies` 由 `^3.18.5` 改为 **`^3.18.4`**。本机安装树顶层是
  3.18.4（第三方 `@jieai/dsh-plugin-vet` 的直接依赖被 hoist 上来），按字面不满足 `^3.18.5`；运行时
  实际供给是主包的 3.19.0，功能一直正常，属声明与安装树书写不一致。`^3.18.4` 同时覆盖 3.18.4 与
  3.19.0，`devDependencies` 一并改为 `^3.18.4`。
- **团队唤醒路径的可见性**：给 inactive 队友发消息由**团队层**直接起子进程，不经过 `tools/execute`，
  本插件排不到队也拒绝不了（引擎侧缺口）。现在活跃数超过容量时打一条告警（60 秒节流），
  `subagent_queue_status` 摘要新增 `over=N`，JSON 新增 `overCapacity`。
- README「已知边界」新增第 8 条（团队唤醒拦不到、只做可见性）与第 9 条（失败队友占注册槽、
  插件读不到也删不掉）。
- 版本号 0.1.4 → 0.1.5；测试集 43 → **44 例**（插件层新增 1 例：超容量告警与 `over` 字段）。
## [0.1.4] — 2026-11-02

发布与文档完善（无行为变更）。

- `package.json` 增加 `repository` / `homepage` / `bugs` —— npm 包页面出现源码仓库与 issue 链接。
- README 安装节改为三种方式：**A 从 npm 安装（推荐）**、B 本地源码安装（开发调试用）、
  C profile patch 直接 insert（指到包名或构建产物）。
- 版本号 0.1.3 → 0.1.4；测试集不变（43 例全绿），发布闸门六项 PASS。

## [0.1.3] — 2026-11-02

独立源码审查（fail-closed）发现的 **P1 死锁**修复与一批 P2 加固。**修前不要发布 0.1.2。**

### P1（阻断发布）
- **闸门从 `tools/pre-execute` 移到 `tools/execute`**：宿主 agent loop 的并行调度器（`runGroup`）是单车道——
  先 `await startCall`（内含 `await prepare`，即 pre-execute waterfall），再 `await commitReady`（才发
  `tools/post-execute` / `tools/result`）。在 pre-execute 里排队会阻塞 `prepare` → 同批已放行调用的结果永远
  提交不了 → pending 不归还 → 整批自锁到 `queueTimeoutMs`（正是 `capacity+1` 以上并行批的目标场景）。
  `tools/execute` 位于 dispatch 阶段（`startCall` 只创建 dispatch promise、不 await 它），在此排队不阻塞
  prepare/commit 循环。
- 新增真实 `@deepseek-ai/dsh-tools` `ToolRuntime` 的 runGroup 时序集成测试（`test/host-order.test.mjs`）：
  断言「容量满时第 2 个 prepare 不被阻塞、commit 后第 2 个放行」，作为该 P1 的回归门。

### P2（同批修）
- `workflowConcurrency > 1` 生效：`canGrant` 不再把 workflow 自身 pending 算进 `used`。
- `activeChildren` 增加强制回收 TTL（`childStaleTtlMs`，默认 6 小时）：丢失 `subagent/end` 不再永久占槽。
- 队列放行改为「扫描可放行者」（跳过等待中的 workflow），避免队头 workflow 饿死后续 delegate。
- 非法 runtime `subagentDepth` 按嵌套处理（至少 1），不再误当顶层去排队而绕过防死锁。
- `next()` 缺失/非法时显式抛错（不再返回 `undefined`）；`tools/post-execute` 兜底返回合法 `{ kind: 'accept' }`。
- `extractRunId` 只认 `runId`，删除 `id+local` 兜底（避免把 session id 当 runId 导致 activeChildren 少算）；
  异常 payload 只告警一次。
- 清理 effect 提前注册（重复注册状态工具抛错时定时器不再泄漏）；状态工具注册失败降级为 warn；
  状态工具声明 `isConcurrencySafe`（不再被宿主当 exclusive barrier）。
- 拒绝理由不再向模型暴露容量来源/策略名（来源只进日志）。
- `queueTimeoutMs` 默认 30 分钟 → **10 分钟**；`pendingTtlMs` 默认 30 分钟 → **5 分钟**。
- README 已知边界重排编号，补充「pending+active 双计窗口会压低有效并发」「watchTools 需随宿主工具名同步」
  「僵尸子代理按 TTL 强制回收」。
- 移除非 npm 引擎键 `engines.dsh`；补 `LICENSE`（MIT）；测试 35 → **42** 例。

## [0.1.2] — 2026-11-02

源码审核（人工通读 + 独立子代理 fail-closed 审查）后的加固，无行为回退。

- **去掉 `@deepseek-ai/dsh-subagent` 运行时依赖**：`resolveDelegationDepth` 改为本地等价实现
  （session header 权威 + runtime `subagentDepth` 只增不减，非法值按 0）。消除「跨包符号缺失 /
  宿主解析不到该包 → 整个插件装载失败」的两类风险；构建产物现在只 import `dsh-tools` 与 `schemastery`。
- `AcquireResult.ahead` 由恒 0 改为**真实入队位置**（入队时前方等待者数量），状态工具可直接反映排队位次。
- `dispose()` 清空 `pending` / `workflowActive` / `activeChildren` 计数（卫生：卸载后不留陈旧状态）。
- 测试：新增 ahead 断言；**35 例**全绿。

## [0.1.1] — 2026-11-02

同类插件对比后的改进（详见备份仓 `vet/audits/similar-plugins-caesarloo-dsh-subagent-queue-20261102.md`）。

- **嵌套委派防死锁（P1）**：新增 `nestedPolicy`（默认 `deny`）。`delegationDepthOf(agent) > 0`
  的委派**不排队**：有空位直接占用（`tryAcquire`），无空位立即 `deny` 并说明理由——避免
  「祖先占着名额等子代理、子代理排队在等名额」的互等死锁。可配 `queue` 恢复旧语义（有死锁风险）。
- 新增依赖 `@deepseek-ai/dsh-subagent`（读 `delegationDepthOf`；peer optional）。**该依赖已于 0.1.2 移除**（改为本地等价实现，见 0.1.2 条目）。
- 新增调度器 `tryAcquire`（非阻塞准入，绝不入队）。
- README 增「嵌套委派与死锁防护」「与同类插件的关系」两节；配置表补 `nestedPolicy`。
- 测试 28 → **35** 例（调度核心 14、插件层 20，含 4 条嵌套/深度用例）。

## [0.1.0] — 2026-11-02

首个版本。

- `tools/pre-execute` 委派准入排队：满则等待（FIFO），不再直接撞 `ACTIVATION_LIMIT_REACHED`。
- 计数三口径：`subagent/start|end` 真实子代理 + 已放行未结束调用 + 结束后的 grace 保留。
- 容量自动读 `subagents.maxActiveSubagents`（含配置覆盖与 fallback），每次放行前重读。
- `workflow` 独占模式（`workflowConcurrency`，默认 1）。
- 排队取消（`exec.signal`）→ `cancel` 决策；排队超时 → `deny` 或 `allow`。
- 兜底巡检：`pendingTtlMs` 强制释放、`stuckChildWarnMs` 僵尸占槽告警、最近事件环。
- `subagent_queue_status` 状态工具。
- fail-open：排队机制异常一律记日志后放行；`next()` 只调用一次。
- 单测 24 例（调度核心 12 + 插件层 12），含「拦截时 next 未被调用」断言。
