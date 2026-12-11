# Fork Changelog (`cnxysoft/billion-context`)

本文件记录 `cnxysoft/billion-context`（默认分支 `fork`）相对上游 [`ranxianglei/billion-context`](https://github.com/ranxianglei/billion-context) 新增与修改的全部内容。`master` 分支保持与上游纯净同步；上游不包含本文件，以保持后续同步上游时的零合并冲突。

- **当前上游基线**：`v0.1.217` + PR `#7891`（`24ba3ad09`，于 `2026-11-29` 合并 `854a4569b`；内置 `acp-kernel` 版本 `0.0.215`）
- **分支约定**：`master` 纯净跟踪上游 `origin/master`；`fork` 为唯一长期维护的 Fork 默认分支
- **Fork 构建入口**：GitHub Actions → `Android long-session baseline`（推送至 `fork` 分支自动触发，亦支持 `workflow_dispatch` 手动触发，自动产出 `billion-context-android-baseline` npm tarball 并运行内核单测、回归套件与 Codex fake-upstream E2E）

---

## 核心特性总览

### 1. Responses 全量重发极速快路径与 `O(tail)` 折叠对账
面向移动端（Android / DSH）与超长会话在每轮全量重发历史时的首字延迟（TTFT）瓶颈：
- **字节级 SHA-256 前缀缓存（`src/server/responses-prefix-cache.ts`）**：在 Responses 全量重发轮次中对历史前缀做字节级校验命中，直接复用前序 canonical 投影结果，避免重复解析与重算。
- **`O(tail)` 折叠对账见证与 steady-state 跳过**：在 `fold-reconcile` 中引入尾窗见证与稳态跳过，避免每轮对未变动折叠前缀做全量扫描；同时按需延迟 continuity/majority 检查、对齐位移位置副本、缓存 word bags 与负向 rebase 查找结果。
- **跨 `foldResidentTail` 保持单会话 TTL 规范提示**：通过无 sidecar 的 `CanonicalBaseHint` 槽位与延长 TTL，使 `responsesToCore` 复用上一轮 canonical id，并跳过冗余的二次图片索引转换与延迟初始化 multipart map。
- **启动后热会话预热**：代理启动后自动对近期活跃热会话进行预热，缩短冷启动后的首轮响应时间。

### 2. 首字延迟（TTFT）与存储 / 亲和性热路径深度优化
将可异步或可复用的工作移出首字关键路径，显著压低长会话每轮代理侧 CPU 开销：
- **预转发落盘与上游 RTT 重叠**：将转发前的持久化 ingest 与上游网络 RTT 重叠执行，配合 `checkOnly` 分叉探针与 CCR/orphans ingest 缓存，缩短请求发出前的阻塞时间。
- **SQLite 存储引擎热路径加速**：复用高频 SQLite ingest 预编译语句；零拷贝解码消息 BLOB；限定密集 block coverage 扫描范围；记忆化未变动 block 视图、delta block 边界、ref 前缀、`buildRefRows` 与元数据 JSON；规划器单次序列化身份键并避免重解析消息；将冷加载视图批量拓宽至 256。
- **时间片化 shadow 校验与已稳定分叉跳过**：对 shadow 校验做时间片切分与预发送采样延后，跳过已稳定分叉解析及不可用父快照的冷加载历史工作。
- **亲和性指纹与节流低开销化**：仅哈希保留项与分片产物、加速中性规范化，并将大型已识别会话的 `chainFingerprint` 延后至 TTFT 之外、按块让出事件循环消除流式输出抖动；无活跃模型 hold 时 `early-hold` 跳过请求体扫描；消除 `estimateRawBodyTokens` 中的临时元组与 `Object.entries` 分配。

### 3. 内置压缩内核（`kernel/`）热路径加速
在严格遵循内核无外部依赖、id 不可复用与 golden wire contract 的前提下，对 `kernel/src/` 热路径进行系统性优化：
- 优化 `protected`、`turn-integrity`、`boundaries`、`refs` 与 `sync` 模块的核心循环开销。
- 优化 `remintCoveredLiveIds`、`resolveBlockSpan`、`recommend` 共享路径，并将 `responsesToCore` canonical-id 复用切换为无 sidecar 的 `CanonicalBaseHint` 槽位设计。
- 合并上游 `v0.1.217` 内核改动后推进 `kernel/package.json` 至 `0.0.215`，内核 1,697 项单元测试与 `verif` 子集守卫全部通过。

### 4. DSH 原生宿主优化与 Android 长会话恢复基线
- **跳过宿主侧 `/responses` 全量 `JSON.parse`**：在 `dsh-native` 的 `beforeSend` recall 与增量检查中避免重复全量反序列化大体积 Responses 请求体（同时保留上游 `#5792` 无宿主消息短路守卫）。
- **会话打开预加载**：在 DSH 打开会话时预加载 billion-context 历史状态。
- **Android 长会话恢复基线**：保留并持续维护 Android 长会话冷恢复、分叉采纳与上游 `#7857` 同步+注入 preset 覆盖兼容性。

### 5. 插件流式输出净化修复
- 修复插件直通/标签过滤链路中的**前导空行雪球式累积**问题，并剥离模型偶尔泄漏的**畸形全角 DSML 标签**，保证客户端流式显示干净稳定。

### 6. Fork 独立 CI 与 Android 基线回归套件
- 新增 `.github/workflows/fork-android-long-session.yml`：仅在 `cnxysoft/billion-context` 运行，完成构建、`npm pack` 干净安装冒烟测试并上传 tarball artifact，执行 `kernel` 全量单测、30+ 项核心回归测试（含前缀缓存、存储水印、折叠对账、DSH 原生、标签过滤、`verif` 守卫等）以及真实 Codex CLI 对抗 deterministic fake upstream 的端到端测试。

---

## 变更日志

### 2026-12-01
- **消除长会话 `[storage] slow-ingest` 事件循环卡顿、`compress` 双 `path=full` 退化与重启后 `rec` 9 轮预热税（`src/storage/{schema,slim,ingest,store}.ts` / `src/persist.ts` / `src/plugin.ts` / `src/fold-reconcile.ts` / `src/fold-decomposition-lookup.ts`）**：经 2 轮独立对抗安全审计清零全部 12 项发现并签核 `PASS`：
  - **SQLite 元数据大字段拆表与 `cacheLedger.lines` 追加写（probe-first，零 schema version 变更）**：将 `foldAnchors` / `foldPositions` / `foldAnchorOrder` / `foldEpisodeOrder` / `recoveredMessageRefAliases` / `foldExpectedRebase` 拆出 `sessions.metadata_json` 至 `metadata_fields` 表，将 `cacheLedger.lines`（长会话可达 `~8.84 MB` / 17.8K 行）拆为只追加的 `cache_ledger_lines` 表（`cacheLedger.agg`/`folds` 保留在 `sessions.metadata_json`，`listWebSummaries()` 零额外 join 且解析提速 ~80×）；`sessions.metadata_json` 体积由 `16.8 MB` 压至 `~215 KB`，稳态写放大从 `~34 MB/轮` 降至几百字节级；配合 `BEGIN IMMEDIATE` 事务内 `PRAGMA data_version` 校验与 `64` 会话 LRU 紧凑 SHA-256 指纹缓存、`json_valid()` 损坏容错及 `#7574` 降级回滚安全。
  - **修复 `compress` 触发双 `path=full`（`2.4s + 6.6–11.7s` 卡顿）**：`SessionStore` 通过严格引用校验的 `foldedRawTailBridge` 在 `foldResidentTail` 与 `session.transient.pluginMessages.original` 之间桥接未折叠尾数组（支持连续多轮插件工具调用并在 `convergeToDisk` 失效），使轮间 `compress` 保存停留在 `O(delta)` 而不覆写原始 `tailSeqs` 水位；同时在 `handlePluginTool` 的 `withSessionLock` 内捕获 `epochBeforeTool`，消除被拒 `compress` 的重复 `markDirty` 二次落盘。
  - **消除重启后 `rec` 9 轮预热税**：将 `fold-reconcile` `MAX_REBASE_LOOKUP_PER_PASS` 提升至 `4096` 并按 `512` 项分块 + `32 MiB` 累计字节上限保护峰值内存，`storedRowLookupFor` 改为 `includeNeighbors = false`，`UnifiedStore.messagesForIds` 按 500 哈希批量读取 CAS 内容，使重启后 2,277 条历史缺失 ID 在首轮单次排空而非连拖 9 轮。
- **`2f3ecb6b3`** — **原生 `/v1/responses` 增量传输（Phase B `beforeStringify` + Phase A 零解析字符串切片，`src/agent/responses-incremental.ts` / `dsh-native.ts` / `native-intercept.ts` / `server/responses-prefix-cache.ts` / `prepare-responses.ts` / `handle.ts` / `headers.ts`）**：经 3 轮独立对抗安全审计清零全部 15 项发现并签核 `PASS`，将长会话热轮本地回环体积从 `64.6 MiB` 压至仅增量尾部（`~2–8 KiB`）：
  - **Phase B（`Symbol.for("bili.responses.beforeStringify")`）**：配合 `dsh-Go` 在 `openai-responses.js` 单次尝试回调内埋入的超薄弱钩子，基于不可变递归结构快照 `DeepSnap` 校验前缀（捕捉全部嵌套就地修改，并在外层对象重分配但字符串复用时仍可命中），热轮完全跳过 `64 MiB` `JSON.stringify` 与前缀 SHA-256；返回无私有字段的浅拷贝 `{ ...params, input: tailItems }`，原 `params` 惰性持有并在 HTTP 200 响应头到达时立即释放，避免 V8 堆尖刺。
  - **Phase A（零解析字符串切片 + 64 KiB 代理对安全流式 SHA-256）**：面向未埋入 Phase B 钩子的桌面端 / 旧版客户端，在 `dsh-native` `beforeSend` 直接对原始 JSON 字符串定位 `"input":[...]` 边界并分块 `hash.update(chunk, "utf8")`（绝不分配 `64 MiB` `Buffer`），仅切出尾部传输（支持纯追加与 0-delta 精确重发），且与 Phase B 协同双播、互不饿死。
  - **服务端协议、409 透明重同步与 `#3304` 零泄漏**：服务端以 `(sessionId, baseCount, deltaChainHash)` 命中增量缓存并通过 `x-bili-resp-inc-ack-*` 仅向非分叉主会话回执，全部 9 个 `x-bili-resp-inc-*` 头在 `UPSTREAM_HOP_HEADERS` 与客户端直连路径严格剥离；`withSessionLock` 内校验证书存活（`isLiveResponsesPrefixEntry` + `ResponsesIncResyncError`）消除并发竞态；任何缓存未命中/重启/旁路均返回 `409 + x-bili-resp-inc-resync: 1`，`native-intercept.ts` 透明还原全量体单次重试并在 200 响应即时 re-seed；所有非 `beforeSend` 绕过路径与断代理直连路径均通过内容绑定 `(urlKey, inputHash)` 全局兜底还原全量体。可用 `BILI_RESPONSES_INCREMENTAL=0` 一键熔断回退全量重发。
- **`571f76821`** — **`dsh-native` 零解析信封预检（`src/agent/dsh-native.ts`）**：在 `maybeStampEnvelopeMsgIds` 调用 `parsedBodyOnce(init)` 之前新增纯函数无状态预检 `hostMessagesCanHaveEnvelopeIds`（与 `pi-msgids.ts` `makeEntryTake` / `entryFingerprint` 逐分支等价，经独立对抗安全审计签核 `PASS`）。对于 `dsh-session` `deriveMessages()` 产出无 `.id` 的宿主消息，首轮第 0 项即在 `< 0.01 ms` 内短路返回，彻底消除每轮 `/v1/responses` 白跑 `58.5 MiB JSON.parse`（~120 ms CPU + ~180 MiB V8 AST 垃圾分配及随后发包时的 1–3 秒 V8 Major GC 抖动）。

### 2026-11-30
- **`c7f7c9b9b`** — **修复上游 `dbFileIsAlreadyWal` 整库 `readFileSync` 启动卡死与 WAL 魔数判断错误（`src/storage/store.ts`）**：上游 `#2195` 在 `UnifiedStore.open` 中用 `readFileSync(dbPath)` 同步全量读取整个 `index.db`（移动端可达 644 MB+）且错误检查 `head[18] === 0x00 && head[19] === 0x02`（实际 SQLite WAL 头为 `0x02, 0x02`），导致移动端空闲内存不足时每次拉起代理瞬间暴涨 600 MB+ RSS、Swap 抖动并触发 60 秒启动超时（宿主报“未绑定 bili 代理”）。现改为 `openSync` + `readSync(fd, buf, 0, 100, 0)` + `finally { closeSync(fd) }` 仅读取 100 字节 SQLite 头并校验 `SQLite format 3\0` + `0x02/0x02`。
- **`641ea200f`** — **Round 4 `s0` / `rec` 长会话稳态归零优化 + 3 轮独立对抗安全审计清零**（消除 PC 与手机端剩余的两个实测 BC 热点，3 轮审计全部 12 项边界分叉清零并获 `PASS` 签核）：
  - **`stage0` / `store` (`s0`: 53–147 ms → `< 1 ms`)**：`runStage0` 在 `armed0 === false` 时跳过无效的 `snapR3Latched(sessionId)` SQLite 查询；同时优化 `UnifiedStore.snapSessRawOf`（先查索引 `conversations`，缺行或自映射直接返回 `sid`）与 `isEgressOnSession`（先探 `egress_flow` 索引，再以 SQLite `json_type(metadata_json, '$.egressAuthority')` 替代全量 `9.5–12 MB` `metadata_json` 传输与 `JSON.parse`），无任何易过期的内存缓存。
  - **`fold-reconcile` / `prepare-responses` (`rec`: 手机 597–706 ms / PC 59–88 ms → `< 15 ms`)**：将 `hasPendingZombieReap` 守卫收窄至实际会执行 `reapDestroyedSubstrate` 的代理修复模式（`mode === "repair" && session.metadata.pluginAgent === undefined`），并在非回收模式命中时同步递推 `zombieBlockIds` 的 `cov[bid].z` 保持持久化元数据逐字一致；为低于升级阈值（`< 10` 条缺失）且 `msgs.length <= MAX_ORDER` 的稳态每轮 warn 路径补充 `repeatWarnBase` + `O(tail)` 尾窗 token 计算；完整补齐 `aboveMaxOrderSettled`、强制 `totalDrift`、`coveredIds` / `missingWordBags` / `missingNoToolNorms` 尾部守卫、`storedMessagesLazy` 惰性回退、`suppressWitness`（`/compact` 轮）及 `expectedRef` / `hadStoredRowLookup` 校验。
- **`1653efaa1`** — **独立安全审计全项加固 + Round 3 `s0`/`prePrep`/`reb` 增量优化** — 逐行对抗审计 `master..HEAD` 并清零全部 11 项发现：
  - **C1 / H2 / H3**：冷 miss 时主动驱逐旧前缀条目；`Stage0PrefixPinCache` 绑定 `prefixHash` 且仅在 `canTakePinCacheOwnership` 成立时复用、`commitIncrementalResponsesPrefixEntry` 浅拷贝数组/集合并返回新 `entry`，杜绝跨轮内容污染、未提交轮次累加膨胀及 `overflowRefold` 原地改写缓存数组。
  - **C2**：在 `withSessionLock` 入口同步排空 `registerPendingDurability` 挂起的 RTT 落盘，彻底消除 250ms 定时器与并发请求 / fork / compress / snapshot 的竞态；仅在 `getStore().hasShadow` 为真时跳过同步 `flushOrSkip`（保护纯 JSON legacy 模式）。
  - **H1 / H4 / H5 / H6 / M1 / M2 / M3 / L1**：`fold-reconcile` 在存在僵尸回收倒计时（`rec.z > 0`）、未查完 `storedRowLookup` 分批或挂起 offload 时不启用残差见证，强化 `blocksStructuralSig`（含 `deactivatedReason` 与完整 FNV-1a），并在残差见证下对追加尾部仍做本地 compaction 检查；`stage0` 仅对 `convBound` 会话延迟游标并在异常时清零 `cursorSynced`；`tag-echo-filter` 严格遵守 KDD #10 跳过 `type: "reasoning"` 项与推理/思考分段；`shadow.ts` `scheduleAsyncVerify` 克隆块快照并按 `revisionEpoch`/`requests` 静默退避消除误报 `DIGEST DRIFT`；`prepare-responses` 取消 `bodyMightCarryImages` 对远程图片 URL/`#3398` opaque 部件的跳过；`releaseRequestInput` 在 SSE 流开始前物化惰性 `wireHash` 恢复 `#4753` 内存释放；`warmMostRecentSessionNow` 接入 `pendingSessionLoads` 单飞与 `publishingForks` 复查；`reapBlocks`/`archiveBlock`/`restoreBlock` 失效 `committedBlockSnapshots`。
  - **Round 3 零内核增量优化**：`ResponsesPrefixEntry` 新增 `prefixImageCandidates`、`prefixRawInputTokens`、`prefixChainClean`，使热命中轮的 `s0` 图片候选采集、`reb` 已索引图片刷新（`skipExistingRefs` 跳过重复 `statSync`/`decodeImageDims`）及 `prePrep` 的 `rawInputTokens` / `imageTokensInParsedBody` / `evaluateChain` 全部降至 `O(tail)`。
- **`a5ef87d37`** — 热轮 `rec` / `s0` / `prePrep` 深度加速 — 将 `fold-reconcile` 纯追加 `O(tail)` 见证扩展至稳态残余会话（历史存在永久缺失 ID 但 0 重锚/日志已收口时跳过每轮 49K 全扫，若尾部重新出现缺失 ID 或块结构变化自动回退全量）；`runStage0` 在 `declaredIds.length === msgs.length` 时跳过无用的 49K `wirePinGroups` Map 分配，新增纯追加前缀 pin 缓存（仅校验与浅拷贝 2–3 条尾消息）并在 `egressPlane=off` 时将已同步会话的 `l1_world` SQLite 游标更新延后至 RTT 重叠窗口；`effectiveTokenCount` 复用 `O(tail)` `prefixUpperChars`；`msgid-pin` 校验改用 ASCII 字符码快路径（保持 `msgid-rule-parity` 100% 一致）；`preparePluginWireMetadata` 对前缀缓存命中轮延迟计算整包 SHA-256 避开重复 60 MiB 同步哈希。

### 2026-11-29
- **`544dea122`** — 冷/热轮 TTFT 联合加速与慢轮阶段计时：修复合并上游 `#5874` 后同步 `SessionStore.flushOrSkip` 架空 `deferDurabilityIngest` RTT 重叠落盘的问题（四条车道在 `egressPlane=off` 且非 `snapshotRender` 时将落盘放回上游 RTT 窗口，实测冷轮省 ~6.3 s、热轮省 ~1.9 s）；将 Responses 冷轮前缀缓存 `SEED` 移入 RTT 重叠窗口；在 `dsh-native` 中以 JSON 尾插替代 60 MiB 全量 `JSON.stringify` 写入 `biliMsgIds`；`prepare-responses` 改为 `O(tail)` 增量图片估算并去重同轮 `imageReserveFor` / `countSystemAndToolsTokens` 扫描；新增纯数值慢轮 `[responses-timing]` 聚合阶段耗时日志（≥ 500 ms 触发）及对应端到端单测。
- **`714f45665`** — Fork 结构整理与文档完善：将 `2026-11-23_dsh-p0-ttft` 更名为长期默认分支 `fork`，保持 `master` 纯净同步上游；更新 `README.md` / `README.zh-CN.md` 顶部 Fork 说明并新增 `FORK_CHANGELOG.md`；将 Fork CI 工作流切换至 `fork` 分支并补充 `workflow_dispatch` 与新增测试项。
- **`854a4569b`** — 合并上游 `origin/master` 至 **`v0.1.217` + PR `#7891`**（`24ba3ad09`，含自 `371930c5c` 以来的 669 个提交 / 77 个 PR），完整保留全部 34 项 Fork 优化与修复；推进 `kernel/package.json` 至 `0.0.215`；修复合并引入的 `#6785` slimCcrEnvelope 适配、`#5792` 无宿主消息早退守卫与 `#7857` 同步+延迟 preset 覆盖包装，全量 `typecheck`、`build`、kernel 1,697 单测、pi-subagents 275 单测及回归套件通过。

### 2026-11-24
- **`d675d897b`** — 实现 Responses `O(tail)` 折叠对账见证、steady-state 跳过与代理启动后热会话预热。
- **`0df300cf9`** — 新增 `src/server/responses-prefix-cache.ts` 与 `tests/responses-prefix-cache.test.ts`，为 Responses 全量重发轮次引入字节级 SHA-256 前缀缓存快路径。
- **`7a38b39db`** — 将预转发持久化 ingest 与上游 RTT 重叠执行，新增 `checkOnly` 分叉探针并缓存 CCR/orphans ingest。
- **`34f2d621a`** — 修复插件链路前导空行雪球累积问题，并剥离畸形全角 DSML 泄漏片段。
- **`36aff14bb`** — 时间片化 shadow 校验，跳过已稳定分叉解析与父会话冷加载，缓存 delta block 快照并延长 hints TTL。
- **`7165a0186`** — 在 `dsh-native` `beforeSend` recall 与增量检查中跳过对 `/responses` 请求体的全量 `JSON.parse`。
- **`ccae316ed`** — 在 Fork CI 中接入 Android 长会话基线与 kernel 单元测试套件。
- **`35eb642cc` / `f5c55bf36`** — 内核 `responsesToCore` canonical-id 复用切换为无 sidecar `CanonicalBaseHint` 槽位；跨 `foldResidentTail` 保持单会话 TTL 提示并缓存负向 rebase 查找。
- **`cccf505a4` / `bccc0fd0e` / `49f4c5f77`** — 对账支持位移位置副本对齐、word bags/负向记忆化与块/账本序列化缓存；向 `responsesToCore` 透传上一轮消息并惰性化 multipart map；内核优化 `remintCoveredLiveIds`、`resolveBlockSpan`、`recommend` 共享与 canonical-id 复用。
- **`9dc5663ae` / `3bc20aa61` / `3ac5071b4`** — 跨 `assignRefs` map 克隆按 session id 缓存 `buildRefRows`；优化内核 `protected` / `turn-integrity` / `boundaries` / `refs` / `sync` 热路径；缓存未变动元数据 JSON、在 durability skip 中钉住 `cacheLedger` 并复用增量 `RefRow` 数组。
- **`27978f482` / `029e8de67`** — 惰性化对账 continuity/majority 检查并复用未变动折叠锚点与覆盖范围；消除 `estimateRawBodyTokens` 中的临时元组与 `Object.entries` 分配。

### 2026-11-23
- **`b6eb97eff` / `96d75d49b` / `07bf39b23`** — 规划器单次序列化消息身份并将冷加载视图批量扩大至 256；`chainFingerprintAsync` 按 `neutralTurns` 分块让出事件循环消除流式抖动；复写图片索引直接复用 prepare 投影，避免二次 `responsesToCore`。
- **`994b73265` / `30fa55d9e` / `99c33c7b3` / `6cc61bf6e`** — 规划器避免重复解析消息并复用全量 ingest 行；记忆化未变动 block 视图与 delta 边界/ref 前缀；加速中性规范化并将大型会话 `chainFingerprint` 移出 TTFT；延迟预发送校验采样并在 durability skip 中跳过折叠元数据重复序列化。
- **`82091dd1a` / `c7a9c36ec` / `7f2d2d6b5` / `1bbc94d4c` / `09bf378e7` / `6eb97fdb4`** — 无活跃 hold 时跳过 `early-hold` 请求体扫描；复用 SQLite 热 ingest 语句；跳过不可用父快照历史处理；仅哈希保留项与分片产物；零拷贝解码消息 BLOB；限定密集 block coverage 扫描。
- **`bc9a19b1d` / `3613f25b4` / `24e331ec4` / `71bb7e310`** — 保留 Android 长会话恢复基线；新增 DSH 打开会话预加载 BC 历史；建立 Fork 独立 Android 基线 CI 构建与打包冒烟流程。

---

## 合并上游提示

为降低后续同步上游时的合并成本，本 Fork 的增量代码分为独立文件与高频交汇点两类：
- **独立文件（零冲突）**：`FORK_CHANGELOG.md`、`.github/workflows/fork-android-long-session.yml`、`src/server/responses-prefix-cache.ts`、`tests/responses-prefix-cache.test.ts`。
- **高频交汇接线点（合上游时重点留意）**：
  - `src/server/prepare-responses.ts`、`src/server/handle.ts`、`src/fold-reconcile.ts`、`src/prefix-affinity.ts`
  - `src/storage/store.ts`、`src/storage/ingest.ts`、`src/storage/shadow.ts`、`src/persist.ts`
  - `src/agent/dsh-native.ts`、`src/agent/fork-adopt.ts`、`src/agent/dsh-compaction-disable.ts`、`src/agent/dsh-compaction-gate.ts`
  - `kernel/src/{compress,unit-projection,refs,sync,boundaries,protected,turn-integrity,recommend,block-map,instance-reid,pipeline}.ts` 与 `kernel/src/wire/{identity,responses}.ts`
- **内核版本纪律**：合并上游并保留 `kernel/src/**` 改动时，需确保 `kernel/package.json` 版本号高于上游基线版本，且合并后依次验证 `npm run typecheck`、`npm run build`、`npm --prefix kernel test` 与 `tests/verif-subset-guard.test.ts`。
