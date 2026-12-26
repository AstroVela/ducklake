# DuckLake＋Vortex 总设计与 roadmap

本文是 DuckLake＋Vortex 实时向量检索的统一设计入口。R7 的本地验证以 `dev/ducklake-vortex` 的 `6ad7f927` 为基线。R6 的 PostgreSQL 接入、B/F/T 混合查询、B 换代、版本回收及缓存重启验收已由 #120–#123 合入 `dev/ducklake-vortex`（`9ded5428`）。#124 的 MinIO HTTPS／STS 与显式 AWS 验收入口、#125 的固定 SIFT-Small 三级缓存负载也已合入（`0786844`）。`eb8216da` 是早期 #120 接入实验的历史提交。分项验证文档保留各次实验的历史，本文说明当前方案、能力边界和后续顺序。

本文是随代码维护的仓库总纲。初稿阅读副本见 [ChatGPT Page](https://chatgpt.com/space/page_0c2fa263e4dc81919bfaea100e8008cd)。

**本地原生基本链路已实现并通过端到端验证。** 已支持提交后即时查询、后台 flush、独立 B 段构建、选择性合并、数据重写、受事务保护的 GC 和崩溃恢复。生产使用静态 SPFresh。R7 的本地验证构建提供显式 SQL 入口，用实际 SPFresh 增删并在 DuckLake 事务内发布 generation、增量游标和覆盖水位。持续写入稳态验证继续暂缓。

## 1. 基线与设计范围

本统一设计首次合入 `dev/ducklake-vortex` 的提交为 `d0c3a5f7ffb9fa71591ac7b9b5a9de0ba517993b`。#71（`ff367dbd`）合入实际查询快照和维护计时，#72（`deb91458`）合入源保留查询优化和 worker 等待计时，#73（`dfd6bd30`）合入事务结束后的 GC 唤醒。#74 已将 policy/backlog 查询合并的撤回结论和历史证据链接合入开发分支，其生产 `src/` 与 `dfd6bd30` 一致。安装态回归及长测各自对应的提交见第 9 节。[开发基线](https://github.com/AstroVela/ducklake/commit/d0c3a5f7ffb9fa71591ac7b9b5a9de0ba517993b)

#84 增加 inline FLOAT／DOUBLE 的显式浮点解析，并以 Float64 累加密集向量的平方 L2，再返回 Float32 距离。确定性测试覆盖 1／8／128／4,096 维以及 B/F/T、过滤和实际 ReadView，沿用既有资源及召回门槛。[数值修复与功能矩阵](native-vortex-functional-matrix.md)

#88 为原生查询私有副本登记所有权，增加活跃文件锁和有预算的显式崩溃回收。[查询 scratch 生命周期](native-vortex-query-scratch-lifecycle.md)

开发基线 `1848e868` 已合入 #89 的请求 UUID 校验和原子表退休。#90 在原生快照过期事务中清理失去最后一个历史引用的表级配置。[#89 合入提交](https://github.com/AstroVela/ducklake/commit/1848e868c6f1dfce47d1debdb772292cced2ae2c) · [退休后的原生历史与物理回收](native-vortex-retired-history.md)

#91 为远程对象登记、原子发布、跨 owner 引用保护及回收定义协议，并用可执行模型验证有界交错。[R6 远程发布协议与独立模型](native-vortex-remote-publication.md)

#92 增加独立的 PostgreSQL／S3 broker 原型，用隔离服务验证原子发布、签名票据、读者 pin 和精确版本回收。[R6 后端与组件验收](native-vortex-postgres-s3-backend.md)

#93 复用 broker 的 PostgreSQL 事务，在独立组件中验证类型化元数据、表 UUID 和完整 uint64 请求 epoch。验收覆盖原回执、原子退休与同名重建。[类型化元数据验收](native-vortex-postgres-typed-lifecycle.md)

#94 将 typed UUID、字段和源快照绑定到 source、generation、发布与 ReadView。组件回归覆盖跨 UUID 隔离、规范引用的原子退休、旧视图和精确版本 GC。[身份与 ReadView 验收](native-vortex-bound-readviews.md)

#95 在新建 `layout=1` schema 上增加 reader session、精确版本 GET 授权、持久副本验收和受预算的 pin 回收。[Reader session 验收](native-vortex-reader-sessions.md)

已合入的本地生产链路验证范围为单进程独占 native DuckDB 元数据目录、本地受管 POSIX 文件、无分区／未加密的固定业务 schema、Float32 有限向量和平方 L2 距离。并发客户端与后台维护位于这一所有权范围内。

```sql
CREATE TABLE lake.items (
    id BIGINT,
    embedding FLOAT[],
    category VARCHAR,
    payload VARCHAR
);
```

受管写入要求非 NULL `id`；`category`、`payload` 可以为 NULL。当前不是任意 schema、距离度量或 SQL 谓词的通用向量优化器。

本设计继承[原 Iceberg＋Vortex RFC](https://chatgpt.com/space/page_5ee0f8c698d08191a17198d45d152362)中“可查询增量＋不可变文件＋异步索引”的方向，以及参考 Qdrant 的 segment 生命周期和后台 optimizer 分工。实际落地改用 DuckLake 原生事务、inline 数据、删除可见性和元数据 WAL；原 RFC 的独立 WAL、HotVersions、Iceberg 物化与 ServingManifest 不能据此标为已实现。

## 2. 总体架构与职责

| 组件 | 当前职责 |
| --- | --- |
| DuckLake | 业务行与删除版本、事务快照、inline 数据、文件清单、写入回执、索引与维护元数据 |
| Vortex 文件 | 保存落盘后的向量和业务列；保留可验证的物理文件身份 |
| vortex-index／SPFresh | 从不可变物理输入构建、封存和查询静态 ANN generation |
| ReadView | 固定一次查询的原生快照、B/F/T 分区、可见性及资源所有权 |
| optimizer／maintenance | 阈值触发 flush、建索引、合并、重写，以及受预算限制的恢复与回收 |
| Vane 原生 provider | 通过安装后的 `vane.connect()` 暴露 SQL 入口；C++ 经 Rust ABI 调用 Vortex 查询核心 |

```mermaid
flowchart TD
    W[受管 upsert / delete 批次] --> D[DuckLake 原子提交：行、删除版本、回执]
    D --> T[T：已提交 inline 向量]
    D -->|直接落盘| F
    T -->|后台 flush| F[F：尚无 ANN 的 Vortex 文件]
    F -->|独立静态构建与原子发布| B[B1、B2、B3：已索引不可变段]
    D --> R[捕获一个 committed ReadView]
    T --> R
    F --> R
    B --> R
    R --> Q[按同一可见性和 category 条件检索]
    Q --> A[B：ANN；F/T：精确距离]
    A --> K[统一排序、全局 top-k、同视图取业务列]
    B --> C[选择性合并 / 数据重写 / 退休]
    C --> G[事务与所有权保护下的 GC]
```

T/F/B 是**同一份逻辑数据在某个 ReadView 下的物理分区**，不要求客户端切换查询 API，也不要求最新写入等待 ANN 建成。F/T 的精确计算是预定查询路径；ANN 出错或结果不足不会触发扫描重试。

## 3. 数据状态与身份

| 状态 | 含义 | 查询方式 | 后台变化 |
| --- | --- | --- | --- |
| T | 已提交、尚未 flush 的 inline 数据 | 原始向量精确计算 | 达到策略阈值后 flush 到 F |
| F | 已落 Vortex 文件、尚未被当前 B 覆盖 | 原始向量精确计算 | 达到阈值且至少 65 个物理行后构建 B |
| B | 被已发布静态 generation 覆盖的文件集合 | 对可见且匹配的行执行 ANN，候选重新计算距离 | 选择性合并、数据重写、退休 |

命名索引允许 **零 B**。空表、只有 T、只有小 F、首次构建中和多 B/F/T 都使用同一个命名查询。小尾部可以继续留在 T/F；不会为了建 ANN 填充数据或放宽 65 行下限。

需要区分四种身份：

- 业务 `id` 表示逻辑键；受管写入中每个键只有一个当前版本。
- DuckLake `snapshot_id` 决定查询可见的逻辑版本，也包括只改变物理布局的快照。
- 文件 ID、URI、内容摘要、物理行数及行地址标识实际索引输入；绑定还校验表 UUID、向量字段 ID、类型、维度和距离度量。
- 索引 catalog revision 与 generation 标识索引发布状态；它们不等于业务快照号，也不使索引自动拥有最新删除可见性。

当前 catalog 使用严格的 manifest-v3 表示，支持零 B；格式或绑定不匹配直接失败，不提供旧格式兼容解码。详见[基本链路](native-vortex-basic-flow.md)、[多 B 段](native-vortex-segments-proof.md)及[原生 ReadView 实现](../src/storage/ducklake_vortex_read_view.cpp)。

## 4. 写入、ACK 与幂等

推荐业务入口是显式注册后的受管 mutation API：

1. 初始化索引、optimizer 和写入 catalog，在空表建立带维度的零 B 定义。
2. 调用 `ducklake_manage_vortex_writes` 注册空表所有权；配置写入预算与后台策略。
3. 调用 `ducklake_mutate_vortex_batch`，提交请求 ID、完整 upsert 行、待删除 ID 及创建请求时保存的表 UUID 和 epoch。
4. 在同一原生事务内删除旧版本、插入 upsert 新行并登记回执，提交后返回 ACK。原生内联策略决定新行在提交时位于 T，还是直接落盘进入 F。仅删除的批次处理删除与回执。

upsert 是整行替换。一个批次内 upsert/delete 的 ID 必须非 NULL 且互不重复。同一个 ID 同时出现在两类操作中会失败。回执包含 `table_uuid, request_id, payload_hash, row_count, snapshot_id, request_epoch`；`row_count` 是请求操作数，删除不存在的键也计入。没有实际数据变化的删除可沿用当前快照号，但回执仍持久提交。

幂等身份为 `(table_uuid, request_epoch, request_id)`。同一 epoch 内，相同内容重试返回原回执；更改内容复用请求 ID 会失败。重放旧 upsert 不会复活后来删除的数据，重放旧 delete 不会删除后来新写入的版本。提交冲突向客户端返回，内部提交重试次数为零；客户端可在新事务中显式重提同一请求。

受管表拒绝普通 SQL INSERT/UPDATE/DELETE、append API，以及 schema、rename、drop 变更；flush、重写与回收通过已有内部授权路径执行。非受管表保留普通 SQL／append 语义。这里复用 DuckLake 原生 MVCC 和元数据 WAL，没有第二份写入 WAL 或独立的逐键版本目录。

回执记录上限为**每个元数据 catalog 合计 100,000 条**，没有自动过期。快照过期与源文件 GC 各自独立。新表从 epoch 1 开始，客户端随请求保留原 UUID 与 epoch。显式 advance 在同一原生事务内递增一个表的 epoch 并移除它的旧回执。旧 epoch 的请求返回 `EXPIRED_REQUEST`。详见[受管写入](native-vortex-keyed-writes.md)和[请求 epoch](native-vortex-request-epochs.md)。

append、mutate 和 epoch 推进在读取回执前核验表 UUID。同名新表有自己的 UUID 和回执窗口。显式退休在一笔原生事务中提交 DROP、释放目标 UUID 的回执、策略与索引引用。待恢复的 build／rewrite、启用的策略或仍在执行的优化器任务会阻止退休。旧读者继续按其快照读取。[表 UUID 生命周期](native-vortex-table-uuid-lifecycle.md)

## 5. 一次查询如何覆盖 B/F/T

查询捕获一个独立的 committed ReadView。该视图一次固定源文件、已提交 T 行、原生删除可见性、B generation 和资源所有权。查询使用请求中的业务条件过滤该视图。

执行顺序：

1. 校验当前索引定义与物理输入绑定，把源数据划分为互不重叠的 B、F、T。
2. 在各分支 top-k **之前**应用该快照的删除可见性和业务过滤条件。
3. 每个 B 查询静态 ANN；F/T 对原始向量计算平方 L2 距离。
4. 用所持有的向量重新计算 B 候选距离，与 F/T 合成一个全局 top-k，按稳定物理行顺序打破距离相同的平局。
5. 从同一个 ReadView 取回类型化业务列，避免向量来自旧版本而 payload 来自新版本。

例如，B 中旧 `id=7` 被 upsert 后，旧物理行先被可见性过滤，新行在它所在的 T 或 F 分区参与检索。该机制保证版本与过滤正确性，ANN 召回率仍需要独立测量，结果可以少于 k。

```sql
SELECT id, embedding, category, payload, distance
FROM ducklake_vortex_search(
    'lake', 'main', 'items', 'knn', [0,0]::FLOAT[], 10,
    category => 'A');
```

当前只有命名参数 `category` 的区分大小写等值条件是原生业务预过滤；外层 SQL `WHERE` 只过滤已返回命中，不等价于任意谓词下推后的 top-k。

`ducklake_vortex_search_diagnostics` 使用同一执行结果，固定返回一行，由 JSON 文本 `diagnostics` 和类型化 `hits` 列表组成。即使零命中也能记录实际 `native_capture.snapshot_id`，供验证 oracle 选择本次调用捕获的版本。普通 search 返回上面的五个业务／距离列。[实际查询快照回归](../test/vane/test_vane_native_vortex.py)

已捕获视图持有源字节、T 行和私有 generation lease。规范路径上的文件或索引经过 GC 后，旧视图仍可查询和延迟取列；新视图必须重新验证当前文件。当前会持有／复制受限输入，尚未完成大规模完全 out-of-core ANN 查询。详见[原生 ReadView 验证](native-vortex-read-view-proof.md)及[SQL 查询入口](../src/functions/ducklake_vortex_search_function.cpp)。

## 6. 后台索引与物理维护

### 6.1 独立构建与原子发布

普通追加只把新 F 构建为 B₂，保留 B₁ 的 generation、描述符、产物内容和修改时间。B₁ 的身份校验仍有读取成本；“不重建旧 B”不表示发布过程完全不访问旧 B。

重型构建在元数据事务和发布锁之外执行。候选 generation 经过封存、输入／产物校验，再以 expected revision CAS 原子发布完整段集合。失败、取消或并发发布冲突不会暴露半套索引。发布成功但响应丢失时，恢复检查持久发布身份，不重复构建已经提交的 generation。

### 6.2 三段预算下的选择性合并

当前最多三个 B，所有段共享物理行、源字节、向量字节与产物预算。optimizer 先处理符合策略的重写、裁剪或退休，其次处理达到阈值的 flush，再检查 F 是否达到建索引条件。进入建索引阶段时，如果段槽已满，先选择两个最小 B 做独立合并，未选中的 B 保持不变。后续任务重新检查输入，再将 F 构建成新 B。

索引合并保留源文件与物理行地址，因此**不会释放已删除版本占用的源物理容量**。显式全量重建仍可由操作员调用；普通增量路径不依赖每次重建全部 B。

### 6.3 数据重写、稀疏段与退休

启用数据 compaction 策略后，按已有阈值选择可回收候选：

| 选中 B 的剩余可见行 | 计划 |
| --- | --- |
| 0 | 退休该 B；源文件继续遵守原生快照保留规则 |
| 1–64 | 显式重写为 F，不构建 SPFresh generation |
| 至少 65 | 重写可见源数据并构建替代 B |

整文件已不可见时还可走已验证的文件裁剪路径。原生文件清单和索引引用在同一发布事务更新，未选中 B 不变。`rewrite_f` 在规划时显式选择，不由 ANN 失败触发。

flush 或物理重写先取得现有受管写者 reservation，再重新探测和登记任务，持有至提交或回滚。这样既能计入等待期间提交的 mutation，也能保护重新选定的输入。该范围会影响前台 ACK 等待。独立 B 构建和索引合并允许受管写者继续提交。当前没有生产写延迟保证。

详见[选择性合并](native-vortex-segment-merge-proof.md)、[索引与数据重写](native-vortex-index-rewrite-proof.md)、[稀疏 B→F](native-vortex-sparse-rewrite-proof.md)、[文件裁剪](native-vortex-prune-files-proof.md)及[规划串行化](native-vortex-rewrite-planning.md)。

## 7. GC、事务保护与崩溃恢复

### 7.1 三类回收与共享预算

maintenance 复用现有单 worker，对 build 恢复／回收、退休 generation、源快照／文件回收共享每轮对象与字节预算，并轮换首先服务的类别。预算计算完成的回收对象／字节，不是所有校验读取、WAL 写入、线程数或进程 RSS 的上限。文件大于剩余字节预算时继续待处理，不绕过预算删除。

源保留策略默认关闭，显式开启后是 **catalog 范围**，会影响同 catalog 的非向量 DuckLake 表。快照保留数量与最小年龄必须按业务设置；测试中的保留两个快照、年龄零不属于生产建议。

### 7.2 删除前重新检查

源 collector 按以下顺序关闭入口：**publication exclusive → ReadView capture admission exclusive → transaction-start gate exclusive → 普通事务检查**。readiness 探测不能代替删除前的独立检查；仍有普通事务就暂缓，不穿透长事务删除文件。

源保留启用后，worker 用 `EXISTS` 探测是否有可过期快照、排队文件或持久删除意图。就绪检查排除有限 ReadView 和 source-status capture 的私有事务。实际回收仍会收紧 capture admission，等正在进行的 capture 结束，再保护事务入口并重新检查。[有限 status 读取](native-vortex-status-read-admission.md)

只回收原生删除队列和持久删除意图登记的受管文件，不扫描目录后猜测 orphan。删除前校验受管根目录、路径／文件类型、引用、文件身份、大小与 SHA-256，拒绝符号链接等不满足所有权条件的对象。意图先提交，再 unlink 并同步父目录，最后原子确认队列、意图和统计。仅已登记意图允许恢复时处理“文件已不存在”。

### 7.3 事务结束后的唤醒

#73 在观察到阻塞事务时原子登记一次性回调。观察到的事务首次结束后，在事务管理器锁外通知 worker；通知只请求重新探测，不授权 GC。新的／剩余事务、引用和文件身份仍需重新检查。

回调绑定弱 runtime 引用和 maintenance profile 身份，取消或被新 registration 取代后忽略。wake epoch 防止通知发生在探测结束与进入等待之间而丢失；既有 100 ms idle wait 和预算保持不变。

### 7.4 维护观测

源保留 status 在同一事务内先读取策略，再汇总可过期快照、排队文件和删除意图。按 #74 的 A/B 结论，maintenance policy 与实际 build/generation backlog 在同一元数据事务内由两条语句分别读取。[维护查询 A/B 决策](native-vortex-maintenance-probe-ab.md)

`ducklake_vortex_maintenance_profile('lake')` 按湖与元数据挂载标识读取进程内计数。已有 profile 时返回 18 个阶段，包含维护各阶段、`loop_wait_timeout`、`loop_wait_wake` 和 `source_transaction_wake`，每行给出 `profile_id`、`stage`、`calls`、`total_ns` 与 `max_ns`。事务结束唤醒在完成事务的线程上计时，可与 worker 活动重叠。父阶段也包含子阶段耗时，用这些指标可定位耗时来源。[维护阶段实现](../src/storage/ducklake_vortex_optimizer.cpp)

### 7.5 持久状态与恢复边界

原生元数据保存命名索引、generation／引用、build／rewrite 所有权、optimizer／maintenance 策略、写预算、受管表、请求回执、源保留策略和删除意图。候选产物与删除意图遵守持久登记协议，不把任意残留目录当作可接管工作。

提交前失败回滚，提交后丢失 ACK 通过回执／发布身份核对。原生元数据 WAL 恢复已提交状态；进程重启本身不启动后台工作，需要显式 `ducklake_resume_vortex_optimizer` 和 `ducklake_resume_vortex_maintenance`。错误或取消停止对应调度；resume 重新检查持久状态和输入，不静默重放失败任务。

查询在创建私有副本前登记 owner，打开的 ReadView 持有活跃文件锁。进程退出后，调用方用诊断里的 `scratch_root` 为对应 catalog 显式回收，沿用每次最多 16 个对象、64 MiB payload 的上限。删除意图可在中断后续接。受管源文件、generation、调用方 JSON 和原生 WAL 各自遵循原有生命周期。[私有目录的所有权与清理](native-vortex-query-scratch-lifecycle.md)

详见[源保留与删除协议](native-vortex-source-retention.md)、[事务完成唤醒](native-vortex-transaction-gc-wakeup.md)、[自动全链路与 SIGKILL](native-vortex-automatic-flow.md)。早期 proof 中被后续更改的锁顺序、段数或 manifest 版本，以本基线代码及后续文档为准。

### 7.6 表退休后的原生历史与物理回收

逻辑退休后，保留快照仍可引用旧 table ID、表级配置和原生 inline 表。catalog 的保留策略允许最后一个相关快照过期时，原生事务一并删除旧表历史与表级配置，并释放对应的 inline 表。事务回滚会同时恢复这些对象。同名重建表和其他活跃表按各自的 table ID 保留历史与配置。

源文件和 generation 继续分别按删除意图、引用及对象／字节预算回收。原生 metadata checkpoint 后，后续表可以复用释放的块。验收分别记录被删除的文件及字节、原生块复用、数据库文件和 WAL 的实际大小。[回收与重开契约](native-vortex-retired-history.md)

## 8. 资源边界与运行入口

以下是当前原型的硬边界，不是生产容量承诺：

| 项目 | 当前边界 |
| --- | --- |
| 向量 | Float32，有限分量，维度 1–4096，平方 L2 |
| 查询 k | 1–64 |
| 新建 SPFresh B | 65–100,000 个物理行，并满足其他全局预算 |
| B 段数 | 每个命名计划最多 3 个 |
| 物理行／向量 | 全局最多 100,000 行、64 MiB 向量；维度 d 的行上限还受 `floor(64 MiB / (4*d))` 约束 |
| 编码源／索引产物 | 分别全局 64 MiB，不按 B 段数倍增 |
| catalog manifest | 1 MiB |
| mutation 批次 | 1–1,000 个操作，规范化内容最多 4 MiB |
| 请求回执 | 每个元数据 catalog 合计 100,000 条。显式推进目标表 epoch 释放该表的旧回执 |
| T/F 写入配额 | 显式配置。可见 T 按 `4*d+64+UTF8(category)+UTF8(payload)` 计费，F 按实际编码文件计费，提交前重新检查 |
| 保留 inline 历史 | 64 MiB，和当前物理输入共享行／向量上限，包含已结束但尚未 flush 的版本 |

逻辑删除可复用可见 T 配额，保留的 inline 历史和源文件物理行继续计费。Flush 将已结束的版本物化为文件。显式重写在原子发布时从当前文件清单移除旧输入，旧读者仍可通过原有事务和引用保护阻止源文件 GC。[容量核算与边界验证](native-vortex-capacity-admission.md)

没有扩大预算就支持无限数据增长的结论。源／索引 GC 排空也不等于总磁盘有界：回执、原生元数据／WAL、调用方 reference JSON 有独立生命周期。上述输入限额同样不构成进程 RSS 上限。

安装后入口、provider 组合及完整配置步骤见 [Vane 原生接入](vane-native-vortex-proof.md)和[自动链路示例](native-vortex-automatic-flow.md)。当前验证使用非 editable 安装、匹配的 Vane／DuckLake／Vortex providers 和显式 `VANE_RUNNER=local`。本向量路径使用原生 C++／Rust 调用，不为每次查询启动 Python 子进程或进行 JSON 文件交接。普通 DuckLake 的其他 Ray 读路径不等于本设计的分布式 ANN 已接通。

当前依赖身份以 [`vane-native-vortex.toml`](../vane-native-vortex.toml)、[Rust 依赖](../src/vortex_query/Cargo.toml)及 [native CI workflow](../.github/workflows/VaneNativeVortex.yml)为准。历史 proof 的 pin 表对应当次验证。B 段的 ANN 使用 `feat/vortex-index` 分支演进出的 `vortex-index`／`vortex-index-spfresh` 实现。

## 9. 已有验证与仍未关闭的问题

### 9.1 当前实现的确定性验证

#73 的移植候选 `7d8714f8` 使用测试签名 provider 完成安装态验证，包括 59 个 native source 用例、13 个 maintenance 用例及 99 项 maintenance、optimizer 和 source retention SQL fixture 检查。基本链路、批量写入、受管写入、自动维护和停滞诊断套件也通过。候选与合入提交 `dfd6bd30` 的代码树一致，后续 `d0c3a5f7` 的差异仅涉及文档。[#73 确定性检查](native-vortex-transaction-gc-wakeup.md#deterministic-checks)

项目的分项验证覆盖独立 B₂ 构建并保留 B₁、原子发布竞争、取消、实际 SIGKILL、提交后丢 ACK、旧请求重放、普通事务阻止 GC，以及旧 ReadView 在规范文件／generation GC 后继续查询。#73 另外覆盖等待前提交与回滚、剩余阻塞、就绪后新读者、取消与替换 registration。对应入口见第 12 节。

#87 的容量验证覆盖 1／167／168／4,096 维的物理行和向量上限、4 MiB 请求、64 MiB 保留 inline 历史、三个 B 的认证 lease，以及并发提交和崩溃恢复。通用存储和 envelope 解析单独验证。现有容量边界、事务保护和召回门槛沿用。[容量验收](native-vortex-capacity-admission.md)

#88 的确定性用例覆盖普通查询、取消、旧 ReadView 跨规范 GC 和 checkpoint、查询与清理的 SIGKILL，以及显式回收的对象和字节预算。旧读者仍持有私有副本，原生重开保持需显式清理的登记。验证包括现有 16 张 Vortex 元数据表、业务行、快照和文件身份。[查询 scratch 验收](native-vortex-query-scratch-lifecycle.md)

#90 的恢复用例在原生进程退出后，用签名安装包重新挂载同一数据库，逐表比较 28 张原生元数据表、16 张 Vortex 元数据表及实际 inline 表。场景涵盖普通旧读者和私有 ReadView、取消、事务回滚、进程崩溃以及重开后的显式回收。[退休历史验收](native-vortex-retired-history.md)

#91 的协议模型覆盖 40 个固定场景、21 个负对照和两组有界状态探索。固定场景包括源删除在途时的普通事务保护、逻辑中断和 owner 接管。独立 oracle 核对每次提交的回执与源回收后的物理版本。[R6 模型验收](native-vortex-remote-publication.md#有界验证结果)

#92 用真实 PostgreSQL 和隔离 MinIO 验证 broker 对 COMMIT 响应丢失、精确版本删除及服务重启的处理。回归覆盖源回收准入、在途 DELETE、owner 接管和完成后重放。[R6 后端验收](native-vortex-postgres-s3-backend.md#独立验证与故障边界)

### 9.2 历史安装验证与 30 分钟观察

旧堆栈提交 `2a937706` 在撤回查询合并后完成当时的安装态验证，包括 38 个 native source 用例、13 个 maintenance 用例、261 个 SQL assertion block、11 个快照／计时 oracle 测试、5 个文件计量测试和 4 个 A/B 分析测试。同一次资格验证的 Vane base launcher 分进程通过 1,222 个非 Ray 和 32 个 Ray 测试，另有 15 个可选依赖跳过。[历史安装验证](https://github.com/AstroVela/ducklake/blob/2a9377062cddc0c222d8dd99e4d5efee3a298c76/docs/native-vortex-maintenance-probe-ab.md#final-installed-qualification-after-withdrawal)

下表对应旧堆栈提交 `9819016e` 的独立本地 trace。配置为 512 个活跃键、8D、4 个读者，maintenance 每轮 2 对象／64 MiB，T/F 配额分别为 256／1,024 行与 4／64 MiB。当前开发基线的 30 分钟稳态验证继续暂缓。[历史长测](https://github.com/AstroVela/ducklake/blob/9819016e841ea79c8eea054415f4724fa2270e85/docs/native-vortex-transaction-gc-wakeup.md#complete-thirty-minute-observation)

| 指标 | 观察 |
| --- | --- |
| 实际写入阶段 | 1,800.275 秒 |
| 成功批次／mutation 操作 | 1,633／261,280，无拒绝尝试 |
| 查询 | steady 76,160；含 drain 76,595 |
| 实际 ReadView 快照／跨提交窗口查询 | 4,900／4,948 |
| Canary／exploration 最低召回 | 1.0／0.9，均通过既有 0.8 门槛 |
| 停写后 drain | 63.003 秒，通过 90 秒门槛；源快照／删除队列／意图排空 |
| 最终逻辑行／旧请求重放 | 512 行，均通过 |
| 写入结束 eligible snapshot 积压／峰值 | 613／614 |
| 写入阶段积压拟合斜率 | **+16.95 个快照／分钟** |

该次历史长测在停写后排空，写入阶段的 eligible snapshot 积压仍在增长，**长期维护稳态仍待验证**。写入期间 source GC 的 wall time 为 192.593 秒，元数据和快照过期计时分别为 73.707 秒和 70.551 秒。父阶段覆盖子阶段的执行时间，各项用于定位后续实验需要测量的工作。

### 9.3 已撤回实验与开放故障

#74 在旧堆栈的同一只读元数据与任务输入下做 6 个 case、3,840 次主要探测的交替配对 A/B。中／大规模四个 case 的完整读探测中位收益只有 0.17%–1.26%，未满足预设保留标准。开发分支采用撤回结论，完整基准、测试和原候选的长测留在各自归档提交。实际 `DeleteSnapshots` 和整轮 maintenance 的成本需要在执行回收的实验中测量。[受控 A/B 的判定及归档](native-vortex-maintenance-probe-ab.md)

一份早期 512 行／8D 混合负载发生无完成事件的停滞，缺少失败现场栈，仍待定位。后续重放及历史长测完成，原始停滞需要失败栈或确定性回归才能关闭。现有受控栈采集和 watchdog 负责保留现场证据。[开放停滞诊断](native-vortex-stall-diagnostics.md)

当前没有与 Turbopuff 同数据／同硬件／同质量门槛的对照结果，也不能把这些小规模 fixture 的召回推广为任意数据集的质量保证。

### 9.4 R7 原生增删的本地组件证据

R7 本地实验使用实际 RocksDB 和 SPFresh AddIndexSPFresh／DeleteIndex。这轮复验固定 DuckLake `c0fa417` 和 Vortex `42beeb3a`，通过 156 次 ANN 查询比较、47 项拒绝检查和 6 个真实 SIGKILL 边界，fixture 最低 recall 1.0。同步写入执行 posting 页数上限。封存前先检查 64 MiB 文件预算，只读重开后核对 posting sizes 和每个 VID 的可见性，最后复核文件清单。业务已提交而 ANN 落后时崩溃，重开保留 T 数据，完整回执重放不推进业务 snapshot。显式推进后才更新动态实验水位，私有旧视图在 canonical checkpoint GC 后继续查询。[R7 本地原生增删／checkpoint／旧 ReadView](native-vortex-spfresh-updates.md)

该证据覆盖同步 posting 增删、关闭 checkpoint 和私有版本副本。实验发布指针位于本地，生产 SQL／optimizer 使用 `spfresh.static`。整份复制 checkpoint 的性能收益仍待验证。

### 9.5 R7 受控 LIRE 重平衡

#97 的合入提交 `eb2454a1` 使用单线程显式 drain 执行原生 split、merge 和 reassign。在 12 页 posting 上限触发前暂缓该行追加，经 split 后按当前分区恢复。每轮预算为 16 次操作和 64 MiB posting 写入。合入前复验通过 252 次 ANN 比较、676 轮 drain、11 项拒绝检查和 3 个 SIGKILL 边界，最低 recall 为 1.0。原始提交 `01ad28e8` 的 388 轮 drain 和 10 项拒绝属于旧版 #96 基线下的历史结果。[受控 LIRE 的协议与历史结果](native-vortex-spfresh-lire.md)

### 9.6 R7 持久候选与受预算回收

#98 的本地组件在同一提交根保存发布 head、候选和退休状态，绑定 owner、表 UUID、源及目标 ReadView、水位与 revision。原生子进程继承候选文件锁。候选取消后继续保留构建源，直至候选完整回收。恢复根据持久状态判定已提交发布或取消孤儿候选。

在 `eb2454a1` 上复验通过 336 次 ANN 比较、14 个 SIGKILL 边界、84 次 GC、32 项拒绝和 4 项 oracle 对照，最低 recall 为 1.0。水位必须为正整数且在 uint64 范围内。身份类型不符的登记在落盘前拒绝，合法 ReadView 随后可查询同一快照。GC 返回 `PENDING_METADATA` 时保留文件和元数据，显式恢复后按预算继续。registry 上限为 16 个登记和 1 MiB，单轮 GC 按文件、目录、lease 及最后的登记计费，最多 16 项和 64 MiB。实验使用独立的 Python registry，原生动态 provider 与 DuckLake 元数据事务接线留待下一阶段。[持久候选与回收的验收](native-vortex-spfresh-candidates.md)

### 9.7 R7 本地 SQL 原生增量发布

本地验证构建在受管表的已 flush 快照上推进。初建后按物理 RowRef 差集调用原生 SPFresh Add/Delete。当前 generation、增量游标和覆盖水位由同一 DuckLake 元数据事务发布。查询显式指定覆盖快照，打开私有副本后持有该 ReadView。候选恢复、退休和回收沿用现有事务保护和预算。[SQL 发布与恢复验收](native-vortex-dynamic-publication.md)

发布前逐个核对可见 VID 的 posting。确定性验收覆盖初建 posting 达到上限、部分写线程启动失败、同一 catalog 的其他表 DDL、Float32 距离并列与路由溢出、Git 工作树内的 SDK 准备，以及 16 项预算下由 generation GC 释放额度的替换。[边界回归](native-vortex-dynamic-publication.md#确定性验收)

## 10. 统一 roadmap

本表按 DuckLake 实际路线编号。R0–R3 已合入 `dev/ducklake-vortex`，验证范围以第 1、8、9 节为准。R4 的退出条件包括持续写入期间的清理进展。

| 阶段 | 目标与当前状态 | 退出条件／剩余工作 |
| --- | --- | --- |
| R0 原生文件与静态索引 | **已实现并验证**：Vortex 文件、物理身份、静态 SPFresh、原生 ABI、命名索引 | 保持 provider 与依赖闭包可重建，产品发布单独验收 |
| R1 实时基本链路 | **已实现并验证**：零 B、即时 T/F 查询、受管 upsert/delete、回执、ReadView、写入背压 | 固定 schema／单进程范围内已有端到端及恢复证据 |
| R2 多 B 与自动维护 | **已实现并验证**：独立新增 B、三段预算、选择性合并、自动 flush/build | 保持追加不重建未选中 B、同视图全局 top-k 和现有预算 |
| R3 物理回收与读者保护 | **已实现并验证**：重写、稀疏 B→F、退休、意图 GC、旧视图、事务完成唤醒 | 已通过受控取消／崩溃边界；持续吞吐问题转入 R4 |
| R4 长期维护稳态 | **暂缓，未完成**。历史 A/B 候选已撤回，固定 CPU 的 A/A 未达到精度门槛。历史引用诊断测得大输入的路径处理循环平均 30.637 ms | 历史文件名预筛选已撤回，当前路径身份有异名符号链接回归。持续清理与开放停滞仍待验收。当前基线的 30 分钟稳态验证暂缓 |
| R5 容量与产品契约 | **部分完成**。已有浮点、请求 epoch、回执、reference／WAL、容量 admission、私有查询目录和 UUID 退休的确定性验收。退休历史用例覆盖 inline 表、表级配置、源文件、generation 及原生块复用。签名安装态已用 4,096 条 128 维向量核对多 B／F／T 的召回、替换和删除后的可见性，以及同一快照下的 B3 发布、选择性合并和旧 generation 回收。接入 Vortex `dc0b9c5a` 后，10,000 条 SIFT-Small 的原始行序与哈希行序均完成 B1／B2／B3 发布。签名安装态 800 组查询全部达到 0.8 门槛，普通和稀有过滤的最低 recall@10 分别为 1.0 和 0.9。F→B3 绑定同一业务快照。384 维 Qdrant 文档嵌入验证了 64 行尾批拒绝、65 行尾批发布，400 次对照中有 28 次 `article` 过滤低于 0.8 门槛，漏项落在原 head 探测范围之外。接入 Vortex #39 后，签名安装态的 400 组 SQL 全部达标，两个阶段的最低过滤 Recall@10 均为 0.9。删除与类别替换通过 B/F/T 可见性验收。30,000 条 SIFT 向量的签名 SQL 在 48 次有匹配的稀疏查询中用满 4,096 次检查，34 次低于召回门槛，漏项均对应未进入合格判断的 head。接入 Vortex #40 后，同一封存 ReadView 的 48 条稀疏查询 Recall@10 均达到 1.0，24 条无过滤对照逐项一致。384 维的 400 组查询、B/F/T 可见性和源文件回收后的旧 ReadView 均通过。同一封存 B 的 64／65／128 个首选归属 head 验证中，64 个时 48 条查询均为精确 Top-10。超过 64 个时，96 条有界 BKT 查询中有 28 条低于 0.8，均用满 4,096 次叶检查且 posting 数低于 64，漏项的归属 head 未进入资格判断。Vortex #41 签名候选通过 472 组 SQL 配对。384 维两个阶段的 `article` 最低 Recall@10 均由 0.9 升至 1.0，SIFT 稀疏对照和源文件回收后的旧 ReadView 通过。原生扩展矩阵仍有 5 个集中布局查询低于 0.8。[固定数据集召回](native-vortex-recall-baseline.md) · [SIFT-Small 验收](native-vortex-siftsmall-recall.md) · [Qdrant 文档嵌入验收](native-vortex-qdrant-docs-recall.md) · [过滤路由签名 SQL 验收](native-vortex-spfresh-filtered-sql.md) · [稀疏过滤触顶验收](native-vortex-spfresh-sparse-cap.md) · [归属 head 直达签名接入](native-vortex-spfresh-direct-sql.md) · [归属 head 上限召回](native-vortex-spfresh-owner-boundary.md) · [过滤排序签名接入](native-vortex-spfresh-ranked-sql.md) | 集中 256／512 行过滤用满 64 个 posting 时的召回、更大数据的路由质量、延迟与吞吐，以及长期磁盘和 RSS 容量仍待验证 |
| R6 云端与分布式 | **原生混合查询、B 换代与版本回收已通过本地端到端验收并合入 `dev/ducklake-vortex`（#120–#123，包括缓存重启验收）**。普通 PostgreSQL `ATTACH` 固定一个快照，合并 S3 上已发布的 B、同节点 Vortex 文件 F 与 PostgreSQL 内联行 T。[原生混合查询](native-vortex-postgres-attach.md) · [Reader session](native-vortex-reader-sessions.md) | #123 完成 SQL worker 有序关闭、重启后的 NVMe 命中和同进程 RAM 命中的独立验证。五轮重启与热读均新增 0 次 S3 请求，单独跟踪确认 RAM 读不访问设备文件。#124 的固定 MinIO HTTPS、临时 STS 凭证、权限、条件写与精确版本回收已通过，并提供独立 AWS 入口。[S3 资格验收](native-vortex-s3-qualification.md) · #125 以 100 条独立 SIFT 查询完成本地配对尾延迟、串行吞吐和逐查询物理分层验证。[三级缓存负载](native-vortex-s3-cache-workload.md) · [热读路径分解与 ReadView 校验](native-vortex-s3-cache-workload.md#ram-热路径分解与-postgresql-往返) · [Broker 准入与原生行号](native-vortex-s3-cache-workload.md#broker-准入与原生行号) · 多客户端及生产网络负载、真实 AWS、HA、固定视图 fan-out 和分布式 top-k 待独立验证 |
| R7 SPFresh 原生在线更新 | **本地发布、测试签名安装态、常规混合查询、后台自动推进与显式串行 split／merge**。原生增删和串行重平衡通过同一发布事务推进 generation、游标和覆盖水位。已有种子索引的后台策略固定读事务，将已落盘的 F 推进到 B。[串行重平衡](native-vortex-dynamic-publication.md#显式串行-lire-分裂) | 验收后台 LIRE 并发，再评估质量与 I/O 收益 |

原 RFC 的静态索引、实时可见、B/F/T、compaction／GC 目标在 R0–R3 有对应实现；其 Iceberg 专属物化、云端 fencing 和分布式 serving 并未因 DuckLake 本地链路通过而完成。保留原 RFC 作为历史来源，本文件作为 DuckLake 路线的总纲。

可增量接收业务更新的链路已实现。新版本提交后位于 T 或 F，T 经 flush 进入 F，F 可构建成独立的静态 B。R7 局部验证用 SPFresh 原生增删推进已 flush ReadView，业务事务和可见性继续由 DuckLake 管理。

## 11. 后续验证

### R4 维护稳态

**候选先验证当前路径身份和错误语义。** 历史文件名预筛选针对旧的词法规范化。当前实现会解析本地符号链接，异名链接仍可引用同一文件。受控 A/B 只接受保留目录项身份、访问检查及出错行为的候选。

旧堆栈 #76 在 12 个场景采集 192 个主样本。4,096 次更新时，两快照过期中位耗时为逐次落盘 197.127 ms、inline 31.230 ms。独立诊断指向 `DeleteSnapshots` 中判断旧数据文件是否仍被保留快照引用的区间查询。开发分支上的基准入口先复验输入恢复与实际回收语义。[历史基准结果](native-vortex-source-gc-cost.md#historical-observations-on-2026-11-06)

旧堆栈 #77 的窗口候选在 1,536 次主要 collector 调用中完成行为检查。两种候选都超过至少一个对照场景的 2% 中位回退门槛，已撤回。下一条候选路线是有序快照查找，测量范围应覆盖元数据传输量、内存和实际 collector。[窗口方案的归档和判定](native-vortex-expiry-interval.md)

旧堆栈 #78 的有序快照查找通过等价性验证，两个目标场景的历史中位收益为 22.926% 和 84.198%。两项仅回收文件的对照分别回退 2.838% 和 2.354%，超过 2% 门槛，描述性区间均包含 1。候选按预设规则撤回。[有序查找归档](native-vortex-expiry-lookup.md)

旧堆栈 #79 用同一二进制采集 3,200 个主样本。完整 64 轮中同时满足区间和分段中位数判据的场景为 5／12，前 16 轮审计为 2／12。原有撤回结论继续有效。[历史 A/A 结果](native-vortex-source-gc-aa.md)

旧堆栈 #80 固定 CPU 6–11，采集 128 个重点主样本。两个重点场景的中位比值在 2% 带内，完整区间分别为 [0.982032, 1.020075] 和 [1.002638, 1.038184]，都未达门槛，完整矩阵按预设规则未启动。当前开发分支上的 affinity smoke 用于核对继承、恢复和回收语义。[固定 CPU 实验归档](native-vortex-source-gc-affinity.md)

旧堆栈 #81 完成 128 次独立诊断及 8 次预热。大输入 collector 均值为 84.165 ms，其中引用 SQL 23.360 ms、COMMIT 6.958 ms、SQL 范围外 36.763 ms。范围外部分包含多个 C++ 环节。开发分支用 smoke 核对当前 SQL 与 checkpoint 清单。[元数据诊断归档](native-vortex-source-gc-metadata.md)

旧堆栈 #82 在固定 CPU 6–11 上完成 128 次引用诊断、8 次预热和 8 项语义检查。大输入的历史 collector 均值为 83.773 ms，其中路径取值、归一化和比较循环占 30.637 ms，结果 Fetch 占 0.774 ms。历史数据来自修正扩展构建配置后的独立运行。当前私有诊断构建观测已合入的路径身份实现，以 smoke 核对当前语义和计时分解。[引用诊断归档](native-vortex-reference-diagnostics.md)

旧堆栈 #83 的文件名预筛选在两个目标场景中位耗时分别下降 5.279% 和 15.700%，但 4,096-inline 过期对照回退 3.8398%，超过 2% 门槛，候选已撤回。开发分支的确定性用例覆盖异名文件符号链接的真实引用和循环链接的解析错误。稳定环境下再恢复 R4 的受控计时。[文件名试验归档](native-vortex-filename-prefilter.md)

1. 从同一检查点恢复独立的元数据和文件副本，保持受管路径与文件身份有效。固定事务时序，核对实际执行 `DeleteSnapshots` 的候选快照、受保护快照、文件队列、删除意图与回收结果。
2. 沿用普通事务、旧 ReadView、取消、崩溃及所有权检查，保持现有对象／字节、T/F 和查询预算。按不同历史规模重放时固定逻辑数据、文件、保留策略和任务输入。
3. 在负载稳定时固定 CPU 6–11、线程设置和配对顺序，预先声明重复次数和计时区间。单独采集引用检查、事务／COMMIT 和剩余元数据工作。沿用父子阶段的计时口径，将诊断样本保存在主样本之外。
4. 选择一个有测量证据的热点做验证性改动，沿用现有格式和出错语义。候选达到预设收益后保留，未达门槛时记录结果并撤回改动。
5. 30 分钟稳态验证继续暂缓。当前长测工具按三个阶段运行，通过查询前后的提交水位进行验证。恢复前先让长测使用查询实际捕获的 ReadView 快照，对齐历史稳态阶段和写入节奏，并将 canary 与 exploration 的 recall ≥0.8 都设为通过条件。保留 90 秒 drain、最终行和旧回执检查。用更长且重复的运行检查后半程积压斜率、清理速率和资源增长，确认维护能跟上持续写入。[当前长测工具](../test/vane/test_vane_vortex_sustained_load.py)

R4 和 R5 的性能验证继续暂缓。

### R7 安装态与常规查询

安装态验收用签名 wheel 加载动态 provider，覆盖依赖闭包、初建、第二批原生 Add/Delete 和新进程重开。常规查询通过 `dynamic => true` 在同一个 ReadView 绑定动态 generation、覆盖水位和当前 F/T 可见行。确定性验证覆盖索引滞后时的删除与替换，以及旧 generation 回收后在途查询所使用的 ReadView。后台 LIRE 并发与整份 checkpoint 的复制成本保留独立验收。[安装态验收](native-vortex-dynamic-publication.md#安装态验收) · [常规查询接线](native-vortex-dynamic-publication.md#常规查询接线)

R7 后台策略复用现有优化器，显式启用后调度已落盘的 F 和已覆盖行的删除。规划和采集共用一个受源 GC 保护的读事务。F 可以先推进，为 T flush 腾出预算。在途发布固定覆盖水位，未落盘的 T 和较新的业务提交由查询合并。取消与提交前后的进程退出沿用原生构建回收和显式 resume。[后台自动推进](native-vortex-dynamic-publication.md#后台自动推进)

显式串行分裂将 #97 的 native split 和相关重分配接入 DuckLake 候选发布。满 posting 验收覆盖旧 VID 和 RowRef、只读重开、取消、提交前后崩溃及 GC 后的在途 ReadView。[显式串行 LIRE 分裂](native-vortex-dynamic-publication.md#显式串行-lire-分裂)

纯删除推进在同一候选链路内验收串行 merge 和退休 posting 的回收。只读 RocksDB 对照检查存活 VID 的当前版本与最近活跃分区，并通过 SQL 核对发布、重开和旧视图保护。[显式串行 LIRE 合并](native-vortex-dynamic-publication.md#显式串行-lire-合并)

串行队列已核对每轮与每候选的预算边界。多次分裂和重扫耗尽候选预算时，SQL 重开后沿用已发布覆盖水位，回收失败候选，并在同一 ReadView 合并 B、F、T 的可见结果。[预算耗尽与恢复](native-vortex-dynamic-publication.md#串行-lire-预算耗尽与恢复)

累计 VID 达到 100,000 后，已提交的 F、T 继续可查询。显式换代从已 flush 的 ReadView 构建连续 VID，并在同一事务发布 generation 和覆盖水位。用例核对提交前后崩溃、GC 后的旧 ReadView 和封存候选回收，并验证普通优化器按实际发布回执恢复和继续执行原生增删。[累计 VID 与换代](native-vortex-dynamic-publication.md#累计-vid-耗尽与显式换代)

### R6 实际文件与远程接线

R6 增加 reader session 的所有权、fencing 与受预算的持久 pin 回收。MinIO GET 释放全局 control 行锁，操作连接存活时回收等待该 session 的 operation lock。Fence 推进后禁止新的 GET 授权和副本验收，已授权的单次精确版本 GET 与已持久验收的副本可以晚于 fence。普通事务的源保护继续适用。STOP 与协议元数据累积的容量边界仍待验证。[Reader session 契约](native-vortex-reader-sessions.md)

PostgreSQL／MinIO 的原生验证覆盖按需 SPFresh posting 读取、并发更新 T、删除 F 行，以及临时移开已打开的 F 路径。历史查询与每个当前快照的结果分别和普通 DuckLake SQL 对照。热读重跑新增 0 次 S3 请求。[原生混合查询验收](native-vortex-postgres-attach.md#verification)

B 换代验收使用真实 DuckLake compaction、快照过期和物理文件清理。换代后的 SQL 使用新 revision，在途查询从原 S3 版本继续读 B，并用已打开的文件描述符读被清理的 F。旧查询结束后，R6 回收旧 source、index 和 manifest 的精确版本。[原生 B 换代验收](native-vortex-postgres-attach.md#base-replacement-and-cleanup)

同一 10,240 行快照，在两核条件下完成五轮无跟踪原生 SQL 测量，另有一轮独立的设备逻辑读取跟踪。每轮全冷读发出 54–55 次 S3 Range GET，共 3,217,824 字节。有序关闭缓存并确认其文件页全部逐出 RAM 后，新进程首查新增 0 次 S3 请求。独立跟踪记录该首查对缓存设备进行 807 次逻辑读取、返回 6,520,832 字节（含恢复）；同进程热读的设备逻辑读取和 S3 请求均为 0。冷读、NVMe 重启首查和 RAM 热读的无跟踪中位延迟分别为 1,176.042、698.611 和 670.001 ms。[NVMe 重启验收](native-vortex-remote-static-b.md#sql-worker-restart)

在同一 R6 adapter 上新增显式 MinIO 与 AWS 资格入口。隔离 MinIO 的 HTTPS、短期 STS session、前缀权限、条件写、checksum、精确版本读／GC 及原生 B 换代已通过；换代前后两次原生 Top-5 与普通 SQL 一致，均实际包含 3 条 B、1 条 F、1 条 PostgreSQL 内联 T，并验证同一 T 跨换代可见；验收记录 MinIO 与 AWS 的删除／版本列表授权差异，不将本地结果当作 AWS 证明。[S3 资格与复现](native-vortex-s3-qualification.md)

#125 的固定 SIFT-Small 负载包含 10,000 条 128 维库向量（B/F/T = 9,800/192/8）及 100 条独立 Top-10 查询（50 条类别过滤）。最低／平均 Recall@10 为 0.800／0.991，100/100 条达到独立物理分层门槛。两核单客户端冷读、NVMe 重启首查、RAM 热读的 p95 分别为 2267.913、853.203 和 779.254 ms；两个热阶段均新增 0 次 S3 范围 GET，独立跟踪确认 RAM 查询也不访问 Foyer device。固定四查询 trace 另有闭环吞吐结果。[三级缓存负载验收](native-vortex-s3-cache-workload.md)

#126 在相同数据上单独测量 RAM 热路径。首轮 100 条查询中，ReadView 重检占端到端耗时的 52.6%。每次重检的 SQL 从七条减至两条，先锁定 control，再读取完整校验证明。每条查询花在重检上的时间平均由 320.855 ms 降到 175.541 ms，RAM 诊断查询 p95 从 771.236 ms 降到 574.692 ms。两轮均使用 `--profile-warm`，详见[阶段数据与对照边界](native-vortex-s3-cache-workload.md#ram-热路径分解与-postgresql-往返)。

#127 使用 R6 typed layout 4 和 `bound-manifest-v2`，从固定快照的 B 文件行数及删除掩码恢复偏移。两组 MinIO 对照交换了基线和候选版的执行顺序，每轮 100 条查询。准入均值分别下降 55.8% 和 62.5%，RAM 均值分别下降 9.5% 和 18.8%。三个阶段的 p99 在第一组都上升，在第二组都下降。四轮的 Top-10 和召回一致。参见[换序复测](native-vortex-s3-cache-workload.md#交换运行顺序后复测尾延迟)和[发布边界](native-vortex-postgres-attach.md#publication)。

新增完整 ReadView 重检事务计时。准入后的每次成功重检从五次同步调用减为四次，仍逐次锁定 control 并读取证明。两轮各 100 条查询，RAM 每条查询的重检事务均值从 261.860 降至 243.575 ms，RAM p95 从 513.561 降至 500.973 ms。冷读 p99 上升，固定 RAM 闭环吞吐下降。参见[重检事务与 B 文件开销](native-vortex-s3-cache-workload.md#readview-重检事务与-b-文件开销)。

固定 SPFresh 元数据改为有界批读，posting 继续按需读取。固定样本的 B 打开阶段从每条 57 次授权重检降至 29 次。两轮各 100 条查询，打开阶段 p95 从 117.485 降至 100.613 ms，三级缓存端到端均值都上升。随后将前 32 个 ID 在两版上相邻执行并轮换先后顺序，31 条打开更快，三级缓存端到端均值都下降。两组对照均逐条少 6 次冷读索引范围请求，回源字节数相同。参见[元数据批读与相邻对照](native-vortex-s3-cache-workload.md#b-文件与索引打开分段及元数据批读)。

节点可以复用一代 SPFresh 已校验私有文件、行映射和路由，每次查询仍重新绑定 posting 读者。32 对同快照查询的结果一致。RAM 重查的 provider 打开均值从 22.856 降至 4.736 ms，32 对都更快。端到端 RAM 均值下降 8.9%，NVMe 重启首查均值上升 1.1%。参见[路由复用的边界和实测](native-vortex-s3-cache-workload.md#spfresh-私有文件和路由复用)。

B、F 最终命中行按文件各扫描一次业务列，重复文本按出现次数计费，跨文件核算完共享预算后按排名复制结果。32 对本地查询的排序和业务列取回均值由 97.722 降至 64.042 ms，该阶段重检总数从 2,904 降至 1,576 次。端到端 RAM 均值下降 6.5%，NVMe 首查均值下降 6.8%，冷读均值下降 1.4%。有序结果与召回一致，冷读回源字节相同，源文件请求合计多 3 次，详见[业务列取回对照](native-vortex-s3-cache-workload.md#排序和业务列取回的单次投影)。

B 源文件与索引固定元数据在每个授权检查点只向当前读者的 broker 发起一次重检。两轮各 32 对本地查询，第二轮对调每个 ID 的先后顺序。每轮 B 候选复算的重检从 1,604 降至 802 次，64 对复算全部更快，合并均值由 62.508 降至 35.145 ms。RAM 重查均值下降 18.9%，首轮 RAM 和第二轮 NVMe 首查的 p95 上升。参见[候选复算与换序对照](native-vortex-s3-cache-workload.md#b-候选复算与缓存读者校验)。

NVMe 重启首查与同进程 RAM 重查可以单独或同时采样。100 条本地查询中，两种状态的 p99 查询耗时最多的阶段都是读者准入。按端到端耗时分组，最慢 5 条与其余 95 条的准入均值差分别为 319.355 和 199.895 ms，其中 PostgreSQL 建连与设置搜索路径占 181.765 和 167.869 ms。NVMe 最慢查询的复算读取窗口合计 1,019.006 ms。参见[分段数据和关闭计时对照](native-vortex-s3-cache-workload.md#重启首查与同进程重查的尾延迟)。

静态 B broker 的私有操作连接覆盖会话登记、视图捕获和范围读取，每条成功请求的 PostgreSQL 建连从 5 次减到 3 次。生命周期锁和清理仍各有独立连接。32 个查询 ID 的配对诊断中，NVMe 重启首查和 RAM 重查的准入均值分别下降 23.0% 和 21.6%，各 31 对更快。关闭计时并对调顺序后，首查和重查的端到端均值分别下降 3.6% 和 1.8%。两轮的 RAM p95 变化方向不同。参见[连接复用与配对测试](native-vortex-s3-cache-workload.md#单次查询内复用-postgresql-连接)。

静态 B 首次打开时边写私有文件边校验，同进程按索引版本和完整对象身份复用一代元数据和路由。命中仍检查当前读者授权、重新绑定 posting。32 对本地查询中，NVMe 首查和 RAM 重查的 B 文件与索引打开均值分别下降 12.6% 和 48.2%。关闭计时并换序后，RAM 重查端到端均值下降 8.0%，NVMe 首查均值和 p95 分别上升 0.9% 和 2.2%。参见[已校验元数据复用和配对结果](native-vortex-s3-cache-workload.md#复用已校验的索引元数据)。

固定元数据读者只覆盖清单末块之后至 posting 起点的范围。在当时的实验中，Vortex 将最多 16 个 4 KiB 校验块放入一个 64 KiB 缓存条目，命中与填充均逐块校验。32 对本地测量中，窗口读取均值由 31.654 降至 14.752 ms，重启首查的 B 文件与索引打开均值下降 29.0%。关闭计时并换序后，重启首查端到端均值下降 3.0%，p95 上升 0.5%。两轮冷读 p95 都上升。参见[窗口拆分与完整 SQL 对照](native-vortex-s3-cache-workload.md#固定元数据的缓存条目与校验粒度)。

静态 B 在单个读视图内复用一条 S3 连接，每次 GET 仍独立签名、鉴权和校验。在本机 MinIO 上，第一轮 32 条冷读的建连次数从 2,276 次降至 32 次，p95 下降 30.3%。关闭分段计时并反转配对顺序后，冷读 p95 下降 23.5%。两轮各有 31/32 对更快。NVMe 首查均值与 RAM 重查 p95 的变化方向均有反转。参见[冷读对照和回源计时](native-vortex-s3-cache-workload.md#单个读视图内复用-s3-连接)。

静态 B 和 ATTACH 将每次读视图重检合并为一次 PostgreSQL 往返，控制行锁与 pin 查询各自取快照。两轮各 32 对的本地诊断中，扣除 broker 范围读取后的冷读均值分别下降 15.0% 和 14.5%，p95 分别上升 14.7% 和下降 19.1%。关闭计时的对照轮中，端到端冷读 p95 下降 22.3%。参见[读视图重检与冷读对照](native-vortex-s3-cache-workload.md#单次往返完成读视图重检)。

固定元数据缓存条目已对齐 1 MiB 读取窗口。快照捕获在同一事务中确认辅助表全空且整表可读后省去相关查询。broker 合并读者登记和准入期间的部分 SQL。两轮各 32 对本地冷读中，三项合计 p95 分别下降 26.2% 和 23.1%。固定元数据读取的 p95 分别下降 0.4% 和上升 17.5%。关闭计时后，端到端冷读 p95 下降 8.9%。参见[分段对照和独立回放](native-vortex-s3-cache-workload.md#固定元数据读取和快照准入的冷读对照)。

[Vortex #51](https://github.com/AstroVela/vortex/pull/51) 已合入，DuckLake 已锁定合入提交 `0c917f4`。独立于固定元数据校验实验，SPFresh 可将两段实际缺页合并为一次范围读取，并在每个边界对同一鉴权回调只调用一次。本机 32 对搜索中，范围 GET 从 1,938 次降到 1,830 次，显式鉴权从 4,196 次降到 1,990 次，搜索读取字节上升 4.6%。关闭分段计时后，两轮各跑 100 对。完整冷读 p95 在原序下下降 5.8%，换序后下降 13.7%。固定元数据校验独立复测和候选复算追踪见[搜索范围与慢读对照](native-vortex-s3-cache-workload.md#spfresh-搜索范围合并和候选复算慢读)。

新增的 `--profile-cold-ranges` 把本地冷读中的每次 GET 对应到原生阶段，并单列响应头、正文和接收进度。
一轮 100 条查询未出现超过 10 ms 的正文读取，另一轮增加本机服务端和调度观察后，
8 次超过 200 ms 的读取均发生在候选复算。独立重放业务列区间也有一次在最后 8 KiB 等了
201.477 ms。详见[冷读响应正文的计时](native-vortex-s3-cache-workload.md#冷读响应正文的计时)。

首次 GET 前的冷读时间线已拆分为八段。两轮各 100 条查询中，broker 准入均值为
23.236 和 24.024 ms，原生快照捕获分别贡献最慢五条相对其余查询平均差值的 78.0% 和 76.1%。
另用 32 条独立观察核对了每次捕获的 20 次元数据调用和每次新节点打开的四次目录相关同步。
见[首次 GET 前的冷读耗时](native-vortex-s3-cache-workload.md#首次-get-前的冷读耗时)。

原生捕获在同一 PostgreSQL 快照内合并了目录投影、清单权限检查和删除检查。
独立 16 对诊断中每次捕获的内部元数据查询从 20 次降到 15 次。
两轮各 100 对换序验证中，原生捕获 p95 下降 21.0% 和 24.2%，首次 GET 前的 p95
下降 7.9% 和 11.0%。完整冷读 p95 首轮上升 4.3%，换序后下降 10.1%。
见[元数据查询合并和换序结果](native-vortex-s3-cache-workload.md#原生快照捕获的元数据查询合并)。

[DuckLake #144](https://github.com/AstroVela/ducklake/pull/144) 已合入。
独立网络命名空间中的同机 MinIO 复测表明，固定接收缓冲区仍会出现正文慢读。
改为允许为静态 B 的复用连接指定 TCP MSS，默认沿用系统策略。
在 MTU 65535 下每组 4,096 次大区间 GET 中，正文至少等待 200 ms 的次数从 6 次降至 0 次。
关闭分段计时后，两轮各 100 对的冷读 SQL p95 分别上升 0.2% 和下降 1.5%。
见[大 MTU 下的 S3 GET 正文长尾](native-vortex-s3-cache-workload.md#大-mtu-下的-s3-get-正文长尾)。

[DuckLake #145](https://github.com/AstroVela/ducklake/pull/145) 已合入 `842d3f6`，
[DuckLake #146](https://github.com/AstroVela/ducklake/pull/146) 已合入 `b13310d`。
[跨机 MinIO 工具](native-vortex-minio-peer.md) 可以在服务端准备合成对象，在客户端按原始冷读区间
执行两轮换序的签名 GET。已在同机两个独立网络验证，保留系统默认 MSS。

[单节点缓存压力测试](native-vortex-s3-cache-pressure.md) 在同一快照上循环 4、32、64、100 条查询，
并在相同热点序列间插入分散查询。计时和缓存计数分进程执行，保留 16 MiB 内存、
64 MiB 磁盘和系统 MSS，单独核对内存淘汰、磁盘命中与 S3 重复字节。
[两轮各 2,728 条 SQL](native-vortex-s3-cache-pressure.md#两轮实测) 均通过。
100 条循环的重放每轮有 1,523 次磁盘命中，零回源。混合负载的热点查询仍全部命中内存。
缓存文件最多分配约 34.688 MiB。[Vortex #52](https://github.com/AstroVela/vortex/pull/52)
以 `f412fabf` 合入，更新依赖后两轮复验的命中 ID、路由和召回记录与原测量一致。
[DuckLake #147](https://github.com/AstroVela/ducklake/pull/147) 已合入 `81c16900`。

[磁盘容量测试 #148](native-vortex-s3-cache-disk-pressure.md#两轮实测) 在同一快照上用
五张背景表对一份 64 MiB 缓存施压。两轮各 2,822 条 SQL 均通过，背景有效工作集至少
89.651 MiB，第二遍至少重复填充 88.733 MiB。独立查询重启后从磁盘恢复 658 个条目，
压力后再次回源。200 条热点对照均为零 GET，加入背景扫描后有 30 和 31 条热点回源。
五组相同位置的集中回源分别占热点 GET 的 98.2% 和 97.5%。
[#148](https://github.com/AstroVela/ducklake/pull/148) 以 `68021ba3` 合入。

[顺序与间隔实验 #149](native-vortex-s3-cache-hot-refetch.md#首批-14-轮实测) 首批 14 轮、
44,308 条 SQL 均通过。整表且热点间隔 20 时，更换表身份仍在相同位置集中回源。
背景每读完一张表新增 8 或 9 个区域，最多同时可见 15 个。每 20 条切换一次表后，
首次集中回源从第 120 条提前到第 60 条。90,161 次热点填充中有 5,569 次对应组前仍在
磁盘区域内的条目，组内写入也会伴随旧区域退出。
[另 8 轮探针位置对照](native-vortex-s3-cache-hot-refetch.md#探针位置对照)完成 25,776 条 SQL。
把两遍之间的复查移到末尾，间隔 20 的五个峰值仍在，间隔 10 的唯一集中组消失。
这两批实验均保持生产策略和系统 MSS 不变。[#149](https://github.com/AstroVela/ducklake/pull/149)
以 `86f648d7` 合入。

[固定容量的热点保留实验](native-vortex-s3-cache-reinsertion.md) 使用
[Vortex #53](https://github.com/AstroVela/vortex/pull/53) 在回收区域时为近期重复命中的条目
分配有限重写额度。只在测试驱动显式开启。内存条目和磁盘预算仍为 16 MiB 和 64 MiB。
另有 1 MiB 历史表。16 轮共 51,552 条 SQL，八对热点 p95 下降 1.8% 至 57.1%。
正式负载的背景下载字节逐对相同，两遍总下载减少 10.3%，设备读写请求字节分别增加
58.3% 和 8.8%，写请求放大从 2.184× 升至 2.640×。短循环小样本的背景下载量上升。
[逐轮数据](native-vortex-s3-cache-reinsertion.md#固定容量的实测结果) 支持保留实验入口和现有生产默认值。

[副本再命中与延迟重写](native-vortex-s3-cache-deferred.md) 固定相同容量和访问序列，
24 轮共 77,328 条 SQL。把驻留条目的重写推迟到 RAM 淘汰，并为等待期间再次命中的条目
预留部分额度。相对立即重写，副本再命中率从 56.87% 升至 94.13%，未再命中数从 62,040
降至 4,050。设备读写请求量分别减少 22.6% 和 6.6%，写请求放大从 2.633× 降到 2.464×。
热点 p95 五组下降、三组上升。相对生产默认策略，热点 p95 八组均下降，设备总读仍多
20.3%。三种策略的正式背景下载量相同。另 6 轮短循环相对立即重写减少了 26.2% 的背景
下载，设备总读增加 16.6%。两份 PR 继续保留为草稿，生产设置不变。

1. 优先检查[轮转负载的 posting 重复读取](native-vortex-s3-cache-deferred.md#剩余成本)。
   正式负载每种策略均有 2,471.05 MiB 背景重复下载，其中 74.6% 来自 posting。
   保持容量不变，按下次访问前的读量、所在区域退出时点和合并读取间隙拆分，判断首次填充时哪些条目值得保留。
2. 专用机器就绪后，先按实际 MTU、RTT 和带宽执行跨机 GET 对照，核对正文慢读次数、吞吐和客户端 CPU。再补充服务端发送队列、并发与端到端查询，保留换序、关闭分段计时和分层验证。
3. 在专用 AWS bucket 与角色可用后执行真实 AWS 资格（现仅提供入口和权限模板）。
4. 按固定 ReadView 验收多节点查询、全局 top-k 和 HA。

## 12. 文档与实现导航

| 入口 | 用途 |
| --- | --- |
| [基本链路](native-vortex-basic-flow.md)／[安装态入口](vane-native-vortex-proof.md) | 从空表到 T/F/B 的命名 SQL 查询 |
| [受管写入](native-vortex-keyed-writes.md)／[自动全链路](native-vortex-automatic-flow.md) | 业务 mutation、配置、幂等与自动维护 |
| [多 B](native-vortex-segments-proof.md)／[选择性合并](native-vortex-segment-merge-proof.md) | 静态索引的增量组织与段预算 |
| [数据重写](native-vortex-index-rewrite-proof.md)／[稀疏重写](native-vortex-sparse-rewrite-proof.md) | 回收被替换／删除版本的物理容量 |
| [源保留](native-vortex-source-retention.md)／[事务唤醒](native-vortex-transaction-gc-wakeup.md) | 文件删除、读者保护、确定性回归与历史长测入口 |
| [查询快照回归](../test/vane/test_vane_native_vortex.py)／[计时 SQL 入口](../src/functions/ducklake_vortex_optimizer_function.cpp)／[A/B 决策](native-vortex-maintenance-probe-ab.md) | 实际查询版本、当前阶段观测与已撤回实验 |
| [实际 source GC 成本](native-vortex-source-gc-cost.md) | 可重放的 collector smoke、历史成本与候选区间查询定位 |
| [过期窗口候选](native-vortex-expiry-interval.md) | 等价性、历史 A/B 和撤回判定 |
| [有序快照查找](native-vortex-expiry-lookup.md) | 区间 oracle、资源成本、历史 A/B 和撤回判定 |
| [相同二进制 A/A](native-vortex-source-gc-aa.md) | 固定采样协议、区间和分段精度、当前 CI smoke |
| [固定 CPU 的 A/A](native-vortex-source-gc-affinity.md) | affinity 继承与恢复、重点阶段历史结果及完整矩阵的启动门槛 |
| [元数据重复诊断](native-vortex-source-gc-metadata.md) | 诊断样本、SQL 守恒分类与范围外开销 |
| [引用检查内部诊断](native-vortex-reference-diagnostics.md) | 私有诊断构建、Fetch 与路径循环、历史结果及当前 smoke |
| [文件名预筛选](native-vortex-filename-prefilter.md) | 历史 A/B 撤回及当前路径身份回归 |
| [确定性维度与查询契约](native-vortex-functional-matrix.md) | 数值回归、四维度 B/F/T、过滤、实际 ReadView 与拒绝检查 |
| [R5 过滤排序签名接入](native-vortex-spfresh-ranked-sql.md) | 472 组 SQL 配对、同一封存 B 的原生重放与实际源文件回收后的旧 ReadView |
| [请求 epoch 与回执生命周期](native-vortex-request-epochs.md) | 每表显式推进、原子释放旧回执、重试与 WAL 恢复 |
| [引用文件与 WAL 生命周期](native-vortex-reference-wal-lifecycle.md) | 调用方 JSON、generation 双引用、事务保护与 checkpoint 恢复 |
| [容量 admission 边界](native-vortex-capacity-admission.md) | 行数、向量、写入、历史、lease 和 manifest 边界，及事务与恢复验收 |
| [查询 scratch 所有权与回收](native-vortex-query-scratch-lifecycle.md) | 登记、活跃锁、有预算的显式回收和 SIGKILL 恢复 |
| [表 UUID 生命周期](native-vortex-table-uuid-lifecycle.md)／[退休历史与物理回收](native-vortex-retired-history.md) | 原子退休、历史过期、inline 表与表级配置的回收、原生块复用和重开 |
| [R6 远程对象所有权与原子发布](native-vortex-remote-publication.md) | 后端能力、owner fencing、同事务发布、读者 pin、迟到上传屏障和有界模型 |
| [R6 PostgreSQL／S3 最小后端](native-vortex-postgres-s3-backend.md) | 真实事务、精确版本、签名票据、未知响应和受预算的崩溃恢复 |
| [R6 PostgreSQL 类型化元数据与 UUID／epoch](native-vortex-postgres-typed-lifecycle.md) | PostgreSQL 物理类型、字段与行身份、全 uint64 窗口、原回执、原子退休和故障恢复 |
| [R6 Typed UUID／发布／ReadView 绑定](native-vortex-bound-readviews.md) | 复合外键、跨 UUID 隔离、每表发布 CAS、原子退休、精确快照与受保护的旧视图 |
| [R6 Reader session 与持久 pin 回收](native-vortex-reader-sessions.md) | PG lifetime lock、在途读取与回收排序、共享预算及故障恢复 |
| [R6 固定版本范围读](native-vortex-remote-static-b.md)／[原生 PostgreSQL 混合查询](native-vortex-postgres-attach.md) | SPFresh posting 按需读取、B/F/T 同快照合并与普通 SQL 对照 |
| [R6 MinIO／AWS S3 资格](native-vortex-s3-qualification.md) | HTTPS、临时角色、条件写、固定版本读、权限隔离、精确 GC、原生换代及 AWS 专用验收入口 |
| [R6 MinIO 三级缓存负载](native-vortex-s3-cache-workload.md) | 固定 SIFT-Small 100 查询，B/F/T 正确性、配对尾延迟、NVMe／RAM 独立证据和串行闭环吞吐 |
| [R6 单节点缓存压力](native-vortex-s3-cache-pressure.md) | 递增工作集、热点与背景混合、分层命中、内存淘汰、重复回源与资源占用 |
| [R6 磁盘容量测试](native-vortex-s3-cache-disk-pressure.md) | 固定 64 MiB 设备、跨表有效工作集、重启恢复、重复填充与热点对照 |
| [R6 热点集中回源](native-vortex-s3-cache-hot-refetch.md) | 整表轮换、分段轮转、热点间隔、探针时点与区域复用的对照 |
| [R6 固定容量的热点保留](native-vortex-s3-cache-reinsertion.md) | 回收时的近期命中筛选、复制预算、关停排空、热点 p95 与回源及写入成本 |
| [R6 副本再命中与延迟重写](native-vortex-s3-cache-deferred.md) | 核对重写发布与首次磁盘再命中，拆分前台读与复制读，对比默认、立即和延迟重写 |
| [R6 跨机 MinIO Range GET](native-vortex-minio-peer.md) | 独立服务端与客户端、同机隔离网络、固定区间和历史请求回放、MSS 换序对照 |
| [R7 本地 SPFresh 增删与旧 ReadView](native-vortex-spfresh-updates.md) | RocksDB／Add/Delete、关闭 checkpoint、物理行身份、旧视图与受预算回收 |
| [R7 受控 LIRE 重平衡](native-vortex-spfresh-lire.md) | 显式单线程推进、持久 posting 与 version、最近分区核对和同输入 merge 对照 |
| [R7 动态候选持久登记、取消与回收](native-vortex-spfresh-candidates.md) | 原子提交根、UUID 和 ReadView 绑定、继承式原生 owner 锁、源 pin、显式恢复和分批 GC |
| [R7 本地 SQL 原生增量发布](native-vortex-dynamic-publication.md) | 同事务 generation、增量游标和覆盖水位，原生增删、崩溃重开与旧 ReadView |
| [原生查询核心](../src/vortex_query/src/lib.rs)／[ReadView](../src/storage/ducklake_vortex_read_view.cpp)／[optimizer](../src/storage/ducklake_vortex_optimizer.cpp) | 对照实现与当前常量 |

后续能力或验证结论变化时，同时更新本文的基线、roadmap 状态、边界和证据入口。单次 proof 的历史结果继续保留；被撤回的实现和未关闭的失败不在总纲中写成已完成。
