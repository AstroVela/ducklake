# DuckLake 与 Vortex 的分层读取设计和实施路线

目标是在 RAM 和 NVMe 全空的查询节点上执行静态 SPFresh top-k。对已索引的 B 段，节点按范围取得路由元数据、命中的 posting 和回表列。S3 保存不可变对象，DuckLake catalog 持久化提交和发布状态。缓存失效、节点重启和换机都应得到同一快照下的可见行。

首轮实现针对 `spfresh.static` 的 Float32 平方 L2 查询。DuckLake 基线为 [25cde113](https://github.com/AstroVela/ducklake/commit/25cde1131af907bd904a56f86c22e07079a36446)，Vortex 基线为 [0d85a103](https://github.com/AstroVela/vortex/commit/0d85a10338a4358bed48e47d200f0f56cfc5f47c)。该 Vortex 基线已用 posting 成员和 owner 映射为稀疏过滤选簇，构建远程索引时需要一并发布这些路由数据。

## 放置与所有权

| 层 | 内容 | 生命周期与职责 |
| --- | --- | --- |
| DuckLake catalog | 表 UUID、字段身份、快照、文件清单、删除可见性、索引 generation 和覆盖范围 | 同一事务捕获 ReadView 及 reader pin。B 为索引已覆盖的文件行，F 为已落文件、尚未覆盖的行，T 为已提交的内联行。同一视图按物理行身份划分这三组。 |
| 查询进程 RAM | 已解析的 head 图和树、posting 目录、活跃路由页、Vortex footer 和热点 segment | 按字节设容量。不可变数据按对象版本共享，查询工作区由调用持有。文件内的 SegmentId 还需绑定文件身份。 |
| 查询节点 NVMe | 已校验的原始字节块 | Vortex 和 SPFresh 共用一个块缓存及淘汰预算。首版由一个长驻查询进程独占缓存目录，多进程分别分配目录和配额。 |
| S3 | Vortex 文件、静态索引、分页行映射、路由数据、分块校验清单 | 以精确对象版本读取。发布新 generation 时先封存所有对象及清单，然后在 DuckLake 事务内比较预期版本并发布。 |

每个对象描述符记录存储身份、bucket/key、S3 VersionId、长度、内容摘要和分块清单根摘要。磁盘缓存键包含访问隔离域、对象身份与版本、块大小及块号。快照变化时，已授权且仍指向同一不可变对象的查询可以共享块。每次读取和最终交付均遵守该 ReadView 的 reader session 与 fencing 契约。普通缓存命中不能授予访问权，磁盘淘汰也不解除 catalog pin。按需读取期间保留 pin 直至查询完成或取消。[R6 reader session 契约](native-vortex-reader-sessions.md)

## 读取和校验

在 Rust 查询 I/O 层提供 `read_many(view, object, ranges)`。输入是半开字节区间，结果按调用方提交的顺序返回。Vortex 文件由 `VortexReadAt` 接入，SPFresh 在选簇完成后提交 posting 范围。首先检查对象版本、范围边界和资源预算。将缺失范围对齐到校验块，合并有界的相邻读取，再并行发出精确版本 GET。每个 S3 GET 对应一个连续范围。[S3 GetObject](https://docs.aws.amazon.com/AmazonS3/latest/API/API_GetObject.html)

封存阶段校验原生文件结构、浮点值、行映射和完整物理覆盖，以 SHA-256 计算整文件和逐块摘要。catalog 绑定清单摘要，较大摘要表可以分页。远端响应的版本、区间、长度和数据摘要全部通过后才发布缓存块。磁盘块损坏时淘汰该块并重取同一版本。远端数据损坏、缺失或请求超限时返回查询错误。查询取消要归还自己的缓冲和 pin，其他等待同块的查询仍可完成。分别限制单查询并发和在途字节、节点在途字节、常驻路由内存和磁盘使用量。

建议直接使用 SlateDB 0.18.1 的通用 `slatedb_common::single_flight::SingleFlight` 合并并发 miss，原始字节缓存使用独立的 Foyer。Vortex 的 Moka segment cache 可保留在文件版本的作用域内。SlateDB 的 `CachedObjectStore` 已进入弃用流程，默认读取策略依赖 SST 标签。其 `object_store` 为 0.14.2，本分支为 0.13.2。`ObjectStoreMirror` 的对象粒度适合独立预热小型 head 文件。事务与增量写入继续使用 DuckLake。[SingleFlight](https://github.com/slatedb/slatedb/blob/v0.18.1/slatedb-common/src/single_flight.rs) · [SlateDB 对象镜像设计](https://slatedb.io/rfcs/0034-local-object-mirroring/) · [Foyer](https://github.com/foyer-rs/foyer)

每个缺失块以缓存键调用 `SingleFlight::call`，返回可廉价共享的不可变字节。加载函数再次查缓存，将需要的块交给按对象版本分组的读取队列，由队列合并相邻范围并分发校验结果。发起任务被取消时，等待者可用自己的有效视图重新取得同版本的块。给 head、工作区及在途读取分别预留 RAM 预算。持有计划的查询负责保持引用，超预算时对新查询施加背压。NVMe 写入在块完整校验后发布，重启时丢弃不完整条目。

OpenData Vector 的 RFC 将 centroid、posting、过滤索引和回表路径分开，适合参考选簇后的流水线。该方案将 posting 存为 SlateDB 的 KV 并用 merge operator 更新。这里由 Vortex builder 生成不可变 posting 对象，DuckLake 负责提交、增量可见性和 GC。同一个 posting 的修改会在新 generation 中发布。[OpenData Vector 存储 RFC](https://github.com/opendata-oss/opendata/blob/main/vector/rfcs/0001-storage.md)

## SPFresh 查询

1. 打开已发布的目录和 head 索引。目录按 head 记录起始页、页内偏移、记录数和页数，原生页为 4096 字节。每个 posting 的读取起点为 `(header_pages + page_number) * 4096`，长度为 `page_count * 4096`。解码从页内偏移开始，先以检查过的整数运算验证记录范围。允许不同 posting 共享物理页。
2. `prepare` 以既有预算和过滤规则选簇。输出拥有自己数据的查询计划，保存 generation、查询向量、按 probe 顺序排列的范围、head 候选及距离。稀疏过滤继续使用有界的 owner 选择和排序。被排除的 head 仍可用于路由。生成计划后释放原生锁和线程局部借用。
3. Rust 异步执行 `read_many`。多个 posting 可以命中一次物理读取，存储完成顺序独立于评分顺序。缓冲由本次调用拥有直到 `score` 返回。网络等待期间，其他查询可以使用原生 CPU 路径。
4. `score` 结合 head 候选处理 posting，保留原有去重、过滤、距离和并列排序语义。按快照在 B 中取候选，F 扫描已落盘未索引的向量，T 读取已提交内联行。各分支先应用可见性与谓词再合并 top-k，最后只对入选行取业务列。

远程打开索引时，读取经过封存校验的路由清单。成员和反向 owner 表随 generation 发布，代替每次打开遍历所有 posting 重建它们。较大的 native ID 到物理行和反向映射均按页读取，避免稀疏过滤触发整表枚举。DuckLake 捕获精确文件描述符及快照下的删除或选择位图，替换当前查询入口的整文件复制、哈希与可见行枚举。对确需扫描的过滤列和 F/T 单独计量。

## 需要替换的代码入口

| 当前入口 | 替换后的职责 |
| --- | --- |
| Vortex `vortex-index-spfresh/src/provider.rs` 的 `SpFreshProvider::open`，以及 `validate.rs` 的 `validate_postings` | builder 在封存时执行全量验证。provider 打开精确版本的清单和路由元数据，保留读取器及 pin。每次读数据时验证目标块。 |
| Vortex `vortex-index-spfresh/native/bridge.cpp` 的 `LoadPostingMembers` 调用，以及静态 `ExtraStaticSearcher::SearchIndex` | 打开已封存的成员及 owner 页。将 head 选择导出为有所有权的 plan，把 posting 评分接到 Rust 提供的有界缓冲。 |
| Vortex `vortex-io/src/read_at.rs` 的 `VortexReadAt` | 让列裁剪、回表所用的范围与 SPFresh 共用节点块读取器。footer 和解码后的 segment 继续由 Vortex 按文件版本管理。 |
| DuckLake `src/storage/ducklake_vortex_read_view.cpp` 的 `AcquireQuery` 及其 `AcquireView` 路径 | 捕获描述符、覆盖范围和按需可见性。将签发的 ReadView 传至 Rust，直至 B、F、T 合并和回表结束。 |

## 实施顺序与合并条件

| 交付 | 实现位置 | 验收 |
| --- | --- | --- |
| 1a. 选簇后批量读取本地 posting | Vortex 原生 SPFresh reader 与真实查询入口。替换逐 posting 的 mmap／复制分支和环境开关。 | 记录实际物理范围。重复、重叠和相邻范围有界合并，跨空洞分开读，评分维持 probe 顺序。短读、越界和多页 posting 经过真实 reader 测试。 |
| 1b. 分离 prepare、I/O 与 score | Vortex 原生 bridge 与 Rust provider | 对同一 generation 和过滤条件逐项比较排名和距离。阻塞一个冷读时，另一个热查询可完成，取消和并发不会泄漏工作区。 |
| 2. 封存路由及可认证的块，接通节点缓存 | Vortex builder、IndexStore、Rust I/O | 用精确版本 MinIO GET 验证缺失块读取、重叠 miss 去重、对象替换、损坏块和请求取消。重建需要发布到新格式的索引。 |
| 3. 远程静态 B 查询 | SPFresh provider、Vortex 文件 reader | 使用显著大于工作集的索引。在全冷节点上验证只有路由和命中块被下载。保持 NVMe 热、清空 RAM 后重查，posting 的远端数据 GET 数为零。 |
| 4. 端到端 SQL | DuckLake ReadView、原生 FFI、B/F/T 混合查询 | PostgreSQL 与 MinIO 上验证并发 upsert、delete、重建、GC 及旧视图。谓词列、可见性和回表均进入整条 SQL 的 I/O 计数。 |
| 5. 容量和性能 | Vane 查询节点及远端负载 | 在真实 S3 上固定 recall@10，分别测全冷、仅 NVMe 热和 RAM 热。报告 p50/p95/p99、串行往返、各类对象下载字节和缓存命中率。以 64 KiB、256 KiB、1 MiB 做块大小实验。 |

每个阶段通过现有正常入口切换到新实现，并同步删除被替换的代码和运行时选择开关。新格式由显式构建和原子发布启用，读失败或版本错误直接上报。数据清理由 DuckLake 快照与 GC 流程执行。远程端到端资格以第 4、5 阶段的实际结果为准。
