# R6 MinIO 三级缓存负载验收

初版（#125）以 [R6 MinIO/S3 资格](native-vortex-s3-qualification.md) 的
`b5c16775` 为基线，在真实 HTTPS MinIO 和 PostgreSQL-backed DuckLake
原生 SQL 路径上测量 S3 冷读、NVMe 重启首查与同进程 RAM 热读。沿用已发布的
SPFresh 静态 B、Vortex block cache 和 R6 version/pin 契约。当时未修改 C++ / Rust、
缓存大小或 posting 路由，不添加兼容层或对象存储 fallback。

这是一项可复现的**单节点、两核、单客户端闭环**基准。生产并发容量、远端
网络 RTT、AWS、HA 和硬件 NVMe sector-level I/O 需要单独验证。

[总 roadmap](ducklake-vortex-design-roadmap.md) · [RAM 热路径分解](#ram-热路径分解与-postgresql-往返) · [单查询重启验收](native-vortex-remote-static-b.md#sql-worker-restart)

## 固定输入

使用 [R5 已核验的 SIFT-Small](native-vortex-siftsmall-recall.md)，10,000 条
128 维库向量和 100 条独立查询向量。执行入口直接读取两个固定 SHA-256 的
`.fvecs` 文件，不下载数据。业务 ID 保留原始行号；以
`SHA256("r6-cache-layout:" + little-endian uint32 id)` 排序物理布局。
类别为独立 hash 派生的 8 类（约 12.5% 每类），payload 为独立 SHA-256
十六进制值。

| 来源 | 行数 |
| --- | ---: |
| S3 上已发布的 B | 9,800 |
| 同节点 Vortex F 文件 | 192 |
| PostgreSQL 内联 T | 8 |

先发布 B，再写入 F 和 T，之后不再修改业务数据。普通 SQL 全表扫描核对可见
业务值与固定输入完全一致。所有被测查询 `ATTACH` 同一封存快照，固定 B
revision、物理文件和表身份。原始独立查询编号 0–99 按顺序执行；偶数查询
不加过滤，奇数查询按预先定义的类别轮换。烟雾测试使用相同序列的前缀，不按
召回、I/O 或延迟选择、删除或更换查询。

Top-K 为 10。每条结果检查 ID 唯一、可见业务值、过滤、平方 L2 距离、排序、
snapshot/revision/file 身份、B/F/T eligible 与最终 ranked 路由。独立 oracle
按验证过的 Float32 库向量计算精确距离，考虑截断处并列，沿用 R5 的
`recall@10 >= 0.8` 门槛；低召回样本仍保留在统计中，验收返回失败。
F/T 按精确扫描单独校验：所有距离严格小于实际第十名的 eligible F/T 行都必须
出现在 Top-K，不能由 B 的 ANN 召回容差放行；实际截断处允许距离并列。
三种缓存状态和吞吐重放必须返回相同的完整 SQL 查询结果。

## 测量契约

### 延迟：逐查询配对，不把 trace 成本混入计时

每条独立查询拥有一个全新的私有缓存目录。只测量 SQL 调用自提交到完整响应
返回的单调时钟时间；进程启动、ATTACH、构造 SQL、正确性 oracle、外部缓存
目录准备、缓存关闭及 OS 页逐出都在计时之外。SQL 内部 Foyer 初始化或恢复、
PostgreSQL/ReadView、B/F/T 查询及物化均包含在计时内。独立记录每个 worker
的启动／ATTACH 和完整生命周期 origin 计数；启动不得回源，完整生命周期计数
必须与被测查询合计吻合；broker 全部 handler 退出后再对账测量会话总 origin
事件和各 worker 合计，禁止在 worker 之间或清理阶段隐藏额外回源。Range GET
记录精确范围 adapter 尝试次数及成功、验证过的 HTTP 206 响应／字节；任何未
成功的尝试也拒绝资格，不能把它误当成零回源。

1. **冷读**：空应用缓存，必须真实读取已封存 source 和 index 的 S3 ranges，
   记录请求数、字节及按对象角色拆分。
2. **NVMe 重启首查**：有序关闭 SQL worker 并排空 Foyer。对本次私有缓存的
   `blocks` 文件执行 fsync、POSIX_FADV_DONTNEED 和 mincore，确认设备文件
   驻留页为 0。新 SQL 进程重开同一目录，首查结果一致、S3 请求为 0。
3. **同进程热读**：立即重复同一查询，结果一致、S3 请求仍为 0。
4. **独立物理分层证据**：再次有序关闭、逐出同一私有缓存文件页，
   用 strace 跟踪新进程的全部线程，仅统计该 Foyer device 的逻辑
   read/pread/readv 请求。连续 trace 游标覆盖启动、首查前、两段查询之间、
   最后查询后至缓存关闭前等区间，启动及所有这些非计时间隔不得读 device；
   close／worker 退出的设备读另记，不混入查询。提交查询或 CLOSE 前只保留
   gap 的 trace 游标，不读取／解析 trace payload；待对应 SQL 返回后才解码
   gap，避免解析期间的后台设备预读被归入被测阶段。逐查询在完整 SQL 响应处、
   throughput 在测量循环墙钟结束处固定 trace 结束偏移，先于 JSON 解析（逐查）、
   汇总及结果对照；instrumented 试验的起停表与 trace 采用同一份 wall／monotonic
   boundary 采样（无单独 perf stop 后的调度窗口），后续读取计入非计时间隔。各 TID 的 log offset 并非原子
   取样，因此同时用 strace 公共 Unix 纳秒时间戳和 syscall duration 校验调用
   与完成时刻的实际时间窗口（包括零字节或失败 syscall）；split／unfinished
   记录、跨边界、近边缘或时钟异常的事件不得用作正证明，有任何歧义即拒绝资格。逐条要求重启首查实际读取 device，随后同进程重复
   读取 device 为 0；两次 S3 请求均为 0。每条查询
   都有独立证据；
   使用 ptrace 的时间绝不进入主延迟统计。若物理门槛失败（包括 advisory
   逐出后 `mincore` 仍有驻留页或暖读回源），报告保留已测样本、实际页数
   和具名失败检查，完成统计后拒绝资格，而非将其当成纯 NVMe/RAM 命中。

配对与 trace 样本在各阶段完成后立即登记；若结果错误、transport 中断或设备
异常必须中止，报告仍含当前查询／batch、已完成的原始计时和 I/O、可观察的
设备值、阶段及安全的失败代码。traced SQL／batch 的失败路径也保留可读的
设备增量及阶段起止 trace 文件偏移（包括失败应答／batch 停表时立即固定的终边界）；
若日志本身不完整或边界观测异常，另记并不覆盖原失败。SQL 完整 ERROR 响应与传输失败分别标记；worker EOF 关闭的非零
状态或超时另记，不覆盖原查询／校验异常；传输失败时也记录实际退出码和
是否请求 coordinator kill，区分自行崩溃与受控中断。失败尝试的已用时和所观测 I/O
不当作有效延迟。每次 origin attempt 有独立 token，样本记录起止 event 游标；起停时钟与 origin event
游标在同一短锁内原子采样，attempt/success 也在该锁内登记（不持锁执行网络或 trace I/O），
避免停表后才到达的成功响应被计入原应答。
中止后已派发的 GET 可能仍完成，保留原观测并在 handler 全部退出后按 attempt
关联补记各 query（包括完整运行但 soft tier gate 失败、batch 结果校验失败）／
worker 最终成功计数，原计数不覆盖；完整通过还要求观测成功 token 集与该样本
发起请求的最终成功 token 集完全一致（等长请求交错完成也不能误判）。
不完整运行不得获得完整资格统计。独立 audit 若清理失败，单独记录清理阶段与安全
错误码，保留在进入 audit 清理之前的主失败，且不声称版本已经回收。broker 或
服务退出异常同样独立登记；未确认 broker handler join 时不声称最终 origin 对账完成。
本机 PostgreSQL／MinIO 自有进程的实际 teardown 前 poll、terminate/kill 请求及最终
退出码一并保留；正常资格要求二者都未提前退出、未被强制 kill，并受控结束。
私有 cache 目录或 worker HOME 删除失败也独立登记，不替换原查询错误；服务
启动失败后的 cleanup 也保留最初启动根因。

p50/p95/p99 使用最近秩（nearest-rank）定义，从未取整的原始纳秒计算。
同时报告全部查询及过滤/不过滤子组的样本量、均值、S3 次数与字节。
逐查询的 serial service QPS 是样本数除以各 SQL 服务时间之和，**不包含**
逐查询重建进程、ATTACH 和 SQL 外部缓存目录准备/关闭/逐出；包含 SQL 内缓存初始化或恢复，不是多客户端吞吐上限。

### 吞吐：固定热集合的闭环 trace

另外固定编号 0、1、2、3 四条查询，不依赖上面的结果或性能进行挑选：

- fresh cache 上执行一次 trace（4 次），记录 **cold-start trace** 闭环 QPS。
  除首查外后续可能受益于前面填充的缓存，并非四次都完全冷。
- 有序关闭、确认 OS 缓存页逐出、重新启动并按同样顺序 replay（4 次），
  记录 **NVMe-start replay**；必须全程无 S3，后面的查询可能已从 RAM 命中；cold-start 首查必须同时读取 source 和 index。
- 同进程连续重放 5 轮（20 次），记录 **RAM steady replay** 闭环 QPS。
- 另用同样的 trace 做独立 instrumented trial，重启 replay 必须实际读 device，
  全部 20 次 steady replay 的 device reads 与 S3 请求必须为 0。

闭环 QPS 是查询次数除以从第一条提交前到最后一条收完的实际墙钟时间，包含
循环、SQL 构造、解析及轻量样本采集开销；结果对照在这段计时之后。没有并行
SQL 客户端、open-loop 到达率或饱和负载测试。四条 trace 的 cold/NVMe
QPS 及 20 条 RAM 样本不是生产 p99 估计；尾延迟主表使用 100 条独立配对。

## 资源、隔离与复现

- 固定两个 CPU，串行；PostgreSQL 和 MinIO 继承并核对实际 affinity。
- 当前 RAM 16 MiB / NVMe 64 MiB / 4 KiB block / 单进程最多两个 origin
  reads，沿用原生固定配置。逐项使用私有缓存目录，进程退出后移除本次
  目录，峰值不随查询数量线性增长。strace 日志和 JSON 样本保留；每次设备文件大小核对不超过 64 MiB。运行前后重新核对 driver、packer、scanner 的字节数和 SHA-256；报告记录内核、PostgreSQL/strace 版本、cache block device/文件系统及 MinIO 文件是否位于同一设备。
- 要求 cache 路径位于 Linux sysfs 可解析的直接 NVMe block device，
  不把 overlay 或未知磁盘当成 NVMe。仅逐出本次私有 device 文件页，
  不执行全局 drop_caches。
- 使用 #124 的私有 PostgreSQL Unix socket、各 worker 私有空
  DuckDB secret 目录、固定复制并校验的 MinIO binary、TLS 和独立
  prefix-scoped STS 角色。在专用 MinIO bucket 内只创建已登记的三个
  版本；全部 worker 退出后由独立 root audit 精确版本清理。
  benchmark 使用最长 1 小时的临时 session、45 分钟测量会话预算；会话内所有
  SQL（包括 worker 的启动检查、ATTACH 和缓存关闭）非阻塞分块提交与完整
  响应等待均受同一绝对期限约束，传输超时后终止该 worker；EOF 优雅关闭
  等待也取剩余期限与 15 秒中的较小值，到期立即 kill、单独有界回收进程，最终
  关闭后仍核对期限。快照 packer 启动前核对同一剩余时间，进程 timeout 取
  剩余预算与 90 秒的较小值。直接 PostgreSQL 和 broker 使用显式 5 秒连接、
  10 秒 statement timeout；
  deadline watchdog 到期停止本次自有 PostgreSQL，并 shutdown 本会话已登记的
  raw S3 HTTP(S) 与 broker SDK socket。二者在 TCP connect／TLS handshake 前
  注册，同一 deadline 也覆盖 SDK profile、快照 seal 的 StreamingBody；即使
  body 持续零星到达也不能拖过期限。SDK 专用 pool 不修改独立 audit client，
  只保留有限的 socket duplicate（最多 64），结束时全部释放；不停止 MinIO，
  精确版本与服务清理继续执行。
  不刷新或换用其他凭据。入口强制
  已签名 scanner、Python assertions 生效并去除
  ambient native 故障注入标志；所有子进程（包括版本与设备探测）在清洁环境中
  运行。没有真实 AWS 入口。
- MinIO 为本机 loopback 服务，server-side 文件页可因发布仍然热；
  application-cache cold 不等于 MinIO server cold，也不等于云网络访问。
  设备读统计是逻辑文件读取，不是物理 NVMe sector counters。

Linux 上安装 [isolated fixture dependencies](../test/vane/requirements-remote-backend.txt)，
使用与当前分支对应的原生 driver、packer、已签名 PostgreSQL scanner、固定
MinIO 和 PostgreSQL，以及支持 `--absolute-timestamps=unix,ns` 和
`--syscall-times=ns` 的 strace（本地为 6.8）。准备 R5 文档中固定 hash 的 SIFT 输入。fresh 目录（报告路径须符合原生 Vortex
`LocalWritePath` 的未转义本地 ASCII 约束，不含空格、控制字符、非 ASCII 或 SQL
glob 元字符；入口在创建目录前拒绝不符合者）：

```bash
cpus="$(python -c 'import os; print(",".join(map(str,sorted(os.sched_getaffinity(0))[:2])))')"
export RAYON_NUM_THREADS=2 OMP_NUM_THREADS=1 OMP_THREAD_LIMIT=1 GOMAXPROCS=2
export DUCKLAKE_VORTEX_TEST_REQUIRE_SIGNED_POSTGRES=1
taskset -c "$cpus" python -I test/vane/test_vane_vortex_s3_cache_workload_unit.py
taskset -c "$cpus" python -I test/vane/test_vane_vortex_s3_cache_workload.py \
  --driver /absolute/path/to/ducklake_vortex_static_b_driver \
  --pack /absolute/path/to/ducklake-vortex-static-b-pack \
  --postgres-extension /absolute/path/to/postgres_scanner.duckdb_extension \
  --pg-bin /absolute/path/to/postgresql/bin --minio /absolute/path/to/minio \
  --data-dir /absolute/path/to/siftsmall-input --query-count 100 \
  --output-dir /absolute/nvme/path/to/new-report \
  --object-data-dir /absolute/path/to/new-minio-objects
```

`--query-count 8` 用于 smoke；正式表使用全部 100 条。CI 仅运行离线
guard 单测，不上传 SIFT 数据、不在每个 PR 运行长时性能负载或使用 timing
threshold。验收报告为 `report.json`，保留原始配对、物理证据和 trace
吞吐样本。

## 本地基准

正式结果为 `minio-https-sts` 的完整 100-query 串行测试，
代码提交 `5cbdaf77328f1807dc9f7a87395963fd3f2a6683`，原始 `report.json` SHA-256
`73bea130f991404190f99b60f6f0f208aa2994553a7dfbabc6cea4518bb81cc9`。从数据 hash 检核到隔离服务退出与精确清理共
602.678 s。原生 worker／packer／已签名 scanner 在
运行前后指纹一致，实际 fixture、PostgreSQL、MinIO affinity 均为
`[6, 7]`；Linux `6.17.0-35-generic`，`postgres (PostgreSQL) 15.13`，
Python `3.12.3`，`strace -- version 6.8`；
缓存位于 `nvme0n1p2`（259:2，ext4）。
MinIO 与缓存共享同一块设备，通信为本机 HTTPS。
固定 snapshot `5`、B revision `1`，
source 1,637,928 bytes、index bundle 18,296,832 bytes；
最终精确删除 3 个对象版本，残留 0。

本次 runner SHA-256 为 `77d3de08c969ff1ba2b8d9b4add986b6b509aa56fdd0a225efaabe3154a8e0ee`；固定 MinIO binary SHA-256
为 `7c5bd8512c6e966455b1d198209358b2d191c77a83ab377c4073281065fb855f`。

| 原生工件 | 字节数 | SHA-256 |
| --- | ---: | --- |
| driver | 340,725,232 | `4f7970c4363a653b6f9f8cdecec628b13809673dff30b26e2802beb8281c922b` |
| pack | 72,260,720 | `41aeb8df14a59798599294f074bb8c127827b0bc17c74f4e4d431b712742497a` |
| postgres_extension | 1,690,846 | `f015ffcd46d3a2a5734312a250df44787371aefb79e625c3acd99794c8acb222` |

### 逐查询配对（每阶段 100 条，无 strace）

| 缓存状态 | p50 (ms) | p95 (ms) | p99 (ms) | 平均 (ms) | Serial service QPS | S3 Range GET | S3 bytes |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| S3 冷读 | 1762.636 | 2267.913 | 2432.663 | 1786.627 | 0.5597 | 7,770 | 415,721,376 |
| NVMe 重启首查 | 695.828 | 853.203 | 1045.312 | 705.691 | 1.4170 | 0 | 0 |
| 同进程 RAM 热读 | 599.598 | 779.254 | 842.595 | 613.916 | 1.6289 | 0 | 0 |

冷读 range 中 source 为 768 次／161,130,400 bytes，
index 为 7,002 次／254,590,976 bytes，
每条冷读都覆盖两类对象；adapter 尝试数与成功范围 GET 数相等，没有失败尝试。
304 个被测 worker 的启动／ATTACH 均为 0 次 origin 尝试；完整 worker I/O 与
逐查询计数吻合；broker handler 全部退出后的测量会话总计也完全对账，
未归属 origin 尝试／成功／字节均为 0。101 个 instrumented 重启的启动／ATTACH
及所有连续游标非计时 gap 均为 0 次逻辑 device read；跨 TID 公共纳秒时间戳
未发现边界歧义，逐 attempt 最终归属无变化。两个热阶段未发起新的范围读取。

| 查询子组 | 样本 | 最低 Recall@10 | 平均 Recall@10 | 冷读 p95 (ms) | NVMe p95 (ms) | RAM p95 (ms) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 全部 | 100 | 0.800 | 0.991 | 2267.913 | 853.203 | 779.254 |
| 不过滤 | 50 | 0.900 | 0.998 | 2252.474 | 803.166 | 761.367 |
| 类别过滤 | 50 | 0.800 | 0.984 | 2317.358 | 920.215 | 786.242 |

100/100 条达到 Recall@10 门槛，18 条查询最终 Top-10 命中 F，3 条命中 T。
100/100 条独立物理分层证据通过：每次重启前 cache file 驻留页均为 0；
独立跟踪中每条 NVMe 首查 939–1,117 次逻辑 device read
（中位 1,032.0），每条返回 7,598,080–9,052,160 bytes，
合计 103,749 次／840,314,880 bytes；每条 RAM 重查均为 0 次／0 bytes。
两种 traced warm 状态的 S3 Range GET 也全部为 0。

### 固定热集合闭环吞吐（无 strace）

| Trace | 样本 | Closed-loop QPS | S3 Range GET | S3 bytes |
| --- | ---: | ---: | ---: | ---: |
| Cold-start | 4 | 0.6491 | 221 | 6,344,232 |
| NVMe-start replay | 4 | 1.4491 | 0 | 0 |
| RAM steady replay | 20 | 1.5016 | 0 | 0 |

独立跟踪的 NVMe replay 返回 1,575 次／12,791,808 bytes，
RAM steady 的 20 次查询为 0 次／0 bytes；两段 S3 Range GET 均为 0。

在此固定本地负载下，NVMe 和 RAM 相对冷读的 p95 分别缩短
62.4% 和 65.6%。
但 RAM 热读 p95 仍为 779.254 ms，不能视为低延迟生产 serving 目标已经达成；
下一步先分解热路径中的 PostgreSQL／ReadView、SPFresh 搜索、业务数据物化和 F/T 合并开销，
再在受控资源下验证并发、较大工作集、真实远程网络和 cache 资源边界。
真实 AWS、HA、跨节点 ReadView 和全局 top-k 均不在本次证明范围。

同一代码修订的本地负对照：真实 PostgreSQL 被锁阻塞的查询约 1.016 s 退出；raw TLS body、SDK seal StreamingBody、停滞 TLS handshake 分别在 0.451、0.454、0.351 s 中断，独立 SDK 随后仍可读。本次正向测量 broker SDK duplicate 峰值 1／上限 64，结束释放后剩余 0。

收尾候选 `21e187725127654cb7e49428e0aff9b6fb554138` 相对上述 100-query 代码仅修复 service/cache/HOME 退出证据和 trace 返回字段字面路径解析，未改被测 SQL、缓存路由、计时或原生工件。为降低重复长测的资源消耗，使用该候选 parser 重新核验上述原始 101 traced worker 的 707 个时间区间（计数与字节一致、无歧义），并在合法 native 路径的真实 8-query smoke 上验证所有门槛及两项自有服务受控退出（minio=0、postgres=0）。另用实际 strace/pread 对含 ` = 0 ` 的独立设备文件路径验证返回 8,192 bytes；benchmark output 路径遵守原生未转义 ASCII 限制。正式 100-query 数值仍为上面的实测提交，不冒充最终候选重新计时。该收尾候选的 PostgreSQL、MinIO、原生及共享 backend 回归全部串行通过。

收尾可执行修订 `50633a232b254778bd58c856bc1a48459410d57d` 进一步让 instrumented 起停表与 strace 共用时间边界，预拒绝原生不支持的 output 路径，并保留服务启动失败的清理次因；未改变主 uninstrumented SQL 计时。对原始 100-query 物证的 202 个已计时 trace 窗口，两端以各自 wall span 与原计时差加原 margin 做保守收紧（最大额外 margin 22,801 ns），全部 707 个区间重判的设备计数、字节和零歧义门槛仍完全一致。该修订的 8-query real smoke 通过共享时间边界校验、两服务 exit 0，非法路径在创建目录／服务前拒绝。这样保留确切的 100-query 实测来源，也避免为纯物证边界和清理修复反复重复长负载。

最终可执行修订 `e7f99d3f4d372f284767416985673d55d7f7c710` 再使 SQL 时钟和 origin event cursor 采样、broker 事件登记在同一短锁下线性化（锁不跨网络或 trace I/O），防止停表后完成的请求被提前归属。确定性的双线程负对照分别覆盖成功和失败的 SQL 响应：停表记录未计入延迟 success，broker join 后按原 attempt token 正确归属。该修订的 56 项 workload guard 与 26 项基础验收单测、真实 PostgreSQL／三种 TLS/SDK deadline 负对照、路径预检及完整 8-query real smoke 均通过；后者的 origin token 归属差异为 0，MinIO 与 PostgreSQL 受控退出码均为 0，精确清理 3 个版本（残留 0）。原始 101 worker／707 trace 区间（含收紧的 202 个计时窗）也使用最终 parser 再次核验通过。正式 100-query 性能数字仍取上述 `5cbdaf7` 实测，未用 smoke 替代或声称在最终修订重测全部 100 条。

## RAM 热路径分解与 PostgreSQL 往返

在上方复现命令追加 `--profile-warm` 即可采集诊断数据。原生测试驱动需与本次
源码一同构建。默认关闭。启用后仅对每条配对查询的同进程重查采样。冷读、
重启首查、独立 strace 物证和固定闭环 trace 使用原有 SQL 协议。测试驱动用
`PROFILE VORTEX` 命令把时间线与业务结果分开传回，SQL 结果、线上函数签名、
缓存容量和 SPFresh 参数保持不变。诊断运行包含观测和传输额外时间，需区分于
上文 #125 的历史样本。

### 读报告

- `warm_profile.markers` 记录原生阶段顺序。每条
  `pairs[].same_process_repeat.warm_profile.boundary_offsets_ns` 从客户端提交
  计时零点开始，依次为每个 marker 的偏移和完整响应结束时间。原生驱动与
  Python 进程在同一 Linux 主机使用单调时钟。当前固定输入只有一个 B 和一个 F，
  要求两个本地文件探测和完整的有序阶段。缺少标记、次序错误、超出客户端
  计时范围或缺少下列必要的 PostgreSQL 校验记录时，运行失败。
- `stage_ns` 将 SQL 端到端耗时分到互不重叠的区间。连续的本地文件探测合计为
  `local_prepare`。原生 `native_capture` 含 PostgreSQL DuckLake 快照及 T 捕获。
  `broker_admission` 含连接、登记 reader、固定版本和返回描述符。
  `base_index_open` 含 B 源文件和索引打开。`spfresh_search` 含候选检索与校验。
  `base_rescore` 复算候选距离。F 与 T 分别在打分时参与 Top-K，`ranked_take`
  含最终排序和 B/F 业务列读取，`inline_business` 覆盖 T 命中补取。
- `recheck_offsets_ns` 记录准入后同一 reader 执行 `_materialization_view` 的
  时间，包括控制行锁等待和数据库返回。首次完整校验单独记入
  `initial_check_offsets_ns`。每段重检都必须有序、非空且互不重叠。
- `transaction_offsets_ns` 与重检一一对应。每行按
  `warm_profile.transaction_markers` 记录进入事务前、进入后、退出前、完成回滚后
  四个相对提交时点的纳秒偏移。每个事务必须包住一次且仅一次重检。
  `transaction_ns` 统计整段事务，其中 `begin_ns` 含进入事务的准备工作，
  `recheck_ns` 只含校验函数，`rollback_ns` 含退出事务的回滚。三项之间还有
  结果比对等开销。历史报告只记录校验函数，无法从中还原完整事务。
- 在这组固定输入下，B 打开、候选检索、复算、F 打开与打分、结果物化各需观察到
  重检，B 过滤的重检取决于查询是否带过滤条件。读取批次可变，跨阶段的计时
  按重叠长度拆分，次数归入校验函数开始的阶段。交付、发布和关闭各需一次完整
  的同步重检事务。仅当冷读校验确认有 T 命中时，补取阶段还需一次完整事务。
  **阶段耗时已包含事务，事务耗时已包含重检，不能重复相加。**
- `mean_outside_transaction_ms` 为每条查询的阶段或总耗时扣除上述重检事务后的
  均值。按查询汇总时仍含首次准入、原生计算、broker 排队和通信等开销。
  这些墙钟时间无法直接区分 CPU、I/O 等待或调度延迟。
- `warm_profile.summary` 按全部、过滤和不过滤分别汇总。阶段占比按累计纳秒
  计算，分位数从单条样本独立计算，各阶段 p95 不可相加。独立 strace 重放仍
  逐条要求重启时读 NVMe 文件、RAM 重查无设备读取，两个热阶段都无回源。

### 每次重检由七条 SQL 减至两条

原来先锁定 control，再分别读取 typed layout、reader session、lifetime advisory
lock、视图归属、Reader/BoundReader 和 pin 集合。现在仍以独立的
`SELECT ... FOR UPDATE` 校验并锁定 control。获取锁后再发一条 READ COMMITTED
查询，在同一语句中读取其余证明。保留第二条语句的快照边界，等待锁的读者
才能看到上一位持锁者刚提交的视图关闭或 pin 撤销。这里的语句数仅计校验本身，
不含事务管理。

每次授权仍检查 session owner、fence、backend PID 与启动时间、精确 lifetime
锁、reader 状态和完整 pin 集合。首次捕获读取完整 identity，静态 B 后续重检
沿用原投影。普通向量和 SQL 物化仍读取完整 identity。没有缓存授权结果。
真实 PostgreSQL 回归覆盖布局缺失、owner 或 PID 变化、丢失视图归属、关闭、
撤销 pin、仅释放 lifetime 锁，以及持锁写者在授权等待期间提交关闭的场景。

### 相同输入的两轮本机实测

两轮均以 `--query-count 100 --profile-warm` 依次执行，两个 CPU 核（6、7）、
单客户端串行、独立 PostgreSQL 与 MinIO HTTPS/STS 环境。每轮均包含 50 条过滤和
50 条不过滤查询。每组重启和 RAM 重查都无 S3 请求。两轮各 100 条物理分层
验证均通过，逐查询 Top-10 ID 顺序、路由计数、召回与距离门槛记录一致，
最低／平均 Recall@10 为 0.800／0.991。每轮清理 3 个版本，残留 0。

| RAM 重查 | 均值 ms | p50 ms | p95 ms | p99 ms | 串行 service QPS | 重检总次数 | 重检均值 ms/查询 | 重检占比 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 全部 · 优化前 | 610.151 | 596.353 | 771.236 | 815.021 | 1.6389 | 27,171 | 320.855 | 52.6% |
| 全部 · 优化后 | 459.522 | 451.090 | 574.692 | 607.981 | 2.1762 | 27,171 | 175.541 | 38.2% |
| 过滤 · 优化前 | 666.375 | 650.723 | 786.049 | 884.496 | 1.5007 | 15,498 | 364.550 | 54.7% |
| 过滤 · 优化后 | 494.504 | 483.665 | 586.007 | 755.059 | 2.0222 | 15,494 | 197.596 | 40.0% |
| 不过滤 · 优化前 | 553.927 | 542.474 | 708.285 | 796.205 | 1.8053 | 11,673 | 277.161 | 50.0% |
| 不过滤 · 优化后 | 424.539 | 405.725 | 574.692 | 598.828 | 2.3555 | 11,677 | 153.486 | 36.2% |

按相同 query ID 配对，97/100 条 RAM 重查耗时缩短，耗时差值（前减后）的中位数
为 141.360 ms。两轮均值下降 24.7%，p95 下降 25.5%，
重检合计耗时下降 45.3%。57/100 条查询的重检次数相同。
其余 43 条的次数差异都出现在 `ranked_take`，23 条增加 4 次，17 条减少 4 次，
3 条减少 8 次。两轮总次数恰好相同，不代表每条查询的底层读取分组都相同。
单看次数完全相同的 57 条，RAM 重查均值也从 603.749 ms 降到 463.935 ms。
两轮前后顺序固定，主机调度和本地存储负载会影响对照，不能据此预测云端或多客户端结果。

| 主要阶段（每条均值） | 优化前 ms | 其中重检 ms | 优化后 ms | 其中重检 ms |
| --- | ---: | ---: | ---: | ---: |
| 原生快照与 T 捕获 | 13.512 | 0.000 | 12.815 | 0.000 |
| broker 准入 | 96.674 | 0.000 | 88.649 | 0.000 |
| B 源文件与索引打开 | 128.096 | 76.026 | 94.518 | 44.361 |
| B 过滤 | 39.319 | 28.471 | 26.486 | 15.130 |
| SPFresh 候选搜索 | 22.148 | 11.381 | 16.814 | 6.042 |
| B 向量复算 | 80.376 | 55.440 | 56.699 | 30.059 |
| F 打开与过滤 | 23.807 | 17.163 | 15.722 | 8.928 |
| F 向量打分 | 30.246 | 21.857 | 20.188 | 11.534 |
| T 向量打分 | 0.004 | 0.000 | 0.004 | 0.000 |
| Top-K 排序与 B/F 物化 | 148.234 | 107.016 | 101.611 | 57.614 |
| 命中 T 的业务列补取 | 0.184 | 0.031 | 0.185 | 0.020 |
| broker 关闭 | 19.239 | 1.151 | 18.832 | 0.608 |

表中列出主要阶段。SQL 启动、提交与接收、驱动解码、发布等其余阶段见完整报告。
原生搜索代码、packer、已签名 scanner、MinIO 与 profiler 保持一致。两轮原生
测试驱动的差异是优化后保留 SQL 失败的原始错误，成功查询沿用同一组阶段标记。

| 版本 | 代码提交 | report.json SHA-256 | 测试驱动 SHA-256 |
| --- | --- | --- | --- |
| 优化前 | `ad283ad838dfa77f4dc47d711345fafc0481c0e9` | `f8d2e49058b941ffa3140e40e083ddf3d58b8513b4581d35aeca872ddedc04e4` | `cbc38ac5337d55314eb435c97864251e24470ccc9a867a9a4fbb49c4940e464c` |
| 优化后 | `9b69a0c4dfcccd316bdab3883b6e5280b25de802` | `b269ae970cbd063d4e4965bb3f84a1e1defca1aa4e1a6191215a11c0428b9f5b` | `6a4769d36d852a7a0306ebb4b7aaa888f50e6d8370d9dfb722988a7feeeb4093` |

两轮 workload runner SHA-256 均为 `7012aa7378bb3ecf65d9d81cb4d74e8d209c73d229eed83f759b0b4c3b33f03b`，
分阶段统计模块 SHA-256 为 `0b65372fafb7fddd4a53c6dc50a0c46d64c027cf06cf4b0af81693549f41e249`。
沿用上表中 pack、postgres_extension 和 MinIO 的工件指纹，复现时从相应提交构建驱动。

上表记录两轮采样时的代码。之后加严了诊断校验，未改动查询和授权路径。
用新校验器重放这 200 条原始时间线，逐条分解与分组汇总均保持一致。
逐条分别删除交付、发布、关闭记录，另对 6 条命中 T 的样本删除补取记录，
共构造 606 个缺失记录的反例，全部被拒绝。

## Broker 准入与原生行号

### 准入耗时如何计算

沿用 `--profile-warm`，只在同进程 RAM 重查中计时。每条查询的
`warm_profile.admission_offsets_ns` 以客户端提交为时间零点。首尾分别对齐
`broker_admission` 的两个原生边界，中间各点按 `warm_profile.admission_markers`
的顺序记录。首段计入 `dispatch`，其余区间从对应标记开始。各项互斥，
`admission_ns` 的和必须等于准入总耗时。所有这些耗时已经包含在 SQL 延迟里。

| 报告字段 | 计时范围 |
| --- | --- |
| `dispatch` | 首次打开 broker 连接至开始登记会话，以及各调用之间的间隔 |
| `postgres_connect` | 四次 PostgreSQL 建连及设置 search path。登记会话两次，捕获和打开视图各一次 |
| `session` | 创建 reader session、持有生命周期锁和提交登记，扣除建连 |
| `capture` | 核对原生快照、索引头和文件清单，包含捕获事务的提交，扣除建连和固定版本 |
| `pin` | 复核源和索引绑定，登记引用、reader 和视图归属 |
| `ranges` | 取得操作锁、读取对象及版本信息等，扣除建连和首次完整校验 |
| `initial_check` | 取得 control 锁并首次完整校验 ReadView，对齐 `initial_check_offsets_ns` |
| `descriptor_reply` | 从视图就绪到 Rust 完成接收，包含可见偏移生成、描述符编码和传输 |

每组的 `warm_profile.summary.<group>.admission` 记录每项的均值、p50、p95
及其在本组**累计准入时间**中的占比。四次连接时间仅统计准入，同一查询中
后续关闭时使用的连接在 `broker_close` 内。采样器在测试进程内生效，
不持有跨查询的连接或授权结果。

### 减少原生 B 绑定中的重复数据

对于 PostgreSQL `ATTACH`，原生 Vortex 文件的物理行号是从零开始的连续偏移。
源文件描述符已有 `rows`，查询快照的文件清单也已包含各文件的删除偏移。
因此原生 source 和 generation 的绑定不再重复存储整列 `row_ids`，
ReadView 也无需再存一份 `visible_source_rows`。在 control 行锁内只取当前
索引头、revision 和源键，完整验证文件身份并固定该快照的源文件与索引版本。

broker 打开固定视图后，按 B 的文件 ID 找到快照中的对应文件，再核对文件描述符
和快照顺序。只用该文件的删除偏移生成递增的 `visible_offsets`，原生查询协议不变。
这一步仍需遍历 B 的物理行。显式 typed source 仍按它自己的非连续 ID 列表恢复偏移。
R6 使用新建的 typed layout 4 schema 和重新发布的绑定。显式展开行号的旧原生绑定会被拒绝。

### 100 条查询的准入对照

沿用同一套签名 scanner、原生驱动、packer、runner、计时模块和 MinIO。两轮在同一主机上
依次执行，固定 CPU 6、7，单客户端串行，各 50 条过滤和 50 条不过滤查询。
两轮都用 `--query-count 100 --profile-warm`，各自创建 PostgreSQL 目录和 MinIO 实例。
第一轮使用展开行号的 typed layout 2，第二轮使用 typed layout 4 和 `bound-manifest-v2`。
两轮都包含新加的准入计时，和上文 #126 的历史采样分开报告。

| 准入子阶段 | 优化前均值 ms | 优化前占比 | 优化后均值 ms | 优化后占比 |
| --- | ---: | ---: | ---: | ---: |
| `dispatch` | 0.511 | 0.5% | 0.542 | 1.3% |
| `postgres_connect` | 10.764 | 11.3% | 11.678 | 27.8% |
| `session` | 4.959 | 5.2% | 5.395 | 12.8% |
| `capture` | 11.303 | 11.9% | 8.627 | 20.5% |
| `pin` | 44.780 | 47.0% | 3.003 | 7.1% |
| `ranges` | 8.355 | 8.8% | 3.583 | 8.5% |
| `initial_check` | 9.778 | 10.3% | 5.248 | 12.5% |
| `descriptor_reply` | 4.741 | 5.0% | 3.991 | 9.5% |

| 查询分组 | 准入均值 ms | 准入 p50 ms | 准入 p95 ms | RAM 均值 ms | RAM p50 ms | RAM p95 ms | 重检总次数 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 全部 · 前 | 95.191 | 90.903 | 141.539 | 478.809 | 462.137 | 579.672 | 27,167 |
| 全部 · 后 | 42.065 | 39.544 | 56.725 | 433.271 | 413.772 | 552.859 | 27,147 |
| 过滤 · 前 | 93.162 | 88.765 | 133.524 | 509.454 | 509.930 | 629.071 | 15,514 |
| 过滤 · 后 | 41.846 | 39.272 | 56.725 | 474.683 | 462.485 | 581.386 | 15,502 |
| 不过滤 · 前 | 97.220 | 91.885 | 143.182 | 448.165 | 436.252 | 569.233 | 11,653 |
| 不过滤 · 后 | 42.285 | 39.544 | 59.586 | 391.859 | 391.185 | 513.526 | 11,645 |

按查询 ID 配对，99/100 条准入缩短，68/100 条端到端 RAM 重查缩短。
准入均值下降 55.8%，准入 p95 下降 59.9%。
RAM 重查均值下降 9.5%，RAM p95 下降 4.6%。
两轮各阶段重检次数均相同的查询有 63 条，这些查询的 RAM 均值从 476.101 ms
降到 431.623 ms。其余 37 条的重检次数差异都在 `ranked_take`。

| 阶段 | 优化前均值 ms | 优化后均值 ms | 优化前 p95 ms | 优化后 p95 ms | 优化前 p99 ms | 优化后 p99 ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 冷读 | 1461.934 | 1489.794 | 1778.567 | 1861.949 | 1954.468 | 2637.342 |
| 重启 NVMe | 563.820 | 522.890 | 683.988 | 687.962 | 760.771 | 878.138 |
| 同进程 RAM | 478.809 | 433.271 | 579.672 | 552.859 | 645.732 | 767.752 |

三阶段的 p99 在第二轮都更高。按最近秩，100 条查询的 p99 由第二慢的样本决定。
第二轮最慢的两条 RAM 重查为 ID 71 和 72，分别耗时 903.847 和 767.752 ms。
对照同一查询 ID 的两轮原始计时，ID 71 的准入缩短 17.636 ms，
但 B 文件和索引打开耗时增加 348.601 ms，达到 437.759 ms。
ID 72 的准入增加 15.587 ms，B 向量复算耗时增加 229.598 ms，达到 286.732 ms。
各阶段耗时包含阶段内的授权重检。
冷读最慢两条为 ID 73、72，NVMe 最慢两条为 ID 71、72。保留全部样本，
当前证据不足以判断这些慢查询的成因。独立固定 RAM 闭环的吞吐从 2.1343
变为 2.1176 QPS。[第二组交换了执行顺序](#交换运行顺序后复测尾延迟)。
分段与分位数由原始纳秒值分别计算。固定顺序的两次本机测量受主机调度和磁盘负载影响，
无法直接外推至 AWS 或多客户端。

两轮每条查询的 Top-10 ID 顺序、B/F/T 路由与质量记录均一致。最低／平均 Recall@10
保持 0.800／0.991，各 100 条物理分层验证均通过。NVMe 首查与 RAM 重查的 S3
范围请求均为 0，RAM 重放没有设备文件读。每轮清理 3 个对象版本，残留 0。

| 测量版本 | 提交 | 报告 SHA-256 |
| --- | --- | --- |
| 优化前 | `a08160539487d1767b3a2260c140f775fc84c34b` | `bf7c86a90be9ddb9568dc50eb58a5fb31175de7ec0d2dd7d8cf11dcb5774ebaf` |
| 优化后 | `5db4e27f50c0b66582abe1d7c787816b926bbcac` | `8c7046dbf40a51dcc517a1b9f4101daff768adf22aa52ae8cd4d271438ea2def` |

两轮的 runner SHA-256 均为 `9ad04ba120426154ee79a4d79dd08b820574207ebf6216d8ba2e457713310e22`，
计时模块为 `61f6a35cde05491725868abdea3ec3afb51e22a28b35046ca2ee664938a64885`，
原生驱动为 `6a4769d36d852a7a0306ebb4b7aaa888f50e6d8370d9dfb722988a7feeeb4093`。

### 交换运行顺序后复测尾延迟

A 使用展开的行号，B 使用紧凑绑定。首组按 A1、B1 执行，
第二组交换顺序，先跑 B2，再跑 A2。换序只改变两版的执行先后，每轮仍按相同顺序执行
100 条查询。两组在同一台主机的不同时间段完成，沿用 CPU 6、7 和单客户端串行设置。
四轮均使用 `--query-count 100 --profile-warm`，输入、原生驱动、packer、
签名 scanner、MinIO、负载脚本和计时模块一致。
B2 对应的提交包含 B1 之后的测试和文档修订，运行中的实现与 B1 一致。

下表按实际执行顺序排列，延迟单位为 ms。闭环吞吐来自独立的固定热集合重放，
每轮循环 5 次，每次 4 条查询。

| 轮次 | 准入均值 | 准入 p99 | RAM 均值 | RAM p95 | RAM p99 | NVMe p99 | 冷读 p99 | RAM QPS |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| A1 | 95.191 | 144.421 | 478.809 | 579.672 | 645.732 | 760.771 | 1954.468 | 2.1343 |
| B1 | 42.065 | 62.153 | 433.271 | 552.859 | 767.752 | 878.138 | 2637.342 | 2.1176 |
| B2 | 37.099 | 68.099 | 398.189 | 505.882 | 605.287 | 754.076 | 2220.333 | 2.4479 |
| A2 | 98.929 | 153.462 | 490.398 | 645.176 | 703.509 | 826.786 | 2246.544 | 2.0399 |

两组均按相同查询 ID 配对。下表中箭头从 A 指向 B，百分比为同组 B 相对 A 的变化。

| 指标 | 第一组 | 第二组 |
| --- | ---: | ---: |
| 准入缩短的查询数 | 99/100 | 100/100 |
| RAM 缩短的查询数 | 68/100 | 89/100 |
| RAM 配对节省时间中位数（ms） | 52.980 | 93.944 |
| 冷读 p95（ms） | 1778.567 → 1861.949 | 1948.898 → 1836.539 |
| 冷读 p99 变化 | +34.9% | -1.2% |
| NVMe p95（ms） | 683.988 → 687.962 | 796.405 → 631.175 |
| NVMe p99 变化 | +15.4% | -8.8% |
| RAM p95（ms） | 579.672 → 552.859 | 645.176 → 505.882 |
| RAM p99 变化 | +18.9% | -14.0% |

两组中准入都缩短的查询有 99 条，RAM 端到端耗时都缩短的有 63 条。
两组的准入均值分别下降 55.8% 和 62.5%，RAM 均值分别下降 9.5% 和 18.8%，
RAM p95 分别下降 4.6% 和 21.6%。三个阶段的 p99 在第一组都上升，在第二组都下降。
RAM 闭环吞吐在第一组略降，在第二组上升。两组数据支持准入和 RAM 均值的改善，
尚无法判断尾延迟和吞吐的变化是否能稳定复现，也不能将波动归因于执行顺序。

各轮 p99 单独取 100 条中的第二慢样本。下表列出每个阶段最慢的三个查询 ID，按耗时降序排列。

| 轮次 | 冷读 | NVMe | RAM |
| --- | ---: | ---: | ---: |
| A1 | 55、0、46 | 13、40、55 | 13、55、31 |
| B1 | 73、72、74 | 71、72、3 | 71、72、73 |
| B2 | 96、91、93 | 95、91、94 | 95、91、53 |
| A2 | 41、53、51 | 53、41、43 | 49、75、77 |

第一组候选版最慢的三条 RAM 查询 71、72、73，在 B2 中分别耗时 401.931、
341.278、394.925 ms。B2 最慢的两条 RAM 查询换成了 95 和 91。
两条耗时最长的阶段都是打开 B 文件和索引，分别为 151.788 和 133.417 ms，
其中 PostgreSQL 重检分别占 66.525 和 61.340 ms。
现有记录可以区分重检内外的耗时，仍无法区分计算、等待 I/O 和调度延迟。

四轮的 400 条查询均通过物理分层校验，逐条 Top-10 ID 顺序、B/F/T 路由及质量记录一致。
最低和平均 Recall@10 分别为 0.800 和 0.991。热读没有 S3 范围请求，
RAM 重放没有设备文件读。每轮清理 3 个对象版本，残留 0。全部样本参与统计。
四轮只覆盖两组本机单客户端对照，同一查询重复出现，不能据此估计生产 p99 或 AWS 吞吐。

| 新增轮次 | 提交 | 报告 SHA-256 |
| --- | --- | --- |
| B2 | `1780778f07688cdca7b7461aaaa36eac98d15f58` | `1d400e4363cf4dee67cc80b0bb495debfb4480a6f756adea4f404e31449ff1c1` |
| A2 | `a08160539487d1767b3a2260c140f775fc84c34b` | `fe82e3555bad2c9ff04fcbe1353300925c35b9119c0a631d7effc1fd5a63c915` |

### ReadView 重检事务与 B 文件开销

在 `Backend._transaction` 中，只有走回滚分支时才省去
`SET LOCAL synchronous_commit=on`。该方法的提交分支仍显式设置同步提交。
首次打开和普通物化中的只回滚事务也各省去一条设置语句。

对准入后的一次成功重检，同步 `execute` 由五次减至四次，依次为
READ COMMITTED 的 BEGIN、锁定 control、在锁后读取证明、ROLLBACK。
两条校验 SQL 保持独立。下表的事务计时和重检次数仅覆盖准入后的重检。
没有延长授权有效期，也没有跨读取复用授权结果。

[真实 PostgreSQL 回归](../test/vane/test_vane_vortex_remote_static_b_sql.py)
把连接默认隔离级别设为 SERIALIZABLE，关闭会话的同步提交。交替执行回滚、
提交、回滚，核对每次事务的隔离级别、同步设置、执行序列和退出后的会话设置。
持锁写者提交撤销后，等待中的授权仍须失败。

在 CPU 6、7 上串行执行一次基线和一次候选版，各用独立的 PostgreSQL 与
MinIO HTTPS/STS 环境。两轮都启用 `--query-count 100 --profile-warm`，
依次执行同一批 50 条过滤和 50 条不过滤查询。基线含新增的计时逻辑，仍对
只回滚事务执行同步设置。两轮均从原始时间戳复算每个事务与各个阶段的交集。

下表选取三个阶段和 RAM 全程。次数为整轮合计，时间为每条查询的平均值（ms）。
完整事务包含进入、校验、回滚及其间的结果比对等开销。各列独立舍入。

| 阶段 | 重检总次数 | 总耗时 | 完整事务 | 进入 | 校验函数 | 回滚 | 事务外 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| B 文件与索引打开 · 前 | 5700 | 94.240 | 61.354 | 9.154 | 45.101 | 6.663 | 32.887 |
| B 文件与索引打开 · 后 | 5700 | 93.936 | 57.780 | 5.228 | 45.216 | 6.882 | 36.156 |
| B 向量复算 · 前 | 4940 | 58.064 | 45.917 | 8.473 | 31.024 | 6.029 | 12.147 |
| B 向量复算 · 后 | 4940 | 55.043 | 42.680 | 4.827 | 31.104 | 6.351 | 12.362 |
| 结果排序和取列 · 前 | 9196 | 104.035 | 88.326 | 16.236 | 59.566 | 11.775 | 15.709 |
| 结果排序和取列 · 后 | 9232 | 97.811 | 81.585 | 9.277 | 59.431 | 12.112 | 16.226 |
| RAM 全程 · 前 | 27139 | 414.973 | 261.860 | 46.069 | 180.442 | 33.202 | 153.114 |
| RAM 全程 · 后 | 27175 | 401.760 | 243.575 | 26.229 | 180.884 | 34.263 | 158.185 |

每次进入重检事务平均耗时从 169.75 µs 变为 96.52 µs。
完整重检事务占 RAM 总耗时的比例从 63.1% 变为 60.6%。
下列分位数按每轮各 100 条查询独立计算，单位为 ms，p99 取第二慢样本。

| RAM 阶段 | p95 · 前 | p95 · 后 | p99 · 前 | p99 · 后 |
| --- | ---: | ---: | ---: | ---: |
| B 文件与索引打开 | 118.797 | 123.883 | 128.099 | 127.551 |
| B 向量复算 | 72.326 | 71.135 | 81.823 | 79.106 |
| 结果排序和取列 | 135.579 | 127.694 | 154.724 | 146.969 |

| 端到端 | 均值 · 前 | 均值 · 后 | p95 · 前 | p95 · 后 | p99 · 前 | p99 · 后 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 冷读 | 1357.053 | 1364.346 | 1577.896 | 1649.769 | 1631.764 | 1808.985 |
| NVMe 首查 | 494.660 | 479.108 | 607.989 | 585.491 | 685.517 | 624.113 |
| RAM 重查 | 414.973 | 401.760 | 513.561 | 500.973 | 557.550 | 540.226 |

按查询 ID 配对，61/100 条 RAM 重查更快。用基线耗时减去候选版耗时，
差值中位数为 7.779 ms。独立的固定 20 次 RAM 闭环重放
从 2.5841 变为 2.4751 QPS。

100 条查询的事务进入时间合计逐条缩短，71 条查询的完整重检事务总耗时下降。
两轮重检总次数相差 36 次，差异全部落在 `ranked_take`。其中 30 条查询多
4 次，19 条少 4 次，1 条少 8 次，另外 50 条相同。这里对比的是相同查询，
实际读取批次可以不同。

RAM 均值下降 3.18%，但 B 文件与索引打开的 p95 上升。候选版 RAM 第二慢的
查询 ID 30 在两轮都进行了 57 次打开阶段的重检。该阶段总耗时由 127.222
增至 261.092 ms，重检事务由 75.877 降至 51.622 ms，事务外耗时由 51.345
增至 209.469 ms。需要继续拆分打开阶段的事务外时间，才能定位这条慢查询。

冷读 p95 和 p99 均上升，独立 RAM 闭环吞吐下降。这里保留全部样本。
单组固定顺序的本机对照只能确认重检少执行一条语句和本次测得的耗时变化，
无法确定尾延迟与吞吐是否能稳定改善，也不能外推至 AWS 或多客户端。

两轮的 Top-10 ID 顺序、B/F/T 路由和质量记录逐条相同。最低／平均 Recall@10
为 0.800／0.991。200 条查询均通过物理分层检查。重启首查与 RAM 重查均无
S3 范围请求，RAM 的独立跟踪中没有设备文件读。每轮清理 3 个对象版本，残留 0。

| 测量版本 | 提交 | 报告 SHA-256 |
| --- | --- | --- |
| 前 | `8cd0666b179e029fc5a5245ddee9e199d55db9bb` | `d61c6e539a0ef02d84e90d54db6c90826dce8403a1058d430063c63e3b2efcbb` |
| 后 | `3cf51f642ffca41f1f5a9d95fb784ee657b133a2` | `c18d4c8813501d2f06144290416afc854e88d87db846e8184740a75e3096ae21` |

两轮的 runner SHA-256 均为 `04c80e035d807c02884d0d8d614b2fcb797c40cf2f2abf743d5b5c2d103c5024`，
计时模块为 `32edf707ee194432c635f2de53337e6a79ece83a150ba905b35dc0cafb4379b8`，
原生驱动为 `6a4769d36d852a7a0306ebb4b7aaa888f50e6d8370d9dfb722988a7feeeb4093`。
