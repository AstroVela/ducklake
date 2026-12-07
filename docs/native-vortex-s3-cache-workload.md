# R6 MinIO 三级缓存负载验收

本轮以 [R6 MinIO/S3 资格](native-vortex-s3-qualification.md) 的
`b5c16775` 为基线，在真实 HTTPS MinIO 和 PostgreSQL-backed DuckLake
原生 SQL 路径上测量 S3 冷读、NVMe 重启首查与同进程 RAM 热读。沿用已发布的
SPFresh 静态 B、Vortex block cache 和 R6 version/pin 契约；不修改 C++ / Rust、
缓存大小或 posting 路由，不添加兼容层或对象存储 fallback。

这是一项可复现的**单节点、两核、单客户端闭环**基准。不是生产并发容量、远端
网络 RTT、AWS、HA 或硬件 NVMe sector-level I/O 的资格证明。

[总 roadmap](ducklake-vortex-design-roadmap.md) · [单查询重启验收](native-vortex-remote-static-b.md#sql-worker-restart)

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
不当作有效延迟。每次 origin attempt 有独立 token，样本记录起止 event 游标；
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

完整 100-query 固定负载结果待本轮实测填入。
