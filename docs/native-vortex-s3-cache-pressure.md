# R6 单节点缓存压力测试

[路线图](ducklake-vortex-design-roadmap.md) · [原有分层验收](native-vortex-s3-cache-workload.md) · [运行入口](../test/vane/test_vane_vortex_s3_cache_pressure.py)

观察查询集合扩大时，16 MiB 内存首次发生淘汰的位置、64 MiB 磁盘层承接的读取量、
重复向 S3 请求的范围，以及插入分散查询对四条热点查询的影响。保留生产容量、
准入策略、读取粒度和系统默认 TCP MSS。专用跨机 MinIO、真实 AWS 和超过磁盘容量的
工作集各自单独验收。

## 负载与顺序

沿用 [SIFT-Small 固定输入](native-vortex-siftsmall-recall.md) 与
[已有 SQL 路径](native-vortex-s3-cache-workload.md#固定输入)。一次运行只构建一个快照。
10,000 行中，9,800 行在 S3 静态 B，192 行在本机 Vortex F，8 行在 PostgreSQL T。
查询 ID 0 到 99 使用原始顺序，保留普通和类别过滤两类查询。每个 ID 首次返回时
按独立 Float32 精确距离、并列、可见业务数据、类别、F/T 完整性、路由和 ReadView
校验，之后每次要求完整 SQL 结果一致。每条查询的 Recall@10 至少为 0.8。

| 场景 | 新缓存填充 | 同进程重放 | 单轮重放次数 |
| --- | --- | --- | ---: |
| cycle_4 | 0 到 3 | 完整循环 48 次 | 192 |
| cycle_32 | 0 到 31 | 完整循环 6 次 | 192 |
| cycle_64 | 0 到 63 | 完整循环 3 次 | 192 |
| cycle_100 | 0 到 99 | 完整循环 2 次 | 200 |
| mixed | 0 到 3 | 热点与背景查询交替，各 192 条 | 384 |

混合负载每轮按 `SHA256("r6-pressure:<轮号>:<查询 ID>")` 对 4 到 99 排序，
共两轮。每条背景查询之前执行一条热点查询，热点 ID 顺序与 cycle_4 重放完全相同。
报告分别汇总热点和背景，比较时只把混合中的热点子集与 cycle_4 对照。

每个场景用两个独立 SQL 进程和全新的私有缓存目录，依次执行相同序列。
正常顺序先计时后诊断，`--reverse` 同时反转场景顺序与两种进程的顺序，
保留场景内部查询顺序。每个进程先填充再重放，只有最初一条查询面对空缓存。
每轮共执行 2,728 条被测 SQL，计时与诊断各占一半。填充数据单独报告。

## 边界和指标

- 计时进程使用普通 `TieredReadCache::open`。最后一条查询完成后，测试驱动必须拒绝
  读取诊断计数。SQL 延迟从提交到完整响应，以单调时钟计量，p50、p95、p99 采用最近秩。
  请求构造、校验、进程启动和 ATTACH 在单次计时之外。串行服务 QPS 为查询数除以
  SQL 用时总和，闭环 QPS 用整批墙钟时间，包含构造和解析。混合子集只给出服务 QPS。
- 诊断进程在首次查询前通过测试驱动命令 `VORTEX CACHE STATS` 打开可计数节点，
  每次 SQL 后读取同一进程的差值。此命令仅由测试驱动解析。
  [Vortex #52](https://github.com/AstroVela/vortex/pull/52) 在校验通过后统计内存命中、
  Foyer 磁盘命中和回源填充。分母是三类已解析条目之和，另按有效载荷字节计算占比。
  合并成一个请求的条目逐条计，单飞等待者共享一次解析，短尾按实际大小计，
  只为合并读取而跨过的间隙不计入填充。一次诊断记录不能解释另一进程某一条 SQL 的耗时。
- 内存淘汰用 Foyer 分片同步计数，排除替换、主动移除和清空。内存使用量含键。
  `device_read_request_bytes`、`device_write_request_bytes` 为 Foyer 已完成请求的缓冲区长度，
  含对齐、失败操作和后台 I/O。写回可能跨过采样边界，OS 页缓存可能满足读取。
  这些数字不证明字节已持久化或已访问物理扇区。
- SQL 进程的 RSS 和高水位取自 Linux `/proc/<pid>/status`。缓存文件报告逻辑长度和
  `st_blocks × 512` 的实际分配量，在诊断查询间及有序关闭后采样。
  进程 RSS 包含原生索引、运行时和查询内存，文件分配量包含布局开销。
- S3 计量以 broker 校验通过的 206 响应为准，同时保留每次尝试。每个进程对每个
  `(key, version)` 单独求半开字节区间并集。首次覆盖量为本次并集增量，
  重复字节为响应长度减去增量。填充和重放共用覆盖历史，包含跨阶段和部分重叠，
  也包含请求携带的间隙。报告用匿名对象序号、偏移和长度保存逐查询范围。
  这项统计可发现重复传输，单凭重复不能判定磁盘层发生了淘汰。

## 通过条件

沿用私有 PostgreSQL、签名 scanner、HTTPS MinIO、短期凭据、精确版本清理、
无遗留 pin、固定产物哈希、两核亲和性及会话超时。首条查询须覆盖 source 和 index，
启动无回源，所有 GET 尝试均成功。按查询、进程生命周期与 broker 线程退出后的
最终事件逐层对账。回源发生在未计时区间或成功事件跨查询归属均失败。

每条诊断查询都必须解析至少一个条目且结束时内存占用大于零，空缓存首查必须有回源填充。
四条热点重放要求纯内存命中、无淘汰、无 GET。正式 100 条场景重放必须出现内存淘汰、
已验证的磁盘命中和设备读请求。其他压力场景保留实际回源，延迟与吞吐无通过阈值。
原有冷读、重启和热读的逐对物理证据仍由原验收独立检查。

若批次中途失败，保留墙钟时间、已完成查询数、已冻结的范围和重复字节、已返回结果的
校验状态以及最初异常。没有完整结束的批次不生成通过统计。

## 复现

按[现有依赖与原生产物说明](native-vortex-s3-cache-workload.md)准备 Linux 环境。
压力入口无需 strace。使用直接挂载的 NVMe 目录、同版本驱动和 packer、
测试签名的 PostgreSQL scanner 以及哈希匹配的 MinIO 和两个 fvecs 文件。
下列命令中的路径变量指向这些本地产物。输出目录和对象目录须尚未创建。

```bash
cpus=6,7
taskset -c "$cpus" python -I test/vane/test_vane_vortex_s3_cache_workload_unit.py
taskset -c "$cpus" python -I test/vane/test_vane_vortex_s3_cache_pressure_unit.py

run_cache_pressure() {
    name="$1"
    shift
    taskset -c "$cpus" ionice -c2 -n7 nice -n15 python -I \
        test/vane/test_vane_vortex_s3_cache_pressure.py \
        --driver "$DRIVER" --pack "$PACK" --postgres-extension "$SCANNER" \
        --pg-bin "$PG_BIN" --minio "$MINIO" --data-dir "$SIFT_SMALL" \
        --output-dir "$NVME/$name" --object-data-dir "$OBJECT_ROOT/$name" "$@"
}
run_cache_pressure smoke --query-count 8
run_cache_pressure forward --query-count 100
run_cache_pressure reverse --query-count 100 --reverse
```

8 条烟雾测试只运行 cycle_4、cycle_8 和 mixed，验证链路与计量。报告写在各次运行的
`report.json`，含 `scenarios`、`runs`、`pressure_summary`、`quality`、
`origin_accounting` 与 `gates`。CI 运行离线单测，正式负载单独执行。
