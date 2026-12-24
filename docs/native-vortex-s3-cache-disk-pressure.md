# R6 磁盘缓存容量与重复读取

[设计路线图](ducklake-vortex-design-roadmap.md) · [单表压力基线](native-vortex-s3-cache-pressure.md) · [测试入口](../test/vane/test_vane_vortex_s3_cache_disk_pressure.py)

单表的 100 条 SIFT-Small 查询重放在内存淘汰后仍然零回源，缓存文件最多分配
34.688 MiB。这里固定 16 MiB RAM、64 MiB Foyer 磁盘层和系统默认 MSS，
扩大同一 SQL 进程实际访问的数据量。观察超出磁盘预算后，之前从磁盘恢复的数据是否需要
再次回源，背景扫描是否导致热点离开内存。生产准入、淘汰、合并读取与 SPFresh 参数保持不变。

## 快照与查询

在同一个 PostgreSQL 元数据目录中发布七张表，最后取一个 DuckLake 快照。
每张表独立构建 SPFresh，拥有自己的不可变 source、index 和 manifest，共 21 个版本。
每次发布后按对象键和版本确认新增的三个角色，每次查询只允许访问所属表的对象。
报告中用本轮匿名对象编号记录 GET，保留表名、角色、偏移和长度。

| 槽位 | 表 | 原始查询 ID | 用途 |
| --- | --- | --- | --- |
| 0 | `items` | 0 到 3 | 热点和独立对照 |
| 1 | `probe` | 0 | 写入、重启验证、压力后复查 |
| 2 到 6 | `background_0` 到 `background_4` | 每表 0 到 99 | 顺序访问和重放 |

每表沿用同一份[固定输入](native-vortex-siftsmall-recall.md)，包含 9,800 行 B、
192 行 F、8 行 T。第 i 张表的向量及查询向量同时循环左移 17 × i 个坐标，
并给非热点表的 payload 加表名前缀。坐标置换保持平方 L2 距离、过滤条件、精确并列集和
路由分布，各表的向量数据和对象身份不同。独立查询向量仍为 100 个。
报告里的查询编号是 100 × 槽位 + 原始查询 ID，正式运行有 505 个表与查询组合。

每张表先校验全量可见行。每种组合第一次执行时，对照原始查询的精确距离排序、
并列、该表实际向量和业务值、类别、F/T 完整性、快照号、表 ID、文件 ID 及索引 revision。
后续要求完整 SQL 响应与首次一致。每种组合的 Recall@10 至少为 0.8。

## 运行顺序

计时与诊断分别使用自己的缓存，进程依次运行。对照组仅访问四条热点，先预热一遍，
再按和压力组相同的顺序重放。压力组每种模式都用两个串行 SQL 进程。

| 阶段 | 正式 SQL 数 | 检查 |
| --- | ---: | --- |
| 对照填充与重放 | 4 + 200 | 重放纯内存命中、零 GET、零内存淘汰 |
| 首进程写入 | 1 | 以空缓存查询 probe，读到 source 和 index，然后有序关闭 |
| 次进程恢复 | 1 | 在同一设备文件上重启，空内存下重查 probe，零 GET |
| 热点预热 | 4 | 依次使用四条热点 |
| 第一遍访问 | 600 | 五张背景表各查 100 次，每 20 条后依次插入 4 条热点 |
| 压力后复查 | 1 | 在同一进程重查 probe，期间没有其他查询访问它的对象 |
| 第二遍访问 | 600 | 原样重放第一遍，独立汇总热点和背景 |

每轮 2,822 条 SQL，计时和诊断各 1,411 条。`--reverse` 同时反转对照与压力组顺序、
计时与诊断的先后，始终先写入再恢复。诊断逐次采样，计时进程只在末次查询后验证
计数被禁用。每个进程要求启动零回源、全部 GET 成功、查询与进程对账一致，
并在 broker 线程退出后再对账。异常保留已完成的查询和已冻结的字节区间。
延迟、闭环吞吐、RSS、设备请求和内存权重沿用[单表定义](native-vortex-s3-cache-pressure.md#边界和指标)。

## 容量与回源证据

- 在诊断进程中，令 T 为一批成功 GET 的总字节，U 为按不可变对象版本取区间并集的字节，
  F 为核验后发布到缓存的回源条目载荷。合并读取会跨过间隙，重复读取会让 F 多次包含同一区间。
  即使把全部 T − F 都当成首次覆盖的间隙，仍至少有 **max(0, U − (T − F))** 字节不同的有效载荷。
  只用第一遍背景查询计算这个下界，必须严格超过 64 MiB。计时进程的第一遍背景 GET 并集也必须
  超过 64 MiB。另查内存淘汰和设备写请求，文件逻辑长度或已分配空间均不能单独通过验收。
- 两次访问同一组对象时，分别计算上述下界 L₁ 和 L₂。两批区间总并集为 U₁₂。
  **max(0, L₁ + L₂ − U₁₂)** 是两次都发生过有效回源填充的字节下界。
  背景两遍和 probe 的写入与复查分别要求该值大于零。计时进程分别要求两批 GET 并集存在交集。
  每个缓存单独维护覆盖历史，probe 重启时延续，其他缓存独立。
- 对 probe 还要求重启后出现设备读请求，磁盘命中条目数和有效载荷字节与首次填充相同，
  写入和恢复查询均无内存淘汰，恢复无回源。打开设备文件保留 inode，次进程退出后核对
  设备身份。这样能验证曾经由磁盘提供的内容在压力后需要重读。无法据此精确计数
  Foyer 内部回收了多少区块，或确定物理 NVMe 介质读写量。
- 热点单列 RAM、磁盘、回源和延迟，压力下的命中率与延迟均不设通过阈值。
  该负载是同机单客户端串行测试，不能外推到跨主机延迟、生产并发或真实 AWS。

## 复现

按[原有环境要求](native-vortex-s3-cache-workload.md)准备签名驱动、打包器、scanner、
PostgreSQL、HTTPS MinIO 和 SIFT-Small。选择两个可用 CPU。缓存放在本机直挂 NVMe 上。
每轮指定新的输出和对象目录，所有命令串行执行。

```bash
cpus=6,7
taskset -c "$cpus" python -I test/vane/test_vane_vortex_s3_cache_disk_pressure_unit.py

run_disk_pressure() {
    name="$1"
    shift
    taskset -c "$cpus" ionice -c2 -n7 nice -n15 python -I \
        test/vane/test_vane_vortex_s3_cache_disk_pressure.py \
        --driver "$DRIVER" --pack "$PACK" --postgres-extension "$SCANNER" \
        --pg-bin "$PG_BIN" --minio "$MINIO" --data-dir "$SIFT_SMALL" \
        --output-dir "$NVME/$name" --object-data-dir "$OBJECT_ROOT/$name" "$@"
}
run_disk_pressure disk-smoke --query-count 8
run_disk_pressure disk-forward --query-count 100
run_disk_pressure disk-reverse --query-count 100 --reverse
```

8 条烟雾测试也建七张表，每表背景查询缩为 8 条，每 8 条后跑四条热点，
共 342 条 SQL。只验链路和恢复，正式容量与回源门槛只对 100 条模式生效。
报告位于各自的 `report.json`，其中 `evidence` 给出两组区间和填充下界，
`disk_summary` 按组和阶段汇总，`runs` 包含逐条原始记录。
