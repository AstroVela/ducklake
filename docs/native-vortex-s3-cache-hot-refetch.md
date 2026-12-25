# R6 热点集中回源的顺序与间隔实验

[路线图](ducklake-vortex-design-roadmap.md) · [磁盘容量基线](native-vortex-s3-cache-disk-pressure.md) · [负载](../test/vane/test_vane_vortex_s3_cache_disk_pressure.py) · [离线汇总](../test/vane/vortex_hot_refetch.py)

[DuckLake #148](https://github.com/AstroVela/ducklake/pull/148) 两轮均在第 6、16、26、36、46 组出现
四条热点全部回源。它们恰好都在换表后第一个 20 条查询的区间结束时出现。
基线每张表连续查 100 次，因而无法区分表身份、查询间隔和缓存区域回收三个因素。

**集中回源出现在磁盘中的一批热点副本相继被回收、内存又只能覆盖部分请求时。**
整表读取会把写入集中在每张表开头。两张表带来的新增区域已超过同时可见的区域数，
因此热点重新填充后，下一次大规模缺失常发生在两张表之后。改变切表节奏或热点时点，
峰值也跟着改变。[实测结果](#首批-14-轮实测)给出了各组的缺失和回源证据。

## 控制变量

沿用七表、每表独立索引、单快照和逐查询校验。保持 16 MiB 内存、64 MiB 磁盘、
系统默认 MSS、相同原生产物和 SPFresh 参数。每次正式运行都执行两遍各 500 条背景查询。
每张背景表内部仍按原始 ID 0 至 99 的顺序查询。每组热点固定按 ID 0、1、2、3 执行。
计时和诊断进程各用自己的空缓存，并各自验证一次重启恢复。详细门槛见
[容量与回源证据](native-vortex-s3-cache-disk-pressure.md#容量与回源证据)。

| 背景顺序 | 每组前的背景查询数 | 目的 |
| --- | --- | --- |
| `natural` | 20 或 10 | 连续读完表 0、1、2、3、4，复验基线并增加热点频率 |
| `rotate` | 20 或 10 | 改为表 1、2、3、4、0，移动全部表身份，保留换表位置 |
| `stripe` | 20 或 10 | 每表按顺序取 20 条再换表，五表轮转五次。每段长度与热点间隔独立 |
| `natural` 提前 10 条 | 20 | 热点位置由 20、40…500 移到 10、30…490。每遍末尾保留 10 条背景查询 |

每个条件做正序和换序两轮。换序时反转条件、对照与压力、诊断与计时的先后，
始终先填充再重启。`--reverse` 只改变进程次序，表顺序由 `--background-order` 决定。
间隔 20 的每轮包含 200 条穿插热点和 200 条纯热点对照，每种进程均执行该序列，
两种进程共 2,822 条 SQL。间隔 10 的热点与对照各 400 条，共 3,622 条 SQL。
缩短间隔会增加热点执行数，须同时看每千条背景查询对应的总回源量和每条热点的表现。

### 复查探针的位置

正序前四个条件中，间隔 10 的两种整表顺序都只在累计 510 条背景查询后出现四条热点
一起回源。两遍中间恰好单独复查一次 `probe`。为分开这条 SQL 和第二遍起点的影响，
追加一批对照。保持原表顺序，对间隔 20 和 10 分别重跑以下两种条件。

- `--probe-after fill` 在首遍末尾复查，随后执行第二遍。这也是第一批的固定安排。
- `--probe-after replay` 连续执行两遍，再复查同一探针。恢复、预热、热点、背景及复查
  的查询内容和次数均不变。此时探针的重复填充下界反映两遍压力之后的情况。

这个对照根据首批数据提出。新增参数改变了负载脚本指纹，两批各自配对、各自换序。
对照批的中间复查和末尾复查使用同一版本的脚本，比较时使用本批重跑的基线。

## 怎样观察磁盘区域

仅诊断进程的压力组启用 [只读观测](../test/vane/vortex_foyer_residency.py)。测试进程用同一
私有设备文件的已打开描述符读索引页，计时进程关闭统计并跳过观测。
[当前 Vortex 配置](https://github.com/AstroVela/vortex/blob/f412fabfd00ef88174587d46c28f84a1ec9f2450/vortex-io/src/tiered_read_at.rs#L323-L353)
使用 16 个 4 MiB 区域，单写入器、单回收器，保留一个空区域。解析器只针对
[锁定版本](../Cargo.lock) 的 `foyer-storage 0.22.3`，对应 `engine/block` 里的
`buffer.rs`、`scanner.rs`、`manager.rs` 和 `reclaimer.rs`。调整 Foyer 版本或布局后须重新核对。

1. 每个区域从 4 KiB 索引页开始，使用 xxHash64 核对校验和，按对齐后的条目长度定位下一页。
   区域首条记录的插入序号标记本次使用。头页清零或该序号改变时，旧记录离开该区域。
   旧尾部数据不能重新计为当前记录。
2. 恢复后、预热结束、每组热点前后、每 10 条背景查询、复查和每遍结束时取样。
   观测要求前缀与旧记录一致、上次之后的插入序号完整，和累计回源填充数对账。
   异步回收会先清运行时索引、再清磁盘页。因此还要求至少一个空头页和连续两次一致的扫描。
   不满足时最多等待 2 秒，仍不满足就终止并保留已完成记录。
3. 在预热期，唯一的新增填充来自四条热点。用索引内的键哈希跟踪这批记录，按首次插入次序
   分配本次运行内的匿名编号。报告仅包含区域首序号、每区域的热点数和新增的编号与位置，
   不输出缓存键、键哈希或条目值。汇总脚本独立重放这些位置变化，核对每次观测的计数。
4. 每个热点组的回源填充分为组前索引已缺失、组前仍可见且组内重新填充、未匹配预热编号三类。
   最后一类单列。区域中的条目消失后，内存仍可能提供数据。只有同一诊断进程的填充计数
   和新写入才能证实该组重新回源。

文件观测反映两个采样时点之间可见的变化。无法从中读出回收器选择某一区域的具体分支、
单个条目的内存淘汰时刻或物理 NVMe 写入量。取样会读页缓存并可能等后台写入，
不可把诊断进程逐条对应到计时进程解释延迟。两者各自统计回源，热点 p95 只用计时的原始样本。

## 首批 14 轮实测

[#149](https://github.com/AstroVela/ducklake/pull/149) 的首批测量脚本为
[`63ef5d46`](https://github.com/AstroVela/ducklake/commit/63ef5d4605dac87da339892b4904717c35d42f20)。
沿用 [#148 的原生产物和环境](native-vortex-s3-cache-disk-pressure.md#两轮实测)，
CPU 6、7 串行，PostgreSQL 15.13、签名 scanner、同机 HTTPS MinIO 与缓存共用 ext4 NVMe。
共完成 44,308 条 SQL，各轮均通过八项检查。每轮 505 个表与查询组合的命中 ID、路由、
召回与 #148 一致，按组合等权平均的 recall@10 为 0.99109，最低 0.8。纯热点重放均为零 GET。

下表每格依次给出正序和换序。**集中组**指四条热点 SQL 每条都至少有一次 GET。
计时列只统计两遍中穿插的热点，每轮背景查询固定为 1,000 条。间隔 20 的热点为
200 条，间隔 10 的为 400 条。p95 按每轮两遍的原始 SQL 延迟重排，采用最近秩。
内存命中率是独立诊断进程中热点解析条目的比例。

| 背景顺序与间隔 | 热点 GET | 有 GET 的热点 SQL | 集中组 | 热点 p95 ms | 内存命中率 % |
| --- | ---: | ---: | ---: | ---: | ---: |
| 整表 20 | 1,063 / 1,057 | 29 / 28 | 5 / 5 | 501.767 / 524.272 | 66.86 / 66.14 |
| 轮换整表 20 | 1,058 / 1,051 | 30 / 30 | 5 / 5 | 522.796 / 492.286 | 66.77 / 67.64 |
| 整表 10 | 482 / 482 | 28 / 28 | 1 / 1 | 276.828 / 296.900 | 98.56 / 98.56 |
| 轮换整表 10 | 480 / 480 | 28 / 28 | 1 / 1 | 265.365 / 288.922 | 98.56 / 98.56 |
| 每 20 条切表，间隔 20 | 3,663 / 3,636 | 125 / 122 | 18 / 17 | 572.989 / 633.977 | 60.39 / 60.38 |
| 每 20 条切表，间隔 10 | 1,173 / 1,173 | 72 / 72 | 9 / 9 | 355.028 / 309.620 | 96.78 / 96.78 |
| 整表 20，提前 10 条 | 1,272 / 1,275 | 46 / 43 | 8 / 8 | 498.083 / 502.244 | 68.74 / 68.73 |

### 为什么整表读取时约每两张表发生一次

1. **位置跟随写入节奏。** 整表且间隔 20 时，把五张表整体轮换一位后，四轮集中组仍在
   累计 **120、320、520、720、920** 条背景查询之后，占各轮热点 GET 的 98.1% 至 98.5%。
   表身份已全部改变。四轮诊断中，每个集中组开始时，1,153 个预热条目中至少 1,152 个
   已从磁盘区域消失。
2. **写入在表头集中。** 这四轮的每次整表扫描各新增 8 或 9 个区域，交替出现。
   只取每张表的前 20 条就新增了 5 或 6 个区域，合计占全部背景有效填充字节的 66.6%。
   16 个区域中最多 15 个同时可见。首张表结束时，2 个恢复区域、3 个热点区域和
   9 个背景区域均在。读到第 110 条时，首批三个旧区域退出，热点少了 313 个条目。
   到第 120 条时又有两个旧区域退出，其余 840 个热点条目也消失了。热点回源后重新写入，
   第 220 条时仍有 1,137 个可见，到第 320 条时再次归零。
3. **两层共同决定是否回源。** [Vortex 读取路径](https://github.com/AstroVela/vortex/blob/f412fabfd00ef88174587d46c28f84a1ec9f2450/vortex-io/src/tiered_read_at.rs#L685-L742)
   优先读内存，再探测 Foyer。[回源填充](https://github.com/AstroVela/vortex/blob/f412fabfd00ef88174587d46c28f84a1ec9f2450/vortex-io/src/tiered_read_at.rs#L853-L866)
   会写入新条目。整表间隔 10 时，在第 110 条同样少了 313 个条目，但这一组只重新填充
   61 个。四轮均在第 510 条出现唯一的集中组，恰好紧随两遍之间的复查。

首批 1,000 个诊断热点组中，153 组的预热条目组前全部可见，均为零 GET。
还有 495 组已有条目消失，仍为零 GET。90,161 次热点填充中，84,592 次对应组前已缺失的编号，
5,569 次对应组前仍可见且组内重新写入的编号，没有未匹配的填充。一次 GET 可覆盖多个条目。
全部 983 个发生区域退出的采样区间中，退出的 2,128 个旧区域按区间核对都与首序号最小的集合
吻合。这与按写入顺序回收的表现一致，无法据此确定每次实际调用的 Foyer 选择器。

### 改变切表节奏和热点时点

- 每 20 条切表、热点间隔 20 时，两轮首次集中回源都提前到第 60 条。背景下载量从整表时的
  182.701 MiB 升到 616.394 MiB，其中按对象版本重复覆盖的字节从 92.132 MiB 升到
  525.630 MiB。第一遍有效工作集的保守下界分别是 89.651 MiB 和 85.589 MiB，
  二者都超过磁盘容量。更频繁的切换增加了重复读取，不能用总下载量代替不同有效字节数。
- 保持 200 条热点，只把时点提前 10 条，两轮集中组都移到 110、270、290、410、550、
  710、870、890。第 110 条后的热点组开始前已有 313 个条目消失，组内又有 840 个消失，
  同一组重新填充 1,153 个。把这一组的全部回源归给前一段背景扫描会高估背景作用。
- 整表间隔 20 的两轮热点 GET 中，posting 各占 988 / 1,063 和 986 / 1,057 次，
  字节却只占 15.094 / 30.447 和 15.105 / 30.459 MiB。其余来自索引固定部分和 B 源文件。
  因此后续策略应同时比较请求数、下载量和延迟。提高热点查询频率会增加 SQL 数量，不能直接当作优化收益。

## 复现

准备[相同的签名驱动和本机测试服务](native-vortex-s3-cache-workload.md)，并在 Linux 安装
`libxxhash.so.0`（Ubuntu 的 `libxxhash0`）。仅 `--observe-regions` 使用该库。
`NVME` 和 `OBJECT_ROOT` 使用本次独占的目录。以下命令依次执行，两个 CPU 均须可用。

```bash
set -euo pipefail
cpus=6,7
runner=test/vane/test_vane_vortex_s3_cache_disk_pressure.py
taskset -c "$cpus" python -I test/vane/test_vane_vortex_s3_cache_disk_pressure_unit.py
run_case() {
    local label="$1" count="$2"
    shift 2
    taskset -c "$cpus" ionice -c2 -n7 nice -n15 python -I "$runner" \
        --driver "$DRIVER" --pack "$PACK" --postgres-extension "$SCANNER" \
        --pg-bin "$PG_BIN" --minio "$MINIO" --data-dir "$SIFT_SMALL" \
        --output-dir "$NVME/$label" --object-data-dir "$OBJECT_ROOT/$label" \
        --query-count "$count" --observe-regions "$@"
}
run_case smoke 8 --background-order stripe --hot-every 4 --hot-shift 2 --reverse
cases=(natural-20-0 rotate-20-0 natural-10-0 rotate-10-0 stripe-20-0 stripe-10-0 natural-20-10)
reports=()
for run in 1 2; do
    for ((i=0; i<${#cases[@]}; i++)); do
        pos=$i
        extra=()
        if ((run == 2)); then
            pos=$((${#cases[@]} - i - 1))
            extra+=(--reverse)
        fi
        IFS=- read -r order every shift <<< "${cases[pos]}"
        label="${cases[pos]}-$run"
        run_case "$label" 100 --background-order "$order" --hot-every "$every" \
            --hot-shift "$shift" "${extra[@]}"
        reports+=("$NVME/$label/report.json")
    done
done
taskset -c "$cpus" python -I test/vane/vortex_hot_refetch.py \
    --output-dir "$NVME/analysis" "${reports[@]}"
```

另用以下命令复现探针对照，沿用上面的 `run_case`、环境和 CPU。

```bash
run_case probe-smoke 8 --background-order stripe --hot-every 4 --hot-shift 2 --reverse --probe-after replay
probes=(20-fill 20-replay 10-fill 10-replay)
reports=()
for run in 1 2; do
    for ((i=0; i<${#probes[@]}; i++)); do
        pos=$i
        extra=()
        if ((run == 2)); then
            pos=$((${#probes[@]} - i - 1))
            extra+=(--reverse)
        fi
        IFS=- read -r every after <<< "${probes[pos]}"
        label="probe-$every-$after-$run"
        run_case "$label" 100 --hot-every "$every" --probe-after "$after" "${extra[@]}"
        reports+=("$NVME/$label/report.json")
    done
done
taskset -c "$cpus" python -I test/vane/vortex_hot_refetch.py \
    --output-dir "$NVME/probe-analysis" "${reports[@]}"
```

`summary.csv` 每个条件每轮一行，`groups.csv` 每四条热点一行，从 1 开始编号。
`probe_after` 取自计划和两个压力进程实际执行的阶段顺序。
只配对数据集、结果与路由、二进制和脚本指纹、CPU、软件环境、NVMe 设备和 MinIO
设备信息一致的报告。每份正式报告必须通过八项检查。逐条核对 GET、尝试次数、
区间数、字节数和 broker 退出后的计数，再分别核对各进程和整份报告的回源总量。
每次尝试和成功响应各占一个事件。按执行顺序检查查询、进程和整场测试的事件区间是否连续，
防止四条查询 ID 相同的热点组互换后把回源归到错误的时间点。
`background_position` 是两遍累计完成的背景查询数，排除探针和热点。
`preceding_table` 是上一条背景查询的表号，从 0 起。
`regions_retired_between` 统计两组间采样可见的旧区域消失次数，包含在它们之间执行的探针。
`refilled_absent`、`refilled_present`、`unmatched_fills` 相加等于 `source_fills`。
仅名称带 `timed` 的每组数据和 `control_mean_ms` 来自计时进程。

`regions.csv` 在诊断进程中每个采样点一行。`end_query_id` 标明区间最后一条查询。
新增区域包含被复用的槽位，首次观测也计入已恢复的区域。`hot_lost` 按消失的旧区域
统计上次可见的热点副本，`hot_added` 为这批新写入的热点副本。存在区域消失时，
`oldest_retired` 比较消失集合与上次观测中首序号最小的同等数量的区域。
没有区域消失时留空，顺序不同时记为 `False` 并保留记录。这个集合比较无法区分
同一采样区间内的回收先后，也不能证明回收器采用了哪个策略分支。
