# R6 固定容量下的 Foyer 热点保留实验

[路线图](ducklake-vortex-design-roadmap.md) · [集中回源定位](native-vortex-s3-cache-hot-refetch.md) · [压力负载](../test/vane/test_vane_vortex_s3_cache_disk_pressure.py) · [配对汇总](../test/vane/vortex_reinsertion.py)

[#149](https://github.com/AstroVela/ducklake/pull/149) 在整表读取下观察到，读到第二张背景表的开头时，
三段热点所在的区域相继退出。把背景表切换间隔缩短到 20 条，热点首次集中回源也会提前。
本实验固定内存和磁盘容量，在回收一个区域时只重写最近有重复命中的条目，观察额外的本地
读写能换回多少 S3 流量和尾延迟。生产 SQL 保持原有策略。

## 筛选与重写

[策略实现](https://github.com/AstroVela/vortex/blob/798e71e2bca38bb34f0fb3b4eb2c39ab20783fd8/vortex-io/src/tiered_read_at/reinsertion.rs)
在 Vortex 的分层范围读取缓存内工作。DuckLake 继续负责固定读视图、对象版本和鉴权，
SPFresh 保持相同的路由、posting 读取和复算参数。算法不知道表名、热点 ID、探针位置或
查询分组。两个实验组使用相同的原生驱动、16 MiB 内存条目预算和 64 MiB 设备，
Foyer 沿用 16 个 4 MiB 区域、一个空区域的阈值、一个写入器和一个回收器。

1. `off` 使用默认回收策略。`recent` 在校验通过的内存命中、磁盘命中和回源填充后，
   按条目载荷字节推进一个缓存内共享的计数器。合并读取的间隙不计，同一次填充的等待者
   共用结果。只有命中可以积累复用证据。回源填充清除同一哈希的旧记录。
2. 连续两次命中同一完整键，计数器差值在 **1 到 8 倍内存容量** 之间时，产生一次保留机会。
   此后最多经过 **4 倍内存容量** 的有效读取仍可使用。一次连续访问中的密集重复不能单独
   触发保护。时间窗按访问量计算，空闲时不衰减。每次回收判断消耗一次机会。
3. 历史表只存块键、哈希和位置计数，八路组相联，组满时替换最久未命中的记录。
   这里使用 16,384 个槽，共 **1 MiB 额外元数据**，不存载荷。进程重启后历史和额度归零。
   哈希冲突可能损失保留机会。磁盘加载仍核对完整键，查询仍按原路径校验条目。
4. 每次填充按有效载荷字节补充额度，最多积累 32 MiB。选中一个条目时，按其序列化长度
   向上对齐到 4 KiB，每字节扣两字节额度。重写不补充额度。因而选中条目的对齐长度
   之和不超过本进程填充载荷的一半。索引页、清理和异步批次的成本另计。
5. Foyer 扫描待回收区域时调用筛选器。对选中的条目，在旧地址退出前开始按键读取磁盘，
   同时进行的复制按对齐长度合计最多一个区域。读失败、键不匹配、已有写入或记录在复制
   期间改变时可以放弃。重写不发 S3 请求，也不把副本插入 RAM。查询缺失时仍可从固定版本读取。

### 为什么重新分配插入序号

锁定的 `foyer-storage 0.22.3` 在[原生重插](https://github.com/foyer-rs/foyer/blob/94d8fbcab9039b4b391600d5efdbadf615c48a4c/foyer-storage/src/engine/block/reclaimer.rs#L138-L166)
中沿用旧序号。[恢复扫描](https://github.com/foyer-rs/foyer/blob/94d8fbcab9039b4b391600d5efdbadf615c48a4c/foyer-storage/src/engine/block/recover.rs#L186-L196)
遇到序号倒退会停止读取该区域，同一批写入里的后续普通条目也可能无法恢复。
[重启测试](https://github.com/AstroVela/vortex/blob/798e71e2bca38bb34f0fb3b4eb2c39ab20783fd8/vortex-io/src/tiered_read_at_tests.rs)
把热条目与冷条目放进同一待回收区域，检查重启后热条目和目标区域尾部的磁盘命中，
再确认冷条目需要回源。直接保留旧序号时，热条目的断言失败。

因此筛选器让 Foyer 释放旧地址，复制通过正常写队列分配新序号。普通填充与复制的提交
串行化。关闭时先停选、等已开始的复制结束，再等最终写入排空。磁盘格式不变。
旧实验的 `--observe-regions` 依赖新增序号数与填充条目数相等，本实验的两组都关闭它。

## 对照与指标

沿用[七表、单快照、重启和容量证据](native-vortex-s3-cache-disk-pressure.md#容量与回源证据)。
每个条件依次跑正序 `off`、正序 `recent`、换序 `recent`、换序 `off`。
换序时同时反转条件、计时与诊断、纯热点与压力组的次序。始终先填充探针再验证重启。
每遍 500 条背景 SQL，连续两遍，中间复查一次探针。每 10 或 20 条背景查询执行同一组
四条热点。整表读取或每 20 条切表。所有条件的首次热点均按间隔安排。

| 指标 | 范围和口径 |
| --- | --- |
| 热点 p95 | 关闭统计的独立进程，两遍穿插热点的 200 或 400 条 SQL，合并原始纳秒样本按最近秩取值。另报等量纯热点对照 |
| 热点回源 | 热点成功 GET 数、发生过 GET 的热点 SQL 数、同组四条热点都发生 GET 的组数 |
| 背景回源 | 每轮 1,000 条背景查询的 GET 正文字节。按不可变对象分别合并半开区间，总字节减去并集得到重复下载量 |
| 总下载 | 两遍的热点与背景 GET 字节之和。另报整个压力进程含热点预热、恢复及探针复查的下载量 |
| 设备写请求放大 | 诊断压力进程从打开后到关闭排空的设备写请求字节增量，除以同一进程校验后发布的回源条目载荷。包含预热、两遍访问与探针，不含独立种子和对照进程 |
| 筛选与提交 | 诊断进程在每条查询后和关闭时核对扫描数、额度不足数、选中数、选中对齐字节与入队尝试数，保存累计值供离线复核。Foyer 队列过载可丢弃尝试，实际设备请求另行统计 |
| 内存 | 诊断进程逐查询记录 RAM 条目权重和进程高水位。清空 RAM 之前冻结淘汰数和条目权重，避免把清空动作计为容量淘汰。排空完成后再读一次进程高水位 |

写请求包含对齐、索引、区域清理等成本，也可能包含失败请求。这里无法测量 NVMe 控制器
或 NAND 的写放大。回源减少时分母也会减小，须同时看绝对写入量。诊断进程独立运行，
不将其每条读写耗时归到另一进程的慢查询。通过条件是正确性、对账、容量和确实发生
重写尝试。性能不设通过阈值。

## 复现

按[本机 MinIO 负载](native-vortex-s3-cache-workload.md) 准备签名扩展、驱动、数据和服务。
使用两个可用的 CPU 和独占目录。一次只运行一个进程组。所有配对报告须来自同一台机器
同一次系统启动。脚本检查系统启动 ID 的摘要，并按单调时钟核对从准备输入到服务退出
的区间互不重叠，包含每轮的七表建索引、上传和清理。汇总时按表名核对各路由的行数、
数据文件和索引包的字节数，检查每个条件的两组相邻且所有条件按相反顺序重测。

```bash
set -euo pipefail
cpus=6,7
runner=test/vane/test_vane_vortex_s3_cache_disk_pressure.py
taskset -c "$cpus" python -I test/vane/test_vane_vortex_s3_cache_reinsertion_unit.py
taskset -c "$cpus" python -I test/vane/test_vane_vortex_s3_cache_reinsertion_sql.py --driver "$DRIVER"
reports=()
run_reinsertion_pair() {
    local order="$1" every="$2" round="$3" policy name
    local policies=(off recent) extra=()
    if [[ "$round" == reverse ]]; then
        policies=(recent off)
        extra+=(--reverse)
    fi
    for policy in "${policies[@]}"; do
        name="rewrite-$order-$every-$round-$policy"
        taskset -c "$cpus" ionice -c2 -n7 nice -n15 python -I "$runner" \
            --driver "$DRIVER" --pack "$PACK" --postgres-extension "$SCANNER" \
            --pg-bin "$PG_BIN" --minio "$MINIO" --data-dir "$SIFT_SMALL" \
            --output-dir "$NVME/$name" --object-data-dir "$OBJECT_ROOT/$name" \
            --query-count 100 --background-order "$order" --hot-every "$every" \
            --reinsertion "$policy" "${extra[@]}"
        reports+=("$NVME/$name/report.json")
    done
}
run_reinsertion_pair natural 20 forward
run_reinsertion_pair stripe 20 forward
run_reinsertion_pair natural 10 forward
run_reinsertion_pair stripe 10 forward
run_reinsertion_pair stripe 10 reverse
run_reinsertion_pair natural 10 reverse
run_reinsertion_pair stripe 20 reverse
run_reinsertion_pair natural 20 reverse
taskset -c "$cpus" python -I test/vane/vortex_reinsertion.py \
    --output-dir "$NVME/rewrite-results" "${reports[@]}"
```

`summary.csv` 逐轮列出原始量，`comparisons.csv` 逐对给出两组的值和变化百分比。
基线为零时百分比留空。冒烟测试改用 `--query-count 8 --background-order stripe`
和 `--hot-every 4 --hot-shift 2`，同样执行两组和换序，单独汇总。
