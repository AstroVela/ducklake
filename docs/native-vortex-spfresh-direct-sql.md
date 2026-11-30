# R5 归属 head 直达的签名接入

DuckLake 把静态 SPFresh 固定到 Vortex 合入提交 `5b1a3a8b9a2d6dd63f9d6dd28aa17cb9f88a893a`。打开封存产物时，SPFresh 从现有 head ID 和 posting 成员为每行派生一个归属 head。每条允许行优先选 posting 页数最少的归属 head，页数相同按 head ID 排。允许行与去重后的 head 都在现有上限内时，查询直接读取归属 posting，并沿用行可见性、去重与 top-k。[Vortex #40](https://github.com/AstroVela/vortex/pull/40)

查询 crate、锁文件、CI 和原生 SDK 构建入口使用同一个 Vortex 提交。R7 补丁对齐该静态 SDK 的搜索声明和条件编译上下文。展开后的动态 SDK 源码逐文件匹配 #40 的测试签名候选。签名文件 provider 继续使用 `4f922e7`。查询固定 CPU 6–11、DuckDB 两线程、MaxCheck 4,096、64 个 head、单 posting 12 页和 64 MiB 的源数据、向量及产物上限。[签名构建流程](vane-native-vortex-proof.md)

## 验收结果

签名候选来自 DuckLake 提交 `7a9ebd319dc6157f83fc7e2ffd4ac318b1e0312f`，扩展 SHA-256 为 `63913c6aa39bbdca7b41586b56d4cc97cbbc572db488fef362bc263d343a12d8`。签名依赖绑定同一 Vortex 文件 provider，其 SHA-256 为 `acff4165ff8ea2f5f31ccf2aa5741b25c6991df92a173d86af29957ae400db5c`。

对照和候选使用快照 130、索引 revision 2 和同一个 30,000 行封存 B。72 组常规和诊断 SQL 逐项一致。24 条无过滤对照复现 #114 的排名、距离和路由计数。两组稀疏条件各有 16 条可见匹配。

| 过滤 | 查询数 | 最低／平均 Recall@10，对照 → 候选 | 低于 0.8，对照 → 候选 |
| --- | ---: | ---: | ---: |
| 无 | 24 | 1.0／1.0 → 1.0／1.0 | 0 → 0 |
| 集中 | 24 | 0.1／0.6625 → 1.0／1.0 | 12 → 0 |
| 离散 | 24 | 0.3／0.575 → 1.0／1.0 | 22 → 0 |

#113 的 384 维回归重开业务快照 22 的两个检查点，revision 3 对应 F 精确扫描，revision 4 对应 B3 ANN。400 组常规和诊断 SQL 全部达标，与 #113 的排名、距离和 ANN 候选数逐项一致。两个阶段的 `article` 最低／平均 Recall@10 都是 0.9／0.996。删除和 F/T 替换将业务快照推进到 25，旧物理行退出可见集合，B 仍绑定 revision 4。[384 维检查点与可见性契约](native-vortex-spfresh-filtered-sql.md)

同次构建的链接驱动复验在途查询跨类别替换、flush、generation 发布及 4 个源文件的物理回收。旧 ReadView 保留原来的 B/F/T 数据与排名。R7 定向回归通过写线程启动失败清理、Float32 并列和原生路由距离溢出。[在途查询用例](../test/vane/test_native_vortex_search.py)

## 重跑

以 #114 的旧版签名环境生成或恢复已报告的 30,000 行 SIFT 对照。保留 `report.json`、catalog、数据及索引目录的同一检查点。测试签名候选打开检查点的私有副本，沿用原挂载绝对路径，保证 ReadView 中的物理行地址一致。脚本复用 #114 的输入哈希、可见 Float32 行和并列感知的 Recall@10 对照。[触顶对照与数据输入](native-vortex-spfresh-sparse-cap.md)

```bash
env -u LD_LIBRARY_PATH VANE_RUNNER=local taskset -c 6-11 \
  python -I -B test/vane/test_vane_vortex_spfresh_direct_sql.py \
  --data-dir "$sift_dir" --proof-dir "$proof_dir" \
  --ducklake-revision "$ducklake_extension_version" \
  --cpus 6,7,8,9,10,11 --output-dir "$result_dir"
```

384 维回归使用 #113 的两个 catalog 检查点和对应的封存 B。第二个阶段加 `--visibility`，检查删除、F 和 T 中的类别替换，以及无匹配的过滤。[#113 的重跑命令](native-vortex-spfresh-filtered-sql.md#重跑)
