# R5 签名安装态 SPFresh 过滤路由

用常规 `ducklake_vortex_search` 和诊断 SQL 验证合入版 Vortex 的静态过滤路由。DuckLake 在每段 B 上用同一 ReadView 的可见物理行生成 `RowFilter`，并以该段的覆盖快照绑定过滤条件。Vortex 据此筛选能命中允许行的 head。B 的候选按原向量重排，再与 F 和 T 的精确结果合并。[Vortex #39](https://github.com/AstroVela/vortex/pull/39)

## 配对输入

旧安装态先生成两个 catalog 检查点。两者处于同一业务快照，分别绑定两个 B 加 65 行 F 和新增第三个 B。检查点在同一连接上执行原生元数据 `CHECKPOINT` 后保存。新版读取各自的 catalog 副本和同一套封存数据及产物。校验包括实际捕获的业务快照、索引 revision、generation、文件路由和产物字节数。

每阶段对同一批 100 条 384 维留出查询执行无过滤和 `article` 过滤。逐条比较常规 SQL 和诊断 SQL，使用实际 ReadView 的可见 Float32 行计算精确 Recall@10。全部行可见的无过滤组对照命中顺序、距离和候选数。过滤组核对原先低于 0.8 的查询是否恢复，并复验 #112 的最低召回。[数据、发布与旧版结果](native-vortex-qdrant-docs-recall.md) · [独立原生回放](https://github.com/AstroVela/ducklake/pull/112)

新版在 B3 副本上还删除一条已索引的 `article` 行，并把另外两条改为新类别。两条替换分别落在 F 和 T。无类别条件的查询仍要排除旧 B 行，用诊断检查 B 的 ANN 和 F/T 精确结果。已有 native catalog driver 在可见性捕获后暂停查询，让写者提交类别替换和 flush，比较旧查询和重新捕获的视图。

## 构建输入

对照 DuckLake 扩展为 `46562134`。新版扩展 `9a3cc55` 编译自 `9a3cc55718ca43caf8666b6f8e63e114a07a459e`，查询 crate 和静态 SDK 固定到 Vortex 合入提交 `ac13c62966a35ba6c61e28c1bbddc157386177c4`。同一份 `4f922e7` Vortex 文件 provider 由测试签名依赖描述符绑定，产物 SHA-256 为 `acff4165ff8ea2f5f31ccf2aa5741b25c6991df92a173d86af29957ae400db5c`。两组用 CPU 6–11 和 DuckDB 两线程，启用签名检查。SQL 沿用 MaxCheck 4096、64 head、12 页。

R7 构建复用同一上游 SPFresh 版本。静态 SDK 更新后，动态补丁重新对齐 BKT 的树、图距离计算和过滤声明。R7 的定向回归通过，包括写线程启动失败的清理、Float32 距离并列和极端距离下的原生追加与查询。

## 结果

三段的原生文件逐字节匹配 #112 的回放输入。每个检查点的旧、新 SQL 绑定相同的可见物理行和封存产物。

| 尾批路由 | 业务快照 | 索引 revision | 无过滤最低／平均 Recall@10 | `article` 最低／平均 Recall@10，旧→新 | 低于 0.8，旧→新 |
| --- | ---: | ---: | ---: | ---: | ---: |
| F 精确扫描 | 22 | 3 | 0.9／0.999 | 0.1／0.895 → 0.9／0.996 | 14→0 |
| B3 ANN | 22 | 4 | 0.9／0.999 | 0.1／0.895 → 0.9／0.996 | 14→0 |

400 组查询的常规和诊断 SQL 逐项一致。200 组无过滤对照的排名、距离和候选数一致。所有 400 组都复现 #112 的排名和候选数，并在既有 Float32 容差内匹配距离。新版 F→B3 前后的 200 对排名和距离逐项一致。[独立原生回放](https://github.com/AstroVela/ducklake/pull/112)

删除和类别替换把业务快照从 22 推进到 25，查询仍绑定 revision 4 的三个 B。无类别条件时，两条有效替换占据前两名，并与 B 的 ANN 候选合并。各新类别只命中其对应的 F 或 T 行，`article` 不再命中三个旧物理版本，空匹配返回零候选。

同次构建的静态链接 catalog driver 通过类别提交和 flush 的在途 ReadView 回归。查询在可见性捕获处暂停，保留旧快照和旧类别。另一条在途查询跨越 generation 发布、4 个源文件及旧 canonical generation 的回收，仍返回原排名。[在途查询用例](../test/vane/test_native_vortex_search.py)

## 重跑

在旧版测试签名的 Vane 环境中生成检查点。旧版本低于召回门槛时返回 1，阶段和报告仍写入磁盘。两个版本的 DuckLake wheel 分别指向同一个测试签名 Vortex 文件 provider。[签名构建](vane-native-vortex-proof.md)

```bash
env -u LD_LIBRARY_PATH VANE_RUNNER=local taskset -c 6-11 \
  python -I -B test/vane/test_vane_vortex_qdrant_docs_recall.py \
  --dataset "$qdrant_parquet" --cpus 6,7,8,9,10,11 \
  --output-dir "$proof_dir" --save-checkpoints
```

为每个阶段复制目录，并在相同绝对路径挂载独立副本。将挂载目录设为仅当前用户可写，以通过签名缓存的目录身份检查。使用对应的 `checkpoints/$phase.ducklake` 替换副本中的 `metadata.ducklake`。在合入版 Vortex 构建的测试签名环境中执行，`phase` 取 `before-tail-publication` 或 `after-tail-publication`。后者可以在独立副本上加 `--visibility`。

```bash
env -u LD_LIBRARY_PATH VANE_RUNNER=local taskset -c 6-11 \
  python -I -B test/vane/test_vane_vortex_spfresh_filtered_sql.py \
  --dataset "$qdrant_parquet" --proof-dir "$proof_dir" --phase "$phase" \
  --ducklake-revision "$ducklake_extension_version" --cpus 6,7,8,9,10,11 \
  --output-dir "$result_dir"
```
