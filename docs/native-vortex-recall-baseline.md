# R5 固定数据集的召回验收

本验收用签名安装态的常规 SQL 和静态 SPFresh 查询 4,096 条 128 维 Float32 向量。固定种子生成 32 个两两邻近的簇，稀有类别约占 3.5%。查询点覆盖簇内、簇边界、四种可见来源及即将替换或删除的行。

## 查询与对照

1. 按既有写入入口各发布 2,000 行 B1 和 B2。再提交并 flush 64 行 F，保留 32 行 T。构建 B2 时核对 B1 的 generation 和封存文件哈希。
2. 在 B1、B2、F、T 各替换一行、删除一行。两段 B 保持原 generation。查询必须读取当时可见的新版本。
3. flush 剩余 T，先查询 96 条可见 F 行，再把同一批文件发布为 B3。两次查询绑定同一业务快照，核对 F 精确扫描切换到 B3 ANN。发布后核对 B1 和 B2 的封存文件哈希，并检查四个替换版本都由 B3 提供。
4. 三段就绪后，用现有 SQL 选择性合并 B2 和 B3。新段引用两段的同一组物理文件和版本，B1 通过封存哈希核对。在原有对象和字节预算内 GC 回收两份被替换的 generation，回收后在同一业务快照对照查询。
5. 每个阶段对 21 个查询点分别跑普通和稀有类别查询。常规 SQL 的 typed hits 与诊断入口逐条相等，诊断中的快照、revision 和 generation 必须与该阶段一致。
6. 用查询实际捕获的快照执行历史 SQL。复用物理行 oracle 核对 Vortex 文件、RowRef 和 typed 值，再全量计算平方 L2，以 Float32 舍入后的距离得出精确 top-k。错误过滤、不可见或重复的命中、旧版本及距离错误均直接失败。
7. 普通和稀有查询分别应用既有 `recall@10 >= 0.8` 门槛。固定并列探针含一个严格更近的点和 12 个在截断处同距的点。并列只按剩余名额计分。两组查询都必须返回来自该阶段各条路由的命中。

## 验收结果

| 阶段 | 业务快照 | 索引 revision | 可见行数 | 普通最低 recall@10 | 稀有类别最低 recall@10 |
| --- | ---: | ---: | ---: | ---: | ---: |
| B1＋B2＋F＋T | 15 | 3 | 4,096 | 1.0 | 1.0 |
| 替换和删除后 | 16 | 3 | 4,092 | 1.0 | 1.0 |
| flush 后 B1＋B2＋F | 17 | 3 | 4,092 | 1.0 | 1.0 |
| 发布 B3 后 | 17 | 4 | 4,092 | 1.0 | 1.0 |
| 合并 B2、B3 并回收旧代后 | 17 | 5 | 4,092 | 1.0 | 1.0 |

共 210 组常规与诊断 SQL 对照。发布 B3 时，两份 F 文件合计 100 条物理行，ReadView 可见 96 条。选择性合并后，新段覆盖 2,100 条物理行，ReadView 可见 2,094 条。报告保存每条查询的实际快照、来源、距离、召回以及截断处的并列数，同时记录 provider、输入摘要、源和索引产物字节数。这组结果限定于上述固定数据集。

## 重跑

在匹配的 Vane、DuckLake、Vortex 测试签名 wheel 安装环境中运行。沿用现有 DuckDB 两线程、SPFresh 设置、事务保护和预算。运行前准备一个未使用的输出目录路径。[签名安装流程](native-vortex-dynamic-publication.md#安装态验收)

```bash
taskset -c 6-11 python -I test/vane/test_vane_vortex_functional_oracle.py
env -u LD_LIBRARY_PATH VANE_RUNNER=local taskset -c 6-11 \
  python -I test/vane/test_vane_vortex_recall_baseline.py \
  --cpus 6,7,8,9,10,11 --output-dir /tmp/vortex-recall-baseline
```

[固定数据与 SQL 用例](../test/vane/test_vane_vortex_recall_baseline.py) · [物理行 oracle](../test/vane/vortex_spfresh_update_oracle.py)
