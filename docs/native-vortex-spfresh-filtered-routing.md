# R5 静态 SPFresh 过滤路由回放

本轮复用 #111 的 384 维 Qdrant 文档嵌入、物理行和已封存 B1／B2／B3。两组回放使用同一业务快照、100 条留出查询，以及无过滤和 `article` 过滤两种条件。[数据与发布验证](native-vortex-qdrant-docs-recall.md)

对照组选 BKT 返回的前 64 个 head，再按可见行过滤候选。实验组在同一 BKT 遍历中，仅允许能命中某个可见匹配行的 head 进入结果堆。head 自身匹配，或所属 posting 含匹配行，均满足条件。head 位图从本次封存产物中的 `head_ids.bin`、`postings.bin` 和 `rows.bin` 导出，每段的位图由同一过滤组的所有查询复用。

两组经原生 SPFresh 查询取得候选后，按 ReadView 中的真实向量重算平方 L2，并与已 flush 的 F 精确候选合并。F→B3 后第三段加入 ANN。对照组逐查询核对 #111 的 SQL 候选数和命中顺序，并按既有 Float32 容差核对距离。实验组的无过滤控制将所有 head 标为合格，检查排名和候选数。每个原生调用都使用 `max_check=4096`、`internal_results=64` 和 `search_pages=12`。[回放脚本](../test/vane/test_vane_vortex_spfresh_filtered_routing.py)

## 结果

签名安装态回放使用 CPU 6–11 和原有线程设置。F 精确扫描和 B3 ANN 两段测试使用同一业务快照 22，分别对应索引 revision 3 和 4。两轮完整回放均复现 400 组 SQL 对照。

| 尾批路由 | 过滤 | Recall@10 最低／平均，对照 | Recall@10 最低／平均，实验 | Recall@10 < 0.8，对照→实验 |
| --- | --- | ---: | ---: | ---: |
| F 精确扫描 | 无 | 0.9／0.999 | 0.9／0.999 | 0→0 |
| F 精确扫描 | `article` | 0.1／0.895 | 0.9／0.996 | 14→0 |
| B3 ANN | 无 | 0.9／0.999 | 0.9／0.999 | 0→0 |
| B3 ANN | `article` | 0.1／0.895 | 0.9／0.996 | 14→0 |

B1、B2、B3 的 `article` 合格 head 分别为 259／860、273／860、11／64。无过滤控制的排名和候选数逐条一致。实验组在 F→B3 前后的 200 对查询中命中顺序和距离也逐项一致。

两个回放版本的单段峰值均为 BKT 的 800 个 checked leaves 和 64 个选中 posting。回放检查每个 posting 的长度在 12 页以内。采用试验 SDK 的 `spfresh_workspace_tests` 和 `spfresh_posting_tests` 均通过。

本结果覆盖固定数据和三段已封存产物，对应独立构建的回放库。生产接线还需验证稀疏过滤下的 BKT 检查硬上限，以及 head 成员关系在现有内存预算下的开销。

## 重跑

以 #111 的步骤生成完整的 `below_recall_gate` 报告及三段封存产物。继续使用同一个签名 Vane 环境和同一 catalog 路径。为 SDK 试验准备单独的 SPFresh `5893eb61` 和 Vortex `dc0b9c5a` checkout，以及已有的 PIC OpenMP 和 zstd 静态库。[固定数据与重跑命令](native-vortex-qdrant-docs-recall.md#重跑)

```bash
route_dir="$PWD/test/vane/spfresh_filter_routing"
test "$(git -C "$spfresh_source" rev-parse HEAD)" = 5893eb61ee3b18610b6b00f1939be7dae1af8904
test "$(git -C "$vortex_source" rev-parse HEAD)" = dc0b9c5a28967930af231ae1dd69805bbca9792a
git -C "$spfresh_source" apply "$vortex_source/vortex-index-spfresh/native/static-only.patch"
git -C "$spfresh_source" apply --unidiff-zero "$route_dir/sdk-replay.patch"
taskset -c 6-11 cmake -S "$route_dir" -B /tmp/r5-routing-build -G Ninja \
  -DCMAKE_BUILD_TYPE=Release -DVORTEX_SOURCE="$vortex_source" -DSPFRESH_SOURCE="$spfresh_source" \
  -DOpenMP_CXX_LIB_NAMES=omp -DOpenMP_omp_LIBRARY="$r5_openmp_library" \
  -DZSTD_LIBRARY="$r5_zstd_library" -DZSTD_INCLUDE_DIR="$r5_zstd_include"
taskset -c 6-11 cmake --build /tmp/r5-routing-build --target vortex_spfresh_pic_check --parallel 2
env -u LD_LIBRARY_PATH VANE_RUNNER=local taskset -c 6-11 \
  python -I -B test/vane/test_vane_vortex_spfresh_filtered_routing.py \
  --proof-dir "$qdrant_proof_dir" --dataset "$qdrant_parquet" \
  --library /tmp/r5-routing-build/native/libvortex_spfresh_pic_check.so \
  --cpus 6,7,8,9,10,11 --output-dir /tmp/r5-routing-result
```

回放库单独构建。结果文件 `report.json` 记录逐查询召回和检查计数。
