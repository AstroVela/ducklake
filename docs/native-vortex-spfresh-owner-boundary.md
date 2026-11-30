# R5 首选归属 head 上限的召回验证

在合入 #115 的 DuckLake 提交 `b8ba5f8b` 上，重开 #114 的业务快照 130、索引 revision 2 和原 30,000 行封存 B。测试签名 DuckLake 扩展为 `7a9ebd3`，文件 provider 为 `4f922e7`。静态探针使用 Vortex `5b1a3a8b` 和 SPFresh `5893eb61`。签名 SQL 诊断确认实际 ReadView、封存 generation 和可见行数。从该视图的物理行构造掩码，直接传给合入版 SPFresh C ABI。[签名接入](native-vortex-spfresh-direct-sql.md) · [原封存输入](native-vortex-spfresh-sparse-cap.md)

## 掩码与探针

从封存 head 和 posting 成员表还原每行的首选归属 head，优先选 posting 页数少的 head，页数相同按 head ID 排。集中组按距首条 SIFT 查询的精确平方 L2 排序，每个首选 head 取首条可见行。离散组从剩余行按固定 SHA-256 顺序取样，也为每个首选 head 取一条。两种布局各使用 128 条已选行的前 64、65、128 条，分别形成嵌套掩码。首条查询同时充当集中组的正向对照，全部六组使用同一批 24 条查询。

CPU 6–11、DuckDB 两线程、MaxCheck 4,096、64 个 head、单 posting 12 页。C ABI 输出候选、checked leaves、实际 posting ID 和逻辑页数。对于 BKT 路径，探针重放资格判断，逐项核对实际 posting ID 的顺序和 checked-leaf 计数。精确对照使用 ReadView 中的 Float32 向量，为每个掩码重新计算 Top-10，单独统计并列截止位的缺口。两个独立进程重开同一产物，原生逐查询报告逐字节一致。SHA-256 为 `b8dc3caf60bd1953c6bcf92f5fac4ed95a8544c36049bfa7d58bd727cef7bb3b`。

## 结果

| 匹配布局 | 首选归属 head | 合格 head | 最低／平均 Recall@10 | 低于 0.8 | 4,096 次叶检查 | posting 数／逻辑页数 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 集中 | 64 | 138 | 1.0／1.0 | 0/24 | 0/24 | 64／216 |
| 集中 | 65 | 140 | 0.2／0.6958 | 12/24 | 14/24 | 5–64／28–347 |
| 集中 | 128 | 229 | 0.1／0.6875 | 13/24 | 13/24 | 8–64／41–352 |
| 离散 | 64 | 220 | 1.0／1.0 | 0/24 | 0/24 | 64／155 |
| 离散 | 65 | 224 | 0.6／0.9083 | 3/24 | 21/24 | 45–64／180–274 |
| 离散 | 128 | 408 | 0.9／0.9833 | 0/24 | 0/24 | 64／240–311 |

64 个首选归属 head 的两组全部走直达，65 和 128 的四组走有界 BKT。96 条 BKT 查询中，48 条用满叶检查预算。低于 0.8 的 28 条全部属于这些触顶样本，其 posting 数均低于 64。它们漏掉 143 条严格近邻，另有 13 个截止位缺口。所有这些位置对应的归属 head 均未进入资格判断。下一轮优先验证如何在同样预算内让更多匹配 head 进入候选。

共用的 BKT 探针也用 #114 的旧版 SDK 重跑，原生报告复现原 SHA-256 `7b361c15a2fe8208e3f914599e33c80c3171d4b53ffdae1fb08b739a08f25534`。

## 重跑

使用 #114 封存输入的私有副本，沿用原挂载绝对路径。候选测试签名环境和原生探针使用合入版 Vortex 及其已校验 SDK。[封存对照和输入哈希](native-vortex-spfresh-sparse-cap.md) · [签名构建](vane-native-vortex-proof.md)

```bash
taskset -c 6-11 cmake -S test/vane/spfresh_owner_boundary -B "$probe_build" -G Ninja \
  -DCMAKE_BUILD_TYPE=Release -DVORTEX_SOURCE="$vortex_source" -DSPFRESH_SOURCE="$spfresh_source" \
  -DOpenMP_CXX_LIB_NAMES=omp -DOpenMP_omp_LIBRARY="$openmp_library" \
  -DZSTD_LIBRARY="$zstd_library" -DZSTD_INCLUDE_DIR="$zstd_include"
taskset -c 6-11 cmake --build "$probe_build" --target vortex_spfresh_pic_check --parallel 2
env -u LD_LIBRARY_PATH VANE_RUNNER=local taskset -c 6-11 \
  python -I -B test/vane/test_vane_vortex_spfresh_owner_boundary.py \
  --data-dir "$sift_dir" --proof-dir "$proof_dir" --output-dir "$result_dir" \
  --library "$probe_build/native/libvortex_spfresh_pic_check.so" \
  --ducklake-revision "$ducklake_extension_version" --cpus 6,7,8,9,10,11
```

`report.json` 记录逐查询召回、实际 posting 数与页数，以及漏项位置。存在低于 0.8 的样本时，脚本写完证据并以 `below_recall_gate` 返回 1。
