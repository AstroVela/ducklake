# R5 稀疏过滤的探测预算触顶验收

在签名安装态发布一个覆盖 30,000 行的静态 B。固定该业务 ReadView 和封存 generation，比较无过滤、集中匹配和离散匹配。普通和诊断 SQL 逐条核对，并以实际捕获的物理行计算精确平方 L2 Recall@10。每组使用同一批 24 条独立查询。[签名 SQL 基线](native-vortex-spfresh-filtered-sql.md)

## 固定输入

对 ANN-Benchmarks 的 SIFT 欧式数据使用 `train` 的前 30,000 行和 `test` 的前 24 行。每条向量为 128 个小端 Float32。类别标签由验证夹具生成。集中组取距首条查询最近的 16 条库向量，距离并列按源行号排。首条查询也作为集中组的正向对照。离散组在其余行中按固定前缀和源行号的 SHA-256 取前 16 条。两组各占 ReadView 的约 0.053%。[ANN-Benchmarks 数据源](https://ann-benchmarks.com/index.html)

用经验证的 HDF5 连续数据偏移提取两段原始 Float32。源对象长 525,128,288 字节，ETag 为 `"2bf1ef4c0c3e17031bd64980774eea09-63"`。脚本校验下列子集的长度、哈希和数值范围。

| 文件 | 原文件字节范围（含端点） | SHA-256 |
| --- | --- | --- |
| `train-30000.raw` | 6,240–15,366,239 | `3908d02b0285ccc7fa708a928572eabf4b30780851237266439a0d6ee9e60302` |
| `test-24.raw` | 512,006,240–512,018,527 | `95d4c3f52d4e4792254f9e0ad0cd51768f1f7f7f723f2d6c44b3262893271f3b` |

## 预算与漏项定位

沿用 64 MiB 源数据、向量和索引产物各自的预算。发布后检查一个 B 覆盖全部 30,000 行，原生 head 数为 5,040。按 ReadView 中的物理地址还原允许行位图，用独立进程在同一封存 bundle 上调用实际 SPFresh C ABI。它读取 SDK 的 checked-leaf 计数和所选 posting 数，逐条核对 SQL 候选及距离。过滤用例维持 MaxCheck 4096、64 head、12 页。

原生探针额外复跑 BKT 的合格判断，核对原调用的 checked-leaf 计数和非空 posting 数。对漏掉的真实近邻，按它所在的 head 或 posting 记录是否曾评估归属 head、是否进入 shortlist、以及进入后是否在候选中返回。checked-leaf 计数与树内部的距离计算分别属于 SDK 的不同工作。

## 结果

DuckLake 开发基线为 `3fb3a80`，与测试签名扩展 `9a3cc55` 的构建提交之间只有验证和文档改动。Vortex 文件 provider 为 `4f922e7`，静态 SPFresh 使用 Vortex `ac13c629` 和 SPFresh `5893eb61`。全部查询固定 CPU 6–11 和 DuckDB 两线程，签名检查开启。

72 组常规和诊断 SQL 均绑定业务快照 130、索引 revision 2 和同一个封存 B。读取源、Float32 向量和封存产物分别为 4,057,576、15,360,000 和 55,153,944 字节。最大 posting 实际为 12 页。全部 SQL 的候选及距离逐条匹配原生调用。重开同一 ReadView 后，原生逐查询报告逐字节复现。

| 过滤组 | 查询数 | checked leaves | 用满 4096 且有命中 | 最多所选 posting | 最低／平均 Recall@10 | 低于 0.8 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 无 | 24 | 1,078–1,613 | 0 | 64 | 1.0／1.0 | 0 |
| 集中 | 24 | 4,096 | 24 | 38 | 0.1／0.6625 | 12 |
| 离散 | 24 | 4,096 | 24 | 16 | 0.3／0.575 | 22 |

16 条集中匹配行归属于 39 个合格 head，离散匹配行归属于 44 个。稀疏两组的 183 个漏召回位置按查询计，已计入截止距离并列。其中 173 个来自低于门槛的 34 次查询。所有漏项对应的归属 head 在这些原生遍历中均未进入合格判断。集中组查询 20 最低，仅返回 1 条匹配，Recall@10 为 0.1。离散组查询 7 返回 4 条，其中 3 条属于精确前十。

## 重跑

在合入 #114 的 DuckLake 提交 `40b0f1bc` 上使用测试签名 Vane 环境。对照使用 Vortex 合入提交 `ac13c629` 和该版本的已校验静态 SDK。先下载两段可独立复核的公开输入。[签名构建流程](https://github.com/AstroVela/ducklake/blob/40b0f1bc50439064e402928a56ec07d802255341/docs/vane-native-vortex-proof.md)

```bash
mkdir -m 700 /tmp/r5-sift-cap-input
sift_url='https://ann-benchmarks.com/sift-128-euclidean.hdf5?download=1'
curl --fail --location --range 6240-15366239 "$sift_url" \
  -o /tmp/r5-sift-cap-input/train-30000.raw
curl --fail --location --range 512006240-512018527 "$sift_url" \
  -o /tmp/r5-sift-cap-input/test-24.raw
```

```bash
taskset -c 6-11 cmake -S test/vane/spfresh_sparse_cap -B /tmp/r5-sift-cap-native -G Ninja \
  -DCMAKE_BUILD_TYPE=Release -DVORTEX_SOURCE="$vortex_source" -DSPFRESH_SOURCE="$spfresh_source" \
  -DOpenMP_CXX_LIB_NAMES=omp -DOpenMP_omp_LIBRARY="$openmp_library" \
  -DZSTD_LIBRARY="$zstd_library" -DZSTD_INCLUDE_DIR="$zstd_include"
taskset -c 6-11 cmake --build /tmp/r5-sift-cap-native --target vortex_spfresh_pic_check --parallel 2
env -u LD_LIBRARY_PATH VANE_RUNNER=local taskset -c 6-11 \
  python -I -B test/vane/test_vane_vortex_spfresh_sparse_cap.py \
  --data-dir /tmp/r5-sift-cap-input \
  --library /tmp/r5-sift-cap-native/native/libvortex_spfresh_pic_check.so \
  --ducklake-revision "$ducklake_extension_version" --cpus 6,7,8,9,10,11 \
  --output-dir "$private_proof_dir"
```

`report.json` 保存逐查询召回和触顶结果。召回低于 0.8 时，脚本写完证据后返回 1。
