# R5 SIFT-Small 验收

本次用 SIFT-Small 的 10,000 条 128 维库向量和 100 条独立查询，验证静态 SPFresh 的构建覆盖和同一 ReadView 的召回。使用 TileDB 文档链接的公开镜像，固定原始输入并按测试实际捕获的 DuckLake 快照重新计算精确平方 L2 top-k。[SIFT-Small 数据规格](https://www.ispras.ru/proceedings/docs/2024/36/1/isp_36_2024_1_7.pdf#page=6) · [镜像出处](https://documentation.cloud.tiledb.com/academy/structure/ai-ml/vector-search/quickstart/index.html)

| 文件 | SHA-256 |
| --- | --- |
| `siftsmall.tgz` | `df5907f88abf25ea8a4ead853266f8405b27f43e64bc306be32dc5531d1e7a93` |
| `siftsmall_base.fvecs` | `1e90414a3254361aba48a0d58e461f7661fb135dabb3da985290e94de8f60fe0` |
| `siftsmall_query.fvecs` | `095af38bda2741be721447ba97e9286fa918ece946be92a9ae133276eddc1a10` |

两种布局分别运行，各使用 4,900／4,900／200 行。原始文件的行号用作业务键。稀有类别取行号 SHA-256 最小的 350 行。哈希顺序用带独立 `segment:` 前缀的 SHA-256 排序库向量，保留业务键与类别。

1. 分别发布 B1、B2，再 flush 200 行尾批作为 F。
2. 对 F 精确扫描和 B3 ANN 各执行普通与稀有类别的全部 100 条查询。两阶段绑定同一业务快照。检查 SQL 诊断、物理行 oracle、可见版本、过滤、距离及截断处并列。
3. 使用每条查询的既有 `recall@10 >= 0.8` 门槛。报告保留低于门槛的查询编号、路由、漏掉的严格近邻和未填满的并列位置。

## 合入后签名安装态验收

DuckLake 查询 crate、验证 probe、原生 SDK、lockfile 和工作流的 Vortex 源码均固定到合入提交 `dc0b9c5a28967930af231ae1dd69805bbca9792a`。SPFresh 仍使用 `5893eb61ee3b18610b6b00f1939be7dae1af8904`，静态补丁 SHA-256 为 `1f4d5d97ad8f76591d113261014e912817684c2c33e910b03595da0f079a99af`。[Vortex #38](https://github.com/AstroVela/vortex/pull/38)

安装测试签名 wheel，DuckLake 构建于 `46562134`，Vortex 文件 provider 采用工作流固定的 duckdb-vortex `4f922e73`。DuckLake wheel 的依赖描述符绑定该 provider 的版本和产物哈希。全部测试固定 CPU 6–11，DuckDB 使用两个线程，扩展签名检查开启。静态构建采用 12 个 posting 页和 4 个目标副本，沿用现有事务保护和预算。相关 SPFresh 原生测试 3/3 通过，召回 oracle 单测 10/10 通过。

| 行序 | 尾批路由 | 业务快照 | 索引 revision | 普通最低／平均 recall@10 | 稀有最低／平均 recall@10 |
| --- | --- | ---: | ---: | ---: | ---: |
| 原始行序 | F 精确扫描 | 26 | 3 | 1.0／1.000 | 0.9／0.995 |
| 原始行序 | B3 ANN | 26 | 4 | 1.0／1.000 | 0.9／0.995 |
| 哈希行序 | F 精确扫描 | 26 | 3 | 1.0／1.000 | 0.9／0.995 |
| 哈希行序 | B3 ANN | 26 | 4 | 1.0／1.000 | 0.9／0.995 |

两种行序共完成 800 组常规与诊断 SQL 对照，逐查询通过 0.8 门槛。B1 和 B2 发布后，200 条尾批从 F 切到 B3。业务快照保持为 26，索引 revision 从 3 推进到 4，B1 和 B2 的封存签名保持一致。每种行序的 200 组发布前后配对查询，命中顺序和距离逐一一致。

独立解码确认原始行序 B1 覆盖全部 4,900 行，旧构建丢失的 2457、3404 和 3405 均有 posting。两种行序的 B1 原生文件均与本轮原生重放逐字节一致。800 组查询的命中顺序和距离复现了 Vortex 复审候选 `c4245e4e` 的结果。

测试签名 wheel 的 SHA-256 分别为 DuckLake `73823d911500ed771baa6dc372c06ef616a7e5ee68fb52cbf7b8c956f556c8c7` 和 Vortex `7dbacb3068089f3385d48f16770eadec5052e7903ae15a6f3c3a3a153e964121`。执行脚本 SHA-256 为 `3a865a77f26fcf9effc2eaa041ac6e48dbbdc48b9b30247cd92a89864643edf6`。

## 旧 pin `42beeb3a` 的验收记录

### 原始顺序的构建结果

原始顺序两次在首段 4,900 行的 SPFresh 覆盖校验处拒绝发布，错误为 `SPFresh native files do not cover all mapped IDs`。索引 revision 保持为 1，诊断仍通过 F 扫描全部 4,900 条已提交行。独立检查按 16 个对象及 64 MiB 的既有预算回收了一个 abandoned 候选。原始顺序的召回验收停在构建阶段。

#### 原生产物诊断

从签名 provider `fcfa9d24` 的实际快照 13 读取被拒绝的 F 文件，按 `file_row_number` 重建原生输入，逐行核对向量的 Float32 字节。独立程序链接同一份 `libducklake_vortex_query.a`，调用 `vortex_spfresh_build` 重放 4,900 行、128 维、824 个 head、4 个目标副本及每个 posting 12 页的静态构建。

第二次重放使用同一 SDK，只在诊断 bridge 中开启 info 日志和 `OutputEmptyReplicaID`。两次的 `head_ids.bin`、`vectors.bin` 和 `postings.bin` 逐字节相同。独立解码逐条核对 head ID 和 posting 记录与物理行向量，裁剪后的非 head 副本直方图与 SDK 日志一致。

| 非 head 行的副本数 | 裁剪前行数 | 裁剪后行数 |
| ---: | ---: | ---: |
| 0 | 0 | 3 |
| 1 | 22 | 20 |
| 2 | 95 | 97 |
| 3 | 287 | 291 |
| 4 | 3,672 | 3,665 |

裁剪前 4,076 个非 head ID 都有副本。最终产物中只有第 398 个 posting（从 0 开始）达到 95 条上限，其 head 对应业务键 2388。按两次计数推得该 posting 从 109 条裁至 95 条。业务键 2457、3404 和 3405 失去最后一个副本，且均不在 head ID 中，因此覆盖校验拒绝封存。该数据的哈希顺序 B1 用同样的参数重放，解码覆盖了全部 4,900 行。其三个文件与已发布的哈希顺序 B1 逐字节相同。

原序和哈希顺序的 Float32 输入 SHA-256 分别为 `bb373111d7d15dd42da97a565533222db05c6ae1b2e77c0fc1fcd3c457704d4c` 和 `141f57140d09e8924cf08dfe9e2c61ce3b1774617179806e4e9420b9307cb5bf`。重放与解码都在 CPU 6–11 完成。SDK 固定为 `5893eb61`，Vortex 固定为 `42beeb3a`。

### 哈希顺序的召回结果

| 尾批路由 | 业务快照 | 索引 revision | 普通最低／平均 recall@10 | 稀有最低／平均 recall@10 |
| --- | ---: | ---: | ---: | ---: |
| F 精确扫描 | 26 | 3 | 1.0／1.0 | 0.9／0.995 |
| B3 ANN | 26 | 4 | 1.0／1.0 | 0.9／0.995 |

共 400 组常规与诊断 SQL 对照，全部达到 0.8 门槛。发布前后的 200 组参与配对的查询，命中顺序和距离逐一一致。诊断分别记录 18 条普通查询和 27 条稀有查询命中尾批。打开的索引产物在发布前后分别为 17,685,962 和 18,010,773 字节，物理源在两次读取均为 1,324,172 字节。

使用 #109 对应的测试签名 provider `fcfa9d24`，其代码树与合入的 `5b5d14a2` 一致。本次验收沿用 CPU 6–11 和 DuckDB 两线程，10 项关联 oracle 单测通过。

## 重跑

先按 SHA-256 核验并准备两份 `.fvecs` 文件。使用匹配的签名 wheel 安装环境，沿用 DuckDB 两线程、SPFresh 配置、事务保护和预算。分别传入 `hashed-order` 或 `source-order`，每次使用独立输出目录。[镜像文件](https://github.com/TileDB-Inc/TileDB-Vector-Search/releases/download/0.0.1/siftsmall.tgz)

```bash
env -u LD_LIBRARY_PATH VANE_RUNNER=local taskset -c 6-11 \
  python -I test/vane/test_vane_vortex_siftsmall_recall.py \
  --cpus 6,7,8,9,10,11 --data-dir /tmp/siftsmall-input \
  --layout hashed-order --output-dir /tmp/r5-siftsmall-hashed
```

每次运行写入 `report.json`。构建拒绝、硬正确性失败或召回低于门槛时返回非零退出码。
