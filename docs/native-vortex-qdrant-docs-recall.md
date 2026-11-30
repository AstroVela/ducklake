# R5 Qdrant 文档嵌入验收

本轮使用 Qdrant 发布的文档、课程和文章嵌入。数据集包含 3,593 个 384 维 Float32 向量，由 multilingual-e5-small 生成，采用 CC BY 4.0。DuckLake 使用静态 SPFresh 的平方 L2，对照同一业务快照上的精确 top-k。[Qdrant 数据说明](https://qdrant.tech/documentation/datasets/#qdrant-documentation) · [固定版本数据卡](https://huggingface.co/datasets/Qdrant/qdrant-docs-multilingual-e5-small-embeddings/tree/0cd7d650b2b0eefe83e3eec87f18d402fd08e73a)

| 输入 | 固定值 |
| --- | --- |
| Hugging Face 提交 | `0cd7d650b2b0eefe83e3eec87f18d402fd08e73a` |
| Parquet 字节数 | 10,557,880 |
| Parquet SHA-256 | `d95e62c65728ffee93ea3cad3e8126356b12a187525b7e31e10abcfaa066ed74` |

按 `SHA-256(b"query:" + ASCII ID)` 升序留出前 100 行作为查询。其余 3,493 行按源 ID 排序写入，使用源 ID 的排序位置作为业务键，保留原始 `content_type`，并在 `payload` 保存源 ID。过滤组使用 `article`。[验证脚本](../test/vane/test_vane_vortex_qdrant_docs_recall.py)

## 发布准入与查询

1. 发布两段各 1,714 行的 B。第二段发布后检查首段已封存文件的哈希和大小。
2. 写入并 flush 64 行尾批，尝试发布 B3。核对构建的最小行数拒绝、已发布 head、封存文件、查询捕获的业务快照和 F 扫描结果。
3. 再写入并 flush 一行真实数据。使用同一组 100 条留出查询，在 F 精确扫描和 B3 ANN 两阶段分别比较无过滤和 `article` 过滤结果。验证 F→B3 保持业务快照，检查每条查询的可见版本、距离、顺序和 Recall@10 ≥ 0.8。

## 验证结果

基线为 DuckLake `1249d529`。签名环境加载 DuckLake `46562134` 和 CI 固定的 duckdb-vortex `4f922e73`，DuckLake 构建到基线之间的差异为文档。测试固定 CPU 6–11 和 DuckDB 两线程，保持签名检查。Vortex 查询和静态 SDK 使用合入版 `dc0b9c5a`。[签名安装态基线](native-vortex-siftsmall-recall.md)

64 行尾批在业务快照 20、索引 revision 3 触发静态 SPFresh 的 65 行下限。前后读取同一业务快照、两个已封存 B 和 64 行 F，查询结果相同，尝试发布的引用未落盘。写入第 65 行并 flush 后，快照 22 上的索引 revision 3→4，B3 发布 65 行，B1 和 B2 的封存签名一致。

| 尾批路由 | 业务快照 | 索引 revision | 无过滤最低／平均 Recall@10 | article 最低／平均 Recall@10 | 低于 0.8 |
| --- | ---: | ---: | ---: | ---: | ---: |
| F 精确扫描 | 22 | 3 | 0.9／0.999 | 0.1／0.895 | 14 |
| B3 ANN | 22 | 4 | 0.9／0.999 | 0.1／0.895 | 14 |

400 次对照中有 28 次低于门槛。F→B3 的 200 组配对查询中，200 组命中顺序和距离逐项一致。

| 尾批路由 | 读取源字节 | 可见向量的 Float32 字节 | 打开的索引产物字节 |
| --- | ---: | ---: | ---: |
| F 精确扫描 | 4,699,320 | 5,365,248 | 13,334,384 |
| B3 ANN | 4,699,320 | 5,365,248 | 13,452,434 |

按原生 bundle 的 head ID 和 posting 记录解码，三段覆盖全部映射行。配置使用 12 个 posting 页和 4 个目标副本。在 384 维下，每个 posting 的上限为 31 条记录。

| 段 | 行数 | head | 非 head | 最大 posting 条目数 | 最大 posting 页数 |
| --- | ---: | ---: | ---: | ---: | ---: |
| B1 | 1,714 | 860 | 854 | 20 | 8 |
| B2 | 1,714 | 860 | 854 | 28 | 11 |
| B3 | 65 | 64 | 1 | 1 | 1 |

共享 oracle 的 10 项单测通过。复跑 SIFT-Small 原始行序的 400 组对照，逐项复现 #110 的排名和距离。新脚本 SHA-256 为 `db6d00f938b579ee1cd7d11bfcec0b5c6cd0fedb3900c62b1435fa04bfb58b32`。

## 过滤召回定位

发布前后都是同样的 14 条 `article` 查询低于门槛。每个阶段漏掉的 78 个精确近邻中，35 个来自 B1，43 个来自 B2。两段中的映射行都有 head 或 posting 覆盖。

用实际 ReadView 中的物理地址构造 `article` bitmap。对这 14 条查询，使用原生 `vortex_spfresh_search_heads` 重放每段的 64 个 head，按 `head_ids.bin`、`postings.bin` 和 `rows.bin` 还原查询可访问的映射 ID。重放采用当前 `max_check=4096`、`internal_results=64` 和 `search_pages=12`。原生过滤查询返回的候选数逐条匹配 SQL 诊断，78 个漏项全部在选中 head 及其 posting 的范围之外。

最低召回的查询序号为 1。B1 的 244 个匹配行在选中范围内产生 0 个候选，B2 的 233 个匹配行产生 9 个候选。该查询的精确前十漏掉 B1 的 4 行和 B2 的 5 行，Recall@10 为 0.1。

## 重跑

在 CI 测试键签名的 Vane 安装环境中运行，使用其已安装的 PyArrow 解码 Parquet。示例从固定版本下载到独立目录，脚本在解码前校验字节数和 SHA-256。

```bash
mkdir -m 700 /tmp/r5-qdrant-docs
curl --fail --location \
  https://huggingface.co/datasets/Qdrant/qdrant-docs-multilingual-e5-small-embeddings/resolve/0cd7d650b2b0eefe83e3eec87f18d402fd08e73a/data/train-00000-of-00001.parquet \
  -o /tmp/r5-qdrant-docs/input.parquet
env -u LD_LIBRARY_PATH VANE_RUNNER=local taskset -c 6-11 \
  python -I -B test/vane/test_vane_vortex_qdrant_docs_recall.py \
  --dataset /tmp/r5-qdrant-docs/input.parquet --cpus 6,7,8,9,10,11 \
  --output-dir /tmp/r5-qdrant-docs/proof
```

运行写入 `report.json`，包含输入版本、查询 ID、准入结果、捕获的 ReadView 以及逐查询结果。脚本通过退出码报告准入或查询正确性失败，以及低于召回门槛的样本。
