# R5 SPFresh 过滤排序的签名接入

DuckLake 的查询 crate、锁文件、CI 和原生 SDK 构建固定到 Vortex 合入提交 `0d85a10338a4358bed48e47d200f0f56cfc5f47c`。静态 SPFresh 在现有检查上限内解析匹配 head 及其副本，保留首选 posting 已覆盖的匹配行，用重复覆盖释放的名额读取更多匹配行。查询仍使用既有的 B/F/T 可见性和结果合并。[Vortex #41](https://github.com/AstroVela/vortex/pull/41)

## 对照输入

两套安装态使用同一个 Vane runtime 和测试签名 Vortex 文件 provider `4f922e7`，文件 provider 的 SHA-256 为 `acff4165ff8ea2f5f31ccf2aa5741b25c6991df92a173d86af29957ae400db5c`。DuckLake 对照为 `7a9ebd3`。候选由源码提交 `6fed3035cfe8acd27af68685242a207508c9da71` 构建，签名产物的 SHA-256 为 `62f2c715d8816ec2b21c81d87ea58b92bcfefb302fb6c1bf7b447e2ab362f08b`。每套安装态各自在同一绝对挂载路径打开 catalog 检查点和封存文件的私有副本。SQL 执行固定 CPU 6–11、DuckDB 两线程、4,096 次检查、64 个 posting、单 posting 12 页，并启用签名检查。[签名构建](vane-native-vortex-proof.md) · [原签名接入](native-vortex-spfresh-direct-sql.md)

SIFT 重开业务快照 130、索引 revision 2 和原 30,000 行封存 B。384 维 Qdrant 文档嵌入复用快照 22 的 revision 3 和 4，分别覆盖 F 尾部精确查找与 B3 发布。复用的脚本为每条普通 SQL 对照诊断 SQL，并从诊断捕获的 ReadView 读取 Float32 行计算 Recall@10。[SIFT 检查点](native-vortex-spfresh-sparse-cap.md) · [384 维检查点](native-vortex-spfresh-filtered-sql.md)

在 revision 3 的 `article` 查询中，按 ReadView 物理行地址与封存成员表重建两个 B 段的允许集合。B1 的 244 个允许行对应 170 个首选 head、259 个去重的匹配 head。B2 的 233 个允许行对应 156 个首选 head、273 个去重的匹配 head。两段均进入过滤排序的准入范围。

## 签名 SQL 与旧 ReadView 验收

每套安装态各执行 472 组常规和诊断 SQL。每组返回同一 Top-10，诊断捕获的业务快照、索引 revision、generation 和 B/F/T 分布逐项匹配预定输入。224 组无过滤查询在两套安装态的排名、距离和路由计数逐项一致。

| 数据与路由 | 快照／revision | SQL 对数 | 过滤最低／平均 Recall@10，对照 → 候选 | 召回提升的查询 |
| --- | --- | ---: | --- | ---: |
| SIFT 封存 B | 130／2 | 72 | 1.0／1.0 → 1.0／1.0 | 0 |
| 384 维 B＋F，`article` | 22／3 | 200 | 0.9／0.996 → 1.0／1.0 | 4 |
| 384 维 B＋B3，`article` | 22／4 | 200 | 0.9／0.996 → 1.0／1.0 | 4 |

两套安装态在 revision 4 上执行相同的删除和类别替换。业务快照推进到 25，五组查询复现 B/F/T 可见性、空过滤结果和排名。另用候选重新链接的驱动运行在途查询回归，复用已验收的封存产物构建探针。替换、flush 和新 generation 发布后，回收了四个源文件并删除规范索引路径，旧 ReadView 仍返回原有结果。该回归的九次召回检查均为 1.0。[在途查询用例](../test/vane/test_native_vortex_search.py)

## 同一封存 B 的原生回放

用签名构建所用的静态 SPFresh 库重放 #41 的 408 个查询。独立重开生成了相同的逐查询记录，SHA-256 为 `9796b8545346eae3666eed74f1b9abc463e9a93b6adbd694e71cbe5193be1749`。原有 65／128 个首选 head 的 96 条查询最低 Recall@10 为 0.9。对照合入前的 Vortex 与 #41 初版，均没有新增低于 0.8 的查询。

两个 4,096 行回归样本达到 1.0，分散 512 行回归样本达到 0.8。集中 256／512 行仍有 5 条查询低于 0.8，最低为 0.5，均已用满 64 个 posting。这 5 条在两版对照中也低于 0.8。30,000 行封存 B 的反向归属数据为 652,716 字节，原版本为 120,000 字节。排序可能扫描最终未入选的 head 的驻留成员元数据。[审查提交与回放样本](https://github.com/AstroVela/vortex/pull/41)

三个定向原生 CTest 通过。现有 DuckLake SDK 补丁按原顺序应用。在 `SPTAG_ROCKSDB_ONLY` 配置中，归一化日志源路径及行号后，R7 SPANN 翻译单元的预处理输出逐字节一致，SHA-256 为 `f5419f2b41a6aeadf42277ba062ff2b20ba43e36b989d813abf9471952c5ef32`。
