# R7 原生 SPFresh 增量发布

本轮从 `dev/ducklake-vortex` 提交 `6ad7f927` 开始，包含 #98 的持久候选组件验证。验证范围是 Linux x86-64 上的本地 DuckDB 元数据和文件系统、每个受管写入表一个动态索引，以及固定字段的 Float32 8 维平方 L2。显式初建和手动推进需要已 flush 的 ReadView。初建至少需要 65 个可见行。[开发基线](https://github.com/AstroVela/ducklake/commit/6ad7f9272b9f7d812b80ca980b91791a58508a87)

业务提交通过既有受管写入入口和请求回执。原生推进捕获指定的已提交快照，核对表 UUID、字段 ID 和类型、源文件版本与物理 RowRef。快照记录 catalog 的 `schema_version`，推进依据本表的字段绑定。初建产生第一个 checkpoint。后续推进验证并复制上一代 checkpoint，用两个快照的可见 RowRef 差集调用 SPFresh `DeleteIndex` 和 `AddIndexSPFresh`。存留 RowRef 保留 VID，新增 RowRef 追加 VID。同一业务键的替换按实际旧行删除和新行追加处理。

## 提交与回收

候选使用已有的原生构建登记、路径所有权和 collection lock。原生写入在私有工作目录完成，关闭 checkpoint 后计算逐文件 SHA-256 并封存清单。只读重开时核对可见 VID，要求每个可见 VID 在活跃分区里至少有一条匹配当前版本的 posting，才以不可覆盖的 rename 移到登记的 generation 目录。文件与目录在发布前同步落盘。

发布时重新核对表、快照、源 generation 和 expected revision。一个 DuckLake 元数据事务登记新 generation，更新引用和下表中的 head 字段，退休失去引用的旧 generation，并移除已完成的候选登记。

| 字段 | 含义 |
| --- | --- |
| `generation` | 本次发布的已封存动态 checkpoint |
| `revision` | 每次成功发布增加一次 |
| `previous_cursor` | 该次增量的已应用起点，初建为零 |
| `applied_cursor` | 本次增量扫描到的已提交快照 |
| `covered_snapshot` | checkpoint 精确覆盖该快照的可见物理行 |

本轮按可见物理 RowRef 的完整差集推进，所以 `applied_cursor` 和 `covered_snapshot` 相等。状态查询从同一个事务读取元组。直接查询 checkpoint 要求匹配覆盖快照，并要求发布时的快照已经完整落盘。封存清单记录仍未覆盖的 inline 行数。常规查询根据自己的 DuckLake 快照合并匹配的动态版本和精确 F/T。

SQL 查询在 collection lock 下核对封存文件并打开只读私有副本，随后释放锁。该副本和对应 RowRef 及有类型的业务行构成这一条查询的 ReadView。回收原 generation 目录后，已经打开的查询继续使用该 ReadView。查询临时目录使用现有登记与回收协议。受管表退休在原有事务内删除动态 head 并退休 generation。

通过提交状态和原生候选登记区分中断与已提交发布。提交前被杀的候选由显式 recover 和 build GC 处理。提交成功后响应丢失时，从 SQL 状态查询持久 head。恢复以登记过的候选和已提交的 head 为准。

每个 catalog 的动态候选和 generation 共用 16 项预算。额度计入尚未移交所有权的候选与仍登记的 generation。初建最多占用其中 15 项，为已有表的替换候选预留一项。旧 generation 回收后即可释放对应额度。

## 验证构建

在已配置好的 Vane 原生构建中显式开启 `DUCKLAKE_ENABLE_VORTEX_DYNAMIC=ON`，并沿用 `DUCKDB_DUCKLAKE_DIRECTORY`、`DUCKDB_VORTEX_DIRECTORY` 和 `VORTEX_SPFRESH_NATIVE`。该配置使用固定 SPFresh 源码、#96 的 RocksDB 同步更新补丁和 DuckLake 动态 SDK 补丁。SDK 准备在独立 Git 工作树中应用补丁，源码缓存键覆盖准备脚本和全部补丁。原生代码通过直接链接进入测试驱动。静态 provider 与动态 SDK 的 C++ 命名空间隔离。Linux 验证配置链接 RocksDB 8.9.1 和 TBB。CI 先生成已签名发行 provider，再配置此验证构建。

```bash
taskset -c 6-11 cmake -S vane -B build/runtime -DDUCKLAKE_ENABLE_VORTEX_DYNAMIC=ON
taskset -c 6-11 cmake --build build/runtime --target ducklake_vortex_dynamic_driver --parallel 2
python -I extension/test/vane/test_vane_vortex_dynamic_publication.py \
  --driver "$PWD/build/runtime/ducklake_vortex_dynamic_driver" \
  --sdk "$VORTEX_SPFRESH_NATIVE" \
  --posting-probe "$PWD/build/spfresh-update-build/build/ducklake_spfresh_update_probe" \
  --cpus 6,7,8,9,10,11 --output-dir "$PWD/build/spfresh-dynamic-proof"
```

验证调用的 SQL 入口为 `ducklake_initialize_vortex_dynamic`、`ducklake_advance_vortex_dynamic`、`ducklake_vortex_dynamic_status` 和 `ducklake_vortex_dynamic_search`。推进参数明确指定 catalog、schema、table、私有索引目录、表 UUID、expected revision 和目标 snapshot。SQL 驱动注册原生 DuckLake 和 Vortex，使用真实受管事务、Vortex 文件和 RocksDB checkpoint。

head 选取、head 构建、SSD 构建和搜索各配置 1 线程。固定 SDK 初建写入 posting 时另启动 20 个写线程。DuckDB 使用 2 线程。初建至少需要 65 条向量以选取 64 个 head。单表扫描按原 100,000 物理行和 64 MiB 源字节约束，累计 VID 上限为 100,000。延续 1,000 操作／4 MiB 增删、64 MiB artifact、1 MiB manifest、12 posting pages 和每轮 16 项／64 MiB GC。同步模式在 posting 达到上限时拒绝。本轮复制完整 checkpoint，后台并发和复制成本留待单独验收。[SDK 线程配置](native-vortex-spfresh-updates.md) · [LIRE 串行重平衡](native-vortex-spfresh-lire.md)

任一写线程启动失败时，SDK 先等待已启动的写线程退出，再将异常传给 SQL，候选由现有 build GC 回收。

R7 动态 SDK 用正无穷初始化空候选的距离上界。BKT 路由把溢出的 head 距离限制到 Float32 的最大有限值，保留对应的 posting 供搜索。posting 按实际 Float32 平方 L2 为命中打分。所请求的 top-k 无法形成完整的有限距离结果时，SQL 返回错误。

## 确定性验收

在 CPU 6–11 上用固定依赖和实际 SQL 驱动运行。测试对照普通 DuckLake 历史 SQL 的可见行，独立计算 Float32 平方 L2。top-k 对照按分数接受并列行，逐条核对类型、值、ReadView 水位，以及当前视图下的物理 RowRef。每轮包含 16 次查询对照、11 次拒绝检查、1 次线程启动故障注入和 3 次对 SQL 子进程的真实 `SIGKILL`。

| 发布 | `previous_cursor` | `applied_cursor`／`covered_snapshot` | 原生初建／新增／删除 |
| --- | --- | --- | --- |
| 初建 `revision=1` | 0 | 4 | 1／0／0 |
| 第二批 `revision=2` | 4 | 7 | 0／2／2 |
| 第三批 `revision=3` | 7 | 9 | 0／1／1 |

第二批的磁盘 head 向量文件 SHA-256 与初代一致。原生 `versions.bin` 有 258 个 VID，替换和删除的旧行各留一个 tombstone，持久映射仍覆盖 256 条可见行。原生增删后和元数据 COMMIT 前被杀时，重开读到完整初代并回收孤儿候选。在 COMMIT 后响应前被杀时，重开读到完整第二代。第三代发布并回收第二代目录后，在途旧 ReadView 仍按旧水位返回结果。随后受管表退休清理动态 head，现有 generation GC 回收最后的 checkpoint。[SQL 验收用例](../test/vane/test_vane_vortex_dynamic_publication.py)

- 1,400 条同向量触发 posting 覆盖拒绝。DuckLake 保留业务行，候选由 build GC 回收。保留 1,328 条同向量后重新发起初建，完整发布并通过 ANN 查询。
- 快照 5 创建另一张表，catalog 的 `schema_version` 从 1 变为 2。本表字段绑定保持一致，随后原生增删发布到快照 7。
- 第 16 张表的初建被拒绝。已有表在 15 个活跃 generation 时使用剩余一项完成替换。16 项占满时拒绝下一次替换，只运行 generation GC 回收一代后，同一快照的替换请求成功。
- 查询首分量为 `5e18`、`7e18`、`1.8e19` 时，返回的平方 L2 分别约为 `2.50e37`、`4.90e37` 和 `3.24e38`。查询首分量为 `2e19` 时，所需的距离超出有限 Float32 范围，SQL 拒绝该查询。
- 在第一个 posting 写线程启动后注入启动失败。原 SQL 连接收到错误后仍能读取全部 100 条业务行，动态 head 为空。build GC 回收候选后，同一快照成功初建。
- 用 `1e10` 查询首分量为 0–99 的 100 条向量，Float32 平方 L2 全部并列。请求 `k=3` 时核对三条不同的有效命中、距离和 RowRef。
- 用 100 条首分量为 0–99 的向量初建，再通过原生 Add 发布首分量为 `1e19` 的向量。用 `1e19` 查询该行的平方 L2 为 0。用 `2e19` 查询时，64 个 head 的距离均溢出，`k=1` 仍返回该行及约 `1e38` 的平方 L2。请求 `k=2` 时，第二个命中的距离超出有限 Float32 范围，SQL 拒绝。
- 在临时 Git 工作树内准备 SDK，核对静态 SDK、同步更新和距离补丁都进入生成源码。
- 用上一版驱动复现单表只保留一个活跃 generation、积累 16 份已完成登记后拒绝发布快照 36。在同一目录用新驱动重试该快照，发布第 17 代，并由 generation GC 回收旧代。

## 安装态验收

安装态使用 Linux x86-64 的测试签名 wheel 和 `VANE_RUNNER=local`。先按原生 provider 流程准备匹配的 Vane runtime、Vortex wheel 和 `build/notices`。DuckLake wheel 包含 R7 provider 及其 RocksDB／oneTBB 静态依赖。依赖脚本校验 RocksDB 8.9.1 和 oneTBB 2021.11.0 的归档，并与已有源码逐次比对。恢复缺失的源码时，先使对应的 CMake 构建缓存失效。oneTBB 配置将 CMake policy 下限设为 3.5。这个 oneTBB 静态配置仅用于本地测试签名验收。[原生 provider 打包流程](vane-native-vortex-proof.md#fixed-inputs-and-packaging) · [依赖构建脚本](../scripts/build_vane_vortex_dynamic_deps.sh)

脚本在配置前核对指定 Vane vcpkg 前缀中的 codec 头文件和静态库，RocksDB 显式关闭 liburing。两个依赖都安装到同一个空的暂存前缀。安装完成后比对内容，内容相同则复用已有前缀。发布有变化的前缀时更新时间戳，使下游构建重新读取依赖。

沿用上述已配置的 Vane native profile 和已验证 SDK，在同一组固定输入上准备安装包。

```bash
set -euo pipefail
codecs="$VCPKG_INSTALLED_DIR/$VCPKG_TARGET_TRIPLET"
dynamic_deps="$PWD/build/r7-dynamic-deps"
taskset -c 6-11 bash extension/scripts/build_vane_vortex_dynamic_deps.sh "$dynamic_deps" "$codecs"
prefix="$dynamic_deps/prefix"
rocksdb_codecs="$codecs/lib/libsnappy.a;$codecs/lib/liblz4.a;$codecs/lib/libz.a;$codecs/lib/libbz2.a"
taskset -c 6-11 cmake -S vane -B build/runtime \
  -DDUCKLAKE_ENABLE_VORTEX_DYNAMIC=ON \
  -DTBB_DIR="$prefix/lib/cmake/TBB" \
  -DR7_ROCKSDB_INCLUDE_DIR="$prefix/include" \
  -DR7_ROCKSDB_LIBRARY="$prefix/lib/librocksdb.a" \
  -DR7_ROCKSDB_LINK_LIBRARIES="$rocksdb_codecs"
taskset -c 6-11 cmake --build build/runtime --target vane_loadable_extensions --parallel 2
```

用已安装匹配 Vane runtime 的 Python 签名和打包本次构建的 DuckLake 扩展。每次使用独立输出目录，R7 DuckLake wheel 使用 release 2，基线流程生成的 release 1 wheel 留在 `build/wheels`。Vane wheel 构建器校验 ELF 依赖闭包，使用 `vane-ci-test-key` 信任标识。[基线打包命令](../.github/workflows/VaneNativeVortex.yml)

```bash
set -euo pipefail
shopt -s nullglob
runtime_wheels=(build/wheels/vane_ai-*.whl)
vortex_wheels=(build/wheels/vane_extension_vortex-*.whl)
test "${#runtime_wheels[@]}" -eq 1
test "${#vortex_wheels[@]}" -eq 1
package_root=$(mktemp -d "$PWD/build/r7-installed.XXXXXX")
mkdir "$package_root/signed" "$package_root/wheels"
env -u LD_LIBRARY_PATH python -I vane/scripts/sign_test_dynamic_extension.py \
  build/runtime/vane_extensions/ducklake.duckdb_extension \
  "$package_root/signed/ducklake.duckdb_extension" \
  --private-key vane/external/duckdb/test/mbedtls/private.pem

notice_args=()
for file in ducklake-LICENSE vortex-LICENSE llvm-openmp-LICENSE spfresh-LICENSE zstd-copyright \
  Vane-native-dependencies.txt DuckDB-static-engine-licenses.txt Vane-Apache-2.0.txt \
  Vane-NOTICE.txt DuckLake-vcpkg-licenses.txt ducklake-rust-licenses.txt Rust-stdlib-licenses.html; do
  notice_args+=(--license-file "build/notices/$file")
done
env -u LD_LIBRARY_PATH python -I vane/scripts/build_extension_wheel.py \
  --artifact "$package_root/signed/ducklake.duckdb_extension" --extension-name ducklake \
  --release-number 2 --output-directory "$package_root/wheels" --test-only \
  --platform-tag manylinux_2_39_x86_64 --trust-identity vane-ci-test-key \
  --dependency-wheel "${vortex_wheels[0]}" --dependency-trust-identity vane-ci-test-key \
  --license-expression "$(cat build/notices/ducklake-license-expression.txt)" "${notice_args[@]}" \
  --license-file "$dynamic_deps/sources/rocksdb/LICENSE.Apache" \
  --license-file "$dynamic_deps/sources/rocksdb/LICENSE.leveldb" \
  --license-file "$dynamic_deps/sources/onetbb/LICENSE.txt" \
  --license-file "$dynamic_deps/notices/oneTBB-third-party-programs.txt" \
  --license-file "$dynamic_deps/notices/RocksDB-xxHash.txt"

r7_wheels=("$package_root/wheels/"vane_extension_ducklake-*.whl)
test "${#r7_wheels[@]}" -eq 1
uv venv --python "$(python -I -c 'import sys; print(sys.executable)')" "$package_root/venv"
proof_python="$package_root/venv/bin/python"
uv pip install --python "$proof_python" "${runtime_wheels[0]}" "${vortex_wheels[0]}" "${r7_wheels[0]}"
```

将 `proof_root` 设为满足现有 Vane provider 缓存权限检查的私有目录，使用刚安装的环境运行确定性 SQL 验证。本轮验证将私有目录隔离挂载到 `/trial`，并关闭网络。

```bash
env -u LD_LIBRARY_PATH VANE_RUNNER=local taskset -c 6-11 \
  "$proof_python" -I extension/test/vane/test_vane_vortex_dynamic_installed.py \
  --cpus 6,7,8,9,10,11 --output-dir "$proof_root/proof"
```

每次 SQL 调用在新进程中用 `vane.connect()` 和 `vane.load_installed_extension()` 加载签名 provider。对照覆盖初建、业务提交后旧水位仍可查、第二批两个原生新增与两个原生删除，以及重开后的 generation、游标、覆盖水位和物理 RowRef。两代 head 向量文件哈希一致。报告同时核对所装 DuckLake wheel 内的 oneTBB ITT、RocksDB xxHash 及 XXPH3 许可声明。

在 CPU 6–11 上，用 Vane `0.4.0.dev3`、DuckLake `0.4.0.2.dev3` 和 Vortex `0.4.0.1.dev3` 的 wheel 完成 3 次查询对照。engine source ID 为 `9ef9d08eca`。首代覆盖快照 4，第二代重开后读到 `previous_cursor=4` 和 `applied_cursor=covered_snapshot=6`。重开 ANN 返回业务键 `1000`、`0`、`2`。

## 常规查询接线

在已发布动态 generation 的本地受管表上，`ducklake_vortex_search` 通过 `dynamic => true` 选择该表的动态索引。首版支持自动提交下的 Float32 8 维平方 L2，索引名使用该表的受管索引名。

```sql
SELECT id, payload, distance
FROM ducklake_vortex_search(
    'lake', 'main', 'items', 'knn', [0,0,0,0,0,0,0,0]::FLOAT[], 6,
    dynamic => true, category => 'A');
```

同一笔读取事务采集 DuckLake 查询快照，并绑定表 UUID、字段、动态 generation 和覆盖水位。B 只包含已覆盖且仍可见的物理 RowRef，按文件版本校验其身份。可见性遍历逐行检查取消。业务删除或替换后的旧 RowRef 在 SPFresh 选取候选前被排除，`category` 也在该阶段应用。其余可见文件行和内联行沿用 F/T 精确查询。动态 posting 评分与同一 ReadView 内的重排和 F/T 扫描一致，先用 Float64 累加平方距离，再将结果舍入为 Float32。全局 top-k 只对有限距离候选排名。合并后的有限距离结果少于 `min(k, 过滤后可见行数)` 时，SQL 返回错误。

动态 checkpoint 在 collection lock 下校验、复制到登记的私有查询目录，并以只读方式打开。没有合格 B 行时仍完成 checkpoint 校验，ANN 调用数为零。查询持有已捕获的源和 checkpoint，释放锁后可以与下一代发布及旧 generation 回收交错。诊断返回实际 `snapshot_id`、`dynamic` 中的 generation 与覆盖水位，以及命中物理 `row_refs`。已打开的动态 artifact 字节计入 `cost.artifact_bytes`。原生过滤和 ANN 分别计入 `cost.phases_us`。`index_open_us` 记录原生 checkpoint 的校验、复制和打开。数据源的缓冲复制、打开和移交计入 `source_open_us`。RowRef 接收计入准备阶段，分路准备计入过滤阶段，重排只计实际向量读取和打分。`cost.elapsed_us` 从 ReadView 采集完成计到查询诊断生成。F/T、top-k、checkpoint 和回收沿用现有预算。

确定性用例让 B 中的最近行在索引滞后时被删除或替换，同时保留新的 F 和 T 命中。用普通 DuckLake 历史 SQL 与物理 RowRef 对照结果，再在查询打开私有 checkpoint 后发布下一代、提交新写入并回收旧 generation。回归覆盖最大有限 Float32 距离、B/F/T 溢出后有限候选充足和不足的情况、空过滤下的 checkpoint 校验、稀疏过滤、可见性遍历取消及重试、打开的 artifact 字节，以及注入固定延时的分阶段计时。[直接链接用例](../test/vane/test_vane_vortex_dynamic_publication.py) · [签名 wheel 查询用例](../test/vane/test_vane_vortex_dynamic_installed.py)

## 后台自动推进

显式初建动态 generation 后，为同一个受管索引启用 `dynamic => true` 的优化器策略。路径使用初建时的私有索引目录。阈值依次为维度、T 行数与字节、F 行数与字节。

```sql
SELECT * FROM ducklake_enable_vortex_optimizer(
    'lake', 'main', 'items', 'knn', '/private/dynamic',
    8, 128, 4194304, 128, 67108864, dynamic => true);
SELECT * FROM ducklake_vortex_optimizer_status('lake');
```

现有单 worker 按 T 阈值做事务性 flush，随后在释放受管写入锁前选定提交后的快照。F 的行数或字节达到任一阈值时可以推进，未 flush 的 T 仍走精确查询。配置写入配额时，T 达到 flush 阈值且已有 F，worker 先推进 F，释放其行数和字节额度供下一次 flush。合并推进可能超过原生操作数上限时，worker 核对两侧实际的物理 RowRef 差集，决定是否分两次推进。可以在一代内完成的任务合并推进。已覆盖物理文件被移除、外部删除文件更新或出现新的 inline 删除时也会调度推进。动态写入配额按动态覆盖计算，同表的静态索引继续保护其引用的源文件。

任务在源 GC 准入保护下选定快照，随后使用同一个 DuckLake 读事务完成 ReadView 采集。已有的全局事务门保护源文件，即使回收从同一元数据的另一个 SQL 别名发起，源 GC 和原生物理清理也会暂缓到采集完成。原生快照过期可以提交，已选定的事务仍能读取该快照和源文件。构建期间的后续业务提交可以完成，常规查询按自己的 ReadView 合并已发布的 B 与可见 F/T。发布校验当前表 UUID、字段、原 head 和 revision，再在一笔事务中提交 generation、游标和覆盖水位。其他发布者已推进同一 head 时，本次候选由现有回收协议处理，worker 从新 head 重排任务。

确定性验收在采集前暂停 worker，追加 T 后触发源 GC，并在另一用例的原生增删阶段验证 GC 可继续。静态与动态索引共存时，受预算保护的 merge 被拒绝，两种索引及查询可用。F 满额的用例覆盖 T 低于和达到 flush 阈值两种情况，并核对 F/T 的精确查询和释放额度后的 flush。另验证未配置写入配额、只剩一个 generation 槽位时，一次推进即可纳入已有 F 和本次 flush 的行。

worker 按封存清单中的文件 ID 判断 inline 删除是否涉及 B，并检查外部删除文件包含的最新删除版本。回归用例让新 F 文件的 `begin_snapshot` 回溯到原覆盖水位，核对仅删除 F 时保留原 generation，混合查询仍按新快照过滤。另将已经应用和待应用的 B 删除合入同一个文件，核对下一次原生推进应用最新删除。直接查询要求完整落盘的 checkpoint。

将使用 `DUCKLAKE_ENABLE_VORTEX_DYNAMIC=OFF` 构建的同一个 `ducklake_vortex_dynamic_driver` 传给上述验证脚本的 `--static-driver`，可验证静态 provider 能查看和取消持久化的动态策略。恢复动态策略和核算动态写入预算需要动态 provider。

后台任务和候选共享持久 run ID，状态表以 `task_kind='advance'` 记录推进。同一元数据 schema 的 SQL 别名共享策略状态、取消和恢复，实际任务固定在启动时的 DuckLake attachment。数据库重开后显式执行 `ducklake_resume_vortex_optimizer`。发布事务写入现有优化器的发布回执，resume 核对 run ID、revision 和 generation。即使已发布的候选被较新 head 取代并回收，resume 仍可识别成功发布。删除最后一个存活行后，checkpoint 保留训练好的 head、VID 和删除标记，后续新增继续调用原生 Add。同步 posting 和现有变更、源、artifact、GC 预算继续适用。后台 LIRE 和稳态成本单独验收。

## 显式串行 LIRE 分裂

在已有动态 generation 上，手动调用 `ducklake_advance_vortex_dynamic` 可传入 `serial_lire => true`。每个新增 VID 写入前，先检查本次原生路由选出的 posting。达到 12 页上限时，在候选中执行 SPFresh 的 split 和所需 reassign，排空队列后用更新过的路由再次计算该行的 posting。没有有效分裂的满 posting 会使本次候选失败。默认手动推进和优化器仍走同步增删。

串行队列由单个候选拥有，借用现有写线程。每轮最多使用 16 个操作额度与 64 MiB posting 写入预算。重分配按一次路由和最多四次追加预留额度。候选最多排入 100,000 个操作额度，以限制反复分裂与重分配的总工作。DuckLake 的增删、文件、候选和 GC 预算沿用前文。原生 checkpoint 记录实际 head 槽位，退休 head 清空 posting。关闭、重开验证和 generation、游标、水位的发布仍走同一事务链路。[串行 LIRE 组件实验](native-vortex-spfresh-lire.md)

本地 SQL 用例把一条 posting 填到 1,328 条记录。追加三个 VID 并删除两个旧 VID 时，验证活跃 head 从 64 个增至 65 个、跨分区重分配的版本标记变化、可见 VID 与物理 RowRef 的对应，以及分裂两侧和过滤后的 top-k。取消或在分裂后、提交前终止进程时，重开仍读到旧 generation。提交后终止进程时，重开直接读到新 generation 和对应水位。后续普通推进可以继续使用分裂后的 checkpoint，已打开的旧查询在其原目录被 GC 后仍然完成。签名安装态重跑发布、重开和查询对照。后台 split／merge 并发和稳态验证继续暂缓。

串行分裂或合并改变活跃 head 后，候选扫描活跃 posting，按 VID 汇集当前版本的副本，再用完整的原生 RNG 路由核对。每条路由占一个队列操作额度，发现缺少副本时再为重分配预留最多四次追加。已经包含全部选中副本的 VID 保留版本。满 posting 会先执行压实或分裂，head 再次变化时以新路由重查。扫描按每轮 64 MiB 读预算计费并检查取消。

二维边界用例覆盖五种桥接向量，包括原 head 超出旧邻域范围，以及首选分区改变后获得新 head 或既有 head 作为次要副本。查询先检查 posting 版本，再对 VID 去重。五组固定查询在分裂前后都从 ANN 路径返回桥接行。

## 显式串行 LIRE 合并

纯删除的手动推进可以传入同一个 `serial_lire => true`。候选保留本批次删除前的 VID 版本，按 head 槽位检查被这些当前版本触及的 posting。活跃记录达到原生稀疏阈值 10 条或以下时，尝试与容量允许的邻近 posting 合并。一次推进至多完成一次合并。保持至少一个活跃 head，全部行删除时保留已有 head 供后续增量写入。

原生合并以过滤后的当前版本记录为输入，按 VID 合并重复副本，并清空退休 head 的 posting 和持久计数。删除 head 会改变原生路由的 32 个候选，原来只在其他 posting 的存活行也可能需要新副本。候选按分裂相同的规则核对选中副本，读写与串行操作沿用现有预算。合并后的 head、版本和 posting 只读重开通过后才发布 generation、增量游标和覆盖水位。

固定 SQL 用例在 split 后提交纯删除，让一个 posting 只剩一条当前版本记录。该记录排在原始 posting 的删除前缀之后。使用原生组件的只读 RocksDB probe 核对退休 head、最近活跃分区中的当前版本和实际 RowRef。用例同时验证取消、合并后和提交前 SIGKILL、提交后重开、普通推进复用合并 checkpoint，以及旧 ReadView 在其 canonical generation 回收后完成查询。[原始组件反例](native-vortex-spfresh-lire.md#独立验收与缺陷对照)

副本边界用例先经两次 split 得到 66 个活跃 head，再经纯删除合并降到 65 个。桥接行的首选 head 超出 64-head 查询范围，合并后的当前次要副本仍能返回正确的过滤 top-k。原始 posting 对照核对桥接行与同坐标的新写入具有相同副本，并验证副本已齐全的行保留其版本。

合并触发分裂的用例在同一候选内退休稀疏 head，再因重分配分裂一个含 1,328 条当前记录的 posting。存活桥接行原先仅在另一个 posting，该 head 的查询排名从第 64 变为第 65。路由复查补齐新选中的既有 head，过滤 ANN 在发布前后均返回该行，其 VID 和物理 RowRef 保持一致。重开后同坐标的新写入使用同一组副本。

### 串行 LIRE 预算耗尽与恢复

直接链接驱动的 `--serial-lire-budget` 用生产队列验证原有上限。剩余三步时，四步任务整项延后，下一轮与新排入的十二步任务恰好用满 16 步。两次 drain 累计执行 100,000 步，排队和 drain 完成后再请求一步都被拒绝。字节专项每轮安排两项任务，通过队列计费接口累计扣完各 64 MiB 的读写额度，再分别验证多一字节被拒绝。第二轮验证额度随轮次恢复。

SQL 用例让一个 posting 由 1,327 条零向量及一条离群向量填满。四条依次靠近零点的新向量触发四次原生 split，并成功发布至快照 22。后续 31 条新向量已提交并 flush 到快照 24，其索引候选在真实重扫中耗尽工作预算。新进程确认 generation、增量游标和覆盖水位仍对应快照 22。提交一条 T 向量并用 build GC 回收失败候选后，同一个 ReadView 中的过滤查询核对 4 条 B、31 条 F 和 1 条 T 的距离、物理 RowRef 和可见性。

## 累计 VID 耗尽与显式换代

普通推进沿用上一代的累计 VID 数。物理 RowRef 被删除或替换后，原生 VID 标为已删除。posting 压实可清理这些记录，累计 VID 仍由 checkpoint 保存。当累计数达到 100,000，新的 RowRef 会使普通推进失败。DuckLake 已提交的 F、T 数据继续参与同一 ReadView 的查询。

使用 `ducklake_reseed_vortex_dynamic(catalog, schema, table, index_root, table_uuid, expected_revision, expected_snapshot)` 显式换代。已有 generation、表 UUID、索引根和 revision 必须匹配，目标为覆盖水位之后的已提交、已 flush 快照。换代调用现有 SPFresh 初建路径，要求至少 65 条可见向量，并用该 ReadView 的可见 RowRef 分配新的连续 VID。源增删差集仍适用 1,000 操作和 4 MiB 预算。构建、只读重开、原子发布和回收沿用现有预算及事务保护。

确定性 SQL 用例通过整文件替换把累计 VID 推至 99,999，再成功分配最后一个 VID。测试将当前物理行数保持在独立的 ReadView 上限内，验证再分配一次触发 VID 拒绝，并对照旧 B、已提交 F 和内联 T。换代在提交前被终止时，重开沿用原 generation 和覆盖水位并回收候选。成功发布后，已打开的旧 ReadView 在原 generation 回收后仍能完成。专项另覆盖换代提交后响应丢失和超出原有源增删预算的拒绝。

普通优化器遇到 VID 耗尽时，持久化失败任务并停用该策略。显式换代后，用 `ducklake_resume_vortex_optimizer` 恢复推进。SQL 用例验证新任务从换代后的 revision 规划下一批原生 Add/Delete，复用新 head，并随 generation、增量游标和覆盖水位提交该任务的回执。另一个用例让显式换代先于已封存的普通候选发布。原任务以 `interrupted` 结束，重开后 build GC 回收该候选，查询继续使用换代发布的 generation。

普通 worker 在提交前被终止时，显式换代可以发布它原本要提交的 revision。重开后回收孤儿候选，SQL resume 根据任务回执的缺失返回 `interrupted`。普通 worker 在提交后被终止时，显式换代可继续推进，并回收 worker 已发布的 generation。原任务回执仍可核对 run ID、generation 和 revision，SQL resume 返回 `published`。两个用例都验证恢复后保留换代 generation 和覆盖水位，查询走该 generation 的 ANN。
