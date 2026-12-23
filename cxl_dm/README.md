# cxl_dm

独立 C++17 的 CXL 字节存储底座。包含固定槽私有块存储、不可变共享快照、Linux DAX/普通文件映射、NT/WB 复制和运行前验证。默认工具执行底座微基准；可选构建 DuckDB 只读复制桥接及 SQL worker。DuckDB 的临时 spill、NVMe 回落和路由策略尚未接入。

2026-12-23 已完成三机真实 DAX 验证和首轮对照测量，见 [实现状态与原始结果说明](EARLY_RESULTS.md)。

## 构建和无设备验证

从 DuckDB 仓库根目录执行：

```bash
cmake -S cxl_dm -B cxl_dm/build -DCMAKE_BUILD_TYPE=Release
cmake --build cxl_dm/build -j
ctest --test-dir cxl_dm/build --output-on-failure
cxl_dm/build/cxl_dm_tool verify --backend memory
cxl_dm/build/cxl_dm_tool bench --backend memory --duration 2 --threads 2 --readback 0
```

默认构建无需 Rust、TCP 库或额外 Python 包。有 Python3 时，CTest 同时运行三 worker 普通文件协议回归；没有 Python3 时只运行 C++ 测试。库只处理字节、范围和寿命；固定写预算位于实验工具中，DuckDB 临时编码、spill 路由和 NVMe 回落属于后续适配层。

`memory` 后端只验证软件行为；`file` 后端验证真实 mmap/锁及多进程运行协议。两者都不能作为 CXL 性能或跨主机缓存可见性的证据。

## 本机小窗口 DAX 验证

当前已核实 dbcxlb 的 `/dev/dax0.0` 为 224 GiB，映射粒度 2 MiB。用户选择从 104 GiB 开始小窗口测试；这不是永久容量限制。下面只启用 256 MiB：S 为 64 MiB，私有区为 192 MiB。

从该起点到设备末尾的范围为 `[104, 224) GiB`，可用长度为 120 GiB：`offset=111669149696`，`max_length=128849018880` 字节。224 GiB 是设备总容量，不能直接作为这个非零 offset 下的映射长度。初测启用 1 GiB 或 4 GiB 时，全量验证只覆盖本轮启用的 S/Pi，不代表已验证完整的 120 GiB 范围；扩大窗口后必须重新验证。

确认所有主机上此前访问该区间的程序已停止，然后执行：

```bash
cxl_dm/build/cxl_dm_tool verify --backend dax \
  --device /dev/dax0.0 --offset 111669149696 --length 268435456 \
  --shared-bytes 67108864 --private-offset 67108864 --private-bytes 201326592 \
  --copy nt --allow-write
```

该命令会覆盖显式指定的 S/Pi。它不修改设备权限、驱动或分区，也不触碰其他容量。`verify` 完成 S→Pi→S′ 的本机全量校验，再验证块存取；单机通过不代表跨主机验证通过。

初步写入基准：

```bash
cxl_dm/build/cxl_dm_tool bench --backend dax \
  --device /dev/dax0.0 --offset 111669149696 --length 268435456 \
  --shared-bytes 67108864 --private-offset 67108864 --private-bytes 201326592 \
  --copy nt --block-bytes 262144 --working-set-bytes 134217728 \
  --duration 10 --threads 1 --role spill --readback 0 --allow-write
```

将 `--copy nt` 改为 `--copy wb` 得到缓存写对照。原型窗口较小，不能据此判断设备饱和或邻机干扰；性能研究需要扩大共享工作集，并固定 CPU 亲和性等条件。例如可在命令前使用已有系统工具 `taskset`，并把绑核信息保存在实验记录中。

当前 NT 实现采用基线 x86 非临时写，在复制结束时使用 **MFENCE**，保守地保证先前写入与后续本机读回有序；不是仅用 SFENCE 的实现。它仍不承诺数据已到达设备 DRAM 或持久化。复制模式与完成屏障是基准路径的一部分，比较不同策略时保持一致。

## 三机验证与并发负载

运行器使用 Python 标准库，经 SSH 的持久 stdin/stdout 管道传递控制消息；SSH 使用 TCP，数据仍通过各主机的 CXL 映射访问。每个 worker 的 Session 从验证一直保留到基准结束，不在阶段间重建映射。

准备三台主机上相同版本的二进制，检查 `tools/cluster.example.json` 中路径和设备映射，然后执行：

```bash
python3 cxl_dm/tools/run_cluster.py \
  --config cxl_dm/tools/cluster.example.json \
  --output /tmp/cxl_cluster_result.json --allow-write
```

示例使用 `lchen@dbcxla`、`lchen@dbcxlb`、`lchen@dbcxlc`，总启用 1 GiB（S 和三个 Pi 各 256 MiB），并不要求使用整卡。未显式给 `run_id` 时运行器生成本轮身份。`content_seed` 和 `sample_seed` 默认固定为 1；前者决定校验图案和合成写内容，后者决定延迟抽样序列，均不随 run_id 改变。相同内容对照应固定 content_seed；使用 snapshot_file 时以冻结文件字节为准。

示例从 dbcxlb 启动，B 节点不填写 ssh 因而直接运行本地 worker。可在配置顶层或节点中增加 `ssh_options` 字符串数组，例如 `['-o', 'UserKnownHostsFile=/tmp/cxl_dm_host_keys', '-o', 'StrictHostKeyChecking=yes']`（JSON 中使用双引号）；根据已核验的主机记录设置 HostKeyAlias。运行器不自动接受新指纹或关闭主机校验。

运行流程：

1. 全部主机清理本轮区域的旧缓存。
2. publisher 写 S，所有主机完成读缓存准备并验证整个 S。
3. 每台主机写自己的 Pi，全体写完后分别复验 Pi 和 S。
4. publisher 将 S 改写为 S′；所有主机重新准备 S/Pi 的读缓存并复验。
5. publisher 撤除可写 S 视图；全体校验共享快照，收到 START 后才开放业务 API。
6. 各机完成 `WARMUP`；全部确认预热结束后，运行器并行派发 `GO` 放行本机计时。
7. 每机 `FINISH` 等待本机计时线程结束，写者仍保留 owner 环。运行器收到全部 FINISH 确认后才派发 `VERIFY`，完成最终私有块验证并释放 owner。
8. 全部主机执行 `CHECK` 复检共享快照；正常 QUIT 后等待进程析构退出。

默认共享快照是校验图案，结果标记 `synthetic=true`。配置 `snapshot_file` 可以让 publisher 从其本机文件加载真实文件字节；文件必须非空且能放入 S，加载后仍需全部读者完整校验。普通 `read` 角色仍只复制字节；执行 SQL 需下文的独立 `cxl_duckdb_tool` 和 `sql` 角色。

每节点可配置 `threads`、`write_GBps` 和 `sample_seed`；全局 `duration_seconds`、`block_bytes`、`working_set_bytes`、`readback`、`copy` 控制负载。`write_GBps=0` 为不限速，正数是一个 spill worker 全部线程共享的十进制 GB/s 有效载荷预算；非 spill 角色必须为 0。顶层 write_GBps 可作为节点默认值，此时 read/sql/idle 节点需显式设为 0。同一配置先把写者设为 `idle` 获取读者独占参照，再改为 `spill` 测并发；保持容量、数据、复制模式和 CPU 亲和性一致，重复多轮。容量变更需要新 run 和新验证。

发生任一错误，运行器关闭全部控制输入，使仍在等待或运行的 worker Abort，然后收尾退出，不接管失联主机区域。SSH 断开不保证远端没有残留访问者；重新运行前仍按启动流程确认旧访问停止。

## JSON 指标含义

- `backend` 明确区分 memory/file/dax；输出记录设备窗口、复制模式和块大小。
- Spill 负载维护一个 owner 环，轮转覆盖指定工作集，避免反复写同一个 LIFO 槽位。
- `readback=false` 的计时部分只做 Reset/Put；结束后验证全部保留块。`readback=true` 的计时部分还包含 ReadInto 和内容比较，属于完整存取循环，不是纯写带宽。
- 跨 host 的预热屏障先完成，再由每台 host 放行本机线程。`elapsed_seconds` 为本机计时阶段，`warmup_seconds_max`、`wall_seconds` 单独记录；后者包含控制屏障等待。计时外的初始化/最终校验不计入报告的读写字节。读者预热只读每线程一个块，不表示已扫描整个 S。
- `read_bytes`/`write_bytes` 是软件有效载荷字节，GB/s 使用十进制单位；不是设备总线事务。
- 延迟使用每线程确定性 SplitMix64 流，以 1/64 阈值概率抽样，不再固定每 64 次取一次。记录 seed、流派生规则、完整被选中样本的 log2 纳秒直方图。精确分位数最多保留每线程前 65536 个被选中样本；`latency_samples_truncated=true` 时只代表此前段。吞吐和完成时间是当前主指标，旧版本周期抽样数据不能按新方法解释。
- 读负载延迟对应一次 SnapshotReader.ReadInto；写负载对应一次包含配额等待和可选读回的块替换循环。不同操作的分位数不能直接混为介质延迟。
- 写限速使用 host 共享的单调时钟 token bucket：容量为线程数乘块大小，初始仅一个块；单次 sleep 请求至多 1ms，并检查取消。调度延迟和单次复制本身不受这个 1ms 上界约束。记录目标、达成率、等待总和/最大值、配置突发上限、最大在途字节和每 100ms 的完成写字节；最后一桶包含越过截止点的尾部。短运行允许初始一个块带来的速率容差。它限制 API 有效载荷准入，不是精确设备事务整形。
- Cluster 的 `controller_stages` 记录每阶段派发/确认的 UTC 与控制器单调时间；worker 记录本机阶段时间。没有跨 host 时钟同步，不能直接相减不同机器的单调时间，也不能把 GO 确认当作精确共同起点；各角色可存在启动偏差及尾部。
- 完整校验、无数据损坏和接口正确性是启动条件；微基准结果不能单独回答真实 DuckDB 查询是否受益。

## 可选 DuckDB 只读桥接与 SQL worker

先用本仓库修改后的源码构建 `libduckdb.so`（已有 `build/cxl_reldebug` 配置可使用 `cmake --build build/cxl_reldebug -j20`），再执行：

```bash
cmake -S cxl_dm -B cxl_dm/build-duckdb -DCMAKE_BUILD_TYPE=Release \
  -DCXL_DM_WITH_DUCKDB=ON \
  -DCXL_DM_DUCKDB_LIBRARY="$PWD/build/cxl_reldebug/src/libduckdb.so"
cmake --build cxl_dm/build-duckdb -j20
ctest --test-dir cxl_dm/build-duckdb --output-on-failure
```

这需要带有 `DatabaseReadSource` 接口的本仓库 DuckDB 库，不能链接未修改的发行版。额外生成 `cxl_dm_duckdb`、`cxl_duckdb_tool` 和桥接测试；默认的 `cxl_dm_tool` 不链接 DuckDB。

SQL worker 在同一进程内持有 Session、SnapshotReader 和 DuckDB，只改变显式绑定主文件的读取复制路径；结果仍走 DuckDB 后续块校验。只支持冻结、只读、未加密、非 MMAP 的数据库文件。冻结前应完成 CHECKPOINT 并关闭写连接，不能删除待应用 WAL 来伪造一致映像。publisher 的 snapshot_file 与 SQL 节点本机 database 必须是同一文件内容；worker 会比较完整长度和内容校验。桥接自身还绑定路径和本机文件身份，拒绝身份变化；仅 NotCovered 可回落本地文件并计量。

在现有配置中设置 publisher 上的文件路径：

```json
"snapshot_file": "/path/frozen.duckdb"
```

将读者节点改为以下字段，保留其 host_id、设备窗口、私有区和 SSH 配置：

```json
{
  "binary": "/home/lchen/duckdb/cxl_dm/build-duckdb/cxl_duckdb_tool",
  "role": "sql",
  "database": "/path/frozen.duckdb",
  "sql_file": "/path/scan.sql",
  "memory_limit": "128MB",
  "native_read": false,
  "threads": 4,
  "write_GBps": 0
}
```

SQL 文件应返回小型、确定性的聚合结果。WARMUP 先获取原生文件读取的参考结果，再比较 CXL 读取结果。每次计时查询建立新的 DuckDB 实例，结果再次与参考比较；查询阶段没有 CXL 命中字节会报错，避免把纯 DRAM 命中当成 CXL 实验。`native_read=true` 是原生文件读取参照，其本地 OS 页缓存不受控制。新实例、打开数据库和执行查询的成本必须按 JSON 中的完整耗时及每查询字段分别解释。

SQL 角色沿用相同阶段协议。到达 duration 后完整执行最后一次查询，可能晚于合成写者结束，因此不是严格共同的固定计时窗；报告中保留完整查询和尾部。`cxl_bytes` 表示计时查询阶段的适配器有效载荷，数据库打开阶段字节另记，`fallback_bytes` 表示覆盖不足的文件回落。数据库大小相对 memory_limit 并不保证目标扫描从 CXL 读，仍应检查实际计数。

该接口用于先验证数据库相关性；B/C 仍是合成私有写者，尚未实现 DuckDB 的临时块 owner/路由、池满 NVMe 回落、临时压缩策略或动态反馈。README 中的命令和配置是使用方式，不是新增真实 CXL SQL 性能结果。

## Worker 控制协议

每行前缀为 `<run_id> <layout_id>`，返回一行 JSON。已有 CLEAN、FILL、VERIFY region seed、SEAL/LOAD、PREPARE、START、CHECK、QUIT 保持兼容。新增阶段命令为：

```text
WARMUP <read|spill|idle|sql> <seconds> <block_bytes> <threads> <working_set_bytes> <readback_0_or_1> <write_GBps> <sample_seed>
GO
FINISH
VERIFY
```

无参数 VERIFY 是计时后的终检，与带 region/seed 的启动校验区分。WARMUP 的最后两个参数可同时省略，使用工具默认值；SQL 只由可选 worker 支持。只有 FINISH 全部确认后才发送终检，不能提前复用被保留的 owner 环。旧 `BENCH role seconds block_bytes threads working_set readback` 以及单机 bench 仍可执行，其内部按相同生命周期串行完成，但旧 BENCH 无法提供跨 host 预热和终检屏障。

## 文件后端的本地协议联调

使用新建临时文件，显式设置 `backend=file`、offset、length 和 `--allow-write`。三 worker 的单机模拟需要配置 `file_simulation=true`，使用同一个共享文件，但各模拟主机使用不同的受控 `lock_dir`，模拟相互独立的主机内核锁空间。生产 DAX 运行不允许这样绕开同机窗口独占。

普通文件不会自动扩容或截断。先创建足够大小的新文件，例如 `truncate -s 64M /tmp/cxl-test.img`，再使用它。结果中的 `file_simulation` 与每个 worker 的 `backend=file` 会明确标记模拟状态。

## 接口与生命周期

应用通过 `Session → PrivateBlockStore → OwnedBlock` 保存和读取字节。OwnedBlock 不可复制、可移动；ReadInto 不消费，Reset/析构回收。不同块可并发；同一个 owner 的读、释放和移动由调用方串行化。

Session 的 Close 只关闭新准入；存量 owner/reader 保住映射。Abort 拒绝新读写但允许清理，不强制解除仍在使用的映射。内部元数据、空闲表和路由不存入共享 CXL；每个私有区只有一套本机 allocator。

本机窗口独占使用稳定普通锁文件上的 OFD 范围锁，是合作进程约束。访问同一设备的实验进程必须使用统一的受控 `lock_dir`，否则不能检测彼此的重叠窗口。该锁不跨主机，也无法阻止外部程序绕过工具直接打开 `/dev/dax*`；因此仍需落实启动前的旧访问停用和设备访问管理。锁文件只在最后一次解除映射后关闭，不在运行中删除或重建。

细节见仓库 `Research/方案/cxl_foundation_design.md` 和 `cxl_foundation_api.md`。默认构建保持独立；可选只读 SQL 接入不代表真实 spill 已接入，也不证明任何查询收益。
