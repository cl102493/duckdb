# cxl_dm

独立 C++17 的 CXL 字节存储底座。包含固定槽私有块存储、不可变共享快照、Linux DAX/普通文件映射、NT/WB 复制、运行前验证和早期数据采集工具。尚未接入 DuckDB 的查询执行或 Spill 路由；工具输出属于底座微基准。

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

无需 Rust、TCP 库或额外 Python 包。库只处理字节、范围和寿命；DuckDB 编码、路由、配额和 NVMe 回落属于之后的适配层。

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

示例使用 `lchen@dbcxla`、`lchen@dbcxlb`、`lchen@dbcxlc`，总启用 1 GiB（S 和三个 Pi 各 256 MiB），并不要求使用整卡。未显式给 `run_id` 时运行器生成本轮身份。

示例从 dbcxlb 启动，B 节点不填写 ssh 因而直接运行本地 worker。可在配置顶层或节点中增加 `ssh_options` 字符串数组，例如 `['-o', 'UserKnownHostsFile=/tmp/cxl_dm_host_keys', '-o', 'StrictHostKeyChecking=yes']`（JSON 中使用双引号）；根据已核验的主机记录设置 HostKeyAlias。运行器不自动接受新指纹或关闭主机校验。

运行流程：

1. 全部主机清理本轮区域的旧缓存。
2. publisher 写 S，所有主机完成读缓存准备并验证整个 S。
3. 每台主机写自己的 Pi，全体写完后分别复验 Pi 和 S。
4. publisher 将 S 改写为 S′；所有主机重新准备 S/Pi 的读缓存并复验。
5. publisher 撤除可写 S 视图；全体校验共享快照，收到 START 后才开放业务 API。
6. 各机并行运行配置的 `read`、`spill` 或 `idle` 角色，结束后复检共享快照。

默认共享快照是校验图案，结果标记 `synthetic=true`。配置 `snapshot_file` 可以让 publisher 从其本机文件加载真实文件字节；文件必须非空且能放入 S，加载后仍需全部读者完整校验。该功能不执行 SQL。

每节点可配置 `threads`；全局 `duration_seconds`、`block_bytes`、`working_set_bytes`、`readback`、`copy` 控制负载。同一配置先把写者设为 `idle` 获取读者独占参照，再改为 `spill` 测并发；保持容量、数据、复制模式和 CPU 亲和性一致，重复多轮。容量变更需要新 run 和新验证。

发生任一错误，运行器终止全部 worker，不接管失联主机区域。SSH 断开不保证远端没有残留访问者；重新运行前仍按启动流程确认旧访问停止。

## JSON 指标含义

- `backend` 明确区分 memory/file/dax；输出记录设备窗口、复制模式和块大小。
- Spill 负载维护一个 owner 环，轮转覆盖指定工作集，避免反复写同一个 LIFO 槽位。
- `readback=false` 的计时部分只做 Reset/Put；结束后验证全部保留块。`readback=true` 的计时部分还包含 ReadInto 和内容比较，属于完整存取循环，不是纯写带宽。
- 本机线程预热完成后统一放行。`elapsed_seconds` 为计时阶段，`warmup_seconds_max`、`wall_seconds` 单独记录；计时外的初始化/最终校验不计入报告的读写字节。
- `read_bytes`/`write_bytes` 是软件有效载荷字节，GB/s 使用十进制单位；不是设备总线事务。
- 延迟每 64 次操作采样一次，每线程最多 65536 个样本。若 `latency_samples_truncated=true`，分位数只覆盖前段样本，应缩短运行或调整采样后再用于结论。
- 读负载延迟对应一次 SnapshotReader.ReadInto；写负载对应一次包含可选读回的块替换循环。不同操作的分位数不能直接混为介质延迟。
- Cluster 记录控制端派发偏差。各主机各自预热，当前不是硬件同步测量窗口；应使用足够长的稳态运行，并检查预热/派发开销。
- 完整校验、无数据损坏和接口正确性是启动条件；微基准结果不能单独回答真实 DuckDB 查询是否受益。

## 文件后端的本地协议联调

使用新建临时文件，显式设置 `backend=file`、offset、length 和 `--allow-write`。三 worker 的单机模拟需要配置 `file_simulation=true`，使用同一个共享文件，但各模拟主机使用不同的受控 `lock_dir`，模拟相互独立的主机内核锁空间。生产 DAX 运行不允许这样绕开同机窗口独占。

普通文件不会自动扩容或截断。先创建足够大小的新文件，例如 `truncate -s 64M /tmp/cxl-test.img`，再使用它。结果中的 `file_simulation` 与每个 worker 的 `backend=file` 会明确标记模拟状态。

## 接口与生命周期

应用通过 `Session → PrivateBlockStore → OwnedBlock` 保存和读取字节。OwnedBlock 不可复制、可移动；ReadInto 不消费，Reset/析构回收。不同块可并发；同一个 owner 的读、释放和移动由调用方串行化。

Session 的 Close 只关闭新准入；存量 owner/reader 保住映射。Abort 拒绝新读写但允许清理，不强制解除仍在使用的映射。内部元数据、空闲表和路由不存入共享 CXL；每个私有区只有一套本机 allocator。

本机窗口独占使用稳定普通锁文件上的 OFD 范围锁，是合作进程约束。访问同一设备的实验进程必须使用统一的受控 `lock_dir`，否则不能检测彼此的重叠窗口。该锁不跨主机，也无法阻止外部程序绕过工具直接打开 `/dev/dax*`；因此仍需落实启动前的旧访问停用和设备访问管理。锁文件只在最后一次解除映射后关闭，不在运行中删除或重建。

细节见仓库 `Research/方案/cxl_foundation_design.md` 和 `cxl_foundation_api.md`。本实现提供底座正确性与微基准工具，DuckDB 适配与端到端查询实验是后续独立步骤。
