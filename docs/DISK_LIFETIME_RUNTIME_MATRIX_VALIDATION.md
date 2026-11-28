# RAM／coalescer 运行矩阵、资源成本与前缀收益复核

## 结论：部分完成，磁盘健康告警后安全停止

2026-11-27，基线 `020aa48`，阶段仍为 **AB7 正式 A/B 前专项诊断**。
**20 配置冒烟、16 场 12 GiB 长测及 8 场并发冷读探针已完成并核对原账；
24 GiB 对照被宿主磁盘 I/O 超时中断，后续 1／8／16 并发资源阶梯未执行。整轮不能标为全部完成。**

生产默认、算法公式、磁盘格式和客户端 ABI 均未修改。本次只改验证工具、单测与文档，尚未提交。
GPU、真实推理引擎和 TTFT 按用户要求排除，不列为未通过项目。

### 必须先解决的硬件风险

- **北京时间 2026-11-27 21:52:48**，内核记录 `nvme0` 多次 Write I/O timeout／abort，
  对应宿主 **`/mnt/disk3`**，不是之前已禁止使用的 nvme1／disk1。
- 21:53:07 左右，该盘 SMART 查询超过 10 秒，温控／健康 guard 报警并终止验证 VM；
  外层 watcher 同样检测到 guard 消失并停止本批。24 GiB 本批已运行约 6156.529 秒，但没有完整验收结果。
- 4298 条有效温度样本仅来自 nvme2／nvme0，最高 43°C、有效样本间最大间隔 15.740 秒、
  有效样本中的 SMART critical warning 均为零；**这些不能否定后来发生的写 I/O 超时**。
  本次并非达到 65°C 温度阈值，而是实际 I/O 健康／监控失败触发安全停机。
- 目前 VM 已停止（原 QEMU 为 zombie、打开 FD=0），guard exit=1 且已 reap；没有继续本轮原生压测。
  保留既有 namespace keeper，不把其存在误认为 guest 仍运行。未重启 VM、未 reset NVMe、未 fsck／离线挂载／删除中断镜像。
- 禁止继续压测／SMART 采样 `/mnt/disk1`／nvme1；**本轮也不自动恢复对 `/mnt/disk3`／nvme0 的压力**。
  后续须先确认磁盘健康，或另行确认健康盘上的新隔离环境及资源基线方案。

日志只能证明测试期间出现了 I/O 超时，不能据此断言 SSD 已损坏、算法造成硬件故障，或擅自假定重启即可安全恢复。
此前已完整归档、核验的 12 GiB 诊断可保留；中断的 24 GiB 阶段不计为通过，也不用于收益／性能结论。

## 冻结范围及代表性边界

- 缓存请求仅 RDMA，Ubuntu VM 内软件 RXE 回环＋io_uring；不是物理 HCA／跨机性能。
- 四种 RAM off/on × coalescer off/on 组合均受支持。冒烟每组合 legacy 与 lifetime M=1/2/4/63，共 20 场。
- 12 GiB 长测：每组合 legacy／lifetime M2，AB 与 BA 各一遍，共 16 场，每场测量 1800 秒。
  这是多个新进程的 30 分钟样本，**不是一个服务连续稳定运行八小时**。
- 计划的 24 GiB 对照：组合 00／11，各一对策略，共 4 场；本批中断，未验收。
- 计划的资源阶梯：1／8／16 独立 handle × 四组合 × 两策略，共 24 场冷 key 短探针，未执行。
  已完成的 8 场探针只覆盖 W=8，不用之前其他负载的并发测试冒充本轮 W1/W16 资源对照。
- 三个 guest 文件系统，对应宿主两块允许盘；guest `/data/disk1` 落在宿主 disk2，不是被禁用的宿主 disk1。
  12／24 GiB 是 slot 容量，分别为每盘 4／8 GiB；slab granularity=1 MiB、extent=1 GiB。
  本轮未单独隔离 QEMU／宿主 page cache 影响，guest io_uring 不等于宿主物理盘 direct-I/O 成本。
- RAM on：256 MiB、extent 64 MiB、1 shard、large reserve=0；write-around、disk-ACK。
  不扩展为 write-back／RAM-ACK 的验证。全局水位与后台回收关闭，只验证 class 前台容量压力；
  不能把上一轮水位证据扩展为本轮全部 RAM×coalescer×watermark 交叉组合。
- B=64、G=400000 支持 M63；其余评分输入沿用默认，BOOST 随 M 推导。
  **不是完整默认配置，也不是隔离 M 的单变量因果实验。** 未据已见结果调门槛／改评分。
- payload 4096／1048577 字节；预填 12288 对象，每秒到达 64 对象。
  每批仅 24 对象组成三条 8-block 延迟链，其余 40 对象作为本轮不读取的容量压力；热点每 5 秒复用。
  长测首次复用为真实 batch ACK 年龄 45／185／600 秒，2 秒迟到保护不放宽。
  这是含冷流量的合成混合模型，不代表真实业务复用概率或生产目标规模。
- 可用前缀取原请求首次缺失之前的已确认连续 token；回填不倒算为原请求命中。
  保留完整 planned／completed／censored 分母与真实年龄，不只看单 KV 命中或完整链比例。

## 已完成的实际结果

| 批次 | 结果 | 控制器耗时 | 核验范围 |
|---|---|---:|---|
| probeR2，8 场 W8 冷读 | PASS | 34.235 秒 | 512 GET、64 PUT ACK／64 MiB；16 服务端与 128 客户端 MR 快照 |
| smokeR2，20 配置 | PASS | 1750.461 秒 | 7865 事件、256141 PUT ACK、3838 GET＝3811 hit＋27 miss；326 固定原账 |
| mainAB，8 场 12 GiB | PASS | 15363.475 秒 | 167915 事件、1288203 PUT ACK、114072 GET＝76165 hit＋37907 miss；1460 原账 |
| mainBA，8 场 12 GiB | PASS | 15371.059 秒 | 167295 事件、1288801 PUT ACK、113463 GET＝75567 hit＋37896 miss；1458 原账 |
| scale，4 场 24 GiB | **中断／未验收** | 6156.529 秒后安全停止 | 无完整归档，不推断部分场景通过 |
| concurrency，24 场 W1/8/16 | **未执行** | — | 磁盘健康问题解决前不自动开始 |

上述已通过批次 native error／unknown 均为零，原始指标与客户端状态分账一致。
16 场长测合计测量窗口 8 小时，控制器总耗时约 8 小时 32 分钟，不含冒烟／归档／中断批次。

- 冒烟 600 planned＝479 completed＋121 censored；case15（RAM on／coalescer on 的 legacy）
  eligible target=3408，其余为 3568，不能假装完成分母相同。
- 长测每批 51840 planned＝45200 completed＋6640 censored。
  8 个策略配对的 **completed 和 censored 请求身份均逐项相同**，不只核对数值分母。
- 所有 W8 探针实际 C ABI 重叠峰值为 8；coalescer-on 的真实 follower 为 7／10／2／3，超时零。
  `read_coalesce_recur` 是合法复用提示，不是错误／TCP fallback；重叠本身不证明共享 flight。
- BA case2 一次退出相邻客户端资源观察被省略，区间约 0.130 ms，实际 owned exit=0，独审通过。
  省略不是零资源数据，不把有效采样覆盖范围扩大到整个进程生命周期。

## 业务收益：本负载未证明 lifetime 更优

每场 eligible target 均为 **855040 token**，每场 completed=5650。
表中命中指标是**连续可用前缀 token／eligible token**，不是独立 KV 命中率。

| RAM | coalescer | 顺序 | legacy 前缀比例 | lifetime 前缀比例 | legacy 回填 ACK | lifetime 回填 ACK |
|---|---|---|---:|---:|---:|---:|
| off | off | AB | 21.62% | 9.10% | 31829 | 37508 |
| off | on | AB | 21.42% | 11.44% | 31928 | 36339 |
| on | off | AB | 21.13% | 20.38% | 32028 | 33314 |
| on | on | AB | 21.17% | 17.63% | 32001 | 33352 |
| off | off | BA | 21.59% | 8.77% | 31873 | 37690 |
| off | on | BA | 21.48% | 10.58% | 31893 | 37415 |
| on | off | BA | 21.45% | 19.46% | 31904 | 33084 |
| on | on | BA | 21.19% | 19.59% | 32008 | 33030 |

**8 对匹配诊断均为 lifetime 可用前缀较少、回填对象较多；反序没有翻转此总体方向。**
RAM 可减轻部分热点损失，但本轮不能据此宣称 lifetime 已取得业务收益或应切换默认。
只有两个顺序样本／组，不是正式 A/B 的统计验收，更不是全部业务场景的普遍排名。

分组上，600 秒首次复用的 legacy 可用前缀为 0，lifetime 为 8–600 token／192000 eligible token，
说明存在局部延迟复用收益，但没有翻转本轮总体方向。185／600 秒组两策略完整前缀数均为 0；
部分前缀仍有价值，不能把部分命中描述为保住了整条链，也不能只看完整链比例抹去部分价值。

此结果不等于已证明评分实现错误。它暴露的是在本容量、冷流量比例、热点和延迟分布下的取舍；
是否适合目标业务仍需代表性负载／复用概率／业务权重。不得事后挑权重或改门槛使已见结果“通过”。
24 GiB 因硬件问题未验收，不能用推测中的大容量优势弥补已有证据缺口。

## 资源与成本：可观测部分，不是完整账

已完成 16 场的只读归档重算见 `resource-cost-summary.json`／`.md`：

| 已观察量 | 12 GiB 全部已完成样本范围／事实 |
|---|---|
| RAM-off server RSS 峰值 | 28.64–37.84 MiB |
| RAM-on server RSS 峰值 | 286.46–295.70 MiB |
| client RSS 峰值 | 117.70–124.11 MiB |
| server 线程／FD 峰值 | 9–11／33–37 |
| client 线程／FD 峰值 | 2／8–11 |
| receive 已提交 backing | 8–24.031 MiB（跨标签／时间的单观察范围） |
| receive hard budget | 128 GiB，仅配置上限，**不是已分配或已注册 128 GiB** |
| dynamic exact READ MR | 周期观察个数 0–1，不是完整字节账 |
| lifetime allocate 锁累计等待／持有 | 32.199–34.451 ms／7.549–8.457 秒，每场累计而非单请求 |
| table_sync 累计时间 | 130.376–184.016 秒，每场跨盘操作累计，不是 p99／设备时延 |

lifetime 每场粗筛 extent 访问约 112.6–117.6 万**累计次**，不是每次选择百万 extent；
每盘仍只有 4 个 extent。多数 donor 只涉及很少 resident；BA case0／case2 分别释放 3／1 个，
对应精查 14／8 个，不把小量真实释放冒充满 8192 resident 的成本上界。
legacy 的 lifetime 专属计数为 0 不表示 legacy 无扫描／锁开销；RSS 还受连接／接收池及预热影响，
不能由这些范围推导纯算法内存或锁成本排名。

- `/proc` 记录 RSS／VmHWM／CPU／线程／FD，按 PID/starttime 区分 server/client；
  样本峰值可漏掉瞬时峰值，VmHWM 包括初始化／预热，不能把不同进程／时间峰值相加。
- raw Prom 保留 allocator allocated／payload／fragmentation，lifetime state/link/queue/version/bucket 等 backing gauges，
  reclaim-lock、扫描／预算、donor 和 metadata 操作计数／累计时间。RSS 不是完整分配账。
- 成本摘要 `observed_max` 是跨时间／标签的**单个样本最大值**，不是同时总量；原 Prom 保留全部标签。
  总成本受回填／实际淘汰次数影响，不能直接当成算法每次操作开销。
  native 使用 Debug 构建，不能把累计开销当成生产优化构建性能。
- 服务端接收 backing、staging／lease、RAM arena、预算／used 以及客户端共享 PD／host-pool 声明等视图可重叠，
  不相加伪造 MR 总字节。当前 `total_mr_bytes=null`；registered rails 是数量，不是字节。
- 已完成 W8 探针：server receive backing=16 MiB；RAM-on arena=256 MiB。
  静止 dynamic／transient MR=0、客户端 host-pool 声明=0，但实际出现每进程 72 次 ad-hoc 注册；
  **不能解释成没有注册内存**。before／quiescent 快照不覆盖 transient 峰值。
- terminal `path="uring"` 是服务循环来源；RAM 命中／follower 可没有磁盘读取。
  逻辑成功通知与原 resident 的应用／跳过结果分开计数，不要求 RAM 存活就必须找到旧 disk resident。
- 累计锁／持久化时间跨路径／盘可嵌套并发，不能相加当作请求时延、设备 I/O 时间或 p99。
  本轮未关闭 full-E／满 8192 resident donor 清表与 sync 成本、恢复峰值、完整 MR、目标生产规模资源门槛。
  24 GiB 和 W1/W16 阶梯未完成，资源验证必须保留这些缺口。

## 本次代码和测试

- `run_runtime_matrix.py`：20 配置、12／24 GiB 参数、实际启动核验、预算／冻结、
  逻辑计热／RAM／物理 I/O／class admission 分账、周期原始指标与进程采样、失败停止。
- `matrix_resources.py`：实际 server/client 指标严格解析和只读预算预检；缺失／重复／非法值失败，
  同一文件系统的空间需求合并，明确不可观测项。
- `runtime_probe.py`：独立 handle 冷 key 并发，完整 terminal ledger、payload／ABI 时间和 MR 快照；
  外层必须拥有进程级 deadline，Python 不能安全取消卡住的 ctypes 线程。
- `run_prefix_mixed.py` 只增加可选 owned `Popen` 传递，旧 sampler 不变。
  新 sampler 对退出邻近资源读取使用实际子进程退出证明，显式记录省略；
  存活客户端错误、服务端／Prom 错误、非零退出仍失败。
- 原 smoke r1 第 9 场遭遇 `/proc` 自然退出竞态而 fail-stop：client exit=0、184 GET／12818 ACK／0 error，
  但整批仍保持 FAILED（8 passed／1 failed／11 not attempted）。真实子进程 RED／GREEN 回归后，
  新 source/tag 完整重跑 20 场 smokeR2。没有把原失败改写成通过。

| 验证 | 实际结果 |
|---|---|
| 新增 Python 方法 | **55＝资源 19＋矩阵 28＋探针 8**，host／guest 均通过 |
| 本轮相关 CTest | host **575**、guest **578**，零失败／跳过 |
| 构建 | host RelWithDebInfo RDMA OFF／uring OFF；guest Debug ON／ON，命令成功（增量构建，无新 C++ 待编译） |
| 安全停止后的 host 复测 | build 成功、55 方法、3 个新 CTest、162 RAM／coalescer／logical-read CTest 均通过 |
| 安全停止后的 guest 复测 | **未执行**，VM 已停，不能把 host 162 当成 guest 结果 |
| 独立复核 | 只读代码审查＋stdlib 原账审计；不是人员权限隔离或正式验收签署 |
| 静态检查 | Python AST／py_compile、任务 diff／新增文件空白、文档链接检查；以最终收据为准 |
| 未执行 | 新 sanitizer／全仓 CTest／Ruff；不声称已通过 |

使用仓库根目录已有 `build-test` 的简短复测入口（本轮实际执行）：

```bash
cmake --build build-test -j2
python3 -m unittest discover -s test/python -p test_matrix_resources.py -v
python3 -m unittest discover -s test/python -p 'test_runtime*.py' -v
ctest --test-dir build-test --output-on-failure -R '^python_(matrix_resources|runtime_)'
ctest --test-dir build-test --output-on-failure -R '^(RamTier|ReadCoalescer|LifetimeSuccessReadTest)'
```

575／578 项的完整选择表达式和 XML 见 E 的 `host-ctest-r2.*`、
`tests-r2-results/.../ctest.xml`／`summary.json` 与 `guest-prepare.py`。
三个 Python CTest 入口包含上述 55 方法，不能重复加成 58 个新方法。

## 原账、安全及保留文件

E：`/home/server/work/DingoCache.omx-worktrees/launch-feat-wip-evict-v1/.omx/evidence/runtime-matrix/20261127T014326Z-020aa48`。

- `source-freeze.json` 固定 361 源／构建／测试文件，SHA：
  `bcc24a67def81eccf9bfb6f66204269cc27c509a5d0c90dd78550d949857841a`。
  `provisional-*` 是容量扩展前版本，`r1-*` 是退出竞态修复前版本，不混用早期 46／49 方法证据。
- `frozen-long-matrix.json` 与 `frozen-long-plan.json` 在首场长测前固定 20 场／负载。
  `probeR2-results`、`smokeR2-results`、`mainAB-results`、`mainBA-results` 保留已完成原始报告。
  `independent-*-review.json`／`independent-*-raw-review.json`、`business-pair-crosscheck.json`／
  `*-costs.json` 保留独立重算及请求身份、原始计量与成本视图。
  class admission 由 runner 校验，不冒称该项也已由独立 stdlib 重算。
- `host-logs/thermal-initial.jsonl`／`thermal-initial-stop.json`、`kernel-safety-window.log`、
  `scale-watch.json` 与 `safety-closeout.json` 保存 NVMe 告警／停止证据。
- 宿主运行文件：`/mnt/disk2/dfkv-validation/20261118t063414z-c9bbdca/runtime-matrix-20261127T014326Z-020aa48`。
  中断的 guest 结果预期在 `/data/disk1/results/runtime-matrix-20261127T014326Z-020aa48-scale`；
  由于 VM 已停，没有尝试读取／修复／挂载这些镜像，不能保证其报告完整落盘。
- 既有 backing：disk2 下 `guest.qcow2`／`data1.raw`／`noble-base.img`／`seed/seed.img`，
  disk3 同基目录下 `data2.raw`／`data3.raw`；**未删除或擅自修复**。
- 旧 boundary 60 目录、失败 smoke 27 目录、smokeR2 60 目录、AB／BA 各 24 目录，
  都在告警前按精确清单、dev/inode／全树普通文件／clean marker CRC 校验后清理，原账保留。
  收据为 `reclaim-receipt.json`、`failed-smoke-cleanup-receipt.json`、`smokeR2-cleanup-receipt.json`、
  `mainAB-cleanup-receipt.json`、`mainBA-cleanup-receipt.json`。
- 原 probe／probeR2 缓存及中断 scale 缓存未清理；**最终 guest inode／CRC／空间清单未能完成**，
  不提供伪造的“全部 clean／已完整回收”结论。仅记录已知／预期路径供后续健康恢复后核验。
  不宽泛 glob 清理、不删除仍需恢复的 raw／qcow2 或其他轮次数据。

## 后续缺口

1. 先处理 nvme0 写 I/O 超时，或确认只使用健康盘的新隔离环境与比较基线；不自动续压。
2. 在可靠安全监控下重新运行完整 24 GiB 批次、W1／8／16 资源阶梯及 guest 最后复测／数据清单。
3. 完整 MR／全部分配、满 extent 清表／sync、恢复峰值和目标生产几何资源门槛仍开放。
4. 代表性业务收益、旧版本可复跑基线、正式数值门槛／职责登记与正式 A/B 尚未关闭。
   已暴露的诊断样本不能重命名为冻结后的正式验收样本。

相关：[上一轮边界报告](DISK_LIFETIME_BOUNDARY_VALIDATION.md)、
[正式 A/B 协议](DISK_LIFETIME_AB_PROTOCOL_V1.md)、[验收清单](DISK_LIFETIME_ACCEPTANCE.md)。
