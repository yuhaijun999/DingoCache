# disk2 新环境、并发资源阶梯与混合回放验证

## 结论：本轮诊断完成；严格因果收益验收仍阻断

2026-11-28，基线 `11081d0`，阶段仍为 **AB7 正式 A/B 前诊断**。
新建 disk2-only 环境，完成 20 场配置冒烟、24 场独立客户端阶梯、16 场长混合及 8 个恢复 case。
本轮只改验证工具、单测和文档，**不改生产默认、算法公式、磁盘格式或 C ABI；未提交／推送**。

**新增重要阻断：每场不同的目录名改变一致性哈希路由。因此正确性诊断通过，
但严格策略收益／运行顺序因果对照未通过资格门禁，不能据此宣布 lifetime 或 legacy 胜出。**
24 GiB 用户延期；GPU、真实推理引擎与 TTFT 按要求排除。

## 实际完成的验证

| 批次 | 完成状态 | 控制器秒数 | 核验要点 |
|---|---|---:|---|
| 新 Ubuntu VM／RXE／io_uring | 通过 | — | 新 backing 全在 disk2，真实 io_uring_setup，双向失联保护 |
| 配置冒烟 | 20/20 通过、独审通过 | 1771.481 | 四 RAM/coalescer 组合 × legacy/M1/M2/M4/M63 |
| 独立客户端资源阶梯 | 24/24 通过、独审通过 | 139.291 | W1/W8/W16 × 四组合 × 两策略，1600 GET、192 ACK |
| 正序 AB 长混合 | 8/8 通过、独审通过 | 15364.568 | 45/185/600 秒实际 ACK 年龄、首次缺失前连续前缀 |
| 反序 BA 长混合 | 8/8 通过、独审通过 | 15329.143 | 与 AB 共 8 对请求／完成／截尾身份一致 |
| 恢复与策略切换 | 8/8 通过、独审通过 | 944.755 | 每 case 三次启动，共 24 服务阶段 |
| 最终回归 | host 738、guest 741 选中 CTest 全通过 | — | 无失败／跳过；不是全仓 CTest |

### 冻结负载与参数

- 矩阵 slot 容量 12 GiB＝三盘各 4 GiB；granularity 1 MiB、extent 1 GiB，不是 12 GiB 有效 payload。
- 长测 payload 4096／1048577 字节，预填 12288 对象；每秒新到达 64 对象，
  其中 24 个组成三条 8-block 延迟链，40 个为本轮不读取的冷压力；热点每 5 秒复用。
  due-first、实际 batch ACK 年龄 45／185／600 秒、迟到上限 2 秒，未据结果调参或放宽时限。
- RAM on 为 256 MiB、extent 64 MiB、1 shard、large reserve=0；write-around／disk-ACK。
  水位和后台回收关闭，此矩阵验证 class 前台容量压力，非所有交叉组合。
- 冒烟／长测 B64／G400000，BOOST 随 M 推导，其余评分输入沿用默认；不是完整默认配置或隔离 M 因果实验。
  恢复单独采用既有 runner 默认 B24／G43200，不能混作相同参数试验。
- 阶梯每 case 8 轮新冷 key、每轮 1 MiB，W1/8/16 独立 handle；不把 139 秒短探针当长时并发吞吐。

两批长测共 226982 GET＝151262 hit＋75720 miss，2577474 PUT ACK，
1377041380994 逻辑 payload 字节；正常请求 error／unknown 均零。
103680 个计划业务请求＝90400 completed＋13280 censored，完整保留身份，不挑选命中请求。
16 场各 1800 秒测量，**累计八小时不是单个服务连续八小时老化**。

恢复覆盖 clean／drained-client SIGKILL、same／switch、两种初始策略，两轮重启并带小压力。
预期 clean 保留与 dirty 冷重置分开校验；检查点在压力后另建，不能冒充压力幸存热点收益。
独立复核 975 原账／160 报告通过：16 次实际重启＝8 clean 保留＋8 dirty 冷清空，
305419 PUT ACK、6933 hit／647 miss，正常 native error/unknown 零；392 server 资源样本。
不声称断电、内核在途 I/O kill 或真实推理引擎验证。

## 关键阻断：目录名参与路由

`src/cache/disk_cache_group.cc:643,716` 用完整目录名构建 ConHash 节点、用 `Filename()` 查询；
`src/utils/con_hash.cc:22–30` 根据节点名派生虚拟点位。
每 case 的 `sg-runtime-*` 目录不同，所以同 namespace／key 也可能落到不同逻辑盘。

只读量化并用**实际生产 C++** `ToBlockKey/BlockKey::Filename/ConHash::Lookup` 交叉验证：
16 × 127488＝2039808 个路由决策的完整 map SHA 一致。
8 个策略配对约 **64.922%–67.253%** 对象换了逻辑盘，12 个热点对象有 6–10 个换盘。
这证明因果条件未控，**不证明收益差异一定由路由造成**。

同请求／完成／截尾身份、三盘同容量，不等于同盘初态；不能称“仅策略不同”，
也不能把 AB／BA 差异单归运行顺序。阶梯的 namespace 也随 case 变化，资源表同样不作严格因果比较。
此前采用类似不同目录命名的对照也不能升级为严格收益证明，历史原账不改。
派生报告均写明 `causal_comparison=false`、`disk_route_equivalent=false`，不伪造指纹。

### 下一轮最小修复契约（仅规划，未实现）

1. 唯一结果／ledger tag 与固定三个 server 可见真实数据路径分离；namespace/key/generation 也冻结。
2. 优先单策略／单组合／单 case 串行，首次已有数据路径就拒绝启动，不自动预删或换路径逃过门禁。
3. 每次使用 fresh 空 store／新 inode；完成归档、原账审计、clean CRC/dev/inode 核验后才清理自有三目录。
4. 下一 case 重建相同路径；先冻结完整实际 key→disk 指纹，每 case 要求一致，并核实际分盘计数。
5. 先做小资格探针和失败／残留／错指纹负控，再安排新的长对照；不改生产 ring／淘汰公式。

若确需保留独立 backing，可另评估 guest 私有 mount namespace；本轮不额外引入复杂层或追加长测。
即便路由固定，真实业务权重、旧版本基线、独立职责与正式数值门槛仍要先登记。

## 业务观察：只描述这批配置，不作策略胜负

可用前缀取首次缺失前的连续可用 token，回填不倒算首次命中；每场完成分母为 855040 tokens。

| 顺序 | RAM/coalescer | legacy 可用前缀 % | lifetime 可用前缀 % | lifetime 回填对象增量 |
|---|---|---:|---:|---:|
| AB | 00 | 21.367 | 10.095 | +4908 |
| AB | 01 | 21.321 | 11.863 | +4093 |
| AB | 10 | 20.929 | 19.396 | +1061 |
| AB | 11 | 20.924 | 20.298 | +1183 |
| BA | 00 | 18.061 | 9.642 | +4271 |
| BA | 01 | 21.503 | 9.168 | +5590 |
| BA | 10 | 21.298 | 20.218 | +1376 |
| BA | 11 | 20.636 | 19.578 | +804 |

这 8 对观察中 lifetime 总前缀均少、回填对象均多，但不是所有指标都更差：
例如 AB11 完整前缀多 64 次、回填逻辑字节少 309543213；BA10 完整前缀多 45 次且回填字节较少。
600 秒分层存在少量部分前缀收益，完整链仍为零。
不能挑局部收益宣布更优秀，也不能将上述混杂观察当作算法普遍更差的证明。

## 资源证据与局限

40 场资源报告＝24 阶梯＋16 长测，3072 个输入文件与通过的原账 SHA 绑定。
长测样本中 server RSS：RAM off 28.44–47.20 MiB、RAM on 286.29–295.80 MiB；
client RSS：off 120.82–125.04 MiB、on 120.90–123.22 MiB。
这是实际观察峰，不是严格成本上界、生产 SLO 或策略排名。

- 阶梯 63 Prometheus／95 进程观察／400 C ABI 快照；W8 ABI 峰 8，W16 峰 10–14，不冒充始终 16 路重叠。
- W1 follower 为零正常；W8/W16 各观察合计 24/32 follower，不用 ABI 重叠代替 coalescer 事实。
- 阶梯实际采样约 0.731–1.038 秒，不能把目标 0.2 秒当精度；client 仅 1–2 样本，可能漏峰。
  观察 CPU 零不表示无 CPU。长测采样约 11 秒，仍不是连续峰值监测。
- 阶梯 7 次、AB/BA 各 1 次退出邻近资源省略均有 owned 退出证明；不补零、不放宽活进程采样失败。
- 操作级 inflight／动态 GET MR／lease 清退与连接池保留分开；共享 PD、pool、arena 指标重叠，不相加。
  **完整 MR／allocation 字节仍未知**，硬 budget 不是已分配内存。
- 累计锁、metadata sync、donor visits 不当作设备延迟／p99／每次扫描数量，也不把嵌套计数相加。

后处理器三种合法动态空 map 指标最初被误判缺失，另有逻辑 symlink／canonical 审计路径不匹配；
均窄修并补真实快照／错 gate 负控，不填零、不放宽固定五个 MR/budget 族、不改 native 原账。
最终资源／业务摘要器 9／5 自测通过并由另一 reviewer 复核。

## 环境、安全与保留数据

- HOST `/mnt/disk1` 禁压／禁 SMART，HOST `/mnt/disk3` 不续压；旧 VM 和旧镜像未修改。
- 新 Ubuntu 6.8.0-147 VM（宿主旧内核不能用 Docker 提供本次真实 io_uring），8 GiB RAM、6 vCPU。
  RXE/lo＋io_uring 是软件回环，不是物理 HCA／跨机／GPU 性能。
- 新 root 32 GiB＋三个 128 GiB guest FS 共用**一块物理 nvme2**，不能和旧双物理盘结果池化。
- 宿主合并最坏预算 576 GiB；guest 每批保留上界＋6 GiB 余量，先审计再精确清理。
- 65°C、SMART warning／无效／超时、采样过期、新 nvme2 I/O 错误或 peer monitor 死亡触发精确 owned VM 停止。
  16 项环境正／负控＋9 项 stage 进程正／负控通过；不会读取可变身份文件改杀另一 VM。
- R4 完整 3703 个样本仅 nvme2，最高 43°C、最大间隔 11.542 秒、warning=0，无新增 I/O 告警。
- 三个 guest 数据 FS 已 sync／正常卸载，guest 正常 poweroff；QEMU／rootlesskit／guard／watchdog 全部退出、FD0，guard session exit0/reaped；无强制停止，无 alarm。

宿主新数据根（VM、缓存 backing、原生日志及大归档）：

```text
/mnt/disk2/dfkv-validation/disk2-closure-20261128T010510Z-11081d0
```

`vm/` 内为新 base/root/seed/data1.raw/data2.raw/data3.raw，`artifacts/` 为原始报告与归档。
六 VM 资产约 98.449 GiB allocated（105708339200 B）；完整 runtime 树约 100.133 GiB（107517325312 B）。
仅 guest 剩余 24 个恢复缓存约 796.477 MiB allocated，
两者不同：guest 删除旧 cache 不等于 sparse raw 已打洞回收。未 discard／打洞／删除镜像。
此前 60 冒烟＋72 阶梯＋24 AB＋24 BA＝180 个自有 cache 目录均有精确清理 receipt，原账保留。
恢复 24 目录 V3 clean1／64-byte CRC、同 FS ordinary 树及 dev/inode 已核，未 hash 全部大 data。

证据索引（少量源包清单、测试日志和 reviewer 收据在仓库 `.omx`，大原账指向 disk2）：

```text
/home/server/work/DingoCache.omx-worktrees/launch-feat-wip-evict-v1/.omx/evidence/disk2-closure/20261128T010510Z-11081d0
```

主要文件：`source-freeze.json`（364 文件）、`build-test-summary.json`、`runtime-status.json`、
`reviewer/`、`*-watch.json`、`*-cleanup-receipt.json`、`retention/`、
`resource-cost-summary.json/.md`、`long-benefit-summary.json/.md`。
退出时初次只读 observer 遇到短暂 PermissionError，旧日志保留；最终仅观测既有进程确已退出，未重发关机或按权限错误推断 FD0。
关闭与保留状态以最终 `completion.json` 为准；不要按历史 checkpoint 自动重启负载。

## 实际构建、单测与复跑

HOST `build-test`：RelWithDebInfo、RDMA OFF／io_uring OFF，最终冻结后原生前／全部原生后各选中 738 CTest 全通过（最早 737 项预检仅作历史）。
新 guest `/opt/dfkv-build`：Debug、RDMA ON／io_uring ON，fresh 335/335 build；
初始／最终各选中 741 CTest 全通过，四组 Python 为 19+28+8+16＝71 方法，已含其中，不重复累计。
新增 16 方法含真实子进程超时／回收、合法 recurrence/fallback/follower 与错分账负控。

在仓库根目录，实际回归范围为：

```bash
PATTERN='^(python_matrix_resources|python_runtime_|python_resource_staircase|python_boundary|python_prefix_|SlabLifetime|SlabAllocator|DiskLifetime|DiskSlab|SharedLifetimeClockTest|DiskGroupTest|DiskEviction|RamTier|ReadCoalescer|LifetimeSuccessReadTest)'
cmake --build build-test -j2
ctest --test-dir build-test --no-tests=error --output-on-failure -R "$PATTERN"
```

日志 `final-host-ctest.xml/.log`；guest 日志在 `final-tests-results/*/ctest.xml`，均保留 JUnit。
额外直接执行四组 unittest；`py_compile`、diff 空白与相关报告链接检查另有收据。
未新跑全仓 CTest／sanitizers／Ruff，不冒充已覆盖；本轮未改 C++，不作 clang-tidy 全仓合规声明。
旧 C++ 测试 dangling-else／缺字段初始化告警保留；fresh configure 初次缺源包 `VERSION` 的失败日志保留，
补入既有 VERSION 后重冻并构建，版本号未改。R4 前的 setup 失败／修订尝试也保留，不计本轮通过。

并发阶梯复跑入口（**只在另建的合格 disposable guest 内，先完成 backing／guard／预算证明**）：

```bash
python3 /opt/dfkv/deploy/validation/run_resource_staircase.py \
  --build /opt/dfkv-build \
  --data-root /data/disk1/cases --data-root /data/disk2/cases \
  --data-root /data/disk3/cases \
  --output /data/disk1/results/resource-staircase-NEW \
  --tag resource-NEW --workers 1 8 16
```

tag／结果目录必须全新；工具不自动删 cache、不自行授予宿主安全前提。
按同盘整批上界预留空间，归档／审核后再精确清理，不直接在宿主运行或重启旧 disk3 VM。

## 仍开放／排除

| 项目 | 状态 |
|---|---|
| 严格策略收益／顺序因果对照 | **路由未固定，资格阻断；下一轮先修验证器** |
| 24 GiB 容量对照 | 用户延期，未验收 |
| 单服务超过 30 分钟老化 | 本轮未覆盖，不以累计八小时替代 |
| 完整 MR/allocation、生产目标规模、full-E/M63 边界成本 | 未完整关闭 |
| write-back／RAM-ACK／水位后台全部交叉组合 | 本轮不是此矩阵；现为 write-around/disk-ACK/class 压力 |
| 代表性业务／收益要求、旧版本基线、独立职责、F01–F05 数值、正式 A/B | 仍开放／未启动，不用已见探索结果反向定门槛 |
| GPU／真实推理引擎／TTFT | 按用户要求排除，不计通过或阻塞 |

前轮证据和边界见[RAM/coalescer 报告](DISK_LIFETIME_RUNTIME_MATRIX_VALIDATION.md)；
本报告新发现的路由混杂限制同类对照的因果解释，不改写其历史原账。
