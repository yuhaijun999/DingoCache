# 固定磁盘路由资格与双策略复测

## 状态与边界

2026-11-29，基线 `9f317ce`，阶段仍为 **AB7 正式 A/B 前诊断**。
已完成固定路由验证器、8 场真实资格、16 场各 1800 秒双策略正反序测量、逐场归档审计与清理，
以及同源最终回归。最终独立总审与环境保留收据在本轮证据根记录。
**机制／正确性诊断通过，不代表策略收益更好或生产放行；本轮不改生产默认，不提交／推送。**

执行记录：首轮第一场资格返回失败，管线按门禁停止，未进入长测。
关键客户端报告在 guest 非正常停止前未持久化，初始原因保持 **UNKNOWN**，不归因策略。
原始镜像保留不变；只在独立副本重放 journal 提取，不能把副本视为原文件系统健康证明。
已补有界错误／日志外送、失败先交接到 HOST 再有界 guest sync 的回归，
随后在全新实例重验，不放宽资格条件或复用失败缓存。

第二个独立实例成功保留了完整失败原账，定位到验证器将 `dfkv_errors_total`
误当无标签标量；真实三条 `op/status` 序列均为零，首个 PUT 已 ACK 并落到预期盘。
已按生产实际格式修为“精确三标签且全零”，补真实快照子集回归；非零、缺失、额外标签及
旧标量均拒绝。该失败场仍不算九 PUT 资格通过，也不据此倒推首轮未知原因。
第三个全新实例已完成全部资格及长测；前两次失败历史不删除，也不混入成功业务分母。

- 仅宿主机 `/mnt/disk2`；禁止压测宿主机 `/mnt/disk1`、`/mnt/disk3`，不对 nvme1 做 SMART 采样。
- 三个 guest 文件系统全部来自同一宿主机 disk2，不能算三块独立物理盘。
- 24 GiB 延期；GPU、真实推理引擎和 TTFT 按要求排除。
- 不改变生产算法、默认配置、C ABI 或磁盘格式；不自动获得正式 A/B 放行。

## 修复的验证条件

生产 ConHash 使用完整磁盘目录名构建节点。旧测试每场更换目录名，
因此相同 namespace/key 也会改变落盘位置。旧原账保留为诊断证据，不能当作严格策略因果对照。
新验证分开记录：唯一产物 ID、恒定的三个服务器实际路径、恒定的真实业务 key/namespace、
每次新建的目录生命周期身份。不得把目录名固定误当成允许复用上轮缓存。

离线 helper `dfkv_disk_route_probe` 调用生产 `ToBlockKey`、`BlockKey::Filename`、
`ConHash`。`qualify_disk_routes.py` 冻结完整业务身份、逐 key 逻辑盘映射、路径顺序、
权重、plan 和 helper 哈希；配对不是仅比较三个盘的对象总数。

真实资格采用独立 fresh server，逐项执行九个同尺寸 disk-ACK PUT，
每盘三个，逐项记录驻留对象 gauge 增量并对照实际 C++ map，不额外 GET 加热。
资格不是业务测量，归档、审查、干净停止与严格清理后，重新创建测量初态。
`dfkv_disk_objects` 不是累计路由计数器；此校验只适用于极小且没有容量淘汰的资格集合。

## 证据与复跑

本轮证据根通过以下本地指针定位：

```bash
cat .omx/evidence/fixed-route-current-path.txt
```

新建 VM、源包、构建、单测、资格、长测、生命周期清理及热保护收据分别保留，
未通过项和中止原账不得覆盖成成功。以下记录实际命令、数量、结果、保留空间及未验证项。

## 冻结范围与资格结果

第三个独立实例已完成 **8/8 真实资格＋归档、独立重算、精确清理**：
72 次 ACK／294912 字节，九个不同 key 在八个 fresh store 中重复使用；GET 与业务请求均为零。
24 个 V3 clean header／CRC 全通过；239 个 tar 内文件与原账 inventory、gate 一致。
三条错误序列真实全零。独立复跑八场审计与原审计报告逐字节相同，
随后只读检查确认没有缓存进程、相关端口或 data FD，三 FS 仍挂载，未关机。
这些只证明资格闭环，不代表策略收益已通过。

| 项目 | 本轮固定值 |
|---|---|
| 服务实际路径 | `/data/disk1/cases/fixed-prefix-v1`、`/data/disk2/cases/fixed-prefix-v1`、`/data/disk3/cases/fixed-prefix-v1` |
| namespace／key | `prefix-mixed-v2\0`，seed `0xD1A60081`，原始对象编号编码；与产物 tag 分离 |
| 完整逻辑对象数 | 127488，generation=0，回填仍为同一实际 key／payload |
| ring weight | 三盘均 10；读回实际启动配置，路径顺序也固定 |
| slot 容量／几何 | 12 GiB＝每盘 4 GiB；extent 1 GiB、granularity 1 MiB，不等于 12 GiB 有效 payload |
| payload／到达 | 4096／1048577 字节；预填 12288，每秒到达 64 个，其中 24 个组成三条 8-block 延迟链 |
| 请求 | 热点每 5 秒；首次复用实际 batch-ACK 年龄 45／185／600 秒；due-first、迟到上限 2 秒 |
| 压力／写入 | class 前台压力；watermark／后台回收关闭；write-around、disk ACK、buffered |
| RAM／coalescer | 四组合 00／01／10／11；RAM on 为 256 MiB、extent 64 MiB、1 shard、large reserve=0 |
| lifetime 评分 | M=2，B=64、G=400000 秒，BOOST 自动随 M 推导；其余评分默认，不称完整生产默认配置 |
| 长测顺序 | AB：四组合各 legacy→lifetime；BA：逆组合各 lifetime→legacy；每场 1800 秒 |
| 环境 | Ubuntu 24.04／kernel 6.8.0-151，6 vCPU／8 GiB，RXE＋io_uring，单宿主 NVMe2 |

Plan seal：`1a2cdd40697bef6da0c65a9a8bb62dfa180f4bcca43db2259e422ed36a97c524`。
373 文件源码 freeze：`bb28b9e141ece511d699173b1c9fd1ef47b6746280c1b9b69c6df022e719fd1c`。
完整路由注册指纹：`2e0fd70d780d3aef8dd113722878b9af266f19d0e40ae8b0e5696f53bd0f49f6`。
这里是全部 key 的**预期映射**加真实资格抽样，不冒充线上每个 PUT 的逐 key 路由日志。

HOST 同源 C++ golden 与 guest 测试 helper 分别绑定二进制 SHA，不将两者混称同一个构建。
实际生产 server／lib SHA 仍为 `04dfa682…`／`d18edf7b…`，生产 C++ 未修改。
第三实例先核正常关闭旧 R4 构建缓存的 245 个 C++／头文件、编译器与 Debug/RDMA/uring 配置，
再覆盖新源、重编译／链接 helper 并跑完整选中回归；**不是第三次 fresh 337 步重编**。

## 单测如何执行

已有宿主隔离构建目录为 `build-test`（RDMA／uring OFF）；实际执行：

```bash
cmake --build build-test -j2
ctest --test-dir build-test --no-tests=error --output-on-failure \
  -R '^(python_disk_route_probe|python_fixed_route_|python_matrix_resources|python_runtime_|python_resource_staircase|python_boundary|python_prefix_|SlabLifetime|SlabAllocator|DiskLifetime|DiskSlab|SharedLifetimeClockTest|DiskGroupTest|DiskEviction|RamTier|ReadCoalescer|LifetimeSuccessReadTest)'
```

HOST **741 项**与 guest `/opt/dfkv-build`（RDMA／uring ON）**744 项**选中 CTest 全通过，
零失败／跳过；不是全仓 CTest。七个相关 Python 入口内含 100 个方法，已包含在 CTest 中，不能重复相加。
另有四个失败交接真实子进程测试、实际 guest 非零／超时交接负控、环境／守护正负控。
新增指标回归使用实测 Prom 子集，旧 checker 对原账 RED、新 checker 对同一原账 GREEN。

只跑本次新增三个工具测试，可简化为：

```bash
cmake --build build-test -j2
ctest --test-dir build-test --output-on-failure \
  -R '^python_(disk_route_probe|fixed_route_)'
```

## 后续复跑接口

必须在新建的受控 guest 中，先证明 backing／卷身份、容量、热保护及没有旧服务。
以下接口不自行授予宿主磁盘或清理权限；不要直接在 HOST 运行缓存负载。

1. 用固定 plan 生成全部真实 namespace/key，`qualify_disk_routes.py --helper … --plan … --dir …`（三次）
   `--output …` 归档完整 key/map 和实际 C++ oracle 输出。
2. `run_fixed_route_case.py` 只运行一个配置；传入 `--build --plan --routes --registration --dir`（三次）
   `--output --case-id --policy --ram --coalescer`。资格另加 `--qualification`，与测量分开 fresh 实例。
3. 保留全部输出、停止并 reap server/client；归档和**独立原账审查**后，生成绑定完整文件 inventory、
   archive/audit/case SHA 的 gate。不能用手填 `passed=true` 代替真实审查。
4. `fixed_route_lifecycle.py --registration … --gate …` 才能执行精确清理；失败／dirty／未知状态不自动重试。
   下一场使用同三路径、新创建实例及前序清理收据。inode 数值可正常复用，UUID／初态／链证据不可省略。
5. 全部资格结束再由独立审查者放行长测，最后同源回归、正常卸载／关机并保留原账。

本机此次受控编排参考在当前证据根的 `control/` 与 `reviewer/`；
守护绑定本次 PID/start/FD/新卷身份，**不得直接重启旧 VM 或照搬旧 PID／seed／路径所有权**。


## 长测结果：路由控制成立，当前负载不支持 lifetime 更优

16 场测量各 1800 秒，累计 **8 小时测量**；整条串行 long 管线含预填、归档、审计及清理，
实际 **31134.486 秒（约 8 小时 39 分钟）**，不是单服务连续八小时老化。
8 个策略配对和 8 个同策略 AB↔BA 配对的完整 planned/completed/censored 身份均一致，
不取命中交集，不混入旧目录路由实验。

- 103680 个计划业务请求＝90400 completed＋13280 censored；failed/not-attempted 均零。
- 窗口内 eligible target 为 13680640 tokens，另有 2124800 censored target tokens；
  下表分母每场 855040，完整前缀分母每场 5650。截尾单列，不把窗口内比例冒充全部计划的无条件命中率。
- native GET 220134＝143987 hit＋76147 miss；PUT ACK 2584749、逻辑 payload 1388708786696 字节；
  error／unknown 均零。资格的 72 PUT 单列，不加入这些业务计量。
- 2796 份 Prom／5576 份进程观察，退出邻近缺失为零；这不表示采样可捕获所有瞬时峰值。

**以下是客户端可用连续前缀代理，不是单 KV hit ratio，也不等于实际推理采用或 TTFT。**

| 顺序 | RAM/coalescer | legacy token复用 | lifetime token复用 | 完整前缀 L−G | 回填 ACK L−G | 回填 payload bytes L−G |
|---|---|---:|---:|---:|---:|---:|
| AB | 00 | 17.928% | 9.518% | -788 | +3536 | +2055399330 |
| BA | 00 | 17.928% | 9.130% | -795 | +3687 | +2143754230 |
| AB | 01 | 17.928% | 9.146% | -788 | +3687 | +2136442863 |
| BA | 01 | 17.928% | 9.204% | -792 | +3663 | +2123810787 |
| AB | 10 | 17.928% | 17.620% | -2 | +305 | +9605128 |
| BA | 10 | 17.928% | 17.624% | -2 | +304 | +8556551 |
| AB | 11 | 17.928% | 17.615% | -2 | +313 | +8593415 |
| BA | 11 | 17.928% | 17.615% | -2 | +310 | +9625608 |

八个配对中，lifetime 的连续前缀 tokens 和完整链次数均较少，回填对象与 payload 均更多，
正反序方向一致；legacy 八场均为 153288/855040 tokens、1089/5650 完整前缀。
RAM off 时 lifetime 的热点长链损失显著；RAM on 缓冲了大部分热点损失，但未反转整体前缀结果。
本轮 600 秒分层两策略的可用前缀均为零，185／600 秒完整链均为零，不能编造长延迟局部优势。

这说明**当前冻结的合成混合负载中，收益未显示优势**，不是错误计数／损坏／路由不一致的判定，
也不是所有规模或真实业务上 lifetime 永远更差的证明。未据结果调参、改阈值、换分母或切生产默认。
回填计量是逻辑对象／payload 成本，不冒充 NVMe 介质写放大。

完整 hot-long／hot-branch／hot-short、45／185／600 秒分层、同策略反序及完整请求身份见
证据根 `fixed-study-summary.json/.md`；二者明确 `formal_ab=false`、
`strict_business_acceptance_passed=false`。

## 资源与验证边界

- 观察到 server RSS：RAM off 28.723–38.945 MiB、RAM on 286.367–296.563 MiB；
  client 118.043–123.887 MiB。RSS 峰值为采样观察，VmHWM 含整个进程生命周期。
- Prom 实际最大间隔每场 10.849–11.058 秒；CPU 为首次到最后一次观察的 ticks，含初始化和测量，
  不等于全生命周期 CPU、请求 p99 或吞吐。不同策略实际 GET／回填工作量不同，不能把较少 CPU 直接说成更快。
- receive pool 实际观察 8–24.031 MiB；128 GiB 是预算上限，不是实际分配。
  dynamic MR count 观察 0–1，VmLck=0 不表示没有 MR。
- MR／pool／RAM 组件可能重叠，分别保留、不求和；**完整 MR 仍未知（null）**。
  io_uring 读完成数不是 NVMe 介质读取次数。
- 本轮仅 12 GiB、一个 seed、write-around／disk-ACK／class 前台压力；未扩大为
  write-back／RAM-ACK／watermark 后台全部交叉组合、同路由独立高并发或生产 full-E/M63 成本验证。
- 24 GiB 用户延期；代表性业务／实际权重、旧版本基线、预注册数值门槛／统计方案及正式 A/B 仍开放。
  GPU／真实推理引擎／TTFT 按用户要求排除，不当作未满足的本轮阻塞。

## 本次文件作用

| 文件 | 作用 |
|---|---|
| `deploy/validation/disk_route_probe.cc` | 离线实际生产 C++ key/ring oracle；仅测试构建增加 target |
| `deploy/validation/qualify_disk_routes.py` | 完整身份／map 冻结、复核、独立九 PUT 路由资格及三类错误零值检查 |
| `deploy/validation/fixed_route_lifecycle.py` | 固定路径的 serial lock、新实例、前序收据、严格归档审查后清理 |
| `deploy/validation/run_fixed_route_case.py` | 单 policy/RAM/coalescer 入口、owned 超时／回收、有界失败诊断 |
| `test/python/test_{disk_route_probe,fixed_route_lifecycle,fixed_route_case}.py` | 真实 C++／Popen／失败边界与 CLI 回归 |
| `test/python/fixtures/route_qualification/{before,after}.prom` | 实测指标必要 family 子集，保留原完整快照 SHA |
| `CMakeLists.txt` | 注册测试 helper 和三个 Python CTest；旧入口保持不变 |
| 本文／边界报告导航／CHANGELOG | 范围、真实结果、复跑与剩余风险，不改原策略规格 |

## 本机证据与保留位置

当前第三实例：

```text
/home/server/work/DingoCache.omx-worktrees/launch-feat-wip-evict-v1/.omx/evidence/fixed-route/20261128T144850Z-9f317ce-r3
/mnt/disk2/dfkv-validation/fixed-route-20261128T144850Z-9f317ce-r3
```

前两次失败原账／镜像保留，不自动重启或删除：

```text
/mnt/disk2/dfkv-validation/fixed-route-20261128T131937Z-9f317ce
/mnt/disk2/dfkv-validation/fixed-route-20261128T141300Z-9f317ce-r2
```

全部 24 个新实例在同三路径运行，共 72 次精确目录生命周期清理；不是 72 个不同路径。
删除 guest cache 文件不等于 raw backing 自动归还所有宿主块，未执行 discard/hole-punch。
正常关机／保留实际占用及独立终审以 `environment/retention/` 和最终收据为准。

只重算归档报告可在本仓库运行（不连接服务、不启动 VM）：

```bash
E="$(cat .omx/evidence/fixed-route-current-path.txt)"
python3 "$E/tools/summarize_fixed_study.py" --evidence "$E" \
  --output-prefix "$E/fixed-study-summary-recheck-NEW"
```

输出前缀应全新，不覆盖冻结的原报告。完整 24 场真实执行与独审不能由 11 项合成汇总器测试代替。

## 环境终局与保留占用

最终回归取回 HOST 后，只发送一次普通 poweroff：三 data FS 已 sync／正常卸载，
console 在请求后记录 `Power down`；QEMU、rootless、guard、watchdog 四个精确身份均已退出、
`/proc` 不存在，FD0 有明确依据；guard 工具 session76509 实际 exit0／reaped。
没有 forced fallback、信号兜底或 safety alarm，没有恢复旧／失败 VM。

全程 3271 条温控样本仅来自 nvme2：最高 43°C，最大间隔 12.420 秒，
critical warning 及本轮新 nvme2 kernel I/O error 均为零。HOST disk1 未压测／未采 SMART，disk3 未压测。

- 当前六个 VM 资产实际 allocated **44303122432 B（41.2605 GiB）**。
- 完整当前 runtime 树去重 allocated **46294028288 B（43.1147 GiB）**；
  219 个目录／4719 个文件／162 个 symlink，symlink 不跟随，以 dev/inode 去重。
- 前两失败原图及第一轮独立 replay copy 合计 **37047783424 B（34.5034 GiB）**，保留原样；
  这不是更早所有历史验证资产的总占用。
- HOST disk2 最终可用 **1097258287104 B**。只清理本轮 gate 批准的缓存目录生命周期，
  镜像、日志、原账不删除，也未 discard／hole-punch。

终局真值：证据根 `environment/retention/terminal-receipt.json`、
`thermal-final-summary.json` 与 `host-runtime-tree-final.json`。
