# 保护期、容量周转压力与前缀收益验证

## 本轮结果（已完成真实测量）

**执行正确性通过不等于策略收益通过。本冻结负载下，三档所有 lifetime 配置均未超过 legacy；缩短 P 能缓解，但 P15 仍未追平，不能推荐切换生产默认。**

下表是完整 eligible target-token 分母上的连续可用前缀比例（%），顺序为 AB／BA；
单值只表示这项业务合计两序相同，不代表原账、断点位置、时序或资源全部相同。
不同压力档的计划与分母不同，不合并计算业务收益。

|压力|legacy|P180|P60|P30|P15|
|---|---:|---:|---:|---:|---:|
|low|89.413|71.088／71.248|80.085|80.483|80.776|
|near|65.243|35.728／35.300|49.703／49.434|56.317／56.367|56.714|
|high|55.307|20.180／20.322|24.332／24.449|33.230／33.278|33.516|

### 保住固定热点仍不够

P15 的三类固定热点在三档中均各有 360/360 请求保持完整，额外 token 损失却仍全部来自延迟链。
因此，本轮不支持“只把保护期缩短、把热点保住就解决了”的结论。

|压力／受影响延迟|legacy完整链|P15完整链|该延迟组可用token legacy → P15|额外逻辑回填ACK|
|---|---:|---:|---:|---:|
|low／185秒|202/202|77/202|32320 → 13720|+855|
|near／45秒|439/439|254/439|70240 → 44080|+1197|
|high／45秒|878/878|164/878|140480 → 33792|+4906|

上表两序业务总量一致。P15相对legacy总前缀可用率分别低 **8.637／8.529／21.791个百分点**，
逻辑回填ACK分别多855／1197／4906。它们不是物理NAND写放大；回填ACK也可能保留已有住户。

### 参数适用边界

- 低压大类的 P180 新到达／槽位参考比仅0.46875，仍有额外热点及延迟链损失；仅凭arrival×P／slots不足以解释全部现象。该参考比忽略回填与原有占用，不是保护人口实测，不能据此排除其他保护竞争。
- near／high 大类参考比为0.9375／1.875；缩短P改善相对结果，但P15在三档都不优于legacy。
- P180在low的600秒组有局部收益：可用token3824／3744，对照legacy1200／1200；完整链7／7对照0／0。该局部收益未抵销其他分组损失。
- 正反序没有改变总体劣势方向，但部分P180／P60／P30计数不同；不声称结果完全无顺序影响。
- 可能的评分／住户竞争原因仍是待检验假设；本轮没有逐victim key/generation/score日志，不能把汇总关联写成确定因果。
- 本轮不调整生产参数；后续若考察真正长期反复复用，应另冻结“新链自身多轮复用”负载，而不是用本结果冒充该业务已验证。

### 实际容量和观察范围

全部30末态：小类9216槽、大类1536槽，各free=0；测量内每场167–168份完整落窗采样的大类slot均为1536，free均为0。
大类简化周转384／192／96秒与预注册三档目标一致，但未采样瞬间和每盘×尺寸档仍未知。
过程跨family快照残差观察到−1MiB至0，不因此误判采样损坏；最终静止快照单独核对。

完整30行精确分子、完整链、回填字节、首断点及39组全身份配对见：
`/home/server/work/DingoCache.omx-worktrees/launch-feat-wip-evict-v1/.omx/evidence/protection-pressure/20261129T044832Z-abe7843/pressure-summary.md`、同目录`pressure-summary.json`；
细分业务、实际年龄和资源见`/home/server/work/DingoCache.omx-worktrees/launch-feat-wip-evict-v1/.omx/evidence/protection-pressure/20261129T044832Z-abe7843/tools/results-notes.md`。
作者首次严格重放通过6831项输入，无跳过失败或改参数重跑；独立盲算与最终核对另有收据。


## 范围

基线 `abe7843`；AB7 诊断后续，不是正式 A/B 或生产放行。
仅改离线／验证工具及测试，不修改生产评分、默认值、ABI 或磁盘格式。
仅使用 HOST `/mnt/disk2`；guest 的三个 `/data/disk*` 均位于该 HOST 盘。
禁止对 HOST disk1 压测或查询 SMART，禁止 disk3 压测。24 GiB 对照后置；
GPU、推理引擎采用和 TTFT 不在本轮范围内。不自动提交或推送。

## 预注册负载

每场测量 1800 秒，12 GiB slot 容量，预填 12288 对象；
4096／1048577 字节交替，默认 1 MiB granularity 分别占 1／2 MiB slot。
因此有效payload远小于12GiB，不能把slot容量称为已验证12GiB有效KV数据规模；24GiB对照仍后置。
每批 64 新对象：三条 8-block 延迟链和 40 个冷对象，保持原负载组成。
每秒调度复用，热点每真实 5 秒读取；首次复用按批次 ACK 后 45／185／600 秒计算，
允许迟到上限仍为 2 秒，不因降低到达率拉长热点周期或放宽复用期限。

| 档位 | 新对象批次间隔 | 批数 | 对象／秒 | 大对象／秒 | 历史 1536 大槽位的简化周转秒数 |
|---|---:|---:|---:|---:|---:|
| low | 8 秒 | 225 | 8 | 4 | 384 |
| near | 4 秒 | 450 | 16 | 8 | 192 |
| high | 2 秒 | 900 | 32 | 16 | 96 |

历史槽位仅用于预注册压力参考，不能保证本轮几何或真实驻留时间。
实际汇总尺寸档槽位、每盘总量、可观察过程变化、空槽、碎片及回填必须另记；
当前指标没有“每盘×尺寸档”交叉几何，该项 UNKNOWN，不将汇总均分为每盘实测。
若实际不满足“低／近／高”的解释，应报告设计未实现，而非事后调参凑结果。
平均到达率不包括逻辑回填，也不能忽略按盘不均衡、初始化与批次突发。

五配置：legacy、lifetime P180／P60／P30／P15；其余参数保持前轮一致，
RAM／coalescer OFF，write-around、disk ACK、buffered、RXE＋io_uring，
仅 class 前台容量压力，后台回收和全局水位关闭。
其余冻结参数：M2、BASE604800（7天）、BONUS302400、BOOST1209600、SLOW4、KEEP475200、B64／G400000。
P 同时影响早读截止和读窗口统计，不能称为纯 BOOST 消融。

先对每档的五配置分别执行 fresh 9 PUT 路由资格（15 场，135 ACK，无 GET／业务）；
它只证明启动参数、路由和小对象落点，不能证明大对象压力或业务收益。
测量正序 low → near → high，各 legacy → P180 → P60 → P30 → P15；
反序 high → near → low，各 P15 → P30 → P60 → P180 → legacy。
30 场测量共 15 小时；初始化、归档、独审和收尾另计。
每场 fresh stores，固定三条服务路径和 weights10；每压力档独立注册完整 plan/routes。
同档内比较全部 planned/completed/censored 身份，不选命中交集；不同压力档不混分母。

## 判据与分析

- 启动前冻结源码、工具、三份 plan、完整路由和案例顺序；实际上传并逐字节读回。
- 旧默认 interval=1 的计划和 ledger 保持兼容；新增稀疏到达必须通过真实调度、
  45／185／600 到龄、截尾、失败与篡改单测，进程预算按真实测量时长计算。
- 每场结束后归档、原账独立重算、clean-v3 CRC／进程 FD 核验及精确目录清理，才进入下一场。
- 任意资格、业务错误／未知、期限、身份、守护、温控或空间门槛失败即停止，不跳过失败继续凑表。
- 收益按连续可用前缀 token、完整链、首次断点及曾命中／重复断点统计，
  分热点和三类延迟复用；记录真实年龄、逻辑回填 ACK／字节及资源，不等同 NAND 写放大。
- 汇总 victim 年龄／分值仅为关联；不虚构逐 key/generation 的因果证据。
  首断点后的未读 suffix 驻留未知；不发额外 GET 探测加热。
- ACK 流量不等于 NEW 保护住户数，score>KEEP 也不等于仍在 P 窗口。
- 结论输出参数适用边界和反序敏感性，不预设 lifetime 获胜，不自动推荐生产默认。

## 当前执行状态

前置工具及环境准备、15 场真实 fresh 路由资格已完成（135 ACK、0 GET、0 业务）；
全部逐场归档、独立原账审查和精确清理通过。隔离构建相关 CTest 749/749，
HOST 相关 CTest 746/746，均无失败／跳过；并非全仓测试。
随后经单独长测门禁完成30场测量；45场均已归档、独审、清理，环境正常关闭。
严格作者汇总已首次通过，业务结论以完整原账和独立复核为准，不作生产放行。
证据目录：`/home/server/work/DingoCache.omx-worktrees/launch-feat-wip-evict-v1/.omx/evidence/protection-pressure/20261129T044832Z-abe7843`。
落盘目录：`/mnt/disk2/dfkv-validation/protection-pressure-20261129T044832Z-abe7843`。

## 本地复核命令

在任意仓库工作树根目录执行（已有 `build-test` 时）：

```bash
cmake --build build-test -j2
ctest --test-dir build-test --output-on-failure --no-tests=error \
  -R '^(python_prefix_delayed|python_prefix_attribution|python_fixed_route_case)$'
```

这只是工具单元测试，不会启动真实服务。真实长测需要新隔离环境、冻结输入和安全守护；
不能直接重启、恢复或重跑本轮已用过的镜像／案例目录。

## 最终验证范围与限制

本轮 45 场（15 资格＋30 测量）全部完成。30 场测量合计 54000 秒，
串行测量管线实际耗时 58212.188 秒，约 16 小时 10 分钟；初始化／归档等计入管线时间。
这是 **30 个 fresh 服务各测 30 分钟**，不是同一缓存连续驻留 15 小时，更不是自然老化七天验证。
全部45案例的6270个归档普通文件、135个clean-V3头CRC、45个案例UUID及三档清理链已独审通过。

最终 HOST 构建和相关 CTest 746/746（120.88 秒）、guest 构建和相关 CTest 749/749
均0失败／错误／跳过。guest最终检查在全部测量结束后执行；生产三二进制与冻结值相同。
源码与工具语法检查、差异空白检查通过。没有新增／修改C++，不把Python检查称为C++静态分析。
未新跑全仓CTest、sanitizer、物理HCA、真实业务trace或目标规模验证。

完整的相关测试命令（在仓库根目录，日志目录应为绝对路径）：

```bash
cmake --build build-test -j2
ctest --test-dir build-test --no-tests=error --output-on-failure \
  -R '^(python_disk_route_probe|python_fixed_route_|python_matrix_resources|python_runtime_|python_resource_staircase|python_boundary|python_prefix_|SlabLifetime|SlabAllocator|DiskLifetime|DiskSlab|SharedLifetimeClockTest|DiskGroupTest|DiskEviction|RamTier|ReadCoalescer|LifetimeSuccessReadTest)'
```

本轮 HOST 的初始／最终日志和 XML 位于前述证据目录的 `tests/host-*`；
guest初始为 `guest-ctest.xml`，最终为 `final-guest-ctest.xml`，真实构建／测试输出在
`/mnt/disk2/dfkv-validation/protection-pressure-20261129T044832Z-abe7843/artifacts/fixed_build.log`
及同目录 `final_guest.log`。公开文档不包含SSH私钥或镜像内容。

最后一场 low-ba-legacy 与 HOST 最终单测、部分只读独审存在背景CPU／IO重叠；
独审随后将自身设为nice10／idleIO，不能追认为全程独占资源。
业务时序和终态仍按实际原账核验；本轮不能用于严格性能／p99因果归因或正式A/B放行。

另一个外推边界：三种首次复用延迟属于不同的新对象队列，新链在该计划中各做一次首次延迟复用；
反复读取的是固定已有热点，**没有验证新链自身的后续多轮复用或真实业务权重**。
因此，此trace的结果不能外推为所有长期反复复用业务都无价值。token是合成计划权重，
不是推理引擎实际采用或TTFT改善。先前命中过某key也不证明仍是同一住户代际。

环境已正常关闭并实际回收：一次poweroff、三FS sync/unmount、新console Power down、
四原进程均消失；无强制兜底或告警，launch36541及teardown23042均实际exit0／reaped。
关机helper已真实上传并逐字节读回。5888条仅nvme2温控样本最高42°C，
运行期最大间隔11.771秒，无critical warning／新nvme2内核错误。
前述落盘目录保留约64.00GiB（逐inode实际分配量，不是虚拟盘标称容量），未删镜像；
独立终局审查已核验。后续仅可离线复查，不再关机或重启本实例。
