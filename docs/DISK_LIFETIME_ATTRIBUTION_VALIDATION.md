# lifetime 前缀断点归因与保护期敏感性验证

## 本轮目标与证据层级

基线 `182b4d4`。本轮处于 AB7 诊断阶段，**不是正式 A/B 或生产放行**。
不修改生产 C++、评分规则、默认值、磁盘格式或 ABI；不自动提交／推送。

需要回答：持续新写保护是否存在淘汰成熟热点的机制，以及缩短 P 后，
连续前缀收益与逻辑回填成本怎样变化。本轮 4 资格＋8 场真实对照、最终回归及正常关机均已完成。

**核心观察：P15 在两个顺序中消除了本轮相对 legacy 的额外前缀损失和回填，
但只是达到 legacy 水平，未证明 lifetime 更优秀；P60 与 P180 仍明显较差。生产默认未改变。**

执行历史：首实例在读取 guest 冻结计划时失败，原因是编排只生成了 HOST 计划，
遗漏向 guest 交付；发生在服务启动前，**0 资格、0 测量**，不归因策略或硬件。
守护按非零退出规则停止，不能称正常关机。失败镜像及原账保留、不重启；
新 r2 从已证明正常关闭的旧基准 root 独立复制，不从失败 root 恢复。
已补“传送后逐字节读回”和每个 phase 开始前再核验的门禁，
覆盖缺文件、过期内容、MOTD／空读回、写命令成功但未交付、失败写入和交付后漂移。
新实例必须重新经过环境、构建、路由和资格独立审查，旧批准不能复用。

三类证据严格区分：

1. **受控真实 allocator**：使用既有测试 peer 安装有效状态，执行生产 class 选择器，
   核验预状态、分值、返回 victim、持久化回调、pin 跳过及失败不计成功。
   这能证明构造场景的实际选择，不冒充完整服务逐 victim 日志。
2. **真实 RDMA 业务原账**：只读重放已有 ledger，统计首个已确认缺失的位置、
   是否曾成功读取、重复成为首断点、上次 ACK 调用到 miss 的时间范围、回填量。
3. **既有服务指标**：淘汰路径、victim 年龄／分值、band 扫描和读类人口是汇总关联，
   不是某个 miss 的逐对象淘汰原因，也不能由保护桶估计得到精确保护字节。

首 miss 后的 suffix 未发 GET，驻留状态 **UNKNOWN**。不计算“仍驻留后段浪费字节”，
不追加会加热的探测 GET。P 内逻辑 ACK 流量不是保护占用量；ACK 可能保留已有住户，
不能据此推导 NEW admission、generation 或物理淘汰时刻。

另需区分两个“保护”：新写在 P 内享有 BOOST／慢衰减优先级；
`score > KEEP` 则是软保护阈值。当前 BASE604800、KEEP475200，短测中即使 P 已过期，
未读对象也可能仍高于 KEEP。保护桶人口不能解释成“仍处于新写 P 窗口的对象／字节”。

## 预先冻结的真实对照

| 项目 | 固定设置 |
|---|---|
| 配置 | legacy；lifetime P180／P60／P15 |
| 顺序 | 正序四场；反序四场，各 900 秒，合计两小时测量 |
| 资格 | 四档各独立 fresh 9 PUT；零 GET／业务请求，不进收益分母 |
| 容量／压力 | 12 GiB，三个 guest 逻辑盘；class 前台压力，后台与水位关闭 |
| RAM／coalescer | 均 OFF；write-around、disk ACK、buffered |
| 负载 | 原 seed、预填 12288、每秒 64 对象；4096／1048577 字节 |
| slot 几何 | 实际默认 granularity 1 MiB；上述 payload 分别占 1／2 MiB slot，12 GiB 是 slot 容量而非 payload 容量 |
| 业务 | 热点每 5 秒，8-block 延迟链；45／185／600 秒首次复用，due-first |
| 评分其余项 | BASE604800、BONUS302400、M2、BOOST1209600、SLOW4、KEEP475200、B64/G400000 |
| 路由 | 三条固定服务路径、weights10，同一完整 namespace/key/generation map |

**P 不只控制新写保护，也影响首次早读奖励截止和读窗口统计。**
45 秒首次读取在 P180/P60 中满足 early，在 P15 中不满足；因此 P15 不是纯新写保护消融。
600 秒队列在 900 秒窗口尾部会截尾，必须比较完整 planned/completed/censored 身份，
不能挑命中交集或把窗口内收益当作全部计划的无条件命中率。

不依据结果修改参数、选择有利 seed、换分母或改变生产默认。
每场 fresh → 归档 → 独立原账／路由／CRC 审查 → 身份受限清理 → 下一场；失败即停。

## 实测结果与解释

4 场资格共 36 ACK／147456 字节，零 GET／业务请求；另计、不进入下表。
8 场各 900 秒，累计两小时测量；串行管线含初始化、归档、审计和清理为 8120.082 秒，
约两小时十五分钟，不是单服务连续两小时老化。12 个 fresh 实例、36 个 clean V3 CRC、
36 次目录生命周期清理；全 12 归档共 1001 个普通文件经独立逐项 SHA 校验。

每场 planned3240＝completed2410＋censored830，failed／not-attempted 均零。
6 组策略对照和 4 组同参数反序对照的完整 planned／各终态身份都相同，不取命中交集。
每场窗口内 target361120 tokens；全八场 eligible2888960，另有截尾 target1062400 tokens，
不能把窗口内比例称为全部计划的无条件复用率。

| 场次 | 连续前缀 tokens／target | token复用 | 完整前缀／2410 | 回填 ACK | 回填逻辑 payload B |
|---|---:|---:|---:|---:|---:|
| ab-legacy | 76968/361120 | 21.314% | 549/2410 | 13271 | 7800229112 |
| ab-p180 | 41456/361120 | 11.480% | 183/2410 | 14893 | 8841953495 |
| ab-p60 | 41648/361120 | 11.533% | 182/2410 | 14880 | 8838766804 |
| ab-p15 | 76968/361120 | 21.314% | 549/2410 | 13271 | 7800229112 |
| ba-p15 | 76968/361120 | 21.314% | 549/2410 | 13271 | 7800229112 |
| ba-p60 | 41656/361120 | 11.535% | 181/2410 | 14879 | 8838762708 |
| ba-p180 | 41696/361120 | 11.546% | 183/2410 | 14881 | 8835637457 |
| ba-legacy | 76968/361120 | 21.314% | 549/2410 | 13271 | 7800229112 |

这些是连续前缀代理，不是单 KV hit ratio、推理采用或 TTFT。全八场 native GET49482＝
33127 hit＋16355 miss；PUT671721 ACK／360832879408 逻辑字节，error／unknown 均零。
业务总 completed19280、可用 prefix474328 tokens、完整前缀2925，
回填112617 ACK／66556036912 逻辑字节。回填 ACK 可包含 kept-existing，不等于实际新增写入或 NAND 写放大。

### 已确认的机制，以及仍不能直接证明的部分

1. **受控真实 selector 证明评分取舍存在。** 固定热点在 180／190 秒成功读取、
   新未读对象在 200 秒写入、观察时间300秒：热点 score1209490；P180 的新对象1814375，
   实际 victim 是热点。P60／P15 时新对象分别604745／604712，实际 victim 改为新未读对象。
   相同真实选择器还通过 pin 跳过和持久化失败不计成功淘汰的回归。

2. **真实回放确认热点反复成为前缀断点。** 每场 hot-long180次：P180／P60 均180次有首 miss，
   都曾成功读过该首断点对象；重复首断点分别177／178次。P15 与 legacy 则180次全前缀、零回填。
   P180 两序首 miss 各176次落在1048577字节对象、4次在4096字节对象；P60各180次都在大对象。
   这不是“全部在第0位置丢失”，实际主要在位置1／3；第一次 miss 后 suffix 没有额外探测。

3. **尺寸档压力尺度支持解释，但不是驻留保证。** 八场末态 class 几何完全相同：
   小类9GiB／9216个1MiB slot，大类3GiB／1536个2MiB slot，两类 free slots 均零。
   仅按每秒32个大对象新到达估算，1536/32≈48秒；未计回填、分盘不均和过程变化，
   不能用总12GiB推导大对象复用窗口。P60与P180都超过这个简化压力尺度，P15较短。
   这与大对象热点断点消失的观察一致，不能冒充每个真实 victim 的分值和选择原因。

4. **没有换回长延迟整体优势。** 所有8场的600秒 eligible可用前缀均零，185秒完整链均零。
   P15只是恢复本轮 legacy 水平；P180／P60有局部185秒部分 token 差异，也不足以抵偿热点损失。

因此当前证据支持优先讨论“新写优先级持续时间与尺寸档容量周转不匹配”，而不是先重写评分公式。
但 P 同时改变 early-read cutoff／读窗口，真实服务没有逐 victim 状态日志；
这轮仍不是纯 BOOST 因果实验，也不是“P15普适最佳”的证明。
每种 P 的 recent_logical_ack_*使用各自长度的观察窗（legacy180秒），不能跨 P 把该字段下降解释成负载下降。

### 后续边界

不据此修改生产默认。若继续，建议先讨论各尺寸档容量／到达率／复用间隔与保护窗口的匹配，
再预注册不同负载验证；不要自动追加参数扫描、增加整链元数据或宣称生产放行。
本轮仅一个 seed、12GiB、RAM/coalescer OFF、class前台压力／write-around／diskACK。
完整 MR、目标规模成本、代表性业务权重、旧版本基线、正式 A/B 验收仍开放；
24GiB延期，GPU／真实引擎／TTFT按用户要求排除。

本轮原始及派生收据：`ablation-summary.json/.md`、`first-break-size-summary.json`、
`reviewer/all12-raw-independent-review.json`、`reviewer/business-geometry-independent-review.json`。
离线作者汇总绑定1057个输入，原账独审独立重算全部断点细节；不把原始失败记录改为成功。

## 新增代码用途

- `deploy/validation/prefix_attribution.py`：纯离线严格 ledger 校验及首断点／回填分析。
- `test/python/test_prefix_attribution.py`：真实 fake-backend ledger，覆盖全命中、缺失、
  重复断点、未知／篡改拒绝、窗口类型、输入不变、CLI 不覆盖输出。
- `deploy/validation/run_fixed_route_case.py`：可选 `--protect-sec 15|60|180`，仅 lifetime；
  默认未指定保持原行为，实际环境和启动输出必须与冻结输入一致。
- `test/python/test_fixed_route_case.py`：覆盖参数、实际子进程环境传递、冻结字段和启动拒绝。
- `test/cache/slab_lifetime_attribution_test.cc`：受控实际 selector、pin、持久化失败及早读边界。
- `CMakeLists.txt`：收集新增 Python 入口；C++ 按既有 glob 收集。

## 如何测试及离线复算

```bash
cmake --build build-test -j2
ctest --test-dir build-test --no-tests=error --output-on-failure \
  -R '^(SlabLifetimeAttribution\.|python_prefix_attribution$|python_fixed_route_case$)'
```

原始计划和 report 必须来自同一场，输出文件须不存在：

```bash
python3 deploy/validation/prefix_attribution.py \
  --plan /absolute/case/plan.json --report /absolute/case/client/report.json \
  --window-sec 180 --output /absolute/new-attribution.json
```

这条命令不连接服务，不读取 SMART，不添加任何 GET，也不修改原账。
`window-sec` 仅是 ACK 流量统计窗口，不能代替真实服务所选 P。

本轮初始及最终构建／相关回归：HOST `build-test`（RDMA/uring OFF）746 项、
guest `/opt/dfkv-build`（Debug/RDMA/uring ON）749 项 CTest 均通过，零失败／错误／跳过。
其中含上述四个 allocator 测试及 Python attribution 入口；不是全仓 CTest，
本轮未重新执行 sanitizer 或物理 HCA 测试。guest 复用经 SHA、配置和编译器核实的
正常关闭 root 构建缓存，再覆盖本轮冻结源码构建，不冒充全量 fresh 编译。

初始及最终回归均使用以下选中范围：

```bash
ctest --test-dir build-test --no-tests=error --output-on-failure \
  -R '^(python_disk_route_probe|python_fixed_route_|python_matrix_resources|python_runtime_|python_resource_staircase|python_boundary|python_prefix_|SlabLifetime|SlabAllocator|DiskLifetime|DiskSlab|SharedLifetimeClockTest|DiskGroupTest|DiskEviction|RamTier|ReadCoalescer|LifetimeSuccessReadTest)'
```

新增 C++ 文件显式 LLVM17.0.6 `clang-format --style=file --dry-run --Werror`、
`clang-tidy -p build-test test/cache/slab_lifetime_attribution_test.cc` 均退出 0；
既有非用户头告警与 NOLINT 抑制单列在 `tests/clang-tidy.log`，不等于完整风格规则由 CI 强制。

## 安全与执行位置

仅使用 HOST `/mnt/disk2`；guest `/data/disk1` 等名称不代表 HOST disk1。
HOST disk1 禁压、禁 SMART；HOST disk3 不压；不启动任何旧／失败 VM。
24 GiB 延后；GPU、真实推理引擎和 TTFT 排除。

证据指针：`.omx/evidence/eviction-attribution-current-path.txt`。
当前证据根：
`/home/server/work/DingoCache.omx-worktrees/launch-feat-wip-evict-v1/.omx/evidence/eviction-attribution/20261129T012522Z-182b4d4-r2`。
新独立 backing 和原账：
`/mnt/disk2/dfkv-validation/eviction-attribution-20261129T012522Z-182b4d4-r2`。
失败首实例保留在相同路径去掉 `-r2` 后缀的位置，不能作为成功对照样本。
不得将删除 guest 缓存目录等同于释放 raw backing 已分配空间。

## 最终回归与留存

最终 HOST746 条（122.63秒）／guest749 条相关 CTest 均零失败／错误／跳过，三份真实二进制
与测量冻结值一致；376 个源文件与 tar／当前树一致。HOST 最终 JUnit 的相对路径由 CTest
解析在 build 目录下，已按相同 SHA 收集到 `tests/final-host-ctest.xml`，
`tests/final-host-xml-collection.json`记录原始位置，不把收集操作冒充重新执行。
HOST 初始测试在失败首实例准备期运行，r2沿用同源初始证据；r2 guest 和最终两侧均实际重跑。

正常终局：三个 guest 数据文件系统同步并正常卸载，一次普通 poweroff；
console Power down、四个精确进程不存在／FD0，guard90557 实际 exit0／reaped。
没有强停 fallback、告警、旧实例重启或镜像删除。925 份仅 nvme2 温度观察最高42°C，
最大间隔10.654秒，critical warning／新增内核错误均零。

新 R 的六个 backing 资产分配31087087616字节；完整树独立 inode 分配31739576320字节
（约29.56GiB），保留在上述 `/mnt/disk2/dfkv-validation/eviction-attribution-…-r2`。
这是本轮 R 留存量，不含旧正常实例、失败首实例及其他历史实验。
不删除 `/mnt/disk2` 根或其他任务文件；后续清理必须按精确目录、停机与所有权证据执行。

本轮没有提交／推送。除新增测试、验证器和说明外，生产策略、默认值、接口和磁盘格式未改。
