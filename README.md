# 行情接入与分发系统（Market Data Feed System）

面向低延迟交易链路的行情基础设施：从多源行情接入、协议解码与归一化，到订单簿/聚合加工，再通过共享内存、UDP 组播和 TCP 可靠通道分发，并配套异步落盘、热缓存、快照恢复、回放、指标与告警。

代码按 `ingest / preprocess / distribution / storage / control` 分为五层；`apps/` 只负责把各层组装成可执行程序，并提供验收与压测入口；`tests/` 覆盖功能测试、协议 golden（固定样本回归）、传输测试和架构门禁。

## 1. 架构总览

```
上游行情源                    五层业务
┌────────────────┐   ┌──────────┐   ┌────────────┐   ┌──────────────┐   ┌──────────────────┐
│ CTP / OpenCTP  │   │          │   │            │   │              │   │ 共享内存 SPSC     │
│ XTP            │──▶│ ingest   │──▶│ preprocess │──▶│ distribution │──▶│ UDP 组播          │
│ ITCH / FIX     │   │ 接入层    │   │ 预处理层    │   │ 分发层        │   │ TCP 可靠通道       │
│ CME / NYSE     │   │          │   │            │   │              │   │ 外部通道（契约）    │
└────────────────┘   └────┬─────┘   └────────────┘   └──────────────┘   └──────────────────┘
                          │                                              │
                          ▼                                              ▼
                    ┌─────────────────────────────────────────────────────────────────────────┐
                    │ storage：journal / mmap journal / hot_cache / snapshot / recovery / 回放 │
                    │ control：配置与 ACL、指标(P50/P99/P999)、分级告警、审计                      │
                    └─────────────────────────────────────────────────────────────────────────┘        
```

数据流：

1. **接入层**把线路报文或厂商回调转换为统一的 `MarketEvent`，同时可原样留存原始报文。
2. **预处理层**做校验、去重、乱序重排/缺口检测、多源分歧检测，并维护 L2 订单簿、K 线/VWAP、交易状态。
3. **分发层**单生产者扇出到每个消费者独立的 SPSC 队列；路由按合约/事件类型/数据源做 O(1) 位图匹配；通道之间物理隔离。
4. **存储层**异步写 journal、维护热缓存、生成/加载快照，支持确定性回放与断点恢复。
5. **管控层**提供配置与 ACL 热更新、分段延迟与资源指标、六类告警及审计。

### 术语说明

| 名词 | 含义 |
| --- | --- |
| `journal` | 单文件、归一化事件追加日志（`AsyncJournal`）：32 字节文件头 + CRC 记录，后台线程批量写盘；`flush` 只把数据交给内核，`checkpoint` 才 `fsync`；支持尾部修复、快照、回放。 |
| `mmap journal` | 文件-backed 的共享内存分段日志（`SegmentJournalWriter/Reader`）：`mmap(MAP_SHARED)` 映射固定大小段（默认 16 MiB，最小 2 MiB），64 字节帧头 + 每帧 CRC32，release/acquire 发布写偏移，后台预映射下一段；用于原始报文和归一化流的高吞吐落盘/跨进程读取。 |
| `hot_cache` | 进程内固定容量热缓存（`HotCache`）：按合约保存最新 Quote/Trade/OrderBook，支持时间窗口、容量驱逐、序号/时间/合约区间读取和慢消费者 catch-up；不落盘。 |
| `snapshot` | 某时刻的恢复点：`last_local_sequence` + 每合约最新 Quote；由 journal `write_snapshot` 原子替换生成，重启时加载以减少回放量。 |
| `recovery` | 恢复流程：扫描/修复 journal 尾部、校验 CRC 与序号；`RecoveryPlanner` 决定从 snapshot 还是指定 sequence 开始，`RecoveryReader` 重放增量并校验规范化哈希。 |
| `回放` | 按 `local_sequence` 或 snapshot 起点重放 journal 中的归一化事件，用于回测、对账、实时/回放一致性校验；不重新解码原始报文。 |

**journal 与 mmap journal 的区别**

- `journal` 面向“归一化事件 + 恢复/回放”：单文件、异步批量写、只在 checkpoint 做 fsync，内置 snapshot/recovery/replay。
- `mmap journal` 面向“低延迟原始/归一化留存 + 跨进程读取”：分段文件、单写者热路径无锁无分配无系统调用、读者直接 mmap、每帧 CRC、后台预映射下一段；本身不负责 snapshot/recovery。
- 二者互补：`mmap journal` 负责接入热路径的原始报文和归一化流留存，`journal` 负责归一化事件日志与断点恢复/回放。

### 协议 golden 是什么

`golden` 是协议回归测试里的“标准答案”机制：预先准备一段固定的报文字节，同时写明期望解码出的字段值；测试用解码器解析字节后逐字段比对，任何字段不一致就失败。它锁定协议字段的含义、长度、偏移、序号、价格/数量等解析结果，防止改代码时悄悄改变语义。

本项目的例子：

- `tests/public_protocol_tests.cpp` 构造 NYSE Arca XDP 的 100/101/102/103/220 报文，断言消息类型、长度、序号、价格、数量、偏移等字段。
- `tests/itch_tests.cpp` 的 `check_golden()` 对 ITCH 5.0 各消息类型逐字段断言，如 `stock_locate`、`tracking_number`、时间戳和类型专属字段。

配套的“反例”验证非法长度、非法字段或非法数量会被拒绝：golden 保证“正确输入解析正确”，反例保证“错误输入不会误解析”。如果协议规范确实升级，需要同步更新 golden 样本和期望值，并 review 这些变更。

### 关键设计

- **热路径零锁、零动态分配、零系统调用**：分发主线程单线程忙轮询，队列满时覆盖最旧数据并计数，不阻塞生产者。
- **每消费者独立有界 SPSC**：慢消费者只影响自己的队列，通过覆盖/缺口计数暴露，不拖垮其他消费者。
- **固定容量与预分配**：`MessageStore` 槽位、SPSC 环、热缓存、日志队列均启动时分配。
- **O(1) 路由**：以合约内部 ID 为下标直接寻址，订阅者用 64 位位图表示；动态订阅通过双缓冲 `HotRouteTable` 原子切换。
- **统一事件模型**：`MarketEvent` 为 trivially-copyable POD，价格/数量用整数加 scale 表示，避免浮点误差；消息携带交易所时间、接收时间、预处理时间、分发时间、消费时间五类时间戳。
- **收包时间戳分层**：分发层 TCP 与 UDP 组播接收均启用 `SO_TIMESTAMPNS`，把内核软件收包时间写入 `receive_time_ns`；网卡硬件时间戳与跨机 PTP 仍未接入，不能冒充 Wire-to-Process。
- **可靠性分层（下游）**：分发层 UDP 组播带 epoch/stream/sequence/CRC、乱序窗口、去重与缺口请求；TCP 可靠侧通道提供 ACK/NACK/重传/快照恢复。这些机制作用于本系统发出的行情流，面向下游消费者。
- **可靠性分层（上游）**：接入层按 `source_id + session_id + source_sequence` 做窗口内重排、重复过滤和缺口/ARQ 描述，与传输协议无关；主备双源按流水位线切换。当前上游为 TCP/文件接入，暂无 UDP 组播行情源。
- **旁路异步**：journal、原始报文落盘、指标聚合、告警回调都在后台线程执行，不侵入热路径。
- **mmap 分段落盘**：原始报文按 `(source, instrument)`、归一化行情按全局有序流写入 kungfu 风格 mmap 分段（默认 16 MiB、最小 2 MiB）；段头/帧头 CRC、release/acquire 发布，后台线程提前 mmap 下一段，切换只交换已映射指针。

## 2. 目录与实现映射

### 2.1 公共契约与构建

| 文件 | 职责 |
| --- | --- |
| `include/market/event.h` | 跨层统一事件 `MarketEvent`（POD）、协议/事件类型/连续性/会话状态/订单动作等枚举，编译期校验可平凡拷贝 |
| `include/market/spsc_queue.h` | 通用有界 SPSC 环形队列，读写指针缓存行对齐，供接入回调队列与旧版分发器使用 |
| `include/market/mmap_journal.h` | 跨进程/跨项目共享的 mmap 分段 journal 契约：段头、64 字节帧头、CRC32、`PreOpen/Normal/Sealed` 状态与读写 API；下游消费者可直接复用 |
| `include/market/ingest/callback_queue.h` | 接入回调到业务线程的有界队列，记录丢弃数 |
| `include/market/preprocess/preprocess.h` | 预处理层聚合头文件 |
| `CMakeLists.txt` | 五层静态库 `md_core`、可选 `md_fix`/`md_wt`/`md_shm`、测试与压测可执行文件 |
| `bootstrap_deps.sh` | 下载并解包 Boost/ fmt / spdlog 到 `build/deps/sysroot` |

### 2.2 接入层 `src/ingest`

| 文件 | 职责 |
| --- | --- |
| `adapter.cpp` | `AdapterRegistry`：登记 12 种协议描述符与工厂（custom/ctp/openctp/xtp/itch/fix/cme-mdp/nyse-arca/femas/esunny/websocket/http），是新增行情源的插件入口 |
| `custom_protocol.cpp` | 私有 MDKF v1 线协议：36 字节头 + CRC32，心跳/成交/快照三类帧；编码、增量解码、重复与缺口识别；支持注册 wire bytes 回调用于原始字节落盘 |
| `custom_tcp.cpp` | TCP 服务端/客户端传输，长度分帧、epoll 等待、`SO_TIMESTAMPNS` 内核收包时间戳、断线状态 |
| `public_protocols.cpp` | 公开规范有界解码：CME MDP3（SBE 心跳子集）与 NYSE Arca XDP v1.16b（100/101/102/103/220），含固定样本 golden 与非法输入反例 |
| `itch.cpp` | NASDAQ ITCH 5.0 全消息解码与文件扫描，保留 `record_offset`/`record_index` |
| `fix.cpp` | 基于 QuickFIX 的 FIX 4.4 解码与字段映射，处理 PossDup、序号与未知消息 |
| `instrument_registry.cpp` | 交易所+代码到数值 ID 的注册表，维护价格/数量精度；WonderTrader 时间转 epoch ns |
| `source_manager.cpp` | 主备双源管理：心跳超时、重连退避、自动切换、按流水位线拒绝重复/旧主源事件 |
| `raw_recorder.cpp` | 原始报文/厂商回调数据的异步落盘与读回，区分 `WireBytes` 与 `NativeCallback` |
| `raw_segment_sink.cpp` | 原始报文按 `(source, instrument)` 路由到 mmap 分段流；预注册 instrument 后热路径只做查表、memcpy 与 release 发布 |
| `wts_bridge.cpp` | WonderTrader `IParserSpi` 回调桥接，把 tick/委托/委托队列/成交投影为 `MarketEvent` |
| `wt_live.cpp` | CTP / OpenCTP / XTP 在线适配器，按配置动态加载厂商模块，支持 dry-run、原始报文 journal 与 per-instrument mmap 原始段 |

当前上游传输形态：CTP/OpenCTP 经 WonderTrader 以 TCP 接入（`ParserCTP` 调用 `CreateFtdcMdApi(path, false, false)`，未开启 UDP/组播）；XTP 支持 TCP 或 UDP 单播（默认 TCP）；FIX 走 QuickFIX TCP；ITCH 为文件顺序扫描；CME MDP / NYSE Arca 目前只有报文解码器，没有实时 socket feed。**上游暂无 UDP 组播行情源**；UDP 组播的乱序重排、去重和缺口请求位于分发层（见 2.4），面向下游消费者。

### 2.3 预处理层 `src/preprocess`

| 文件 | 职责 |
| --- | --- |
| `core.cpp` | `Validator`（价格/数量/深度/方向/序号/时间/合约/交叉盘口）、`EventNormalizer`、`SequenceReorder`（乱序缓存、缺口、ARQ 请求）、`DivergenceDetector`（多源字段分歧）、`Preprocessor` 编排 |
| `book.cpp` | L2 订单簿：快照 + 增量、固定档位、活动订单表；重复/未知订单、溢出、非法价格数量等错误码 |
| `aggregate.cpp` | 多周期 K 线（`[start,end)`，空周期跳过）与累计 VWAP；turnover 用 128 位整数累加并暴露余数 |
| `trading_state.cpp` | 交易时段窗口、交易/停牌/闭市阶段、涨跌停状态与可交易标志 |

### 2.4 分发层 `src/distribution`

| 文件 | 职责 |
| --- | --- |
| `message_store.cpp` | 预分配消息槽 + `MessageDescriptor`（sequence/generation/offset），发布、校验、读取；代际校验拒绝被覆盖的旧消息 |
| `overwrite_spsc.cpp` | 每消费者独立的有界 SPSC，满时覆盖最旧项，统计 overrun/gap/skipped |
| `dispatcher.cpp` | 单生产者扇出：路由匹配、逐消费者入队、消费水位线、批量消费与统计 |
| `route_table.cpp` | `RouteTable` 按合约/事件类型/数据源做位图路由；`HotRouteTable` 双缓冲 + epoch 公告实现无锁热更新 |
| `timestamp.cpp` | RDTSC/RDTSCP 检测与不变量 TSC 校准，`TimestampSource::now_ns()` |
| `runtime_tuning.cpp` | 线程绑核、`SCHED_FIFO`、`mlockall`、大页映射 |
| `shm_channel.cpp` | POSIX 共享内存环形通道，写入/读取、版本校验、overrun 与 torn slot 检测 |
| `multicast_channel.cpp` | UDP 组播发布/订阅：epoch/stream/sequence/CRC 头、乱序窗口重排、去重、缺口请求与统计；订阅端启用 `SO_TIMESTAMPNS`，事件 `receive_time_ns` 由内核软件收包时间填充 |
| `reliable_channel.cpp` | TCP 可靠侧通道：Event/Ack/Retransmit/SnapshotRequest/Snapshot 消息、长度与 CRC 帧、重传与快照恢复状态机 |
| `external_channel.cpp` | WebSocket/Kafka/RabbitMQ 的外部传输契约与内存 mock；不内置真实客户端 |
| `legacy_dispatcher.cpp` | 旧版订阅者分发器（独立 SPSC、慢消费者断开/丢弃策略），保留兼容与对照 |
| `shm_publisher.cpp` | 可选 Project3 共享内存发布器，仅发布归一化 Quote/Trade（默认不编译） |

### 2.5 存储层 `src/storage`

| 文件 | 职责 |
| --- | --- |
| `journal.cpp` | 带版本与 CRC 的记录日志、异步批量写、checkpoint `fsync`、尾部截断/损坏恢复报告、顺序回放 |
| `mmap_journal.cpp` | kungfu 风格 mmap 分段 journal：固定段大小、段头/帧头 CRC、release/acquire 发布、后台预加载下一段、跨段顺序读取 |
| `hot_cache.cpp` | 固定容量热缓存：按合约保留最新报价/成交/盘口，时间保留窗口、容量驱逐、区间读取与追赶 |
| `recovery.cpp` | 归一化哈希与字段比对、`ReplayRequest`、`RecoveryPlanner`（快照 + 增量）、`RecoveryReader` 恢复读取 |
| `external_store.cpp` | ClickHouse / DolphinDB 类外部存储的 HTTP 传输抽象与查询/写入契约，不隐式建立网络连接 |

### 2.6 管控层 `src/control`

| 文件 | 职责 |
| --- | --- |
| `control_plane.cpp` | 配置代际、订阅/路由/ACL/队列参数/告警阈值，双缓冲 `ConfigView` 原子切换，暂停源/消费者，审计环形日志 |
| `metrics.cpp` | 原子计数器与延迟直方图（P50/P99/P999/max），接入/分发/投递/端到端四段延迟，按源/消费者统计，`ProcSelfSampler` 采集 CPU、RSS、上下文切换 |
| `alerts.cpp` | 断线、丢包、延迟、资源、分歧、overrun 六类告警，阈值触发/恢复事件、异步回调与暂停动作 |

### 2.7 应用与测试

| 文件 | 职责 |
| --- | --- |
| `apps/md_acceptance.cpp` | 端到端验收场景：内部/SHM 延迟、分段延迟、峰值吞吐、消费者扩展、30 分钟抖动、1 小时稳态、3 倍风暴、慢消费者、热更新、主备切换、异常流量、回放一致性、资源短测、全字段一致性，输出 JSON |
| `apps/benchmark.cpp` | 微基准：`custom_decode`、`custom_tcp_one_consumer`、`custom_tcp_journal`、`dispatcher_three_fast_one_slow`、`journal_replay` |
| `apps/itch_scan.cpp` | ITCH 文件全量顺序扫描 |
| `apps/itch_journal.cpp` | 读取真实 ITCH 文件，按真实顺序写原始 wire 段与归一化 mmap journal，供 `md_inspect` 验证 |
| `apps/itch_reference_scan.cpp` | 可选 CppTrader 参考对照扫描（`MD_BUILD_REFERENCE`） |
| `apps/md_inspect.cpp` | 二进制读取工具：列出 mmap 分段、读取原始报文帧（ITCH/Custom wire、native-callback）与归一化 `MarketEvent`，默认输出人类可读文本，`--json` 输出 JSONL |
| `apps/wt_live_check.cpp` + `apps/wt_live.cpp` | WonderTrader 在线适配器连通性/dry-run 检查；支持 mmap 原始段与归一化段配置 |
| `tests/*.cpp` | C++ 功能测试（默认注册 16 个，Project3 打开后增加 `shm_publisher_tests`）：SPSC、ITCH、公开协议 golden 回归、管线、热路径、五层功能、传输、存储、mmap journal、管控、FIX 会话、WT |
| `tests/architecture_layers.py` | 架构门禁：只允许五层目录、禁止反向跨层依赖、禁止热路径使用锁/哈希/条件变量、检查三方源码存在 |

## 3. 构建与测试

环境要求：Linux、CMake ≥ 3.24、C++20 编译器（GCC 14 / Clang 18 实测）、zlib 开发包、Python 3、Boost 1.83（由脚本准备；脚本使用 Ubuntu 24.04 的 `libboost1.83-*` 包名）。

QuickFIX 与 WonderTrader 以 submodule 方式引入，首次克隆需带递归参数；已克隆则初始化子模块：

```bash
git clone --recursive <repo-url>
# 或
git submodule update --init --recursive
```

子模块版本：

```text
third_party/quickfix     QuickFIX v1.16.0
third_party/wondertrader WonderTrader v0.9.9-slim
```

WonderTrader 使用 slim 仓库 `https://github.com/isaacjlwu/wondertrader-slim.git`，只包含本项目需要的 API/Includes/ParserCTP/ParserXTP/Share/FasterLibs 源码与 LICENSE；完整上游仓库约 860M，且 CTP 版本不匹配，因此不使用整仓。

从零构建并运行 Release 测试：

```bash
./bootstrap_deps.sh                    # 下载 Boost/fmt/spdlog 到 build/deps/sysroot
cmake -S . -B build/release -G Ninja -DCMAKE_BUILD_TYPE=Release
cmake --build build/release -j
ctest --test-dir build/release --output-on-failure
```

如果 `third_party/` 被删除或 submodule 未初始化，只需重新拉取，不需要手动拷贝依赖：

```bash
git submodule update --init --recursive
```

本次从 GitHub submodule 重新拉取后，Release 全量构建通过，17/17 CTest 通过（约 11s）。

构建选项：

| 选项 | 默认 | 说明 |
| --- | --- | --- |
| `MD_BUILD_QUICKFIX` | ON | 编译 submodule QuickFIX 与 `md_fix`（FIX 4.4） |
| `MD_BUILD_WONDERTRADER` | ON | 编译 submodule WonderTrader 适配层 `md_wt`/`md_wt_ctp_v4` |
| `MD_BUILD_REFERENCE` | OFF | CppTrader/CppCommon 参考对照，需外部源码与 ITCH 样本 |
| `MD_BUILD_PROJECT3_SHM` | OFF | Project3 共享内存发布器，需外部 `../project3_matching_backtest` |
| `MD_SANITIZER` | 空 | `address` / `undefined` / `thread` |
| `MD_*_MODULE` | 空 | 可选 CTP/OpenCTP/XTP 厂商 SO，注册 SDK dry-run 用例 |
| `MD_ITCH_SAMPLE` | 空 | 可选 ITCH 样本，注册 `itch_full_scan` |

默认配置注册 17 个 CTest。`test_report.md` 中的 23/23 还包含 `shm_publisher_tests`（Project3）、5 个厂商 SDK dry-run 和 ITCH 全扫，需要对应外部模块/样本才能复现。

### 3.1 原始报文与归一化行情的 mmap 分段落盘

实现：`include/market/mmap_journal.h` + `src/storage/mmap_journal.cpp`，写者/读者均直接 `mmap(MAP_SHARED)` 映射到指定目录文件；目录使用 `/dev/shm/...` 时即为共享内存。

| 项目 | 取值 |
| --- | --- |
| 默认段大小 | 16 MiB |
| 最小段大小 | 2 MiB |
| 原始报文文件名 | `raw_<source:04x>_<instrument:08x>_<segment:08x>.journal` |
| 归一化行情文件名 | `norm_<segment:08x>.journal` |
| 发布协议 | 段头 `write_offset`、帧头 `payload_bytes` release 发布，读者 acquire；每帧 CRC32 |
| 段状态 | `PreOpen → Normal → Sealed` |
| 预加载 | 首次写入后后台 `std::async` 提前 `open/ftruncate/mmap` 下一段；切换只交换已映射指针 |

接入方式：

- WT / CTP / OpenCTP / XTP：`wt_live.cpp` 在厂商回调路径记录 `NativeCallback` 的 `MarketEvent`，按 `(source, instrument)` 写入 mmap 原始段；SDK 不提供线路字节，不冒充 `WireBytes`。
- Custom TCP：`CustomDecoder::set_wire_bytes_callback()` 提供完整 wire frame 字节，可直接交给 `RawSegmentSink::record_wire()` 落盘。
- 归一化行情：`apps/wt_live.cpp` 在 `local_sequence` 分配后写入单一全局有序 `norm_*.journal`，供下游消费者顺序读取。

WT live 配置示例：

```ini
[storage]
mmap_dir=/dev/shm/md_norm
mmap_segment_mb=16
mmap_preload=true

[parser]
type=ctp
raw_mmap_dir=/dev/shm/md_raw
raw_segment_mb=16
```

### 3.2 二进制读取工具与真实 ITCH 实测结果

真实数据来源：`12302019.NASDAQ_ITCH50`（NASDAQ ITCH 5.0，2019-12-30）。`itch_journal` 从第 244080 条消息开始读取 20 条，按 ITCH 文件中的真实消息顺序写入 `/dev/shm` 下的原始 wire 段和归一化段（tmpfs 共享内存）；`md_inspect` 直接读取这两类 mmap 文件。没有手工构造行情。

先编译并落盘：

```bash
cmake --build build/release --target itch_journal md_inspect -j
./build/release/itch_journal <itch-file> /dev/shm/md_readme_demo 244080 20
```

实际输出：

```json
{"ok":true,"messages":20,"events":20,"errors":0,"raw_dir":"/dev/shm/md_readme_demo/raw","norm_dir":"/dev/shm/md_readme_demo/norm"}
```

读取命令：

```bash
# 列出原始段（含段序号、状态、帧数、字节数）
./build/release/md_inspect list --dir /dev/shm/md_readme_demo/raw --kind raw

# 读取原始报文：先输出 payload 的 hex/ASCII，再解码 ITCH；--hex 输出完整 payload
./build/release/md_inspect raw --dir /dev/shm/md_readme_demo/raw --instrument 1 --limit 5

# 列出归一化段
./build/release/md_inspect list --dir /dev/shm/md_readme_demo/norm --kind norm

# 读取归一化行情
./build/release/md_inspect norm --dir /dev/shm/md_readme_demo/norm --limit 6

# 机器可读输出
./build/release/md_inspect norm --dir /dev/shm/md_readme_demo/norm --limit 6 --json
```

字段速查：

| 字段 | 含义 |
| --- | --- |
| `stream_seq` | 段内帧序号，按写入顺序递增 |
| `capture` | `wire` 原始线路字节；`native-callback` 厂商回调事件；`normalized` 归一化流 |
| `protocol` | `custom` / `ctp` / `openctp` / `xtp` / `itch` / `fix` 等 |
| `source` / `instrument` | 数据源 ID / 合约 ID |
| `source_seq` | 上游行情源序号 |
| `local_seq` | 本系统归一化后的全局递增序号 |
| `exchange_ns` / `receive_ns` | 交易所时间戳 / 本机收包时间戳；`-` 表示不可用 |
| `bytes` | 当前帧 payload 字节数；raw wire 帧为原始字节长度，normalized 帧为 `MarketEvent` 大小 |
| `session` / `continuity` | 会话状态 / 连续性约束（`strict`、`heartbeat` 等） |
| `flags` / `channel` | 事件标志位 / 通道 ID |
| `depth` | 盘口档数 |
| `ASK n p x q` / `BID n p x q` | 第 n 档卖价/买价 `p` 与数量 `q` |
| `prices` / `stats` / `trade` / `order` | 解码后的价格、统计、成交、订单字段 |

实际执行结果：

```text
$ ./build/release/md_inspect list --dir /dev/shm/md_readme_demo/raw --kind raw
FILE                                          STREAM SOURCE  INSTRUMENT  SEGMENT  STATUS   FRAMES   BYTES
raw_0001_00000000_00000001.journal            raw    1       0           1        sealed   0        16777216
raw_0001_00000001_00000001.journal            raw    1       1           1        sealed   20       16777216
raw_0001_00000001_00000002.journal            raw    1       1           2        preopen  0        16777216
```

解读：

- 20 条真实 ITCH 消息写入 `raw_0001_00000001_00000001.journal`，`FRAMES=20`；`segment=2` 是后台提前 mmap 的下一段，`preopen` 表示已映射但尚未写入。
- 原始流按 `source=1`、`instrument=1` 组织，是因为这批 ITCH 消息覆盖大量股票；真实股票代码和 `stock_locate` 保留在 payload 与归一化事件里，不靠段头区分。
- `instrument=0` 是未注册合约的 fallback 段；本次没有数据落到它，所以 `FRAMES=0`。
- `BYTES=16777216` 是默认 16 MiB 段容量，不是当前实际写入量。

```text
$ ./build/release/md_inspect raw --dir /dev/shm/md_readme_demo/raw --instrument 1 --limit 5
[1] raw stream_seq=1 capture=wire protocol=itch source=1 instrument=1 source_seq=244080 exchange_ns=14400887133605 receive_ns=0 bytes=38
    payload: hex=002441151500000d18f7c315a5000000000000bc3753000003e84e414b442020202000005014 ascii=".$A.................7S....NAKD    ..P."
    ITCH A len=36 stock="NAKD" locate=5397 tracking=0 timestamp_ns=14400887133605 known=yes
      price=20500 shares=1000 order_ref=48183 side=S
    Order source=1 instrument=5397 protocol=itch seq=-1 session=streaming continuity=strict
      time: exchange_ns=14400887133605 receive_ns=0 send_mono_ns=- preprocess_ns=- dispatch_ns=- consume_ns=-
      prices: last=0.0000
      order: action=add update=new side=sell price=2.0500 qty=1000 ref=48183 new_ref=0 bid_ref=0 ask_ref=0
      refs: tracking=0 locate=5397 state_code=0 entry_type=0
...
[5] raw stream_seq=5 capture=wire protocol=itch source=1 instrument=1 source_seq=244084 exchange_ns=14400900567218 receive_ns=0 bytes=46
    payload: hex=002c500acc00020d18f89010b20000000000000000420000000a4643454c20202020000033900000000000004584 ascii=".,P..................B....FCEL    ..3.......E."
    ITCH P len=44 stock="FCEL" locate=2764 tracking=2 timestamp_ns=14400900567218 known=yes
      price=13200 shares=10 match=17796 side=B
    Trade source=1 instrument=2764 protocol=itch seq=-1 session=streaming continuity=strict
      time: exchange_ns=14400900567218 receive_ns=0 send_mono_ns=- preprocess_ns=- dispatch_ns=- consume_ns=-
      prices: last=1.3200
      trade: price=1.3200 qty=10 side=buy
      refs: tracking=2 locate=2764 state_code=0 entry_type=0
```

解读（为便于阅读，省略 `[2]` 到 `[4]`）：

- `payload` 是工具实际从 mmap 段读到的 ITCH 原始帧，`bytes=38`/`46` 包含 2 字节长度前缀；`ascii` 列是同一段字节的可打印视图，能看到 `NAKD`、`FCEL`。
- `ITCH A` 是新增订单：`stock="NAKD"`、`price=20500`（按 10000 缩放为 2.0500）、`shares=1000`、`side=S`、`order_ref=48183`。
- `ITCH P` 是成交：`stock="FCEL"`、`price=13200`（1.3200）、`shares=10`、`match=17796`、`side=B`、`tracking=2`。
- `source_seq=244080/244084` 是 ITCH 文件中的真实记录序号；`exchange_ns` 是 ITCH 原始时间戳；`receive_ns=0` 是因为文件回放没有本机收包时间。
- 下面的 `Order` / `Trade` 是工具对同一份 payload 解码出的统一事件视图，和归一化流中的事件一一对应。

```text
$ ./build/release/md_inspect list --dir /dev/shm/md_readme_demo/norm --kind norm
FILE                                          STREAM SOURCE  INSTRUMENT  SEGMENT  STATUS   FRAMES   BYTES
norm_00000001.journal                         norm   -       -           1        sealed   20       16777216
norm_00000002.journal                         norm   -       -           2        preopen  0        16777216
```

解读：

- 归一化流是单一全局有序流，段头没有单一 `source/instrument`，所以显示 `-`。
- `FRAMES=20` 表示这一段包含 20 条 `MarketEvent`；`BYTES=16777216` 是 16 MiB 段容量，不是实际写入量。
- `segment=2` 同样是后台预映射的下一段。

```text
$ ./build/release/md_inspect norm --dir /dev/shm/md_readme_demo/norm --limit 6
[4] norm stream_seq=4 bytes=1008
    Order source=1 instrument=2764 protocol=itch local_seq=244083 seq=-1 session=streaming continuity=strict
      time: exchange_ns=14400900408803 receive_ns=0 send_mono_ns=- preprocess_ns=- dispatch_ns=- consume_ns=-
      prices: last=0.0000
      order: action=add update=new side=buy price=1.2700 qty=7500 ref=40462 new_ref=0 bid_ref=0 ask_ref=0
      refs: tracking=0 locate=2764 state_code=0 entry_type=0
[5] norm stream_seq=5 bytes=1008
    Trade source=1 instrument=2764 protocol=itch local_seq=244084 seq=-1 session=streaming continuity=strict
      time: exchange_ns=14400900567218 receive_ns=0 send_mono_ns=- preprocess_ns=- dispatch_ns=- consume_ns=-
      prices: last=1.3200
      trade: price=1.3200 qty=10 side=buy
      refs: tracking=2 locate=2764 state_code=0 entry_type=0
[6] norm stream_seq=6 bytes=1008
    Trade source=1 instrument=2764 protocol=itch local_seq=244085 seq=-1 session=streaming continuity=strict
      time: exchange_ns=14400900567218 receive_ns=0 send_mono_ns=- preprocess_ns=- dispatch_ns=- consume_ns=-
      prices: last=1.3400
      trade: price=1.3400 qty=10 side=buy
      refs: tracking=4 locate=2764 state_code=0 entry_type=0
```

解读：

- `bytes=1008` 是一条二进制 `MarketEvent` 结构的大小；工具直接按结构体读取，下面是从该二进制结果解码出的字段，不是从 JSON 反推。
- `local_seq=244083/244084/244085` 来自 ITCH 文件的真实记录序号；`seq=-1` 是因为 ITCH 文件源本身没有上游序号。
- `source=1` 由 `itch_journal` 标记为 NASDAQ；`instrument=2764` 是 `FCEL` 的 `stock_locate`，真实股票代码保留在原始 payload 中。
- 第 4 条是新增订单：`action=add`、`side=buy`、`price=1.2700`、`qty=7500`、`ref=40462`；第 5、6 条是真实成交：`price=1.3200/1.3400`、`qty=10`。
- 价格按 `price_scale=10000` 还原：原始整数 `12700` → `1.2700`、`13200` → `1.3200`；Order/Trade 事件不携带盘口，所以没有 `depth` 段。
- 这一段同时包含 Order 和 Trade；没有 Quote，是因为该 ITCH 样本范围内没有 NOII 消息。

默认文本会按 `price_scale` / `quantity_scale` / `amount_scale` 把整数还原为可读小数，并展开盘口档位；`--json` 保留原有 JSONL 字段（整数不缩放），便于脚本消费。`raw` 自动解码覆盖 ITCH wire 帧、Custom wire 帧与 WT/CTP/OpenCTP/XTP 的 native-callback `MarketEvent`；没有内置解码上下文的 wire 帧输出 hex + ASCII 摘要。真实 ITCH 文件不在公开仓库中，`<itch-file>` 替换为本地样本路径。

## 4. 核心指标现状

以下按行业通行的延迟、吞吐、可靠性、资源四个维度整理。除 4.1.1 的 `kernel_to_process` 在 **2026-12-11 重新复测 10 轮**外，其余数值来自 **2026-12-09 最终配置复测**（`powersave` + EPP `balance_performance` + C-state 开启 + SMT on + isolcpus/hugepages/memlock/perf），原始 JSON 见 `evidence/best_quick/all.json`。调频策略 A/B 证据在 `evidence/ab_2026-12-09/`；`performance` + EPP `performance` + 关 C-state 的 aggressive 配置和 SMT off/on 对照保留在 4.6 节，均已标记为未采用。

### 4.0 测试环境与性能相关设置

**硬件与系统**

| 项目 | 实测值 |
| --- | --- |
| 机器 | HP ZBook Studio 15 G8 移动工作站（笔记本，非机架服务器） |
| CPU | 11th Gen Intel Core i7-11800H @ 2.30GHz，8 核 16 线程（SMT 两种配置均测），单路 1 NUMA 节点 |
| 缓存 | L1d 384 KiB、L1i 256 KiB、L2 10 MiB、L3 24 MiB |
| 内存 | 31 GiB，swap 8 GiB（测试时已用 12 GiB） |
| 内核 | Linux 7.0.0-44-generic，x86_64，`PREEMPT_DYNAMIC` |
| 编译器 | GCC 14.3.0，C++20 |
| 构建 | Release，`-O3 -DNDEBUG`；警告开启 `-Wall -Wextra -Wpedantic -Wconversion -Wsign-conversion` |
| 网络 | 仅本机 loopback（TCP/UDP），无生产网卡与物理链路 |

**本轮实际生效的系统级调优（2026-12-09）**

| 设置 | 状态 | 实际配置 |
| --- | --- | --- |
| CPU 隔离（`isolcpus`） | **已开启** | GRUB 参数 `isolcpus=2-7,10-15 nohz_full=2-7,10-15 rcu_nocbs=2-7,10-15 irqaffinity=0-1`；重启后 `/proc/cmdline` 已确认 |
| CPU 绑核 | **已开启** | 基准传 `--cpu 2 --consumer-cpu 3`，生产/消费线程落在隔离核；最终配置下绑核与不绑核 p50 为 129.0 vs 128.1ns、p99 397 vs 394ns，基本持平 |
| 调频策略 | **powersave（实测最优）** | `scaling_governor=powersave`、EPP `balance_performance`、`no_turbo=0`；A/B 表明 `performance` + EPP `performance` 会让封装温度顶到 99°C、单核降到约 3.5GHz，已否决 |
| SMT | **on（推荐）** | 最终配置使用 SMT on；SMT off 仅在 aggressive 配置下测过，吞吐更高但抖动更差，见 4.6 |
| C-state | **开启（实测最优）** | A/B 中关闭 C-state 同样导致过热降频；最终保留 C-state，静置后封装温度 57–69°C |
| 大页内存 | **已启用** | `vm.nr_hugepages=1024`（2 MiB 页，共 2 GiB） |
| 内存锁定（`mlockall`） | **已启用** | `limits.d` 放开 memlock，基准带 `--mlock` 调用 `mlockall(MCL_CURRENT|MCL_FUTURE)`，无失败告警 |
| `perf` 权限 | **已放开** | `kernel.perf_event_paranoid=1`、`kernel.perf_event_mlock_kb=2048`；`perf stat` 可采集 cycles/instructions/L1d/LLC |
| 背景负载 | **限制在 housekeeping 核** | 桌面、IDE 等未绑定任务由 `isolcpus` 限制在 CPU 0-1 及 SMT 兄弟 8-9，不进入基准核；进程未关闭 |

**测量口径与热状态提醒**

- `jitter_30m` / `steady_1h` 是场景字段名；本轮按快速验收只跑 **60s / 60s**（JSON 中 `duration_seconds=60`），不能当作正式 30 分钟 / 1 小时结论。
- 热状态是这台笔记本的主导变量：`performance` + EPP `performance` + 关 C-state 时静置后 Package 仍 97–99°C、单核约 3.5GHz，`internal` p50 退化到约 185ns；最终 `powersave` + C-state 开启配置静置后 57–69°C、单核约 4.26–4.37GHz，`internal` p50 回到 126–145ns。详见 4.6。
- 结果为单机、单 NUMA、loopback 口径，不代表生产低延迟服务器的绝对水平。

状态说明：`✅ 达标` 表示本地实测满足工业参考；暂不支持表示未支持、未验证或实测未达标（括号内注明原因）。

### 4.1 延迟类

| 指标 | 参考标准 | 当前结果（最终配置，2026-12-09） | 状态 |
| --- | --- | --- | --- |
| 端到端延迟（Wire-to-Process） | FPGA <1μs；用户态 CPU 2~10μs | 仅有进程内口径：p50 713ns / p99 4,010ns / p999 16,383ns / max 177,135ns（p99/p999 为直方图桶上界）；分段场景起点仍是进程时间戳 | 暂不支持（无网卡硬件时间戳与跨机 PTP） |
| 内核软件收包时间戳 | 用于把 receive 起点前移到协议栈 | TCP 与 UDP 组播均已启用 `SO_TIMESTAMPNS`；`receive()` 返回 `kernel_time_ns`，组播订阅端提供 `last_receive_time_ns()`，测试校验时间戳落在发送前后 1ms 窗口内 | ✅ 已支持（软件口径） |
| 分段延迟 | 用于定位瓶颈 | 接入 15/16/57ns，分发 203/315/843ns，投递 490/3,788/16,383ns（P50/P99/P999），100 万样本零丢失零乱序 | ✅ 达标（本地口径） |
| 内部分发延迟分位值 | p50<200ns，p99<500ns，p999<1μs，max<5μs | 五轮 p50 129.5 ~ 145.1ns、p99 399.8 ~ 995.0ns、p999 555.3 ~ 1,735.4ns，max 19.2 ~ 45.1μs；第 1 轮 passed，第 2–5 轮 p99 超 500ns | 暂不支持（p99/p999 轮次未达标） |
| SHM 跨进程分发延迟 | p999 < 500ns | p50 355 ~ 371ns、p99 398 ~ 451ns，p999 887 ~ 1,660ns，max 22.2 ~ 165.4μs | 暂不支持（p999 未达标） |
| 延迟抖动（60s 快速版） | 标准差 <1μs | 标准差 756ns，最大 183.5μs，30,000,000 条 0 丢失 | ✅ 达标（60s；非正式 30 分钟） |

### 4.1.1 端到端延迟（Wire-to-Process）

定义：行情报文到达**网卡物理端口**（wire）到下游策略进程收到**标准化 `MarketEvent`** 的总耗时。

测量链路与当前可用时间戳：

| 阶段 | 时间戳 | 当前状态 |
| --- | --- | --- |
| 网卡物理端口 | NIC 硬件时间戳 / PTP | 未接入（blocked） |
| 内核协议栈收包 | `SO_TIMESTAMPNS`（`CLOCK_REALTIME`） | 已接入 TCP 与 UDP 组播 |
| 进程收到报文 | `receive_time_ns` | 已接入 |
| 解码/归一化/校验完成 | `preprocess_time_ns` | 已接入 |
| 进入分发器 | `dispatch_time_ns` | 已接入 |
| 下游读到事件 | `consume_time_ns` | 已接入 |

计算公式：

```text
wire_to_process   = consume_time_ns - nic_hardware_timestamp_ns   # 需要网卡硬件时间戳
kernel_to_process = consume_time_ns - kernel_receive_time_ns      # 当前可测的最近口径（软件时间戳）
in_process_e2e    = consume_time_ns - receive_time_ns             # 进程内端到端
```

实测数据（2026-12-11，两次独立进程各 5 轮，共 10 轮，展示逐轮范围）：

| 口径 | 场景 | 每轮有效样本 | P50 范围 | P99 范围 | P999 范围 |
| --- | --- | ---: | ---: | ---: | ---: |
| `kernel_to_process` | `custom_tcp_kernel_latency`：TCP 回环，100µs pacing，`SO_TIMESTAMPNS` | 20,000 | 30.274–54.889µs | 207.055–818.749µs | 467.835µs–2.629ms |
| `in_process_e2e` | `latency_breakdown`：进程内无网络，2026-12-09 结果 | 1,000,000 | 713ns | 4,010ns | 16,383ns |
| `wire_to_process` | 需要网卡硬件时间戳与 PTP | — | — | — | 未接入 |

`kernel_to_process` 包含 TCP 回环的内核收包、线程唤醒、解码、分发和下游消费，是软件收包链路的真实成本。本轮 10 轮共 200,000 个有效内核时间戳样本，两次运行均 `correctness=true`、错误列表为空；吞吐范围为 62,578.9–84,418.9 msg/s。原始结果见 `evidence/kernel_latency_20261211/run_1.json` 和 `run_2.json`。

本轮 P99/P999 明显高于 2026-12-09 的 54.2µs/77.5µs，因此不使用中位数或旧值替代，所有逐轮结果均保留。本轮只复测该场景，没有同步采集温度、频率、调度或缺页轨迹，不能据此作单点归因，也不能将两组数字直接解释为代码回归。

复现命令（独立执行两次，每次输出 5 轮）：

```bash
./build/release/md_benchmark --scenario custom_tcp_kernel_latency --build-mode Release
```

口径说明：

- 当前表格中的 713ns 是 `in_process_e2e`，不是 `wire_to_process`；
- TCP 与 UDP 组播的 `receive_time_ns` 可由 `SO_TIMESTAMPNS` 内核软件收包时间填充，起点比用户态 `recv` 更早，但仍在协议栈，不在网卡端口；
- 跨机测量必须先做 PTP 对时，否则两端时间戳不能直接相减。

### 4.1.2 分段延迟统计逻辑

事件在链路上依次打四个时间戳，统一使用 `CLOCK_REALTIME` 时基（`TimestampSource` 基于 `system_clock` 校准 TSC）：

| 分段 | 计算方式 | 含义 |
| --- | --- | --- |
| 接入 Ingest | `preprocess_time_ns - receive_time_ns` | 收包 → 解码、归一化、校验、订单簿更新 |
| 分发 Dispatch | `dispatch_time_ns - preprocess_time_ns` | 归一化完成 → 路由匹配、入队 |
| 投递 Delivery | `consume_time_ns - dispatch_time_ns` | 入队 → 下游读出并完成消息拷贝 |
| 端到端 EndToEnd | `consume_time_ns - receive_time_ns` | 进程内总耗时（不含网卡到内核） |

统计实现：

1. 消费线程取出事件后调用 `Metrics::record_latency_breakdown(ingest, dispatch, delivery, e2e)`，每段独立计数；负值（时间戳缺失或乱序）直接跳过，不污染样本。
2. 每段维护独立直方图：小于 4096ns 使用精确分桶，4096ns 及以上按 2 的幂分桶。
3. `Metrics::snapshot()` 输出每段 p50/p99/p999 和 max；p99/p999 报的是桶上界，max 是精确值。
4. `latency_breakdown` 验收场景预热 10 万条、采样 100 万条，要求四段样本数等于消息数、`stale=0`、`order_errors=0`、`preprocess_failures=0`。

代码位置：时间戳字段在 `include/market/event.h`，分段记录与快照在 `src/control/metrics.cpp`，场景在 `apps/md_acceptance.cpp` 的 `run_latency_breakdown()`。

### 4.2 吞吐类

| 指标 | 参考标准 | 当前结果（2026-12-09） | 状态 |
| --- | --- | --- | --- |
| 每秒报文处理数（MPS） | 峰值百万级 | 最终配置五轮 2.54M~3.59M msg/s，五轮均 0 丢失 | ✅ 达标（逐轮完整性，本地口径） |
| 带宽吞吐量 | 25G/100G，利用率 <70% | 无生产网卡与物理链路，未测量 | 暂不支持（无硬件环境） |
| 订阅容量 | 支持多下游、多品种 | 分发层 64 位订阅者位图、控制面 256 策略、路由按 `max_instrument_id` 直接寻址；未做大规模订阅压测 | 暂不支持（功能支持，规模未验证） |

### 4.3 可靠性与准确性

| 指标 | 参考标准 | 当前结果（2026-12-09） | 状态 |
| --- | --- | --- | --- |
| 系统丢包率 | 核心 0，峰值 <1e-6 | 60s 稳态发布/消费 30,000,000 条、丢失 0；60s 抖动 30,000,000 条、丢失 0；10s 3 倍风暴 15,000,000 条、丢失 0 | ✅ 达标（60s 快速版；24 小时未跑） |
| 数据准确率 | 100% | 3 消费者 3,000,000 次投递，字段/哈希/顺序错误均为 0；实时与回放哈希一致 | ✅ 达标（本地口径） |
| 系统可用性（SLA） | 99.99%~99.999% | 无多活部署与长周期运行数据 | 暂不支持（未验证） |
| 故障恢复时间（RTO） | <10ms 无感知切换 | 主备切换 20.6ms、lost=0、拒绝重复与旧主源各 1 条 | 暂不支持（满足 `require.md` 的 <100ms，但未达 <10ms） |
| 数据完整性 | ≥99.999% | 峰值吞吐五轮、60s 稳态、60s 抖动、3 倍风暴均 0 丢失 | ✅ 达标（60s 快速版） |
| 消息有序性 | 乱序率 0 | 字段、回放、主备、风暴场景 `order_errors=0` | ✅ 达标（本地口径） |

### 4.4 资源效率

| 指标 | 参考标准 | 当前结果（2026-12-09） | 状态 |
| --- | --- | --- | --- |
| CPU 使用率 | 单核 <70%，上下文切换 <10 次/秒 | 忙轮询线程 CPU 100%（设计即 100%），上下文切换 2.6 次/秒 | ✅ 达标（上下文切换；CPU 口径与“70%”不适用） |
| 内存占用 | 稳定无泄漏，72 小时 <1MB 增长 | 30 秒短测 RSS 增量 0 字节；72 小时未运行 | 暂不支持（时长不足） |
| 带宽利用率 | 峰值 <70% | 无物理链路，未测量 | 暂不支持（无硬件环境） |
| CPU 缓存/TLB 命中率 | L1d ≥99%，L2 ≥95% | perf 已可用；`internal` 200 万条统计 L1d 命中率 93.9%、IPC 1.30、分支误预测 0.87%，单核约 4.26GHz | 暂不支持（L1d 未达 99%） |

### 4.5 功能验收补充

已在本地自动化中通过的功能：协议 golden/反例、ITCH 全扫、FIX 会话、主备切换、异常流量过滤与告警、订阅/ACL 正确性、配置热更新、实时/回放一致性、字段一致性、慢消费者不影响其他消费者数据完整性。最终配置下慢消费者延迟隔离与热更新延迟均通过。

### 4.6 调频策略 A/B 与最终配置选择

A/B 使用同一二进制、同一绑核（`--cpu 2 --consumer-cpu 3`）、同样静置 180s，只切换 governor / EPP / C-state；原始证据在 `evidence/ab_2026-12-09/`，完整结果见 `evidence/best_quick/all.json`。

| 指标 | aggressive：performance + EPP performance + 关 C-state | 最终：powersave + balance_performance + C-state on |
| --- | --- | --- |
| internal p50 | 184–187ns | 129.5–145.1ns |
| internal p999 | 4,870–5,128ns | 555–1,735ns |
| 峰值吞吐（5 轮） | 2.27M–2.41M/s，0 丢失 | 2.54M–3.59M/s，0 丢失 |
| 60s 抖动 stddev | 773ns | **756ns** |
| 60s 稳态 p99 / 丢失 | 2,402ns / 0 | 1,438ns / 0 |
| 静置后封装温度 | 99°C | **57–69°C** |
| perf 推算单核频率 | 约 3.5GHz | **约 4.26GHz** |
| 上下文切换 | 4.37 次/秒 | **2.6 次/秒** |
| 慢消费者 p99 增幅 | +47.3% | **−40%** |
| 热更新 near / post p99 | +200% / +69% | **通过** |

结论：

- aggressive 配置静置后仍保持 99°C，单核约 3.5GHz，延迟和吞吐一起退化；`bench_env.sh turbo-on` 不应作为这台机器的验收配置。
- 最终配置在保留 isolcpus、hugepages、memlock、perf 的前提下，达到 internal p50 129.5–145.1ns、峰值 3.59M msg/s、60s 抖动 756ns、稳态 0 丢失，整体优于 aggressive 配置。
- 补充：aggressive 配置下 SMT off 峰值 2.41M–2.69M、SMT on 1.99M–2.04M；最终配置统一使用 SMT on，SMT off 不再作为推荐。
- 微基准存在取舍：最终配置下 `custom_tcp_one_consumer` 批量 p50 约 2.14ms（powersave 爬频导致队列堆积），aggressive 配置为 657µs；主验收以 `md_acceptance` 为准。
- `dispatcher_three_fast_one_slow` 在最终配置下触发“慢消费者拖慢 >20%”的微基准门禁，aggressive 配置为 10.76%；这是 powersave 的取舍，不是主验收失败项。

复现命令：

```bash
sudo ./scripts/bench_env.sh restore   # powersave + balance_performance + C-state on + SMT on
./build/inspect/md_acceptance --scenario all --messages 1000000 --rounds 5 \
  --jitter-seconds 60 --steady-seconds 60 --storm-seconds 10 \
  --cpu 2 --consumer-cpu 3 --mlock --output evidence/best_quick/all.json
```

## 5. 边界与未实现

明确暂不支持的能力边界：

- **硬件时间戳与跨机测量**：网卡硬件 Wire-to-Process、多机/跨机架 PTP 组播延迟、物理带宽利用率；当前只有 TCP/UDP 的 `SO_TIMESTAMPNS` 内核软件时间戳，起点在协议栈而非网卡端口。
- **内核旁路**：DPDK、Solarflare Onload、RDMA 路径未接入，当前为内核 UDP/TCP + POSIX 共享内存。
- **真实外部服务**：CTP/OpenCTP/XTP、飞马、易盛、第三方 WebSocket/HTTP 行情缺少凭据与服务，仅做 SDK dry-run；ClickHouse/DolphinDB、Kafka/RabbitMQ/WebSocket 仅有契约与 mock。
- **长稳验收**：24 小时稳态、72 小时满负荷、72 小时内存泄漏未执行。
- **未达标性能项**：内部分发 p99/p999、SHM p999、3 倍风暴 p99、消费者扩展；30 分钟抖动与 1 小时稳态本轮只跑 60s 快速版，不能替代正式长稳。
- **能力边界**：只做行情管道与基础加工，不实现策略、因子、交易决策、订单路由与风控规则。
- **mmap 原始字节边界**：CTP/OpenCTP/XTP SDK 只暴露归一化回调，原始段记录的是 `NativeCallback` 的 `MarketEvent`；只有 Custom TCP 等能拿到完整帧字节的路径才记录 `WireBytes`。
- **mmap 分段约束**：每个原始流单写者；归一化流为单一全局有序流；当前预加载一份下一段，不含压缩、加密、多副本或大页预分配。
