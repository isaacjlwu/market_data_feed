# 行情接入与分发系统（Market Data Feed System）

面向低延迟交易链路的行情基础设施：从多源行情接入、协议解码与归一化，到订单簿/聚合加工，再通过共享内存、UDP 组播和 TCP 可靠通道分发，并配套异步落盘、热缓存、快照恢复、回放、指标与告警。

代码按 `ingest / preprocess / distribution / storage / control` 五层组织，`apps` 只做组装与压测入口，`tests` 提供功能、协议 golden、传输与架构门禁。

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
                    ┌──────────────────────────────────────────────────────────┐
                    │ storage：journal / mmap journal / hot_cache / snapshot / recovery / 回放 │
                    │ control：配置与 ACL、指标(P50/P99/P999)、分级告警、审计       │
                    └──────────────────────────────────────────────────────────┘
```

数据流：

1. **接入层**把线路报文或厂商回调转换为统一的 `MarketEvent`，同时可原样留存原始报文。
2. **预处理层**做校验、去重、乱序重排/缺口检测、多源分歧检测，并维护 L2 订单簿、K 线/VWAP、交易状态。
3. **分发层**单生产者扇出到每个消费者独立的 SPSC 队列；路由按合约/事件类型/数据源做 O(1) 位图匹配；通道之间物理隔离。
4. **存储层**异步写 journal、维护热缓存、生成/加载快照，支持确定性回放与断点恢复。
5. **管控层**提供配置与 ACL 热更新、分段延迟与资源指标、六类告警及审计。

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
| `public_protocols.cpp` | 公开规范有界解码：CME MDP3（SBE 心跳子集）与 NYSE Arca XDP v1.16b（100/101/102/103/220），含 golden 与反例 |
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
| `apps/itch_reference_scan.cpp` | 可选 CppTrader 参考对照扫描（`MD_BUILD_REFERENCE`） |
| `apps/md_inspect.cpp` | 二进制读取工具：列出 mmap 分段、读取原始报文帧（wire/native-callback）与归一化 `MarketEvent`，输出 JSONL |
| `apps/wt_live_check.cpp` + `apps/wt_live.cpp` | WonderTrader 在线适配器连通性/dry-run 检查；支持 mmap 原始段与归一化段配置 |
| `tests/*.cpp` | C++ 功能测试（默认注册 16 个，Project3 打开后增加 `shm_publisher_tests`）：SPSC、ITCH、公开协议 golden、管线、热路径、五层功能、传输、存储、mmap journal、管控、FIX 会话、WT |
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

WonderTrader 使用 slim 仓库 `https://github.com/IsaacjlWu/wondertrader-slim.git`，只包含本项目需要的 API/Includes/ParserCTP/ParserXTP/Share/FasterLibs 源码与 LICENSE；完整上游仓库约 860M，且 CTP 版本不匹配，因此不使用整仓。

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

### 3.2 二进制读取工具与实测结果

示例数据为本地生成的分段目录 `/tmp/md_readme_demo`；下面命令与输出均为本地实际执行结果。

`md_inspect` 读取 mmap 分段并输出 JSONL：

```bash
# 列出原始段（含段序号、状态、帧数、写偏移）
./build/release/md_inspect list --dir /tmp/md_readme_demo/raw --kind raw

# 读取某标的原始报文帧；--hex 可输出完整 payload
./build/release/md_inspect raw --dir /tmp/md_readme_demo/raw --instrument 42 --limit 1

# 列出归一化段
./build/release/md_inspect list --dir /tmp/md_readme_demo/norm --kind norm

# 读取归一化行情
./build/release/md_inspect norm --dir /tmp/md_readme_demo/norm --limit 3
```

实际执行结果：

```text
$ ./build/release/md_inspect list --dir /tmp/md_readme_demo/raw --kind raw
{"file":"raw_0007_00000000_00000001.journal","stream":"raw","source":7,"instrument":0,"segment":1,"status":"sealed","frames":0,"write_offset":192,"bytes":2097152}
{"file":"raw_0007_0000002a_00000001.journal","stream":"raw","source":7,"instrument":42,"segment":1,"status":"sealed","frames":1,"write_offset":472,"bytes":2097152}
{"file":"raw_0007_0000002a_00000002.journal","stream":"raw","source":7,"instrument":42,"segment":2,"status":"preopen","frames":0,"write_offset":192,"bytes":2097152}
```

```text
$ ./build/release/md_inspect raw --dir /tmp/md_readme_demo/raw --instrument 42 --limit 1
{"stream_seq":1,"source":7,"instrument":42,"capture":"wire","protocol":"custom","source_seq":1,"exchange_ns":-1,"receive_ns":0,"bytes":216,"hex":"4d444b46010300d8000000010000000000000001ffffffffffffffffffffffff..."}
```

```text
$ ./build/release/md_inspect list --dir /tmp/md_readme_demo/norm --kind norm
{"file":"norm_00000001.journal","stream":"norm","source":0,"instrument":0,"segment":1,"status":"sealed","frames":3,"write_offset":3408,"bytes":2097152}
{"file":"norm_00000002.journal","stream":"norm","source":0,"instrument":0,"segment":2,"status":"preopen","frames":0,"write_offset":192,"bytes":2097152}
```

```text
$ ./build/release/md_inspect norm --dir /tmp/md_readme_demo/norm --limit 3
{"stream_seq":1,"local_seq":1,"source":1,"instrument":1001,"kind":"Quote","protocol":"custom","seq":1,"exchange_ns":1000000000,"receive_ns":1000000010,"last":0,"trade_price":0,"trade_qty":0,"depth":2,"bid1":1000,"bid1_qty":10,"ask1":1001,"ask1_qty":5}
{"stream_seq":2,"local_seq":2,"source":1,"instrument":1001,"kind":"OrderBookDelta","protocol":"custom","seq":2,"exchange_ns":1100000000,"receive_ns":1100000010,"last":0,"trade_price":0,"trade_qty":0,"depth":0,"bid1":0,"bid1_qty":0,"ask1":0,"ask1_qty":0}
{"stream_seq":3,"local_seq":3,"source":1,"instrument":1001,"kind":"Trade","protocol":"custom","seq":3,"exchange_ns":1200000000,"receive_ns":1200000010,"last":0,"trade_price":1001,"trade_qty":3,"depth":0,"bid1":0,"bid1_qty":0,"ask1":0,"ask1_qty":0}
```

## 4. 核心指标现状

以下按行业通行的延迟、吞吐、可靠性、资源四个维度整理。所有数值来自 `test_report.md`（2026-12-03）；本轮验收原始 JSON 已归档到 `../project1_other/build/release/evidence/`。

### 4.0 测试环境与性能相关设置

**硬件与系统**

| 项目 | 实测值 |
| --- | --- |
| 机器 | HP ZBook Studio 15 G8 移动工作站（笔记本，非机架服务器） |
| CPU | 11th Gen Intel Core i7-11800H @ 2.30GHz，8 核 16 线程（SMT 开启），单路 1 NUMA 节点 |
| 缓存 | L1d 384 KiB、L1i 256 KiB、L2 10 MiB、L3 24 MiB |
| 内存 | 31 GiB，swap 8 GiB（测试时已用 12 GiB） |
| 内核 | Linux 7.0.0-44-generic，x86_64，`PREEMPT_DYNAMIC` |
| 编译器 | GCC 14.3.0，C++20 |
| 构建 | Release，`-O3 -DNDEBUG`；警告开启 `-Wall -Wextra -Wpedantic -Wconversion -Wsign-conversion` |
| 网络 | 仅本机 loopback（TCP/UDP），无生产网卡与物理链路 |

**影响性能的环境开关（均为正式验收时的实际状态）**

| 设置 | 状态 | 说明 |
| --- | --- | --- |
| CPU 绑核 | **未开启** | 正式基准命令未传 `--cpu/--consumer-cpu`；程序支持按核绑定，但本轮结果不是绑核数据 |
| CPU 隔离（`isolcpus`） | **未开启** | `/proc/cmdline` 无 `isolcpus`，OS 调度可迁移到任意核 |
| 锁频 / 调频策略 | **未锁定** | `scaling_governor=powersave`；`no_turbo=0`（睿频开启）；`environment.log` 记录 `CPU(s) scaling MHz: 40%`，频率随负载变化，未固定基频 |
| SMT | **开启** | `/sys/devices/system/cpu/smt/control=on`，8 核 16 线程 |
| C-state | **未禁用** | 未关闭深睡眠状态，空闲核可能进入低功耗状态，增加唤醒抖动 |
| 大页内存 | **未启用** | `vm.nr_hugepages=0`；THP 为 `madvise`。代码提供 `HugePageMapping`，但本轮未使用 |
| 内存锁定（`mlockall`） | **未使用** | `runtime_tuning` 提供接口，正式基准未调用，存在换页风险 |
| `perf` 权限 | **不可用** | `kernel.perf_event_paranoid=4`，探测返回 `No supported events found`，无法采集缓存/TLB |
| 背景负载 | **未控制** | 未关闭桌面、浏览器等进程，未设置实时调度优先级 |

`scripts/bench_env.sh` 提供了 `turbo-on` / `turbo-off` / `restore` 三种模式，可设置 performance governor、EPP、睿频、SMT 和 C-state；**本轮正式验收未执行该脚本**。因此当前结果应视为“普通开发机、非隔离、非锁频”的保守口径，长尾延迟、上下文切换、稳态丢包等指标会明显差于生产低延迟服务器；复现或对外对比时应先执行 `sudo ./scripts/bench_env.sh turbo-on` 并配合 `md_acceptance --cpu/--consumer-cpu` 绑核，再与本文数值区分。

状态说明：`✅ 达标` 表示本地实测满足工业参考；暂不支持表示未支持、未验证或实测未达标（括号内注明原因）。

### 4.1 延迟类

| 指标 | 参考标准 | 当前结果 | 状态 |
| --- | --- | --- | --- |
| 端到端延迟（Wire-to-Process） | FPGA <1μs；用户态 CPU 2~10μs | 仅有进程内口径：p50 768ns / p99 8,191ns / p999 16,383ns / max 347,082ns（大值为直方图桶上界）；分段场景起点仍是进程时间戳 | 暂不支持（无网卡硬件时间戳与跨机 PTP） |
| 内核软件收包时间戳 | 用于把 receive 起点前移到协议栈 | TCP 与 UDP 组播均已启用 `SO_TIMESTAMPNS`；`receive()` 返回 `kernel_time_ns`，组播订阅端提供 `last_receive_time_ns()`，测试校验时间戳落在发送前后 1ms 窗口内 | ✅ 已支持（软件口径） |
| 分段延迟 | 用于定位瓶颈 | 接入 15/21/24ns，分发 209/457/1,945ns，投递 535/8,191/16,383ns（P50/P99/P999），100 万样本零丢失零乱序 | ✅ 达标（本地口径） |
| 内部分发延迟分位值 | p50<200ns，p99<500ns，p999<1μs，max<5μs | 五轮 p50 131~132ns、p99 149~151ns、p999 168~429ns 达标，但 max 11.1~20.4μs | 暂不支持（max 超 5μs） |
| SHM 跨进程分发延迟 | p999 < 500ns | p50 315~350ns、p99 402~471ns，p999 787~1,595ns，max 8.3~55μs | 暂不支持（p999 未达标） |
| 延迟抖动（30 分钟） | 标准差 <1μs | 标准差 5,934ns，最大 2.66ms，丢失 2,980 条 | 暂不支持（抖动与丢失均未达标） |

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

实测数据（5 轮取中位数）：

| 口径 | 场景 | 每轮样本 | P50 | P99 | P999 |
| --- | --- | ---: | ---: | ---: | ---: |
| `kernel_to_process` | `custom_tcp_kernel_latency`：TCP 回环，发送侧每批间隔 100µs（约 8.1 万 msg/s），2 万条/轮 | 20,000 | 44.3µs | 109.1µs | 180.5µs |
| `in_process_e2e` | `latency_breakdown`：进程内无网络 | 1,000,000 | 768ns | 8,191ns | 16,383ns |
| `wire_to_process` | 需要网卡硬件时间戳与 PTP | — | — | — | 未接入 |

`kernel_to_process` 包含 TCP 回环的内核收包、线程唤醒、解码、分发和下游消费；测试机未绑核、未隔离 CPU、未开 hugepage，因此明显高于进程内口径，属于软件收包链路的真实成本。

口径说明：

- 当前报告中的 p50 768ns 是 `in_process_e2e`，不是 `wire_to_process`；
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

| 指标 | 参考标准 | 当前结果 | 状态 |
| --- | --- | --- | --- |
| 每秒报文处理数（MPS） | 峰值百万级 | 五轮 3.48M~4.31M msg/s；第 2 轮丢失 293 条导致整体失败；3 倍风暴 90M 条 0 丢失（1.5M/s） | 暂不支持（逐轮完整性未达标） |
| 带宽吞吐量 | 25G/100G，利用率 <70% | 无生产网卡与物理链路，未测量 | 暂不支持（无硬件环境） |
| 订阅容量 | 支持多下游、多品种 | 分发层 64 位订阅者位图、控制面 256 策略、路由按 `max_instrument_id` 直接寻址；未做大规模订阅压测 | 暂不支持（功能支持，规模未验证） |

### 4.3 可靠性与准确性

| 指标 | 参考标准 | 当前结果 | 状态 |
| --- | --- | --- | --- |
| 系统丢包率 | 核心 0，峰值 <1e-6 | 1 小时稳态发布 18 亿、丢失 204,181（≈1.1e-4）；30 分钟抖动丢失 2,980；3 倍风暴 0 丢失 | 暂不支持（长稳丢包未达标；24 小时未跑） |
| 数据准确率 | 100% | 3 消费者 3,000,000 次投递，字段/哈希/顺序错误均为 0；实时与回放哈希一致 | ✅ 达标（本地口径） |
| 系统可用性（SLA） | 99.99%~99.999% | 无多活部署与长周期运行数据 | 暂不支持（未验证） |
| 故障恢复时间（RTO） | <10ms 无感知切换 | 主备切换 20.28ms、lost=0、拒绝重复与旧主源各 1 条 | 暂不支持（满足 `require.md` 的 <100ms，但未达 <10ms） |
| 数据完整性 | ≥99.999% | 风暴场景 90M 条 0 丢失；稳态/抖动场景存在丢失 | 暂不支持（整体未达标） |
| 消息有序性 | 乱序率 0 | 字段、回放、主备、风暴场景 `order_errors=0` | ✅ 达标（本地口径） |

### 4.4 资源效率

| 指标 | 参考标准 | 当前结果 | 状态 |
| --- | --- | --- | --- |
| CPU 使用率 | 单核 <70%，上下文切换 <10 次/秒 | 忙轮询线程 CPU 99.93%（设计即 100%），上下文切换 10.87 次/秒 | 暂不支持（切换次数超阈值；CPU 口径与“70%”不适用） |
| 内存占用 | 稳定无泄漏，72 小时 <1MB 增长 | 30 秒短测 RSS +131,072 字节；72 小时未运行 | 暂不支持（时长不足） |
| 带宽利用率 | 峰值 <70% | 无物理链路，未测量 | 暂不支持（无硬件环境） |
| CPU 缓存/TLB 命中率 | L1d ≥99%，L2 ≥95% | `perf_event_paranoid=4`，perf 事件不可用 | 暂不支持（权限与事件受限） |

### 4.5 功能验收补充

已在本地自动化中通过的功能：协议 golden/反例、ITCH 全扫、FIX 会话、主备切换、异常流量过滤与告警、订阅/ACL 正确性、配置热更新功能、实时/回放一致性、字段一致性、慢消费者不影响其他消费者数据完整性（延迟隔离未达标）。

## 5. 边界与未实现

明确暂不支持的能力边界：

- **硬件时间戳与跨机测量**：网卡硬件 Wire-to-Process、多机/跨机架 PTP 组播延迟、物理带宽利用率；当前只有 TCP/UDP 的 `SO_TIMESTAMPNS` 内核软件时间戳，起点在协议栈而非网卡端口。
- **内核旁路**：DPDK、Solarflare Onload、RDMA 路径未接入，当前为内核 UDP/TCP + POSIX 共享内存。
- **真实外部服务**：CTP/OpenCTP/XTP、飞马、易盛、第三方 WebSocket/HTTP 行情缺少凭据与服务，仅做 SDK dry-run；ClickHouse/DolphinDB、Kafka/RabbitMQ/WebSocket 仅有契约与 mock。
- **长稳验收**：24 小时稳态、72 小时满负荷、72 小时内存泄漏未执行。
- **未达标性能项**：内部分发 max、SHM p999、30 分钟抖动、稳态零丢包、消费者扩展、慢消费者延迟隔离、热更新附近 p99。
- **能力边界**：只做行情管道与基础加工，不实现策略、因子、交易决策、订单路由与风控规则。
- **mmap 原始字节边界**：CTP/OpenCTP/XTP SDK 只暴露归一化回调，原始段记录的是 `NativeCallback` 的 `MarketEvent`；只有 Custom TCP 等能拿到完整帧字节的路径才记录 `WireBytes`。
- **mmap 分段约束**：每个原始流单写者；归一化流为单一全局有序流；当前预加载一份下一段，不含压缩、加密、多副本或大页预分配。
