# 项目一：五层低延迟行情接入与分发系统真实验收报告

日期：2026-12-03（Asia/Shanghai）；2026-12-09 增补系统级调优复测（第 11 节）

> 目录说明：本轮验收的 `build/` 产物（包含 `build/release/evidence/` 与各 sanitizer 日志）已归档到 `../project1_other/build/`；下文出现的 `build/...` 路径均相对该归档目录。
>
> 2026-12-09 增补：第 1–10 节保留 2026-12-03 未调优基线；系统级调优与调频 A/B 后的最终结果见第 11 节，原始 JSON 在 `evidence/best_quick/all.json`。

## 1. 结论

**五层重构和本地功能回归已完成，但 `require.md` 的整体性能与可靠性验收未通过。**

- 业务代码严格划分为 `ingest`、`preprocess`、`distribution`、`storage`、`control` 五层；`apps` 只负责组装。`event.h` 与 `spsc_queue.h` 是跨层公共契约，不构成第六个业务层。架构门禁通过。
- Release 构建成功，统一 CTest **23/23 通过**，包括公开协议 golden/反例、真实 CustomTcp ACK/NACK/重传、WT 回调异步队列、五层功能测试和 8.25GB ITCH 全量扫描。
- ASan **17/17**、UBSan **17/17**、TSan 核心 **16/16** 通过。QuickFIX 会话的 TSan 仍报告上游 `FIX::Mutex::lock()` 数据竞争，不记为通过。
- 正式验收中，主备切换、3 倍行情风暴、异常流量处理、字段一致性、实时/回放一致性通过；内部最大延迟、SHM p999、峰值逐轮完整性、消费者扩展、慢消费者延迟隔离、热更新延迟、30 分钟抖动、1 小时稳态零丢失和资源上下文切换失败。
- 新增 `latency_breakdown` 场景：在完整链路 `receive → preprocess → dispatch → consume` 上统计接入、分发、投递和进程内端到端四段延迟，100 万样本零丢失、零乱序，`passed`（不含 NIC 硬件时间戳和跨机 PTP）。
- NIC 硬件端到端、多机 PTP 组播、RDMA/DPDK/Onload、物理带宽、真实外部服务及真实数据库联调为 `blocked`；24 小时和 72 小时项目为 `not-run`。这些状态均不计为通过。

本报告替代 2026-11-27 旧报告作为本轮五层重构的验收记录。旧报告中的在线 OpenCTP 结果不是本轮重构后的在线复验证据。

## 2. 五层架构与功能追踪

功能状态只表示本地源码和自动化测试；性能失败、外部联调受阻另列，不被功能通过覆盖。

| 功能ID | 源码入口 | 自动化测试与证据 | 功能状态 | 验收限制/失败 |
| --- | --- | --- | --- | --- |
| I1 多源异构协议接入 | `src/ingest/{adapter,custom_protocol,custom_tcp,public_protocols,itch,fix,wts_bridge}.cpp` | `ingest_layer_tests`、`public_protocol_tests`、`custom_spsc_tests`、`itch_tests`、`fix_tests`、`wts_tests`；`ctest.log` | passed（本地） | CTP/OpenCTP/XTP 仅本轮 SDK dry-run；飞马、易盛、第三方 WebSocket/HTTP 等真实源无凭据/服务，联调 blocked |
| I2 连接生命周期与主备 | `src/ingest/source_manager.cpp`、`src/ingest/custom_tcp.cpp` | `ingest_layer_tests`、`fix_session_tests`、`transport_channel_tests`；`failover.json` | passed | 模拟主备切换通过；外部柜台主动断线未复验 |
| I3 时间戳采集 | `src/distribution/timestamp.cpp`、`src/ingest/custom_tcp.cpp`、`src/distribution/multicast_channel.cpp`、跨层 `include/market/event.h` | `distribution_core_tests`、`custom_spsc_tests`、`transport_channel_tests`、`runtime_tuning_tests`；内部/SHM JSON | passed（软件时间戳） | TCP 与 UDP 组播已接 `SO_TIMESTAMPNS` 内核收包时间；NIC 硬件时间戳、PTP、多机时钟偏差验收 blocked |
| I4 原始数据落盘 | `src/ingest/raw_recorder.cpp`、`src/ingest/wt_live.cpp` | `ingest_layer_tests`、`wts_tests`、`pipeline_tests` | passed | WT 只能记录 `native-callback` 归一化事件，不冒充线路原始报文 |
| P1 清洗、重排、去重、补包与分歧 | `src/preprocess/core.cpp` | `preprocess_tests`；`anomaly_traffic.json` | passed | 外部真实丢包环境未注入 |
| P2 标准化 | `src/preprocess/core.cpp`、`include/market/event.h` | `preprocess_tests`、`wts_tests`；`field_consistency.json` | passed | 字段映射以现有协议样本为边界 |
| P3 盘口、K线、VWAP 与状态 | `src/preprocess/{book,aggregate,trading_state}.cpp` | `preprocess_tests` 的订单生命周期、盘口增量、多周期聚合和状态边界测试 | passed | 无外部生产数据正确性背书 |
| D1 发布订阅与 O(1) 路由 | `src/distribution/{route_table,dispatcher}.cpp` | `distribution_core_tests`；`hot_update.json`、`field_consistency.json` | passed | 消费者扩展性能 failed |
| D2 SHM/UDP/TCP 与外部通道 | `src/distribution/{shm_channel,multicast_channel,reliable_channel,external_channel}.cpp` | `transport_channel_tests` 的 POSIX SHM、内核 UDP loopback、真实 TCP 重传和外部适配器契约；`shm.json` | passed（本地功能） | SHM p999 failed；真实 WebSocket/Kafka/RabbitMQ、RDMA/DPDK/Onload blocked |
| D3 ACL、背压与慢消费者隔离 | `src/distribution/{overwrite_spsc,reliable_channel}.cpp`、管控预编译 ACL | `distribution_core_tests`、`transport_channel_tests`、`control_plane_tests`；`slow_consumer.json` | passed（功能） | 慢消费者场景正常消费者 p99 增幅超阈，性能 failed |
| S1 热缓存 | `src/storage/hot_cache.cpp` | `storage_layer_tests` 的范围、保留窗口、追赶和稳态分配测试 | passed | 长周期容量生产调优不在本次实测内 |
| S2 历史存储与数据库适配 | `src/storage/{journal,external_store}.cpp` | `pipeline_tests`、`storage_layer_tests`；`replay_consistency.json` | passed（本地） | ClickHouse/DolphinDB 为接口契约测试，真实服务 blocked |
| S3 恢复、快照与追赶 | `src/storage/{recovery,journal}.cpp` | `storage_layer_tests`、`pipeline_tests`；CRC、截尾、空数据、快照+增量和 ACK 边界 | passed | 灾难恢复未在真实外部集群执行 |
| S4 实时/回放一致性 | `src/storage/recovery.cpp` 与共用预处理管线 | `storage_layer_tests`；`replay_consistency.json` | passed | 仅覆盖本轮构造的百万事件流 |
| C1 配置/订阅/ACL/阈值热更新 | `src/control/control_plane.cpp`、`src/distribution/route_table.cpp` | `control_plane_tests`、`distribution_core_tests`；`hot_update.json` | passed（功能） | 更新附近 p99 增幅超阈，性能 failed |
| C2 监控与资源采集 | `src/control/metrics.cpp`、`src/distribution/runtime_tuning.cpp` | `control_plane_tests`、`runtime_tuning_tests`；`resource_short.json` | passed（功能） | 上下文切换 failed；perf 缓存指标 blocked |
| C3 分级告警与动作 | `src/control/alerts.cpp` | `control_plane_tests`；`anomaly_traffic.json` | passed | 外部通知服务未配置，仅验证本地通知/异步日志/暂停动作 |
| C4 权限与审计 | `src/control/control_plane.cpp` 与分发 ACL | `control_plane_tests` 的越权反例、动态变更和审计测试 | passed | 未连接生产权限系统；日志不得记录凭据 |

## 3. 环境、口径与复现

- Linux `7.0.0-44-generic`，x86_64；11th Gen Intel Core i7-11800H，8 核 16 线程；内存 31GiB。
- GCC 14.3.0，C++20；Release 使用 `-O3 -DNDEBUG`。
- 未绑核、未隔离 CPU、未锁定频率；`vm.nr_hugepages=0`，因此本机结果不是生产低延迟服务器结果。
- `kernel.perf_event_paranoid=4`，实际 perf 探测返回 `No supported events found`，L1/L2/TLB 指标为 blocked。
- 内部、SHM、峰值和消费者扩展每轮独立计量 1,000,000 条/消费者，使用精确排序和 nearest-rank；30 分钟及 1 小时场景使用固定直方图百分位桶和 Welford 均值/标准差。
- SHM 使用 `fork` 父子进程、匿名 `MAP_SHARED` 原子区和 pipe 返回统计，不是单线程自发自收。
- 每个正式 JSON 的 `profile` 均为 `required-short`；`smoke_current.json` 只用于功能排查，不作为正式通过证据。
- 逐轮任一失败即保留 `failed`；不按五轮中位数掩盖失败，不放宽阈值。

所有构建、测试和基准均从仓库根目录通过 Shifu 执行：

```bash
./shifu md1:build
./shifu md1:test -- -j 2
./shifu md1:bench --scenario internal --messages 1000000 --rounds 5 --output quant-resume-prep/consume_project/market_data_feed/build/release/evidence/internal.json
./shifu md1:bench --scenario shm --messages 1000000 --rounds 5 --output quant-resume-prep/consume_project/market_data_feed/build/release/evidence/shm.json
./shifu md1:bench --scenario throughput --messages 1000000 --rounds 5 --output quant-resume-prep/consume_project/market_data_feed/build/release/evidence/throughput.json
./shifu md1:bench --scenario jitter --jitter-seconds 1800 --output quant-resume-prep/consume_project/market_data_feed/build/release/evidence/jitter.json
./shifu md1:bench --scenario steady --steady-seconds 3600 --output quant-resume-prep/consume_project/market_data_feed/build/release/evidence/steady.json
```

其余场景使用同一 `md1:bench` 入口；全部实际命令和每个退出码见 `formal_runner.log`。该串行 runner 最后的 shell 状态不代表所有场景通过，逐项状态以 JSON 为准。

环境证据：`environment.log`、`shifu_doctor.log`、`perf_probe.log`。

## 4. Release 功能回归

最终命令：`./shifu md1:test -- -j 2`，结果 **23/23，0 失败，总耗时 21.52 秒**。

| 范围 | 测试 |
| --- | --- |
| 原协议和会话 | `custom_spsc_tests`、`itch_tests`、`fix_tests`、`fix_session_tests`、`wts_tests` |
| 公开规范 | `public_protocol_tests`：CME MDP 与 NYSE Arca golden、心跳、未知消息重同步、长度/字段/数量反例 |
| 五层功能 | `ingest_layer_tests`、`preprocess_tests`、`distribution_core_tests`、`transport_channel_tests`、`storage_layer_tests`、`control_plane_tests` |
| 低延迟与运行环境 | `hot_path_tests`、`runtime_tuning_tests` |
| 架构约束 | `architecture_layers.py`：只允许五层业务目录，禁止反向跨层依赖和分发热路径锁/哈希/条件变量 |
| 存储与恢复回归 | `pipeline_tests` |
| 参考对照 | `itch_cross_validation` |
| 厂商 SDK 离线边界 | `ctp_sdk_dry_run`、`ctp_v4_sdk_dry_run`、`openctp_tts_sdk_dry_run`、`openctp_sdk_dry_run`、`xtp_sdk_dry_run` |
| 真实大文件 | `itch_full_scan`：8.25GB ITCH 全量顺序扫描，21.39 秒 |

证据：`final_build.log`、`ctest.log`。构建存在编译器警告但无构建错误；本报告不把警告当作性能或正确性通过证据。

## 5. `require.md` 核心指标验收矩阵

| 指标 | 本轮状态 | 实测/原因 |
| --- | --- | --- |
| 分发内部延迟 | **failed** | 五轮 p50/p99/p999 达标，但 max=11.101–20.356μs，全部超过 5μs |
| 同机 NIC→策略端到端 | blocked | 无 NIC 硬件时间戳；SHM 软件路径不能替代该口径 |
| 内核软件收包→策略进程 | passed（软件口径） | `custom_tcp_kernel_latency` 五轮中位数：P50 44.3μs / P99 109.1μs / P999 180.5μs；TCP 回环、约 8.1 万 msg/s、2 万条/轮；含内核收包、唤醒、解码、分发与消费，不含 NIC 端口与 PTP |
| 分段延迟（进程内） | passed（本地口径） | 接入/分发/投递/进程内端到端 p50=15/209/535/768ns；100 万样本零丢失、零乱序；不含 NIC 与 PTP |
| 同机房组播延迟 | blocked | 无多机、跨机架和 PTP 环境；仅有内核 UDP loopback 功能测试 |
| 延迟抖动（30 分钟） | **failed** | 标准差 5,934.231ns > 1,000ns，并丢失 2,980 条 |
| 峰值消息吞吐 | **failed（逐轮完整性）** | 五轮均 >1M/s；第 2 轮丢失 293 条，因此整体失败 |
| 稳态持续吞吐（1 小时） | **failed** | 500,000.000237/s 达吞吐门槛，但 18 亿条丢失 204,181 条 |
| 消费者扩展性 | **failed** | 1 消费者基线自身丢 54,737 条；20 消费者丢 1,683,611 条且 p99 相对基线 +614.05% |
| 3 倍行情风暴（1 分钟） | passed | 90,000,000 条、0 丢失；p99 从 1,131ns 到 1,115ns，未增加 |
| 稳态丢包率（24 小时） | not-run | 本次未执行 24 小时；1 小时结果不能替代 |
| 峰值丢包率 | passed | 3 倍风暴 90M 条零丢失，仅丢过期数据策略未触发 |
| 数据一致性 | passed | 3 消费者共 3,000,000 次投递，字段/哈希/顺序错误均为 0 |
| 主备切换 | passed | 20.282791ms < 100ms，lost=0；重复和旧主源事件各拒绝 1 条 |
| 消息有序性 | passed | 字段、回放、主备、风暴等正式场景 `order_errors=0` |
| 核心线程 CPU/上下文切换 | **failed** | CPU 99.932864% 符合忙轮询；10.866616 次/秒 > 10 次/秒 |
| 72 小时内存泄漏 | not-run | 30 秒 RSS 仅 +131,072 字节，不构成 72 小时泄漏证明 |
| CPU 缓存/TLB | blocked | perf 权限和事件不可用 |
| 物理网络带宽 | blocked | 无生产 NIC/物理链路环境，未用 loopback 冒充带宽验收 |
| 72 小时满负荷长稳 | not-run | 本次未执行 |
| 慢消费者隔离 | **failed** | 正常消费者零丢失，但 p99 从 890ns 增至 1,448ns，+62.70% |
| 异常流量容错 | passed（本地口径） | 异常过滤、去重、重排、分歧和 6 类告警/恢复通过；未冒充外部网络异常 |
| 配置热更新影响 | **failed** | 功能无丢失，但更新附近 p99=1,379ns，相对更新前 824ns 增加 67.35% |
| 订阅正确性 | passed | 路由、动态更新、ACL 反例及 3 消费者全字段校验通过 |
| 告警触发 | passed（本地口径） | 断线、丢包、延迟、资源、分歧、overrun 的触发和恢复均验证 |
| 数据回放一致性 | passed | 百万事件实时/回放哈希相同，字段和顺序错误为 0 |

## 6. 逐轮延迟与吞吐原始摘要

### 6.1 内部分发延迟

单位均为 ns；每轮 1,000,000 个样本。

| 轮次 | p50 | p99 | p999 | max | 标准差 | 状态 |
| --- | ---: | ---: | ---: | ---: | ---: | --- |
| 1 | 131.096 | 150.196 | 428.884 | 19,173.003 | 100.408 | failed：max |
| 2 | 131.964 | 149.328 | 171.901 | 17,768.280 | 69.480 | failed：max |
| 3 | 131.964 | 150.196 | 187.528 | 20,356.340 | 79.732 | failed：max |
| 4 | 131.964 | 150.196 | 167.560 | 11,100.617 | 64.283 | failed：max |
| 5 | 131.964 | 151.064 | 211.837 | 17,955.808 | 74.134 | failed：max |

原始数据：`internal.json`。

### 6.2 SHM 跨进程分发→消费延迟

单位均为 ns；每轮 1,000,000 个样本。验收 p999 < 500ns。

| 轮次 | p50 | p99 | p999 | max | 标准差 | 状态 |
| --- | ---: | ---: | ---: | ---: | ---: | --- |
| 1 | 350 | 429 | 800 | 27,807 | 102.055 | failed：p999 |
| 2 | 315 | 402 | 1,125 | 8,297 | 52.548 | failed：p999 |
| 3 | 348 | 428 | 787 | 22,175 | 90.041 | failed：p999 |
| 4 | 334 | 471 | 1,595 | 54,996 | 178.564 | failed：p999 |
| 5 | 321 | 428 | 1,562 | 39,400 | 142.800 | failed：p999 |

原始数据：`shm.json`。

### 6.3 峰值吞吐

| 轮次 | 消息/秒 | 消费数 | 丢失 | p99 ns | p999 ns | 状态 |
| --- | ---: | ---: | ---: | ---: | ---: | --- |
| 1 | 4,168,754.101 | 1,000,000 | 0 | 5,241 | 21,711 | passed |
| 2 | 4,010,775.349 | 999,707 | 293 | 145,757 | 254,839 | failed |
| 3 | 4,308,034.755 | 1,000,000 | 0 | 14,777 | 27,036 | passed |
| 4 | 3,483,523.704 | 1,000,000 | 0 | 19,922 | 110,585 | passed |
| 5 | 4,269,213.094 | 1,000,000 | 0 | 9,378 | 20,819 | passed |

原始数据：`throughput.json`。

### 6.4 消费者扩展

| 消费者 | 总消费数 | 丢失 | p99 ns | 相对 1 消费者 p99 | 工具状态 |
| ---: | ---: | ---: | ---: | ---: | --- |
| 1 | 945,263 | 54,737 | 364,715 | 0% | failed |
| 2 | 2,000,000 | 0 | 12,123 | -96.68% | passed |
| 5 | 5,000,000 | 0 | 1,242 | -99.66% | passed |
| 10 | 10,000,000 | 0 | 1,321 | -99.64% | passed |
| 20 | 18,316,389 | 1,683,611 | 2,604,260 | +614.05% | failed |

1 消费者基线已经发生丢失，因此这些相对百分比不能用来宣称扩展性通过；整个场景为 failed。原始数据：`scaling.json`。

### 6.5 分段延迟与进程内端到端

新增 `latency_breakdown` 场景，按完整链路 `receive → preprocess → dispatch → consume` 记录四段延迟。单消费者，预热 10 万条，采样 100 万条：

```sh
./build/release/md_acceptance --scenario latency_breakdown --messages 1000000 \
  --cpu 0 --consumer-cpu 1 --output build/release/evidence/latency_breakdown.json
```

| 分段 | 计算方式 | p50 ns | p99 ns | p999 ns | max ns | 样本 |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| 接入 | `preprocess_time_ns - receive_time_ns` | 15 | 21 | 24 | 13,624 | 1,000,000 |
| 分发 | `dispatch_time_ns - preprocess_time_ns` | 209 | 457 | 1,945 | 346,557 | 1,000,000 |
| 投递 | `consume_time_ns - dispatch_time_ns` | 535 | 8,191 | 16,383 | 311,438 | 1,000,000 |
| 进程内端到端 | `consume_time_ns - receive_time_ns` | 768 | 8,191 | 16,383 | 347,082 | 1,000,000 |

口径说明：

- `receive_time_ns` 是进程收到报文的时刻，因此端到端只覆盖**进程内**链路，不含网卡到内核、也不含跨机 PTP；硬件 Wire-to-Process 仍为 `blocked`。
- 4,096ns 以上使用 2 的幂范围直方图，p99/p999 报的是桶上界（8,191 / 16,383），max 为精确值。
- 场景状态 `passed`：`consumed=1,000,000`、`stale=0`、`order_errors=0`、`preprocess_failures=0`。原始数据：`latency_breakdown.json`。
- **内核软件时间戳已接入 TCP 与 UDP 组播路径**：`CustomTcpServer/Client` 和 `MulticastSubscriber` 均启用 `SO_TIMESTAMPNS`；TCP `receive()` 返回 `kernel_time_ns`，组播订阅端提供 `last_receive_time_ns()`，并把时间写入被投递事件的 `receive_time_ns`。它属于 `CLOCK_REALTIME` 软件时间戳，起点在内核协议栈，仍不是网卡物理端口时间；QuickFIX / WonderTrader 的收包时间戳由各自库设置，未改动。
- **内核软件收包→策略进程实测**：`custom_tcp_kernel_latency`（TCP 回环，每批间隔 100µs，约 8.1 万 msg/s，2 万条/轮，5 轮）中位数 P50 44.3µs / P99 109.1µs / P999 180.5µs；包含内核收包、线程唤醒、解码、分发与下游消费，测试机未绑核、未隔离 CPU、未开 hugepage，不能当作 Wire-to-Process。

## 7. 长时、可靠性与资源结果

| 场景 | 关键实测 | 状态 |
| --- | --- | --- |
| 30 分钟抖动 | 900,000,000 发布，899,997,020 消费，2,980 丢失；p50/p99/p999=441/897/16,383ns，max=2,660,159ns，标准差=5,934.231ns | failed |
| 1 小时稳态 | 1,800,000,000 发布，1,799,795,819 消费，204,181 丢失；吞吐 500,000.000237/s；p50/p99/p999=451/1,201/16,383ns，max=7,213,976ns | failed |
| 60 秒 3 倍风暴 | 90,000,000 发布/消费，0 丢失，1,500,000.009/s；基线/风暴 p99=1,131/1,115ns | passed |
| 慢消费者 | 慢消费者仅消费 64、丢失 999,936；正常消费者 1,000,000 全部消费；正常 p99=1,448ns，基线=890ns | failed |
| 热更新 | 更新调用 17,615ns，在途 9 条；pre/near/post p99=824/1,379/824ns，无丢失、无错路由 | failed |
| 主备切换 | 两路各接受 1,000,000；20.282791ms，lost=0，order_errors=0 | passed |
| 异常流量 | 1,500,000 输入，1,000,000 输出事件；重复/拒绝/缓冲各 250,000；字段、哈希、顺序和告警错误均 0 | passed |
| 实时/回放 | 各 1,000,000 事件；字段/哈希/顺序错误 0；两边哈希均 `2791302409648618775` | passed |
| 全字段分发 | 3 消费者、3,000,000 次全部匹配；丢失、超时、字段、哈希、顺序错误均 0 | passed |
| 30 秒资源短测 | 124,819,997 全部消费；CPU 99.932864%，上下文切换 326 次/30 秒=10.866616/s；RSS +131,072 字节 | failed |

回放日志的 `journal_dropped=84` 与 `append_retries=84` 是首次异步 append 背压后的成功重试；最终 `journal_accepted=journal_written=1,000,000`、`append_failures=0`，不是事件丢失。

原始数据：`jitter.json`、`steady.json`、`storm.json`、`slow_consumer.json`、`hot_update.json`、`failover.json`、`anomaly_traffic.json`、`replay_consistency.json`、`field_consistency.json`、`resource_short.json`。

## 8. Sanitizer 与仓库门禁

| 门禁 | 结果 | 证据 |
| --- | --- | --- |
| Release 构建 | passed | `final_build.log` |
| Release 全量 CTest | 23/23 passed | `ctest.log` |
| ASan 核心/协议/QuickFIX/WT | 17/17 passed，启用 leak 检测 | `asan_build.log`、`asan_ctest.log` |
| UBSan 同一范围 | 17/17 passed，`halt_on_error=1` | `ubsan_build.log`、`ubsan_ctest.log` |
| TSan 项目核心范围 | 16/16 passed | `tsan_build.log`、`tsan_ctest.log` |
| QuickFIX 会话 TSan | **failed**：上游 `FIX::Mutex::lock()` 对 `FIX::Session::s_mutex` 内部计数的数据竞争 | `tsan_fix_session.log` |
| `./shifu check:source` | passed | `check_source.log` |
| `./shifu docs:check` | **failed**：22 个 Markdown 错误；`design.md`/`require.md` 各 1 个 MD047，其余位于 lib/spec/第三方文档，本报告无报错 | `docs_check.log` |
| `./shifu docs:prose:required` | **blocked**：Docker 不可用（`spawnSync docker ENOENT`），Vale 未启动，不计为通过 | `docs_prose_required.log` |

ASan 初次沙箱运行因预加载顺序导致 16 个原生测试无法启动，单独保存在 `asan_ctest_sandbox.log`，不计为代码结果；相同测试在无沙箱预加载环境中 17/17 通过。Sanitizer 范围不包含 8.25GB 全扫和厂商 SO 在线/dry-run，因此不宣称厂商 SDK 的 ASan/UBSan/TSan 通过。

## 9. Blocked 与 not-run 清单

### blocked

1. NIC 硬件时间戳、网卡收到报文到策略进程的硬件端到端延迟。
2. 多机/同机架/跨机架 PTP 组播延迟和物理带宽占用。
3. RDMA、DPDK、Solarflare Onload 及生产内核旁路环境。
4. perf L1d/L2/TLB 命中率：当前权限为 4，实际探测不可用。
5. 未提供凭据或服务的真实 CTP/OpenCTP/XTP、飞马、易盛、第三方行情联调。
6. 真实 ClickHouse/DolphinDB、Kafka/RabbitMQ/WebSocket 服务联调；本地适配器契约测试不替代服务验收。

### not-run

1. 24 小时稳态丢包率。
2. 72 小时满负荷长稳、72 小时内存增长。
3. 本轮重构后的外部在线行情复验和生产网络故障注入。

## 10. 证据目录

所有本轮原始文件位于 `build/release/evidence/`：

- 正式 JSON：`internal.json`、`shm.json`、`throughput.json`、`scaling.json`、`slow_consumer.json`、`hot_update.json`、`failover.json`、`anomaly_traffic.json`、`replay_consistency.json`、`resource_short.json`、`field_consistency.json`、`storm.json`、`jitter.json`、`steady.json`。
- 正式命令：`formal_runner.log`。
- 构建和功能：`final_build.log`、`ctest.log`。
- Sanitizer：`asan_*`、`ubsan_*`、`tsan_*`。
- 环境和门禁：`environment.log`、`shifu_doctor.log`、`perf_probe.log`、`check_source.log`、`docs_check.log`、`docs_prose_required.log`。

## 11. 2026-12-09 系统级调优复测与调频 A/B

### 11.1 目的、范围与口径

- 目的：对 CPU 隔离、绑核、调频、SMT、C-state、大页、内存锁定、perf 权限和背景负载做系统级调优；先通过 A/B 选出最优调频配置，再重新执行 `md_acceptance` 全场景。
- 每套配置执行一次 `--scenario all`：`--messages 1000000 --rounds 5 --jitter-seconds 60 --steady-seconds 60 --storm-seconds 10 --cpu 2 --consumer-cpu 3 --mlock`。
- **jitter / steady 为 60s 快速版**（JSON 中 `duration_seconds=60`），字段名仍为 `jitter_30m` / `steady_1h`；不是正式 30 分钟 / 1 小时结论。
- 最终配置证据：`evidence/best_quick/all.json`；A/B 证据：`evidence/ab_2026-12-09/{restored,tuned}/`；早期 SMT off/on 证据：`evidence/tuned_smt_off_quick/`、`evidence/tuned_smt_on_quick/`。
- 微基准 `md_benchmark --build-mode Release` 在最终配置下执行；未绑核时会与 IDE 抢占 housekeeping 核并出现 TCP 丢帧，改绑隔离核 `taskset -c 3-7,11-15` 后完成。

### 11.2 A/B：调频配置

A/B 只切换 governor / EPP / C-state，其余（SMT on、isolcpus、hugepages、perf、memlock、绑核）保持一致；两阶段各静置 180s 后运行。

| 指标 | restored：powersave + balance_performance + C-state on | aggressive：performance + EPP performance + C-state off |
| --- | --- | --- |
| 静置后 Package 温度 | 57°C | 99°C |
| internal p50 | 123–137ns | 184–187ns |
| internal p999 | 540–1,738ns | 4,870–5,128ns |
| internal 轮次 | 4/5 passed | 0/5 passed |
| 峰值吞吐 | 2.79M–3.80M msg/s，0 丢失 | 2.27M–2.41M msg/s，0 丢失 |
| perf 推算单核频率 | 约 4.37GHz | 约 3.50GHz |

结论：`performance` + EPP `performance` + 关 C-state 会让笔记本静置后仍保持 99°C，单核从约 4.4GHz 降到约 3.5GHz，延迟和吞吐一起退化，**该配置被否决**。最终采用 restored 配置。

补充（aggressive 配置下的 SMT 对照）：SMT off 峰值 2.41M–2.69M、jitter stddev 10,298ns；SMT on 峰值 1.99M–2.04M、jitter stddev 773ns。最终配置统一使用 SMT on。

### 11.3 最终配置与实际生效项

| 项目 | 状态 | 配置 |
| --- | --- | --- |
| CPU 隔离 | 已开启 | `isolcpus=2-7,10-15 nohz_full=2-7,10-15 rcu_nocbs=2-7,10-15 irqaffinity=0-1` |
| CPU 绑核 | 已开启 | `--cpu 2 --consumer-cpu 3` |
| 调频 | powersave | `scaling_governor=powersave`、EPP `balance_performance`、`no_turbo=0` |
| SMT | on | 8 核 16 线程 |
| C-state | 开启 | 静置后 Package 57–69°C |
| 大页 | 已启用 | `vm.nr_hugepages=1024`（2 MiB × 1024 = 2 GiB） |
| 内存锁定 | 已启用 | `limits.d` 放开 memlock；`--mlock` 调用 `mlockall`，无失败告警 |
| perf | 已放开 | `kernel.perf_event_paranoid=1`、`kernel.perf_event_mlock_kb=2048` |
| 背景负载 | 限制在 housekeeping | 未绑定的桌面/IDE 进程落在 CPU 0-1、8-9 |

### 11.4 最终配置全场景结果

| 场景 | 结果 |
| --- | --- |
| `internal` 五轮 | p50 129.5–145.1ns、p99 399.8–995.0ns、p999 555.3–1,735.4ns、max 19.2–45.1µs；1/5 passed，2–5 轮 p99 超 500ns；failed |
| `shm` 五轮 | p50 355–371ns、p99 398–451ns、p999 887–1,660ns、max 22.2–165.4µs；failed（p999） |
| `latency_breakdown` | 接入 15/16/57ns，分发 203/315/843ns，投递 490/3,788/16,383ns，e2e 713/4,010/16,383ns；passed |
| `peak_throughput` | 2.54M–3.59M msg/s，五轮 0 丢失；passed |
| `jitter`（60s） | 30,000,000 条、0 丢失；p50 446 / p99 1,448 / p999 16,383ns；max 183.5µs、stddev 756ns；passed |
| `steady`（60s） | 30,000,000 条、0 丢失；p50 474 / p99 1,438ns；max 193.7µs；passed |
| `storm_3x`（10s） | 15,000,000 条、0 丢失；基线→风暴 p99 1,487→2,322ns；failed |
| `consumer_scaling` | 1 消费者 passed；2/5/10/20 failed（10 丢 9,957，20 丢 2,459,797）；failed |
| `slow_consumer` | 正常消费者 p99 805ns vs 基线 1,384ns（−40%）；passed |
| `hot_update` | 更新调用 6,677ns、在途 0、near/post 未超阈；passed |
| `failover` | 20.6ms、lost=0；passed |
| `anomaly_traffic` / `replay_consistency` / `field_consistency` | 全部 passed；字段/哈希/顺序错误 0 |
| `resource_short`（30s） | CPU 100%、上下文切换 2.6 次/秒、RSS 增量 0；passed |

`overall_status` 仍为 `failed`，失败项集中在 `internal` p99/p999、`shm` p999、`storm_3x` p99、`consumer_scaling`；`slow_consumer` 与 `hot_update` 在最终配置下转为通过。

### 11.5 微基准（最终配置）

| 场景 | 中位数吞吐 | p50 | p99 | p999 | 目标 |
| --- | ---: | ---: | ---: | ---: | --- |
| `custom_decode` | 3,708,430 msg/s | 254ns | 260ns | 467ns | met |
| `custom_tcp_one_consumer` | 729,160 msg/s | 2.14ms | 4.28ms | 5.53ms | not met（p99 >100µs） |
| `custom_tcp_kernel_latency` | 81,656 msg/s | 35.9µs | 54.2µs | 77.5µs | met |
| `custom_tcp_journal` | 321,880 msg/s | 4.31ms | 13.23ms | 17.26ms | not met（p99 >250µs） |
| `dispatcher_three_fast_one_slow` | — | — | — | — | 门禁 failed：慢消费者拖慢 >20% |
| `journal_replay` | 1,114,412 rec/s | — | — | — | met，哈希一致 |

`custom_tcp_one_consumer` 与 `dispatcher_three_fast_one_slow` 反映了 powersave 的取舍：单线程与分发主线延迟更好，但突发 TCP 和慢消费者隔离不如 performance 配置（后者在 aggressive 配置下拖慢 10.76%）。

### 11.6 perf 缓存统计

`kernel.perf_event_paranoid=1` 后 `perf stat` 可用。对 `md_acceptance --scenario internal --messages 2000000 --rounds 1 --cpu 2` 采集：

| 事件 | 数值 |
| --- | ---: |
| cycles | 3,345,558,990 |
| instructions | 4,349,041,382 |
| IPC | 1.30 |
| L1-dcache-loads | 976,417,764 |
| L1-dcache-load-misses | 59,901,875（6.13%，命中率 93.9%） |
| branches | 771,511,217 |
| branch-misses | 6,676,999（0.87%） |

按 cycles / elapsed 折算单核约 4.26GHz；L1d 命中率 93.9%，低于 99% 参考，仍标记未达标；该统计包含进程启动与内核时间，不是纯热循环口径。

### 11.7 恢复系统

如果不再需要调优状态，按以下命令恢复：

```bash
sudo ./scripts/bench_env.sh restore
sudo sysctl -w vm.nr_hugepages=0
sudo sysctl -w kernel.perf_event_paranoid=4
sudo sysctl -w kernel.perf_event_mlock_kb=516
sudo rm -f /etc/security/limits.d/99-md-bench.conf
# 移除 isolcpus/nohz_full/rcu_nocbs/irqaffinity 后重新生成 GRUB 并重启
sudo sed -i 's/ isolcpus=2-7,10-15 nohz_full=2-7,10-15 rcu_nocbs=2-7,10-15 irqaffinity=0-1//' /etc/default/grub
sudo update-grub && sudo reboot
```

### 11.8 证据

- 最终配置：`evidence/best_quick/all.json`
- A/B：`evidence/ab_2026-12-09/restored/`、`evidence/ab_2026-12-09/tuned/`（各含 `internal.json`、`throughput.json`、`env_*.txt`、`*.perf.txt`）
- 微基准：`evidence/best_quick/benchmark.txt`、`benchmark_dispatcher.txt`、`benchmark_replay.txt`
- perf：`evidence/best_quick/perf_internal.txt`、`perf_internal.json`
- 早期 SMT 对照：`evidence/tuned_smt_off_quick/all.json`、`evidence/tuned_smt_on_quick/all.json`
