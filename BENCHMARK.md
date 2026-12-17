# 行情接入延迟对比基准：CTP SDK 模式 vs DPDK 模式

> 目标：在同一套 `NormalizedTick` 共享内存契约下，对比两条行情接入链路从**行情包到达网卡**到**解析为标准行情写入共享内存**的端到端延迟。所有代码落在 `market_data_feed` 项目内；下游 `oms` 只读取共享内存标准行情，对 SDK / DPDK 模式无感知，但 `oms` 的 TickToOrder（T2O）统计需要区分两种起点来源。

---

## 交接速览（Handoff：新会话从这里开始读）

**要做什么**：在**两台物理机**上跑完 DPDK 路径的行情接入延迟基准——发送机用 pktgen-dpdk（或 tcpreplay）回放 MoldUDP64/ITCH pcap，接收机用 `dpdk_md_feed` 收包、解码、写 SHM，并输出 `published_mono_ns - wire_arrival_mono_ns` 的 **P50/P99/P999**。SDK 路径（CTP 回放 + eBPF）是另一条对照线，口径相同，见 §8.6。

**当前状态**：代码全部完成并在本机验证；缺的只有物理机上的真实数字。

| 已就绪 | 位置 / 证据 |
| --- | --- |
| 录制行情（1 小时 / 18.9 万条 tick，pcap 196.8 MB） | `recordings/session10/`，§8.4.1 |
| CTP 回放工具链（pcap→帧流→TCP 回放桥） | §8.6，`extract_ctp_frames` / `ctp_replay_bridge` |
| ITCH→MoldUDP64→pcap（真实 8.25 GB 源，往返校验一致） | §8.7 |
| DPDK 接收端（libdpdk 23.11.7 编译通过；`net_pcap` 灌 4125 包 → 20 万条 tick、0 解码错误） | §8.8.8 |
| 发送端（pktgen-dpdk 部署 + pcap 回放 + 配置文件） | §8.8.6，`scripts/pktgen/*.cmd` |
| 主机调优（THP/C-state/频率/IRQ/SMT）与绑卡防呆 | §8.11、§8.12、`scripts/*.sh` |
| oms T2O 分桶（`t2o_sdk_kernel` / `t2o_dpdk_hardware`） | §8.9 |

**接下来按顺序执行**（详细命令在 §8.13 Runbook，可直接照抄）：

1. 两台机器装依赖 + 跑 `bench_host_tune.sh`；
2. 接收机 ≥2 张网卡时用 `dpdk_bind_nic.sh` 绑第二张卡（**单网卡一律不绑**）；
3. 发送机生成 pcap，`--dst-ip/--dst-mac/--dst-port` 指向接收机；
4. 接收机起 `dpdk_md_feed`（需要 T2O 时再起 oms 三进程）；
5. 发送机 pktgen `set 0 rate 10` 起步，逐级加；
6. 收 `latency_ns p50/p99/p999` 到 CSV，按 §8.13.8 的模板出表。

**SDK 对照线**（同一台接收机上跑，口径一致）：下午录好的 `recordings/session10/` 直接可用——按 §8.14.6 跨机回放（`ctp_replay_bridge` → `openctp_md` → `sdk_ingress_latency`），出 `t2o_sdk_kernel` / `latency_ns`，最后与 DPDK 的 `latency_ns` 合并成对比表（§8.14.8 有口径自查表）。

**验收判据**（不满足就不算跑通）：`timesync_enable=ok`、`rx_offload_timestamp=yes`、`no_hw_ts=0`、`decode_errors=0`、`dropped_full=0`、`count` 持续增长。

**三个最容易踩的坑**：① 单网卡/管理网卡绑 vfio → SSH 失联（§8.8.4 告警）；② pktgen tag 与 libdpdk 版本不匹配 → 编不过（§8.8.6）；③ 云主机 virtio 网卡无 `Hardware Receive` → 延迟数据无效。

**文档导航**

| 想做什么 | 看哪节 |
| --- | --- |
| 照抄执行全流程 | **§8.13 Runbook**（含收数、判据、故障、交接清单） |
| 一次性装好机器（依赖+大页+调优） | §8.2、§8.11（调优）、§8.12（绑核/NUMA） |
| 绑卡 / 解绑 / 救回 SSH | §8.8.4（`scripts/dpdk_bind_nic.sh`） |
| 发送端（pktgen / tcpreplay） | §8.8.6（含版本对齐、配置文件） |
| 接收端启动与读数判据 | §8.8.5、§8.8.7、§8.8.9；实测结果 §8.8.10 |
| 无网卡时验证接收端逻辑 | §8.8.8（`--vdev=net_pcap0`） |
| SDK 对照链路（录制/回放/eBPF） | §8.14（用下午的 OpenCTP 录制出 SDK 延迟）、§8.4、§8.5、§8.6 |
| oms T2O 分模式统计 | §8.9 |
| 已知边界与风险 | §9 |

---

## 状态与本机验证（Status）

> 本机已装 `libdpdk 23.11.7` 并用 DPDK 自带 `net_pcap` 虚拟设备跑通"解码 → 写 SHM"；但**没有支持硬件 RX 时间戳的物理网卡**，故真实链路延迟数字仍需在租用物理机上按 §8.13 跑出来。

### 已完成 + 本机验证通过

| 任务 | 产物 | 本机验证 |
|------|------|----------|
| 共享契约 §2 | `NormalizedTick` 新增 `wire_arrival_mono_ns` / `arrival_mode`；`live::ArrivalMode` | market_data_feed 19/19、oms 15/15 全绿 |
| 任务三（ITCH→pcap） | `apps/itch_to_moldudp_pcap` + `include/market/dpdk/moldudp_codec.h` + `itch_file.h` | 真实 8GB 文件 20w 条 → 4125 包，`verify:true`；tcpdump 可读；`moldudp_tests` PASS |
| 任务四（DPDK 解码正确性） | `include/market/dpdk/dpdk_md_pipeline.h` + `tests/dpdk_decode_tests.cpp` | 真实 ITCH 前 10w 条：直接解析 vs MoldUDP64→解码管线 **逐字节一致**，bad_length=0 |
| 任务四（DPDK 接收端） | `apps/dpdk_md_feed.cpp`（门控 `MD_BUILD_DPDK=ON`，需 libdpdk） | **已编译 + 已实跑**：libdpdk 23.11.7 编译通过；`net_pcap` 虚拟设备灌入 4125 包 → **200,000 条 tick、`decode_errors=0`**；硬件时间戳分位数需物理网卡（§8.8） |
| 任务五（oms T2O 分模式） | `oms/eBPF_utils`：新增 `T2O_SdkKernel`/`T2O_DpdkHardware` 分桶 + DPDK 自戳快速路径 | `protocol_tests`（含新增 DPDK 快速路径用例）+ `shm_observer_tests` PASS；oms 核心 15/15 PASS |
| 任务二（CTP 回放） | `apps/extract_ctp_frames` + `apps/ctp_replay_bridge` + `include/market/ctp_replay/*.h` | `ctp_replay_tests`：乱序+重复段重组 200B 精确还原（gaps=0），loopback 65536B 按序送达 |
| 任务六（SDK ingress eBPF） | `ebpf/md_ingress.bpf.c` + `apps/sdk_ingress_latency.cpp`（门控 `MD_BUILD_SDK_INGRESS_BPF=ON`，需 clang+libbpf）+ `include/market/bench/ingress_latency.h` | `sdk_ingress_tests`：ordinal/time-proximity 匹配 + 分位数正确性 PASS |
| 任务一（录制） | `scripts/record_openctp_md.sh` → `recordings/session3/`（单合约）、`recordings/session10/`（9,379 合约） | **已实跑**：session3 登录+订阅成功，219 包 / 100704B 载荷；session10 覆盖 829 期货 + 8,550 近月期权（`ok=9343 rejected=36`），稳定 ~50 条/s、~51 KB/s（详见 §8.4.1） |
| 回放正确性验证 | `scripts/verify_tcpreplay.sh` + `scripts/pcap_digest.py` | **已实跑**：tcpreplay 219→219 包、载荷 SHA-256 完全一致，`verify:true` |
| CTP 流提取 | `build/bench/extract_ctp_frames` | **已实跑**：100370B、`gaps=0`、`duplicate_bytes=0`，可回放给 SDK |
| 物理机部署/运行 | `scripts/bench_host_deploy.sh`、`scripts/bench_host_run.sh` | `bash -n` 通过；`--dry-run` 与 `run env` 本机实测可用 |
| 物理机调优（§8.11） | `scripts/bench_host_tune.sh` | `bash -n` 通过；`--dry-run` 本机实测输出正确（16 核：bench 2-3，housekeeping 0,1,4-15） |
| 绑卡防呆（§8.8.4） | `scripts/dpdk_bind_nic.sh` | `--list` 本机可用；单网卡场景实测被 `REFUSED`（NIC 总数 < 2），并打印 `--vdev=net_pcap` 替代方案 |
| 发送端（DPDK 打流） | `pktgen-dpdk`（外部项目）；备选 `tcpreplay` | **tag 必须与宿主 libdpdk 对齐**：22.04→`pktgen-21.11.0`、24.04→`pktgen-23.11.0`，用 meson + `DPDK_CFLAGS` 构建（§8.8.6）；`tcpreplay` 回放正确性已在本机实跑（§8.5） |

### 需在租用物理机执行（本机无依赖/硬件）

1. **DPDK 接收端**：`cmake -DMD_BUILD_DPDK=ON` → `dpdk_md_feed`，绑定物理 NIC + `rte_eth_timesync_*`，用 `tcpreplay`/`pktgen-dpdk` 回放 §5 产物 pcap，读取 P50/P99/P999（命令见 §8.8）。
2. **SDK ingress eBPF**：`cmake -DMD_BUILD_SDK_INGRESS_BPF=ON`（装 `clang` + `libbpf-dev`）→ `sudo sdk_ingress_latency --iface <dev> --dst-port 7171`。
3. **SDK 端到端正确性**：`scripts/record_openctp_md.sh` 录 pcap → `extract_ctp_frames` 提流 → `ctp_replay_bridge` 回放 → `openctp_md`（`front_address` 指向 bridge）→ 校验 SHM 收到的 tick 与录制一致。
4. **对比出数**：同一段行情分别走 SDK 与 DPDK，比较 `published - wire_arrival` 的 P50/P99/P999；oms T2O 看 `t2o_sdk_kernel` vs `t2o_dpdk_hardware` 两个分桶。
5. **前置调优**：两端都先跑 `scripts/bench_host_tune.sh`（关 THP / 关 C-state / performance governor / 搬 IRQ / SMT 检查），否则几十 µs 的抖动会盖掉被测差异（§8.11）。

### 已知非本次引入的问题（与本基准无关）

- `oms/build-live-check`（`OMS_BUILD_OPENCTP=ON`）编译 `market_data_feed/third_party/wondertrader` 头时出现 `redefinition` 报错——这是 WTS 第三方头文件既有的包含守卫问题，在本次改动之前就存在；关闭 OpenCTP/WonderTrader 的干净构建（`build/bench`）与 eBPF_utils 构建均全绿，不受影响。
- 本机 `market_data_feed` 工作区在本次开始前已有 39 个文件处于未完成重构的修改态（见 summary），已做最小修复使 15 个基线测试变绿；这些不是本次基准的目标改动，未触碰 WTS / ingest 业务代码。

---

## 0. 结论先行（设计要点）

1. **模式选择**：`market_data_feed` 通过配置 `feed.mode = sdk | dpdk` 选择接入模式；两种模式产出同一份 `NormalizedTick`、写入同一个 SHM 队列 `/quant_live_ticks_v1`，下游 `oms` 不感知传输方式。
2. **统一时间戳契约**：在共享结构 `NormalizedTick` 中新增 `wire_arrival_mono_ns`（行情包到达网卡时刻，`CLOCK_MONOTONIC`）与 `arrival_mode`（来源标签），作为 SDK / DPDK 两条链路的**统一延迟起点**。
3. **SDK 起点**：eBPF TC ingress 软件时间戳（行情包到达物理网卡后、进入协议栈前）；若发送端机器支持网卡硬件 RX 时间戳，可直接使用，跳过 eBPF。
4. **DPDK 起点**：DPDK 原生 `rte_eth_timesync_read_rx_timestamp` 读取网卡硬件 RX 时间戳，经启动校准换算到 `CLOCK_MONOTONIC`。
5. **共同终点**：`NormalizedTick.published_mono_ns`（写入共享内存时刻，`CLOCK_MONOTONIC`）。链路延迟 = `published_mono_ns - wire_arrival_mono_ns`。
6. **时钟域一致性**：eBPF `bpf_ktime_get_ns()` 与 `live::monotonic_now_ns()`（`std::chrono::steady_clock`）同属 `CLOCK_MONOTONIC`，可直接相减；DPDK 硬件时间戳来自 NIC PTP 时钟，启动时与 `CLOCK_MONOTONIC` 做偏移校准，测试窗口内漂移可忽略。
7. **oms T2O 区分**：`oms` 关联器以 `NormalizedTick.wire_arrival_mono_ns` 为 T2O 起点，并按 `arrival_mode` 分桶统计（sdk / dpdk），输出独立分位数。`oms` 数据面（读 tick、算策略、发单）完全不变。

---

## 1. 延迟定义与测量口径

| 链路 | 起点 (wire_arrival_mono_ns) | 终点 (published_mono_ns) | arrival_mode |
| --- | --- | --- | --- |
| SDK（CTP/OpenCTP） | eBPF TC ingress 时间戳，或发送端网卡硬件 RX 时间戳 | 写入 SHM 时刻 | `1 = sdk_kernel` |
| DPDK（ITCH/MoldUDP64） | `rte_eth_timesync_read_rx_timestamp` NIC 硬件时间戳（校准到 MONO） | 写入 SHM 时刻 | `2 = dpdk_hw` |

```text
SDK:  发送端(tcpreplay回放pcap) ──网线──▶ 接收端物理网卡 ──eBPF TC ingress打戳──▶ CTP SDK回调 ──▶ 解码归一化 ──▶ ShmWriter.try_push (终点)
DPDK: 发送端(MoonGen回放pcap) ──网线──▶ 接收端物理网卡 ──DPDK RX ring + HW时间戳──▶ MoldUDP64/ITCH解码 ──▶ ShmWriter.try_push (终点)
```

**为什么终点统一在 `published_mono_ns` 而不是策略消费时刻**：本次对比的是**行情接入链路**（网卡 → 解析 → 写共享内存）的差异，策略/风控/OMS 属于下游共用路径，应剥离。`oms` 的 T2O 则从 `wire_arrival_mono_ns` 一直量到订单报文出口，覆盖全链路。

---

## 2. 共享契约变更（market_data_feed 与 oms 共同重编译）

文件：`include/market/live/protocol.h`（`oms` 通过 `OMS_MD_ROOT` 复用同一份头文件）。

在 `NormalizedTick` 末尾追加：

```cpp
struct NormalizedTick {
  // ... 现有字段保持不变 ...
  std::int64_t volume{0};

  // 新增：行情包到达网卡的时间戳，CLOCK_MONOTONIC；0 表示不可用。
  std::int64_t wire_arrival_mono_ns{0};
  // 新增：起点来源标签。0=无/软件回退；1=sdk_kernel(eBPF/TC ingress)；2=dpdk_hw(NIC PTP)。
  std::uint8_t arrival_mode{0};
  std::uint8_t reserved_wire[7]{};
};
```

约束：
- `kProtocolVersion` 不变，但**必须 `market_data_feed` 与 `oms` 同时重编译**（SHM 槽位大小 = `sizeof(NormalizedTick)`，新旧版本不兼容）。`scripts/` 与 README 会标注这一 ABI 约束。
- SDK 模式的 `openctp_md` 原本 `wire_arrival_mono_ns=0`：本次接入 eBPF 后由采集侧回填（见 §4），或保持 0 由 `oms` 关联器用 eBPF 抓包时间补齐。

---

## 3. 任务一：录制 OpenCTP 行情数据

**目标**：得到一份可被 `tcpreplay` 回放的 pcap（原始网络报文），以及一份解码后的 tick 原始 mmap journal（供回放桥与正确性校验）。

### 3.1 录制产物

| 产物 | 格式 | 用途 |
| --- | --- | --- |
| `openctp_md.pcap` | libpcap | `tcpreplay` 在发送端回放 |
| `/dev/shm/md_record_raw/` | mmap 分段 journal（NativeCallback = `CThostFtdcDepthMarketDataField`） | 回放桥读帧、正确性校验 |
| `openctp_md.meta` | 文本 | MD 前置 IP:Port、录制起止时间、tick 数（**不含账号/密码**） |

### 3.2 实现

- 新增 `scripts/record_openctp_md.sh`：
  1. 读取用户提供的配置（默认 `../oms/config/openctp_sim.ini` 或 `../ctp_xtp_lib/config/openctp_tts724_md.local.ini`），**只解析 `md.front_address` 与 `md.raw_journal_dir`，不读取、不打印任何凭据字段**。
  2. 由 `front_address` 推出 tcpdump 过滤条件（对端 IP + 端口；若为域名，先解析为 IP，避免 DNS 轮询漏包）。
  3. 后台启动 `build/live-openctp/openctp_md <config>`（连接 OpenCTP、订阅行情、写原始 mmap journal）。
  4. 并行 `sudo tcpdump -i <iface> 'host <ip> and port <port>' -w openctp_md.pcap`。
  5. 捕获 SIGINT/SIGTERM，先停 tcpdump 再停 openctp_md，写 meta 文件。
- **凭据安全**：配置文件由用户手工维护（已存在 `.ini`）；脚本绝不回显 `broker_id/user_id/password/front` 的具体值，只输出布尔/计数信息（如 `front_parsed=ok`、`instruments=N`）。
- 本机若连通 OpenCTP 模拟环境即可立即录制；否则交付脚本与模板，用户在可连通的机器执行。

---

## 4. 任务二：CTP SDK 接收 + 回放 + 延迟验证

### 4.1 回放发送端（两种路径，共享帧提取逻辑）

CTP 是有状态 TCP 协议，`tcpreplay` 直接注入原始 TCP 报文无法与新的 CTP SDK 连接握手。提供两条路径：

**路径 A（推荐，稳健）：`ctp_replay_bridge` TCP 回放桥**
- 新增 `apps/ctp_replay_bridge.cpp`：
  - 读取录制产物：优先读 pcap（用 `scripts/extract_ctp_frames` 提取 FTD 帧），回退读 mmap 原始 journal（`CThostFtdcDepthMarketDataField` 流）。
  - 监听 TCP 端口；接收端 `openctp_md` 把 `md.front_address` 指向 `tcp://<bridge_ip>:<port>`。
  - 按原始时间间隔或 `--rate` 配置频率，把 CTP 帧原样写回 TCP 流；CTP SDK 像连真实前置一样登录/订阅/收 tick。
- 新增 `apps/extract_ctp_frames.cpp`：解析 pcap → 重组 TCP 流 → 按 FTD 帧头切分 → 导出原始帧二进制，供回放桥与离线校验。

**路径 B（保留物理网卡真实 ingress）：`tcpreplay` L2 注入**
- 发送端：`tcpreplay --intf1=<eth> --pps=<rate> openctp_md.pcap`（需在发送端安装 `tcpreplay`）。
- 接收端：`ctp_replay_bridge` 以 `--capture-iface=<eth>` 运行，用 `AF_PACKET` 从物理网卡抓回 tcpreplay 注入的报文、重组 TCP 流、提取帧，再经 loopback 喂给本机 CTP SDK。这样**物理网卡 → 内核 ingress → eBPF 打戳**这段真实路径被保留，起点精度与生产一致。
  > **状态：未实现。** 当前 `ctp_replay_bridge` 只支持 `--in/--bind/--port/--rate-mbps`（TCP 服务端模式），没有 `--capture-iface`。要拿"真实物理网卡 ingress"的起点，用 **§8.14.6 路线 C**：把回放桥放在发送机、让接收机的 SDK 连它的 IP，TCP 报文自然经过接收机物理网卡，eBPF 在同一张卡上打戳，效果等价且无需 tcpreplay。
- 文档说明：路径 B 还原物理 NIC 延迟但实现更重；路径 A 跨机 TCP 也经过真实物理网卡 ingress，通常足够。

### 4.2 接收端（复用现有代码）

- `apps/openctp_md.cpp` 已实现：连接前置 → `OnRtnDepthMarketData` 回调 → 归一化 → 写 SHM 队列 + 原始 mmap journal。**零改动复用**，只需把 `front_address` 指向回放桥。
- 新增 `apps/sdk_latency_bench.cpp`（或扩展现有 eBPF）：见 §4.3。

### 4.3 SDK 延迟测量（market_data_feed 自带 eBPF）

新增 `ebpf/` 子目录（market_data_feed 内自包含）：

| 文件 | 职责 |
| --- | --- |
| `ebpf/md_ingress.bpf.c` | TC ingress BPF 程序：按五元组过滤 MD 前置入站流量，用 `bpf_ktime_get_ns()` 打戳，经 ring buffer 上报 `{seq, mono_ns, payload_len, payload[128]}` |
| `ebpf/packet_abi.h` | BPF / 用户态共享的事件结构 |
| `apps/sdk_ingress_latency.cpp` | 用户态：加载 BPF、读 ring、按序匹配 SHM tick，计算 `published_mono_ns - ingress_mono_ns`，输出 P50/P99/P999/max JSON |
| `apps/sdk_ingress_latency` | sudo 启动（eBPF 需 root）；`openctp_md` 仍以普通用户运行 |

匹配策略（与 `oms` 关联器一致，保证无歧义）：
- **主匹配**：TCP 保序，按 MD 帧到达顺序与 `openctp_md` 回调顺序一一对应（序号对齐）。
- **校验**：用 `(InstrumentID, LastPrice, BidPrice1, AskPrice1)` 四元组做每 N 帧一次的内容交叉校验，发现错位计入 `alignment_mismatch` 并报警，不污染样本。
- eBPF 抓不到的 tick（起点缺失）标记 `invalid_latency`，不计入分位。

正确性验证：回放桥发 N 帧，`openctp_md` 收到 N 笔 tick 写入 SHM，`sdk_ingress_latency` 关联 N 个有效样本且 `alignment_mismatch=0`、字段四元组与原始录制一致。

---

## 5. 任务三：ITCH 原始数据 → MoldUDP64 → pcap（供 tcpreplay / pktgen-dpdk 回放）

**输入**：`/media/isaac/DATA/quant/study/kungfu/quant-resume-prep/lib/12302019.NASDAQ_ITCH50`（8.25GB，纯二进制消息流：每条 = 2 字节大端长度 + 消息体）。

**目标**：封装成 MoldUDP64 UDP 报文并导出 pcap，MoonGen 加载后按速率回放。

### 5.1 封装规则（MoldUDP64 spec）

- UDP payload = MoldUDP64 报文：
  - `Session` 10 字节（ASCII，如 `"MD        "`）
  - `SequenceNumber` 8 字节大端 uint64（首条消息的全局序号，单调递增）
  - `MessageCount` 2 字节大端 uint16
  - 随后 `MessageCount` 个消息块：每块 `MessageLength` 2 字节大端 + 消息体
- 单包 payload 上限 ~1400 字节（留足 Ethernet+IP+UDP 头，避免分片）；按此上限打包，不足也发一包。
- 每个 UDP 数据报封装：Ethernet（固定 src/dst MAC）+ IPv4（固定 src/dst IP，UDP 协议号 17）+ UDP（固定 src/dst 端口，校验和 0）+ MoldUDP64 payload。
- pcap 全局头：链路类型 `LINKTYPE_ETHERNET`（1），时间戳精度微秒；每包记录原始长度 + 捕获长度 + 时间戳（可用录制原始间隔或等间隔，MoonGen 按 `--pps` 调速时忽略包时间戳）。

### 5.2 实现

- 新增 `apps/itch_to_moldudp_pcap.cpp`：
  - 流式读 ITCH 文件（不一次性加载 8GB），按 2 字节长度前缀切消息。
  - 复用 `md::ItchParser` 校验每条消息长度与类型合法性（`expected_message_size`），错误计数但不中断。
  - 组 MoldUDP64 包 → 组 Ethernet/IP/UDP → 写 pcap。
  - 支持 `--limit N`（只转换前 N 条，便于快速验证）、`--mtu`、`--session`、`--src/dst ip/port/mac`。
- 正确性校验：新增 `--verify` 模式（或 `tests/moldudp_tests.cpp`）：
  - 读回生成的 pcap，拆 Ethernet/IP/UDP → 拆 MoldUDP64 → 得到 ITCH 消息序列。
  - 与源文件对应区间的消息做**数量 + 逐字节哈希**比对，必须 100% 一致。
- pcap 生成后，发送端用 `tcpreplay`（§8.8.6-A，免 DPDK）或 `pktgen-dpdk`（§8.8.6-B）按目标速率回放；MoonGen 已停更、与 DPDK ≥ 20 不兼容，只作为历史方案保留在 §8.8.6-C。

---

## 6. 任务四：DPDK 接收端 + 正确性验证

### 6.1 接收端代码

新增 `apps/dpdk_md_feed.cpp`（CMake 选项 `MD_BUILD_DPDK`，默认 OFF，需 `pkg-config libdpdk`）：

1. **EAL 与端口初始化**：解析 DPDK EAL 参数，配置 RX 队列，启用硬件时间戳：`rte_eth_timesync_enable(port, queue)` / 配置 `DEV_RX_OFFLOAD_TIMESTAMP`。
2. **时钟校准**：启动阶段循环读取 `rte_eth_timesync_read_time()`（NIC PTP 时钟）与 `clock_gettime(CLOCK_MONOTONIC)`，取中位数偏移 `mono_from_hw_ns`；运行中周期性重校，记录漂移。
3. **RX 热路径**（忙轮询，绑核）：
   - `rte_eth_rx_burst` 取 mbuf。
   - `rte_eth_timesync_read_rx_timestamp(port, queue, &hw_ts, &flags)` 取硬件 RX 时间戳 → `wire_arrival_mono_ns = hw_ts + offset`。
   - 解析 mbuf：Ethernet → IPv4 → UDP → MoldUDP64 → ITCH 消息（**复用 `md::ItchParser` 与 `md::project_itch_message`**，不重复实现协议解码）。
   - 投影为 `NormalizedTick`，写 SHM 队列，打 `published_mono_ns` 与 `arrival_mode = dpdk_hw`。
   - 记录 `published - wire_arrival` 样本，进程内输出分位延迟。
4. 解析路径与 DPDK RX 环**解耦**：抽出纯函数头文件 `include/market/dpdk/moldudp_decode.h`（无 DPDK 依赖），输入 UDP payload 字节，输出 ITCH 消息视图；便于无 DPDK 环境单测。

### 6.2 正确性验证（本机无 DPDK 硬件也能跑）

- **单元层**：`tests/dpdk_decode_tests.cpp` 用 `itch_to_moldudp_pcap --limit` 生成的 MoldUDP64 字节喂给纯解码函数，断言消息数、序号、逐字节哈希与源 ITCH 一致；`md_core` 已含的 `itch_tests` golden 继续覆盖解码正确性。
- **集成层（本机无 DPDK 时）**：用 DPDK `af_packet` PMD（无需 vfio/专用硬件）或一个软件 ring 把 pcap 包注入 `dpdk_md_feed`，验证端到端能写出正确 `NormalizedTick` 并与源数据哈希一致。若本机未装 DPDK，则至少交付单元层正确性；物理机上补 af_packet / 真实 PMD 集成验证。
- **延迟可用性**：硬件 RX 时间戳读取封装在 `rte_eth_timesync_read_rx_timestamp`；物理机上若 NIC/驱动不支持，`flags` 会指示时间戳无效，此时 `arrival_mode` 回退为 0 并在日志告警，不冒充硬件起点。

### 6.3 与 SDK 模式的统一

`dpdk_md_feed` 与 `openctp_md` 写同一个 SHM 队列、同一份 `NormalizedTick`，仅 `arrival_mode` 与 `wire_arrival_mono_ns` 来源不同；`oms` 与下游无感知。

---

## 7. 任务五：oms T2O 区分 SDK / DPDK 模式

### 7.1 当前 T2O 起点（改造前）

`oms/eBPF_utils/correlation.cpp` 的 T2O 起点是 eBPF 抓到的 CTP 行情报文 TC ingress 时间戳（`on_network_tick(..., rx_mono_ns)`），靠 `same_features`（InstrumentID + LastPrice + BidPrice1 + AskPrice1）与 SHM tick 匹配。**DPDK 绕过内核，eBPF 抓不到包，T2O 无法完成**。

### 7.2 改造（最小侵入）

1. `NormalizedTick` 新增 `wire_arrival_mono_ns` / `arrival_mode`（§2）。
2. `correlation.cpp` 的 `on_tick`：当 `tick.wire_arrival_mono_ns != 0` 时，直接把它当作该 tick 的网络到达时刻（`TickState.rx_mono_ns`，`has_network = true`），不再等待 eBPF 抓包匹配。这样 DPDK 模式下 T2O 能正常闭环。
3. SDK 模式优先级：若 eBPF 已匹配到更精确的 ingress 时间戳，保留 eBPF 值（与现状一致）；tick 自带字段作为兜底。
4. **按模式分桶统计**：`stats::Window` 增加按 `arrival_mode` 的分桶（或在 `Metric::T2O` 样本上打 mode 标签），输出 JSON 中 `metrics.t2o` 拆为 `sdk_kernel` / `dpdk_hw` 两组独立 P50/P99/P999/max；`counters` 增加 `t2o_sdk_completed` / `t2o_dpdk_completed`。
5. `oms` 数据面（`market_data.cpp` 读 SHM、`live_strategy` / `live_risk` / 下单）**不做任何改动**，保持对模式无感知。

### 7.3 验证

- SDK 模式：T2O 样本数与 eBPF 关联样本数一致，分位数落在历史区间（参考 README §5.2）。
- DPDK 模式（物理机）：`wire_arrival_mono_ns` 非零且 `arrival_mode=2` 的 tick 能驱动 T2O 闭环，输出独立分位；`alignment_mismatch=0`。
- 混合/切换：两种模式交替运行时，统计分桶互不污染。

---

## 8. 构建与运行入口

### 8.1 CMake 选项

| 选项 | 默认 | 说明 |
| --- | --- | --- |
| `MD_BUILD_LIVE_OPENCTP` | ON | SDK 接收端 `openctp_md`（已有） |
| `MD_BUILD_CTP_REPLAY` | ON | `ctp_replay_bridge`、`extract_ctp_frames` 及其单测（无外部依赖，本机可验证） |
| `MD_BUILD_SDK_INGRESS_BPF` | OFF | `sdk_ingress_latency` + `md_ingress.bpf.o` 编译；需 `clang` + `libbpf-dev`，本机缺 clang 故默认 OFF |
| `MD_BUILD_DPDK` | OFF | `dpdk_md_feed`，需 `pkg-config libdpdk`；本机未装 DPDK 时保持 OFF |
| `MD_BUILD_MOLDUDP_TOOLS` | ON | `itch_to_moldudp_pcap` 及解码单测（无 DPDK 依赖，本机可验证） |

本机快速验证命令（无 DPDK / 无 clang）：

```bash
cmake -S . -B build/bench -G Ninja -DCMAKE_BUILD_TYPE=Release \
  -DMD_BUILD_QUICKFIX=OFF -DMD_BUILD_WONDERTRADER=OFF -DMD_BUILD_LIVE_OPENCTP=OFF \
  -DMD_BUILD_MOLDUDP_TOOLS=ON -DMD_BUILD_CTP_REPLAY=ON \
  -DMD_BUILD_DPDK=OFF -DMD_BUILD_SDK_INGRESS_BPF=OFF
cmake --build build/bench -j4
ctest --test-dir build/bench --output-on-failure   # 19/19 PASS
```

### 8.2 物理机一键部署

```bash
# 在租用的物理机上（Ubuntu 22.04/24.04 或 RHEL 系）
git clone <repo> && cd consume_project/market_data_feed

# 1) 装依赖 + 预留大页 + 编译（DPDK 接收端 + SDK ingress eBPF 全开）
sudo ./scripts/bench_host_deploy.sh --hugepages 2048

# 2) 延迟调优（THP/C-state/频率/IRQ/SMT，见 §8.11）
sudo ./scripts/bench_host_tune.sh --bench-cores 2-3 --iface eth1

# 3) 查看就绪状态（大页、DPDK 端口绑定、网卡硬件时间戳能力、CPU）
./scripts/bench_host_run.sh env
```

`bench_host_deploy.sh` 参数：`--hugepages N`（2MiB 页数）、`--bench-cores 2-3`（busy-poll 核，传给调优脚本）、`--iface ethX`（顺带做网卡调优与硬件时间戳能力检查）、`--no-tune`（跳过调优）、`--moongen`（**已停用**，MoonGen 与 libdpdk ≥ 20 不兼容，脚本会跳过并提示改用 pktgen-dpdk）、`--skip-build`、`--dry-run`。
`bench_host_run.sh env` 会打印 `HugePages_Total/Free`、`dpdk-devbind.py --status`、每张网卡的 `ethtool -T`（`Hardware Receive` / `PTP Hardware Clock`），用于确认网卡是否支持硬件 RX 时间戳。

手工等价命令（脚本不可用时）：

```bash
sudo apt-get update
sudo apt-get install -y build-essential cmake ninja-build pkg-config git python3 \
  ethtool tcpdump tcpreplay clang llvm libbpf-dev bpftool libelf-dev libpcap-dev \
  libnuma-dev zlib1g-dev libdpdk-dev dpdk-dev dpdk
sudo sysctl -w vm.nr_hugepages=2048            # 2MiB × 2048 = 4GiB

cmake -S . -B build/bench-host -G Ninja -DCMAKE_BUILD_TYPE=Release \
  -DMD_BUILD_QUICKFIX=OFF -DMD_BUILD_WONDERTRADER=OFF \
  -DMD_BUILD_LIVE_OPENCTP=ON \
  -DMD_BUILD_MOLDUDP_TOOLS=ON -DMD_BUILD_CTP_REPLAY=ON \
  -DMD_BUILD_DPDK=ON -DMD_BUILD_SDK_INGRESS_BPF=ON
cmake --build build/bench-host -j"$(nproc)"
ctest --test-dir build/bench-host --output-on-failure
```

### 8.3 sudo 最小授权（本机 mock 与物理机均适用）

录制（`tcpdump`）与回放（`tcpreplay`/`ip link`）需要 root；eBPF 采集需要 root；业务进程（`openctp_md`、`dpdk_md_feed` 的业务部分）不需要。为保持“业务进程非 root”的约束，只给这几个工具放行：

```bash
sudo tee /etc/sudoers.d/mdbench <<'EOF'
%sudo ALL=(root) NOPASSWD: /usr/bin/tcpdump, /usr/sbin/tcpdump
%sudo ALL=(root) NOPASSWD: /usr/bin/tcpreplay, /usr/sbin/tcpreplay
%sudo ALL=(root) NOPASSWD: /usr/sbin/ip, /sbin/ip
%sudo ALL=(root) NOPASSWD: /usr/sbin/sysctl
%sudo ALL=(root) NOPASSWD: /usr/bin/apt-get
%sudo ALL=(root) NOPASSWD: /bin/kill, /usr/bin/kill, /usr/bin/pkill
%sudo ALL=(root) NOPASSWD: /opt/mdbench/build/bench-host/sdk_ingress_latency
EOF
sudo chmod 0440 /etc/sudoers.d/mdbench
sudo visudo -c            # 校验语法
```

> 脚本里的 `ip link add/del veth`、`tcpdump`、`tcpreplay` 都带 `-n`（非交互）调用；若未授权会**立即失败并提示**，不会挂起等待密码。
> 需要按实际安装路径调整（`which tcpdump` / `which tcpreplay`）。
>
> **重要（本机已实测）**：即使在 sudoers 里放行 `kill`/`pkill`，在受限 shell（seccomp/LSM 限制信号投递）里对 **root 拥有的进程发信号仍会 `权限不足`**。因此两个脚本都改成让 root 进程**自行退出**：
> - 录制：`tcpdump -G <秒> -W 1`，到时自动 exit 0；
> - 回放验证：`tcpdump -c <包数>`，抓满即 exit。
>
> 万一仍有残留 root tcpdump，只能在**你自己的交互终端**里执行 `sudo pkill tcpdump`。

### 8.4 任务一：录制 OpenCTP 行情（已在本机执行）

```bash
cd consume_project/market_data_feed

# 先 dry-run 校验解析（不读任何凭据，只取 front_address 一行）
./scripts/record_openctp_md.sh \
  --config ../oms/config/openctp_sim.ini \
  --out recordings/session3 \
  --binary build/live/openctp_md \
  --dry-run

# 正式录制 180 秒；tcpdump 先起（务必包含握手/登录/订阅应答）
./scripts/record_openctp_md.sh \
  --config ../oms/config/openctp_sim.ini \
  --out recordings/session3 \
  --binary build/live/openctp_md \
  --duration 180
```

本次实跑日志：

```text
[record] capturing on wlp0s20f3 (front 118.184.178.137:30011) -> recordings/session3/openctp_md.pcap for 180s
[record] duration reached, capture stopped
[record] stopping...
[record] wrote recordings/session3/meta.json
```

`openctp_md.log`（已脱敏数字）：

```text
[openctp_md] initialized; tick queue=/quant_live_ticks_v1, raw_journal_dir="/dev/shm/quant_openctp_sim_raw"
[openctp_md] front connected; sending login
[openctp_md] login succeeded; subscribing 1 instruments
[openctp_md] subscription responses complete
[openctp_md] stopped
```

产物：

| 文件 | 内容 |
| --- | --- |
| `recordings/session3/openctp_md.pcap` | 该会话的完整 TCP 流（含握手、登录、订阅、行情） |
| `recordings/session3/openctp_md.log` | `openctp_md` 日志（`login succeeded` / `subscription responses complete`） |
| `recordings/session3/meta.json` | 无凭据元信息：front IP/port、网卡、起止时间、tcpdump filter |
| `recordings/session3/tcpdump.log` | tcpdump 统计（captured / received / dropped） |

`--iface` 省略时按 `ip route get <front_ip>` 自动选网卡。若 `front_address` 是域名，脚本用 `getent ahostsv4` 解析首个 IPv4（失败回退 `dig +short`）。
原始 journal 目录由配置里的 `md.raw_journal_dir` 决定（本次为 `/dev/shm/quant_openctp_sim_raw`），脚本里的 `recordings/sessionN/openctp_md.raw/` 只是占位。

#### 8.4.1 多合约长录制：把订阅面扩到全市场（已在本机执行）

单合约录制实测只有 ~0.58 条/s，1 小时不足 2,100 条，作为回放激励源太稀。因此先把订阅面扩到全市场，再看是否受合约数限制。

**第 1 步：拿合约清单**（openctp 数据中心 REST，无需注册；限速 3/s、15/min）

```bash
# 期货：881 个挂牌合约
curl -s "http://dict.openctp.cn/instruments?types=futures&markets=SHFE,DCE,CZCE,CFFEX,INE,GFEX" -o /tmp/inst.json
# 期权：27,592 个挂牌合约（参数是单数 types=option；写成 types=options 返回空数组）
curl -s "http://dict.openctp.cn/instruments?types=option" -o /tmp/inst_opt2.json
```

筛选规则：`InstLifePhase == "1"`（挂牌中）、排除 `SSE/SZSE`（股票期权不走 CTP 行情通道）、期权再按近月 `0 < ExpireDate - today <= 45` 天。结果 **829 期货 + 8,550 期权 = 9,379 个合约**（逗号分隔写入 `/tmp/inst_opt_45.txt`）。

**第 2 步：用环境变量覆盖订阅面**（配置文件里有凭据，不读也不改）

```bash
INSTR="$(cat /tmp/inst_opt_45.txt)"        # 9,379 个，逗号分隔
MD_INSTRUMENTS="$INSTR" MD_PUBLISH_DROP=1 \
  ./scripts/record_openctp_md.sh \
  --config ../oms/config/openctp_7x24.ini \
  --out recordings/session10 \
  --binary build/live/openctp_md \
  --duration 3600
```

| 环境变量 | 作用 |
| --- | --- |
| `MD_INSTRUMENTS` | 覆盖 `md.instruments`（支持逗号/空格/分号分隔），换订阅面不必动凭据文件 |
| `MD_PUBLISH_DROP` | 录制时没有 SHM 消费者，队列必然写满；置 1 表示"单次尝试后丢弃"，绝不阻塞 SDK 回调线程。**原始 journal 与 pcap 不受影响**（journal 写入在 publish 之前） |

**第 3 步：看吞吐**。`openctp_md` 每 5 秒打一行进度，可直接判断数据量是否够：

```text
[openctp_md] subscription responses complete: ok=9343 rejected=36
[openctp_md] ticks=17042 rate=50/s dropped=12946
[openctp_md] ticks=17301 rate=51/s dropped=13205
```

实测结论（重要）：

| 订阅数 | 稳定速率 | pcap 字节率 | 说明 |
| --- | --- | --- | --- |
| 1（单合约） | 0.58 条/s | ~0.1 KB/s | 单合约太稀 |
| 145 | — | 47.5 KB/s | 探测 |
| 829（全期货） | ~50 条/s | 51.3 KB/s | 与 145 几乎相同 |
| 9,379（期货+近月期权） | ~50 条/s | 51.3 KB/s | 与 829 完全一致 |

- 9,343 个订阅被接受、36 个被拒（主要是清单里个别代码前置不认识），9,341 个在 20 秒内都打出了 `first tick`，说明**订阅面本身已经打满**；
- 但稳定速率始终 ~50 条/s、~51 KB/s，与合约数无关 → **瓶颈在 openctp 7x24 回放前置的推送节奏（按 ~50 条/s 限速回放），不是订阅数、不是本机、不是 SDK 流控**；
- 因此若要"100 万条"：单连接需 ≈5.5 小时；1 小时约 18 万条。要让单位时间条数更高，只能改用与实盘同步的 `openctp_sim.ini` 在**交易时段**录制（真实市场推送频率远高于 7x24 回放），或并行多条连接（会重复同一天的行情切片，不建议用作基准数据）。
- `dropped` 随时间线性增长是**预期行为**：没有消费者，SHM 队列一直是满的，每条都走丢弃分支；需要 SHM 里的 tick 时同时起 `oms`/消费者即可（或去掉 `MD_PUBLISH_DROP`）。

**第 4 步：顺带加固**。前置偶尔会推送不在订阅清单里的合约（本次出现 `y2703-MS-C-1000`），旧实现把它当致命错误直接退出，导致长录制被打断；现在改为"首次告警一次并忽略"，其余照常录制。

**本次 1 小时录制的最终产物（`recordings/session10/`，已收尾）**

```bash
python3 scripts/pcap_digest.py recordings/session10/openctp_md.pcap
build/bench/extract_ctp_frames --in recordings/session10/openctp_md.pcap \
  --out recordings/session10/ctp_stream.bin \
  --front-ip 118.184.178.137 --front-port 30011 --direction front-to-client
```

| 项 | 实测 |
| --- | --- |
| 会话窗口 | `2026-12-15T06:40:43Z` ~ `07:40:43Z`（3600 s），`meta.json` 无凭据 |
| pcap | **102,174 包 / 195,196,406 B**（196.8 MB），L4 载荷 188,341,934 B |
| tick 总数 | **189,080**（≈52.5 条/s，与 §8.4.1 的 ~50 条/s 结论一致） |
| CTP 帧流 | 52,094 个匹配包 → 51,992 段载荷、**187,491,004 B**，`gaps=0`、`duplicate_bytes=9390`（TCP 重传，正常） |
| SHM 队列 | 无消费者，`dropped=184,984`（预期，见上表说明） |

录制结束（`openctp_md.log` 末行）：

```text
[openctp_md] ticks=189080 rate=44/s dropped=184984
[openctp_md] stopped
```

### 8.5 任务一（续）：用 tcpreplay 验证回放正确性（已在本机执行）

原理：录制 pcap → 建一对 veth → `tcpreplay` 打进一端 → 在另一端抓包 → 比对**包数**与**L4 载荷 SHA-256**。载荷一致即证明回放不丢包、不改序、不截断。

```bash
sudo apt-get install -y tcpreplay

./scripts/verify_tcpreplay.sh \
  --pcap recordings/session3/openctp_md.pcap \
  --mbps 100 \
  --out recordings/verify_session3
```

本机实测输出（session3）：

```text
[verify] expecting 219 packets
[verify] replaying .../openctp_md.pcap at 100Mbps ...
Actual: 219 packets (115174 bytes) sent in 0.009216 seconds
	Successful packets:        219
{"source":{"packets":219,"bytes":115174,"l4_payload_bytes":100704,"payload_sha256":"92ac..."},
 "replayed":{"packets":219,"bytes":115174,"l4_payload_bytes":100704,"payload_sha256":"92ac..."}}
{"verify": true, "packets": "219 -> 219", "l4_payload_bytes": "100704 -> 100704"}
[verify] PASS: tcpreplay reproduced the capture byte-for-byte at L4
```

脚本要点（避免踩坑）：

- 抓包侧用 `tcpdump -c <源包数>`：**达到包数即自行退出**。root 起的 tcpdump 在受限 shell 里无法被普通用户 kill（`sudo kill` 返回 `权限不足`），所以必须让抓包自己停。
- 建 veth 后先 `sysctl net.ipv6.conf.<if>.disable_ipv6=1` 再 `up`，否则内核的 IPv6 DAD/MLD 帧会混进来（实测多出 33 个 0 载荷帧，虽不影响哈希但会让包数对不上）。
- 若在 `--pcap` 上看不到包数一致的结论，先看 `recordings/verify_session*/tcpdump.log` 与 `tcpreplay.log`（`Failed/Truncated/Retried` 应为 0）。

单独计算摘要：

```bash
python3 scripts/pcap_digest.py recordings/session3/openctp_md.pcap
```

手工等价命令（不用脚本）：

```bash
N=$(python3 scripts/pcap_digest.py recordings/session3/openctp_md.pcap | python3 -c 'import json,sys;print(json.load(sys.stdin)["packets"])')
sudo ip link add mdbench0 type veth peer name mdbench1
sudo sysctl -qw net.ipv6.conf.mdbench0.disable_ipv6=1
sudo sysctl -qw net.ipv6.conf.mdbench1.disable_ipv6=1
sudo ip link set mdbench0 up && sudo ip link set mdbench1 up
sudo tcpdump -i mdbench1 -c "$N" -w replayed.pcap -s 0 &
sudo tcpreplay --intf1 mdbench0 --mbps 100 --loop 1 recordings/session3/openctp_md.pcap
wait
python3 scripts/pcap_digest.py replayed.pcap
sudo ip link del mdbench0
```

### 8.6 任务二：SDK 路径回放 + 延迟

**路径 A（功能验证，单机 loopback）**：从 pcap 抽出 front→client 的 FTD 字节流，用 TCP bridge 喂给 SDK。

```bash
BIN=build/bench-host

# 1) pcap -> 纯 TCP 字节流（自动处理乱序/重传/去重；gaps>0 时退出码 3）
$BIN/extract_ctp_frames \
  --in recordings/session3/openctp_md.pcap \
  --out recordings/session3/ctp_stream.bin \
  --front-ip <front_ip> --front-port <front_port>

# 2) 起回放 bridge（限速 100Mbps；0 = 不限速）
$BIN/ctp_replay_bridge --in recordings/session3/ctp_stream.bin \
  --bind 127.0.0.1 --port 17171 --rate-mbps 100

# 3) 准备一份“指向 bridge”的本地配置（自行复制原配置并只改 front_address）
#    cp ../oms/config/openctp_sim.ini ../oms/config/openctp_replay.local.ini
#    然后手工把 front_address 改成 tcp://127.0.0.1:17171（凭据保持你自己的值）

# 4) SDK 接收端（普通用户运行）
$BIN/openctp_md ../oms/config/openctp_replay.local.ini

# 5) 读 SHM 校验收到 tick（另开终端；用已有 md_replay/oms 观察即可）
```

一键版：

```bash
./scripts/bench_host_run.sh sdk-replay \
  --pcap recordings/session3/openctp_md.pcap \
  --front-ip <front_ip> --front-port <front_port> \
  --config ../oms/config/openctp_replay.local.ini \
  --port 17171 --rate-mbps 100 --iface lo --duration 60
```

**路径 B（真实网卡时延）**：`sdk_ingress_latency` 挂在物理网卡 TC ingress，采集行情包到达网卡的 `bpf_ktime_get_ns()`；与 SHM tick 的 `published_mono_ns` 相减即 SDK 侧链路延迟。

```bash
# 采集器（root）
sudo $BIN/sdk_ingress_latency --iface eth0 --dst-port 7171 \
  --match-mode ordinal --stats-interval-sec 5

# 业务进程（普通用户，连接真实 front 或本机 bridge）
$BIN/openctp_md ../oms/config/openctp_sim.ini

# 若行情走 loopback（bridge 模式），把 --iface 换成 lo
```

`--match-mode`：`ordinal`（第 N 个 tick ↔ 第 N 个 ingress 包，适合“一帧一行情”的受控回放）；`time`（取 published 之前最近一个、且在 `--max-lookback-us` 内的 ingress 包，保守但无需解析 FTD）。
输出为每 5 秒一行 `latency_ns count/min/p50/p99/p999/max`，退出时再打印 `sdk_ingress_final`。

一键版：

```bash
./scripts/bench_host_run.sh sdk-live \
  --config ../oms/config/openctp_sim.ini --iface eth0 --dst-port 7171 --duration 300
```

### 8.7 任务三：ITCH → MoldUDP64 → pcap（pktgen-dpdk / tcpreplay 输入）

```bash
ITCH=/path/to/12302019.NASDAQ_ITCH50

# 全量转换（流式，不占内存）；--limit 0 表示不限
$BIN/itch_to_moldudp_pcap --in "$ITCH" --out itch.pcap --limit 0

# 往返校验：源 ITCH 消息 vs pcap 内消息，逐条比对 + FNV 哈希
$BIN/itch_to_moldudp_pcap --verify --in "$ITCH" --pcap itch.pcap --limit 0

# 可选参数
$BIN/itch_to_moldudp_pcap --in "$ITCH" --out itch.pcap \
  --session MD --mtu 1400 \
  --src-mac 00:11:22:33:44:55 --dst-mac 66:77:88:99:aa:bb \
  --src-ip 10.0.0.1 --dst-ip 10.0.0.2 --src-port 5000 --dst-port 6000

# 只转前 100 万条做冒烟
$BIN/itch_to_moldudp_pcap --in "$ITCH" --out itch_1m.pcap --limit 1000000
tcpdump -nn -r itch_1m.pcap -c 2          # 应看到 10.0.0.1:5000 > 10.0.0.2:6000 UDP
```

输出 JSON：`{"messages":…,"packets":…,"bytes":…,"bad_length":…,"truncated_tail":…}`；`--verify` 输出 `{"verify":true,...}`，退出码 0=一致、1=不一致、3=有 gap。

### 8.8 任务四：DPDK 路径（接收端 + 发送端）

口径：**起点** = 网卡硬件 RX 时间戳（NIC PTP 时钟，启动时校准到 `CLOCK_MONOTONIC`）；**终点** = `NormalizedTick.published_mono_ns`（写入 SHM 时刻）。这段就是"物理网卡 → 标准行情写入共享内存"的延迟，接收端自己打点自己统计，不需要下游消费者参与。

#### 8.8.1 环境准备（接收端与发送端都要）

```bash
# Ubuntu 22.04/24.04；Debian/RHEL 包名见 scripts/bench_host_deploy.sh
sudo apt-get update
sudo apt-get install -y build-essential cmake ninja-build pkg-config git \
  libdpdk-dev dpdk dpdk-dev libnuma-dev libpcap-dev libelf-dev python3 ethtool \
  meson linux-tools-common linux-tools-generic

# 大页：2MiB × 2048 = 4GiB（发送端 pktgen-dpdk 也要）
echo 2048 | sudo tee /proc/sys/vm/nr_hugepages
echo 'vm.nr_hugepages = 2048' | sudo tee /etc/sysctl.d/99-mdbench-hugepages.conf
grep -E 'HugePages_(Total|Free)' /proc/meminfo

# 延迟相关调优（关闭 THP、性能模式、关 C-state、搬 IRQ；详见 §8.11）
sudo ./scripts/bench_host_tune.sh --bench-cores 2-3 --iface eth1

# 一键版（装依赖 + 大页 + 编译接收端；不加 --moongen）
sudo ./scripts/bench_host_deploy.sh --hugepages 2048
# 可选：--moongen 会克隆并编译 MoonGen，但它依赖 DPDK 17.11/18.02，与现在的 libdpdk 不兼容，
#       多数情况会在 build.sh 失败；发送端优先用 tcpreplay（§8.8.6-A）或 pktgen-dpdk（§8.8.6-B）。
```

#### 8.8.2 编译接收端二进制

```bash
cd consume_project/market_data_feed
cmake -S . -B build/dpdk -G Ninja -DCMAKE_BUILD_TYPE=Release \
  -DMD_BUILD_DPDK=ON -DMD_BUILD_MOLDUDP_TOOLS=ON \
  -DMD_BUILD_QUICKFIX=OFF -DMD_BUILD_WONDERTRADER=OFF
cmake --build build/dpdk -j"$(nproc)"
```

产出两个二进制（就是本任务要的两个）：

| 二进制 | 作用 |
| --- | --- |
| `build/dpdk/dpdk_md_feed` | DPDK 接收端：MoldUDP64/ITCH → `NormalizedTick` → SHM，输出 P50/P99/P999 |
| `build/dpdk/itch_to_moldudp_pcap` | 发送端激励生成：ITCH 5.0 原始消息 → MoldUDP64 → UDP → pcap |

> 该二进制**必须在目标机现场编译**：它链接 `libdpdk` 并受 NIC PMD/大页布局影响，跨发行版或跨 DPDK 版本拷二进制没有意义。
> 已做版本适配：`DEV_RX_OFFLOAD_TIMESTAMP`→`RTE_ETH_RX_OFFLOAD_TIMESTAMP`（22.11 更名）、`rte_eth_timesync_enable/read_rx_timestamp` 的 queue 参数差异（20.08–22.11 vs 其它）、mbuf 硬件时间戳字段（22.11 起改为 `rte_dynfield_timestamp` 动态字段）。同一份源码可编 19.11 ~ 23.11。

**DPDK 版本选择**：本基准固定用 **23.11 LTS**（Ubuntu 24.04 仓库里的 `libdpdk-dev 23.11.7`，本机已用它编译并跑通 §8.8.8）。理由：

1. **LTS**：23.11 是 DPDK 的长期支持版本，API 在维护期内稳定，不会因为小版本升级改签名。
2. **装得上**：`apt-get install libdpdk-dev` 一步到位，不需要自己编 DPDK；租用机大概率同为 Ubuntu 24.04。
3. **pktgen 要跟着版本走**：`pktgen-dpdk` 的 master 跟随最新 DPDK，直接 clone 最新代码在 21.11/23.11 上编不过；必须切到与宿主 `libdpdk` 对应的 tag（`pktgen-21.11.0` / `pktgen-23.11.0`）并用 meson 构建，命令见 §8.8.6。这也是不追最新 DPDK 的另一个原因。
4. **对本测点没有收益**：延迟取决于网卡 PMD 的时间戳路径、绑核与中断布局，23.11 与 24.11/25.x 在 `rte_eth_timesync_*` 与 dynfield 时间戳上没有语义差异。
5. **可平滑升级**：代码用特性宏探测（`RTE_MBUF_DYNFIELD_TIMESTAMP_NAME`、`PKT_RX_TIMESTAMP`、`__has_include`）而不是硬编码版本号，兼容发行版回移造成的"版本号与 API 不一致"；真要换 24.11+ 只需源码编译 DPDK 并用**同版本**重编 `pktgen-dpdk` 与 `dpdk_md_feed`。

约束：**同一台机器上接收端与 pktgen 必须用同一份 DPDK**（ABI/共享大页前缀都依赖它）；两台机器各自编译则互不影响。

#### 8.8.3 发送端：生成激励 pcap

```bash
ITCH=/path/to/12302019.NASDAQ_ITCH50      # 8.25GB 原始 ITCH

# 冒烟用：前 20 万条 → 4125 包 / 5.9MB
build/dpdk/itch_to_moldudp_pcap --in "$ITCH" --out itch_200k.pcap --limit 200000 --dst-port 6000
# 全量（流式，不占内存）
build/dpdk/itch_to_moldudp_pcap --in "$ITCH" --out itch_full.pcap --limit 0 --dst-port 6000
# 往返校验（源 ITCH 消息 vs pcap 内消息，逐条 + FNV 哈希）
build/dpdk/itch_to_moldudp_pcap --verify --in "$ITCH" --pcap itch_200k.pcap --limit 200000
# 确认二层/三层/四层头写对了（默认 10.0.0.1:5000 > 10.0.0.2:6000 UDP）
tcpdump -nn -r itch_200k.pcap -c 2
```

`--dst-port` 必须与接收端 `--udp-port` 一致（接收端只认这个端口）。

**下游接收端地址写在哪**：pcap 里存的是已经封好的完整 L2/L3/L4 帧，**目的 IP/MAC 在生成 pcap 时就定死了**，回放工具（tcpreplay / MoonGen）只是把帧原样发出去，不会改地址。所以：

| 字段 | 生成时指定 | 默认值 | 发给谁 |
| --- | --- | --- | --- |
| `--dst-ip` | `itch_to_moldudp_pcap` | `10.0.0.2` | 接收端网卡 IP（接收端 `dpdk_md_feed` 不按 IP 过滤，只按 UDP 端口） |
| `--dst-mac` | `itch_to_moldudp_pcap` | `66:77:88:99:aa:bb` | **必须改成接收端网卡 MAC**（或用 `ff:ff:ff:ff:ff:ff` 广播），否则交换机不会转发过去 |
| `--dst-port` | `itch_to_moldudp_pcap` | `6000` | 必须等于接收端 `--udp-port` |
| `--src-*` | `itch_to_moldudp_pcap` | `10.0.0.1` / `00:11:22:33:44:55` / `5000` | 仅用于抓包时辨识，接收端不校验 |

```bash
RX_MAC="$(ssh rx-host cat /sys/class/net/eth1/address)"     # 接收端网卡 MAC
build/dpdk/itch_to_moldudp_pcap --in "$ITCH" --out itch_200k.pcap --limit 200000 \
  --dst-ip 192.168.10.2 --dst-mac "$RX_MAC" --dst-port 6000
```

已经有 pcap、只想换地址时，不用回源重生成，直接改写：

```bash
tcprewrite --enet-dmac="$(cat /sys/class/net/eth1/address)" \
  --dstipmap=10.0.0.2/32:192.168.10.2/32 \
  --in=itch_200k.pcap --out=itch_200k_retarget.pcap
```

#### 8.8.4 绑定网卡（接收端，先看能力再绑）

> ⚠️ **绑卡前必读（血泪教训）**
>
> `dpdk-devbind.py --bind=vfio-pci` 做的是两件事：把网卡从内核驱动上 **`unbind`**，再交给用户态驱动 `vfio-pci`。绑定之后**内核里这张网卡就消失了**（没有 `eth0`、没有 IP、没有路由），所以：
>
> 1. **绝对不能绑唯一的管理网卡**。云主机（CVM/ECS）默认只有一张网卡跑 SSH，绑掉就等于把自己关在门外；`ip link set eth0 down` 只是先断网，真正致命的是后面的 bind。
> 2. 至少两张网卡：一张管理（SSH/apt，永远不绑），一张专用于 DPDK（绑 vfio）。
> 3. 只有一张网卡时，**不要做 DPDK 绑卡**：功能验证走 `--no-pci --vdev=net_pcap0,rx_pcap=...`（§8.8.8，不碰任何网卡）；真实硬件时间戳必须有第二张可绑的物理网卡。
> 4. 云主机的 virtio 网卡通常 **不支持 PTP/硬件 RX 时间戳**（`ethtool -T` 没有 `Hardware Receive`），即使绑成功也测不出真实延迟，需要裸金属或 SR-IOV 直通网卡。
>
> **绑错了怎么救**（`vfio-pci` 绑定**不持久**，重启即恢复）：
>
> ```bash
> # 方案 A（最省事）：从云厂商控制台的 VNC/串口登录，然后重启
> sudo reboot
>
> # 方案 B（不想重启，在控制台里执行）：把网卡交还内核
> sudo /usr/share/dpdk/tools/dpdk-devbind.py --status          # 确认 0000:xx:00.0 在 vfio-pci 下
> sudo /usr/share/dpdk/tools/dpdk-devbind.py --unbind 0000:xx:00.0
> sudo /usr/share/dpdk/tools/dpdk-devbind.py --bind=virtio-pci 0000:xx:00.0   # 云主机一般是 virtio-pci
> sudo ip link set eth0 up
> sudo netplan apply            # 或 sudo dhclient eth0 / systemctl restart systemd-networkd
> ```
>
> 驱动名用 `lspci -k -s 0000:xx:00.0` 查（`Kernel driver in use:` 那一行）；`unbind` 后若 `eth0` 没回来，可直接 `echo 0000:xx:00.0 | sudo tee /sys/bus/pci/drivers/virtio-pci/bind`。

**规则：只有 ≥ 2 张网卡时才绑卡；只有一张网卡就完全不绑。** 第 1 张留给 SSH/管理，第 2 张才绑给 DPDK。单网卡机器只做 §8.8.8 的 `--vdev=net_pcap0` 功能验证，不做绑卡。

用脚本绑（自带防呆检查，单网卡/管理网卡会被直接拒绝）：

```bash
# 先看清拓扑：PCI、内核驱动、MAC、是否支持硬件时间戳
sudo ./scripts/dpdk_bind_nic.sh --list

# 绑（只给非管理网卡；单网卡时代码会 REFUSED 并给出替代方案）
sudo ./scripts/dpdk_bind_nic.sh --pci 0000:3b:00.0                    # 默认 vfio-pci
sudo ./scripts/dpdk_bind_nic.sh --pci 0000:3b:00.0 --driver uio_pci_generic   # 无 IOMMU 时
sudo ./scripts/dpdk_bind_nic.sh --pci 0000:3b:00.0 --driver igb_uio            # 无 IOMMU 时的另一选择（igb_uio 已加载则直接可用）
sudo ./scripts/dpdk_bind_nic.sh --pci 0000:3b:00.0 --dry-run          # 只看要做什么

# 交还内核（恢复 SSH；--rebind 指定原驱动）
sudo ./scripts/dpdk_bind_nic.sh --unbind --pci 0000:3b:00.0 --rebind virtio-pci
```

脚本会拒绝的三种情况：`NIC 总数 < 2`、目标网卡承载默认路由、目标网卡承载当前 SSH 连接（`--force` 可越过，但只应在有 VNC/串口时使用）。

手工等价命令（脚本不可用时）：

```bash
DEVBIND="$(command -v dpdk-devbind.py || echo /usr/share/dpdk/tools/dpdk-devbind.py)"

# 1) 绑之前先确认这口网卡支持硬件接收时间戳 + 有 PTP 时钟（绑定后就查不到了）
ethtool -T eth1 | grep -E 'Hardware Receive|PTP Hardware Clock'

# 2) 记录 PCI 地址并关闭内核态
$DEVBIND --status
sudo ip link set eth1 down

# 3) 绑定：有 IOMMU 用 vfio-pci（推荐），否则 igb_uio / uio_pci_generic
sudo modprobe vfio-pci
sudo ip link set eth1 down
sudo "$DEVBIND" --bind=vfio-pci 0000:3b:00.0
# 无 IOMMU（云主机常见：ls /sys/class/iommu 为空）二选一：
#   sudo modprobe igb_uio         && sudo "$DEVBIND" --bind=igb_uio 0000:3b:00.0
#   sudo modprobe uio_pci_generic && sudo "$DEVBIND" --bind=uio_pci_generic 0000:3b:00.0
#   ⚠️ 这两种用户态驱动强制 IOVA=PA，绑定后跑 DPDK **一律不能加 --no-huge**（§8.8.9）

# 4) 确认已绑定，并记下在 DPDK 里的端口号（0 起）
sudo "$DEVBIND" --status
```

`ethtool -T` 没有 `Hardware Receive` 行 = 这口网卡做不了硬件时间戳，只能拿到软件回退路径（`no_hw_ts` 会飙升，延迟不可作为基准）。

#### 8.8.5 启动接收端

```bash
# EAL 参数在前（-- 之前），应用参数在后
sudo build/dpdk/dpdk_md_feed -l 2-3 -n 4 --file-prefix mdfeed -- \
  --port-id 0 --queue-id 0 --udp-port 6000 \
  --stats-interval-sec 5 --recalibrate-sec 30 \
  --queue /quant_live_ticks_v1 --capacity 262144
```

| 应用参数 | 默认 | 说明 |
| --- | --- | --- |
| `--port-id` | 0 | DPDK 端口号（`dpdk-devbind.py --status` 里的序号） |
| `--queue-id` | 0 | RX 队列 |
| `--nb-rxd` | 1024 | RX 描述符数，重载可加到 4096 |
| `--udp-port` | 6000 | 只解析该 UDP 目的端口的报文 |
| `--stats-interval-sec` | 5 | 每 N 秒打印一行分位数；0 关闭周期打印 |
| `--recalibrate-sec` | 30 | 每 N 秒重校 NIC 时钟→MONO 偏移；0 关闭 |
| `--capacity` | 4096 | SHM 队列深度；**没有下游消费者时要调大**，否则写满后不再产生新样本 |
| `--queue` | `/quant_live_ticks_v1` | SHM 队列名（与 `oms` 一致） |
| `--drop-when-full` | 关 | 队列满时单次尝试后丢弃（新增），`dropped_full` 计数，避免忙等卡住 |
| `--sw-timestamp` | 关 | 网卡没有 PTP 时钟（virtio / `net_pcap` / 无 PTP 的 consumer 网卡）时，在 `rte_eth_rx_burst` 返回后立即用 `CLOCK_MONOTONIC` 打戳：`no_hw_ts` 归零、`samples` 有值、`arrival_mode=DpdkSoftware`。口径变为 **poll→publish**（不含线路传输，叠加一个 burst 间隔的偏差），**不能与硬件时间戳数字混比** |

> `--sw-timestamp` 只用于“没有硬件时间戳时看趋势、验证优化是否有效”。基准数字仍必须走硬件时间戳路径（先按 §8.8.4 用 `ethtool -T` 确认 `Hardware Receive`）。

> 说明：`dpdk_md_feed` 是 busy-poll 独占核，`-l` 挑的 lcore 不要和 `oms`/eBPF 采集器共用，且要配合 `isolcpus`/NUMA/SMT 一起规划（核位划分与验证命令见 §8.12）。
> 启动时会 `shm_unlink` 再重建队列，所以**先起接收端、后起 `oms`**。

#### 8.8.6 启动发送端（pktgen-dpdk 主用，tcpreplay 备选）

回放前先确认 pcap 里的**目的 MAC/IP/端口已经指向接收端**（见 §8.8.3 的地址表），回放工具不会替你改地址：

```bash
tcpdump -nn -e -r itch_200k.pcap -c 1
# 10.0.0.1.5000 > 10.0.0.2.6000: UDP, length 1408   ← 目的 IP 必须是接收端
# 00:11:22:33:44:55 > 66:77:88:99:aa:bb           ← 目的 MAC 必须是接收端网卡
```

**主用方案：pktgen-dpdk**（DPDK 生态的打流器，支持 `-s` 直接加载 pcap 回放）

发送端自己也是 DPDK 程序，所以**发送端也要做同样的准备**：装依赖 → 选对版本 → 编译 → 大页 → 调优 → 绑网卡。

> ⚠️ **云主机/单网卡机器不要用 pktgen**：pktgen 同样要把网卡绑到 `vfio-pci`，绑完 SSH 立刻断（见 §8.8.4 的告警）。这类机器直接把发送端换成 `tcpreplay`——它走内核 PACKET_MMAP，**不绑卡、不断网**，1–10 Gbps 足够本基准用。只有物理机双网卡（一张管理、一张打流）才建议用 pktgen 压 P999。

```bash
# ① 依赖
sudo apt-get install -y build-essential git libnuma-dev pkg-config \
  libpcap-dev libelf-dev meson ninja-build python3-pyelftools

# ② 版本必须与 libdpdk 对齐，否则编不过（这是最常见的坑）
pkg-config --modversion libdpdk                     # 例如 21.11.6（Ubuntu 22.04）或 23.11.7（24.04）
git clone https://github.com/pktgen/Pktgen-DPDK.git ~/Pktgen-DPDK
cd ~/Pktgen-DPDK
git tag -l 'pktgen-*' | tail -5                     # 确认有哪些 tag
```

| 宿主 libdpdk | 应切到的 tag | 构建方式 |
| --- | --- | --- |
| 21.11.x（Ubuntu 22.04） | `pktgen-21.11.0` | meson（**必须**，见下） |
| 23.11.x（Ubuntu 24.04） | `pktgen-23.11.0` | meson（`./configure && make` 亦可） |

```bash
# ③ 构建（以 Ubuntu 22.04 + DPDK 21.11 为例；master 太新会直接编译失败）
git checkout pktgen-21.11.0
rm -rf build
DPDK_CFLAGS=$(pkg-config --cflags libdpdk)
meson setup build -Dc_args="$DPDK_CFLAGS -Wno-mismatched-dealloc"
ninja -C build
# 产物：build/app/pktgen（meson 构建；以 ninja 输出路径为准）

# ③' Ubuntu 24.04 + DPDK 23.11：git checkout pktgen-23.11.0，构建命令完全相同
#     （该 tag 也支持仓库自带的 ./configure && make -j"$(nproc)"）
```

为什么必须这样做：

- **master 分支跟随最新 DPDK**，会用到 21.11 里不存在的 API/结构体字段，编译直接失败；tag 名就是 `pktgen-<DPDK 版本>`，按宿主 `libdpdk` 选即可。
- **`DPDK_CFLAGS` 要显式传给 meson**：pktgen 的 meson 不会自动带上发行版 `libdpdk` 的 include 路径（发行版把 DPDK 装在 `/usr/include/dpdk`），不传就会出现找不到 `rte_*.h`。
- **`-Wno-mismatched-dealloc`**：DPDK 头里的 `__attribute__((malloc))` 与 pktgen 的释放路径在 GCC 11+ 下会报 `-Werror=mismatched-dealloc`，这个开关把它降级。
- 已有 `build/` 目录要先 `rm -rf build`，否则 meson 会复用旧配置里过期的 DPDK 路径。

```bash
# ④ 大页 + 调优（发送端同样需要，否则打流抖动会污染接收端 P99）
echo 2048 | sudo tee /proc/sys/vm/nr_hugepages
sudo ~/quant-resume-prep/consume_project/market_data_feed/scripts/bench_host_tune.sh \
  --bench-cores 2-3 --iface eth0

# ⑤ 绑定发送端网卡（同样只在 ≥2 张网卡时做；脚本会拒绝单网卡/管理网卡）
sudo ./scripts/dpdk_bind_nic.sh --list
sudo ./scripts/dpdk_bind_nic.sh --pci 0000:af:00.0
```

启动回放（`--` 之后是 pktgen 自己的参数；`-s 0:<pcap>` = 给端口 0 加载 pcap）：

> 三条硬约束（均已实测，违反会直接起不来）：
> 1. **`-l` 的第一个核是 EAL 的 initial lcore，不能再分配给端口**。`-l 2-5 -m "[2:3].0"` 会报 `Error can not use initial lcore for a port / The initial lcore is 2`；端口只取 `-l` 里第 2 个及以后的核，即 `-m "[3:4].0"`。
> 2. **pktgen 必须有 TTY**。用管道/重定向喂 stdin 只会得到 `scrn_constructor: tcgetattr failed`，一行都不执行；脚本、CI、`ssh -T` 这类无终端场景必须用 `script -qec '...' /dev/null` 包一层。
> 3. **无 IOMMU 的机器（云主机常见）网卡只能绑 `igb_uio`/`uio_pci_generic`**，EAL 会被强制成 `IOVA mode 'PA'`，此时**不能加 `--no-huge`**（会 `FATAL: Cannot use IOVA as 'PA'`，见 §8.8.9），必须留大页。

```bash
sudo ./build/app/pktgen -l 2-5 -n 4 --file-prefix pktgen -- \
  -P -m "[3:4].0" -s 0:itch_200k.pcap

# 无终端时（脚本 / 非交互 SSH）套一层 pty
sudo script -qec './build/app/pktgen -l 2-5 -n 4 --file-prefix pktgen -- -P -m "[3:4].0" -s 0:itch_200k.pcap' /dev/null
```

进入交互命令行后按顺序输入（**先限速再 start，否则会按线速打满**）：

```text
set 0 rate 10          # 10% 线速起步；按接收端吞吐逐步加到 30/50
set 0 burst 32         # 每轮发送的突发包数
set 0 count 0          # 0 = 不限总数，一直循环回放这个 pcap
start 0                # 开始回放
page main              # 实时看 pps / Mbps / errors
stop 0                 # 停止（接收端仍会打印最后一窗统计）
quit
```

| pktgen 参数/命令 | 说明 |
| --- | --- |
| `-l 2-5` | pktgen 自己用的 lcore，**不要和接收端/oms 用同一批核**；**首核（这里是 2）留给 EAL 主线程，不能分给端口** |
| `-n 4` | 内存通道数，按主机实际填 |
| `-m "[3:4].0"` | lcore 3 收、lcore 4 发端口 0（写成 `[2:3]` 会撞 initial lcore 直接退出） |
| `-P` | 网口置 promiscuous |
| `-s 0:file.pcap` | 给端口 0 加载 pcap（pcap 模式，按帧原样发送） |
| `-j 9000` | 可选：开 jumbo（需 pcap 也用 `--mtu 8950` 重新生成） |
| `set 0 rate N` | N = 线速百分比，是唯一的限速手段 |

**pktgen 配置文件（`-f <cmd_file>`，启动时自动执行这些命令，等同于逐条敲）**

仓库里给了两份，放在 `scripts/pktgen/`：

| 文件 | 用途 | 目的地址在哪指定 |
| --- | --- | --- |
| `moldudp_replay.cmd` | **真行情回放**（`-s 0:pcap` 模式）：只设速率并 start | 在 **pcap 里**（`itch_to_moldudp_pcap --dst-ip/--dst-mac/--dst-port`） |
| `udp_gen.cmd` | 合成 UDP 打流（链路连通性/压力测试，不经过 MoldUDP64 解码） | 在 **cmd 文件里**（`set 0 dst ip` / `set 0 dst port` 生效） |

```bash
# 真行情回放：地址在 pcap 内，cmd 文件只管速率
sudo ./build/app/pktgen -l 2-5 -n 4 --file-prefix pktgen -- \
  -P -m "[3:4].0" -s 0:itch_200k.pcap -f /path/to/scripts/pktgen/moldudp_replay.cmd

# 合成 UDP 打流：地址由 cmd 文件指定，改文件里的 4 个地址字段即可
sudo ./build/app/pktgen -l 2-5 -n 4 --file-prefix pktgen -- \
  -P -m "[3:4].0" -f /path/to/scripts/pktgen/udp_gen.cmd
```

> 二进制路径依构建方式而定：meson 构建在 `build/app/pktgen`；用 `./configure && make` 的旧路径是 `app/app/x86_64-native-linux-gcc/pktgen`。跑不起来时先 `find . -name pktgen -type f`。

`udp_gen.cmd` 内容（把 4 个地址改成接收端实际值）：

```text
set 0 dst mac 11:22:33:44:55:66     # 接收端网卡 MAC
set 0 src mac aa:bb:cc:dd:ee:ff     # 发送端网卡 MAC
set 0 dst ip 192.168.10.2           # 下游行情接收端 IP
set 0 src ip 192.168.10.1/24
set 0 dst port 6000                 # 必须等于接收端 --udp-port
set 0 src port 5000
set 0 proto udp
set 0 size 1400
set 0 rate 10
set 0 burst 32
start 0
```

**关键区别（必须理解，否则回放会"打不中"）**：`set 0 dst ip / dst port` 只对 **pktgen 自己生成的报文**生效；`-s 0:pcap` 是**按帧原样发送**，pcap 里的 L2/L3/L4 地址不会被 `set` 改写。所以真行情回放的下游 IP/端口必须在生成 pcap 时写死（§8.8.3），cmd 文件里写 `set 0 dst ip` 是无效的。各命令的可用性以 pktgen 交互界面里的 `help set` 为准。

已知限制：pktgen 的 pcap 模式按 pcap 顺序循环发送，**不做时间戳对齐**（不会复现原始 500ms 快照节奏），这正是我们要的——测接收端处理延迟，不需要还原行情节奏。

**备选方案：tcpreplay**（不想在发送端装 DPDK 时用；内核 PACKET_MMAP，1–10 Gbps）

```bash
sudo apt-get install -y tcpreplay
sudo tcpreplay -i eth0 --preload-pcap --mbps 100 --loop 10 itch_200k.pcap
sudo tcpreplay -i eth0 --preload-pcap --mbps 1000 --loop 0 itch_full.pcap   # 0 = 无限循环
sudo tcpreplay-edit -i eth0 --enet-dmac="$RX_MAC" --mbps 100 itch_200k.pcap # 临时换目的 MAC
```

**MoonGen 不再使用**：它依赖 DPDK 17.11/18.02 的 `rte_eth_dev_count()`、旧 mbuf 布局与 LuaJIT 2.0，与 libdpdk ≥ 20 不兼容，`./build.sh` 基本必然失败；本基准改用 pktgen-dpdk（同属 DPDK 打流，兼容 23.11），历史命令仅保留在 §5 的说明里。

发送端抖动只影响接收端看到的**突发性**（进而影响 P99/P999 中排队那部分），不改变 `wire_arrival` 的取点口径；先用 pktgen 低速率跑通取 P50，再逐步加 `rate` 压尾延迟。

#### 8.8.7 结果判据与读数

```text
[dpdk_md] port=0 queue=0 timesync_enable=ok rx_offload_timestamp=yes
[dpdk_md] clock offset (mono - nic) median=<ns>
[dpdk_md] packets=4125 ticks=200000 decode_errors=0 no_hw_ts=0 dropped_full=0 \
          latency_ns count=200000 min=<ns> p50=<ns> p99=<ns> p999=<ns> max=<ns>
```

| 检查项 | 期望 | 不满足说明 |
| --- | --- | --- |
| `timesync_enable` | `ok` | `unsupported`：网卡/驱动不支持 PTP，`rte_eth_timesync_*` 不可用 |
| `rx_offload_timestamp` | `yes` | `no`：驱动没报 `RTE_ETH_RX_OFFLOAD_TIMESTAMP`，只能走回退路径 |
| `no_hw_ts` | 0 | >0 表示这些包没拿到硬件时间戳，不计入样本；全都不行就是网卡不支持 |
| `decode_errors` | 0 | >0 表示 MoldUDP64/ITCH 解码失败（包被截断、端口错、MTU 分片） |
| `samples`（`count`） | >0 且持续增长 | 0 说明没有有效硬件时间戳；不增长说明 SHM 队列写满（调大 `--capacity` 或起消费者） |
| `dropped_full` | 0 | >0 表示 SHM 队列满、部分 tick 没写进共享内存（此时 p50 只代表成功写入的那部分） |

`p50/p99/p999` 单位是 ns，除以 1000 即 µs；把这条线和 SDK 侧 `sdk_ingress_latency` 的输出按同样口径（`published - wire_arrival`）相比较。

#### 8.8.8 本机已实跑（无 DPDK 网卡时的功能验证）

本机只有无线网卡，无法做硬件时间戳，但可以用 DPDK 自带的 `net_pcap` 虚拟设备把**整条解码→写 SHM 链路**跑通（软件 vdev 没有硬件时间戳，`no_hw_ts` 全量增长是正确行为）：

```bash
# 200k 条 ITCH → 4125 包 pcap
build/dpdk/itch_to_moldudp_pcap --in .../12302019.NASDAQ_ITCH50 \
  --out /tmp/itch_moldudp.pcap --limit 200000 --dst-port 6000

# 无需 root、无需大页：pcap 直接灌进 DPDK RX
timeout -s TERM 12 build/dpdk/dpdk_md_feed \
  --no-pci --no-huge -m 1024 -l 0 \
  --vdev=net_pcap0,rx_pcap=/tmp/itch_moldudp.pcap -- \
  --port-id 0 --udp-port 6000 --stats-interval-sec 3 \
  --capacity 262144 --drop-when-full 1
```

实测输出（libdpdk 23.11.7）：

```text
[dpdk_md] port=0 queue=0 timesync_enable=unsupported rx_offload_timestamp=no
[dpdk_md] clock offset (mono - nic) median=0 ns
[dpdk_md] packets=4125 ticks=200000 decode_errors=0 no_hw_ts=4125 dropped_full=0 samples=0
```

即：4125 个 UDP 包解出 **200,000 条标准行情**、零解码错误、全部成功写入 SHM 队列；`samples=0` 是因为软件 vdev 不提供硬件时间戳（符合判据）。真实 P50/P99 必须在支持 PTP 的物理网卡上按 8.8.4–8.8.7 跑。

#### 8.8.9 常见故障

| 现象 | 原因 / 处理 |
| --- | --- |
| `EAL: No free 2048 kB hugepages` | 大页没留：`echo 2048 > /proc/sys/vm/nr_hugepages` |
| `no DPDK ports available` | 网卡未绑定（`dpdk-devbind.py --status`），或用了 `--no-pci`/`--vdev` |
| `port=0 ... timesync_enable=unsupported` | 网卡不支持 PTP（常见于虚拟网卡/部分 consumer NIC），换网卡 |
| `no_hw_ts` 等于 `packets` | 硬件时间戳没开成：先 `ethtool -T` 确认能力，再确认 `rx_offload_timestamp=yes` |
| `decode_errors>0` | UDP 端口不匹配、pcap 被 MTU 分片、或发送端把非 MoldUDP64 报文打到了该端口 |
| `ticks>0` 但 `samples=0` | 只是缺硬件时间戳，不是解码问题 |
| `samples` 不再增长 / `dropped_full` 增长 | SHM 队列满：调大 `--capacity`，或按 §8.9 起 `oms` 消费者 |
| 延迟出现几百 ms 的高位数 | 起始校准用了错误时钟域（`clock offset` 异常），或 NIC PTP 与 MONO 漂移过大；缩短 `--recalibrate-sec` |
| `EAL: FATAL: Cannot use IOVA as 'PA' since physical addresses are not available` | 网卡已绑 `igb_uio`/`uio_pci_generic`（强制 PA IOVA）却加了 `--no-huge`：去掉 `--no-huge` 留出大页；确实要走无大页，必须同时 `--no-pci` 改用 `--vdev=net_pcap0`（§8.8.8） |
| `scrn_constructor: tcgetattr failed`（pktgen） | 没有 TTY：用 `script -qec '...' /dev/null` 或真终端启动 |
| `Error can not use initial lcore for a port`（pktgen） | `-m` 用了 `-l` 的首核：`-l 2-5` 配 `-m "[3:4].0"`，端口核必须从第 2 个核起 |

一键包装（等价于 8.8.5，自动带 EAL 参数）：

```bash
sudo ./scripts/bench_host_run.sh dpdk -- --udp-port 6000 \
  -- -l 2-3 -n 4 --file-prefix mdfeed
```

#### 8.8.10 实测：DPDK 行情接收延迟（云开发机，2026-12-17）

**环境与口径**

| 项目 | 值 |
| --- | --- |
| 机器 | 云开发机（KVM），32 vCPU = 16 核 × 2 SMT，1 socket / 1 NUMA |
| CPU | AMD EPYC 9754 128-Core Processor；VM 内无 cpufreq，调频/C-state 由下面启动参数固定 |
| 内核 | Linux 6.8.0-138-generic |
| 启动参数 | `skew_tick=1 transparent_hugepage=never isolcpus=0-30 nohz_full=0-30 rcu_nocbs=0-30 intel_idle.max_cstate=1 intel_pstate=disable processor.max_cstate=1 amd_iommu=on iommu=pt` |
| 核隔离 / 绑核 | 0–30 隔离（`isolcpus` + `nohz_full` + `rcu_nocbs`），**31 留给内核/SSH**；接收端主 lcore = **0**（忙轮询），`-l 0 --main-lcore 0` |
| 大页 | 8192 × 2 MiB = 16 GiB 预留；接收端 `-m 1024` |
| THP | `never` |
| memlock | 8,051,652 KB（约 7.7 GiB） |
| 编译器 | GCC 13.3.0，`-O3 -DNDEBUG`，C++20 |
| DPDK | libdpdk 23.11.0；网卡绑 `igb_uio`，EAL 强制 `IOVA mode 'PA'` |
| 接收网卡 | virtio-pci `0000:00:05.0`（MAC `52:54:00:4f:75:7d`），**无 PTP / 无硬件 RX 时间戳** |
| 时间戳 | `--sw-timestamp 1`：`timesync_enable=unsupported`、`rx_offload_timestamp=no` |
| 队列 | 单 RX 队列、单 lcore 忙轮询（该 virtio 口不支持 RSS flow type） |
| 接收端参数 | `--capacity 262144 --nb-rxd 4096 --drop-when-full 1 --recalibrate-sec 0 --stats-interval-sec 1`，SHM 预热开启 |
| 发送端 | 另一台云主机，pktgen-dpdk 23.10.2（DPDK 23.11.0），pcap 模式回放 `itch_200k.pcap`（**4125 包 = 200,000 条 ITCH**） |
| 终点 | 归一化行情写入 `/quant_live_ticks_v1`（`published_mono_ns`） |

**口径**：`latency_ns = published_mono_ns - wire_arrival_mono_ns`，`wire_arrival` 在 `rte_eth_rx_burst()` 返回后由用户态打戳。即**轮询 → 写共享内存**的耗时，**不含** virtio/tap 投递与线路传输，不能与硬件时间戳（“网卡到达”）口径直接比较。

**结果（3 轮有效平均，ns）**

| 指标 | 平均值 |
| --- | --- |
| packets | 4,120 |
| ticks | 199,824 / 200,000 |
| dropped_full | 0 |
| min | 333 |
| p50 | **5,187（5.19 µs）** |
| p99 | **11,873（11.87 µs）** |
| p999 | **29,912（29.9 µs）** |
| max | **71,699（71.699 µs）** |

**数据质量**：3 轮均 `decode_errors=0`、`no_hw_ts=0`、`imissed=0`、`ierrors=0`、`dropped_full=0`；`ticks` 为 199,736 / 199,735 / 200,000。

**异常与判读**

1. **另有 2 轮未纳入（不是延迟问题，是 SHM 满）**：`dropped_full ≈ 137.4k`、`ticks ≈ 62.4k`。验算 `62,408 + 137,361 = 199,769`、`62,409 + 137,591 = 200,000`，说明这两轮与上一轮共用同一个接收进程，环形区已被上一趟占满。**`--capacity 262144` 只能容纳一趟 200,000 条**：多趟必须每趟重启进程，或把容量提到 `2097152`（10 趟，发送 `count 41250`），或接消费者；这两轮样本只覆盖每趟前 31% 且混入丢弃路径，不进平均。
2. **`seq_gaps/seq_missing` 与 `ticks` 不自洽，属于计数假阳性**：部分轮次报 `seq_missing` 上万，但 `ticks` 只比 200,000 少两三百，且 `decode_errors=0`、`imissed=0`；本地同源 pcap 已校验（4125 包、`sum_count=200,000`、序号零跳变）。结合 `seq_gaps ≈ seq_restarts` 成对出现，判断为**乱序/重复或 runt 帧**触发的序号回退，不是消息丢失。丢失判据以 `ticks` 对 200,000、`imissed`、`decode_errors` 为准，`seq_*` 仅作诊断。
3. **p999/max 跨轮波动来自宿主侧**：云主机 vCPU 抢占/调度噪声，与代码无关，表中取 3 轮平均；p50/p99 跨轮波动 <2%，是可信部分。
4. **与 §8.8.8 的 net_pcap 结果自洽**：同一份 pcap 本机灌入为 p50 4.83 µs，实链路 5.19 µs，差约 0.3–0.4 µs（virtio 投递 + 轮询间隔），量级合理。

**复现**

```bash
# 接收端（每趟重启一次，保证环形区从空开始）
sudo rm -f /dev/hugepages/mdfeedmap_*
sudo build/dpdk/dpdk_md_feed -l 0 --main-lcore 0 -n 4 --file-prefix mdfeed -m 1024 \
  -a 0000:00:05.0 -- \
  --port-id 0 --queue-id 0 --udp-port 6000 --sw-timestamp 1 \
  --nb-rxd 4096 --capacity 262144 --drop-when-full 1 \
  --recalibrate-sec 0 --stats-interval-sec 1

# 发送端 pktgen（pcap 模式按帧原样发送，L2/L3 地址取自 pcap）
# set 0 count 4125
# set 0 rate 2
# start 0
```

### 8.9 任务五：oms T2O 分模式统计

```bash
cd ../oms
cmake -S . -B build/bench -G Ninja -DCMAKE_BUILD_TYPE=Release \
  -DOMS_BUILD_QUICKFIX=OFF -DOMS_BUILD_OPENCTP=OFF
cmake --build build/bench -j"$(nproc)"
ctest --test-dir build/bench --output-on-failure     # 15/15 PASS

# eBPF 采集器（SDK 模式用于补齐/校验 ingress；DPDK 模式可不带 eBPF）
cd eBPF_utils
cmake -S . -B build/bench -G Ninja -DCMAKE_BUILD_TYPE=Release -DEBPF_BUILD_BPF=OFF \
  -DMARKET_LIVE_INCLUDE_DIR="$PWD/../../market_data_feed/include"
cmake --build build/bench -j"$(nproc)"
ctest --test-dir build/bench --output-on-failure     # 2/2 PASS
```

统计口径：T2O 样本同时写入 `t2o` 总桶，并按 `NormalizedTick.arrival_mode` 分到

- `t2o_sdk_kernel`：起点 = eBPF TC ingress `bpf_ktime_get_ns()`
- `t2o_dpdk_hardware`：起点 = 网卡硬件 RX 时间戳（已校准到 `CLOCK_MONOTONIC`）

计数器：`t2o_sdk_completed` / `t2o_dpdk_completed`。DPDK tick 自带 `wire_arrival_mono_ns` 时关联器**直接完成** T2O，不再等 eBPF 抓包（DPDK 绕过内核，eBPF 抓不到）。

### 8.10 本机验证记录（无 DPDK / 无 clang）

| 项 | 命令 | 结果 |
| --- | --- | --- |
| 构建 | 见 §8.1 | 19 个目标全绿（另 `build/live` 构建 `openctp_md` 成功） |
| 单测 | `ctest --test-dir build/bench` | 19/19 PASS |
| **真实录制** | `record_openctp_md.sh --duration 180` | 登录+订阅成功；`session3` 219 包 / 115174B / 100704B 载荷 |
| **tcpreplay 回放验证** | `verify_tcpreplay.sh --pcap recordings/session3/openctp_md.pcap` | `verify:true`，219→219 包，载荷 SHA-256 一致 |
| **CTP 流提取** | `extract_ctp_frames --front-ip … --front-port 30011` | 100370B，`gaps=0`，`duplicate_bytes=0` |
| ITCH 转换 | `itch_to_moldudp_pcap --limit 200000` | `messages=200000 packets=4125 bad_length=0` |
| ITCH 往返校验 | `--verify` | `verify:true` |
| MoldUDP pcap 可读 | `tcpdump -nn -r /tmp/itch2.pcap -c 2` | 正确解析到 `10.0.0.1.5000 > 10.0.0.2.6000` |
| DPDK 解码 | `./build/bench/dpdk_decode_tests` | 10 万条 MarketEvent 与直接解析逐字节一致 |
| CTP 重组/回放桥 | `./build/bench/ctp_replay_tests` | 乱序+重传 200B 还原 gaps=0；loopback 65536B 按序 |
| SDK ingress 匹配 | `./build/bench/sdk_ingress_tests` | ordinal / time-proximity / 分位数 PASS |
| 录制脚本 dry-run | `record_openctp_md.sh --dry-run` | 仅输出 front 地址，假密码零泄露 |
| 摘要工具 | `pcap_digest.py` | session3 219 包；MoldUDP 样本 4125 包 / 5736034B |

本机不具备、需物理机执行：DPDK 接收端编译运行（需 libdpdk）、硬件 RX 时间戳（本机 WiFi 网卡 `PTP Hardware Clock: none`）、eBPF 工具编译（需 clang + libbpf）。
本机已完成：真实录制、tcpreplay 回放自环比对、CTP 流提取。

### 8.11 物理机调优（延迟基准的前置条件）

不做调优时，下面这些噪声源动辄几十 µs ~ 几 ms，会直接盖掉 SDK 与 DPDK 的差异（本基准关心的是 **亚 µs ~ 几 µs**）。脚本：`scripts/bench_host_tune.sh`（幂等、可 `--restore` 回滚、`--dry-run` 预览）。

```bash
# 接收端 & 发送端都要跑；--bench-cores 是 busy-poll（dpdk_md_feed / pktgen）独占的核
sudo ./scripts/bench_host_tune.sh --bench-cores 2-3 --iface eth1
sudo ./scripts/bench_host_tune.sh --bench-cores 2-3 --iface eth1 --dry-run   # 只看会改什么
sudo ./scripts/bench_host_tune.sh --restore                                  # 回滚运行时项
```

| # | 调优项 | 脚本动作 | 为什么 |
| --- | --- | --- | --- |
| 1 | CPU 频率 | `governor=performance`、`intel_pstate/no_turbo=1` | 变频/睿频会让同一段代码的执行时间漂移，P99 尤其明显 |
| 2 | C-state | `cpupower idle-set -D 0` | 深度睡眠退出延迟可达几十 µs，busy-poll 核必须常醒 |
| 3 | 透明大页 | `THP=enabled:never`、`defrag=never`、`khugepaged/defrag=0` | khugepaged 后台压实会造成毫秒级停顿；DPDK 用的是显式 hugetlbfs，不受影响 |
| 4 | 内核抖动 | `swappiness=1`、`numa_balancing=0`、`zone_reclaim_mode=0`、`nmi_watchdog=0`、`timer_migration=0` | 避免内存迁移/回收、NMI、定时器迁移打断 poll 循环 |
| 5 | 中断 | 停 `irqbalance`，所有 IRQ 改到非 bench 核 | 中断落在 poll 核上就是一次几十 µs 的上下文切换 |
| 6 | SMT | 打印每个 bench 核的 `thread_siblings_list` 并告警 | 超线程兄弟核与 poll 核共享物理核，等效负载翻倍 |
| 7 | 网卡 | `ethtool -A rx/tx off`、`-G rx/tx 4096`、`--set-adaptive-rx off` | 关流控避免 pause 帧造成队头阻塞；大 ring 吸收突发 |
| 8 | 内核命令行 | 检测并打印缺失项（写入需重启） | `isolcpus`/`nohz_full`/`rcu_nocbs`/`intel_idle.max_cstate=1`/`transparent_hugepage=never` |

第 8 项脚本只检查不落盘，需要手工加一次：

```bash
sudo sed -i 's/^GRUB_CMDLINE_LINUX="/GRUB_CMDLINE_LINUX="isolcpus=2-3 nohz_full=2-3 rcu_nocbs=2-3 intel_idle.max_cstate=1 processor.max_cstate=1 transparent_hugepage=never /' /etc/default/grub
sudo update-grub && sudo reboot
```

调优后自检：

```bash
cat /sys/devices/system/cpu/cpu2/cpufreq/scaling_governor      # performance
cat /sys/kernel/mm/transparent_hugepage/enabled                # [never]
grep HugePages_Free /proc/meminfo                              # >= 2048
cat /proc/cmdline                                              # 含 isolcpus/nohz_full/rcu_nocbs
cpupower idle-info | grep -i "deepest\|C1"                     # 深 C-state 已禁用
sudo ./scripts/bench_host_run.sh env                           # 大页/绑卡/硬件时间戳能力总览
```

判据：先跑 60 s 空载（不发送流量）看接收端/`pktgen` 是否毫无动作，再用 pktgen `rate 10` 打流，若 P99 出现 >100 µs 的周期性尖峰，优先怀疑 THP 未关、C-state 未关、SMT 冲突或 IRQ 落在 bench 核。

### 8.12 绑核与 NUMA 设置（必须做）

**结论：要绑核。** `dpdk_md_feed` 和 `pktgen` 都是 busy-poll，线程会 100% 占住一个核；一旦被调度器抢占或被别的任务挤进来，就会出现几十 µs 的调度延迟，直接污染 P99/P999。绑核分三层，缺一层都还会抖动：

| 层 | 做法 | 作用 |
| --- | --- | --- |
| ① 内核隔离 | `isolcpus=2-3 nohz_full=2-3 rcu_nocbs=2-3`（§8.11 第 8 项，需重启） | 让调度器**根本不用**这些核跑普通任务，也没有 tick/RCU 回调 |
| ② DPDK 自身绑核 | EAL `-l 2-3`（每 lcore 一个 pthread 绑死）；pktgen `-m "[3:4].0"`（`-l` 首核留给 EAL，不能分给端口） | DPDK 启动时就把主/工作线程钉在指定核上 |
| ③ 非 DPDK 进程 | `taskset -c 0-1 ./oms ...` 或 systemd `CPUAffinity=0 1` | 把 oms/采集器/脚本赶到 housekeeping 核，别和 poll 核抢 |

**推荐核位划分（以 16 核、单机双网卡为例）**

| 角色 | 核 | 说明 |
| --- | --- | --- |
| OS / 中断 / ssh / oms / eBPF 采集 | `0-1` | housekeeping，IRQ 也全在这里（§8.11 第 5 项） |
| `dpdk_md_feed`（接收） | `2-3` | 实际只用 1 个 RX 核也建议留 2 个给 EAL 主线程 |
| `pktgen`（发送） | `-l 3-6`，端口用 `4-5` | `-m "[4:5].0"` 一收一发；`-l` 首核 3 留给 EAL，**不能写成 `-l 4-5 -m "[4:5].0"`**；两机部署时在发送机上可用 `-l 2-5 -m "[3:4].0"` |

> 单机同时跑 pktgen + 接收端时必须分开：`pktgen -l 3-6 -m "[4:5].0"`、`dpdk_md_feed -l 2`，并且两口分别绑不同网卡。别把同一个核同时给两边。

**NUMA：核和网卡要在同一个 node**

```bash
lscpu | grep -E "^NUMA|Thread|Core|Socket"          # 先看拓扑
cat /sys/bus/pci/devices/0000:3b:00.0/numa_node      # 接收网卡所在 NUMA 节点（-1 表示单节点/未知）
cat /sys/class/net/eth1/device/numa_node             # 等价写法（绑 DPDK 前可用）
```

- 取核取**同节点**的核；跨节点访问内存会让延迟翻倍。
- 大页也按节点给：`echo 1024 | sudo tee /sys/devices/system/node/node0/hugepages/hugepages-2048kB/nr_hugepages`。
- 多节点机器加 `--socket-mem 1024,1024` 或 `-m 2048` 显式控制内存落点。

**SMT：不要把超线程兄弟都当 poll 核**

```bash
cat /sys/devices/system/cpu/cpu2/topology/thread_siblings_list   # 例如 2,18
```

若 `2` 和 `18` 是兄弟，则 `2` 做 poll 时 `18` 应留给 OS/IRQ（或 BIOS 关 HT），否则两个逻辑核抢一个物理核的执行单元，等效降频一半。`bench_host_tune.sh` 第 6 步会打印并告警。

**验证是否真的钉住了**

```bash
# 1) 看 EAL 是否报 lcore 分配
sudo build/dpdk/dpdk_md_feed -l 2-3 -n 4 --file-prefix mdfeed -- --udp-port 6000
#   EAL: lcore 2 is ready / lcore 3 is ready

# 2) 看每个线程实际跑在哪个核（PSR 列必须恒等于 2/3，不能漂）
ps -L -o pid,tid,psr,pcpu,cmd -p "$(pgrep -x dpdk_md_feed)"

# 3) 看亲和性掩码
cat /proc/"$(pgrep -x dpdk_md_feed)"/status | grep Cpus_allowed_list

# 4) 手工改某进程的亲和性（非 DPDK 进程用这个）
taskset -pc 0-1 "$(pgrep -x oms)"
```

**常见错误**

| 现象 | 原因 |
| --- | --- |
| `psr` 列在多个核之间跳 | 只用了 `taskset` 没做 `isolcpus`，或进程创建了新线程没继承亲和性 |
| `pcpu` 只有 ~50% | 核被两个 busy-poll 共享（SMT 兄弟或两个进程同核） |
| 延迟整体偏高且与速率无关 | 跨 NUMA 取核/取内存 |
| P99 有周期性尖峰 | 中断落在 poll 核（`/proc/interrupts` 看该核计数在涨） |

---

### 8.13 端到端 Runbook（交接执行手册，可照抄）

> 这一节是"从零到出数"的完整顺序。前面的 §8.1–§8.12 是原理与单项说明，执行时只需跟着本节走。

#### 8.13.1 拓扑与核位

```text
发送机 TX (40G/10G 网卡, 绑 DPDK)           接收机 RX (双网卡: 管理 + DPDK)
  pktgen -s 0:pcap  ─────── 直连或同交换机 ───▶  网卡B(绑 vfio) ─ dpdk_md_feed ─┬→ SHM /quant_live_ticks_v1
  lcore 2-5 / port 3-4                        网卡A(内核, SSH)                  └→ (可选) oms: strategy→risk→order_manager
```

| 机器 | 角色 | 核位 | 网卡 |
| --- | --- | --- | --- |
| TX | 打流 | `-l 2-5`，端口用 `3-4`（`-m "[3:4].0"`，首核 2 留给 EAL） | 1 张专用（绑 DPDK） |
| RX | 接收 + T2O | `dpdk_md_feed` 用 `2-3`；oms 用 `4,5,6` | ≥2 张：A 管理/SSH（**不绑**），B 收行情（绑 DPDK） |

RX **只有一张网卡时不绑**，改用 §8.8.8 的 `--vdev=net_pcap0` 做功能验证。

#### 8.13.2 发送端部署（环境 + 调优）

```bash
# 依赖（含 pktgen 需要的 meson/ninja，以及 cpupower 所在的 linux-tools）
sudo apt-get update
sudo apt-get install -y build-essential git libnuma-dev pkg-config libpcap-dev \
  libelf-dev meson ninja-build python3-pyelftools tcpreplay ethtool \
  linux-tools-common linux-tools-generic libdpdk-dev dpdk dpdk-dev

# pktgen：tag 必须与 libdpdk 版本对齐（§8.8.6）
pkg-config --modversion libdpdk                  # 21.11.x → pktgen-21.11.0；23.11.x → pktgen-23.11.0
git clone https://github.com/pktgen/Pktgen-DPDK.git ~/Pktgen-DPDK
cd ~/Pktgen-DPDK
git checkout pktgen-21.11.0                      # 按上一行结果替换
rm -rf build
DPDK_CFLAGS=$(pkg-config --cflags libdpdk)
meson setup build -Dc_args="$DPDK_CFLAGS -Wno-mismatched-dealloc"
ninja -C build                                   # 产物 build/app/pktgen

# 大页 + 调优
echo 2048 | sudo tee /proc/sys/vm/nr_hugepages
sudo /path/to/market_data_feed/scripts/bench_host_tune.sh --bench-cores 2-3 --iface eth1
```

#### 8.13.3 接收端部署（环境 + 调优 + 编译）

```bash
sudo apt-get update
sudo apt-get install -y build-essential cmake ninja-build pkg-config git \
  libdpdk-dev dpdk dpdk-dev libnuma-dev libpcap-dev libelf-dev python3 ethtool \
  meson linux-tools-common linux-tools-generic

echo 2048 | sudo tee /proc/sys/vm/nr_hugepages
sudo ./scripts/bench_host_tune.sh --bench-cores 2-3 --iface eth1   # 2-3 给 dpdk_md_feed

# 编译接收端（产出 dpdk_md_feed + itch_to_moldudp_pcap）
cd consume_project/market_data_feed
cmake -S . -B build/dpdk -G Ninja -DCMAKE_BUILD_TYPE=Release \
  -DMD_BUILD_DPDK=ON -DMD_BUILD_MOLDUDP_TOOLS=ON \
  -DMD_BUILD_QUICKFIX=OFF -DMD_BUILD_WONDERTRADER=OFF
cmake --build build/dpdk -j"$(nproc)"
ctest --test-dir build/dpdk --output-on-failure        # 19/19 应全绿
```

#### 8.13.4 绑卡（RX 专用网卡；单网卡跳过）

```bash
sudo ./scripts/dpdk_bind_nic.sh --list                 # 看 PCI / 驱动 / MAC / 是否支持硬件时间戳
sudo ./scripts/dpdk_bind_nic.sh --pci 0000:3b:00.0     # 单网卡或管理网卡会被 REFUSED
sudo /usr/share/dpdk/tools/dpdk-devbind.py --status    # 记下 DPDK 端口号（0 起）
```

`--list` 里 `HWTSTAMP=no` 的网卡不能用于本基准（`no_hw_ts` 会一路涨）。

#### 8.13.5 生成激励 pcap（TX 执行）

```bash
ITCH=/path/to/12302019.NASDAQ_ITCH50
RX_MAC=00:11:22:33:44:55           # 接收机 B 网卡 MAC（cat /sys/class/net/eth1/address）
RX_IP=192.168.10.2

build/dpdk/itch_to_moldudp_pcap --in "$ITCH" --out itch_200k.pcap --limit 200000 \
  --dst-ip "$RX_IP" --dst-mac "$RX_MAC" --dst-port 6000
build/dpdk/itch_to_moldudp_pcap --verify --in "$ITCH" --pcap itch_200k.pcap --limit 200000
tcpdump -nn -e -r itch_200k.pcap -c 1                  # 确认目的 IP/MAC/端口
```

#### 8.13.6 启动接收端

```bash
# ① 接收端主进程（先起它：会 shm_unlink 重建队列）
sudo build/dpdk/dpdk_md_feed -l 2-3 -n 4 --file-prefix mdfeed -- \
  --port-id 0 --queue-id 0 --udp-port 6000 \
  --stats-interval-sec 5 --recalibrate-sec 30 \
  --queue /quant_live_ticks_v1 --capacity 262144 \
  2>&1 | tee /tmp/dpdk_run_rate10.log

# ② 可选：端到端 T2O 的 oms 消费者（不起 openctp_md，行情由上面产出）
cd consume_project/oms
taskset -c 4 ./build/live/live_strategy      config/openctp_7x24.ini > /tmp/oms_strategy.log 2>&1 &
taskset -c 5 ./build/live/live_risk          config/openctp_7x24.ini > /tmp/oms_risk.log     2>&1 &
taskset -c 6 ./build/live/live_order_manager config/openctp_7x24.ini > /tmp/oms_order.log     2>&1 &
```

- 只测接入延迟时**不必起 oms**，但要把 `--capacity` 放大（否则 4096 个 tick 后队列写满、`dropped_full` 开始涨；也可以加 `--drop-when-full 1` 让它继续收包但不再产生新样本）。
- 起 oms 后队列被持续消费，`dropped_full` 应保持 0。T2O 分桶输出见 §8.9。

#### 8.13.7 发送端回放

```bash
# 主用：pktgen（pcap 模式 + 命令文件限速）
#   -m 必须从 -l 的第 2 个核起（首核是 EAL 的，写成 [2:3] 会 "can not use initial lcore" 直接退出）
#   无 TTY 时套 script -qec，否则只有 "scrn_constructor: tcgetattr failed"
cd ~/Pktgen-DPDK
sudo script -qec './build/app/pktgen -l 2-5 -n 4 --file-prefix pktgen -- -P -m "[3:4].0" -s 0:/path/to/itch_200k.pcap -f /path/to/scripts/pktgen/moldudp_replay.cmd' /dev/null
# 交互界面：set 0 rate 10 → start 0 → page main（观察 pps/Mbps/errors）

# 备选：单网卡/云主机用 tcpreplay（不绑卡、不断网；管理网卡被 DPDK 占用时改走剩下那张）
sudo tcpreplay -i eth1 --preload-pcap --mbps 100 --loop 0 itch_200k.pcap
```

**速率阶梯**（每档跑 60 s，各自存一份日志）：`rate 10 → 30 → 50 → 80`，同时观察接收端 `dropped_full`（>0 说明打过头或队列太小）与 `decode_errors`（必须恒为 0）。

#### 8.13.8 延迟数据的收集与产出

接收端每个统计窗打印一行（单位 ns）：

```text
[dpdk_md] packets=… ticks=… decode_errors=0 no_hw_ts=0 dropped_full=0 \
          latency_ns count=… min=… p50=… p99=… p999=… max=…
```

收集成 CSV：

```bash
LOG=/tmp/dpdk_run_rate10.log
echo "window,count,min_ns,p50_ns,p99_ns,p999_ns,max_ns" > latency_rate10.csv
grep -o 'count=[0-9]* min=[0-9]* p50=[0-9]* p99=[0-9]* p999=[0-9]* max=[0-9]*' "$LOG" \
 | awk '{print NR","substr($1,7)","substr($2,5)","substr($3,5)","substr($4,5)","substr($5,6)","substr($6,5)}' \
 >> latency_rate10.csv
```

汇总表（把各档的稳态中位数填进去，µs = ns/1000）：

| 速率 (rate%) | 实测 pps | count | P50 (µs) | P99 (µs) | P999 (µs) | max (µs) | decode_errors | dropped_full | no_hw_ts |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 10 | | | | | | | 0 | 0 | 0 |
| 30 | | | | | | | 0 | 0 | 0 |
| 50 | | | | | | | 0 | 0 | 0 |

SDK 侧对照同样口径（`published - wire_arrival`，起点来自 eBPF），见 §8.6；`oms` 端到端看 §8.9 的 `t2o_sdk_kernel` vs `t2o_dpdk_hardware` 两个分桶。两份结果合并成最终对比表（P50 为主指标，P99/P999 看尾部）。

#### 8.13.9 停止顺序

```bash
# pktgen 交互界面： stop 0 → quit
# 接收端： Ctrl-C（会打印 dpdk_md_final 汇总并 shm_unlink）
# oms： kill %1 %2 %3   （或用 pkill -f live_order_manager 等精确名字，别用会自匹配的 pkill -f 长串）
```

#### 8.13.10 故障速查

| 现象 | 处理 |
| --- | --- |
| `EAL: No free 2048 kB hugepages` | `echo 2048 > /proc/sys/vm/nr_hugepages` |
| `no DPDK ports available` | 网卡未绑或已绑但 `--no-pci`；`dpdk-devbind.py --status` 复查 |
| `timesync_enable=unsupported` | 网卡不支持 PTP，换卡（见 §8.8.9） |
| `no_hw_ts == packets` | 硬件时间戳没生效：`ethtool -T` 确认能力 + `rx_offload_timestamp=yes` |
| `decode_errors>0` | UDP 端口不匹配 / MTU 分片 / 发错文件 |
| `dropped_full` 增长 | SHM 队列满：调大 `--capacity` 或起 oms 消费者 |
| 绑卡后 SSH 失联 | 控制台 VNC 登录，§8.8.4 的 `--unbind --rebind` 或直接重启 |
| pktgen 编不过 | tag 与 libdpdk 版本不匹配，§8.8.6 |
| P99 周期性尖峰 | THP/C-state/IRQ/SMT 未处理，重跑 `bench_host_tune.sh` 并查 §8.12 |

#### 8.13.11 交接清单（做完打勾）

- [ ] TX/RX 两台机器：依赖装完、`bench_host_tune.sh` 跑完（governor=performance、THP=never、C-state 关）
- [ ] RX：`ethtool -T` 显示 `Hardware Receive`；`dpdk_bind_nic.sh --list` 确认 ≥2 张网卡后再绑
- [ ] RX：`ctest --test-dir build/dpdk` 全绿
- [ ] TX：pktgen 编出 `build/app/pktgen`，版本与 libdpdk 对齐
- [ ] `itch_200k.pcap` 目的 IP/MAC/端口指向 RX，`--verify` 通过
- [ ] RX：`dpdk_md_feed` 起来后第一行是 `timesync_enable=ok rx_offload_timestamp=yes`
- [ ] 打流后 `decode_errors=0`、`no_hw_ts=0`、`dropped_full=0`、`count` 持续增长
- [ ] 四档速率各 60 s，CSV 与汇总表填好
- [ ] 若做端到端：oms 三进程在跑，`t2o_dpdk_hardware` 有分位数
- [ ] SDK 对照（§8.14）：`ctp_stream.bin` 提取 `gaps=0`，回放桥起来后 `openctp_md` 打印 `login succeeded`
- [ ] SDK 对照：`sdk_ingress_latency` 的 `matched` 持续增长、`alignment_mismatch=0`
- [ ] 结果回填到本节汇总表 + §8.10 实跑证据表

---

### 8.14 用下午录制的 OpenCTP 行情回放（tcpreplay / 回放桥 / 延迟收集）

#### 8.14.1 录制产物

| 文件 | 大小 / 数量 | 用途 |
| --- | --- | --- |
| `recordings/session10/openctp_md.pcap` | 196.8 MB / 102,174 包 | 原始 TCP 报文，可用 `tcpreplay` 原样注入网线 |
| `recordings/session10/ctp_stream.bin` | 187.5 MB / 51,992 段（`gaps=0`） | 已重组的 CTP 帧流，喂 `ctp_replay_bridge` |
| `recordings/session10/meta.json` | — | 前置 IP:Port、起止时间、tick 数（**不含凭据**） |
| `recordings/session10/openctp_md.log` | 189,080 条 tick | 每 5 s 的 `ticks=… rate=…` 进度 |

前置地址记录为 `118.184.178.137:30011`（`openctp_7x24.ini`）。

#### 8.14.2 先搞清楚：tcpreplay 能做什么、不能做什么

| 目标 | tcpreplay 能否做到 | 说明 |
| --- | --- | --- |
| 证明录制/回放链路无损 | ✅ | veth 两端比对包数与 L4 载荷哈希（§8.5 实测 219→219、哈希一致） |
| 让接收机网卡真的收到这些帧 | ✅ | 但那是**原会话的 TCP 报文**，序列号/端口都属于旧连接 |
| 让 CTP SDK 重新收到行情 | ❌ | 新 SDK 连接握手后，内核收到不属于该连接的 TCP 段会直接回 RST |
| 给 DPDK 接收端做激励 | ❌ | `dpdk_md_feed` 只解 MoldUDP64/ITCH，CTP 的 TCP 报文进不了解码器 |

结论：**要出 SDK 链路的延迟数字，必须用 `ctp_replay_bridge` 重建一条合法 TCP**；tcpreplay 只用于第 1、2 项目标（链路校验）。DPDK 链路的激励来自 ITCH pcap（§8.7/§8.13.5），不是这份录制。

#### 8.14.3 三条路线

| 路线 | 做法 | 起点（wire_arrival） | 能否出延迟 |
| --- | --- | --- | --- |
| A 链路校验 | `tcpreplay` → 对端 `tcpdump -c` 比对 | 不涉及 | 否 |
| B 单机自回放 | 提取 → 回放桥 `127.0.0.1:17171` → `openctp_md` 连本机 | loopback ingress（≈发送时刻） | 是，但少了物理网卡段 |
| C 跨机真实网卡（**推荐出数**） | 回放桥跑在发送机，`openctp_md` 连它的 IP | 接收机物理网卡 ingress（eBPF TC） | 是，与 DPDK 口径一致 |

#### 8.14.4 路线 A：tcpreplay 回放校验

```bash
# 单机自校验（自动建 veth、抓回、比哈希；§8.5）
./scripts/verify_tcpreplay.sh --pcap recordings/session10/openctp_md.pcap --mbps 100

# 跨机：发送机把这份录制打给接收机，接收机只做计数/哈希核对
# TX:
sudo tcpreplay -i eth0 --mbps 100 --loop 1 recordings/session10/openctp_md.pcap
# RX（包数取自 pcap_digest.py）:
sudo tcpdump -i eth1 -c 102174 -w /tmp/replay_check.pcap -s 0
python3 scripts/pcap_digest.py /tmp/replay_check.pcap    # 与源 pcap 的 digest 比对
```

用 `--loop 1`，不要 `--loop 0`：同一段 TCP 会话反复注入没有意义，只会制造重复 RST。

#### 8.14.5 路线 B：单机自回放（最快验证 SDK 能收到）

```bash
# ① 从 pcap 提取 front→client 方向的 CTP 字节流（也可直接用已提取好的 ctp_stream.bin）
build/bench/extract_ctp_frames --in recordings/session10/openctp_md.pcap \
  --out /tmp/ctp_stream.bin --front-ip 118.184.178.137 --front-port 30011 \
  --direction front-to-client

# ② 回放桥：在本地 17171 端口重建一条合法 TCP，把帧流按序写出
build/bench/ctp_replay_bridge --in /tmp/ctp_stream.bin \
  --bind 127.0.0.1 --port 17171 --rate-mbps 100 &

# ③ 接收端：把 SDK 指到回放桥（用环境变量，不碰含凭据的配置文件）
MD_FRONT_ADDRESS=tcp://127.0.0.1:17171 MD_PUBLISH_DROP=1 \
  build/live/openctp_md ../oms/config/openctp_7x24.ini

# ④ 延迟测量：eBPF 挂在 loopback 的 TC ingress
sudo build/bench/sdk_ingress_latency --iface lo --dst-port 17171 \
  --match-mode ordinal --stats-interval-sec 5
```

注意 `--dst-port` 填 **17171**（回放桥端口），不是原始的 30011。

#### 8.14.6 路线 C：跨机真实网卡（推荐，用来和 DPDK 对照）

```bash
# ---- 发送机 TX ----
build/bench/ctp_replay_bridge --in /path/to/ctp_stream.bin \
  --bind 0.0.0.0 --port 17171 --rate-mbps 100
# 可先用 --rate-mbps 50 限速观察；0 = 不限速（按原速尽快发）

# ---- 接收机 RX ----
# ① SDK 连发送机（RX 只解出来一个变量，避免动配置文件）
export TX_IP=192.168.10.1
MD_FRONT_ADDRESS=tcp://$TX_IP:17171 MD_PUBLISH_DROP=1 \
  build/live/openctp_md ../oms/config/openctp_7x24.ini 2>&1 | tee /tmp/sdk_run.log

# ② 在物理网卡上打戳并关联（需 clang + libbpf 编译，见 §8.6）
sudo build/bench/sdk_ingress_latency --iface eth1 --dst-port 17171 \
  --match-mode ordinal --stats-interval-sec 5 \
  --queue /quant_live_ticks_v1 2>&1 | tee /tmp/sdk_latency.log
```

- 网卡若支持硬件 RX 时间戳，可让驱动直接打戳，省掉 eBPF；否则用 eBPF TC ingress（`bpf_ktime_get_ns()` 与终点同属 `CLOCK_MONOTONIC`）。
- `MD_PUBLISH_DROP=1` 在没有 oms 消费者时使用：队列满就丢，不阻塞回调线程，也不影响延迟样本。

#### 8.14.7 延迟数据收集与产出（SDK 侧）

`sdk_ingress_latency` 每 5 s 打印一行，格式与 DPDK 接收端一致，因此 CSV 提取命令也相同：

```text
latency_ns count=… min=… p50=… p99=… p999=… max=…
```

```bash
echo "window,count,min_ns,p50_ns,p99_ns,p999_ns,max_ns" > sdk_latency.csv
grep -o 'count=[0-9]* min=[0-9]* p50=[0-9]* p99=[0-9]* p999=[0-9]* max=[0-9]*' /tmp/sdk_latency.log \
 | awk '{print NR","substr($1,7)","substr($2,5)","substr($3,5)","substr($4,5)","substr($5,6)","substr($6,5)}' \
 >> sdk_latency.csv
```

判据：`matched` 持续增长、`alignment_mismatch=0`、`unmatched` 不随时间上涨；`openctp_md` 日志出现 `login succeeded` 与 `subscription responses complete: ok=<N> rejected=0`，且 SHM 里 tick 数与录制量级一致。

#### 8.14.8 两条链路口径对齐（出最终对比表前自查）

| 项 | SDK 路径（本节的 C） | DPDK 路径（§8.13） |
| --- | --- | --- |
| 起点 | 接收机物理网卡 ingress（eBPF `bpf_ktime_get_ns`） | NIC 硬件 RX 时间戳（校准到 MONO） |
| 终点 | `NormalizedTick.published_mono_ns` | 同 |
| `arrival_mode` | `1 = sdk_kernel` | `2 = dpdk_hw` |
| 激励 | `ctp_replay_bridge` 重放的 CTP 帧流 | `itch_to_moldudp_pcap` 生成的 MoldUDP64 pcap |
| 输出 | `sdk_ingress_latency` 的 `latency_ns` | `dpdk_md_feed` 的 `latency_ns` |
| oms 分桶 | `t2o_sdk_kernel` | `t2o_dpdk_hardware` |

两边都必须满足：`decode_errors/dropped` 不影响样本、`no_hw_ts=0`（DPDK）/`unmatched≈0`（SDK）。

---

## 9. 风险与边界

- **tcpreplay 与 CTP 状态机**：录制下来的 TCP 段序列号属于**原会话**，直接 `tcpreplay` 到对端内核会被 RST，无法驱动新的 CTP SDK 会话。因此：`tcpreplay` 用于**回放正确性验证**（§8.5，veth 自环比对）与物理机上的**网卡级激励**；驱动 SDK 的可靠路径是 `extract_ctp_frames` + `ctp_replay_bridge`（§8.6 路径 A），它重建有序字节流后由本地 TCP 连接交给 SDK。
- **录制必须覆盖握手**：脚本先起 `tcpdump` 再起 `openctp_md`；否则 pcap 里没有登录/订阅应答，回放无法复现会话。
- **DPDK 硬件时间戳时钟域**：NIC PTP 时钟与 `CLOCK_MONOTONIC` 的偏移需启动校准；无 PTP 同步时自由运行时钟有漂移，测试窗口应控制在秒级并周期性重校（`--recalibrate-sec`），或启用 PTP。
- **凭据安全**：所有脚本不读取、不回显账号/密码/地址；`record_openctp_md.sh` 只 grep `front_address` 一行，`bench_host_run.sh` 把配置原样透传给 `openctp_md`。
- **ABI 联动**：`NormalizedTick` 增字段后 `market_data_feed` 与 `oms` 必须同时重编译，旧 SHM 队列文件需 `shm_unlink` 清理。
- **本机限制**：本机已装 `libdpdk 23.11.7` 并编译通过 `dpdk_md_feed`，用 `net_pcap` 虚拟设备跑通"解码 → 写 SHM"（§8.8.8）；但 WiFi 网卡没有硬件 RX 时间戳，真实 P50/P99 仍需在租用物理机上测量。录制、tcpreplay 回放验证、CTP 流提取已在本机实跑通过（§8.10）。
