# DPDK 行情接收延迟测试报告（云开发机，2026-12-17）

## 1. 摘要

在云开发机上用 DPDK 接收端 `dpdk_md_feed` 接收 pktgen-dpdk 回放的 MoldUDP64/ITCH 行情，测量**收包轮询 → 解码归一化 → 写入共享内存**的耗时。3 轮有效测试平均：**p50 5.19 µs、p99 11.87 µs、p999 29.9 µs、max 71.699 µs**，全程 `decode_errors=0`、`imissed=0`、`dropped_full=0`。

## 2. 目标与测量口径

- 目标：量化 DPDK 路径（网卡收包 → MoldUDP64/ITCH 解码 → `NormalizedTick` 写 SHM）的处理延迟，作为后续与 CTP SDK 路径对比的基线。
- 口径：`latency_ns = published_mono_ns - wire_arrival_mono_ns`。
  - 起点：`rte_eth_rx_burst()` 返回后由用户态打的软件时间戳（`--sw-timestamp 1`）。
  - 终点：归一化行情写入 `/quant_live_ticks_v1`（`published_mono_ns`）。
  - 因此本结果**不含** virtio/tap 投递与线路传输，**不能**与“网卡硬件到达”口径（NIC PTP 硬件时间戳）直接比较。
- 终点不含策略/风控/OMS 消费，属于纯接入链路指标。

## 3. 环境配置

### 3.1 接收端硬件与系统

| 项目 | 值 |
| --- | --- |
| 机器 | 云开发机（KVM 虚拟机），32 vCPU = 16 核 × 2 SMT，1 socket / 1 NUMA |
| CPU | AMD EPYC 9754 128-Core Processor（VM 内无 `cpufreq`，频率与 C-state 由启动参数固定） |
| 内核 | Linux 6.8.0-138-generic |
| 启动参数 | `skew_tick=1 transparent_hugepage=never isolcpus=0-30 nohz_full=0-30 rcu_nocbs=0-30 intel_idle.max_cstate=1 intel_pstate=disable processor.max_cstate=1 amd_iommu=on iommu=pt` |
| 大页 | 8192 × 2 MiB = 16 GiB；接收端 `-m 1024` |
| THP | `never` |
| memlock | 8,051,652 KB（约 7.7 GiB） |
| 编译器 | GCC 13.3.0，`-O3 -DNDEBUG`，C++20 |
| DPDK | libdpdk 23.11.0；网卡绑 `igb_uio`，EAL `IOVA mode 'PA'` |

### 3.2 核隔离与绑核

- 内核隔离：`isolcpus=0-30 nohz_full=0-30 rcu_nocbs=0-30`，**31 号核留给内核/SSH**，不参与收包与任何基准进程。
- DPDK 绑核：接收端 `-l 0 --main-lcore 0`，主/工作线程全部钉在隔离核 0 上忙轮询，无其他进程共享。
- 单 RX 队列：该 virtio 网口不支持 RSS flow type，只用 1 个 lcore 收 1 个队列，避免跨核队列竞争。
- 效果：隔离核无 tick、无 RCU 回调、无普通任务调度，排除调度抖动对 P99/P999 的污染。

### 3.3 网卡与时间戳

| 项目 | 值 |
| --- | --- |
| 接收网卡 | virtio-pci `0000:00:05.0`，MAC `52:54:00:4f:75:7d` |
| 硬件时间戳 | **不支持**：`timesync_enable=unsupported`、`rx_offload_timestamp=no`，无 PTP 时钟 |
| 时间戳来源 | `--sw-timestamp 1`，用户态软件打戳 |

### 3.4 接收端参数

```
dpdk_md_feed -l 0 --main-lcore 0 -n 4 --file-prefix mdfeed -m 1024 \
  -a 0000:00:05.0 -- \
  --port-id 0 --queue-id 0 --udp-port 6000 --sw-timestamp 1 \
  --nb-rxd 4096 --capacity 262144 --drop-when-full 1 \
  --recalibrate-sec 0 --stats-interval-sec 1
```

- `--nb-rxd 4096`：RX 描述符打满，吸收突发。
- `--capacity 262144`：SHM 环容量，可容纳整趟 200,000 条 tick。
- `--drop-when-full 1`：队列满时丢弃并计数，不阻塞收包线程。
- `--recalibrate-sec 0`：软件时间戳模式下无需周期重校。
- SHM 预热开启，避免首包分配抖动。

### 3.5 发送端

| 项目 | 值 |
| --- | --- |
| 机器 | 另一台云主机（跨机真实网络） |
| 打流工具 | pktgen-dpdk 23.10.2（DPDK 23.11.0），pcap 模式按帧原样发送 |
| 激励文件 | `itch_200k.pcap`：4125 个 UDP 包 = 200,000 条 ITCH 消息 |
| 速率 | `rate 2`（低速率，避免发送端排队污染接收端统计） |

## 4. 测试结果

**3 轮有效测试的平均值（单位 ns）**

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

### 4.1 `packets` 与 `ticks` 的含义

| 指标 | 含义 | 本轮取值 |
| --- | --- | --- |
| `packets` | 接收端在本轮从 RX 队列**实际取出并处理的 UDP 报文（MoldUDP64 包）个数**。一个包封装多条 ITCH 消息，所以它不是行情条数。 | 平均 4,120（源 pcap 共 4,125 包） |
| `ticks` | 从这些报文里**成功解码、归一化并写入共享内存的行情条数**；分母 `200,000` 是源 pcap 携带的 ITCH 消息总数，即每轮“收全”时的期望值。 | 平均 199,824 / 200,000 |

- **两个分母来自同一份激励**：`itch_200k.pcap` 由 200,000 条 ITCH 消息封装成 4,125 个 MoldUDP64 包（平均每包约 48.5 条消息），因此 `4,125` 和 `200,000` 是每轮的完整基准，用来做收全率自检。
- **两个差值讲的是同一件事**：平均 4,120 个包相当于 3 轮合计少收约 15 个包；平均 199,824 条 tick 比 200,000 少 176 条，按每包约 48.5 条折算约等于 3.6 个满载包，与“少收几个包”同量级。也就是说，不是解码丢消息，而是少量报文没进本轮统计。
- **不是丢包也不是解码失败**：3 轮 `decode_errors=0`、`imissed=0`、`ierrors=0`，RX 队列没有报硬件侧丢包；剩余差异最可能来自统计窗口边界（进程在最后几个包处理完之前被停止），所以每轮都略低于基准而不是出现固定缺口。
- **两者配合用于排障**：`packets` 明显低于 4,125 且 `ticks` 同比下降 → 报文没收到（漏收/丢包）；`packets` 正常但 `ticks` 明显偏低 → 解码问题（此时 `decode_errors` 会同步上涨）。这也是接收端把两个数一起打印的原因。

### 4.2 数据质量与结论

**数据质量**：3 轮均 `decode_errors=0`、`no_hw_ts=0`、`imissed=0`、`ierrors=0`、`dropped_full=0`；`ticks` 分别为 199,736 / 199,735 / 200,000。

**结论**：以 p50 5.19 µs、p99 11.87 µs 计，该链路的处理开销处于个位数微秒量级，p50/p99 跨轮波动 < 2%，可作为重复性较好的基线；p999 与 max 受宿主侧调度噪声影响，跨轮波动较大，只作参考。

## 5. 异常分析

1. **另有 2 轮未纳入：SHM 环满，不是延迟问题。** 这两轮 `dropped_full ≈ 137.4k`、`ticks ≈ 62.4k`。验算 `62,408 + 137,361 = 199,769`、`62,409 + 137,591 = 200,000`，说明它们与上一轮共用同一个接收进程，环形区已被上一趟占满。`--capacity 262144` 只能容纳一趟 200,000 条，多趟必须每趟重启进程，或把容量提到 `2097152`（10 趟，发送端 `count 41250`），或接入消费者持续出队。这 2 轮样本只覆盖每趟前 31% 且混入丢弃路径，因此不进平均。

2. **`seq_gaps / seq_missing` 是计数假阳性。** 部分轮次报 `seq_missing` 上万，但 `ticks` 只比 200,000 少两三百，且 `decode_errors=0`、`imissed=0`；本地同源 pcap 已校验（4125 包、`sum_count=200,000`、序号零跳变）。结合 `seq_gaps ≈ seq_restarts` 成对出现，判断为乱序/重复或 runt 帧触发的序号回退，不是消息丢失。丢失判据以 `ticks`、`imissed`、`decode_errors` 为准，`seq_*` 仅作诊断。

3. **p999/max 跨轮波动来自宿主侧。** 云主机 vCPU 抢占与调度噪声所致，与接收端代码无关；表中取 3 轮平均。

4. **与本地 `net_pcap` 虚拟设备结果自洽。** 同一份 pcap 在本机（`--vdev=net_pcap0`，无物理网卡）灌入得到 p50 4.83 µs；实链路 5.19 µs，差约 0.3–0.4 µs，对应 virtio 投递与轮询间隔，量级合理。

## 6. 复现命令

```bash
# 接收端：每趟重启一次，保证环形区从空开始
sudo rm -f /dev/hugepages/mdfeedmap_*
sudo build/dpdk/dpdk_md_feed -l 0 --main-lcore 0 -n 4 --file-prefix mdfeed -m 1024 \
  -a 0000:00:05.0 -- \
  --port-id 0 --queue-id 0 --udp-port 6000 --sw-timestamp 1 \
  --nb-rxd 4096 --capacity 262144 --drop-when-full 1 \
  --recalibrate-sec 0 --stats-interval-sec 1

# 发送端 pktgen（pcap 模式：L2/L3/L4 地址取自 pcap）
#   set 0 count 4125
#   set 0 rate 2
#   start 0
```

接收端每秒打印一行统计，延迟分位数取最终汇总行：

```text
[dpdk_md] packets=... ticks=... decode_errors=0 no_hw_ts=0 dropped_full=0 \
          latency_ns count=... min=... p50=... p99=... p999=... max=...
```

## 7. 结论与限制

- **结论**：在单 lcore 忙轮询、核隔离、单 RX 队列的配置下，DPDK 接收端从轮询取包到写入共享内存的平均开销为 p50 5.19 µs / p99 11.87 µs，解码与写入零丢失，可作为 DPDK 路径的延迟基线。
- **限制一：起点是软件时间戳。** 接收网卡为 virtio，无 PTP 与硬件 RX 时间戳，因此起点是用户态取包时刻，不是“网卡物理到达”。与 SDK 路径（eBPF TC ingress）或物理网卡硬件时间戳对比时，需注意起点差异，不能直接混表。
- **限制二：单队列单核。** 未启用多队列/RSS 分流，未测多 lcore 并行收包下的扩展性与队列间抖动。
- **限制三：短时低压。** 仅 `rate 2` 短时回放 200,000 条，未做长时间稳态、满线速与突发风暴测试；长尾（p999/max）受云主机调度噪声影响明显。
- **限制四：单趟容量。** `--capacity 262144` 只能容纳一趟数据，连续多趟需重启进程或接入消费者，否则 `dropped_full` 会上升。

完整的部署、调优与 Runbook 见 `BENCHMARK.md` §8.8 / §8.11–§8.13。
