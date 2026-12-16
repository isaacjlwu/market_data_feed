#!/usr/bin/env bash
# Latency-oriented host tuning for the market-data benchmark.
#
# Why this exists: the benchmark measures "wire arrival -> SHM publish" in the
# hundreds of nanoseconds to a few microseconds. On an untuned box the noise
# sources below routinely add tens of microseconds (or milliseconds) of jitter,
# which would swamp the SDK-vs-DPDK difference we are trying to see.
#
# What it does (all reversible, see the echo at the end):
#   1. CPU frequency governor -> performance, turbo off (stable frequency)
#   2. Deep C-states disabled (no wake-up latency)
#   3. Transparent hugepages disabled (khugepaged compaction causes stalls);
#      DPDK keeps using explicit 2MiB hugetlbfs pages, which are unaffected
#   4. VM/kernel knobs: swappiness, NUMA balancing, zone reclaim, NMI watchdog,
#      timer migration
#   5. irqbalance stopped, all IRQs moved off the benchmark cores
#   6. SMT sibling check (running a busy-poll core next to its hyperthread
#      sibling doubles the effective load on that physical core)
#   7. NIC tuning before binding to DPDK: flow control off, big rings,
#      adaptive interruption off
#   8. Prints the kernel cmdline options it cannot apply at runtime
#      (isolcpus / nohz_full / rcu_nocbs / max_cstate ...), with the exact
#      grub line to add
#
# Run as root (writes /proc, /sys, /proc/irq). Use --dry-run to preview.
#
# Usage:
#   sudo ./scripts/bench_host_tune.sh --bench-cores 2-3 --iface eth1
#   sudo ./scripts/bench_host_tune.sh --bench-cores 2-3 --iface eth1 --dry-run
#   sudo ./scripts/bench_host_tune.sh --restore            # undo 1,2,3,5
#
# Notes:
#   * --bench-cores is the CPU set that will run dpdk_md_feed / pktgen
#     (the busy-poll lcores). Everything else is treated as housekeeping.
#   * Reboot-required items are only reported, never written to grub.

set -euo pipefail

BENCH_CORES="2-3"
IFACE=""
TURBO_OFF=1
DRY_RUN=0
RESTORE=0

while [[ $# -gt 0 ]]; do
  case "$1" in
    --bench-cores) BENCH_CORES="$2"; shift 2 ;;
    --iface)       IFACE="$2"; shift 2 ;;
    --turbo)       TURBO_OFF=$([[ "$2" == "off" ]] && echo 1 || echo 0); shift 2 ;;
    --dry-run)     DRY_RUN=1; shift ;;
    --restore)     RESTORE=1; shift ;;
    -h|--help)     sed -n '2,38p' "$0"; exit 0 ;;
    *) echo "unknown arg: $1" >&2; exit 2 ;;
  esac
done

if [[ "$DRY_RUN" -eq 0 && "$(id -u)" -ne 0 ]]; then
  echo "must run as root (or use --dry-run): sudo $0 $*" >&2
  exit 1
fi

step() { printf '\n== %s\n' "$*"; }
apply() {
  if [[ "$DRY_RUN" -eq 1 ]]; then
    printf '   [dry-run] %s\n' "$*"
    return 0
  fi
  "$@" >/dev/null 2>&1 || printf '   [skip ] %s\n' "$*"
}
write_file() {  # write_file <value> <path>
  if [[ "$DRY_RUN" -eq 1 ]]; then
    printf '   [dry-run] echo %s > %s\n' "$1" "$2"
    return 0
  fi
  if [[ -w "$2" ]]; then
    echo "$1" >"$2" 2>/dev/null || printf '   [skip ] echo %s > %s\n' "$1" "$2"
  else
    printf '   [skip ] %s not writable\n' "$2"
  fi
}
sysctl_set() {  # sysctl_set <key> <value>
  if [[ "$DRY_RUN" -eq 1 ]]; then
    printf '   [dry-run] sysctl -w %s=%s\n' "$1" "$2"
    return 0
  fi
  sysctl -qw "$1=$2" 2>/dev/null || printf '   [skip ] sysctl %s=%s\n' "$1" "$2"
}

# Expand "2-3,6" into individual cpu numbers.
expand_cores() {
  local spec="$1" part lo hi
  IFS=',' read -ra parts <<<"$spec"
  for part in "${parts[@]}"; do
    if [[ "$part" == *-* ]]; then
      lo="${part%-*}"; hi="${part#*-}"
      seq "$lo" "$hi"
    else
      echo "$part"
    fi
  done
}
BENCH_CPU_LIST=$(expand_cores "$BENCH_CORES" | tr '\n' ' ')
TOTAL_CPUS=$(nproc)
HOUSE_CPUS=""
for ((cpu = 0; cpu < TOTAL_CPUS; ++cpu)); do
  if ! grep -qw "$cpu" <<<"$BENCH_CPU_LIST"; then HOUSE_CPUS+="$cpu,"; fi
done
HOUSE_CPUS="${HOUSE_CPUS%,}"

echo "bench cores: $BENCH_CORES ($BENCH_CPU_LIST)"
echo "housekeeping cores: ${HOUSE_CPUS:-none}"

if [[ "$RESTORE" -eq 1 ]]; then
  step "restore: governor -> powersave/schedutil, C-states back on, THP back on"
  for gov in /sys/devices/system/cpu/cpu*/cpufreq/scaling_governor; do
    [[ -w "$gov" ]] || continue
    apply sh -c "echo schedutil > '$gov' || echo powersave > '$gov'"
  done
  write_file 0 /sys/devices/system/cpu/intel_pstate/no_turbo
  apply cpupower idle-set -E
  write_file always /sys/kernel/mm/transparent_hugepage/enabled
  write_file madvise /sys/kernel/mm/transparent_hugepage/defrag
  apply systemctl start irqbalance
  echo "restore done (kernel cmdline changes still need a manual grub edit)"
  exit 0
fi

# ---- 1. CPU frequency -----------------------------------------------------
step "1. CPU governor -> performance, turbo off"
for gov in /sys/devices/system/cpu/cpu*/cpufreq/scaling_governor; do
  [[ -e "$gov" ]] || continue
  write_file performance "$gov"
done
if command -v cpupower >/dev/null 2>&1; then
  apply cpupower frequency-set -g performance
fi
if [[ "$TURBO_OFF" -eq 1 ]]; then
  write_file 1 /sys/devices/system/cpu/intel_pstate/no_turbo   # Intel pstate
  write_file 0 /sys/devices/system/cpu/cpufreq/boost           # amd-pstate / acpi-cpufreq
fi

# ---- 2. C-states ----------------------------------------------------------
step "2. disable deep C-states (wake-up latency)"
if command -v cpupower >/dev/null 2>&1; then
  apply cpupower idle-set -D 0
else
  echo "   cpupower not installed: sudo apt-get install -y linux-tools-common linux-tools-generic"
fi
echo "   permanent fix (needs reboot): intel_idle.max_cstate=1 processor.max_cstate=1"

# ---- 3. Transparent hugepages --------------------------------------------
step "3. disable transparent hugepages (khugepaged stalls)"
write_file never /sys/kernel/mm/transparent_hugepage/enabled
write_file never /sys/kernel/mm/transparent_hugepage/defrag
write_file 0 /sys/kernel/mm/transparent_hugepage/khugepaged/defrag
echo "   DPDK still uses explicit 2MiB hugetlbfs pages (vm.nr_hugepages), unaffected"

# ---- 4. VM / kernel noise ------------------------------------------------
step "4. vm/kernel jitter knobs"
sysctl_set vm.swappiness 1
sysctl_set vm.numa_balancing 0
sysctl_set vm.zone_reclaim_mode 0
sysctl_set kernel.nmi_watchdog 0
sysctl_set kernel.timer_migration 0
sysctl_set kernel.sched_rt_runtime_us 950000
sysctl_set net.core.busy_poll 50      # only matters for the kernel (SDK) path

# ---- 5. IRQ placement ----------------------------------------------------
step "5. stop irqbalance, move IRQs off bench cores"
apply systemctl stop irqbalance
apply systemctl disable irqbalance
if [[ -n "$HOUSE_CPUS" ]]; then
  moved=0
  for irq_dir in /proc/irq/[0-9]*; do
    list="$irq_dir/smp_affinity_list"
    [[ -w "$list" ]] || continue
    if [[ "$DRY_RUN" -eq 1 ]]; then
      [[ "$moved" -lt 3 ]] && printf '   [dry-run] echo %s > %s\n' "$HOUSE_CPUS" "$list"
    else
      echo "$HOUSE_CPUS" >"$list" 2>/dev/null || true
    fi
    moved=$((moved + 1))
  done
  echo "   IRQs retargeted to: $HOUSE_CPUS ($moved queues)"
else
  echo "   [warn] no housekeeping cores left; every IRQ stays on the poll cores"
fi

# ---- 6. SMT siblings -----------------------------------------------------
step "6. SMT sibling check"
smt_conflict=0
for cpu in $BENCH_CPU_LIST; do
  sib_file="/sys/devices/system/cpu/cpu$cpu/topology/thread_siblings_list"
  [[ -r "$sib_file" ]] || continue
  siblings=$(cat "$sib_file")
  echo "   cpu$cpu siblings: $siblings"
  if [[ "$siblings" == *,* || "$siblings" == *-* ]]; then
    smt_conflict=1
  fi
done
if [[ "$smt_conflict" -eq 1 ]]; then
  echo "   [warn] SMT active: a busy-poll lcore shares its physical core with a"
  echo "          sibling. Either pick sibling pairs, or disable HT in BIOS for"
  echo "          the cleanest numbers."
fi

# ---- 7. NIC tuning (before binding to DPDK) ------------------------------
if [[ -n "$IFACE" ]]; then
  step "7. NIC tuning on $IFACE (run before dpdk-devbind)"
  command -v ethtool >/dev/null 2>&1 || echo "   ethtool missing: apt-get install -y ethtool"
  apply ethtool -A "$IFACE" rx off tx off          # no pause frames -> no head-of-line stalls
  apply ethtool -G "$IFACE" rx 4096 tx 4096        # bigger rings absorb bursts
  apply ethtool --set-adaptive-rx off "$IFACE"
  apply ethtool --set-adaptive-tx off "$IFACE"
  apply ethtool -C "$IFACE" rx-usecs 0 tx-usecs 0  # interrupt coalescing irrelevant after DPDK bind
  if command -v ethtool >/dev/null 2>&1 && [[ "$DRY_RUN" -eq 0 ]]; then
    echo "   --- capability check (must show 'Hardware Receive' for the DPDK path) ---"
    ethtool -T "$IFACE" 2>/dev/null | grep -E 'Hardware Receive|PTP Hardware Clock' \
      || echo "   [warn] this NIC reports no hardware receive timestamp"
  fi
else
  step "7. NIC tuning skipped (pass --iface ethX to tune a NIC)"
fi

# ---- 8. Reboot-only items ------------------------------------------------
step "8. kernel cmdline items this script cannot apply at runtime"
missing=""
for item in "isolcpus=$BENCH_CORES" "nohz_full=$BENCH_CORES" "rcu_nocbs=$BENCH_CORES" \
            "intel_idle.max_cstate=1" "processor.max_cstate=1" "transparent_hugepage=never"; do
  case "$item" in
    isolcpus=*)        [[ "$(cat /proc/cmdline)" == *isolcpus=* ]] || missing+=" $item" ;;
    nohz_full=*)       [[ "$(cat /proc/cmdline)" == *nohz_full=* ]] || missing+=" $item" ;;
    rcu_nocbs=*)       [[ "$(cat /proc/cmdline)" == *rcu_nocbs=* ]] || missing+=" $item" ;;
    transparent*)      [[ "$(cat /proc/cmdline)" == *transparent_hugepage=never* ]] || missing+=" $item" ;;
    *)                 [[ "$(cat /proc/cmdline)" == *"${item%%=*}"* ]] || missing+=" $item" ;;
  esac
done
if [[ -n "$missing" ]]; then
  echo "   add to GRUB_CMDLINE_LINUX in /etc/default/grub, then update-grub && reboot:"
  echo "     $missing"
else
  echo "   cmdline already contains the isolation options"
fi

# ---- summary -------------------------------------------------------------
step "verification"
echo "   governor : $(cat /sys/devices/system/cpu/cpu0/cpufreq/scaling_governor 2>/dev/null || echo n/a)"
echo "   turbo off: $(cat /sys/devices/system/cpu/intel_pstate/no_turbo 2>/dev/null || echo n/a)"
echo "   THP      : $(cat /sys/kernel/mm/transparent_hugepage/enabled 2>/dev/null || echo n/a)"
echo "   hugepages: $(grep -E 'HugePages_Total|HugePages_Free' /proc/meminfo | tr '\n' ' ')"
echo "   cmdline  : $(cat /proc/cmdline)"
echo
echo "revert runtime changes with: sudo $0 --restore"
