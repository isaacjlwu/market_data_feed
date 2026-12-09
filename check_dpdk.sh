#!/bin/bash
set -euo pipefail

echo "==================== CPU & ARCH ===================="
uname -m
lscpu | grep -E 'Architecture|CPU\(s\)|Thread\(s\) per core|Core\(s\) per socket|Socket\(s\)|NUMA node|Flags'

echo -e "\n==================== KERNEL & IOMMU ================"
uname -r
echo "Kernel cmdline:"
cat /proc/cmdline

echo -e "\nIOMMU check:"
if dmesg | grep -qi iommu; then
    echo "[OK] IOMMU present in dmesg"
else
    echo "[WARN] No IOMMU message in dmesg; VT-d / IOMMU may be disabled in BIOS"
fi

echo -e "\nvfio modules:"
lsmod | grep vfio || echo "[INFO] vfio kernel modules not loaded yet"

echo -e "\n==================== HUGE PAGE ===================="
echo "Hugepage directories:"
ls /sys/kernel/mm/hugepages/ 2>/dev/null || echo "[FAIL] No hugepage sysfs entry"
echo "Current nr_hugepages:"
cat /proc/sys/vm/nr_hugepages
echo "Memlock limit:"
ulimit -l

echo -e "\n==================== PCI NIC ===================="
echo "Ethernet controllers:"
lspci | grep -iE 'ethernet|network'

echo -e "\n==================== DPDK devbind utility =========="
if command -v python3 &>/dev/null; then
    # 优先在常见 DPDK 路径找 devbind
    BIN=$(find /usr -name "dpdk-devbind.py" 2>/dev/null | head -n1)
    if [ -n "$BIN" ]; then
        echo "Found devbind: $BIN"
        python3 "$BIN" --status
    else
        echo "[INFO] dpdk-devbind.py not found on PATH; DPDK may not be installed"
    fi
else
    echo "[INFO] python3 missing, cannot run devbind"
fi

echo -e "\n==================== Summary Guide ===================="
echo "1. Can compile DPDK: arch(x86_64/aarch64 etc) + compiler + meson/ninja"
echo "2. Hardware bypass (vfio-pci): IOMMU enabled + NIC has supported PMD"
echo "3. --no-huge: can run without hugepages, not low-latency recommended"
echo "4. af_packet / tap PMD: works without vfio, not true hardware bypass"

