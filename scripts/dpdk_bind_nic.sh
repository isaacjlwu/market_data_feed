#!/usr/bin/env bash
# Bind / unbind a NIC for DPDK, with safety guards.
#
# Binding a NIC to vfio-pci removes it from the kernel: no eth0, no IP, no
# route. If you do that to the NIC that carries SSH, you lock yourself out and
# must recover through the provider's VNC console or a reboot.
#
# Therefore this script refuses to bind unless ALL of these hold:
#   1. the host has at least 2 usable NICs (one can stay as management),
#   2. the target NIC is NOT the default-route interface,
#   3. the target NIC does not carry the current SSH connection,
#   4. the target was explicitly given with --pci.
# Override with --force only if you have console access.
#
# Usage:
#   sudo ./scripts/dpdk_bind_nic.sh --list
#   sudo ./scripts/dpdk_bind_nic.sh --pci 0000:3b:00.0            # bind to vfio-pci
#   sudo ./scripts/dpdk_bind_nic.sh --pci 0000:3b:00.0 --driver uio_pci_generic
#   sudo ./scripts/dpdk_bind_nic.sh --unbind --pci 0000:3b:00.0   # give it back to the kernel
#   sudo ./scripts/dpdk_bind_nic.sh --unbind --pci 0000:3b:00.0 --rebind virtio-pci
#
# Read-only helper: --list prints PCI addresses, kernel driver, MAC and whether
# the NIC can do hardware RX timestamps (ethtool -T).

set -euo pipefail

ACTION="bind"
PCI=""
DRIVER="vfio-pci"
REBIND=""
FORCE=0
DRY_RUN=0

while [[ $# -gt 0 ]]; do
  case "$1" in
    --list)   ACTION="list"; shift ;;
    --pci)    PCI="$2"; shift 2 ;;
    --driver) DRIVER="$2"; shift 2 ;;
    --unbind) ACTION="unbind"; shift ;;
    --rebind) REBIND="$2"; shift 2 ;;
    --force)  FORCE=1; shift ;;
    --dry-run) DRY_RUN=1; shift ;;
    -h|--help) sed -n '2,25p' "$0"; exit 0 ;;
    *) echo "unknown arg: $1" >&2; exit 2 ;;
  esac
done

DEVBIND="$(command -v dpdk-devbind.py || true)"
[[ -z "$DEVBIND" && -x /usr/share/dpdk/tools/dpdk-devbind.py ]] && DEVBIND=/usr/share/dpdk/tools/dpdk-devbind.py

run() {
  if [[ "$DRY_RUN" -eq 1 ]]; then
    echo "   [dry-run] $*"
  else
    echo "+ $*"
    "$@"
  fi
}

# PCI addresses that look like NICs (Ethernet controller / Network controller).
nic_pci_list() {
  lspci -Dn 2>/dev/null | awk '$2 ~ /^(0200|0207|0208|0280):/ {print $1}' || true
}

pci_driver() {  # kernel driver currently bound, if any
  local path="/sys/bus/pci/devices/$1/driver"
  [[ -L "$path" ]] && basename "$(readlink "$path")" || echo "-"
}

pci_net_ifaces() {  # kernel netdev names under this PCI device
  ls "/sys/bus/pci/devices/$1/net" 2>/dev/null || true
}

default_iface() {
  ip route show default 2>/dev/null | awk '{for (i = 1; i < NF; ++i) if ($i == "dev") {print $(i + 1); exit}}'
}

if [[ "$ACTION" == "list" ]]; then
  echo "kernel netdevs: $(ls /sys/class/net | grep -v '^lo$' | tr '\n' ' ')"
  echo "default-route iface: $(default_iface)"
  echo
  printf '%-14s %-14s %-10s %-18s %s\n' PCI KERNEL_DRIVER NETDEV MAC HWTSTAMP
  while read -r pci; do
    [[ -n "$pci" ]] || continue
    drv="$(pci_driver "$pci")"
    netdev="$(pci_net_ifaces "$pci" | tr '\n' ',' | sed 's/,$//')"
    mac="-"
    hw="-"
    if [[ -n "$netdev" ]]; then
      mac="$(cat "/sys/class/net/${netdev%%,*}/address" 2>/dev/null || echo '-')"
      if command -v ethtool >/dev/null 2>&1; then
        if ethtool -T "${netdev%%,*}" 2>/dev/null | grep -q 'Hardware Receive'; then hw="yes"; else hw="no"; fi
      fi
    fi
    printf '%-14s %-14s %-10s %-18s %s\n' "$pci" "$drv" "${netdev:--}" "$mac" "$hw"
  done < <(nic_pci_list)
  echo
  [[ -n "$DEVBIND" ]] && $DEVBIND --status 2>/dev/null || true
  echo
  echo "rule: only bind when >= 2 NICs exist and the target is not the management NIC"
  exit 0
fi

[[ -n "$PCI" ]] || { echo "--pci <0000:xx:00.0> is required (use --list to find it)" >&2; exit 2; }

current_driver="$(pci_driver "$PCI")"
ifaces="$(pci_net_ifaces "$PCI" | tr '\n' ' ')"

if [[ "$ACTION" == "unbind" ]]; then
  [[ -n "$DEVBIND" ]] || { echo "dpdk-devbind.py not found (apt-get install dpdk)" >&2; exit 1; }
  echo "[bind] unbinding $PCI from ${current_driver} and returning it to the kernel"
  run $DEVBIND --unbind "$PCI"
  if [[ -n "$REBIND" ]]; then
    run modprobe "$REBIND" || true
    run $DEVBIND --bind="$REBIND" "$PCI"
  else
    echo "[bind] no --rebind driver given; the device stays unbound."
    echo "[bind] recover with: --unbind --pci $PCI --rebind virtio-pci   (or reboot)"
  fi
  exit 0
fi

# ---- guards ---------------------------------------------------------------
nic_total=$(nic_pci_list | grep -c . || true)
if [[ "$nic_total" -lt 2 && "$FORCE" -eq 0 ]]; then
  cat >&2 <<EOF
[bind] REFUSED: this host exposes only $nic_total NIC(s).
       Binding the only NIC removes it from the kernel and kills SSH/management.
       Options:
         * use a host with 2+ NICs (one for management, one for DPDK)
         * validate the receiver without binding any NIC:
             build/dpdk/dpdk_md_feed --no-pci --no-huge -m 1024 -l 0 \\
               --vdev=net_pcap0,rx_pcap=<file.pcap> -- --udp-port 6000
         * override (console access required): --force
EOF
  exit 3
fi

def_iface="$(default_iface)"
for nd in $ifaces; do
  if [[ "$nd" == "$def_iface" && "$FORCE" -eq 0 ]]; then
    echo "[bind] REFUSED: $PCI ($nd) carries the default route; binding it cuts all networking." >&2
    echo "       pick the other NIC, or use --force from a console session." >&2
    exit 3
  fi
  if [[ -n "${SSH_CONNECTION:-}" && "$FORCE" -eq 0 ]]; then
    ssh_local_ip="${SSH_CONNECTION%% *}"
    ssh_local_ip="${SSH_CONNECTION#* }"; ssh_local_ip="${ssh_local_ip%% *}"
    if ip -o addr show dev "$nd" 2>/dev/null | grep -q " $ssh_local_ip/"; then
      echo "[bind] REFUSED: $PCI ($nd) is the interface carrying your SSH session ($ssh_local_ip)." >&2
      exit 3
    fi
  fi
done

if command -v ethtool >/dev/null 2>&1 && [[ -n "$ifaces" ]]; then
  for nd in $ifaces; do
    if ! ethtool -T "$nd" 2>/dev/null | grep -q 'Hardware Receive'; then
      echo "[bind] WARNING: $nd reports no 'Hardware Receive' timestamp;"
      echo "       the DPDK latency numbers will be invalid (no_hw_ts will climb)."
    fi
  done
fi

# ---- bind -----------------------------------------------------------------
[[ -n "$DEVBIND" ]] || { echo "dpdk-devbind.py not found (apt-get install dpdk)" >&2; exit 1; }
echo "[bind] $PCI: kernel driver=${current_driver} netdev=${ifaces:--}"
[[ "$DRIVER" == "vfio-pci" ]] && { run modprobe vfio-pci || true; }
[[ "$DRIVER" == "uio_pci_generic" ]] && { run modprobe uio_pci_generic || true; }
for nd in $ifaces; do run ip link set "$nd" down || true; done
run $DEVBIND --bind="$DRIVER" "$PCI"
if [[ "$DRY_RUN" -eq 0 ]]; then
  $DEVBIND --status | sed -n '1,40p' || true
  echo "[bind] done. recover with: sudo $0 --unbind --pci $PCI --rebind ${current_driver}"
fi
