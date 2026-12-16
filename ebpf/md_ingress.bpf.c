// SPDX-License-Identifier: GPL-2.0
// TC-ingress program for the SDK-path latency benchmark. Attached to the
// ingress qdisc of the capture NIC, it timestamps every CTP-front TCP segment
// that carries payload at the moment it reaches the physical NIC
// (bpf_ktime_get_ns == CLOCK_MONOTONIC) and exports it to user space over a
// ring buffer. Filtering is by destination/source port (set from user space via
// the volatile globals); pass 0 to match any port.
//
// Compiled with: clang -target bpf -O2 -g -c md_ingress.bpf.c -o md_ingress.bpf.o
// Then a libbpf skeleton is generated with: bpftool gen skeleton md_ingress.bpf.o > md_ingress.skel.h

#include <linux/bpf.h>
#include <bpf/bpf_helpers.h>
#include <bpf/bpf_endian.h>

char LICENSE[] SEC("license") = "GPL";

struct md_ingress_event {
  __u64 rx_ktime_ns;
  __u32 len;
  __u32 payload_hash;
};

struct {
  __uint(type, BPF_MAP_TYPE_RINGBUF);
  __uint(max_entries, 1 << 20);  // 1 MiB ring buffer
} events SEC(".maps");

// Set from user space before load; 0 == match any.
volatile __u32 target_dst_port = 0;
volatile __u32 target_src_port = 0;

SEC("tc")
int md_ingress(struct __sk_buff *skb) {
  void *data = (void *)(long)skb->data;
  void *data_end = (void *)(long)skb->data_end;

  // Ethernet header.
  if (data + sizeof(struct ethhdr) > data_end) return TC_ACT_OK;
  struct ethhdr *eth = data;
  if (eth->h_proto != bpf_htons(ETH_P_IP)) return TC_ACT_OK;

  // IPv4 header.
  if (data + sizeof(struct ethhdr) + sizeof(struct iphdr) > data_end) return TC_ACT_OK;
  struct iphdr *ip = (struct iphdr *)(data + sizeof(struct ethhdr));
  if (ip->protocol != IPPROTO_TCP) return TC_ACT_OK;
  __u32 ihl = (ip->ihl & 0xf) * 4;
  if (ihl < sizeof(struct iphdr)) return TC_ACT_OK;

  // TCP header.
  __u8 *l4 = (__u8 *)ip + ihl;
  if ((void *)(l4 + sizeof(struct tcphdr)) > data_end) return TC_ACT_OK;
  struct tcphdr *tcp = (struct tcphdr *)l4;
  __u16 dport = bpf_ntohs(tcp->dest);
  __u16 sport = bpf_ntohs(tcp->source);
  if (target_dst_port != 0 && dport != target_dst_port) return TC_ACT_OK;
  if (target_src_port != 0 && sport != target_src_port) return TC_ACT_OK;

  __u32 tcp_hdr_len = (tcp->doff & 0xf) * 4;
  if (tcp_hdr_len < sizeof(struct tcphdr)) return TC_ACT_OK;
  __u16 ip_total = bpf_ntohs(ip->tot_len);
  if (ip_total < ihl + tcp_hdr_len) return TC_ACT_OK;
  __u32 payload_len = ip_total - ihl - tcp_hdr_len;
  if (payload_len == 0) return TC_ACT_OK;  // pure ACK / control, no data

  struct md_ingress_event *e = bpf_ringbuf_reserve(&events, sizeof(*e), 0);
  if (!e) return TC_ACT_OK;
  e->rx_ktime_ns = bpf_ktime_get_ns();
  e->len = payload_len;

  // Lightweight content hint (first 4 payload bytes) for optional matching.
  __u8 *payload = l4 + tcp_hdr_len;
  __u32 h = 0;
  if (payload_len >= 4 && (void *)(payload + 4) <= data_end) {
    h = payload[0] | ((__u32)payload[1] << 8) | ((__u32)payload[2] << 16) |
        ((__u32)payload[3] << 24);
  }
  e->payload_hash = h;
  bpf_ringbuf_submit(e, 0);
  return TC_ACT_OK;
}
