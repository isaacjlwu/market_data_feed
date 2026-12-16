#!/usr/bin/env python3
"""Dependency-free digest of a classic (microsecond) pcap file.

Prints one JSON line:
  {"packets":N,"bytes":B,"l4_payload_bytes":P,"payload_sha256":"..."}

The digest covers each packet's L4 (TCP/UDP) payload only, deliberately
ignoring Ethernet/IP/TCP headers and checksums. That is what "replay is
correct" means for this benchmark: tcpreplay may rewrite checksums on the wire
and the kernel may drop/adjust headers, but the market-data payload bytes must
arrive identical and in order.

Usage: pcap_digest.py <file.pcap>
"""

import hashlib
import json
import struct
import sys


def main(path: str) -> int:
    with open(path, "rb") as fh:
        data = fh.read()
    if len(data) < 24:
        print(json.dumps({"error": "file too short"}))
        return 1
    magic = data[:4]
    # Classic pcap magic is written little-endian on disk (d4 c3 b2 a1).
    if magic == b"\xd4\xc3\xb2\xa1":
        endian = "<"
    elif magic == b"\xa1\xb2\xc3\xd4":
        endian = ">"
    else:
        print(json.dumps({"error": "not a classic pcap (nanosecond or pcapng?)"}))
        return 1

    packets = 0
    total_bytes = 0
    payload_bytes = 0
    digest = hashlib.sha256()
    offset = 24
    while offset + 16 <= len(data):
        _ts_sec, _ts_usec, incl_len, _orig_len = struct.unpack_from(endian + "IIII", data, offset)
        offset += 16
        if offset + incl_len > len(data):
            break
        frame = data[offset:offset + incl_len]
        offset += incl_len
        packets += 1
        total_bytes += incl_len
        payload = _l4_payload(frame)
        payload_bytes += len(payload)
        digest.update(payload)

    print(json.dumps({
        "packets": packets,
        "bytes": total_bytes,
        "l4_payload_bytes": payload_bytes,
        "payload_sha256": digest.hexdigest(),
    }))
    return 0


def _l4_payload(frame: bytes) -> bytes:
    if len(frame) < 14:
        return b""
    ethertype = struct.unpack_from("!H", frame, 12)[0]
    l3 = 14
    # Skip up to two VLAN tags.
    while ethertype in (0x8100, 0x88A8) and len(frame) >= l3 + 4:
        ethertype = struct.unpack_from("!H", frame, l3 + 2)[0]
        l3 += 4
    if ethertype != 0x0800 or len(frame) < l3 + 20:
        return b""
    ihl = (frame[l3] & 0x0F) * 4
    if ihl < 20:
        return b""
    total_len = struct.unpack_from("!H", frame, l3 + 2)[0]
    proto = frame[l3 + 9]
    l4 = l3 + ihl
    if total_len < ihl:
        return b""
    payload_end = min(len(frame), l3 + total_len)
    if proto == 6 and len(frame) >= l4 + 20:
        data_off = (frame[l4 + 12] >> 4) * 4
        start = l4 + data_off
        return frame[start:payload_end] if start <= payload_end else b""
    if proto == 17 and len(frame) >= l4 + 8:
        return frame[l4 + 8:payload_end]
    return b""


if __name__ == "__main__":
    if len(sys.argv) != 2:
        print("usage: pcap_digest.py <file.pcap>", file=sys.stderr)
        sys.exit(2)
    sys.exit(main(sys.argv[1]))
