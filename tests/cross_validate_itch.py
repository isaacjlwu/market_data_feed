#!/usr/bin/env python3

import argparse
import json
import subprocess
import tempfile
from pathlib import Path

SLICE_READ_LIMIT = 4 * 1024 * 1024
FIRST_RECORD_TYPES = frozenset(b"SRHYLVWKAFECXDUPQBINJOh")


def positive_int(value):
    parsed = int(value)
    if parsed <= 0:
        raise argparse.ArgumentTypeError("must be positive")
    return parsed


def make_slice(sample, destination, record_limit):
    with sample.open("rb") as source:
        data = source.read(SLICE_READ_LIMIT)

    offset = 0
    records = 0
    while offset < len(data) and records < record_limit:
        if len(data) - offset < 2:
            raise RuntimeError("sample ends with a partial two-byte length prefix")
        message_size = int.from_bytes(data[offset : offset + 2], "big")
        end = offset + 2 + message_size
        if message_size == 0 or end > len(data):
            raise RuntimeError(
                "unsupported sample framing or no complete fixed slice within 4 MiB"
            )
        if records == 0 and data[offset + 2] not in FIRST_RECORD_TYPES:
            raise RuntimeError(
                "unsupported sample framing: expected raw two-byte big-endian "
                "length-prefixed ITCH"
            )
        offset = end
        records += 1

    if records == 0 or (records < record_limit and len(data) == SLICE_READ_LIMIT):
        raise RuntimeError("could not construct the fixed small ITCH slice within 4 MiB")
    destination.write_bytes(data[:offset])
    return records, offset


def run_scanner(name, executable, slice_path):
    try:
        process = subprocess.run(
            [str(executable), str(slice_path)],
            check=False,
            capture_output=True,
            text=True,
            timeout=30,
        )
    except OSError as error:
        raise RuntimeError(f"{name} scanner could not execute: {error}") from error
    except subprocess.TimeoutExpired as error:
        raise RuntimeError(f"{name} scanner timed out on the small slice") from error

    try:
        result = json.loads(process.stdout)
    except json.JSONDecodeError as error:
        raise RuntimeError(
            f"{name} scanner did not return JSON: stdout={process.stdout!r}; "
            f"stderr={process.stderr!r}"
        ) from error
    if process.returncode != 0 or not result.get("ok", False):
        detail = result.get("error", process.stderr.strip() or "unknown_error")
        if name == "CppTrader reference":
            raise RuntimeError(
                "CppTrader reference scan failed; it requires raw two-byte "
                f"big-endian length-prefixed ITCH: {detail}"
            )
        raise RuntimeError(f"self scanner failed: {detail}")
    return result


def compare_results(own, reference):
    mismatches = []
    for field in (
        "records",
        "bytes_read",
        "bytes_consumed",
        "length_errors",
        "truncated_frames",
        "trailing_bytes",
        "types",
        "length_error_types",
    ):
        if own.get(field) != reference.get(field):
            mismatches.append(
                {
                    "field": field,
                    "itch_scan": own.get(field),
                    "itch_reference_scan": reference.get(field),
                }
            )
    return mismatches


def main():
    parser = argparse.ArgumentParser(
        description="Compare self and CppTrader ITCH counts on a bounded sample slice."
    )
    parser.add_argument("--sample", type=Path, required=True)
    parser.add_argument("--records", type=positive_int, default=65536)
    parser.add_argument("--itch-scan", type=Path, required=True)
    parser.add_argument("--reference-scan", type=Path, required=True)
    args = parser.parse_args()

    for name, executable in (
        ("self", args.itch_scan),
        ("CppTrader reference", args.reference_scan),
    ):
        if not executable.is_file():
            parser.error(f"{name} scanner not found: {executable}")

    try:
        with tempfile.TemporaryDirectory(prefix="itch-cross-validate-") as directory:
            slice_path = Path(directory) / "slice.itch"
            records, byte_count = make_slice(args.sample, slice_path, args.records)
            own = run_scanner("self", args.itch_scan, slice_path)
            reference = run_scanner(
                "CppTrader reference", args.reference_scan, slice_path
            )
        mismatches = compare_results(own, reference)
    except (OSError, RuntimeError) as error:
        print(json.dumps({"ok": False, "error": str(error)}, sort_keys=True))
        return 1

    report = {
        "ok": not mismatches,
        "records": records,
        "bytes": byte_count,
        "types": own["types"],
        "self_messages": own["messages"],
        "reference_messages": reference["messages"],
        "self_unknown_messages": own["unknown_messages"],
        "reference_unknown_messages": reference["unknown_messages"],
        "mismatches": mismatches,
    }
    print(json.dumps(report, sort_keys=True))
    return 0 if not mismatches else 1


if __name__ == "__main__":
    raise SystemExit(main())
