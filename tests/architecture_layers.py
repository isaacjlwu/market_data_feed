#!/usr/bin/env python3
import pathlib
import sys

ROOT = pathlib.Path(__file__).resolve().parents[1]
SRC = ROOT / "src"
INCLUDE = ROOT / "include" / "market"
LAYERS = ("ingest", "preprocess", "distribution", "storage", "control")
SHARED_HEADERS = {"event.h", "spsc_queue.h", "mmap_journal.h"}
# Vendored third-party source snapshots only; this is not a sixth business layer.
THIRD_PARTY = ROOT / "third_party"
EXTERNAL_BUILD_TOKENS = (
    "../../../../project/wondertrader",
    "../../../../project/quickfix",
    "quant-resume-prep/project/wondertrader",
    "quant-resume-prep/project/quickfix",
    "quant-resume-prep/lib/",
    "${MD_REFERENCE_ROOT}/project/wondertrader",
    "${MD_REFERENCE_ROOT}/project/quickfix",
    "${MD_REFERENCE_ROOT}/lib/",
)

RULES = {
    "ingest": ["market/preprocess/", "market/distribution/", "market/storage/", "market/control/"],
    "preprocess": ["market/ingest/", "market/distribution/", "market/storage/", "market/control/"],
    "distribution": ["market/ingest/", "market/preprocess/", "market/storage/", "market/control/", "ParserCTP", "ParserXTP", "QuickFIX"],
    "storage": ["market/ingest/", "market/preprocess/", "market/distribution/", "market/control/"],
    "control": ["market/ingest/", "market/preprocess/", "market/distribution/", "market/storage/"],
}

errors = []
for source in SRC.glob("*.cpp"):
    errors.append(f"{source.relative_to(ROOT)}: implementation must belong to one of {LAYERS}")
for header in INCLUDE.glob("*.h"):
    if header.name not in SHARED_HEADERS:
        errors.append(f"{header.relative_to(ROOT)}: non-contract header must belong to one of {LAYERS}")

for layer, forbidden in RULES.items():
    source_dir = SRC / layer
    header_dir = INCLUDE / layer
    if not source_dir.is_dir():
        errors.append(f"missing source layer: {layer}")
    if not header_dir.is_dir():
        errors.append(f"missing public header layer: {layer}")
    sources = list(source_dir.rglob("*.cpp")) if source_dir.is_dir() else []
    headers = list(header_dir.rglob("*.h")) if header_dir.is_dir() else []
    if not sources:
        errors.append(f"empty source layer: {layer}")
    for source in sources + headers:
        text = source.read_text(encoding="utf-8")
        for token in forbidden:
            if token in text:
                errors.append(f"{source.relative_to(ROOT)}: forbidden dependency {token}")

hot_path = SRC / "distribution"
for name in ("dispatcher.cpp", "message_store.cpp"):
    source = hot_path / name
    if source.exists():
        text = source.read_text(encoding="utf-8")
        for token in ("std::mutex", "std::unordered_map", "std::unordered_set", "condition_variable"):
            if token in text:
                errors.append(f"{source.relative_to(ROOT)}: hot-path primitive {token}")

for name in ("wondertrader", "quickfix"):
    if not (THIRD_PARTY / name).is_dir():
        errors.append(f"missing vendored third-party source: {name}")

first_party_sources = [ROOT / "CMakeLists.txt"]
for directory in (SRC, INCLUDE, ROOT / "apps"):
    first_party_sources.extend(
        path for path in directory.rglob("*")
        if path.is_file() and path.suffix in {".cpp", ".h", ".hpp"}
    )
for source in first_party_sources:
    text = source.read_text(encoding="utf-8")
    for token in EXTERNAL_BUILD_TOKENS:
        if token in text:
            errors.append(f"{source.relative_to(ROOT)}: external build path {token}")

if errors:
    print("architecture_layers: FAIL", file=sys.stderr)
    for error in errors:
        print(error, file=sys.stderr)
    sys.exit(1)
print("architecture_layers: PASS")
