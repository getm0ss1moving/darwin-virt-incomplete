#!/usr/bin/env python3
"""Derive a generic single-task baseline package from a TickDomain DPK.

Only the TickDomain admission manifest is removed.  Hardware/model files are
copied byte-for-byte, so the baseline keeps the same network and placement.
"""

from __future__ import annotations

import argparse
import zipfile
from pathlib import Path


MANIFEST_SUFFIX = "/tickdomain_model_manifest.json"
SOURCE_PREFIX = "config/tickdomain-fanout-twin/"
TARGET_PREFIX = "config/merged-baseline/"


def build(input_path: Path, output_path: Path) -> int:
    removed = 0
    with zipfile.ZipFile(input_path, "r") as source, zipfile.ZipFile(
        output_path, "w", compression=zipfile.ZIP_DEFLATED
    ) as destination:
        for info in source.infolist():
            if info.filename.endswith(MANIFEST_SUFFIX):
                removed += 1
                continue
            renamed = info.filename
            if renamed.startswith(SOURCE_PREFIX):
                renamed = TARGET_PREFIX + renamed[len(SOURCE_PREFIX) :]
            info.filename = renamed
            destination.writestr(info, source.read(info.orig_filename))
    if removed != 1:
        raise ValueError(
            f"expected exactly one TickDomain manifest, removed {removed}"
        )
    return removed


def main() -> int:
    parser = argparse.ArgumentParser(description="build merged single-task DPK")
    parser.add_argument("input", type=Path)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    build(args.input, args.output)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
