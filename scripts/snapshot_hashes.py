"""Snapshot the payload hashes of all transformed records.

``sync`` decides whether a record is re-published by comparing a hash of
its transformed payload with the hash stored in the state file. A change
to the transform that alters any payload - even just the order of a list -
therefore re-publishes that record. This script makes such changes visible
*before* they reach I14Y: snapshot on the old code, snapshot on the new
code against the same raw data, compare.

Nothing is extracted and nothing is published; with ``--transform`` the
local transform is re-run against the raw tables already in DuckDB.

Usage::

    # work on a copy so the real warehouse stays untouched
    cp .data/metadata.duckdb /tmp/snap.duckdb
    export DUCKDB_PATH=/tmp/snap.duckdb

    uv run python scripts/snapshot_hashes.py --transform -o before.json
    # ... switch branch / change code ...
    uv run python scripts/snapshot_hashes.py --transform -o after.json --compare before.json
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path


def build_snapshot(*, transform: bool) -> dict[str, dict[str, str]]:
    """``{"<source>.<resource>": {source_id: payload_hash}}`` for every resource."""
    # Imported lazily so ``--help`` works without a configured environment.
    from metadataswiss_connector.dcat.duckdb_io import read_transformed
    from metadataswiss_connector.pipeline import transform_resource
    from metadataswiss_connector.sources import SOURCES
    from metadataswiss_connector.sync import payload_hash

    snapshot: dict[str, dict[str, str]] = {}
    for source in SOURCES:
        for resource_name in source.resources:
            if transform:
                stats = transform_resource(source, resource_name)
                print(
                    f"{source.name}.{resource_name}: transformed "
                    f"{stats['valid']} valid / {stats['invalid']} invalid",
                    file=sys.stderr,
                )
            snapshot[f"{source.name}.{resource_name}"] = {
                str(record["identifiers"][0]): payload_hash(record)
                for record in read_transformed(resource_name)
            }
    return snapshot


def compare(before: dict, after: dict) -> list[str]:
    """Human-readable differences between two snapshots (empty = identical)."""
    lines: list[str] = []
    for key in sorted(set(before) | set(after)):
        old, new = before.get(key, {}), after.get(key, {})
        added = sorted(set(new) - set(old))
        removed = sorted(set(old) - set(new))
        changed = sorted(i for i in set(old) & set(new) if old[i] != new[i])
        if not (added or removed or changed):
            continue
        lines.append(
            f"{key}: {len(changed)} changed, {len(added)} added, "
            f"{len(removed)} removed (of {len(old)})"
        )
        for label, ids in (("changed", changed), ("added", added), ("removed", removed)):
            for source_id in ids[:10]:
                lines.append(f"    {label}: {source_id}")
            if len(ids) > 10:
                lines.append(f"    ... and {len(ids) - 10} more {label}")
    return lines


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n", 1)[0])
    parser.add_argument(
        "--transform",
        action="store_true",
        help="re-run the local transform before hashing (no extract, no publish)",
    )
    parser.add_argument("-o", "--output", type=Path, help="write the snapshot here")
    parser.add_argument(
        "--compare",
        type=Path,
        help="exit 1 if the new snapshot differs from this earlier one",
    )
    args = parser.parse_args()

    snapshot = build_snapshot(transform=args.transform)
    for key, hashes in snapshot.items():
        print(f"{key}: {len(hashes)} records", file=sys.stderr)

    if args.output:
        args.output.write_text(
            json.dumps(snapshot, indent=2, sort_keys=True), encoding="utf-8"
        )
        print(f"Wrote {args.output}", file=sys.stderr)

    if args.compare:
        before = json.loads(args.compare.read_text(encoding="utf-8"))
        differences = compare(before, snapshot)
        if differences:
            print("Payload hashes differ:", file=sys.stderr)
            print("\n".join(differences), file=sys.stderr)
            return 1
        print("Payload hashes are identical.", file=sys.stderr)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
