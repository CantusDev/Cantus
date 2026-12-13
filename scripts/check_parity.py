#!/usr/bin/env python3
"""Validate docs/parity.json: every item has a known status and the summary matches."""

import json
import sys
from collections import Counter
from pathlib import Path

STATUSES = ("done", "partial", "missing", "plugin", "na")
NEEDS_EVIDENCE = ("done", "partial", "plugin")


def main() -> int:
    path = Path("docs/parity.json")
    try:
        ledger = json.loads(path.read_text())
    except (OSError, json.JSONDecodeError) as error:
        print(f"FAIL: cannot read {path}: {error}")
        return 1

    legend = ledger.get("legend", {})
    missing_legend = [status for status in STATUSES if status not in legend]
    if missing_legend:
        print(f"FAIL: legend is missing statuses: {', '.join(missing_legend)}")
        return 1

    areas = ledger.get("areas")
    if not isinstance(areas, dict) or not areas:
        print("FAIL: no areas in the ledger")
        return 1

    seen = set()
    counts = Counter()
    errors = []
    for area, items in areas.items():
        if not isinstance(items, list) or not items:
            errors.append(f"{area}: area is empty or not a list")
            continue
        for index, item in enumerate(items):
            label = f"{area}[{index}]"
            item_id = item.get("id")
            status = item.get("status")
            if not item_id:
                errors.append(f"{label}: missing id")
                continue
            label = f"{area}:{item_id}"
            if item_id in seen:
                errors.append(f"{label}: duplicate id")
            seen.add(item_id)
            if status not in STATUSES:
                errors.append(f"{label}: unknown status {status!r}")
                continue
            counts[status] += 1
            if status in NEEDS_EVIDENCE and not item.get("evidence"):
                errors.append(f"{label}: status {status} needs evidence")

    summary = ledger.get("summary", {})
    expected = {"total": sum(counts.values())}
    expected.update({status: counts.get(status, 0) for status in STATUSES})
    for key, value in expected.items():
        if summary.get(key) != value:
            errors.append(f"summary.{key}: expected {value}, found {summary.get(key)!r}")

    if errors:
        print("FAIL: parity ledger is inconsistent")
        for error in errors:
            print(f"  - {error}")
        return 1

    print(
        "PASS: parity ledger has "
        + ", ".join(f"{counts.get(status, 0)} {status}" for status in STATUSES)
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
