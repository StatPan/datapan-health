#!/usr/bin/env python3
"""Deterministic test-name sharding and executed-list verification for CI."""

from __future__ import annotations

import argparse
import json
import re
import sys
from pathlib import Path


def read_test_names(path: Path) -> list[str]:
    names = []
    for line in path.read_text(encoding="utf-8").splitlines():
        name = line.strip()
        if re.fullmatch(r"Test[A-Za-z0-9_]*", name):
            names.append(name)
    return sorted(set(names))


def write_lines(path: Path, values: list[str]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("".join(f"{value}\n" for value in values), encoding="utf-8")


def select_shard(args: argparse.Namespace) -> int:
    if args.total < 1 or args.shard < 1 or args.shard > args.total:
        print("invalid shard selection", file=sys.stderr)
        return 2
    names = read_test_names(Path(args.tests))
    if not names:
        print("no tests discovered", file=sys.stderr)
        return 1
    selected = [name for index, name in enumerate(names) if index % args.total == args.shard - 1]
    if not selected:
        print(f"shard {args.shard}/{args.total} is empty", file=sys.stderr)
        return 1
    pattern = "^(" + "|".join(re.escape(name) for name in selected) + ")$"
    Path(args.pattern).parent.mkdir(parents=True, exist_ok=True)
    Path(args.pattern).write_text(pattern + "\n", encoding="utf-8")
    write_lines(Path(args.selected), selected)
    print(f"selected shard={args.shard}/{args.total} tests={len(selected)}")
    return 0


def extract_executed(args: argparse.Namespace) -> int:
    names: set[str] = set()
    path = Path(args.json)
    if path.exists():
        for line in path.read_text(encoding="utf-8", errors="replace").splitlines():
            try:
                event = json.loads(line)
            except json.JSONDecodeError:
                continue
            if not isinstance(event, dict) or event.get("Action") != "run":
                continue
            test = event.get("Test")
            if isinstance(test, str) and test and "/" not in test:
                names.add(test)
    write_lines(Path(args.output), sorted(names))
    print(f"executed top-level tests={len(names)}")
    return 0


def verify(args: argparse.Namespace) -> int:
    expected = set(read_test_names(Path(args.expected)))
    seen: set[str] = set()
    duplicates: set[str] = set()
    shard_counts = []
    for filename in args.executed:
        names = read_test_names(Path(filename))
        shard_counts.append(f"{Path(filename).name}={len(names)}")
        for name in names:
            if name in seen:
                duplicates.add(name)
            seen.add(name)
    missing = sorted(expected - seen)
    extra = sorted(seen - expected)
    print(f"expected={len(expected)} executed={len(seen)} shards={','.join(shard_counts)}")
    if duplicates:
        print(f"duplicate tests across shards: {duplicates}", file=sys.stderr)
    if missing:
        print(f"missing tests: {missing}", file=sys.stderr)
    if extra:
        print(f"unexpected tests: {extra}", file=sys.stderr)
    if duplicates or missing or extra:
        return 1
    return 0


def self_test() -> int:
    names = ["TestA", "TestB", "TestC", "TestD", "TestE"]
    shard_sets = [[names[i] for i in range(len(names)) if i % 3 == shard] for shard in range(3)]
    if sorted(name for shard in shard_sets for name in shard) != names:
        print("self-test partition mismatch", file=sys.stderr)
        return 1
    print("self-test partition ok tests=5 shards=3")
    return 0


def main() -> int:
    parser = argparse.ArgumentParser()
    sub = parser.add_subparsers(dest="command", required=True)
    select = sub.add_parser("select")
    select.add_argument("--tests", required=True)
    select.add_argument("--shard", type=int, required=True)
    select.add_argument("--total", type=int, required=True)
    select.add_argument("--pattern", required=True)
    select.add_argument("--selected", required=True)
    extract = sub.add_parser("extract")
    extract.add_argument("--json", required=True)
    extract.add_argument("--output", required=True)
    verify_parser = sub.add_parser("verify")
    verify_parser.add_argument("--expected", required=True)
    verify_parser.add_argument("--executed", nargs="+", required=True)
    sub.add_parser("self-test")
    args = parser.parse_args()
    if args.command == "select":
        return select_shard(args)
    if args.command == "extract":
        return extract_executed(args)
    if args.command == "verify":
        return verify(args)
    return self_test()


if __name__ == "__main__":
    raise SystemExit(main())
