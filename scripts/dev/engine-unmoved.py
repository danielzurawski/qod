#!/usr/bin/env python3
"""Whether the queries the shared-scans change should leave alone kept their facts, graphs and outcomes.

For each recording directory, each query whose facts at HEAD offer no share is compared with the same file at
--base: its facts without `v`, `hash`, `shares` and the clock's `start` (the time the recording ran), its graph
without `v` and `shared`, and its line of every outcomes file. Graphs are read from `graphs/<query>.json` and
`graphs-ranges/<query>.json` beside the facts, and from `<query>.graph` (a `graph <json>` line) in every folder
`--graph-dir <recording dir> <folder>` names. With --all every query is compared; --drop-column-key leaves a
column member out (a format that adds one). Prints query names, counts and verdicts only: the files name a
private bucket in their data paths, so no value read from them is ever printed. Exit 0 when nothing compared
moved.
"""
import argparse
import json
import pathlib
import subprocess
import sys


def at_base(base, path):
    shown = subprocess.run(["git", "show", f"{base}:{path}"], capture_output=True, text=True)
    return shown.stdout if shown.returncode == 0 else None


def without(text, keys, column_keys=()):
    doc = json.loads(text)
    for key in keys:
        doc.pop(key, None)
    for column in doc.get("columns", []):
        for key in column_keys:
            column.pop(key, None)
    return json.dumps(doc, sort_keys=True)


def facts_without(text, keys, column_keys=()):
    doc = json.loads(without(text, keys, column_keys))
    if isinstance(doc.get("clock"), dict):
        doc["clock"].pop("start", None)
    return json.dumps(doc, sort_keys=True)


def graph_line(text):
    lines = [l for l in text.splitlines() if l.startswith("graph ")]
    return lines[0][len("graph "):] if len(lines) == 1 else None


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--base", required=True)
    parser.add_argument("--graph-dir", nargs=2, action="append", default=[], metavar=("DIR", "GRAPHS"))
    parser.add_argument("dirs", nargs="+")
    parser.add_argument("--drop-column-key", action="append", default=[],
                        help="a member of each column to leave out of the facts comparison (repeatable)")
    parser.add_argument("--all", action="store_true",
                        help="compare the queries whose facts offer shares too, shares and shared included")
    args = parser.parse_args()
    facts_keys = ["v", "hash"] + ([] if args.all else ["shares"])
    graph_keys = ["v"] + ([] if args.all else ["shared"])
    graph_dirs = {}
    for d, g in args.graph_dir:
        graph_dirs.setdefault(pathlib.Path(d).as_posix(), []).append(pathlib.Path(g))
    moved = 0
    for d in args.dirs:
        root = pathlib.Path(d)
        unmoved = shared = 0
        outcome_files = sorted(root.glob("outcomes*.txt"))
        for facts in sorted(root.glob("*.facts")):
            name = facts.stem
            new = json.loads(facts.read_text())
            if new.get("shares") and not args.all:
                shared += 1
                print(f"{d} {name} shared")
                continue
            old = at_base(args.base, facts.as_posix())
            same = old is not None and facts_without(old, facts_keys, args.drop_column_key) == facts_without(
                facts.read_text(), facts_keys, args.drop_column_key)
            for graph_dir in ("graphs", "graphs-ranges"):
                graph = root / graph_dir / f"{name}.json"
                if graph.exists():
                    old_graph = at_base(args.base, graph.as_posix())
                    same = same and old_graph is not None and without(old_graph, graph_keys) == without(graph.read_text(), graph_keys)
            for graphs in graph_dirs.get(root.as_posix(), []):
                graph = graphs / f"{name}.graph"
                if graph.exists():
                    old_line = graph_line(at_base(args.base, graph.as_posix()) or "")
                    new_line = graph_line(graph.read_text())
                    same = same and old_line is not None and new_line is not None and without(old_line, graph_keys) == without(new_line, graph_keys)
            for outcomes in outcome_files:
                old_text = at_base(args.base, outcomes.as_posix()) or ""
                pick = lambda text: sorted(l for l in text.splitlines() if l.split(" ", 1)[0] == name)
                same = same and pick(old_text) == pick(outcomes.read_text())
            if same:
                unmoved += 1
            else:
                moved += 1
                print(f"{d} {name} moved")
        print(f"{d}: {unmoved} unmoved, {shared} shared")
    sys.exit(1 if moved else 0)


if __name__ == "__main__":
    main()
