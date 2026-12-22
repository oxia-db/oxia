#!/usr/bin/env python3
# Copyright 2026 The Oxia Authors
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Summarizes a `cargo llvm-cov --json` report in Markdown: coverage by file, then
each line no test runs and, on lines that do run, each region that doesn't, such
as the error branch of a `?`.

Lines are counted as that list shows them: each line once, and as covered when
a test runs it in any instantiation of its function (see `count_lines`).
Regions and functions are llvm-cov's counts. A generic function counts the
regions of its instantiation that runs the most of them, so more regions can
count as missed than the list marks.

Usage: coverage-summary.py REPORT... [--fail-under PERCENT]

Several reports, such as those of the normal build and of the build under
`--cfg compio_sim`, whose simulated scenarios reach the fault paths, count as one: a
line counts as covered when a test of any report runs it. Regions and
functions are the first report's.

In GitHub Actions, it also writes the summary to the job summary, and sets the
step output `totals` to the totals on one line, as in
`lines 97.8% (65 missed), regions 97.9% (117 missed), functions 97.8% (8 missed)`.

`--fail-under PERCENT` prints nothing but a verdict and exits non-zero if line
coverage is below PERCENT. The percentage compared is the one this script
prints, floored to a tenth, so a run fails exactly when the number it posts is
below PERCENT.
"""

import json
import math
import os
import sys

KINDS = ("lines", "regions", "functions")


def main():
    args = sys.argv[1:]
    floor = None
    if "--fail-under" in args:
        at = args.index("--fail-under")
        floor = float(args[at + 1])
        del args[at : at + 2]
    reports = []
    for name in args:
        with open(name) as f:
            reports.append(json.load(f)["data"][0])
    report = merge(reports)
    count_lines(report)
    if floor is not None:
        sys.exit(verdict(report, floor))
    text = "\n".join(summary(report)) + "\n"
    print(text, end="")
    if "GITHUB_STEP_SUMMARY" in os.environ:
        with open(os.environ["GITHUB_STEP_SUMMARY"], "a") as out:
            out.write(text)
    if "GITHUB_OUTPUT" in os.environ:
        totals = report["totals"]
        with open(os.environ["GITHUB_OUTPUT"], "a") as out:
            line = ", ".join(f"{kind} {coverage(totals[kind])}" for kind in KINDS)
            print(f"totals={line}", file=out)


def merge(reports):
    """The first of `reports`, whose files hold, under `lines`, the lines of
    every report merged: each line that counts in any report, as unrun if no
    report runs it, and on a line that runs, the columns of the regions that
    no report that runs the line runs. A file of another report alone is
    added."""
    report = reports[0]
    files = {}
    for each in reports:
        for file in each["files"]:
            lines, unrun, gaps = misses(file["segments"])
            if file["filename"] not in files:
                files[file["filename"]] = file
                file["lines"] = (lines, unrun, gaps)
                continue
            kept = files[file["filename"]]
            both = (kept["lines"], (lines, unrun, gaps))
            counted = kept["lines"][0] | lines
            ran = {line for line in counted if any(line in l and line not in u for l, u, _ in both)}
            merged_gaps = {}
            for line in ran:
                # The regions of the line that no report that runs it runs
                cols = [set(g.get(line, ())) for l, u, g in both if line in l and line not in u]
                if common := set.intersection(*cols):
                    merged_gaps[line] = sorted(common)
            kept["lines"] = (counted, counted - ran, merged_gaps)
    report["files"] = list(files.values())
    return report


def count_lines(report):
    """Replaces llvm-cov's line counts, of each file and in total, with the
    counts of the lines that the list under Not covered is made from.

    llvm-cov's own counts take each function on its own. A line counts once
    for each function with code on it, such as a line where a closure starts.
    A generic function counts the lines of its instantiation that runs the
    most of them, so a line that only another instantiation runs counts as
    missed, with no line to list. Here a line counts once, and as covered when
    any instantiation runs it.
    """
    count = covered = 0
    for file in report["files"]:
        lines, unrun, _ = file["lines"]
        file["summary"]["lines"] = line_summary(len(lines), len(lines) - len(unrun))
        count += len(lines)
        covered += len(lines) - len(unrun)
    report["totals"]["lines"] = line_summary(count, covered)


def line_summary(count, covered):
    """`covered` lines of `count`, as llvm-cov summarizes them."""
    percent = covered / count * 100 if count else 0
    return {"count": count, "covered": covered, "percent": percent}


def verdict(report, floor):
    """Prints whether line coverage held at `floor`, and returns an exit status.

    Only lines are gated. Regions and functions move for reasons lines do not
    — a refactor that splits one expression into two changes the region count
    without changing what any test reaches — and three gates would fail three
    times as often for reasons nobody acted on.
    """
    now = tenth(report["totals"]["lines"])
    if now < floor:
        print(
            f"Coverage too low: lines {now:.1f}%, below {floor:.1f}%.\n"
            f"Cover the lines that the job summary lists under Not covered."
        )
        return 1
    print(f"Coverage held: lines {now:.1f}%, against {floor:.1f}%.")
    return 0


def tenth(summary):
    """The percentage as this script prints it: floored to a tenth, so that
    only full coverage shows as 100%."""
    return math.floor(summary["percent"] * 10) / 10


def summary(report):
    """The summary's lines."""
    files = sorted(report["files"], key=lambda f: f["filename"])
    yield "## Coverage"
    yield ""
    yield "| File | Lines | Regions | Functions |"
    yield "|---|---|---|---|"
    rows = [(f"`{path(f)}`", f["summary"]) for f in files]
    for name, s in rows + [("**Total**", report["totals"])]:
        yield f"| {name} | {' | '.join(coverage(s[kind]) for kind in KINDS)} |"

    yield ""
    yield "### Not covered"
    yield ""
    yield (
        "Each line no test runs, and on lines that do run, a `^` under each region "
        "that doesn't."
    )
    for file in files:
        _, unrun, gaps = file["lines"]
        if not unrun and not gaps:
            continue
        with open(file["filename"], encoding="utf-8") as f:
            source = f.read().split("\n")
        yield ""
        yield f"`{path(file)}`"
        yield ""
        yield "```text"
        previous = None
        for line in sorted(unrun | gaps.keys()):
            if previous is not None and line > previous + 1:
                yield "  ..."
            text = source[line - 1]
            yield f"{line:5} | {text}"
            if line in gaps:
                yield f"{'':5} | {markers(text, gaps[line])}"
            previous = line
        yield "```"


def path(file):
    return os.path.relpath(file["filename"])


def coverage(summary):
    """As in `97.8% (65 missed)`, rounded down so that only full coverage shows as
    100%."""
    percent = tenth(summary)
    missed = summary["count"] - summary["covered"]
    return f"{percent:.1f}%" + (f" ({missed} missed)" if missed else "")


def misses(segments):
    """Returns the lines that count, the lines that never ran, and for
    each line that did, the columns where regions that never ran start. Lines
    count as llvm-cov's line view counts them, from the file's merged segments:
    a line ran when any instantiation of its function ran it.

    A segment is [line, column, count, has count, starts a region, is a gap].
    """
    lines, unrun, gaps = set(), set(), {}
    wrapped = None  # The last segment before the line.
    at = 0
    for line in range(1, segments[-1][0] + 1 if segments else 1):
        here = []
        while at < len(segments) and segments[at][0] == line:
            here.append(segments[at])
            at += 1
        starts = [s for s in here if s[3] and s[4] and not s[5]]
        skipped = here and not here[0][3] and here[0][4]
        mapped = not skipped and (wrapped and wrapped[3] or starts)
        if mapped or any(s[3] and s[4] for s in here):
            lines.add(line)
            count = max([wrapped[2] if wrapped else 0] + [s[2] for s in starts])
            if count == 0:
                unrun.add(line)
            elif cols := [s[1] for s in starts if s[2] == 0]:
                gaps[line] = cols
        if here:
            wrapped = here[-1]
    return lines, unrun, gaps


def markers(text, cols):
    """A `^` under each of the 1-based byte columns `cols` of `text`."""
    raw = text.encode()
    at = {len(raw[: col - 1].decode(errors="replace")) for col in cols}
    return "".join("^" if i in at else " " for i in range(max(at) + 1))


if __name__ == "__main__":
    main()
