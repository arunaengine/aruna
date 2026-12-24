#!/usr/bin/env python3
"""Runs the tests of the workspace on Fjall and SQLite at the same time with cargo nextest.
Prints one short summary: result, durations, failed tests and the slowest ones."""
# Copyright (c) 2026 The Aruna Contributors
# SPDX-License-Identifier: MIT or Apache-2.0
import argparse
import os
import re
import signal
import subprocess
import sys
import time

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
DATABASES = ("fjall", "sqlite")
COLORS = re.compile(r"\x1b\[[0-9;]*m")
# One finished test: `PASS [   0.012s] (  1/900) crate::program module::test`.
TEST_LINE = re.compile(
    r"^\s*(?:TRY \d+ )?(?P<state>PASS|SLOW|LEAK|FLAKY|FAIL|TIMEOUT|ABORT|SIG[A-Z0-9]+|XFAIL|LEAK-FAIL)"
    r"\s+\[\s*(?P<seconds>[\d.]+)s\]\s+(?:\(\s*\d+/\d+\)\s+)?(?P<name>\S+\s+\S+)\s*$"
)
TOTAL_LINE = re.compile(r"^\s*Summary \[\s*(?P<seconds>[\d.]+)s\]\s+(?P<text>.*)$")
GOOD_STATES = ("PASS", "SLOW", "LEAK", "FLAKY")


def main():
    options = read_options()
    os.makedirs(options.logs, exist_ok=True)
    runs = [Run(name, options) for name in options.databases]
    # The programs that wait for this script end with it.
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(143))
    try:
        for run in runs:
            run.start()
        for run in runs:
            run.finish()
    finally:
        for run in runs:
            run.stop()
    for run in runs:
        run.report(options.slowest)
    return 0 if all(run.passed() for run in runs) else 1


def read_options():
    parser = argparse.ArgumentParser(
        description=__doc__,
        epilog="Arguments after -- go to cargo nextest run in place of --workspace --all-targets: "
        "-- -p aruna-storage runs one crate, -- --workspace --partition hash:1/2 one half of all "
        "tests, with hash:2/2 on another machine. The variable CARGO names another cargo program.",
    )
    parser.add_argument("--database", choices=DATABASES, help="run on this database only")
    parser.add_argument(
        "--second-tree",
        metavar="PATH",
        help="run SQLite in this checkout of the same commit, for a cargo that sends the builds "
        "of each checkout to another machine; each run then uses a whole machine",
    )
    parser.add_argument("--threads", type=int, help="tests at once in each run")
    parser.add_argument("--slowest", type=int, default=5, help="slowest tests to print")
    logs = os.path.join(ROOT, "target", "databases")
    parser.add_argument("--logs", default=logs, help="folder of the full output of each run")
    parser.add_argument("rest", nargs="*", help=argparse.SUPPRESS)
    options = parser.parse_args()
    options.databases = [options.database] if options.database else list(DATABASES)
    if options.second_tree:
        check_trees(options.second_tree)
    elif options.threads is None and len(options.databases) > 1:
        # Both runs share this machine.
        options.threads = max(1, (os.cpu_count() or 2) // 2)
    return options


def check_trees(second):
    """Two runs count as one result only when they test the same source."""
    states = [
        [read_git(tree, "rev-parse", "HEAD"), read_git(tree, "diff", "HEAD")]
        for tree in (ROOT, second)
    ]
    if states[0] != states[1]:
        sys.exit(f"{second} does not hold the same source as {ROOT}")


def read_git(tree, *arguments):
    command = ["git", "-C", tree, *arguments]
    return subprocess.run(command, check=True, capture_output=True, text=True).stdout


class Run:
    """All tests on one database, with its output in a file of its own."""

    def __init__(self, database, options):
        self.database = database
        second = options.second_tree and database == DATABASES[1]
        self.tree = os.path.abspath(options.second_tree) if second else ROOT
        self.path = os.path.join(options.logs, f"{database}.log")
        self.command = [
            *(os.environ.get("CARGO", "cargo"), "nextest", "run", "--locked", "--no-fail-fast"),
            *("--config", f'env.ARUNA_DATABASE="{database}"'),
            *(["--test-threads", str(options.threads)] if options.threads else []),
            *(options.rest or ["--workspace", "--all-targets"]),
        ]
        self.process = None
        self.seconds = 0.0
        self.tests = {}
        self.total = None

    def start(self):
        print(f"{self.database}: {' '.join(self.command)}\n  in {self.tree}, output in {self.path}")
        self.started = time.monotonic()
        with open(self.path, "w", encoding="utf-8") as output:
            self.process = subprocess.Popen(
                self.command, cwd=self.tree, stdout=output, stderr=subprocess.STDOUT
            )

    def finish(self):
        self.process.wait()
        self.seconds = time.monotonic() - self.started
        self.read(open(self.path, encoding="utf-8", errors="replace"))

    def read(self, lines):
        """Takes the last state of each test, because a failed test may be named twice."""
        with lines:
            for line in lines:
                line = COLORS.sub("", line)
                if found := TEST_LINE.match(line):
                    name = " ".join(found["name"].split())
                    self.tests[name] = (found["state"], float(found["seconds"]))
                elif found := TOTAL_LINE.match(line):
                    self.total = (float(found["seconds"]), found["text"].strip())

    def stop(self):
        if self.process and self.process.poll() is None:
            self.process.terminate()
            self.process.wait()

    def passed(self):
        return self.process.returncode == 0 and self.total is not None

    def report(self, slowest):
        state = "passed" if self.passed() else "FAILED"
        print(f"\n{self.database}: {state} after {self.seconds:.0f} s with the build")
        if self.total is None:
            print(f"  no test ran to the end; see {self.path}")
            return
        work = sum(seconds for _, seconds in self.tests.values())
        print(f"  tests took {self.total[0]:.0f} s, {work:.0f} s of work: {self.total[1]}")
        by_time = sorted(self.tests.items(), key=lambda test: -test[1][1])
        for name, (state, seconds) in by_time:
            if state not in GOOD_STATES:
                print(f"  {state} {seconds:.1f} s  {name}")
        for name, (_, seconds) in by_time[:slowest]:
            print(f"  slowest {seconds:.1f} s  {name}")


if __name__ == "__main__":
    sys.exit(main())
