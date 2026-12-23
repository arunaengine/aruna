#!/usr/bin/env python3
"""Measures a realm of nodes in their own processes, on one or more machines reached by ssh.
Builds and copies the node program, finds the highest steady rate, checks all copies, cleans up."""
# Copyright (c) 2026 The Aruna Contributors
# SPDX-License-Identifier: MIT or Apache-2.0
import argparse
import collections
import json
import os
import queue
import re
import secrets
import shlex
import shutil
import signal
import subprocess
import sys
import threading
import time

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
EXAMPLE = "apps/node/examples/realm.rs"
TOPOLOGY = "apps/node/tests/operations/topology/mod.rs"
FIXED_ADDRESS = 'bind_addr: "127.0.0.1:0".parse().expect("valid bind addr"),\n            '
GIVEN_ADDRESS = (
    'bind_addr: std::env::var("ARUNA_ADDRESS").as_deref().unwrap_or("127.0.0.1:0")'
    '.parse().expect("ARUNA_ADDRESS is an address and a port"),\n            '
)
ANSWER = "= "
FOLDER_NAME = re.compile(r"^/[^\s]*/realm-\d{8}-\d{6}-\d+$")
STEP_SECONDS = 4
STEP_FACTOR = 1.4
MOST_RATE = 20_000
# Until when a document counts: it can be read, or the text search finds it as well.
AIMS = ("readable", "findable")
CLOSE_ENOUGH = 1.15
# A queue that grows by more than one second of load within the steady time is not bounded.
GROWTH_SECONDS = 1.0
EDGE_SECONDS = 15
# Seconds of load that wait when the ramp has gone too far.
RAMP_BEHIND = 0.6
# So far behind a run ends early: it is not bounded, and the rest only costs time.
STOP_LAG = 12.0
DRAIN_SECONDS = 45
# Work that waits this long without any change stands still.
STILL_SECONDS = 15
CHECK_SECONDS = 300
MEMORY_KINDS = ("tmpfs", "ramfs")
# Tells the free megabytes of the disk of a folder every second until its input ends.
GUARD = """echo ready
while df --output=avail -B1M "$1" | tail -1; read -t 1 line; [ $? -gt 128 ]; do :; done"""


class RunError(Exception):
    """A run that cannot go on, with what the user needs to know about it."""


def main():
    """Reads the command and runs it; every end of the program cleans up first."""
    for number in (signal.SIGTERM, signal.SIGHUP):
        signal.signal(number, lambda *_: sys.exit("stopped by a signal"))
    options = read_options()
    try:
        return options.command(options)
    except RunError as error:
        print(f"error: {error}", file=sys.stderr)
        return 1


def read_options():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(required=True)
    run = commands.add_parser("run", help="build, copy, measure, check and clean up")
    run.set_defaults(command=run_series)
    run.add_argument("--hosts", default="local", help="ssh names or local, each with =CPUS for a part of it")
    run.add_argument("--nodes", default="1,3,4,5,6", help="numbers of nodes to measure one after the other")
    run.add_argument("--database", default="fjall,sqlite")
    run.add_argument("--durability", default="buffer", choices=("buffer", "sync_all"))
    run.add_argument("--threads", type=int, default=8, help="processor threads of each node")
    run.add_argument("--copies", type=int, default=3)
    run.add_argument("--load", default="create", choices=("create", "mixed"))
    run.add_argument("--rate", help="writes per second of the realm, one or more; without it the rate is searched")
    run.add_argument("--start", type=float, default=150, help="first rate of the search for each node")
    run.add_argument("--tries", type=int, default=5, help="most runs of one search")
    run.add_argument("--warm", type=int, default=10, help="seconds of load before the steady time")
    run.add_argument("--seconds", type=int, default=60, help="steady seconds")
    run.add_argument("--writers", type=int, default=64)
    run.add_argument("--samples", type=int, default=5, help="documents a node creates per second to time them")
    run.add_argument("--memory", default="8G", help="most memory of each node")
    run.add_argument("--space", type=int, default=12, help="GB each host must have free before a run")
    run.add_argument("--reserve", type=int, default=8, help="GB a run leaves free on each host, or it ends")
    run.add_argument("--folder", default=".cache/aruna-measure", help="folder below the home of each host")
    run.add_argument("--memory-disk", action="store_true", help="allow a folder in memory")
    run.add_argument("--no-lock", action="store_true", help="do not wait for other measurements")
    run.add_argument("--binary", help="a node program that is already built")
    run.add_argument("--source", default=ROOT, help="checkout to build")
    run.add_argument("--revision", help="older revision to build in a checkout of its own")
    run.add_argument("--deps", help="checkout of that revision with its local dependencies")
    run.add_argument("--cargo", default="cargo")
    run.add_argument("--out", default=os.path.join(ROOT, "target", "realm"))
    run.add_argument("--label", help="name of the measured state in the table")
    table = commands.add_parser("table", help="print the table of finished runs")
    table.set_defaults(command=show_results)
    table.add_argument("--best", action="store_true", help="only the highest bounded rates of each search")
    table.add_argument("files", nargs="+")
    clean = commands.add_parser("clean", help="delete what a killed leader left on the hosts")
    clean.set_defaults(command=clean_hosts)
    clean.add_argument("--hosts", default="local")
    clean.add_argument("--folder", default=".cache/aruna-measure")
    return parser.parse_args()


def run_series(options):
    """Measures every wanted number of nodes on every database and prints all results at the end."""
    options.out, options.failed = os.path.abspath(options.out), False
    os.makedirs(options.out, exist_ok=True)
    binary, revision = prepare_binary(options)
    options.label = options.label or revision
    stamp = f"{time.strftime('%Y%m%d-%H%M%S')}-{os.getpid()}"
    hosts = [Host(name) for name in options.hosts.split(",")]
    several = len(hosts) > 1
    results = []
    try:
        for host in hosts:
            host.prepare(options, stamp, binary, several)
        for count in map(int, options.nodes.split(",")):
            for database in options.database.split(","):
                results += search_rate(options, hosts, count, database)
    finally:
        for host in hosts:
            host.clean()
    print()
    print_table(results)
    return 1 if options.failed or not all(result["check"]["ok"] for result in results) else 0


def progress(text):
    print(f"{time.strftime('%H:%M:%S')} {text}", file=sys.stderr, flush=True)


def search_rate(options, hosts, count, database):
    """The runs that find the highest bounded rate, or the one run with the wanted rate."""
    settings = {"nodes": count, "database": database, "load": options.load, "durability": options.durability}
    if count > sum(host.slots for host in hosts):
        print(f"skipped: the hosts have no room for {count} nodes of {options.threads} threads")
        return []
    if options.rate:
        runs = [try_run(options, hosts, settings, float(rate)) for rate in options.rate.split(",")]
        return [result for result in runs if result]
    results, rate = [], None
    # The search may fall behind long before the documents do, so both limits are narrowed down.
    limits = {aim: Limit() for aim in AIMS}
    for _ in range(options.tries):
        result = try_run(options, hosts, settings, rate)
        if not result:
            break
        results.append(result)
        for aim, limit in limits.items():
            limit.learn(result["rate"], not result["growing"][aim])
        open_aims = [aim for aim, limit in limits.items() if not limit.known()]
        rate = limits[open_aims[0]].next_rate(result["keeps_up"][open_aims[0]]) if open_aims else None
        if rate is None:
            break
    return results


def try_run(options, hosts, settings, rate):
    """The result of one run, or nothing if it could not go on; the next setup still runs."""
    try:
        return measure_run(options, hosts, settings, rate)
    except RunError as error:
        print(f"failed: {settings['nodes']} nodes on {settings['database']}: {error}", flush=True)
        options.failed = True
        return None


class Limit:
    """What the runs tell about the highest bounded rate."""

    def __init__(self):
        self.below, self.above = 0.0, float("inf")

    def learn(self, rate, bounded):
        if bounded:
            self.below = max(self.below, rate)
        else:
            self.above = min(self.above, rate)

    def known(self):
        return self.below > 0 and self.above / self.below <= CLOSE_ENOUGH

    def next_rate(self, managed):
        """The next rate to try, after a run that managed `managed` documents per second."""
        if self.above == float("inf"):
            return self.below * 1.25
        if not self.below:
            return min(max(managed, self.above * 0.4), self.above * 0.9)
        return (self.below * self.above) ** 0.5


def measure_run(options, hosts, settings, rate):
    """One run of a fresh realm: with no `rate` a short ramp finds one for the steady time."""
    guards = []
    nodes = []
    try:
        for host in sorted(hosts, key=lambda host: host.name):
            guards.append(host.start_guard(not options.no_lock))
            host.check_space(options.space)
        started = time.time()
        progress(f"{settings['nodes']} nodes on {settings['database']} start")
        nodes = start_nodes(options, hosts, settings)
        realm = Realm(options, nodes, settings)
        realm.form()
        result = realm.measure(rate)
    finally:
        for node in nodes:
            node.close()
        for guard in guards:
            guard.stdin.close()
            guard.wait()
    result["seconds_in_all"] = round(time.time() - started, 1)
    name = "-".join(
        [time.strftime("%Y%m%d-%H%M%S"), options.label, settings["load"], settings["database"], str(settings["nodes"])]
    )
    path = os.path.join(options.out, f"{name}.json")
    with open(path, "w", encoding="utf-8") as file:
        json.dump(result, file, indent=1)
    print(summary_line(result), f"file={path}", flush=True)
    for problem in result["check"]["problems"]:
        print("  problem:", problem, flush=True)
    return result


class Host:
    """One machine: how to run commands there and which processor threads and folder it gives."""

    def __init__(self, name):
        self.name, _, self.wanted = name.partition("=")
        self.local = self.name == "local"
        self.folder = None
        self.facts = {}
        self.address = "127.0.0.1"
        self.free_mb = 0
        self.slots = 0
        self.shares = []

    def command(self, words):
        if self.local:
            return words
        return ["ssh", "-o", "BatchMode=yes", "-o", "ServerAliveInterval=5", self.name, shlex.join(words)]

    def output(self, script):
        words = self.command(["sh", "-c", script])
        done = subprocess.run(words, capture_output=True, text=True, stdin=subprocess.DEVNULL, check=False)
        if done.returncode:
            raise RunError(f"{self.name}: {done.stderr.strip() or script}")
        return done.stdout.strip()

    def prepare(self, options, stamp, binary, several):
        """Makes the folder of this series, copies the program and splits the processor."""
        base = f"{self.output('echo $HOME')}/{options.folder}"
        self.output(f"mkdir -p {shlex.quote(base)}")
        folder = f"{base}/realm-{stamp}"
        self.output(f"mkdir {shlex.quote(folder)}")
        self.folder = folder
        self.lock_file = f"{base}/lock"
        self.read_facts()
        if self.facts["kind"] in MEMORY_KINDS and not options.memory_disk:
            raise RunError(f"{self.name}: {folder} is in memory; choose another --folder or allow --memory-disk")
        if several:
            self.address = self.own_address()
        target = f"{folder}/realm"
        if self.local:
            shutil.copy2(binary, target)
        else:
            subprocess.run(["rsync", "-z", binary, f"{self.name}:{target}"], check=True)
        cores = self.cores()
        threads = [thread for core in cores for thread in core]
        self.slots = len(threads) // options.threads
        self.shares = [threads[slot * options.threads : (slot + 1) * options.threads] for slot in range(self.slots)]

    def cores(self):
        """The threads of each whole core this host may use, so that no two nodes share a core."""
        files = "/sys/devices/system/cpu/cpu[0-9]*/topology/thread_siblings_list"
        cores = {tuple(parse_cpus(line)) for line in self.output(f"cat {files}").split()}
        allowed = set(parse_cpus(self.wanted)) if self.wanted else None
        return [core for core in sorted(cores) if allowed is None or allowed.issuperset(core)]

    def own_address(self):
        if self.local:
            line = self.output("ip -4 route get 1.1.1.1")
            return re.search(r"src (\S+)", line).group(1)
        return self.output("echo $SSH_CONNECTION").split()[2]

    def read_facts(self):
        """Names the processor, the system and the disk that holds the folder."""
        source, kind = self.output(f"findmnt -nvo SOURCE,FSTYPE -T {shlex.quote(self.folder)}").split()
        model = self.output(
            f"lsblk -lnso NAME,MODEL,TYPE {shlex.quote(source)} 2>/dev/null | grep disk | head -1 || true"
        )
        disk = re.sub(r"[^\w .-]", "", model).split()
        self.facts = {
            "processor": self.output("grep -m1 'model name' /proc/cpuinfo | cut -d: -f2").strip(),
            "system": self.output("uname -sr"),
            "kind": kind,
            "device": disk[0] if disk else source,
            "disk": " ".join(disk[1:-1]) or "virtual disk",
        }

    def start_guard(self, locked):
        """Tells the free space of the disk once a second until the returned process ends, and waits
        for the lock of all measurements on this host before, if `locked`."""
        words = ["bash", "-c", GUARD, "guard", self.folder]
        words = ["flock", self.lock_file, *words] if locked else words
        guard = subprocess.Popen(self.command(words), stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True)
        try:
            if guard.stdout.readline().strip() != "ready":
                raise RunError(f"{self.name}: no lock on {self.lock_file}")
            self.free_mb = int(guard.stdout.readline())
        except BaseException:
            # Else it would go on waiting for the lock without its leader.
            guard.kill()
            raise

        def follow():
            for line in guard.stdout:
                self.free_mb = int(line)

        threading.Thread(target=follow, daemon=True).start()
        return guard

    def check_space(self, wanted):
        """Others use the disk too: a run neither starts nor goes on with less than `wanted` GB."""
        if self.free_mb < wanted * 1024:
            raise RunError(f"{self.name}: only {self.free_mb / 1024:.1f} GB are free, not {wanted}")

    def clean(self):
        """Deletes the folder of this series, and only a folder this program named."""
        if self.folder and FOLDER_NAME.match(self.folder):
            self.output(f"rm -rf -- {shlex.quote(self.folder)}")
            self.folder = None


class Node:
    """One node process with its orders and answers."""

    def __init__(self, options, host, slot, name, realm, settings):
        self.host, self.name = host, name
        self.unit = f"aruna-{os.path.basename(host.folder)}-{name}"
        self.cpus = host.shares[slot]
        words = ["systemd-run", "--user", "--scope", "-q", "--unit", self.unit, "-p", f"MemoryMax={options.memory}"]
        words += ["-p", "MemorySwapMax=0", "taskset", "-c", ",".join(map(str, self.cpus)), "env"]
        words += [f"ARUNA_ADDRESS={host.address}:0", f"ARUNA_DATABASE={settings['database']}"]
        words += [f"ARUNA_FJALL_PERSIST_MODE={settings['durability']}"]
        if os.environ.get("RUST_LOG"):
            words.append(f"RUST_LOG={os.environ['RUST_LOG']}")
        words += [f"{host.folder}/realm", f"{host.folder}/{name}", realm]
        self.log_path = os.path.join(options.out, "logs", f"{self.unit}.txt")
        os.makedirs(os.path.dirname(self.log_path), exist_ok=True)
        self.log = open(self.log_path, "w", encoding="utf-8")
        self.process = subprocess.Popen(
            host.command(words), stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=self.log, text=True
        )
        self.answers = queue.Queue()
        threading.Thread(target=self.read_answers, daemon=True).start()
        self.offset = 0

    def read_answers(self):
        for line in self.process.stdout:
            if line.startswith(ANSWER):
                self.answers.put(json.loads(line[len(ANSWER) :]))
            else:
                self.log.write(line)
        self.answers.put(None)

    def send(self, order):
        try:
            self.process.stdin.write(json.dumps(order) + "\n")
            self.process.stdin.flush()
        except OSError as error:
            raise RunError(f"node {self.name} ended: {self.last_words()}") from error

    def receive(self, timeout=120):
        try:
            answer = self.answers.get(timeout=timeout)
        except queue.Empty as error:
            raise RunError(f"node {self.name} gave no answer for {timeout} s") from error
        if answer is None:
            raise RunError(f"node {self.name} ended: {self.last_words()}")
        if "error" in answer:
            raise RunError(f"node {self.name}: {answer['error']}")
        return answer

    def ask(self, order, timeout=120):
        self.send(order)
        return self.receive(timeout)

    def last_words(self):
        self.log.flush()
        with open(self.log_path, encoding="utf-8", errors="replace") as file:
            return " ".join(file.read().split("\n")[-8:]).strip() or "without a message"

    def close(self):
        """Ends the node, which deletes its folder; stops the unit by name if it does not end."""
        try:
            self.process.stdin.close()
        except OSError:
            pass
        try:
            self.process.wait(20)
        except subprocess.TimeoutExpired:
            self.host.output(f"systemctl --user stop {shlex.quote(self.unit)}.scope || true")
            self.process.kill()
            self.process.wait()
        self.log.close()
        if os.path.getsize(self.log_path) == 0:
            os.remove(self.log_path)


def start_nodes(options, hosts, settings):
    """Starts the nodes in turn on the hosts that still have room."""
    realm, free = secrets.token_hex(32), {host.name: 0 for host in hosts}
    nodes = []
    try:
        while len(nodes) < settings["nodes"]:
            for host in hosts:
                slot = free[host.name]
                if slot < host.slots and len(nodes) < settings["nodes"]:
                    nodes.append(Node(options, host, slot, f"n{len(nodes)}", realm, settings))
                    free[host.name] += 1
        for node in nodes:
            node.hello = node.receive()
    except BaseException:
        for node in nodes:
            node.close()
        raise
    return nodes


class Realm:
    """The nodes of one run, the load on them and what it did."""

    def __init__(self, options, nodes, settings):
        self.options, self.nodes, self.settings = options, nodes, settings
        self.keepers = {node.host.name: node for node in reversed(nodes)}
        self.series = []
        self.samples = 0
        self.tallies = {}

    def ask_all(self, order, timeout=120):
        """Gives all nodes one order at the same time, or each its own, and awaits all answers."""
        for index, node in enumerate(self.nodes):
            node.send(order(index, node) if callable(order) else order)
        return [node.receive(timeout) for node in self.nodes]

    def form(self):
        """Lets the nodes find each other, installs one config and waits until all are ready."""
        self.ask_all({"do": "join", "peers": [node.hello["address"] for node in self.nodes]})
        nodes = [node.hello["node"] for node in self.nodes]
        draft = self.nodes[0].ask({"do": "draft", "nodes": nodes, "copies": self.options.copies})
        self.holders = [[nodes.index(holder) for holder in shard] for shard in draft["holders"]]
        self.copies = min(self.options.copies, len(nodes))
        groups, count = draft["groups"], len(nodes)
        self.ask_all(
            lambda index, _: {"do": "install", "config": draft["config"], "groups": groups, "own": groups[index::count]}
        )
        for _ in range(100):
            if not any(answer["pending"] for answer in self.ask_all({"do": "settle"})):
                break
            time.sleep(0.2)
        else:
            raise RunError("the shards of the realm did not get ready")
        self.error_ms = max(self.read_clock(node) for node in self.keepers.values())
        for node in self.nodes:
            node.offset = self.keepers[node.host.name].offset

    def read_clock(self, node):
        """Finds how far the clock of a host is ahead of this one; returns the largest error in ms."""
        best = None
        for _ in range(25):
            before = time.time_ns()
            now = node.ask({"do": "clock"})["now"]
            after = time.time_ns()
            if best is None or after - before < best[0]:
                best = (after - before, now - (before + after) // 2)
        node.offset = best[1]
        return best[0] / 2e6

    def measure(self, rate):
        """The ramp if no rate is given, the warm-up, the steady time, the rest and the check."""
        options = self.options
        ramp = 0 if rate else 60
        begin = time.time_ns() + 2_000_000_000
        seconds = ramp + options.warm + options.seconds + 5
        self.plan_samples(begin, seconds)
        first = rate / len(self.nodes) if rate else options.start
        self.ask_all(
            lambda _, node: {
                "do": "load",
                "at": begin + node.offset,
                "rate": max(first - self.options.samples, 0),
                "writers": options.writers,
                "mixed": options.load == "mixed",
            }
        )
        sleep_until(begin / 1e9)
        self.per_node = first
        if not rate:
            rate = self.climb(options.start) * len(self.nodes)
        progress(f"steady load of {rate:.0f}/s")
        self.set_rate(rate / len(self.nodes))
        self.watch_load(options.warm)
        self.forget_work()
        window = [self.read_stats(full=True)]
        window += self.watch_load(options.seconds - 1, STOP_LAG)
        window.append(self.read_stats(full=True))
        halted = time.time_ns() + 300_000_000
        ended = self.ask_all(lambda _, node: {"do": "halt", "at": halted + node.offset})
        left = sum(answer["left"] for answer in ended)
        drained, waiting = self.await_all(halted / 1e9)
        progress(f"{drained} s after the load {waiting or 'all documents arrived'}, comparing the copies")
        flushed = after = None
        if waiting:
            # The search keeps an error to itself; only a flush tells it.
            flushed = [answer["search"] for answer in self.ask_all({"do": "flush"})]
            after = self.read_stats()["queues"]
            progress(f"a flush of the search answers: {flushed}, then {after}")
        result = self.describe(rate, window, left)
        result["drain_seconds"], result["latency"] = drained, self.latencies(window)
        try:
            check = self.check_copies(bool(waiting))
            result.update(self.count_rows(max(check["full_copies"][0], 1)))
        except RunError as error:
            check = {"documents": 0, "full_copies": [], "elsewhere": 0, "problems": [str(error)]}
        if waiting:
            check["problems"].append(f"still waiting {drained} s after the load: {waiting}")
            check["problems"].append(f"a flush of the search answers: {flushed}, then {after}")
        if result["latency"]["unseen"]:
            check["problems"].append(f"{result['latency']['unseen']} samples were not seen by all holders")
        check["ok"] = not check["problems"]
        result["check"] = check
        return result

    def plan_samples(self, begin, seconds):
        """Lets each node name the documents it creates at known times and tells all holders."""
        rate = self.options.samples
        spacing = 1_000_000_000 // rate

        def times(index, node):
            shift = begin + node.offset + index * spacing // len(self.nodes)
            return {"do": "plan", "times": [shift + turn * spacing for turn in range(seconds * rate)]}

        planned = self.ask_all(times)
        self.creators = {}
        samples = []
        for index, answer in enumerate(planned):
            for name, group, at in answer["samples"]:
                samples.append((name, group, at - self.nodes[index].offset))
                self.creators[name] = index
        self.ask_all(
            lambda _, node: {"do": "watch", "samples": [(name, group, at + node.offset) for name, group, at in samples]}
        )

    def set_rate(self, per_node):
        self.per_node = per_node
        self.ask_all({"do": "rate", "rate": max(per_node - self.options.samples, 0)})

    def climb(self, rate):
        """Raises the rate step by step until the documents fall behind; returns a rate below that."""
        last = rate / STEP_FACTOR
        while rate < MOST_RATE:
            self.set_rate(rate)
            stats = self.watch_load(STEP_SECONDS)[-1]
            waiting = sum(rows for name, rows in stats["queues"].items() if "search" not in name)
            # The queues take in a short burst long before a sample shows it.
            behind = max(waiting / (rate * len(self.nodes) * self.copies), stats["lag"] + stats["late"])
            progress(f"{rate * len(self.nodes):.0f}/s: {behind:.1f} s behind, queues {stats['queues']}")
            if behind > RAMP_BEHIND:
                break
            last = rate
            rate *= STEP_FACTOR
        self.set_rate(self.options.samples)
        for _ in range(15):
            stats = self.watch_load(1)[-1]
            if stats["lag"] < 1 and stats["late"] == 0:
                break
        return last * 0.95

    def watch_load(self, seconds, most=float("inf")):
        """Reads the state of all nodes once a second until they are more than `most` seconds behind."""
        until = time.time() + seconds
        read = []
        while time.time() < until - 0.5:
            sleep_until(min(time.time() + 1, until))
            read.append(self.read_stats())
            if read[-1]["lag"] + read[-1]["late"] > most:
                break
        return read

    def read_stats(self, full=False):
        for node in self.keepers.values():
            node.host.check_space(self.options.reserve)
        keepers = set(map(id, self.keepers.values()))
        answers = self.ask_all(lambda _, node: {"do": "stats", "full": full, "host": id(node) in keepers})
        queues = collections.Counter()
        for answer in answers:
            queues.update(answer["queues"])
            for kind, tally in answer.pop("work", {}).items():
                merge_tally(self.tallies.setdefault(kind, {"count": 0, "times": {}, "errors": {}}), tally)
        arriving = self.options.samples * len(self.nodes) * self.copies
        unstarted = sum(answer.get("unstarted", 0) for answer in answers)
        stats = {
            "at": time.time(),
            # Samples arrive at a known rate, so the waiting ones tell how long a document takes.
            "lag": sum(answer["unread"] for answer in answers) / arriving,
            "search_lag": sum(answer["unseen"] for answer in answers) / arriving,
            "late": unstarted / max(self.per_node * len(self.nodes), 1),
            "queues": dict(queues),
            "created": self.tallies.get("create", {"count": 0})["count"],
            "updated": self.tallies.get("update", {"count": 0})["count"],
            "nodes": answers,
        }
        self.series.append(
            {
                "second": round(stats["at"] - self.series_start(stats["at"]), 1),
                "per_node": round(self.per_node, 1),
                "created": stats["created"],
                "lag": round(stats["lag"], 2),
                "search_lag": round(stats["search_lag"], 2),
                "late": round(stats["late"], 2),
                "queues": stats["queues"],
            }
        )
        return stats

    def series_start(self, now):
        self.started = getattr(self, "started", now)
        return self.started

    def forget_work(self):
        self.tallies = {}

    def await_all(self, halted):
        """Waits until every document reached all its holders; returns how long that took and what
        still waited at the end of the longest time."""
        expected = [0] * len(self.holders)
        for answer in self.ask_all({"do": "created"}):
            expected = [total + shard[0] for total, shard in zip(expected, answer["shards"])]
        told, before, changed = time.time(), None, time.time()
        while True:
            stats = self.read_stats()
            held = [answer["shards"] for answer in self.ask_all({"do": "held"})]
            missing = sum(
                max(expected[shard] - held[holder][shard], 0)
                for shard, holders in enumerate(self.holders)
                for holder in holders
            )
            unseen = sum(node["unseen"] for node in stats["nodes"])
            waiting = {"copies": missing, "samples": unseen, **stats["queues"]}
            waiting = {name: count for name, count in waiting.items() if count}
            seconds = round(time.time() - halted, 1)
            if waiting != before:
                before, changed = waiting, time.time()
            if not waiting or seconds > DRAIN_SECONDS or time.time() - changed > STILL_SECONDS:
                return seconds, waiting
            if time.time() - told > 5:
                told = time.time()
                progress(f"{seconds} s after the load still waiting: {waiting}")
            time.sleep(0.3)

    def check_copies(self, stands_still):
        """Compares all copies; a copy that is still on its way gets a few more seconds."""
        for _ in range(1 if stands_still else 6):
            check = self.compare_copies()
            if not check["problems"]:
                break
            time.sleep(2)
        return check

    def compare_copies(self):
        created = [answer["shards"] for answer in self.ask_all({"do": "created"})]
        copies = self.ask_all({"do": "copies"}, CHECK_SECONDS)
        problems, documents, elsewhere = [], 0, 0
        for shard, holders in enumerate(self.holders):
            count = sum(node[shard][0] for node in created)
            events = sum(int(node[shard][1], 16) for node in created) % (1 << 128)
            documents += count
            contents = set()
            for index, answer in enumerate(copies):
                full, seen, content, bare = answer["shards"][shard]
                if index not in holders:
                    elsewhere += full + bare
                    continue
                contents.add(content)
                if full != count:
                    problems.append(f"shard {shard}: node {index} has {full} of {count} documents, {bare} without content")
                elif int(seen, 16) != events:
                    problems.append(f"shard {shard}: node {index} lacks the last event of some documents")
            # Copies that got equal since the comparison were only on their way.
            differing = self.name_differing(shard, holders) if len(contents) > 1 else []
            if differing:
                named = " ".join(differing[:3])
                problems.append(f"shard {shard}: {len(differing)} documents differ between its holders: {named}")
        for index, answer in enumerate(copies):
            readable = sum(shard[0] for shard in answer["shards"])
            if answer["found"] != readable:
                problems.append(f"node {index} finds {answer['found']} of {readable} documents by text")
        full = [sum(shard[0] for shard in answer["shards"]) for answer in copies]
        return {"documents": documents, "full_copies": full, "elsewhere": elsewhere, "problems": problems}

    def name_differing(self, shard, holders):
        listed = [self.nodes[holder].ask({"do": "shard", "shard": shard})["documents"] for holder in holders]
        names = set().union(*listed)
        return sorted(name for name in names if len({documents.get(name) for documents in listed}) > 1)

    def describe(self, rate, window, left):
        """What the steady time showed."""
        first, last = window[0], window[-1]
        seconds = last["at"] - first["at"]
        documents = last["created"] - first["created"]
        written = documents + last["updated"] - first["updated"]
        per_document = max(written, 1)
        edge = max(1, min(EDGE_SECONDS, len(window) // 3))
        stored = written * self.copies / seconds

        def grown(value):
            return mean(map(value, window[-edge:])) - mean(map(value, window[:edge]))

        names = sorted(set().union(*(stats["queues"] for stats in window)))
        growth = {name: grown(lambda stats, name=name: stats["queues"].get(name, 0)) for name in names}
        lag_growth = grown(lambda stats: stats["lag"] + stats["late"])
        apart = max(seconds * (1 - edge / len(window)), 1)
        reasons = [name for name, rows in growth.items() if rows > GROWTH_SECONDS * stored]
        growing = {"readable": [name for name in reasons if "search" not in name], "findable": reasons}
        if lag_growth > GROWTH_SECONDS or last["lag"] + last["late"] > STOP_LAG:
            for found in growing.values():
                found.append("time until readable")
        search_growth = max(grown(lambda stats: stats["search_lag"]), lag_growth)
        if search_growth > GROWTH_SECONDS:
            growing["findable"].append("time until findable")
        if written / seconds < 0.97 * rate:
            for found in growing.values():
                found.append("creates behind the rate")
        nodes = [self.describe_node(index, first, last, seconds, per_document) for index in range(len(self.nodes))]
        hosts = {name: self.describe_host(node, first, last, seconds, per_document) for name, node in self.keepers.items()}
        processor = sum(node["processor_seconds"] for node in nodes)
        return {
            "label": self.options.label,
            "time": time.strftime("%Y-%m-%d %H:%M:%S %Z"),
            **self.settings,
            "durability": self.nodes[0].hello["durability"],
            "threads": self.options.threads,
            "copies": self.copies,
            "rate": round(rate, 1),
            "growing": growing,
            "keeps_up": {
                aim: round(written / seconds * max(1 - max(slower, 0) / apart, 0), 1)
                for aim, slower in zip(AIMS, (lag_growth, search_growth))
            },
            "steady_seconds": round(seconds, 1),
            "created_per_second": round(documents / seconds, 1),
            "written_per_second": round(written / seconds, 1),
            "stored_per_node": round(stored / len(self.nodes), 1),
            "processor_ms": round(processor * 1000 / per_document, 3),
            "processor_ms_copy": round(processor * 1000 / per_document / self.copies, 3),
            "network_bytes": round(sum(host["sent_bytes"] for host in hosts.values())),
            "written_bytes": round(sum(node["disk_bytes"] for node in nodes)),
            "largest_queues": {
                name: max(stats["queues"].get(name, 0) for stats in window) for name in growth
            },
            "queue_growth": {name: round(rows) for name, rows in growth.items()},
            "lag": {
                name: [round(value, 2) for value in (first[name], max(stats[name] for stats in window), last[name])]
                for name in ("lag", "search_lag")
            },
            "unstarted": left,
            "work": {kind: describe_tally(tally) for kind, tally in self.tallies.items()},
            "errors": sum(sum(tally["errors"].values()) for tally in self.tallies.values()),
            "per_node": nodes,
            "hosts": hosts,
            "shards_led": [sum(holders[:1] == [index] for holders in self.holders) for index in range(len(self.nodes))],
            "shards_held": [sum(index in holders for holders in self.holders) for index in range(len(self.nodes))],
            "series": self.series,
        }

    def describe_node(self, index, first, last, seconds, documents):
        node = self.nodes[index]
        before, after = first["nodes"][index], last["nodes"][index]
        spent = {
            name: after["threads"][name] - before["threads"].get(name, 0)
            for name in after["threads"]
        }
        groups = collections.Counter()
        for name, used in spent.items():
            groups[thread_group(name)] += used
        busiest = max(spent, key=spent.get, default=":")
        written = file_bytes(after["files"]) - file_bytes(before["files"])
        return {
            "host": node.host.name,
            "cpus": ",".join(map(str, node.cpus)),
            "processor_seconds": round(after["processor"] - before["processor"], 2),
            "busy_threads": round((after["processor"] - before["processor"]) / seconds, 2),
            "busiest_thread": [thread_group(busiest), round(spent.get(busiest, 0) / seconds, 2)],
            "thread_groups": {name: round(used / seconds, 2) for name, used in groups.most_common(12)},
            "memory_mb": after["memory"] // 1024,
            "disk_bytes": written / documents,
        }

    def describe_host(self, keeper, first, last, seconds, documents):
        index = self.nodes.index(keeper)
        before, after = first["nodes"][index]["host"], last["nodes"][index]["host"]
        own = sum(
            last["nodes"][place]["processor"] - first["nodes"][place]["processor"]
            for place, node in enumerate(self.nodes)
            if node.host is keeper.host
        )
        busy = (host_busy(after["stat"]) - host_busy(before["stat"])) / 100
        disk = keeper.host.facts["device"]
        return {
            **keeper.host.facts,
            "other_threads": round(max(busy - own, 0) / seconds, 1),
            "sent_bytes": (sent_bytes(after["net"]) - sent_bytes(before["net"])) / documents,
            "disk_busy": round((disk_busy(after["disk"], disk) - disk_busy(before["disk"], disk)) / seconds / 10, 1),
        }

    def count_rows(self, documents):
        """Rows and bytes of one copy of a document at rest, from the first node and its copies."""
        answer = self.nodes[0].ask({"do": "rows"}, timeout=600)
        spaces = {
            name: [round(rows / documents, 2), round(size / documents)]
            for name, (rows, size) in answer["spaces"].items()
            if rows / documents >= 0.01
        }
        node = self.nodes[0]
        used = int(node.host.output(f"du -sB1 {shlex.quote(node.host.folder)}/{node.name}").split()[0])
        return {
            "disk_per_copy": round(used / documents),
            "rows_per_copy": round(sum(rows for rows, _ in answer["spaces"].values()) / documents, 1),
            "bytes_per_copy": round(sum(size for _, size in answer["spaces"].values()) / documents),
            "keyspaces": spaces,
        }

    def latencies(self, window):
        """Milliseconds from the start of a create in the steady time until its last holder had it."""
        started, read, found = {}, collections.defaultdict(list), collections.defaultdict(list)
        for node, answer in zip(self.nodes, self.ask_all({"do": "seen"})):
            for name, begun, _ in answer["started"] or []:
                started[name] = begun - node.offset
            for name, read_at, found_at in answer["seen"]:
                read[name].append(read_at - node.offset)
                found[name].append(found_at - node.offset)
        low, high = window[0]["at"] * 1e9, window[-1]["at"] * 1e9
        steady = [name for name, at in started.items() if low <= at < high]
        complete = [name for name in steady if len(found[name]) == self.copies]
        findable = sorted((max(found[name]) - started[name]) / 1e6 for name in complete)
        readable = sorted((max(read[name]) - started[name]) / 1e6 for name in complete)
        return {
            "samples": len(steady),
            "unseen": sum(len(found[name]) != self.copies for name in started),
            "readable_p50": percentile(readable, 50),
            "readable_p99": percentile(readable, 99),
            "findable_p50": percentile(findable, 50),
            "findable_p99": percentile(findable, 99),
            "clock_error_ms": round(self.error_ms, 1),
        }


def prepare_binary(options):
    """Builds the node program, or takes the given one, and returns it with its revision."""
    if options.binary:
        path = os.path.abspath(options.binary)
        return path, os.path.basename(path).removeprefix("realm-")
    source, revision = options.source, None
    if options.revision:
        source = older_checkout(options)
    try:
        revision = git(source, "rev-parse", "--short=10", "HEAD")
        words = shlex.split(options.cargo) + ["build", "--locked", "--release", "-p", "aruna", "--example", "realm"]
        if subprocess.run(words, cwd=source, check=False).returncode:
            raise RunError("the node program did not build")
        path = os.path.join(options.out, f"realm-{revision}")
        subprocess.run(["strip", "-o", path, os.path.join(source, "target/release/examples/realm")], check=True)
    finally:
        if options.revision:
            git(ROOT, "worktree", "remove", "--force", source)
    return path, revision


def older_checkout(options):
    """A checkout of an older revision beside this one, with this program added to it."""
    revision = git(ROOT, "rev-parse", "--short=10", options.revision)
    source = os.path.join(os.path.dirname(ROOT), f"realm-build-{revision}")
    git(ROOT, "worktree", "add", "--detach", source, revision)
    if options.deps:
        for name in ("Cargo.toml", "Cargo.lock"):
            shutil.copy2(os.path.join(options.deps, name), os.path.join(source, name))
        skipped = shutil.ignore_patterns("target", ".git")
        shutil.copytree(os.path.join(options.deps, ".deps"), os.path.join(source, ".deps"), ignore=skipped)
    shutil.copy2(os.path.join(ROOT, EXAMPLE), os.path.join(source, EXAMPLE))
    path = os.path.join(source, TOPOLOGY)
    with open(path, encoding="utf-8") as file:
        text = file.read()
    if "ARUNA_ADDRESS" not in text:
        head, mark, rest = text.partition("pub async fn spawn_node_with(")
        if not mark or FIXED_ADDRESS not in rest:
            raise RunError(f"{revision} starts its nodes in another way; adapt {TOPOLOGY}")
        with open(path, "w", encoding="utf-8") as file:
            file.write(head + mark + rest.replace(FIXED_ADDRESS, GIVEN_ADDRESS, 1))
    return source


def git(folder, *words):
    done = subprocess.run(["git", "-C", folder, *words], capture_output=True, text=True, check=False)
    if done.returncode:
        raise RunError(done.stderr.strip())
    return done.stdout.strip()


def clean_hosts(options):
    """Deletes the folders of series whose nodes and leader are gone."""
    for host in map(Host, options.hosts.split(",")):
        base = f"{host.output('echo $HOME')}/{options.folder}"
        for folder in host.output(f"ls -d {shlex.quote(base)}/realm-* 2>/dev/null || true").split("\n"):
            if not FOLDER_NAME.match(folder):
                continue
            units = host.output(f"systemctl --user list-units --plain --no-legend 'aruna-{os.path.basename(folder)}-*'")
            if units:
                print(f"{host.name}: {folder} is in use")
                continue
            print(f"{host.name}: {folder} deleted")
            host.folder = folder
            host.clean()
    return 0


def show_results(options):
    results = []
    for path in options.files:
        with open(path, encoding="utf-8") as file:
            results.append(json.load(file))
    return print_table(best_results(results) if options.best else results)


def best_results(results):
    """The runs with the highest bounded rate of each state, load, database and set of hosts."""
    best = {}
    for result in results:
        places = ",".join(node["host"] for node in result["per_node"])
        key = (result["label"], result["load"], result["database"], result["durability"], result["threads"], places)
        for aim in AIMS:
            if not result["growing"][aim] and best.get((key, aim), {"rate": 0})["rate"] < result["rate"]:
                best[key, aim] = result
    chosen = set(map(id, best.values()))
    return [result for result in results if id(result) in chosen]


def print_table(results):
    """One line for each run; the highest bounded rate of a search is the result of its nodes."""
    rows = [describe_run(result) for result in results]
    if rows:
        print("| " + " | ".join(rows[0]) + " |")
        print("|" + " --- |" * len(rows[0]))
    for row in rows:
        print("| " + " | ".join(map(str, row.values())) + " |")
    return 0


def describe_run(result):
    """The columns of one run."""
    nodes, latency, problems = result["per_node"], result["latency"], result["check"]["problems"]
    busy = [node["busy_threads"] for node in nodes]
    busiest = max(nodes, key=lambda node: node["busiest_thread"][1])["busiest_thread"]
    queues = sorted(result["largest_queues"].items(), key=lambda item: -item[1])
    places = {name: sum(node["host"] == name for node in nodes) for name in result["hosts"]}
    others = max(host["other_threads"] for host in result["hosts"].values())
    return {
        "state": result["label"],
        "load": result["load"],
        "database": f"{result['database']} {result['durability']}",
        "nodes": result["nodes"],
        "threads each": result["threads"],
        "hosts": " ".join(f"{name}:{count}" for name, count in places.items()),
        "rate/s": round(result["rate"]),
        **{
            f"bounded until {aim}": "no: " + ", ".join(map(short_queue, found)) if found else "yes"
            for aim, found in result["growing"].items()
        },
        "written/s": round(result["written_per_second"]),
        "written/s per node": round(result["written_per_second"] / result["nodes"]),
        "stored/s per node": round(result["stored_per_node"]),
        "processor ms per document": f"{result['processor_ms']:.2f}",
        "per copy": f"{result['processor_ms_copy']:.2f}",
        "busy threads": f"{min(busy)}-{max(busy)}",
        "busiest thread": f"{busiest[0]} {busiest[1]:.2f}",
        "rows per copy": result.get("rows_per_copy"),
        "bytes per copy": result.get("bytes_per_copy"),
        "entries on other nodes": round(result["check"]["elsewhere"] / max(result["check"]["documents"], 1), 2),
        "network bytes per document": result["network_bytes"],
        "disk bytes per document": result["written_bytes"],
        "disk busy %": max(host["disk_busy"] for host in result["hosts"].values()),
        "readable ms p50, p99": f"{latency['readable_p50']}, {latency['readable_p99']}",
        "findable ms p50, p99": f"{latency['findable_p50']}, {latency['findable_p99']}",
        "largest queues": ", ".join(f"{short_queue(name)} {rows}" for name, rows in queues[:4]),
        "other load in threads": others,
        "errors": result["errors"],
        "check": "ok" if not problems else f"{len(problems)} problems",
    }


def short_queue(name):
    """The part of a keyspace name that tells the stage."""
    return re.sub(r"^graph/|^document_|^metadata_(materialization_)?|_v\d+$", "", name)


def summary_line(result):
    latency = result["latency"]
    return (
        f"nodes={result['nodes']} database={result['database']} rate={result['rate']:.0f} "
        f"growing={result['growing']} written={result['written_per_second']:.0f}/s ms={result['processor_ms']} "
        f"readable_ms={latency['readable_p50']}/{latency['readable_p99']} "
        f"findable_ms={latency['findable_p50']}/{latency['findable_p99']} "
        f"busy={[node['busy_threads'] for node in result['per_node']]} errors={result['errors']} "
        f"check={'ok' if result['check']['ok'] else 'FAILED'} seconds={result['seconds_in_all']}"
    )


def merge_tally(total, tally):
    total["count"] += tally["count"]
    for part in ("times", "errors"):
        for name, count in tally[part].items():
            total[part][name] = total[part].get(name, 0) + count


def describe_tally(tally):
    """Count, errors and the times in ms; a time step is an eighth of a power of two."""
    values = sorted((int(step), count) for step, count in tally["times"].items())
    described = {"count": tally["count"], "errors": tally["errors"]}
    for wanted in (50, 99):
        rank, seen = tally["count"] * wanted / 100, 0
        for step, count in values:
            seen += count
            if seen >= rank:
                described[f"p{wanted}_ms"] = round(2 ** ((step + 0.5) / 8) / 1000, 2)
                break
    return described


def percentile(values, wanted):
    if not values:
        return None
    return round(values[min(int(len(values) * wanted / 100), len(values) - 1)])


def mean(values):
    values = list(values)
    return sum(values) / max(len(values), 1)


def thread_group(name):
    """The name of a thread without its number, so that the threads of one pool count together."""
    return re.sub(r"[-_ #]*\d*$", "", name.rpartition(":")[0]) or "unnamed"


def file_bytes(text):
    found = re.search(r"^write_bytes: (\d+)", text, re.MULTILINE)
    return int(found.group(1)) if found else 0


def host_busy(line):
    """Hundredths of a second all threads of the host worked, from the first line of /proc/stat."""
    fields = list(map(int, (line or "cpu 0 0 0 0 0 0 0 0").split()[1:9]))
    return sum(fields) - fields[3] - fields[4]


def sent_bytes(text):
    lines = [line.partition(":")[2].split() for line in text.splitlines() if ":" in line]
    return sum(int(fields[8]) for fields in lines)


def disk_busy(text, device):
    """Milliseconds the disk worked; an unknown device is an error, not an idle disk."""
    for line in text.splitlines():
        fields = line.split()
        if fields[2] == device:
            return int(fields[12])
    raise RunError(f"no counters of the disk {device}")


def parse_cpus(text):
    cpus = []
    for part in text.replace("+", ",").split(","):
        first, _, last = part.partition("-")
        cpus += range(int(first), int(last or first) + 1)
    return cpus


def sleep_until(moment):
    time.sleep(max(moment - time.time(), 0))


if __name__ == "__main__":
    sys.exit(main())
