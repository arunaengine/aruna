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
# A queue that grows by more than one second of load within the steady time is not bounded.
GROWTH_SECONDS = 1.0
EDGE_SECONDS = 15
RAMP_LAG = 2.5
# So far behind a run ends early: it is not bounded, and the rest only costs time.
STOP_LAG = 12.0
DRAIN_SECONDS = 45
# Work that waits this long without any change stands still.
STILL_SECONDS = 15
CHECK_SECONDS = 90
MEMORY_KINDS = ("tmpfs", "ramfs")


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
    run.add_argument("--rate", type=float, help="writes per second of the realm; without it the rate is searched")
    run.add_argument("--start", type=float, default=400, help="first rate of the search for each node")
    run.add_argument("--tries", type=int, default=4, help="most runs of one search")
    run.add_argument("--warm", type=int, default=10, help="seconds of load before the steady time")
    run.add_argument("--seconds", type=int, default=60, help="steady seconds")
    run.add_argument("--writers", type=int, default=64)
    run.add_argument("--samples", type=int, default=5, help="documents a node creates per second to time them")
    run.add_argument("--memory", default="8G", help="most memory of each node")
    run.add_argument("--space", type=int, default=10, help="GB each host must have free before a run")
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
    table.add_argument("--best", action="store_true", help="only the highest bounded rate of each search")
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
        return [measure_run(options, hosts, settings, options.rate)]
    results, below, above, rate = [], 0.0, None, None
    for _ in range(options.tries):
        try:
            result = measure_run(options, hosts, settings, rate)
        except RunError as error:
            print(f"failed: {settings['nodes']} nodes on {settings['database']}: {error}", flush=True)
            options.failed = True
            break
        results.append(result)
        rate = result["rate"]
        if result["bounded"]:
            below = max(below, rate)
        else:
            above = min(above or rate, rate)
        if below and above and above / below <= 1.12:
            break
        if not above:
            rate = below * 1.25
        elif not below:
            rate = min(max(result["keeps_up"], above * 0.65), above * 0.95)
        else:
            rate = (below + above) / 2
    return results


def measure_run(options, hosts, settings, rate):
    """One run of a fresh realm: with no `rate` a short ramp finds one for the steady time."""
    locks = []
    nodes = []
    try:
        if not options.no_lock:
            for host in sorted(hosts, key=lambda host: host.name):
                locks.append(host.take_lock())
        for host in hosts:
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
        for lock in locks:
            lock.stdin.close()
            lock.wait()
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

    def take_lock(self):
        """Waits for the lock of all measurements on this host; it ends with the returned process."""
        words = ["flock", self.lock_file, "sh", "-c", "echo held; exec cat"]
        lock = subprocess.Popen(self.command(words), stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True)
        if lock.stdout.readline().strip() != "held":
            raise RunError(f"{self.name}: no lock on {self.lock_file}")
        return lock

    def check_space(self, wanted):
        """Refuses to start when the disk that others use too has less than `wanted` GB left."""
        free = int(self.output(f"df --output=avail -B1G {shlex.quote(self.folder)} | tail -1"))
        if free < wanted:
            raise RunError(f"{self.name}: only {free} GB are free, a run needs {wanted}; see --space")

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


if __name__ == "__main__":
    sys.exit(main())
