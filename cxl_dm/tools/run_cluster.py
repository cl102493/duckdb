#!/usr/bin/env python3
"""Coordinate persistent CXL workers over local pipes or SSH (control only)."""

import argparse
import concurrent.futures
import json
import os
import re
from pathlib import Path
import selectors
import shlex
import subprocess
import sys
import time


class Worker:
    def __init__(self, node, config, allow_write):
        self.node = node
        self.config = config
        self.pending = b""
        command = [
            node["binary"], "worker", "--backend", node["backend"],
            "--device", node["device"], "--offset", str(node["offset"]),
            "--length", str(config["window_length"]),
            "--shared-bytes", str(config["shared_bytes"]),
            "--private-offset", str(node["private_offset"]),
            "--private-bytes", str(node["private_bytes"]),
            "--host-id", str(node["host_id"]),
            "--run-id", str(config["run_id"]),
            "--layout-id", str(config.get("layout_id", 1)),
            "--copy", config.get("copy", "nt"),
            "--block-bytes", str(config.get("block_bytes", 262144)),
        ]
        if node["host_id"] == config["publisher"]:
            command.append("--publisher")
        if node.get("lock_dir"):
            command += ["--lock-dir", node["lock_dir"]]
        if allow_write:
            command.append("--allow-write")
        if node.get("cpus"):
            command = ["taskset", "-c", node["cpus"], *command]
        if node.get("ssh"):
            ssh_options = config.get("ssh_options", []) + node.get("ssh_options", [])
            command = ["ssh", "-o", "BatchMode=yes", "-o", "ConnectTimeout=10",
                       *ssh_options, "--", node["ssh"], shlex.join(command)]
        self.process = subprocess.Popen(command, stdin=subprocess.PIPE, stdout=subprocess.PIPE)

    def read(self, timeout):
        deadline = time.monotonic() + timeout
        with selectors.DefaultSelector() as selector:
            selector.register(self.process.stdout, selectors.EVENT_READ)
            while b"\n" not in self.pending:
                remaining = deadline - time.monotonic()
                if remaining <= 0 or not selector.select(remaining):
                    raise TimeoutError(f"worker {self.node['host_id']} timed out")
                chunk = os.read(self.process.stdout.fileno(), 4096)
                if not chunk:
                    raise RuntimeError(f"worker {self.node['host_id']} exited before replying")
                self.pending += chunk
                if len(self.pending) > 1024 * 1024:
                    raise RuntimeError("worker response exceeds 1 MiB")
        line, self.pending = self.pending.split(b"\n", 1)
        result = json.loads(line)
        if not result.get("ok"):
            raise RuntimeError(f"worker {self.node['host_id']}: {result}")
        return result

    def command(self, text, timeout):
        prefix = f"{self.config['run_id']} {self.config.get('layout_id', 1)} "
        self.process.stdin.write((prefix + text + "\n").encode())
        self.process.stdin.flush()
        return self.read(timeout)

    def close(self):
        if self.process.poll() is None:
            try:
                self.command("QUIT", 3)
            except (OSError, RuntimeError, TimeoutError, ValueError):
                pass
        if self.process.poll() is None:
            self.process.terminate()
        try:
            self.process.wait(timeout=5)
        except subprocess.TimeoutExpired:
            self.process.kill()
            self.process.wait()
        self.process.stdin.close()
        self.process.stdout.close()


def integer(value, name, minimum=0):
    if isinstance(value, bool) or not isinstance(value, int) or value < minimum or value > 2**64 - 1:
        raise ValueError(f"{name} must be an unsigned integer >= {minimum}")
    return value


def validate(config):
    def check_ssh_options(options):
        if not isinstance(options, list) or not all(isinstance(item, str) for item in options):
            raise ValueError("ssh_options must be a list of command-line strings")

    check_ssh_options(config.get("ssh_options", []))
    integer(config["run_id"], "run_id", 1)
    integer(config.get("layout_id", 1), "layout_id", 1)
    window = integer(config["window_length"], "window_length", 1)
    shared = integer(config["shared_bytes"], "shared_bytes", 1)
    if shared > window:
        raise ValueError("shared range exceeds window")
    nodes = config["nodes"]
    if not nodes:
        raise ValueError("nodes must not be empty")
    ids = [integer(node["host_id"], "host_id") for node in nodes]
    if any(host_id > 2**32 - 1 for host_id in ids):
        raise ValueError("host_id must fit uint32")
    if len(set(ids)) != len(ids) or config["publisher"] not in ids:
        raise ValueError("host IDs must be unique and include publisher")
    ranges = [(0, shared)]
    hosts = []
    for node in nodes:
        check_ssh_options(node.get("ssh_options", []))
        if node.get("cpus") and (not isinstance(node["cpus"], str) or not re.fullmatch(
                r"[0-9]+(?:-[0-9]+)?(?:,[0-9]+(?:-[0-9]+)?)*", node["cpus"])):
            raise ValueError("cpus must be a taskset CPU list")
        if node["backend"] not in ("file", "dax"):
            raise ValueError("cluster requires shared file or DAX backing; independent RAM is not shared")
        offset = integer(node["offset"], "device offset")
        if offset + window > 2**63 - 1:
            raise ValueError("device window exceeds off_t")
        start = integer(node["private_offset"], "private offset")
        length = integer(node["private_bytes"], "private bytes", 1)
        if start > window or length > window - start:
            raise ValueError("private range exceeds window")
        ranges.append((start, start + length))
        host = node.get("ssh") or "local"
        hosts.append(host)
        if node.get("role", "spill") not in ("read", "spill", "idle"):
            raise ValueError("role must be read, spill, or idle")
        if integer(node.get("threads", 1), "threads", 1) > 256:
            raise ValueError("threads must be <=256")
    ranges.sort()
    if any(left[1] > right[0] for left, right in zip(ranges, ranges[1:])):
        raise ValueError("shared/private logical ranges overlap")
    if len(set(hosts)) != len(hosts):
        if not config.get("file_simulation") or any(n["backend"] != "file" for n in nodes):
            raise ValueError("one worker per host; same-host simulation requires file_simulation=true and file backing")
        lock_dirs = [node.get("lock_dir") for node in nodes]
        if None in lock_dirs or len(set(lock_dirs)) != len(lock_dirs):
            raise ValueError("simulated hosts require distinct explicit lock directories")
    integer(config.get("block_bytes", 262144), "block_bytes", 8)
    integer(config.get("working_set_bytes", 32 * 1024 * 1024), "working_set_bytes", 1)
    if not isinstance(config.get("readback", True), bool):
        raise ValueError("readback must be a boolean")
    if config.get("copy", "nt") not in ("nt", "wb"):
        raise ValueError("copy must be nt or wb")
    if config.get("snapshot_file") and any(ord(ch) < 32 for ch in config["snapshot_file"]):
        raise ValueError("snapshot file path must not contain control characters")
    if not 0 < float(config.get("duration_seconds", 5)) <= 3600:
        raise ValueError("duration_seconds must be in (0, 3600]")


def parallel(workers, function):
    with concurrent.futures.ThreadPoolExecutor(max_workers=len(workers)) as executor:
        try:
            futures = {executor.submit(function, worker): index for index, worker in enumerate(workers)}
            results = [None] * len(workers)
            for future in concurrent.futures.as_completed(futures):
                results[futures[future]] = future.result()
            return results
        except BaseException:
            for worker in workers:
                try:
                    worker.process.stdin.close()
                except (OSError, ValueError):
                    pass
            raise


def run(config, allow_write, timeout):
    workers = []
    setup_start = time.monotonic()
    try:
        for node in config["nodes"]:
            workers.append(Worker(node, config, allow_write))
        ready = parallel(workers, lambda worker: worker.read(timeout))
        publisher = next(w for w in workers if w.node["host_id"] == config["publisher"])
        seed = config["run_id"]
        shared_first = seed ^ 0x13579BDF2468ACE0
        shared_second = seed ^ 0xFEDCBA9876543210
        private_seeds = {w.node["host_id"]: (seed ^ ((w.node["host_id"] + 1) << 32) ^ 0x5555AAAA) & (2**64 - 1)
                         for w in workers}
        parallel(workers, lambda w: w.command("CLEAN", timeout))
        publisher.command(f"FILL shared {shared_first}", timeout)
        parallel(workers, lambda w: w.command(f"VERIFY shared {shared_first}", timeout))
        parallel(workers, lambda w: w.command(f"FILL private {private_seeds[w.node['host_id']]}", timeout))

        def verify_private_shared(worker, shared_seed):
            worker.command(f"VERIFY private {private_seeds[worker.node['host_id']]}", timeout)
            return worker.command(f"VERIFY shared {shared_seed}", timeout)

        parallel(workers, lambda w: verify_private_shared(w, shared_first))
        publisher.command(f"FILL shared {shared_second}", timeout)
        parallel(workers, lambda w: verify_private_shared(w, shared_second))
        if config.get("snapshot_file"):
            snapshot = publisher.command("LOAD " + json.dumps(config["snapshot_file"], ensure_ascii=False), timeout)
        else:
            snapshot = publisher.command("SEAL", timeout)
        checksum = integer(snapshot["checksum"], "snapshot checksum")
        length = integer(snapshot["length"], "snapshot length", 1)
        parallel(workers, lambda w: w.command(f"PREPARE {checksum} {length}", timeout))
        parallel(workers, lambda w: w.command("START", timeout))
        setup_seconds = time.monotonic() - setup_start
        duration = float(config.get("duration_seconds", 5))
        block_bytes = config.get("block_bytes", 262144)
        working_set = config.get("working_set_bytes", 32 * 1024 * 1024)

        def benchmark(worker):
            node = worker.node
            command = (f"BENCH {node.get('role', 'spill')} {duration:.6f} {block_bytes} "
                       f"{node.get('threads', 1)} {working_set} {int(config.get('readback', True))}")
            start = time.monotonic()
            result = worker.command(command, duration + timeout)
            result["controller_dispatch_monotonic"] = start
            return result

        results = parallel(workers, benchmark)
        final_checks = parallel(workers, lambda w: w.command("CHECK", timeout))
        dispatch = [entry["controller_dispatch_monotonic"] for entry in results]
        return {
            "ok": True,
            "kind": "cxl_foundation_cluster",
            "file_simulation": bool(config.get("file_simulation")),
            "config": config,
            "qualification": "passed_enabled_regions",
            "setup_seconds": setup_seconds,
            "controller_dispatch_spread_seconds": max(dispatch) - min(dispatch),
            "snapshot": snapshot,
            "workers": ready,
            "results": results,
            "final_snapshot_checks": final_checks,
            "scope": "foundation microbenchmark, not DuckDB query performance or device bus counters",
        }
    finally:
        for worker in workers:
            worker.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", required=True, type=Path)
    parser.add_argument("--output", type=Path)
    parser.add_argument("--allow-write", action="store_true",
                        help="overwrite the explicitly configured S/Pi ranges after old access has stopped")
    parser.add_argument("--timeout", type=float, default=120)
    args = parser.parse_args()
    try:
        config = json.loads(args.config.read_text())
        config.setdefault("run_id", time.time_ns())
        validate(config)
        if not args.allow_write:
            raise ValueError("qualification overwrites enabled regions; supply --allow-write after stopping old access")
        if args.timeout <= 0:
            raise ValueError("timeout must be positive")
        result = run(config, args.allow_write, args.timeout)
        code = 0
    except (OSError, ValueError, KeyError, RuntimeError, TimeoutError) as error:
        result = {"ok": False, "error": str(error)}
        code = 1
    serialized = json.dumps(result, indent=2, allow_nan=False)
    if args.output:
        args.output.write_text(serialized + "\n")
    print(serialized)
    return code


if __name__ == "__main__":
    sys.exit(main())
