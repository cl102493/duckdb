#!/usr/bin/env python3
"""Exercise stage barriers, host-wide pacing and cancellation using RAM and a temporary file."""

import argparse
import json
from pathlib import Path
import selectors
import subprocess
import sys
import tempfile

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "tools"))
import run_cluster


def require(condition, message):
    if not condition:
        raise AssertionError(message)


class MemoryWorker:
    def __init__(self, binary):
        self.process = subprocess.Popen(
            [str(binary), "worker", "--backend", "memory", "--publisher", "--run-id", "123",
             "--length", "4194304", "--shared-bytes", "1048576", "--block-bytes", "65536"],
            stdin=subprocess.PIPE, stdout=subprocess.PIPE,
        )
        require(self.read()["ok"], "worker did not start")
        self.command("CLEAN")
        self.command("FILL shared 1")
        snapshot = self.command("SEAL")
        self.command(f"PREPARE {snapshot['checksum']} {snapshot['length']}")
        self.command("START")

    def read(self):
        with selectors.DefaultSelector() as selector:
            selector.register(self.process.stdout, selectors.EVENT_READ)
            require(selector.select(5), "worker response timed out")
        line = self.process.stdout.readline()
        require(bool(line), "worker exited before replying")
        return json.loads(line)

    def send(self, command):
        self.process.stdin.write(f"123 1 {command}\n".encode())
        self.process.stdin.flush()

    def command(self, command):
        self.send(command)
        response = self.read()
        require(response.get("ok"), str(response))
        return response

    def close(self):
        if not self.process.stdin.closed:
            self.process.stdin.close()
        try:
            self.process.wait(timeout=3)
        except subprocess.TimeoutExpired:
            self.process.kill()
            self.process.wait()
            raise AssertionError("worker did not exit after control EOF")
        finally:
            self.process.stdout.close()


def check_cancellation(binary):
    for mode in ("warmup", "running", "finishing", "out_of_order"):
        worker = MemoryWorker(binary)
        try:
            worker.command("WARMUP spill 30 65536 4 1048576 0 0.000001 1")
            if mode == "out_of_order":
                worker.send("FINISH")
                require(not worker.read().get("ok"), "out-of-order FINISH accepted")
            elif mode != "warmup":
                worker.command("GO")
                if mode == "finishing":
                    worker.send("FINISH")
            worker.close()
            require(worker.process.returncode != 0, "control loss must report failure")
        finally:
            if worker.process.poll() is None:
                worker.close()


def check_graceful_shutdown(binary):
    node = {
        "binary": str(binary), "backend": "memory", "device": "", "offset": 0,
        "host_id": 0, "private_offset": 1048576, "private_bytes": 3145728,
    }
    config = {"run_id": 123, "window_length": 4194304, "shared_bytes": 1048576, "publisher": 0}
    worker = run_cluster.Worker(node, config, False)
    worker.read(5)
    worker.close()
    require(worker.process.returncode == 0, "QUIT should complete normal worker teardown")


def check_cluster(binary, root):
    backing = root / "shared.bin"
    with backing.open("wb") as handle:
        handle.truncate(32 * 1024 * 1024)
    config = {
        "run_id": 1001, "content_seed": 12345, "sample_seed": 33, "file_simulation": True,
        "window_length": 32 * 1024 * 1024, "shared_bytes": 8 * 1024 * 1024, "publisher": 0,
        "block_bytes": 262144, "working_set_bytes": 4 * 1024 * 1024, "readback": False,
        "duration_seconds": 0.3, "nodes": [],
    }
    for index in range(3):
        lease = root / f"locks{index}"
        lease.mkdir(mode=0o700)
        config["nodes"].append({
            "binary": str(binary), "backend": "file", "device": str(backing), "offset": 0,
            "host_id": index, "private_offset": (8 + index * 8) * 1024 * 1024,
            "private_bytes": 8 * 1024 * 1024, "lock_dir": str(lease),
            "role": "read" if index == 0 else "spill", "threads": 4,
            "write_GBps": 0 if index == 0 else 0.06,
        })
    checksums = []
    for run_id in (1001, 1002):
        config["run_id"] = run_id
        run_cluster.validate(config)
        result = run_cluster.run(config, True, 15)
        checksums.append(result["snapshot"]["checksum"])
        stages = result["controller_stages"]
        for before, after in (("warmup", "go"), ("go", "finish"), ("finish", "verify"), ("verify", "snapshot_check")):
            last_ack = max(item["controller_ack_monotonic_ns"] for item in stages[before])
            first_dispatch = min(item["controller_dispatch_monotonic_ns"] for item in stages[after])
            require(last_ack <= first_dispatch, f"barrier violated: {before} -> {after}")
        for entry in result["results"]:
            require(sum(entry["latency_histogram"]) == entry["latency_sampled_operations"], "sampling histogram lost entries")
            require(sum(entry["write_window_bytes"]) == entry["write_bytes"], "write windows lost payload bytes")
            host_times = entry["stage_times"]
            require(host_times["verify_begin"]["host_monotonic_ns"] >= host_times["timed_end"]["host_monotonic_ns"], "verification overlaps local timing")
        for entry in result["results"][1:]:
            require(entry["final_validated_spill_blocks"] == 16, "retained ring was not verified")
            allowance = entry["elapsed_seconds"] * 0.06 * 1e9 + entry["pacer_initial_tokens_bytes"] + 1
            require(entry["write_bytes"] <= allowance, "threads exceeded the aggregate host budget")
            require(entry["write_bytes"] > 0, "paced writer did no work")
    require(checksums[0] == checksums[1], "run identity changed fixed-seed snapshot bytes")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, required=True)
    args = parser.parse_args()
    binary = args.binary.resolve()
    with tempfile.TemporaryDirectory(prefix="cxl_staged_test_") as directory:
        check_cluster(binary, Path(directory))
    check_cancellation(binary)
    check_graceful_shutdown(binary)
    print("staged benchmark protocol, fixed content, host budget and control EOF checks passed")


if __name__ == "__main__":
    main()
