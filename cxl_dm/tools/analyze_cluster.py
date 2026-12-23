#!/usr/bin/env python3
"""Summarize protocol-v2 cluster runs without subtracting clocks on different hosts.

Example: analyze_cluster.py run*.json --output-dir analysis
The default query window is [1, duration_seconds - 1] relative to each SQL
worker's timed_start, for every condition. All query endpoints must also fit
inside every spill writer's guaranteed activity interval on the controller
clock. This describes the timed writer loop, not uninterrupted bus traffic.
"""

import argparse
import csv
import json
import math
import statistics
import sys
from collections import defaultdict
from dataclasses import dataclass
from fractions import Fraction
from pathlib import Path


NS_PER_SECOND = 1_000_000_000


def integer(value, name):
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise ValueError(f"{name} must be a nonnegative integer")
    return value


def number(value, name):
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError(f"{name} must be a finite nonnegative number")
    if not math.isfinite(value) or value < 0:
        raise ValueError(f"{name} must be a finite nonnegative number")
    return value


def summary(values):
    values = list(values)
    return {
        "count": len(values),
        "median": statistics.median(values) if values else None,
        "mean": statistics.mean(values) if values else None,
        "min": min(values) if values else None,
        "max": max(values) if values else None,
    }


@dataclass(frozen=True)
class ClockBracket:
    host_go_ns: int
    dispatch_ns: int
    ack_ns: int
    drift_ppm: float = 0

    def __post_init__(self):
        for name in ("host_go_ns", "dispatch_ns", "ack_ns"):
            integer(getattr(self, name), name)
        if self.ack_ns < self.dispatch_ns:
            raise ValueError("controller GO acknowledgment precedes dispatch")
        number(self.drift_ppm, "clock_drift_ppm")
        if self.drift_ppm >= 1_000_000:
            raise ValueError("clock_drift_ppm must be below 1000000")

    def map(self, host_event_ns):
        """Return inclusive controller bounds; optional drift is host/controller rate error."""
        delta = integer(host_event_ns, "host event timestamp") - self.host_go_ns
        rate_error = Fraction(str(self.drift_ppm)) / 1_000_000
        possible_deltas = (Fraction(delta) / (1 + rate_error), Fraction(delta) / (1 - rate_error))
        return [self.dispatch_ns + math.floor(min(possible_deltas)),
                self.ack_ns + math.ceil(max(possible_deltas))]

    def as_dict(self):
        return {
            "host_go_ns": self.host_go_ns,
            "controller_dispatch_ns": self.dispatch_ns,
            "controller_ack_ns": self.ack_ns,
            "anchor_uncertainty_ns": self.ack_ns - self.dispatch_ns,
            "clock_drift_ppm": self.drift_ppm,
        }


def guaranteed_intersection(writer_intervals):
    """Each interval is (start bounds, end bounds), not two point estimates."""
    if not writer_intervals:
        return None
    return [max(start[1] for start, _ in writer_intervals),
            min(end[0] for _, end in writer_intervals)]


def fully_inside(start_bounds, end_bounds, guaranteed_window):
    if guaranteed_window is None:
        return True
    lower, upper = guaranteed_window
    return lower <= upper and lower <= start_bounds[0] and end_bounds[1] <= upper


def condition_label(config):
    value = config.get("study_condition", "unlabeled")
    return value if isinstance(value, str) else json.dumps(value, sort_keys=True, ensure_ascii=False)


def analyze_run(data, source_path, trim_seconds, drift_ppm):
    if data.get("protocol_version") != 2 or data.get("ok") is not True:
        raise ValueError("only successful protocol_version=2 runs are accepted")
    config = data["config"]
    nodes = config["nodes"]
    results = data["results"]
    responses = data["go_responses"]
    stages = data["controller_stages"]["go"]
    if not nodes or len(nodes) != len(results) or len(nodes) != len(responses):
        raise ValueError("nodes, results and go_responses must have equal nonzero lengths")
    ids = [integer(node["host_id"], "host_id") for node in nodes]
    if len(set(ids)) != len(ids):
        raise ValueError("duplicate host_id in config")
    stage_by_id = {integer(stage["host_id"], "GO host_id"): stage for stage in stages}
    if len(stage_by_id) != len(stages) or set(stage_by_id) != set(ids):
        raise ValueError("GO stage host IDs do not match nodes exactly")
    duration = number(config["duration_seconds"], "duration_seconds")
    if duration == 0:
        raise ValueError("duration_seconds must be positive")
    condition = condition_label(config)
    run = {
        "source": str(source_path),
        "run_id": config["run_id"],
        "controller_start_utc_ns": data["controller_start_utc_ns"],
        "controller_end_utc_ns": data["controller_end_utc_ns"],
        "study_condition": condition,
        "file_simulation": bool(data.get("file_simulation")),
        "duration_seconds": duration,
        "sql": [],
        "writers": [],
        "microbench": [],
        "clock_anchors": {},
        "warnings": [],
    }
    if "study_condition" not in config:
        run["warnings"].append("config.study_condition missing; group label is unlabeled")
    clocks = {}
    by_host = {}
    # Protocol v2 preserves config.nodes ordering in both arrays, including SQL replies without host_id.
    for node, result, response in zip(nodes, results, responses):
        host_id = node["host_id"]
        if result.get("ok") is not True or response.get("ok") is not True:
            raise ValueError(f"host {host_id}: unsuccessful result or GO response")
        if "host_id" in result and result["host_id"] != host_id:
            raise ValueError(f"host {host_id}: result host_id disagrees with array position")
        role = node.get("role", "spill")
        if result.get("role") != role:
            raise ValueError(f"host {host_id}: configured role disagrees with result")
        stage = stage_by_id[host_id]
        clock = ClockBracket(response["host_monotonic_ns"], stage["controller_dispatch_monotonic_ns"],
                             stage["controller_ack_monotonic_ns"], drift_ppm)
        clocks[host_id] = clock
        by_host[host_id] = result
        run["clock_anchors"][str(host_id)] = clock.as_dict()
        if role == "sql":
            if result.get("kind") != "duckdb_sql":
                raise ValueError(f"host {host_id}: SQL role missing duckdb_sql result")
            continue
        if result.get("kind") != "foundation_microbenchmark":
            raise ValueError(f"host {host_id}: expected foundation_microbenchmark result")
        micro = {
            "host_id": host_id,
            "role": role,
            "read_GBps": number(result["read_GBps"], "read_GBps"),
            "write_GBps": number(result["write_GBps"], "write_GBps"),
            "elapsed_seconds": number(result["elapsed_seconds"], "elapsed_seconds"),
            "read_bytes": integer(result["read_bytes"], "read_bytes"),
            "write_bytes": integer(result["write_bytes"], "write_bytes"),
        }
        run["microbench"].append(micro)
        if role != "spill":
            continue
        begin = integer(result["stage_times"]["timed_begin"]["host_monotonic_ns"], "writer timed_begin")
        end = integer(result["stage_times"]["timed_end"]["host_monotonic_ns"], "writer timed_end")
        if end < begin:
            raise ValueError(f"host {host_id}: writer timed_end precedes timed_begin")
        target = number(result["target_write_GBps"], "target_write_GBps")
        configured_target = number(node.get("write_GBps", config.get("write_GBps", 0)), "configured write_GBps")
        if not math.isclose(target, configured_target, rel_tol=1e-9, abs_tol=1e-12):
            raise ValueError(f"host {host_id}: writer target differs from configuration")
        writer = dict(micro)
        writer.update({
            "target_write_GBps": target,
            "target_kind": "capped" if target > 0 else "uncapped",
            "actual_over_target": micro["write_GBps"] / target if target > 0 else None,
            "timed_begin_host_ns": begin,
            "timed_end_host_ns": end,
            "timed_begin_controller_bounds_ns": clock.map(begin),
            "timed_end_controller_bounds_ns": clock.map(end),
            "rate_scope": "reported full writer timed loop, not selected SQL query windows",
        })
        run["writers"].append(writer)
        if micro["write_bytes"] == 0:
            run["warnings"].append(f"configured spill writer {host_id} completed zero payload bytes")
    writer_window = guaranteed_intersection([
        (writer["timed_begin_controller_bounds_ns"], writer["timed_end_controller_bounds_ns"])
        for writer in run["writers"]])
    run["common_writer_guaranteed_window_controller_ns"] = writer_window
    if writer_window is not None and writer_window[0] > writer_window[1]:
        run["warnings"].append("writer timing brackets have no guaranteed common interval")
    for node in nodes:
        if node.get("role", "spill") != "sql":
            continue
        host_id = node["host_id"]
        result = by_host[host_id]
        clock = clocks[host_id]
        timed_start = integer(result["timed_start_monotonic_ns"], "SQL timed_start")
        fixed_start = timed_start + round(trim_seconds * NS_PER_SECOND)
        fixed_end = timed_start + round((duration - trim_seconds) * NS_PER_SECOND)
        records = result["query_records"]
        if integer(result["queries"], "queries") != len(records):
            raise ValueError(f"host {host_id}: query count differs from query_records length")
        audits = []
        for index, record in enumerate(records):
            start = integer(record["start_monotonic_ns"], "query start")
            end = integer(record["end_monotonic_ns"], "query end")
            if end < start:
                raise ValueError(f"host {host_id}, query {index}: end precedes start")
            seconds = (end - start) / NS_PER_SECOND
            if abs(number(record["query_seconds"], "query_seconds") - seconds) > 1e-6:
                raise ValueError(f"host {host_id}, query {index}: duration disagrees with local timestamps")
            start_bounds, end_bounds = clock.map(start), clock.map(end)
            reasons = []
            if fixed_start > fixed_end or start < fixed_start or end > fixed_end:
                reasons.append("outside_fixed_sql_window")
            if not fully_inside(start_bounds, end_bounds, writer_window):
                reasons.append("outside_guaranteed_writer_overlap")
            audits.append({
                "query_index": index,
                "included": not reasons,
                "exclusion_reasons": reasons,
                "query_seconds": seconds,
                "open_seconds": number(record["open_seconds"], "open_seconds"),
                "cxl_bytes": integer(record["cxl_bytes"], "query cxl_bytes"),
                "open_cxl_bytes": integer(record["open_cxl_bytes"], "query open_cxl_bytes"),
                "fallback_bytes": integer(record["fallback_bytes"], "query fallback_bytes"),
                "start_host_ns": start,
                "end_host_ns": end,
                "start_controller_bounds_ns": start_bounds,
                "end_controller_bounds_ns": end_bounds,
            })
        selected = [record for record in audits if record["included"]]
        metrics = summary(record["query_seconds"] for record in selected)
        sql = {
            "host_id": host_id,
            "native_read": bool(result.get("native_read")),
            "query_count_total": len(audits),
            "query_count_selected": len(selected),
            "query_count_excluded": len(audits) - len(selected),
            "query_seconds": metrics,
            "open_seconds": summary(record["open_seconds"] for record in selected),
            "selected_cxl_bytes": sum(record["cxl_bytes"] for record in selected),
            "selected_open_cxl_bytes": sum(record["open_cxl_bytes"] for record in selected),
            "selected_fallback_bytes": sum(record["fallback_bytes"] for record in selected),
            "all_query_cxl_bytes": sum(record["cxl_bytes"] for record in audits),
            "fixed_window_host_ns": [fixed_start, fixed_end],
            "fixed_window_controller_bounds_ns": [clock.map(fixed_start), clock.map(fixed_end)]
            if fixed_end >= 0 else None,
            "exclusion_counts_nonexclusive": {
                reason: sum(reason in record["exclusion_reasons"] for record in audits)
                for reason in ("outside_fixed_sql_window", "outside_guaranteed_writer_overlap")
            },
            "queries": audits,
        }
        run["sql"].append(sql)
        if not selected:
            run["warnings"].append(f"SQL host {host_id}: no complete queries satisfy the predeclared selection")
    return run


def aggregate(runs):
    groups = defaultdict(list)
    for run in runs:
        for sql in run["sql"]:
            key = (run["study_condition"], "sql", sql["host_id"], sql["native_read"], run["file_simulation"])
            groups[key].append((run, sql))
        for micro in run["microbench"]:
            key = (run["study_condition"], micro["role"], micro["host_id"], None, run["file_simulation"])
            groups[key].append((run, micro))
    output = []
    for key, entries in sorted(groups.items(), key=lambda item: str(item[0])):
        condition, role, host_id, native, simulation = key
        group = {
            "study_condition": condition,
            "role": role,
            "host_id": host_id,
            "file_simulation": simulation,
            "runs_total": len(entries),
            "run_sources": [run["source"] for run, _ in entries],
            "replication_unit": "run; queries within a run are not independent replicates",
        }
        if role == "sql":
            medians = [item["query_seconds"]["median"] for _, item in entries
                       if item["query_seconds"]["median"] is not None]
            group["native_read"] = native
            group["run_median_query_seconds"] = summary(medians)
            group["runs_without_selected_queries"] = len(entries) - len(medians)
            group["query_count_selected_total"] = sum(item["query_count_selected"] for _, item in entries)
            group["query_count_excluded_total"] = sum(item["query_count_excluded"] for _, item in entries)
        else:
            group["run_read_GBps"] = summary(item["read_GBps"] for _, item in entries)
            group["run_write_GBps"] = summary(item["write_GBps"] for _, item in entries)
        output.append(group)
    return output


def write_csv(path, runs, groups):
    columns = ["record_type", "source", "run_id", "study_condition", "file_simulation", "host_id", "role",
               "native_read",
               "query_count_total", "query_count_selected", "query_count_excluded", "query_median_seconds",
               "query_mean_seconds", "cxl_bytes", "open_cxl_bytes", "fallback_bytes", "read_GBps", "write_GBps",
               "target_write_GBps", "actual_over_target", "runs_total", "runs_with_selected_queries",
               "run_median_query_seconds_median", "run_median_query_seconds_mean", "read_GBps_median",
               "write_GBps_median"]
    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=columns)
        writer.writeheader()
        for run in runs:
            common = {key: run[key] for key in ("source", "run_id", "study_condition", "file_simulation")}
            for item in run["sql"]:
                writer.writerow(dict(common, record_type="sql_run", host_id=item["host_id"], role="sql",
                                     native_read=item["native_read"], query_count_total=item["query_count_total"],
                                     query_count_selected=item["query_count_selected"],
                                     query_count_excluded=item["query_count_excluded"],
                                     query_median_seconds=item["query_seconds"]["median"],
                                     query_mean_seconds=item["query_seconds"]["mean"],
                                     cxl_bytes=item["selected_cxl_bytes"],
                                     open_cxl_bytes=item["selected_open_cxl_bytes"],
                                     fallback_bytes=item["selected_fallback_bytes"]))
            writers = {item["host_id"]: item for item in run["writers"]}
            for item in run["microbench"]:
                row = dict(common, record_type="microbench_run", host_id=item["host_id"], role=item["role"],
                           read_GBps=item["read_GBps"], write_GBps=item["write_GBps"])
                if item["host_id"] in writers:
                    spill = writers[item["host_id"]]
                    row.update({key: spill[key] for key in ("target_write_GBps", "actual_over_target")})
                writer.writerow(row)
        for group in groups:
            row = {key: group[key] for key in ("study_condition", "file_simulation", "host_id", "role", "runs_total")}
            row["record_type"] = "condition_group"
            if group["role"] == "sql":
                metric = group["run_median_query_seconds"]
                row.update(native_read=group["native_read"], runs_with_selected_queries=metric["count"],
                           query_count_selected=group["query_count_selected_total"],
                           query_count_excluded=group["query_count_excluded_total"],
                           run_median_query_seconds_median=metric["median"],
                           run_median_query_seconds_mean=metric["mean"])
            else:
                row.update(read_GBps_median=group["run_read_GBps"]["median"],
                           write_GBps_median=group["run_write_GBps"]["median"])
            writer.writerow(row)


def self_test():
    # The same physical interval on wildly different host clocks must map to the same controller interval.
    first = ClockBracket(10_000, 100, 120)
    second = ClockBracket(9_000_000, 100, 120)
    if first.map(10_060) != [160, 180] or second.map(9_000_060) != [160, 180]:
        raise AssertionError("GO bracket mapping depends on host clock origin")
    drift = ClockBracket(10_000, 100, 120, 100_000)
    if drift.map(10_100) != [190, 232] or drift.map(9_900) != [-12, 30]:
        raise AssertionError("clock rate interval failed to conservatively round outward")
    writers = [([100, 110], [210, 220]), ([120, 130], [195, 205])]
    window = guaranteed_intersection(writers)
    if window != [130, 195] or not fully_inside([135, 145], [180, 190], window):
        raise AssertionError("guaranteed writer overlap rejected a contained query")
    if fully_inside([125, 135], [180, 190], window) or fully_inside([135, 145], [190, 200], window):
        raise AssertionError("possible overlap was incorrectly accepted as guaranteed overlap")
    runs = []
    for median, query_count in ((1, 100), (9, 1)):
        runs.append({"study_condition": "test", "file_simulation": True, "source": str(median), "microbench": [],
                     "sql": [{"host_id": 0, "native_read": False, "query_seconds": {"median": median},
                              "query_count_selected": query_count, "query_count_excluded": 0}]})
    metric = aggregate(runs)[0]["run_median_query_seconds"]
    if metric["median"] != 5 or metric["mean"] != 5 or metric["count"] != 2:
        raise AssertionError("replicate summaries must weight runs equally, not weight by query count")
    print("PASS clock-origin independence, outward drift bounds, guaranteed overlap, and equal-weight run summaries")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("inputs", nargs="*", type=Path, help="protocol-v2 result JSON files")
    parser.add_argument("--output-dir", type=Path)
    parser.add_argument("--trim-seconds", type=float, default=1,
                        help="uniform SQL head/tail exclusion relative to configured duration (default: 1)")
    parser.add_argument("--clock-drift-ppm", type=float, default=0,
                        help="assumed bound on host/controller monotonic rate error; 0 assumes fixed clock offset")
    parser.add_argument("--self-test", action="store_true", help="run interval arithmetic checks")
    args = parser.parse_args()
    number(args.trim_seconds, "trim_seconds")
    ClockBracket(0, 0, 0, args.clock_drift_ppm)
    if args.self_test:
        self_test()
    if not args.inputs:
        if args.self_test:
            return 0
        parser.error("at least one result JSON is required")
    if args.output_dir is None:
        parser.error("--output-dir is required when analyzing files")
    sources = [path.resolve() for path in args.inputs]
    if len(set(sources)) != len(sources):
        parser.error("duplicate input paths would count the same run more than once")
    runs, invalid, fingerprints = [], [], set()
    for source in sources:
        try:
            data = json.loads(source.read_text(encoding="utf-8"))
            run = analyze_run(data, source, args.trim_seconds, args.clock_drift_ppm)
            fingerprint = (run["run_id"], run["controller_start_utc_ns"], run["controller_end_utc_ns"])
            if fingerprint in fingerprints:
                raise ValueError("duplicate run ID and controller timestamps; copied results are not replicates")
            fingerprints.add(fingerprint)
            runs.append(run)
        except (OSError, ValueError, KeyError, TypeError) as error:
            invalid.append({"source": str(source), "error": str(error)})
    groups = aggregate(runs)
    document = {
        "analysis_version": 1,
        "selection_policy": {
            "trim_seconds": args.trim_seconds,
            "fixed_window": "[SQL timed_start + trim, SQL timed_start + configured duration - trim]",
            "identical_trim_for_idle_and_writer_conditions": True,
            "query_scope": "query execution excluding database open; complete endpoints required",
            "active_writers": "every node configured role=spill, including zero-byte results (flagged)",
            "writer_overlap": ("query [start lower bound,end upper bound] inside "
                               "[max writer start upper,min writer end lower]"),
            "clock_mapping": "GO host timestamp occurs between controller dispatch and acknowledgment",
            "clock_formula_zero_drift": "[dispatch + event_host - GO_host, acknowledgment + event_host - GO_host]",
            "clock_assumption": "host/controller monotonic relative rate bounded as specified throughout each run",
            "clock_drift_ppm": args.clock_drift_ppm,
            "default_zero_drift_means": "fixed offset model, not an observed or validated clock stability guarantee",
            "replication_unit": "run-level medians; individual queries are not independent replicates",
            "rates_and_bytes": "reported software payload accounting; not measured CXL bus transactions",
        },
        "runs": runs,
        "condition_groups": groups,
        "invalid_inputs": invalid,
    }
    args.output_dir.mkdir(parents=True, exist_ok=True)
    encoded = json.dumps(document, indent=2, ensure_ascii=False, allow_nan=False) + "\n"
    (args.output_dir / "summary.json").write_text(encoded, encoding="utf-8")
    write_csv(args.output_dir / "summary.csv", runs, groups)
    print(f"Analyzed {len(runs)} valid runs; {len(invalid)} invalid inputs; outputs: {args.output_dir}")
    for error in invalid:
        print(f"REJECTED {error['source']}: {error['error']}", file=sys.stderr)
    return 1 if invalid else 0


if __name__ == "__main__":
    sys.exit(main())
