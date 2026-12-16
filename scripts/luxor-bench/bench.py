#!/usr/bin/env python3
"""
CopilotKit OpenBot Chromium benchmark harness & Depot-vs-Luxor comparator.

Measures Dusty's exact baseline metrics from Luxor-runner-baseline.pdf:
  - Queue time (first job start - creation, max shard queue)
  - Batch wall time (first shard start -> last shard finish): median & P90
  - Step-level breakdown (checkout, bun install, chromium tests, webkit smoke)
  - Pass rate, failures, retries
  - Per-second runner-minutes summed across all 8 shards
  - Cost per passing batch before credits (Depot $0.024/min vs Luxor $0.016/min for 8 vCPU)
  - Optional telemetry parsed from LUXOR_BENCH_META (peak RAM MiB, Docker cache hits, pull wait)

Requires: python3 (stdlib only), gh CLI (authenticated), and optionally luxor CLI for Lane B.
"""

from __future__ import annotations

import argparse
import json
import math
import re
import statistics
import subprocess
import sys
import time
from datetime import datetime
from pathlib import Path
from typing import Any

DEPOT_RATE_PER_VCPU_MIN = 0.003   # $0.024/min for 8 vCPU (depot-ubuntu-24.04-8)
LUXOR_RATE_PER_VCPU_MIN = 0.002   # $0.016/min for 8 vCPU (runner.linux_cpu_core = $0.0000333333/core-s)

# Published aggregate baseline from Dusty's Luxor-runner-baseline.pdf (Dec 13-15 UTC, 168 batches)
PDF_BASELINE = {
    "label": "Depot PDF baseline (Dec 13-15, n=168)",
    "batches_total": 227,
    "batches_passed": 168,
    "wall_median_s": 4 * 60 + 53,   # 4:53
    "wall_p90_s": 6 * 60 + 38,      # 6:38
    "runner_min_mean": 35.1,
    "cost_per_batch_usd": 0.84,
}

CHROMIUM_JOB_PREFIX = "app (real browser, Chromium)"
DEFAULT_UPSTREAM_REPO = "CopilotKit/OpenBot"
DEFAULT_FORK_REPO = "eddiewang/OpenBot"
DEFAULT_WORKFLOW_FILE = "bench-chromium.yml"
DEFAULT_MANIFEST = Path("scripts/luxor-bench/baseline-commits.json")


def run_cmd(cmd: list[str], check: bool = True) -> str:
    proc = subprocess.run(cmd, capture_output=True, text=True)
    if check and proc.returncode != 0:
        raise RuntimeError(f"Command failed ({proc.returncode}): {' '.join(cmd)}\n{proc.stderr.strip()}")
    return proc.stdout


def gh_json(endpoint: str) -> Any:
    return json.loads(run_cmd(["gh", "api", endpoint]))


def parse_ts(ts: str | None) -> datetime | None:
    if not ts:
        return None
    return datetime.fromisoformat(ts.replace("Z", "+00:00"))


def percentile(values: list[float], p: float) -> float | None:
    if not values:
        return None
    s = sorted(values)
    if len(s) == 1:
        return s[0]
    k = (len(s) - 1) * p
    f = math.floor(k)
    c = math.ceil(k)
    if f == c:
        return s[int(k)]
    return s[f] + (s[c] - s[f]) * (k - f)


def fmt_mmss(seconds: float | None) -> str:
    if seconds is None:
        return "—"
    total = int(round(seconds))
    m, s = divmod(total, 60)
    return f"{m}:{s:02d}"


def infer_vcpus(label: str | None, fallback: int = 8) -> int:
    if not label:
        return fallback
    m = re.search(r"(\d+)c-\d+g", label)
    if m:
        return int(m.group(1))
    m = re.search(r"depot-ubuntu-[\d.]+(?:-arm)?-(\d+)$", label)
    if m:
        return int(m.group(1))
    if re.match(r"^depot-ubuntu-[\d.]+$", label):
        return 2
    m = re.search(r"(\d+)-cores?", label)
    if m:
        return int(m.group(1))
    return fallback


def classify_step(name: str) -> str | None:
    low = name.lower()
    if low == "set up job":
        return "setup_job"
    if "checkout" in low and not low.startswith("post "):
        return "checkout"
    if "setup-bun" in low or low == "setup bun":
        if not low.startswith("post "):
            return "setup_bun"
    if "bun install" in low:
        return "bun_install"
    if "browser-files.ts app-browser-webkit" in low or low == "run chromium shard":
        return "chromium_tests"
    if low == "webkit smoke":
        return "webkit_smoke"
    if "upload-artifact" in low or low == "upload browser timings":
        return "upload_artifact"
    return None


def summarize_gha_jobs(
    repo: str,
    run_meta: dict[str, Any],
    jobs: list[dict[str, Any]],
    provider: str,
    rate_per_vcpu_min: float,
    fetch_telemetry: bool = False,
) -> dict[str, Any]:
    shards = [j for j in jobs if j.get("name", "").startswith(CHROMIUM_JOB_PREFIX)]
    passed = [j for j in shards if j.get("conclusion") == "success"]
    failed = [j for j in shards if j.get("conclusion") not in ("success", "skipped", None)]

    started_times = [parse_ts(j.get("started_at")) for j in shards if j.get("started_at")]
    completed_times = [parse_ts(j.get("completed_at")) for j in shards if j.get("completed_at")]
    created_times = [parse_ts(j.get("created_at")) for j in shards if j.get("created_at")]

    started_times = [t for t in started_times if t is not None]
    completed_times = [t for t in completed_times if t is not None]
    created_times = [t for t in created_times if t is not None]

    wall_s = (max(completed_times) - min(started_times)).total_seconds() if started_times and completed_times else None
    queue_first_s = (min(started_times) - min(created_times)).total_seconds() if started_times and created_times else None
    per_shard_queues = []
    per_shard_durs = []
    step_buckets: dict[str, list[float]] = {}
    webkit_smoke_ran = False
    webkit_smoke_s = 0.0
    runner_label = None
    shard1_end_no_wk = None

    for j in shards:
        st = parse_ts(j.get("started_at"))
        ct = parse_ts(j.get("completed_at"))
        cr = parse_ts(j.get("created_at"))
        if st and cr:
            per_shard_queues.append(max(0.0, (st - cr).total_seconds()))
        if st and ct:
            per_shard_durs.append(max(0.0, (ct - st).total_seconds()))
        labels = j.get("labels") or []
        if labels and not runner_label:
            runner_label = labels[0]
        for s in j.get("steps") or []:
            if s.get("conclusion") == "skipped":
                continue
            sst = parse_ts(s.get("started_at"))
            sct = parse_ts(s.get("completed_at"))
            if not (sst and sct):
                continue
            sdur = max(0.0, (sct - sst).total_seconds())
            bucket = classify_step(s.get("name", ""))
            if bucket:
                step_buckets.setdefault(bucket, []).append(sdur)
            if bucket == "webkit_smoke" and s.get("conclusion") == "success":
                webkit_smoke_ran = True
                webkit_smoke_s = sdur
                if ct:
                    shard1_end_no_wk = ct.timestamp() - sdur

    # Wall time excluding Shard 1's WebKit smoke (pure Chromium comparison)
    wall_no_wk_s = wall_s
    if webkit_smoke_ran and started_times and completed_times and shard1_end_no_wk is not None:
        other_ends = []
        for j in shards:
            ct = parse_ts(j.get("completed_at"))
            if not ct:
                continue
            if "(shard 1 of 8)" in j.get("name", ""):
                other_ends.append(shard1_end_no_wk)
            else:
                other_ends.append(ct.timestamp())
        if other_ends:
            wall_no_wk_s = max(other_ends) - min(started_times).timestamp()

    runner_seconds = sum(per_shard_durs)
    runner_minutes = runner_seconds / 60.0
    vcpus = infer_vcpus(runner_label, fallback=8)
    cost_usd = runner_minutes * vcpus * rate_per_vcpu_min

    telemetry_rows: list[dict[str, Any]] = []
    if fetch_telemetry and shards:
        run_id = run_meta.get("id")
        for j in shards:
            jid = j.get("id")
            if not (jid and run_id):
                continue
            try:
                log_txt = run_cmd(
                    ["gh", "run", "view", str(run_id), "--repo", repo, "--log", "--job", str(jid)],
                    check=False,
                )
                for m in re.finditer(r"LUXOR_BENCH_META=(\{[^\n\r]+\})", log_txt):
                    try:
                        telemetry_rows.append(json.loads(m.group(1)))
                    except json.JSONDecodeError:
                        continue
            except Exception:
                pass

    telemetry_summary: dict[str, Any] = {}
    if telemetry_rows:
        peaks = [r["mem_peak_used_mib"] for r in telemetry_rows if isinstance(r.get("mem_peak_used_mib"), (int, float)) and r["mem_peak_used_mib"] > 0]
        totals = [r["mem_total_mib"] for r in telemetry_rows if isinstance(r.get("mem_total_mib"), (int, float))]
        pull_waits = [r["pull_wait_s"] for r in telemetry_rows if isinstance(r.get("pull_wait_s"), (int, float))]
        prewarmed = [bool(r.get("docker_prewarmed")) for r in telemetry_rows]
        first_row = telemetry_rows[0]
        telemetry_summary = {
            "target_sha": first_row.get("target_sha"),
            "cache_mode": first_row.get("cache_mode"),
            "run_label": first_row.get("run_label") or "",
            "runner": first_row.get("runner") or runner_label,
            "cpus": first_row.get("cpus"),
            "cpu_model": first_row.get("cpu_model"),
            "mem_total_mib": max(totals) if totals else None,
            "mem_peak_max_mib": max(peaks) if peaks else None,
            "mem_peak_median_mib": statistics.median(peaks) if peaks else None,
            "docker_cache_hits": sum(1 for x in prewarmed if x),
            "docker_cache_total": len(prewarmed),
            "pull_wait_median_s": statistics.median(pull_waits) if pull_waits else None,
            "pull_wait_max_s": max(pull_waits) if pull_waits else None,
        }

    step_medians = {k: round(statistics.median(v), 1) for k, v in step_buckets.items() if v}

    return {
        "provider": provider,
        "repo": repo,
        "run_id": run_meta.get("id"),
        "html_url": run_meta.get("html_url"),
        "head_sha": telemetry_summary.get("target_sha") or run_meta.get("head_sha"),
        "created_at": run_meta.get("created_at"),
        "run_attempt": run_meta.get("run_attempt", 1),
        "title": run_meta.get("display_title") or run_meta.get("name"),
        "runner_label": telemetry_summary.get("runner") or runner_label,
        "vcpus": vcpus,
        "cache_mode": telemetry_summary.get("cache_mode") or "unknown",
        "run_label": telemetry_summary.get("run_label") or "",
        "shards_found": len(shards),
        "shards_passed": len(passed),
        "shards_failed": len(failed),
        "full_batch_passed": len(shards) == 8 and len(passed) == 8 and run_meta.get("run_attempt", 1) == 1,
        "all_8_passed": len(shards) == 8 and len(passed) == 8,
        "webkit_smoke": webkit_smoke_ran,
        "webkit_smoke_s": round(webkit_smoke_s, 1) if webkit_smoke_ran else 0.0,
        "queue_first_s": round(queue_first_s, 1) if queue_first_s is not None else None,
        "queue_max_s": round(max(per_shard_queues), 1) if per_shard_queues else None,
        "wall_s": round(wall_s, 1) if wall_s is not None else None,
        "wall_no_webkit_s": round(wall_no_wk_s, 1) if wall_no_wk_s is not None else None,
        "runner_seconds": round(runner_seconds, 1),
        "runner_minutes": round(runner_minutes, 2),
        "cost_usd": round(cost_usd, 4),
        "step_medians_s": step_medians,
        "telemetry": telemetry_summary,
    }


def fetch_gha_run(repo: str, run_id: int, provider: str, rate_per_vcpu_min: float, fetch_telemetry: bool = False) -> dict[str, Any]:
    run_meta = gh_json(f"repos/{repo}/actions/runs/{run_id}")
    jobs_resp = gh_json(f"repos/{repo}/actions/runs/{run_id}/jobs?per_page=100")
    jobs = jobs_resp.get("jobs", [])
    return summarize_gha_jobs(repo, run_meta, jobs, provider, rate_per_vcpu_min, fetch_telemetry=fetch_telemetry)


def fetch_luxor_ci_run(
    repo: str,
    run_id: str,
    rate_per_vcpu_min: float = LUXOR_RATE_PER_VCPU_MIN,
    fetch_telemetry: bool = True,
) -> dict[str, Any]:
    # `luxor ci status` returns exit code 1/2/3 for non-success runs even when JSON is valid.
    status_proc = subprocess.run(
        ["luxor", "ci", "status", "--repo", repo, "--output", "json", run_id],
        capture_output=True,
        text=True,
    )
    if not status_proc.stdout.strip():
        raise RuntimeError(f"luxor ci status failed for {run_id}: {status_proc.stderr.strip()}")
    status_raw = json.loads(status_proc.stdout)
    runs_list = status_raw.get("runs") or []
    run_obj = runs_list[0] if runs_list else status_raw
    jobs = run_obj.get("jobs") or []

    steps_proc = subprocess.run(
        ["luxor", "ci", "steps", "--repo", repo, "--output", "json", run_id],
        capture_output=True,
        text=True,
    )
    step_jobs: dict[str, list[dict[str, Any]]] = {}
    if steps_proc.stdout.strip():
        steps_raw = json.loads(steps_proc.stdout)
        items = steps_raw.get("jobs") if isinstance(steps_raw, dict) else steps_raw
        for j in items or []:
            step_jobs[j.get("id") or ""] = j.get("steps") or []

    shards = [j for j in jobs if CHROMIUM_JOB_PREFIX in (j.get("display_name") or j.get("name") or "")]
    passed = [j for j in shards if (j.get("conclusion") or "").lower() == "success"]
    failed = [j for j in shards if (j.get("conclusion") or "").lower() not in ("success", "skipped", "")]

    started_times = [t for t in (parse_ts(j.get("started_at")) for j in shards) if t]
    completed_times = [t for t in (parse_ts(j.get("completed_at")) for j in shards) if t]
    run_created = parse_ts(run_obj.get("created_at"))

    wall_s = (max(completed_times) - min(started_times)).total_seconds() if started_times and completed_times else None
    queue_first_s = (min(started_times) - run_created).total_seconds() if started_times and run_created else None
    per_shard_durs = []
    step_buckets: dict[str, list[float]] = {}
    webkit_smoke_ran = False
    webkit_smoke_s = 0.0
    telemetry_rows: list[dict[str, Any]] = []

    for j in shards:
        st = parse_ts(j.get("started_at"))
        ct = parse_ts(j.get("completed_at"))
        if st and ct:
            per_shard_durs.append(max(0.0, (ct - st).total_seconds()))
        jid = j.get("id") or ""
        for s in step_jobs.get(jid, []):
            sdur = s.get("duration_seconds")
            if sdur is None:
                continue
            bucket = classify_step(s.get("name", ""))
            if bucket:
                step_buckets.setdefault(bucket, []).append(float(sdur))
            if bucket == "webkit_smoke" and (s.get("conclusion") or "").lower() == "success":
                webkit_smoke_ran = True
                webkit_smoke_s = float(sdur)
        if fetch_telemetry and jid:
            log_proc = subprocess.run(
                ["luxor", "ci", "logs", "--repo", repo, "--job", jid],
                capture_output=True,
                text=True,
            )
            for m in re.finditer(r"LUXOR_BENCH_META=(\{[^\n\r]+\})", log_proc.stdout):
                try:
                    telemetry_rows.append(json.loads(m.group(1)))
                except json.JSONDecodeError:
                    pass

    telemetry_summary: dict[str, Any] = {}
    if telemetry_rows:
        peaks = [r["mem_peak_used_mib"] for r in telemetry_rows if isinstance(r.get("mem_peak_used_mib"), (int, float)) and r["mem_peak_used_mib"] > 0]
        totals = [r["mem_total_mib"] for r in telemetry_rows if isinstance(r.get("mem_total_mib"), (int, float))]
        pull_waits = [r["pull_wait_s"] for r in telemetry_rows if isinstance(r.get("pull_wait_s"), (int, float))]
        prewarmed = [bool(r.get("docker_prewarmed")) for r in telemetry_rows]
        first_row = telemetry_rows[0]
        telemetry_summary = {
            "target_sha": first_row.get("target_sha"),
            "cache_mode": first_row.get("cache_mode"),
            "run_label": first_row.get("run_label") or "",
            "runner": first_row.get("runner") or "luxor-ubuntu-large-8c-16g",
            "cpus": first_row.get("cpus"),
            "cpu_model": first_row.get("cpu_model"),
            "mem_total_mib": max(totals) if totals else None,
            "mem_peak_max_mib": max(peaks) if peaks else None,
            "mem_peak_median_mib": statistics.median(peaks) if peaks else None,
            "docker_cache_hits": sum(1 for x in prewarmed if x),
            "docker_cache_total": len(prewarmed),
            "pull_wait_median_s": statistics.median(pull_waits) if pull_waits else None,
            "pull_wait_max_s": max(pull_waits) if pull_waits else None,
        }

    runner_seconds = sum(per_shard_durs)
    runner_minutes = runner_seconds / 60.0
    runner_label = telemetry_summary.get("runner") or "luxor-ubuntu-large-8c-16g"
    vcpus = infer_vcpus(runner_label, fallback=8)
    cost_usd = runner_minutes * vcpus * rate_per_vcpu_min

    return {
        "provider": "luxor-ci",
        "repo": repo,
        "run_id": run_id,
        "html_url": run_obj.get("html_url") or "",
        "head_sha": telemetry_summary.get("target_sha") or run_obj.get("head_sha") or "",
        "created_at": run_obj.get("created_at"),
        "run_attempt": 1,
        "title": run_obj.get("workflow_name") or "Luxor CI",
        "runner_label": runner_label,
        "vcpus": vcpus,
        "cache_mode": telemetry_summary.get("cache_mode") or "unknown",
        "run_label": telemetry_summary.get("run_label") or "",
        "shards_found": len(shards),
        "shards_passed": len(passed),
        "shards_failed": len(failed),
        "full_batch_passed": len(shards) == 8 and len(passed) == 8,
        "all_8_passed": len(shards) == 8 and len(passed) == 8,
        "webkit_smoke": webkit_smoke_ran,
        "webkit_smoke_s": round(webkit_smoke_s, 1),
        "queue_first_s": round(queue_first_s, 1) if queue_first_s is not None else None,
        "queue_max_s": None,
        "wall_s": round(wall_s, 1) if wall_s is not None else None,
        "wall_no_webkit_s": round(wall_s - webkit_smoke_s, 1) if (wall_s and webkit_smoke_ran) else wall_s,
        "runner_seconds": round(runner_seconds, 1),
        "runner_minutes": round(runner_minutes, 2),
        "cost_usd": round(cost_usd, 4),
        "step_medians_s": {k: round(statistics.median(v), 1) for k, v in step_buckets.items() if v},
        "telemetry": telemetry_summary,
    }


def cmd_discover(args: argparse.Namespace) -> None:
    entries: list[dict[str, Any]] = []
    seen_ids: set[int] = set()

    for rid in args.include_runs:
        print(f"Fetching pinned Depot run {rid}...", file=sys.stderr)
        rec = fetch_gha_run(args.upstream_repo, rid, provider="depot", rate_per_vcpu_min=DEPOT_RATE_PER_VCPU_MIN)
        if rec["all_8_passed"]:
            entries.append(rec)
            seen_ids.add(rid)

    runs_resp = gh_json(
        f"repos/{args.upstream_repo}/actions/workflows/ci.yml/runs?event=pull_request&status=success&per_page={args.scan}"
    )
    for r in runs_resp.get("workflow_runs", []):
        if len(entries) >= args.limit:
            break
        rid = r["id"]
        if rid in seen_ids:
            continue
        rec = fetch_gha_run(args.upstream_repo, rid, provider="depot", rate_per_vcpu_min=DEPOT_RATE_PER_VCPU_MIN)
        if not rec["all_8_passed"]:
            continue
        if args.webkit_smoke == "true" and not rec["webkit_smoke"]:
            continue
        if args.webkit_smoke == "false" and rec["webkit_smoke"]:
            continue
        entries.append(rec)
        seen_ids.add(rid)
        print(
            f"  [{len(entries)}/{args.limit}] run={rid} sha={rec['head_sha'][:10]} "
            f"wk={rec['webkit_smoke']} wall={fmt_mmss(rec['wall_s'])} "
            f"rmin={rec['runner_minutes']:.2f}m cost=${rec['cost_usd']:.3f}",
            file=sys.stderr,
        )

    out_path = Path(args.out)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    payload = {
        "generated_at": datetime.utcnow().isoformat() + "Z",
        "upstream_repo": args.upstream_repo,
        "depot_rate_per_vcpu_min": DEPOT_RATE_PER_VCPU_MIN,
        "pdf_baseline": PDF_BASELINE,
        "runs": entries,
    }
    out_path.write_text(json.dumps(payload, indent=2) + "\n")
    print(f"\nWrote {len(entries)} Depot baseline runs to {out_path}")


def cmd_dispatch(args: argparse.Namespace) -> None:
    targets: list[tuple[str, bool]] = []
    if args.sha:
        wk = args.webkit_smoke != "false"
        targets.append((args.sha, wk))
    else:
        manifest = json.loads(Path(args.manifest).read_text())
        for r in manifest["runs"][: args.count]:
            if args.webkit_smoke == "match":
                wk = bool(r.get("webkit_smoke", True))
            else:
                wk = args.webkit_smoke == "true"
            targets.append((r["head_sha"], wk))

    for idx, (sha, wk) in enumerate(targets, 1):
        for rep in range(1, args.repeat + 1):
            label = args.label or f"{args.lane}-{args.cache_mode}"
            if args.repeat > 1:
                label = f"{label}-r{rep}"
            if args.lane == "runners":
                cmd = [
                    "gh", "workflow", "run", args.workflow,
                    "--repo", args.repo,
                    "--ref", args.ref,
                    "-f", f"target_sha={sha}",
                    "-f", f"runner={args.runner}",
                    "-f", f"cache_mode={args.cache_mode}",
                    "-f", f"include_webkit_smoke={'true' if wk else 'false'}",
                    "-f", f"run_label={label}",
                ]
            else:
                cmd = [
                    "luxor", "ci", "run",
                    "--repo", args.repo,
                    "--ref", args.ref,
                    "--input", f"target_sha={sha}",
                    "--input", f"cache_mode={args.cache_mode}",
                    "--input", f"include_webkit_smoke={'true' if wk else 'false'}",
                    "--input", f"run_label={label}",
                    args.workflow,
                ]
            print(f"[{idx}/{len(targets)} rep {rep}/{args.repeat}] {' '.join(cmd)}")
            if args.dry_run:
                continue
            out = run_cmd(cmd)
            if out.strip():
                print(out.strip())
            if args.wait and args.lane == "runners":
                rid = None
                for line in out.splitlines():
                    if "/actions/runs/" in line:
                        rid = line.strip().split("/")[-1]
                        break
                if not rid:
                    time.sleep(8)
                    latest = gh_json(
                        f"repos/{args.repo}/actions/workflows/{args.workflow}/runs?branch={args.ref}&per_page=1"
                    )
                    runs = latest.get("workflow_runs", [])
                    if runs:
                        rid = str(runs[0]["id"])
                if rid:
                    print(f"  Watching GitHub Actions run {rid}...")
                    subprocess.run(["gh", "run", "watch", rid, "--repo", args.repo, "--exit-status"], check=False)


def aggregate_group(label: str, rows: list[dict[str, Any]]) -> dict[str, Any]:
    passed = [r for r in rows if r.get("all_8_passed")]
    walls = [r["wall_s"] for r in passed if r.get("wall_s") is not None]
    walls_no_wk = [r["wall_no_webkit_s"] for r in passed if r.get("wall_no_webkit_s") is not None]
    queues = [r["queue_first_s"] for r in passed if r.get("queue_first_s") is not None]
    rmins = [r["runner_minutes"] for r in passed]
    costs = [r["cost_usd"] for r in passed]
    peaks = [
        r["telemetry"]["mem_peak_max_mib"]
        for r in rows
        if r.get("telemetry", {}).get("mem_peak_max_mib")
    ]
    hits = sum(r.get("telemetry", {}).get("docker_cache_hits", 0) for r in rows)
    hit_tot = sum(r.get("telemetry", {}).get("docker_cache_total", 0) for r in rows)

    return {
        "label": label,
        "total": len(rows),
        "passed": len(passed),
        "queue_med_s": statistics.median(queues) if queues else None,
        "wall_med_s": statistics.median(walls) if walls else None,
        "wall_p90_s": percentile(walls, 0.90) if walls else None,
        "wall_no_wk_med_s": statistics.median(walls_no_wk) if walls_no_wk else None,
        "rmin_mean": statistics.mean(rmins) if rmins else None,
        "cost_mean": statistics.mean(costs) if costs else None,
        "mem_peak_max_mib": max(peaks) if peaks else None,
        "docker_hit_str": f"{hits}/{hit_tot}" if hit_tot else "—",
    }


def cmd_report(args: argparse.Namespace) -> None:
    depot_rows: list[dict[str, Any]] = []
    if args.manifest and Path(args.manifest).exists():
        manifest = json.loads(Path(args.manifest).read_text())
        depot_rows = manifest.get("runs", [])

    luxor_runner_rows: list[dict[str, Any]] = []
    if args.runners_runs:
        run_ids = [int(x.strip()) for x in args.runners_runs.split(",") if x.strip()]
    else:
        try:
            resp = gh_json(
                f"repos/{args.repo}/actions/workflows/{args.workflow}/runs?status=completed&per_page={args.limit}"
            )
            run_ids = [r["id"] for r in resp.get("workflow_runs", [])]
        except RuntimeError:
            run_ids = []

    for rid in run_ids:
        rec = fetch_gha_run(
            args.repo,
            rid,
            provider="luxor-runners",
            rate_per_vcpu_min=LUXOR_RATE_PER_VCPU_MIN,
            fetch_telemetry=not args.no_telemetry,
        )
        if rec["shards_found"] > 0:
            luxor_runner_rows.append(rec)

    luxor_ci_rows: list[dict[str, Any]] = []
    ci_run_ids: list[str] = []
    if args.ci_runs:
        ci_run_ids = [x.strip() for x in args.ci_runs.split(",") if x.strip()]
    elif args.include_luxor_ci:
        ci_list_proc = subprocess.run(
            ["luxor", "ci", "runs", "--repo", args.repo, "--workflow", args.workflow, "--limit", str(args.limit), "--output", "json"],
            capture_output=True,
            text=True,
        )
        if ci_list_proc.returncode == 0 and ci_list_proc.stdout.strip():
            for r in json.loads(ci_list_proc.stdout).get("runs") or []:
                if (r.get("state") or "").lower() == "completed":
                    ci_run_ids.append(r["id"])
    for rid in ci_run_ids:
        luxor_ci_rows.append(fetch_luxor_ci_run(args.repo, rid, fetch_telemetry=not args.no_telemetry))

    lines: list[str] = []
    lines.append("# CopilotKit OpenBot Chromium Benchmark: Depot vs. Luxor")
    lines.append("")
    lines.append(f"_Generated {datetime.utcnow().strftime('%Y-%m-%d %H:%M UTC')} — Depot 8c/32g @ $0.024/min vs. Luxor 8c @ $0.016/min (per-second billing, before credits)._")
    lines.append("")

    # Summary table
    groups: list[dict[str, Any]] = []
    if depot_rows:
        groups.append(aggregate_group(f"Depot (replayed commits, n={len(depot_rows)})", depot_rows))
        wk_only = [r for r in depot_rows if r.get("webkit_smoke")]
        if wk_only and len(wk_only) < len(depot_rows):
            groups.append(aggregate_group(f"Depot (with WebKit smoke, n={len(wk_only)})", wk_only))

    # Group Luxor Runners by (runner_label, cache_mode, run_label)
    by_bucket: dict[str, list[dict[str, Any]]] = {}
    for r in luxor_runner_rows:
        key = f"Luxor Runners ({r['runner_label']}, {r['cache_mode']}" + (f", {r['run_label']}" if r["run_label"] else "") + ")"
        by_bucket.setdefault(key, []).append(r)
    for k, rows in sorted(by_bucket.items()):
        groups.append(aggregate_group(k, rows))

    if luxor_ci_rows:
        groups.append(aggregate_group(f"Luxor CI (n={len(luxor_ci_rows)})", luxor_ci_rows))

    lines.append("## Aggregate Comparison")
    lines.append("")
    lines.append("| Provider / Cohort | Passing Batches | Queue (med) | Wall Median | Wall P90 | Mean Runner-Min | Cost / Passing Batch | Peak RAM | Docker Cache Hits |")
    lines.append("| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |")
    lines.append(
        f"| {PDF_BASELINE['label']} | {PDF_BASELINE['batches_passed']}/{PDF_BASELINE['batches_total']} | excl. | "
        f"{fmt_mmss(PDF_BASELINE['wall_median_s'])} | {fmt_mmss(PDF_BASELINE['wall_p90_s'])} | "
        f"{PDF_BASELINE['runner_min_mean']:.1f}m | ${PDF_BASELINE['cost_per_batch_usd']:.2f} | — | — |"
    )
    for g in groups:
        cost_str = f"${g['cost_mean']:.2f}" if g["cost_mean"] is not None else "—"
        rmin_str = f"{g['rmin_mean']:.1f}m" if g["rmin_mean"] is not None else "—"
        ram_str = f"{g['mem_peak_max_mib']/1024:.1f} GiB" if g["mem_peak_max_mib"] else "—"
        q_str = f"{g['queue_med_s']:.1f}s" if g["queue_med_s"] is not None else "—"
        lines.append(
            f"| {g['label']} | {g['passed']}/{g['total']} | {q_str} | "
            f"{fmt_mmss(g['wall_med_s'])} | {fmt_mmss(g['wall_p90_s'])} | {rmin_str} | {cost_str} | {ram_str} | {g['docker_hit_str']} |"
        )
    lines.append("")

    # Commit-for-commit table
    depot_by_sha = {r["head_sha"]: r for r in depot_rows if r.get("head_sha")}
    luxor_all = luxor_runner_rows + luxor_ci_rows
    if luxor_all:
        lines.append("## Per-Run Breakdown (Exact Commit Comparison)")
        lines.append("")
        lines.append("| Commit | Lane / Runner | Cache | WK Smoke | Pass | Queue | Luxor Wall | Depot Wall | Wall Δ | Luxor Cost | Depot Cost | Cost Δ | Peak RAM |")
        lines.append("| --- | --- | --- | :---: | :---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |")
        for r in luxor_all:
            sha = (r.get("head_sha") or "")[:10]
            dep = depot_by_sha.get(r.get("head_sha") or "")
            dep_wall = fmt_mmss(dep["wall_s"]) if dep else "—"
            dep_cost = f"${dep['cost_usd']:.2f}" if dep else "—"
            wall_delta = "—"
            cost_delta = "—"
            if dep and dep.get("wall_s") and r.get("wall_s"):
                pct = ((r["wall_s"] - dep["wall_s"]) / dep["wall_s"]) * 100
                wall_delta = f"{pct:+.1f}%"
            if dep and dep.get("cost_usd") and r.get("cost_usd"):
                pct = ((r["cost_usd"] - dep["cost_usd"]) / dep["cost_usd"]) * 100
                cost_delta = f"{pct:+.1f}%"
            peak = r.get("telemetry", {}).get("mem_peak_max_mib")
            peak_str = f"{peak/1024:.1f} GiB" if peak else "—"
            q_str = f"{r['queue_first_s']:.0f}s" if r.get("queue_first_s") is not None else "—"
            lines.append(
                f"| `{sha}` | {r['provider']} (`{r['runner_label']}`) | {r['cache_mode']} | "
                f"{'yes' if r['webkit_smoke'] else 'no'} | {r['shards_passed']}/8 | {q_str} | "
                f"{fmt_mmss(r['wall_s'])} | {dep_wall} | {wall_delta} | "
                f"${r['cost_usd']:.2f} | {dep_cost} | {cost_delta} | {peak_str} |"
            )
        lines.append("")

        # Step median comparison
        lines.append("## Median Step Duration Comparison (Seconds per Shard)")
        lines.append("")
        step_keys = ["setup_job", "checkout", "setup_bun", "bun_install", "chromium_tests", "webkit_smoke", "upload_artifact"]
        lines.append("| Cohort | " + " | ".join(step_keys) + " |")
        lines.append("| --- | " + " | ".join("---:" for _ in step_keys) + " |")

        def step_row(name: str, rows: list[dict[str, Any]]) -> str:
            vals = []
            for sk in step_keys:
                xs = [r["step_medians_s"][sk] for r in rows if sk in r.get("step_medians_s", {})]
                vals.append(f"{statistics.median(xs):.1f}s" if xs else "—")
            return f"| {name} | " + " | ".join(vals) + " |"

        if depot_rows:
            lines.append(step_row("Depot (baseline commits)", depot_rows))
        for k, rows in sorted(by_bucket.items()):
            lines.append(step_row(k, rows))
        if luxor_ci_rows:
            lines.append(step_row("Luxor CI", luxor_ci_rows))
        lines.append("")

    report = "\n".join(lines)
    if args.out:
        Path(args.out).write_text(report + "\n")
        print(f"Wrote report to {args.out}", file=sys.stderr)
    print(report)


def main() -> None:
    parser = argparse.ArgumentParser(description="OpenBot Chromium benchmark harness (Depot vs. Luxor)")
    sub = parser.add_subparsers(dest="cmd", required=True)

    p_disc = sub.add_parser("discover", help="Capture exact passing Depot 8-shard Chromium runs from CopilotKit/OpenBot")
    p_disc.add_argument("--upstream-repo", default=DEFAULT_UPSTREAM_REPO)
    p_disc.add_argument("--limit", type=int, default=8)
    p_disc.add_argument("--scan", type=int, default=30)
    p_disc.add_argument("--webkit-smoke", choices=["any", "true", "false"], default="true")
    p_disc.add_argument("--include-runs", type=int, nargs="*", default=[49444464908])
    p_disc.add_argument("--out", default=str(DEFAULT_MANIFEST))
    p_disc.set_defaults(func=cmd_discover)

    p_disp = sub.add_parser("dispatch", help="Trigger Luxor Runners or Luxor CI benchmark runs")
    p_disp.add_argument("--lane", choices=["runners", "ci"], default="runners")
    p_disp.add_argument("--repo", default=DEFAULT_FORK_REPO)
    p_disp.add_argument("--ref", default="luxor-bench")
    p_disp.add_argument("--workflow", default=DEFAULT_WORKFLOW_FILE)
    p_disp.add_argument("--sha", help="Single 40-char commit SHA to replay")
    p_disp.add_argument("--manifest", default=str(DEFAULT_MANIFEST))
    p_disp.add_argument("--count", type=int, default=3)
    p_disp.add_argument("--runner", default="luxor-ubuntu-large-8c-16g")
    p_disp.add_argument("--cache-mode", choices=["warm", "cold"], default="warm")
    p_disp.add_argument("--webkit-smoke", choices=["match", "true", "false"], default="match")
    p_disp.add_argument("--label", default="")
    p_disp.add_argument("--repeat", type=int, default=1)
    p_disp.add_argument("--wait", action="store_true")
    p_disp.add_argument("--dry-run", action="store_true")
    p_disp.set_defaults(func=cmd_dispatch)

    p_rep = sub.add_parser("report", help="Generate Markdown comparison report (Depot vs. Luxor)")
    p_rep.add_argument("--repo", default=DEFAULT_FORK_REPO)
    p_rep.add_argument("--workflow", default=DEFAULT_WORKFLOW_FILE)
    p_rep.add_argument("--manifest", default=str(DEFAULT_MANIFEST))
    p_rep.add_argument("--runners-runs", help="Comma-separated GitHub Actions run IDs on eddiewang/OpenBot")
    p_rep.add_argument("--ci-runs", help="Comma-separated Luxor CI run IDs on eddiewang/OpenBot")
    p_rep.add_argument("--include-luxor-ci", action="store_true", help="Auto-discover completed Luxor CI runs via luxor CLI")
    p_rep.add_argument("--limit", type=int, default=20)
    p_rep.add_argument("--no-telemetry", action="store_true")
    p_rep.add_argument("--out", help="Optional Markdown file path to write report")
    p_rep.set_defaults(func=cmd_report)

    args = parser.parse_args()
    args.func(args)


if __name__ == "__main__":
    main()
