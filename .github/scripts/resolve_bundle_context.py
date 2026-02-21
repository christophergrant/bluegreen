#!/usr/bin/env python3
"""Resolve bundle/resource/job context for rollout/promote workflows.

Reads inputs from environment variables and writes resolved outputs to GITHUB_OUTPUT:
  - bundle
  - target
  - resource
  - job_id
  - signal_dir
  - deploy_mode
  - resolution_status
  - available_resources
"""

from __future__ import annotations

import json
import os
import re
import subprocess
import sys
from pathlib import Path


def run_cmd(cmd: list[str], cwd: Path | None = None) -> str:
    proc = subprocess.run(cmd, capture_output=True, text=True, cwd=cwd)
    if proc.returncode != 0:
        sys.stderr.write(proc.stdout)
        sys.stderr.write(proc.stderr)
        raise SystemExit(f"Command failed: {' '.join(cmd)}")
    return proc.stdout


def parse_bool(value: str | None, default: bool = False) -> bool:
    if value is None:
        return default
    return value.strip().lower() in {"1", "true", "yes", "on"}


def parse_job_id(value: object) -> str | None:
    if value is None:
        return None
    if isinstance(value, int):
        return str(value)
    if isinstance(value, str):
        match = re.search(r"/jobs/(\d+)\b", value)
        if match:
            return match.group(1)
        if value.isdigit():
            return value
    return None


def candidate_job_id(obj: object) -> str | None:
    if isinstance(obj, dict):
        for key in ("id", "job_id", "resource_id", "url", "workspace_url", "job_url"):
            cid = parse_job_id(obj.get(key))
            if cid:
                return cid
    return parse_job_id(obj)


def resolve_signal_dir(job: dict) -> str | None:
    return resolve_spark_conf_value(job, keys=("signal_directory",))


def resolve_deploy_mode(job: dict) -> str:
    mode = resolve_spark_conf_value(job, keys=("deploy.mode", "bluegreen.mode"))
    if not mode:
        return "unknown"
    mode = str(mode).strip()
    if mode in {"blue-green", "hot-restart"}:
        return mode
    return "unknown"


def resolve_spark_conf_value(job: dict, keys: tuple[str, ...]) -> str | None:
    settings = job.get("settings") or {}
    cluster_conf_by_key: dict[str, dict] = {}

    for cluster in settings.get("job_clusters") or []:
        key = cluster.get("job_cluster_key")
        conf = ((cluster.get("new_cluster") or {}).get("spark_conf") or {})
        if key and isinstance(conf, dict):
            cluster_conf_by_key[key] = conf

    for task in settings.get("tasks") or []:
        conf = ((task.get("new_cluster") or {}).get("spark_conf") or {})
        if isinstance(conf, dict):
            for conf_key in keys:
                value = conf.get(conf_key)
                if value:
                    return str(value)

        job_cluster_key = task.get("job_cluster_key")
        if job_cluster_key and job_cluster_key in cluster_conf_by_key:
            task_cluster_conf = cluster_conf_by_key[job_cluster_key]
            for conf_key in keys:
                value = task_cluster_conf.get(conf_key)
                if value:
                    return str(value)

    top_level_conf = ((settings.get("new_cluster") or {}).get("spark_conf") or {})
    if isinstance(top_level_conf, dict):
        for conf_key in keys:
            value = top_level_conf.get(conf_key)
            if value:
                return str(value)

    for conf in cluster_conf_by_key.values():
        for conf_key in keys:
            value = conf.get(conf_key)
            if value:
                return str(value)

    return None


def rel_path(path: Path, repo_root: Path) -> str:
    rel = path.relative_to(repo_root).as_posix()
    return "." if rel == "." else rel


def is_under(file_path: str, bundle_rel: str) -> bool:
    if bundle_rel == ".":
        return True
    return file_path == bundle_rel or file_path.startswith(bundle_rel + "/")


def write_outputs(
    *,
    bundle: str,
    target: str,
    resource: str,
    job_id: str,
    signal_dir: str,
    deploy_mode: str,
    resolution_status: str,
    available_resources: str,
) -> None:
    github_output = os.environ.get("GITHUB_OUTPUT")
    if not github_output:
        raise SystemExit("GITHUB_OUTPUT is not set")

    with open(github_output, "a", encoding="utf-8") as fh:
        fh.write(f"bundle={bundle}\n")
        fh.write(f"target={target}\n")
        fh.write(f"resource={resource}\n")
        fh.write(f"job_id={job_id}\n")
        fh.write(f"signal_dir={signal_dir}\n")
        fh.write(f"deploy_mode={deploy_mode}\n")
        fh.write(f"resolution_status={resolution_status}\n")
        fh.write(f"available_resources={available_resources}\n")


def main() -> None:
    repo_root = Path.cwd().resolve()

    target = os.environ.get("TARGET", "dev").strip() or "dev"
    bundle_override = os.environ.get("BUNDLE_OVERRIDE", "").strip().strip("/")
    resource_override = os.environ.get("RESOURCE_OVERRIDE", "").strip()
    job_id_override = os.environ.get("JOB_ID_OVERRIDE", "").strip()
    signal_dir_override = os.environ.get("SIGNAL_DIR_OVERRIDE", "").strip()
    merge_sha = os.environ.get("MERGE_COMMIT_SHA", "").strip()
    allow_single_bundle_fallback = parse_bool(
        os.environ.get("ALLOW_SINGLE_BUNDLE_FALLBACK"), default=True
    )
    allow_multi_resource_skip = parse_bool(
        os.environ.get("ALLOW_MULTI_RESOURCE_SKIP"), default=False
    )

    bundle_roots: list[Path] = []
    for root, dirs, files in os.walk(repo_root):
        if ".git" in dirs:
            dirs.remove(".git")
        if "databricks.yml" in files:
            bundle_roots.append(Path(root).resolve())

    if not bundle_roots:
        raise SystemExit("No databricks.yml found in repository; cannot resolve bundle.")

    rel_roots = sorted(rel_path(p, repo_root) for p in bundle_roots)

    if bundle_override:
        selected_bundle = bundle_override
        bundle_config = repo_root / selected_bundle / "databricks.yml"
        if not bundle_config.exists():
            raise SystemExit(
                f"Bundle override '{bundle_override}' is invalid; "
                f"expected {bundle_config.as_posix()} to exist."
            )
    else:
        changed_files: list[str] = []
        if merge_sha:
            out = run_cmd(["git", "show", "--pretty=format:", "--name-only", merge_sha])
            changed_files = [line.strip() for line in out.splitlines() if line.strip()]

        candidate_bundles: set[str] = set()
        for file_path in changed_files:
            matches = [root for root in rel_roots if is_under(file_path, root)]
            if matches:
                candidate_bundles.add(max(matches, key=len))

        if len(candidate_bundles) == 1:
            selected_bundle = next(iter(candidate_bundles))
        elif len(candidate_bundles) == 0:
            if len(rel_roots) == 1 and allow_single_bundle_fallback:
                selected_bundle = rel_roots[0]
            else:
                raise SystemExit(
                    "Could not infer bundle from changed files. "
                    f"Detected bundles: {', '.join(rel_roots)}. "
                    "Pass bundle=<path> explicitly."
                )
        else:
            raise SystemExit(
                "Changes touch multiple bundles: "
                f"{', '.join(sorted(candidate_bundles))}. "
                "Pass bundle=<path> explicitly."
            )

    bundle_dir = repo_root if selected_bundle == "." else repo_root / selected_bundle

    summary_raw = run_cmd(
        [
            "databricks",
            "bundle",
            "summary",
            "-t",
            target,
            "--force-pull",
            "-o",
            "json",
        ],
        cwd=bundle_dir,
    )
    summary = json.loads(summary_raw)

    resources = summary.get("resources") or {}
    jobs = resources.get("jobs") if isinstance(resources, dict) else None
    if not isinstance(jobs, dict) or not jobs:
        raise SystemExit(
            f"No jobs found in bundle summary for bundle '{selected_bundle}' target '{target}'."
        )
    available_resource_keys = sorted(jobs.keys())

    if resource_override:
        if resource_override not in jobs:
            raise SystemExit(
                "Requested resource not found in bundle summary: "
                f"'{resource_override}'. Available: {', '.join(available_resource_keys)}."
            )
        selected_resource = resource_override
    elif len(jobs) == 1:
        selected_resource = next(iter(jobs))
    elif job_id_override:
        selected_resource = ""
    elif allow_multi_resource_skip:
        available = ",".join(available_resource_keys)
        print(
            "Bundle has multiple job resources and no explicit selection; "
            "marking resolution as ambiguous for caller to handle."
        )
        write_outputs(
            bundle=selected_bundle,
            target=target,
            resource="",
            job_id="",
            signal_dir="",
            deploy_mode="unknown",
            resolution_status="ambiguous_resource",
            available_resources=available,
        )
        return
    else:
        raise SystemExit(
            "Bundle has multiple job resources; pass resource=<job_key> or job_id=<id>. "
            f"Available: {', '.join(available_resource_keys)}."
        )

    if job_id_override:
        job_id = job_id_override
        if not selected_resource:
            for key, value in jobs.items():
                if candidate_job_id(value) == job_id:
                    selected_resource = key
                    break
            if not selected_resource:
                selected_resource = "manual-job-id"
    else:
        job_id = candidate_job_id(jobs.get(selected_resource))
        if not job_id:
            raise SystemExit(
                f"Could not resolve job_id for resource '{selected_resource}' from bundle summary."
            )

    job: dict = {}
    if signal_dir_override:
        signal_dir = signal_dir_override
        try:
            job_raw = run_cmd(["databricks", "jobs", "get", str(job_id), "-o", "json"])
            job = json.loads(job_raw)
        except SystemExit:
            job = {}
        except Exception:
            job = {}
    else:
        job_raw = run_cmd(["databricks", "jobs", "get", str(job_id), "-o", "json"])
        job = json.loads(job_raw)
        signal_dir = resolve_signal_dir(job)
        if not signal_dir:
            raise SystemExit(
                "Could not resolve signal_directory from deployed job settings. "
                "Pass signal_dir=/Volumes/... explicitly."
            )
    deploy_mode = resolve_deploy_mode(job) if job else "unknown"

    print(
        f"Resolved bundle={selected_bundle} target={target} "
        f"resource={selected_resource} job_id={job_id}"
    )
    print(f"Resolved signal_directory={signal_dir}")
    print(f"Resolved deploy_mode={deploy_mode}")

    write_outputs(
        bundle=selected_bundle,
        target=target,
        resource=selected_resource,
        job_id=job_id,
        signal_dir=signal_dir,
        deploy_mode=deploy_mode,
        resolution_status="resolved",
        available_resources=",".join(available_resource_keys),
    )


if __name__ == "__main__":
    main()
