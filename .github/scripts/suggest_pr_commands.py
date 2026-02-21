#!/usr/bin/env python3
"""Suggest /rollout and /promote commands for a PR based on changed files."""

from __future__ import annotations

import os
import re
import subprocess
import sys
from pathlib import Path


def run(cmd: list[str], cwd: Path | None = None) -> str:
    proc = subprocess.run(cmd, capture_output=True, text=True, cwd=cwd)
    if proc.returncode != 0:
        sys.stderr.write(proc.stdout)
        sys.stderr.write(proc.stderr)
        raise SystemExit(f"Command failed: {' '.join(cmd)}")
    return proc.stdout


def run_ok(cmd: list[str], cwd: Path | None = None) -> bool:
    proc = subprocess.run(cmd, capture_output=True, text=True, cwd=cwd)
    return proc.returncode == 0


def rel_path(path: Path, root: Path) -> str:
    rel = path.relative_to(root).as_posix()
    return "." if rel == "." else rel


def is_under(file_path: str, bundle_rel: str) -> bool:
    if bundle_rel == ".":
        return True
    return file_path == bundle_rel or file_path.startswith(bundle_rel + "/")


def parse_job_keys(yaml_text: str) -> list[str]:
    keys: list[str] = []
    in_resources = False
    in_jobs = False
    resources_indent = -1
    jobs_indent = -1

    for raw in yaml_text.splitlines():
        line = raw.rstrip("\n")
        stripped = line.strip()
        if not stripped or stripped.startswith("#"):
            continue

        indent = len(line) - len(line.lstrip(" "))

        if in_jobs and indent <= jobs_indent:
            in_jobs = False
        if in_resources and indent <= resources_indent and stripped != "resources:":
            in_resources = False
            in_jobs = False

        if not in_resources and stripped == "resources:":
            in_resources = True
            resources_indent = indent
            continue

        if in_resources and not in_jobs and stripped == "jobs:" and indent > resources_indent:
            in_jobs = True
            jobs_indent = indent
            continue

        if in_jobs and indent == jobs_indent + 2:
            match = re.match(r"^([A-Za-z0-9_]+):\s*$", stripped)
            if match:
                keys.append(match.group(1))

    return keys


def main() -> None:
    repo = Path.cwd().resolve()
    base_ref = os.environ.get("BASE_REF", "main").strip() or "main"

    fetched = run_ok(["git", "fetch", "origin", base_ref, "--depth=1"], cwd=repo)
    if not fetched:
        has_remote_ref = run_ok(
            ["git", "show-ref", "--verify", f"refs/remotes/origin/{base_ref}"], cwd=repo
        )
        has_local_ref = run_ok(["git", "show-ref", "--verify", f"refs/heads/{base_ref}"], cwd=repo)
        if not (has_remote_ref or has_local_ref):
            raise SystemExit(
                f"Could not fetch origin/{base_ref} and no local ref exists for base branch '{base_ref}'."
            )
    changed_raw = run(["git", "diff", "--name-only", f"origin/{base_ref}...HEAD"], cwd=repo)
    changed_files = [line.strip() for line in changed_raw.splitlines() if line.strip()]

    bundle_dirs: list[Path] = []
    for p in repo.rglob("databricks.yml"):
        if ".git" in p.parts:
            continue
        bundle_dirs.append(p.parent.resolve())

    if not bundle_dirs:
        raise SystemExit("No databricks.yml found in repository")

    rel_bundles = sorted(rel_path(p, repo) for p in bundle_dirs)

    selected_bundle: str | None = None
    if len(rel_bundles) == 1:
        selected_bundle = rel_bundles[0]
    else:
        candidates: set[str] = set()
        for file_path in changed_files:
            matches = [b for b in rel_bundles if is_under(file_path, b)]
            if matches:
                candidates.add(max(matches, key=len))

        if len(candidates) == 1:
            selected_bundle = next(iter(candidates))

    resources: list[str] = []
    if selected_bundle is not None:
        bundle_dir = repo if selected_bundle == "." else repo / selected_bundle
        resources_dir = bundle_dir / "resources"
        if resources_dir.exists():
            for yml in sorted(resources_dir.glob("*.yml")):
                resources.extend(parse_job_keys(yml.read_text(encoding="utf-8")))

    dedup_resources = sorted(set(resources))

    if selected_bundle is None:
        bundle_arg = " bundle=<bundle_path>"
        bundle_hint = f"Ambiguous bundle. Options: {', '.join(rel_bundles)}"
    elif selected_bundle == ".":
        bundle_arg = ""
        bundle_hint = "."
    else:
        bundle_arg = f" bundle={selected_bundle}"
        bundle_hint = selected_bundle

    if len(dedup_resources) == 1:
        resource_arg = f" resource={dedup_resources[0]}"
        resource_hint = dedup_resources[0]
    elif len(dedup_resources) > 1:
        resource_arg = " resource=<" + "|".join(dedup_resources) + ">"
        resource_hint = ",".join(dedup_resources)
    else:
        resource_arg = " resource=<job_resource>"
        resource_hint = "unknown"

    rollout_cmd = f"/rollout target=dev{bundle_arg}{resource_arg}"
    promote_cmd = f"/promote target=dev{bundle_arg}{resource_arg}"

    output_path = os.environ.get("GITHUB_OUTPUT")
    if not output_path:
        raise SystemExit("GITHUB_OUTPUT is not set")

    with open(output_path, "a", encoding="utf-8") as fh:
        fh.write(f"bundle_hint={bundle_hint}\n")
        fh.write(f"resource_hint={resource_hint}\n")
        fh.write("rollout_cmd<<EOF\n")
        fh.write(rollout_cmd + "\n")
        fh.write("EOF\n")
        fh.write("promote_cmd<<EOF\n")
        fh.write(promote_cmd + "\n")
        fh.write("EOF\n")


if __name__ == "__main__":
    main()
