#!/usr/bin/env python3
"""Resolve touched Databricks bundle directories for commit-scoped deploys.

Outputs (to GITHUB_OUTPUT):
  - resolution_status: resolved | no_touched_bundle
  - bundles_csv: comma-separated bundle paths ('.' for repo root bundle)
"""

from __future__ import annotations

import os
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


def rel_path(path: Path, repo_root: Path) -> str:
    rel = path.relative_to(repo_root).as_posix()
    return "." if rel == "." else rel


def is_under(file_path: str, bundle_rel: str) -> bool:
    if bundle_rel == ".":
        return True
    return file_path == bundle_rel or file_path.startswith(bundle_rel + "/")


def write_outputs(*, resolution_status: str, bundles_csv: str) -> None:
    github_output = os.environ.get("GITHUB_OUTPUT")
    if not github_output:
        raise SystemExit("GITHUB_OUTPUT is not set")
    with open(github_output, "a", encoding="utf-8") as fh:
        fh.write(f"resolution_status={resolution_status}\n")
        fh.write(f"bundles_csv={bundles_csv}\n")


def main() -> None:
    repo_root = Path.cwd().resolve()
    commit_sha = os.environ.get("MERGE_COMMIT_SHA", "").strip()
    if not commit_sha:
        raise SystemExit("MERGE_COMMIT_SHA is required")

    bundle_roots: list[Path] = []
    for root, dirs, files in os.walk(repo_root):
        if ".git" in dirs:
            dirs.remove(".git")
        if "databricks.yml" in files:
            bundle_roots.append(Path(root).resolve())

    if not bundle_roots:
        raise SystemExit("No databricks.yml found in repository; cannot resolve bundles.")

    rel_roots = sorted(rel_path(p, repo_root) for p in bundle_roots)

    changed_raw = run_cmd(
        ["git", "show", "--pretty=format:", "--name-only", commit_sha],
        cwd=repo_root,
    )
    changed_files = [line.strip() for line in changed_raw.splitlines() if line.strip()]

    candidates: set[str] = set()
    for file_path in changed_files:
        matches = [root for root in rel_roots if is_under(file_path, root)]
        if matches:
            candidates.add(max(matches, key=len))

    if not candidates:
        write_outputs(resolution_status="no_touched_bundle", bundles_csv="")
        print("No touched bundle paths inferred from commit diff.")
        return

    bundles = sorted(candidates)
    bundles_csv = ",".join(bundles)
    write_outputs(resolution_status="resolved", bundles_csv=bundles_csv)
    print(f"Touched bundles: {bundles_csv}")


if __name__ == "__main__":
    main()
