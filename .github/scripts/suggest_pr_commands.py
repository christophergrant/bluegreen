#!/usr/bin/env python3
"""Suggest /rollout and mode-aware /promote commands for a PR."""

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


def parse_dev_deploy_mode(yaml_text: str) -> str | None:
    in_targets = False
    in_dev = False
    in_variables = False
    targets_indent = -1
    dev_indent = -1
    vars_indent = -1

    for raw in yaml_text.splitlines():
        line = raw.rstrip("\n")
        stripped = line.strip()
        if not stripped or stripped.startswith("#"):
            continue

        indent = len(line) - len(line.lstrip(" "))

        if in_variables and indent <= vars_indent and stripped != "variables:":
            in_variables = False
        if in_dev and indent <= dev_indent and stripped != "dev:":
            in_dev = False
            in_variables = False
        if in_targets and indent <= targets_indent and stripped != "targets:":
            in_targets = False
            in_dev = False
            in_variables = False

        if not in_targets and stripped == "targets:":
            in_targets = True
            targets_indent = indent
            continue

        if in_targets and not in_dev and stripped == "dev:" and indent == targets_indent + 2:
            in_dev = True
            dev_indent = indent
            continue

        if in_dev and not in_variables and stripped == "variables:" and indent > dev_indent:
            in_variables = True
            vars_indent = indent
            continue

        if in_variables and indent == vars_indent + 2:
            for key in ("deploy_mode", "bluegreen_mode"):
                match = re.match(rf"^{key}:\s*([A-Za-z0-9_-]+)\s*$", stripped)
                if match:
                    return match.group(1)

    return None


def parse_variable_default(yaml_text: str, var_name: str) -> str | None:
    in_variables = False
    in_var = False
    variables_indent = -1
    var_indent = -1

    for raw in yaml_text.splitlines():
        line = raw.rstrip("\n")
        stripped = line.strip()
        if not stripped or stripped.startswith("#"):
            continue

        indent = len(line) - len(line.lstrip(" "))

        if in_var and indent <= var_indent and stripped != f"{var_name}:":
            in_var = False
        if in_variables and indent <= variables_indent and stripped != "variables:":
            in_variables = False
            in_var = False

        if not in_variables and stripped == "variables:":
            in_variables = True
            variables_indent = indent
            continue

        if (
            in_variables
            and not in_var
            and stripped == f"{var_name}:"
            and indent == variables_indent + 2
        ):
            in_var = True
            var_indent = indent
            continue

        if in_var and indent == var_indent + 2 and stripped.startswith("default:"):
            value = stripped.split(":", 1)[1].strip().strip("'\"")
            return value or None

    return None


def to_markdown_commands(commands: list[str]) -> str:
    return "\n".join(f"- `{cmd}`" for cmd in commands)


def write_multiline_output(fh, key: str, value: str) -> None:
    fh.write(f"{key}<<EOF\n")
    fh.write(value.rstrip("\n") + "\n")
    fh.write("EOF\n")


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
            msg = (
                f"Could not fetch origin/{base_ref} and no local ref exists "
                f"for base branch '{base_ref}'."
            )
            raise SystemExit(
                msg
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
    deploy_mode_hint = "unknown"
    if selected_bundle is not None:
        bundle_dir = repo if selected_bundle == "." else repo / selected_bundle
        config_path = bundle_dir / "databricks.yml"
        if config_path.exists():
            config_text = config_path.read_text(encoding="utf-8")
            deploy_mode_hint = (
                parse_dev_deploy_mode(config_text)
                or parse_variable_default(config_text, "deploy_mode")
                or parse_variable_default(config_text, "bluegreen_mode")
                or "unknown"
            )
        if deploy_mode_hint not in {"blue-green", "hot-restart"}:
            deploy_mode_hint = "unknown"

        resources_dir = bundle_dir / "resources"
        if resources_dir.exists():
            for yml in sorted(resources_dir.glob("*.yml")):
                resources.extend(parse_job_keys(yml.read_text(encoding="utf-8")))

    dedup_resources = sorted(set(resources))

    if selected_bundle is None:
        resolution_status = "ambiguous_bundle"
        bundle_arg = " bundle=<bundle_path>"
        bundle_hint = f"Ambiguous bundle. Options: {', '.join(rel_bundles)}"
    elif selected_bundle == ".":
        bundle_arg = ""
        bundle_hint = "."
    else:
        bundle_arg = f" bundle={selected_bundle}"
        bundle_hint = selected_bundle

    rollout_cmds: list[str]
    promote_cmds: list[str]

    if len(dedup_resources) == 1:
        resolution_status = "resolved"
        resource_arg = f" resource={dedup_resources[0]}"
        resource_hint = dedup_resources[0]
        rollout_cmds = [f"/rollout target=dev{bundle_arg}{resource_arg}"]
        promote_cmds = [] if deploy_mode_hint == "hot-restart" else [
            f"/promote target=dev{bundle_arg}{resource_arg}"
        ]
    elif len(dedup_resources) > 1:
        resolution_status = "ambiguous_resource"
        resource_hint = ",".join(dedup_resources)
        rollout_cmds = [f"/rollout target=dev{bundle_arg} resource={r}" for r in dedup_resources]
        promote_cmds = (
            []
            if deploy_mode_hint == "hot-restart"
            else [f"/promote target=dev{bundle_arg} resource={r}" for r in dedup_resources]
        )
    else:
        resolution_status = "resource_unknown"
        resource_hint = "unknown"
        rollout_cmds = [f"/rollout target=dev{bundle_arg} resource=<job_resource>"]
        promote_cmds = (
            []
            if deploy_mode_hint == "hot-restart"
            else [f"/promote target=dev{bundle_arg} resource=<job_resource>"]
        )

    if selected_bundle is None:
        resolution_status = "ambiguous_bundle"

    rollout_cmd = rollout_cmds[0]
    promote_cmd = promote_cmds[0] if promote_cmds else ""
    promote_required = "false" if deploy_mode_hint == "hot-restart" else "true"
    promote_commands_md = to_markdown_commands(promote_cmds) if promote_cmds else ""

    output_path = os.environ.get("GITHUB_OUTPUT")
    if not output_path:
        raise SystemExit("GITHUB_OUTPUT is not set")

    with open(output_path, "a", encoding="utf-8") as fh:
        fh.write(f"resolution_status={resolution_status}\n")
        fh.write(f"bundle_hint={bundle_hint}\n")
        fh.write(f"resource_hint={resource_hint}\n")
        fh.write(f"deploy_mode_hint={deploy_mode_hint}\n")
        fh.write(f"promote_required={promote_required}\n")
        write_multiline_output(fh, "rollout_cmd", rollout_cmd)
        write_multiline_output(fh, "promote_cmd", promote_cmd)
        write_multiline_output(fh, "rollout_commands_md", to_markdown_commands(rollout_cmds))
        write_multiline_output(fh, "promote_commands_md", promote_commands_md)


if __name__ == "__main__":
    main()
