from __future__ import annotations

import importlib.util
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]


def _load_module(relative_path: str, module_name: str):
    path = REPO_ROOT / relative_path
    spec = importlib.util.spec_from_file_location(module_name, path)
    assert spec is not None
    assert spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


resolve_bundle_context = _load_module(
    ".github/scripts/resolve_bundle_context.py",
    "resolve_bundle_context",
)
suggest_pr_commands = _load_module(
    ".github/scripts/suggest_pr_commands.py",
    "suggest_pr_commands",
)


def test_resolve_deploy_mode_prefers_deploy_mode_key() -> None:
    job = {
        "settings": {
            "tasks": [
                {
                    "new_cluster": {
                        "spark_conf": {
                            "deploy.mode": "hot-restart",
                            "bluegreen.mode": "blue-green",
                        }
                    }
                }
            ]
        }
    }
    assert resolve_bundle_context.resolve_deploy_mode(job) == "hot-restart"


def test_resolve_deploy_mode_falls_back_to_bluegreen_mode() -> None:
    job = {
        "settings": {
            "job_clusters": [
                {
                    "job_cluster_key": "shared",
                    "new_cluster": {"spark_conf": {"bluegreen.mode": "blue-green"}},
                }
            ],
            "tasks": [{"job_cluster_key": "shared"}],
        }
    }
    assert resolve_bundle_context.resolve_deploy_mode(job) == "blue-green"


def test_resolve_deploy_mode_returns_unknown_for_invalid_mode() -> None:
    job = {
        "settings": {
            "tasks": [{"new_cluster": {"spark_conf": {"deploy.mode": "canary"}}}],
        }
    }
    assert resolve_bundle_context.resolve_deploy_mode(job) == "unknown"


def test_parse_dev_deploy_mode_reads_targets_dev_variables() -> None:
    config = """
targets:
  dev:
    variables:
      deploy_mode: hot-restart
"""
    assert suggest_pr_commands.parse_dev_deploy_mode(config) == "hot-restart"


def test_parse_dev_deploy_mode_supports_legacy_key() -> None:
    config = """
targets:
  dev:
    variables:
      bluegreen_mode: blue-green
"""
    assert suggest_pr_commands.parse_dev_deploy_mode(config) == "blue-green"


def test_parse_variable_default_reads_deploy_mode_default() -> None:
    config = """
variables:
  deploy_mode:
    description: deployment mode
    default: hot-restart
"""
    assert suggest_pr_commands.parse_variable_default(config, "deploy_mode") == "hot-restart"


def test_parse_job_keys_reads_all_job_resource_keys() -> None:
    resources = """
resources:
  jobs:
    rtm_streaming:
      name: RTM
    houses_streaming:
      name: Houses
"""
    assert suggest_pr_commands.parse_job_keys(resources) == [
        "rtm_streaming",
        "houses_streaming",
    ]
