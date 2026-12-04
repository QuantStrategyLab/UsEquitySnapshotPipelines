from __future__ import annotations

import re
from pathlib import Path

import yaml


WORKFLOW_DIR = Path(".github/workflows")
TARGET_WORKFLOW = WORKFLOW_DIR / "publish-strategy-plugins.yml"
PROJECT_ID_EXPRESSION = "${{ secrets.GCP_PROJECT_ID || vars.GCP_PROJECT_ID }}"
ALLOWED_PROJECT_ID_EXPRESSION = re.compile(
    r"^\$\{\{\s*(?:secrets|vars|env|inputs)\.[A-Za-z0-9_.]+"
    r"(?:\s*\|\|\s*(?:secrets|vars|env|inputs)\.[A-Za-z0-9_.]+)*\s*\}\}$"
)
HARDCODED_CLOUD_FALLBACK = re.compile(
    r"\b(?:GCP_PROJECT_ID|GCP_WORKLOAD_IDENTITY[A-Z0-9_]*|GCS_[A-Z0-9_]*)\s*\|\|\s*['\"]",
    re.DOTALL,
)


def _workflow_files() -> list[Path]:
    files = sorted(WORKFLOW_DIR.glob("*.yml")) + sorted(WORKFLOW_DIR.glob("*.yaml"))
    assert files, f"no workflow files found under {WORKFLOW_DIR}"
    return files


def _iter_env_entries(node: object, path: str = "") -> list[tuple[str, str]]:
    found: list[tuple[str, str]] = []
    if isinstance(node, dict):
        for key, value in node.items():
            key_str = str(key)
            next_path = f"{path}.{key_str}" if path else key_str
            if key_str == "env" and isinstance(value, dict):
                for env_key, env_val in value.items():
                    if str(env_key) == "GCP_PROJECT_ID":
                        found.append((f"{next_path}.GCP_PROJECT_ID", str(env_val or "").strip()))
            else:
                found.extend(_iter_env_entries(value, next_path))
    elif isinstance(node, list):
        for idx, item in enumerate(node):
            found.extend(_iter_env_entries(item, f"{path}[{idx}]"))
    return found


def test_publish_strategy_plugins_uses_repository_variable_fallback() -> None:
    parsed = yaml.safe_load(TARGET_WORKFLOW.read_text(encoding="utf-8"))
    entries = _iter_env_entries(parsed)
    assert len(entries) >= 5
    bad = [loc for loc, expr in entries if expr != PROJECT_ID_EXPRESSION]
    assert not bad, (
        "publish-strategy-plugins.yml GCP_PROJECT_ID must use secrets/vars fallback at: "
        + ", ".join(bad)
    )


def test_publish_strategy_plugins_fails_closed_without_project_id() -> None:
    workflow = TARGET_WORKFLOW.read_text(encoding="utf-8")
    guard = 'if [ "${needed}" = "true" ] && [ -z "${GCP_PROJECT_ID:-}" ]; then'
    fail_closed_guard = re.compile(
        re.escape(guard) + r"\n\s+echo [^\n]+\n\s+exit 1\n"
    )

    assert workflow.count(guard) == 5
    assert len(fail_closed_guard.findall(workflow)) == 5


def test_workflows_have_no_hardcoded_cloud_fallback_literals() -> None:
    fallback_violations: list[str] = []
    project_id_violations: list[str] = []

    for path in _workflow_files():
        text = path.read_text(encoding="utf-8")
        if HARDCODED_CLOUD_FALLBACK.search(text):
            fallback_violations.append(path.name)
        parsed = yaml.safe_load(text)
        for loc, expr in _iter_env_entries(parsed):
            if HARDCODED_CLOUD_FALLBACK.search(expr):
                fallback_violations.append(f"{path.name}:{loc}")
            if not ALLOWED_PROJECT_ID_EXPRESSION.fullmatch(expr):
                project_id_violations.append(f"{path.name}:{loc}")

    assert not fallback_violations, (
        "hardcoded cloud fallback literal(s) must use secrets/vars indirection: "
        + ", ".join(sorted(set(fallback_violations)))
    )
    assert not project_id_violations, (
        "GCP_PROJECT_ID must reference secrets/vars/env/inputs expression only: "
        + ", ".join(sorted(set(project_id_violations)))
    )
