from __future__ import annotations

import re
from pathlib import Path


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
PROJECT_ID_YAML_KEY = re.compile(r"^(\s*)GCP_PROJECT_ID\s*:\s*(.*)$")


def _workflow_files() -> list[Path]:
    files = sorted(WORKFLOW_DIR.glob("*.yml")) + sorted(WORKFLOW_DIR.glob("*.yaml"))
    assert files, f"no workflow files found under {WORKFLOW_DIR}"
    return files


def _strip_yaml_quotes(value: str) -> str:
    value = value.strip()
    if len(value) >= 2 and value[0] == value[-1] and value[0] in ("'", '"'):
        return value[1:-1].strip()
    return value


def _iter_env_entries(text: str) -> list[tuple[str, str]]:
    """Extract GCP_PROJECT_ID YAML mappings (single-line and multiline) without PyYAML."""
    lines = text.splitlines()
    found: list[tuple[str, str]] = []
    idx = 0
    while idx < len(lines):
        line = lines[idx]
        stripped = line.lstrip()
        if stripped.startswith("#"):
            idx += 1
            continue
        match = PROJECT_ID_YAML_KEY.match(line)
        if not match:
            idx += 1
            continue
        key_indent = len(match.group(1))
        raw_val = match.group(2).strip()
        start_line = idx + 1
        if raw_val in ("", ">", ">-", "|", "|-"):
            parts: list[str] = []
            idx += 1
            while idx < len(lines):
                nxt = lines[idx]
                if not nxt.strip():
                    idx += 1
                    continue
                nxt_indent = len(nxt) - len(nxt.lstrip())
                if nxt_indent <= key_indent:
                    break
                parts.append(nxt.strip())
                idx += 1
            val = " ".join(parts)
        else:
            parts = [raw_val]
            idx += 1
            # Join continuation lines indented deeper than the key (e.g. multiline expressions)
            while idx < len(lines):
                nxt = lines[idx]
                if not nxt.strip() or nxt.lstrip().startswith("#"):
                    break
                nxt_indent = len(nxt) - len(nxt.lstrip())
                if nxt_indent <= key_indent:
                    break
                parts.append(nxt.strip())
                idx += 1
            val = " ".join(parts)
        found.append((f"line {start_line}", _strip_yaml_quotes(val)))
    return found


def test_publish_strategy_plugins_uses_repository_variable_fallback() -> None:
    entries = _iter_env_entries(TARGET_WORKFLOW.read_text(encoding="utf-8"))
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
        for loc, expr in _iter_env_entries(text):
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
