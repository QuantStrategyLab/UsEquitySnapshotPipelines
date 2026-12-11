from __future__ import annotations

from pathlib import Path


WORKFLOW = Path(".github/workflows/daily-research-schedule-watchdog.yml")


def test_watchdog_is_read_only_scheduled_and_cannot_trigger_research() -> None:
    workflow = WORKFLOW.read_text(encoding="utf-8")

    assert "cron: '20 11 * * 2-6'" in workflow
    assert "default six-hour Actions job window" in workflow
    assert "workflow_dispatch:" not in workflow
    assert "actions: read" in workflow
    assert "contents: read" in workflow
    assert "id-token: write" not in workflow
    assert "gh api" in workflow
    assert "soxl-v7-nonlive-forward-observation.yml" in workflow
    assert "tqqq-v9-free-ohlcv-assurance-calibration.yml" in workflow
    assert "daily-research-schedule-watchdog.yml/runs?event=schedule" in workflow
    assert "watchdog_expected_date" in workflow
    assert "Install locked runtime" in workflow
    assert "uv sync --locked --no-dev --no-editable --python 3.11" in workflow
    assert "uv run --no-sync python scripts/check_daily_research_schedule_watchdog.py" in workflow
    assert "check_daily_research_schedule_watchdog.py" in workflow
    assert "workflow run" not in workflow.lower()
    assert "ALPACA_API" not in workflow
    assert "gcloud" not in workflow.lower()
    assert "broker" not in workflow.lower()


def test_watchdog_workflow_slot_anchor_matches_cron_and_python_constant() -> None:
    import subprocess
    from us_equity_snapshot_pipelines.lifecycle.daily_research_schedule_watchdog import (
        WATCHDOG_SLOT_START_UTC_MINUTES,
    )

    workflow = WORKFLOW.read_text(encoding="utf-8")
    hours, minutes = divmod(WATCHDOG_SLOT_START_UTC_MINUTES, 60)
    assert f"cron: '{minutes} {hours} * * 2-6'" in workflow
    assert f"{hours} hours {minutes} minutes ago" in workflow
    assert "slot_date()" in workflow
    assert '--expected-utc-date "$expected_date"' in workflow

    recovery = Path(".github/workflows/tqqq-p3-replay-recovery.yml").read_text(encoding="utf-8")
    assert 'grep -q "matched no objects" "$metadata_root/ls.err"' in recovery
    assert ': > "$all_objects"' in recovery

    # Exercise both empty-prefix and non-empty-error paths of the shell guard
    empty_run = subprocess.run(
        [
            "bash",
            "-c",
            (
                'set -euo pipefail; d=$(mktemp -d); trap "rm -rf $d" EXIT; '
                'gcloud() { echo "ERROR: (gcloud.storage.ls) One or more URLs matched no objects." >&2; return 1; }; '
                'set +e; exec 3>&2 2> "$d/ls.err"; gcloud storage ls > "$d/all"; ls_status=$?; exec 2>&3 3>&-; set -e; '
                'if [ "$ls_status" -ne 0 ]; then '
                '  if grep -q "matched no objects" "$d/ls.err"; then : > "$d/all"; else exit 1; fi; '
                'fi; test ! -s "$d/all"'
            ),
        ],
        check=False,
    )
    assert empty_run.returncode == 0

    err_run = subprocess.run(
        [
            "bash",
            "-c",
            (
                'set -euo pipefail; d=$(mktemp -d); trap "rm -rf $d" EXIT; '
                'gcloud() { echo "ERROR: (gcloud.storage.ls) Permission denied" >&2; return 1; }; '
                'set +e; exec 3>&2 2> "$d/ls.err"; gcloud storage ls > "$d/all"; ls_status=$?; exec 2>&3 3>&-; set -e; '
                'if [ "$ls_status" -ne 0 ]; then '
                '  if grep -q "matched no objects" "$d/ls.err"; then : > "$d/all"; else exit 1; fi; '
                'fi'
            ),
        ],
        check=False,
    )
    assert err_run.returncode == 1
