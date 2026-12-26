"""Run the manual intraday access probe and publish aggregate statistics only."""

from __future__ import annotations

import json
import os
import sys
from datetime import UTC, date, datetime, time
from itertools import groupby
from pathlib import Path
from statistics import median

# The top-level package imports research dependencies absent on the runner.
ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src" / "us_equity_snapshot_pipelines"))
from market_data.alpaca import NEW_YORK, QUOTE_WINDOW_SECONDS, SESSION_MINUTES, Alpaca, ReadError

CONFIG = ROOT / "config/market-data/intraday-us.json"
SUMMARY = Path("intraday-summary.json")


def _check_profile(config: dict) -> None:
    expected = {
        "schema_version": "qsl.market_data_config.v1",
        "purpose": "research",
        "market_timezone": NEW_YORK.key,
        "session_scope": "regular",
    }
    if any(config[key] != value for key, value in expected.items()):
        raise ReadError("INVALID_CONFIG")
    if config["validation"]["max_age_seconds"] != QUOTE_WINDOW_SECONDS:
        raise ReadError("INVALID_CONFIG")


def _schedule(config: dict):
    _check_profile(config)
    symbols = config["instrument_ids"]
    days = [date.fromisoformat(d) for d in config["validation"]["expected_sessions"]]
    times = [time.fromisoformat(t) for t in config["quote_times"]]
    windows = [list(group) for _, group in groupby(days, key=lambda day: day.year)]
    if len(symbols) != 6 or len(set(symbols)) != 6 or [len(window) for window in windows] != [3, 3, 3]:
        raise ReadError("INVALID_CONFIG")
    if days != sorted(set(days)) or len(times) != 3 or times != sorted(set(times)):
        raise ReadError("INVALID_CONFIG")
    if not all(time(9, 30) <= t < time(16) for t in times):
        raise ReadError("INVALID_CONFIG")
    return symbols, windows, times


def _probe_window(reader: Alpaca, symbol: str, days: list[date], times: list[time], record: dict):
    counts, spreads, ages = [], [], []
    checked = 0
    try:
        for day in days:
            counts.append(len(reader.minute_bars(symbol, day)))
            for clock in times:
                quote = reader.last_quote(symbol, datetime.combine(day, clock, NEW_YORK))
                checked += 1
                if quote is not None:
                    spread = quote.ask - quote.bid
                    mid = quote.bid + spread / 2
                    spreads.append(spread / mid * 10_000)
                    ages.append(quote.age_seconds)
    finally:
        # A failed request is neither an empty session nor a missing quote.
        record.update(
            days_checked=len(counts),
            days_with_bars=sum(count > 0 for count in counts),
            min_bar_count=min(counts, default=None),
            max_bar_count=max(counts, default=None),
            missing_minutes=sum(SESSION_MINUTES - count for count in counts),
            expected_quotes=len(days) * len(times),
            quotes_checked=checked,
            valid_quotes=len(spreads),
            median_spread_bps=round(median(spreads), 6) if spreads else None,
            max_spread_bps=round(max(spreads), 6) if spreads else None,
            median_quote_age_seconds=median(ages) if ages else None,
        )


def probe(env) -> dict:
    result = {"status": "error", "results": []}
    reader = None
    try:
        config = json.loads(CONFIG.read_text(encoding="utf-8"))
        symbols, windows, times = _schedule(config)
        reader = Alpaca(config, env)
        for symbol in symbols:
            for days in windows:
                record = {"symbol": symbol, "year": days[0].year}
                result["results"].append(record)
                _probe_window(reader, symbol, days, times, record)
        result["status"] = "ok"
    except ReadError as exc:
        result["error_code"] = str(exc)
    except Exception:
        # Never forward arbitrary exceptions, even from the HTTP stack.
        result["error_code"] = "PROBE_ERROR" if reader else "INVALID_CONFIG"
    result["request_count"] = reader.request_count if reader else 0
    result["observed_at"] = datetime.now(UTC).isoformat()
    return result


def main() -> int:
    if (
        os.getenv("GITHUB_ACTIONS") != "true"
        or os.getenv("RUNNER_OS") != "Linux"
        or os.getenv("GITHUB_REF") != "refs/heads/main"
    ):
        raise SystemExit("CLOUD_ONLY")
    if sys.argv[1:] != ["--mode", "probe"]:
        raise SystemExit("INVALID_MODE")
    result = probe(os.environ)
    SUMMARY.write_text(json.dumps(result, indent=2, allow_nan=False) + "\n", encoding="utf-8")
    return 0 if result["status"] == "ok" else 1


if __name__ == "__main__":
    raise SystemExit(main())
