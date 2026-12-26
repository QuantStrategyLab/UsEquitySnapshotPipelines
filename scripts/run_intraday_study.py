"""Run the manual intraday access probe or quoted-fill study and publish aggregate statistics only."""

from __future__ import annotations

import json
import os
import sys
from collections import Counter, defaultdict
from datetime import UTC, date, datetime, time, timedelta
from itertools import groupby
from math import prod, sqrt
from pathlib import Path
from statistics import fmean, median, stdev
from typing import NamedTuple

# The top-level package imports research dependencies absent on the runner.
ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src" / "us_equity_snapshot_pipelines"))
sys.path.insert(0, str(ROOT / "src" / "us_equity_snapshot_pipelines" / "research"))
from market_data.alpaca import NEW_YORK, QUOTE_WINDOW_SECONDS, SESSION_MINUTES, Alpaca, Quote, ReadError
from intraday_noise_area import FLAT, evaluate, session

CONFIG = ROOT / "config/market-data/intraday-us.json"
SUMMARY = Path("intraday-summary.json")
START = date(2016, 1, 4)
PAIRS = {"QQQ": {1: "TQQQ", -1: "SQQQ"}, "SOXX": {1: "SOXL", -1: "SOXS"}}
SALE_FEE = 0.00003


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


class Position(NamedTuple):
    direction: int
    symbol: str
    instant: datetime
    quote: Quote


class Trade(NamedTuple):
    position: Position
    bid: float
    exit_quote: Quote | None

    def factor(self, extra=0.0):
        return self.bid * (1 - SALE_FEE - extra) / (self.position.quote.ask * (1 + extra))


def _sell(reader, position, instant, final, delay, counts, pending):
    quote = reader.last_quote(position.symbol, instant)
    if quote is not None:
        return Trade(position, quote.bid, quote)
    if not pending:
        counts["late_exits"] += 1
    if not final:
        return None
    clocks = [time(16)] if delay == 60 else [time(15, 59, 5), time(16)]
    for clock in clocks:
        quote = reader.last_quote(position.symbol, datetime.combine(instant.date(), clock, NEW_YORK))
        if quote is not None:
            return Trade(position, quote.bid, quote)
    bid = reader.last_usable_bid(position.symbol, position.instant, position.quote)
    counts["penalized_exits"] += 1
    return Trade(position, (bid or position.quote.ask) * 0.99, None)


def fills(reader, pair, day, targets, delay, counts):
    trades = []
    position = None
    pending = False
    for clock, target in targets:
        instant = datetime.combine(day, clock, NEW_YORK) + timedelta(seconds=delay)
        if position is not None:
            if not pending and position.direction == target:
                continue
            trade = _sell(reader, position, instant, clock == FLAT, delay, counts, pending)
            if trade is None:
                pending = True
                continue
            trades.append(trade)
            if position.direction == target:
                target = 0
            position, pending = None, False
        if target:
            symbol = pair[target]
            quote = reader.last_quote(symbol, instant)
            if quote is None:
                counts["skipped_entries"] += 1
            else:
                position = Position(target, symbol, instant, quote)
    return trades


def statistics_by_year(returns):
    """Aggregate in chronological order, withholding single-session years."""
    equity = peak = 1.0
    drawdown = 0.0
    years = {}
    counts = Counter()
    for day, change in returns.items():
        equity *= 1 + change
        peak = max(peak, equity)
        drawdown = min(drawdown, equity / peak - 1)
        years[day.year] = years.get(day.year, 1.0) * (1 + change)
        counts[day.year] += 1
    n = len(returns)
    sigma = stdev(returns.values()) if n > 1 else 0
    ratio = fmean(returns.values()) / sigma if sigma else 0
    return {
        "sessions": n,
        "cagr": equity ** (252 / n) - 1 if n > 1 else None,
        "sharpe": ratio * sqrt(252),
        "t": ratio * sqrt(n),
        "drawdown": drawdown if n > 1 else None,
        "years": {y: value - 1 for y, value in years.items() if counts[y] > 1},
    }


def pass_table(metrics, full_years, penalties):
    base = metrics["base"]
    positive = sum(base["years"].get(y, 0) > 0 for y in full_years)
    criteria = {
        "base_sharpe": base["sharpe"] >= 0.8,
        "base_t": base["t"] >= 2.5,
        "slow_cagr": (metrics["slow"]["cagr"] or 0) > 0,
        "extra_1bp_cagr": (metrics["extra_1bp"]["cagr"] or 0) > 0,
        "recent_sharpe": metrics["since_2024_06"]["sharpe"] >= 0.5,
        "without_best_10_cagr": (metrics["without_best_10"]["cagr"] or 0) > 0,
        "drawdown": base["drawdown"] is not None and base["drawdown"] > -0.35,
        "positive_years": bool(full_years) and positive / len(full_years) >= 0.7,
    }
    verdict = "PASS" if all(criteria.values()) else "FAIL"
    return {
        "criteria": criteria,
        "full_years": list(full_years),
        "positive_full_years": positive,
        "verdict": "INVALID" if penalties > 5 else verdict,
    }


def _record_base(trades, spreads, counts, day):
    for trade in trades:
        symbol = trade.position.symbol
        counts[symbol] += 1
        for quote in (trade.position.quote, trade.exit_quote):
            if quote is not None:
                spreads[symbol][day.year].append(10_000 * (quote.ask - quote.bid) / (quote.ask + quote.bid))


def _returns(series, day, underlying, base, slow):
    change = prod(t.factor() for t in base) - 1
    series["base"][day] = change
    series["slow"][day] = prod(t.factor() for t in slow) - 1
    series["extra_1bp"][day] = prod(t.factor(0.0001) for t in base) - 1
    for direction, name in ((1, "long"), (-1, "short")):
        series[name][day] = prod(t.factor() for t in base if t.position.direction == direction) - 1
    series["mix_80_signal_20_strategy"][day] = 0.8 * underlying + 0.2 * change


def _report(series, spreads, counts, coverage, cutoff):
    base = series["base"]
    if len(base) < 2:
        raise ReadError("INSUFFICIENT_SESSIONS")
    series["since_2024_06"] = {day: r for day, r in base.items() if day >= date(2024, 6, 1)}
    best = set(sorted(base, key=base.get, reverse=True)[:10])
    series["without_best_10"] = {day: r for day, r in base.items() if day not in best}
    metrics = {name: statistics_by_year(values) for name, values in series.items()}
    # Warm-up truncates the first year. A December 31 cutoff includes that year.
    stop = min(max(base).year + 1, (cutoff + timedelta(days=1)).year)
    full_years = range(min(base).year + 1, stop)
    table = pass_table(metrics, full_years, coverage["base"]["penalized_exits"])
    return {
        **table,
        "statistics": metrics,
        "trades": sum(counts.values()),
        "trades_by_etf": counts,
        "mean_half_spread_bps": {
            symbol: {year: fmean(sides) for year, sides in years.items()} for symbol, years in spreads.items()
        },
    }


def _coverage():
    def counters():
        return dict(skipped_entries=0, late_exits=0, penalized_exits=0)

    return dict(
        sessions_read=0,
        used=0,
        dropped=0,
        missing_open=0,
        incomplete_qqq=0,
        warmup=0,
        base=counters(),
        slow=counters(),
    )


def _run_pair(reader, signal, sessions, calendar, coverage, cutoff):
    pair = PAIRS[signal]
    series = defaultdict(dict)
    spreads = {symbol: defaultdict(list) for symbol in pair.values()}
    counts = dict.fromkeys(pair.values(), 0)
    for year, group in groupby(evaluate(sessions, calendar), key=lambda row: row[0].year):
        used = 0
        for day, category, targets, underlying in group:
            if not targets:
                coverage[category] += 1
                coverage["dropped"] += int(category != "warmup")
                continue
            base = fills(reader, pair, day, targets, 5, coverage["base"])
            slow = fills(reader, pair, day, targets, 60, coverage["slow"])
            _record_base(base, spreads, counts, day)
            _returns(series, day, underlying, base, slow)
            coverage["used"] += 1
            used += 1
        print(f"{signal} {year} sessions={used} requests={reader.request_count}", flush=True)
    return _report(series, spreads, counts, coverage, cutoff)


def study(env):
    cutoff = datetime.now(NEW_YORK).date() - timedelta(days=2)
    result = {"status": "error", "start": START.isoformat(), "cutoff": cutoff.isoformat(), "coverage": {}}
    reader = None
    try:
        config = json.loads(CONFIG.read_text(encoding="utf-8"))
        _check_profile(config)
        reader = Alpaca(config, env, study=True)
        # Read all bars first, so bad bar data stops the run before the long quote phase.
        loaded = {}
        end = cutoff
        for signal in PAIRS:
            coverage = result["coverage"][signal] = _coverage()
            loaded[signal] = {}
            for day, bars in reader.bar_sessions(signal, START, end, adjustment="split"):
                loaded[signal][day] = session(bars)
                coverage["sessions_read"] += 1
            if signal == "QQQ":
                end = max((day for day, item in loaded[signal].items() if item.full), default=None)
                if end is None:
                    raise ReadError("NO_FULL_SESSION")
                result["end"] = end.isoformat()
                loaded[signal] = {day: item for day, item in loaded[signal].items() if day <= end}
                calendar = {day: item.full for day, item in loaded[signal].items()}
        reports = {
            signal: _run_pair(reader, signal, sessions, calendar, result["coverage"][signal], cutoff)
            for signal, sessions in loaded.items()
        }
        json.dumps(reports, allow_nan=False)
        result.update(status="ok", results=reports)
    except ReadError as exc:
        result["error_code"] = str(exc)
    except Exception:
        result["error_code"] = "STUDY_ERROR" if reader else "INVALID_CONFIG"
    result["request_count"] = reader.request_count if reader else 0
    result["retry_count"] = reader.retry_count if reader else 0
    return result


def main() -> int:
    if (
        os.getenv("GITHUB_ACTIONS") != "true"
        or os.getenv("RUNNER_OS") != "Linux"
        or os.getenv("GITHUB_REF") != "refs/heads/main"
    ):
        raise SystemExit("CLOUD_ONLY")
    if sys.argv[1:] == ["--mode", "study"]:
        result = study(os.environ)
    elif sys.argv[1:] == ["--mode", "probe"]:
        result = probe(os.environ)
    else:
        raise SystemExit("INVALID_MODE")
    SUMMARY.write_text(json.dumps(result, indent=2, allow_nan=False) + "\n", encoding="utf-8")
    return 0 if result["status"] == "ok" else 1


if __name__ == "__main__":
    raise SystemExit(main())
