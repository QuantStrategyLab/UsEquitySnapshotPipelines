"""Synthetic execution, performance and pass-table checks."""

from datetime import date, time
from math import sqrt
from types import SimpleNamespace

import pytest

from scripts import run_intraday_study as study


DAY = date(2025, 3, 12)
ENTRY = (time(10), 1)
FLAT = (time(15, 58), 0)
BOOK = study.Quote(99, 101, 0)


def execute(targets, quotes, delay=5, fallback=None):
    requests = []
    replies = iter(quotes)

    def get(symbol, instant):
        requests.append((symbol, instant.time()))
        return next(replies)

    def last_bid(symbol, instant, entry):
        requests.append((symbol, "fallback"))
        assert instant.date() == DAY and entry == BOOK
        return fallback

    reader = SimpleNamespace(last_quote=get, last_usable_bid=last_bid)
    counts = study._coverage()["base"]
    trades = study.fills(reader, study.PAIRS["QQQ"], DAY, targets, delay, counts)
    return trades, requests, counts


@pytest.mark.parametrize("direction,symbol", [(1, "TQQQ"), (-1, "SQQQ")])
def test_both_buy_ask_sell_bid_flat_market_spread_and_sale_fee(direction, symbol):
    orders = [(time(10), direction), (time(10, 30), direction), FLAT]
    trades, requests, counts = execute(orders, [BOOK, BOOK])
    assert requests == [(symbol, time(10, 0, 5)), (symbol, time(15, 58, 5))]
    assert len(trades) == 1 and not any(counts.values())
    assert trades[0].factor() - 1 == pytest.approx(-(2 + 99 * 0.00003) / 101)
    assert trades[0].factor(0.0001) == pytest.approx(99 * (1 - 0.00013) / (101 * 1.0001))


def test_reversal_and_leg_compounding():
    from collections import defaultdict

    orders = [ENTRY, (time(10, 30), -1), FLAT]
    trades, requests, counts = execute(orders, [BOOK, study.Quote(106, 107, 1), BOOK, BOOK])
    assert requests == [
        ("TQQQ", time(10, 0, 5)),
        ("TQQQ", time(10, 30, 5)),
        ("SQQQ", time(10, 30, 5)),
        ("SQQQ", time(15, 58, 5)),
    ]
    assert len(trades) == 2 and not any(counts.values())
    series = defaultdict(dict)
    study._returns(series, DAY, 0.15, trades, [])
    long = 106 * 0.99997 / 101
    short = 99 * 0.99997 / 101
    assert series["base"][DAY] == pytest.approx(long * short - 1)
    assert series["long"][DAY] == pytest.approx(long - 1)
    assert series["short"][DAY] == pytest.approx(short - 1)
    assert series["slow"][DAY] == 0
    assert series["mix_80_signal_20_strategy"][DAY] == pytest.approx(0.12 + 0.2 * (long * short - 1))
    spreads = {name: defaultdict(list) for name in ("TQQQ", "SQQQ")}
    study._record_base(trades, spreads, {"TQQQ": 0, "SQQQ": 0}, DAY)
    assert spreads["TQQQ"][2025] == pytest.approx([100, 10000 / 213])


def test_missing_entry_rechecks_next_target():
    trades, requests, counts = execute([ENTRY, (time(10, 30), 1), FLAT], [None, BOOK, BOOK])
    assert counts["skipped_entries"] == len(trades) == 1
    assert trades[0].position.instant.time() == time(10, 30, 5)
    assert len(requests) == 3


@pytest.mark.parametrize("target", [0, 1, -1])
def test_late_exit_mandatory_and_only_opposite_may_reenter(target):
    orders = [ENTRY, (time(10, 30), -1), (time(11), target), FLAT]
    trades, requests, counts = execute(orders, [BOOK, None, BOOK, BOOK, BOOK])
    assert requests[:3] == [("TQQQ", time(h, m, 5)) for h, m in ((10, 0), (10, 30), (11, 0))]
    assert requests[3:] == ([("SQQQ", time(11, 0, 5)), ("SQQQ", time(15, 58, 5))] if target == -1 else [])
    assert counts["late_exits"] == 1 and len(trades) == 1 + (target == -1)


@pytest.mark.parametrize(
    "delay,times",
    [
        (5, [time(15, 58, 5), time(15, 59, 5)]),
        (5, [time(15, 58, 5), time(15, 59, 5), time(16)]),
        (60, [time(15, 59), time(16)]),
    ],
)
def test_final_exit_steps(delay, times):
    trades, requests, counts = execute([ENTRY, FLAT], [BOOK] + [None] * (len(times) - 1) + [BOOK], delay)
    assert [t for _, t in requests[1:]] == times
    assert counts["late_exits"] == 1 and counts["penalized_exits"] == 0
    assert trades[0].bid == 99


@pytest.mark.parametrize("fallback", [None, 95])
@pytest.mark.parametrize("delay", [5, 60])
def test_missing_final_penalty_after_pending_exit(fallback, delay):
    orders = [(time(10), -1), (time(15, 30), 0), FLAT]
    trades, requests, counts = execute(orders, [BOOK, None, None, None, None], delay, fallback)
    assert requests[-1] == ("SQQQ", "fallback")
    assert len(requests) == (5 if delay == 60 else 6)
    assert counts["late_exits"] == counts["penalized_exits"] == len(trades) == 1
    assert trades[0].factor() == pytest.approx((fallback or 101) * 0.99 * 0.99997 / 101)


def test_hand_computed_statistics():
    series = {date(2021, 12, 30): -0.1, date(2021, 12, 31): 0, date(2022, 1, 3): 0.2, date(2022, 1, 4): 0.1}
    result = study.statistics_by_year(series)
    assert result["years"] == pytest.approx({2021: -0.1, 2022: 0.32})
    assert result["cagr"] == pytest.approx(1.188**63 - 1)
    assert result["drawdown"] == pytest.approx(-0.1)
    assert result["sharpe"] == pytest.approx(0.05 / sqrt(0.05 / 3) * sqrt(252))
    assert result["t"] == pytest.approx(0.05 / sqrt(0.05 / 3) * 2)


@pytest.mark.parametrize(
    "criterion,scenario,field,value",
    [
        ("base_sharpe", "base", "sharpe", 0.7999),
        ("base_t", "base", "t", 2.499),
        ("slow_cagr", "slow", "cagr", 0),
        ("extra_1bp_cagr", "extra_1bp", "cagr", 0),
        ("recent_sharpe", "since_2024_06", "sharpe", 0.499),
        ("without_best_10_cagr", "without_best_10", "cagr", 0),
        ("drawdown", "base", "drawdown", -0.35),
        ("positive_years", "base", "years", dict.fromkeys(range(2016, 2022), 0.01)),
    ],
)
def test_each_gate_fails_alone_and_invalid_overrides(criterion, scenario, field, value):
    years = range(2016, 2026)
    metrics = {
        "base": dict(sharpe=0.8, t=2.5, drawdown=-0.3499, years={year: float(year < 2023) for year in years}),
        "slow": dict(cagr=0.01),
        "extra_1bp": dict(cagr=0.01),
        "since_2024_06": dict(sharpe=0.5),
        "without_best_10": dict(cagr=0.01),
    }
    assert study.pass_table(metrics, years, 5)["verdict"] == "PASS"
    assert study.pass_table(metrics, years, 6)["verdict"] == "INVALID"
    metrics[scenario][field] = value
    result = study.pass_table(metrics, years, 5)
    assert result["verdict"] == "FAIL"
    assert [k for k, v in result["criteria"].items() if not v] == [criterion]
    assert study.pass_table(metrics, years, 6)["verdict"] == "INVALID"


def test_subseries_calendar_boundaries_and_removal_of_best_ten():
    base = {date(2023, 12, 29): -0.01, date(2023, 12, 30): 0.02}
    base.update({date(2024, 5, i): i / 1000 for i in range(1, 11)})
    base.update({date(2024, 6, 1): -0.02, date(2024, 6, 2): 0.0, date(2025, 1, 2): 0.0})
    series = {"base": base, "slow": base, "extra_1bp": base}
    report = study._report(series, {}, {}, study._coverage(), date(2025, 1, 2))
    assert report["full_years"] == [2024]
    metrics = report["statistics"]
    assert 2025 not in metrics["base"]["years"]
    assert metrics["since_2024_06"]["sessions"] == 3
    assert metrics["since_2024_06"]["years"] == pytest.approx({2024: -0.02})
    trimmed = metrics["without_best_10"]
    assert trimmed["sessions"] == 5
    assert trimmed["cagr"] == pytest.approx((0.99 * 1.001 * 0.98) ** (252 / 5) - 1)
