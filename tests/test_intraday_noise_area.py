"""Independent synthetic checks for the frozen noise-area rule."""

from datetime import date, time, timedelta
from random import Random

from scripts import run_intraday_study as study
from intraday_noise_area import decisions, evaluate, session


def bar(price, volume=1, opening=None):
    start = opening or price
    return dict(o=start, c=price, h=max(start, price), l=min(start, price), v=volume)


def history():
    return [session({0: bar(100), 29: bar(101)}) for _ in range(14)]


def test_hand_calculated_band_vwap_reversal_flat_and_prefix():
    # The previous 14 days give a 1% band. The high-volume print lifts VWAP
    # above 102 at 11:30, although 102 is still outside the band.
    bars = {
        0: bar(100),
        29: bar(102),
        59: bar(101),
        89: bar(103),
        90: bar(110, 100),
        119: bar(102),
        149: bar(98),
        179: bar(112),
        389: bar(120),
    }
    result = decisions(session(bars), 100, history())
    assert result[:6] == [
        (time(10), 1),
        (time(10, 30), 0),
        (time(11), 1),
        (time(11, 30), 0),
        (time(12), -1),
        (time(12, 30), 1),
    ]
    assert result[6:-1] == [(time(h, m), 1) for h in range(13, 16) for m in (0, 30)]
    assert result[-1] == (time(15, 58), 0)
    for i in range(1, 13):
        prefix = {m: b for m, b in bars.items() if m < 30 * i}
        assert decisions(session(prefix), 100, history())[:i] == result[:i]
    assert decisions(session(bars), 100, history()[:-1]) == []


def test_split_adjusted_open_missing_minutes_and_qqq_coverage():
    # A two-for-one split has already rescaled the previous raw close of 200.
    today = session({4: bar(100), 25: bar(102), 389: bar(100)})
    assert today.opening == 100 and today.vwaps[0] == 101 and today.prices == [102] * 12
    assert decisions(today, 200 / 2, history())[0] == (time(10), 1)
    assert decisions(today, 200, history())[0] == (time(10), 0)
    assert session({5: bar(100)}).opening is None
    bars = dict.fromkeys(range(380), bar(100))
    assert not session(bars).full
    bars.pop(1)
    bars[389] = bar(100)
    assert session(bars).full
    bars.pop(2)
    assert not session(bars).full


def test_half_days_and_late_opens_supply_previous_close_but_never_history():
    dates = [date(2024, 1, 1) + timedelta(days=i) for i in range(20)]
    calendar = dict.fromkeys(dates, True)
    sessions = dict.fromkeys(dates, session({0: bar(100)}))
    sessions[dates[7]] = session({5: bar(400)})
    del sessions[dates[8]]
    calendar[dates[12]] = calendar[dates[16]] = False
    sessions[dates[16]] = session({0: bar(100), 209: bar(104)})
    sessions[dates[17]] = session({2: bar(100), 20: bar(102)})
    sessions[dates[18]] = session({5: bar(110)})
    sessions[dates[19]] = session({0: bar(100), 29: bar(105)})
    rows = list(evaluate(sessions, calendar))
    assert [r[1] for r in rows[7:9]] == ["missing_open", "missing_open"]
    assert rows[12][1] == rows[16][1] == "incomplete_qqq"
    assert rows[17][1] == "warmup"
    assert rows[18][1] == "missing_open"
    assert rows[19][2][0][1] == 0 and rows[19][3] == 105 / 110 - 1
    calendar[dates[12]] = True
    rows = list(evaluate(sessions, calendar))
    assert rows[17][2][0][1] == 0 and rows[17][3] == 102 / 104 - 1
    sessions[dates[16]] = session({0: bar(100)})
    assert list(evaluate(sessions, calendar))[17][2][0][1] == 1


def reference(days, index):
    """Recompute each checkpoint from its prefix without streaming accumulators."""
    today = days[index]
    opening = today[min(today)]["o"]
    previous = days[index - 1][max(days[index - 1])]["c"]
    result = []
    for stop in range(30, 361, 30):
        changes = []
        for prior in days[index - 14 : index]:
            close = prior[max(m for m in prior if m < stop)]["c"]
            changes.append(abs(close / prior[min(prior)]["o"] - 1))
        noise = sum(changes) / 14
        rows = [row for minute, row in today.items() if minute < stop]
        weighted = sum((r["h"] + r["l"] + r["c"]) * r["v"] for r in rows)
        average = weighted / (3 * sum(r["v"] for r in rows))
        price = rows[-1]["c"]
        upper = max(previous, opening) * (1 + noise)
        lower = min(previous, opening) * (1 - noise)
        target = int(price > max(average, upper)) - int(price < min(average, lower))
        h, m = divmod(570 + stop, 60)
        result.append((time(h, m), target))
    return result + [(time(15, 58), 0)]


def test_random_sessions_match_independent_reference():
    rng = Random(73)
    days = []
    price = 100.0
    for _ in range(80):
        bars = {}
        for minute in range(rng.randrange(5), 390):
            if bars and rng.random() < 0.25:
                continue
            start = price
            price += rng.uniform(-0.2, 0.2)
            bars[minute] = bar(price, rng.randrange(1, 200), start)
        days.append(bars)
    sessions = {date(2023, 1, 1) + timedelta(days=i): study.session(bars) for i, bars in enumerate(days)}
    rows = list(evaluate(sessions, dict.fromkeys(sessions, True)))
    for i in range(14, len(days)):
        assert rows[i][2] == reference(days, i)
