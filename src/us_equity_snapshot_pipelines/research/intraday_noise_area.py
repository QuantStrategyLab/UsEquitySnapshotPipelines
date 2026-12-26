"""Noise-area targets from split-adjusted regular-session minute bars."""

from collections import deque
from datetime import time
from statistics import fmean
from typing import NamedTuple

CHECKS = tuple(time(hour, minute) for hour in range(10, 16) for minute in (0, 30))
FLAT = time(15, 58)
LOOKBACK = 14


class Session(NamedTuple):
    full: bool
    opening: float | None
    close: float
    prices: list[float]
    vwaps: list[float]


def session(bars: dict[int, dict]) -> Session:
    """Reduce one nonempty session. Minute zero opens at 09:30 New York."""
    first = min(bars)
    opening = bars[first]["o"] if first <= 4 else None
    close = bars[max(bars)]["c"]
    full = len(bars) >= 380 and 389 in bars
    if opening is None:
        return Session(full, None, close, [], [])
    prices, vwaps = [], []
    price = opening
    value = volume = 0.0
    for minute in range(360):
        row = bars.get(minute)
        if row is not None:
            price = row["c"]
            value += (row["h"] + row["l"] + price) / 3 * row["v"]
            volume += row["v"]
        if minute % 30 == 29:
            prices.append(price)
            vwaps.append(value / volume if volume else price)
    return Session(full, opening, close, prices, vwaps)


def decisions(today: Session, previous: float, history) -> list[tuple[time, int]]:
    if today.opening is None or len(history) < LOOKBACK:
        return []
    history = list(history)[-LOOKBACK:]
    high, low = max(today.opening, previous), min(today.opening, previous)
    targets = []
    for i, check in enumerate(CHECKS):
        noise = fmean(abs(day.prices[i] / day.opening - 1) for day in history)
        price, vwap = today.prices[i], today.vwaps[i]
        if price > high * (1 + noise) and price > vwap:
            target = 1
        elif price < low * (1 - noise) and price < vwap:
            target = -1
        else:
            target = 0
        targets.append((check, target))
    return [*targets, (FLAT, 0)]


def evaluate(sessions, calendar):
    """Yield date, coverage category, targets and signal return on the QQQ calendar."""
    history = deque(maxlen=LOOKBACK)
    previous = None
    for day in sorted(calendar.keys() | sessions.keys()):
        today = sessions.get(day)
        prior = previous
        if today is not None:
            previous = today.close
        if not calendar.get(day):
            yield day, "incomplete_qqq", [], None
        elif today is None or today.opening is None:
            yield day, "missing_open", [], None
        else:
            targets = decisions(today, prior, history)
            history.append(today)
            if targets:
                yield day, "used", targets, today.close / prior - 1
            else:
                yield day, "warmup", [], None
