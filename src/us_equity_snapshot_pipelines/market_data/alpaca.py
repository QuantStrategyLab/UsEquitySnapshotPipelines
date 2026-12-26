"""Read-only historical SIP requests. Only fixed error codes may leave the reader."""

from __future__ import annotations

import json
import re
import sys
import time
from datetime import UTC, date, datetime, timedelta, time as clock
from http.client import HTTPException
from typing import NamedTuple
from urllib.error import HTTPError
from urllib.parse import urlencode
from urllib.request import HTTPRedirectHandler, ProxyHandler, Request, build_opener
from zoneinfo import ZoneInfo

NEW_YORK = ZoneInfo("America/New_York")
SESSION_MINUTES = 390
QUOTE_WINDOW_SECONDS = 60
_MIN_DELAY = timedelta(minutes=16)
_MAX_BYTES = 1_000_000
_RANGE_BYTES = 5_000_000
_RETRY_DELAYS = (5, 20, 60)
# NYSE days that end at 13:00. Extended-hours bars continue after that, so bar
# coverage cannot reveal them. A test compares this list with the XNYS calendar.
EARLY_CLOSES = frozenset(
    date.fromisoformat(day)
    for day in (
        "2016-11-25 2017-07-03 2017-11-24 2018-07-03 2018-11-23 2018-12-24 2019-07-03 2019-11-29 2019-12-24 "
        "2020-11-27 2020-12-24 2021-11-26 2022-11-25 2023-07-03 2023-11-24 2024-07-03 2024-11-29 2024-12-24 "
        "2025-07-03 2025-11-28 2025-12-24 2026-11-27 2026-12-24 2027-11-26"
    ).split()
)
_CALENDAR_YEARS = range(2016, 2028)


class ReadError(Exception):
    """A public failure code, without provider messages or request parameters."""


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, *_args, **_kwargs):
        return None


class Quote(NamedTuple):
    bid: float
    ask: float
    age_seconds: float


def _timestamp_ns(value: object) -> int:
    # Alpaca timestamps can have nine fractional digits. Do not truncate a
    # quote just past the requested instant into the admissible window.
    match = isinstance(value, str) and re.fullmatch(
        r"(\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d)(?:\.(\d{1,9}))?(Z|[+-]\d\d:[0-5]\d)", value, re.ASCII
    )
    if not match:
        raise ReadError("INVALID_TIMESTAMP")
    try:
        whole = datetime.fromisoformat(match[1] + match[3])
    except ValueError:
        raise ReadError("INVALID_TIMESTAMP") from None
    return _epoch_ns(whole) + int((match[2] or "").ljust(9, "0"))


def _epoch_ns(instant: datetime) -> int:
    return (instant - datetime(1970, 1, 1, tzinfo=UTC)) // timedelta(microseconds=1) * 1000


def _nonnegative(value: object) -> bool:
    return type(value) in (int, float) and 0 <= value <= sys.float_info.max


def _validate_bar(row: dict) -> int:
    if not {"t", "o", "h", "l", "c", "v", "n", "vw"} <= set(row):
        raise ReadError("INVALID_BAR")
    if not all(_nonnegative(row[k]) and row[k] > 0 for k in ("o", "h", "l", "c", "vw")):
        raise ReadError("INVALID_BAR")
    if not _nonnegative(row["v"]) or type(row["n"]) is not int or row["n"] < 0:
        raise ReadError("INVALID_BAR")
    if not all(row["l"] <= row[k] <= row["h"] for k in ("o", "c")):
        raise ReadError("INVALID_BAR")
    return _timestamp_ns(row["t"])


def _quote_stamp(row: dict) -> int:
    if not {"t", "bp", "ap"} <= set(row) or not all(_nonnegative(row[k]) for k in ("bp", "ap")):
        raise ReadError("INVALID_QUOTE")
    return _timestamp_ns(row["t"])


def _quote(row: dict, end: datetime) -> Quote | None:
    age = _epoch_ns(end) - _quote_stamp(row)
    if not 0 <= age <= QUOTE_WINDOW_SECONDS * 10**9:
        raise ReadError("QUOTE_WINDOW")
    # One-sided and crossed books occur in real SIP data and are not tradable.
    if not 0 < row["bp"] <= row["ap"]:
        return None
    return Quote(row["bp"], row["ap"], age / 10**9)


def _page(raw: bytes, symbol: str, kind: str, limit: int = _MAX_BYTES) -> tuple[list[dict], str | None]:
    if len(raw) > limit:
        raise ReadError("RESPONSE_TOO_LARGE")
    try:
        data = json.loads(raw)
    except (ValueError, RecursionError):
        raise ReadError("INVALID_JSON") from None
    if not isinstance(data, dict) or not {"symbol", kind, "next_page_token"} <= set(data) or data["symbol"] != symbol:
        raise ReadError("INVALID_RESPONSE")
    # The provider may send null instead of an empty list.
    rows, token = data[kind] if data[kind] is not None else [], data["next_page_token"]
    if not isinstance(rows, list) or not all(isinstance(row, dict) for row in rows):
        raise ReadError("INVALID_RESPONSE")
    if token is not None and (not isinstance(token, str) or not token.strip()):
        raise ReadError("INVALID_TOKEN")
    return rows, token


class Alpaca:
    def __init__(self, config: dict, env, *, study=False):
        if config["primary"] != {"provider": "alpaca", "feed": "sip"} or config["price_basis"] != "raw_unadjusted":
            raise ReadError("INVALID_SOURCE")
        self._url = config["provider_options"]["alpaca"]["base_url"]
        if self._url != "https://data.alpaca.markets":
            raise ReadError("INVALID_ENDPOINT")
        self._headers = {
            "APCA-API-KEY-ID": env.get("ALPACA_API_KEY_ID"),
            "APCA-API-SECRET-KEY": env.get("ALPACA_API_SECRET_KEY"),
        }
        if not all(self._headers.values()):
            raise ReadError("MISSING_CREDENTIALS")
        self._opener = build_opener(ProxyHandler({}), NoRedirect())
        self.request_count = 0
        self.retry_count = 0
        self._delays = _RETRY_DELAYS if study else ()
        self._next_request = 0.0

    def _get(self, symbol: str, kind: str, start: datetime, end: datetime, **params):
        if not re.fullmatch(r"[A-Z]{1,5}", symbol):
            raise ReadError("INVALID_SYMBOL")
        if end > datetime.now(UTC) - _MIN_DELAY:
            raise ReadError("SIP_TOO_RECENT")
        query = urlencode(dict(start=start.isoformat(), end=end.isoformat(), feed="sip", **params))
        request = Request(f"{self._url}/v2/stocks/{symbol}/{kind}?{query}", headers=self._headers)
        limit = _RANGE_BYTES if params.get("limit") == 10_000 else _MAX_BYTES
        for attempt in range(len(self._delays) + 1):
            try:
                raw = self._read(request, limit)
                return _page(raw, symbol, kind, limit)
            except HTTPError as exc:
                exc.close()
                code = f"HTTP_{exc.code}"
                if exc.code != 429 and not 500 <= exc.code < 600:
                    raise ReadError(code) from None
            except (HTTPException, OSError):
                code = "TRANSPORT_ERROR"
            except ValueError:
                raise ReadError("TRANSPORT_ERROR") from None
            if attempt == len(self._delays):
                raise ReadError(code)
            time.sleep(self._delays[attempt])
            self.retry_count += 1

    def _read(self, request, limit):
        wait = self._next_request - time.monotonic()
        if wait > 0:
            time.sleep(wait)
        self._next_request = time.monotonic() + 0.35  # At most 172 starts per minute, including pages.
        self.request_count += 1
        with self._opener.open(request, timeout=30) as response:
            if response.status != 200:
                raise ReadError("HTTP_ERROR")
            return response.read(limit + 1)

    def _pages(self, symbol, kind, start, end, **params):
        seen = set()
        while True:
            rows, token = self._get(symbol, kind, start, end, **params)
            if len(rows) > params["limit"]:
                raise ReadError("INVALID_RESPONSE")
            yield from rows
            if token is None:
                return
            if token in seen or len(seen) >= 10_000:
                raise ReadError("INVALID_PAGINATION")
            seen.add(token)
            params["page_token"] = token

    def bar_sessions(self, symbol: str, first: date, last: date, adjustment: str = "raw"):
        """Yield regular bars keyed by minute since 09:30, one New York date at a time."""
        if adjustment not in ("raw", "split") or first > last:
            raise ReadError("INVALID_RANGE")
        if first.year not in _CALENDAR_YEARS or last.year not in _CALENDAR_YEARS:
            raise ReadError("CALENDAR_RANGE")
        start = datetime.combine(first, clock(9, 30), NEW_YORK).astimezone(UTC)
        end = datetime.combine(last, clock(16), NEW_YORK).astimezone(UTC) - timedelta(microseconds=1)
        previous, final = _epoch_ns(start) - 1, _epoch_ns(end)
        params = dict(timeframe="1Min", adjustment=adjustment, sort="asc", limit=10_000)
        day, bars = None, {}
        for row in self._pages(symbol, "bars", start, end, **params):
            stamp = _validate_bar(row)
            if stamp % (60 * 10**9) or not previous < stamp <= final:
                raise ReadError("BAR_WINDOW_OR_ORDER")
            previous = stamp
            local = datetime.fromtimestamp(stamp // 10**9, NEW_YORK)
            minute = local.hour * 60 + local.minute - 570
            if not 0 <= minute < (210 if local.date() in EARLY_CLOSES else SESSION_MINUTES):
                continue
            if bars and day != local.date():
                yield day, bars
                bars = {}
            day = local.date()
            bars[minute] = row
        if bars:
            yield day, bars

    def last_usable_bid(self, symbol: str, instant: datetime, entry: Quote) -> float | None:
        """Search backwards after the actual entry quote, only for a failed final exit."""
        end = datetime.combine(instant.date(), clock(16), NEW_YORK).astimezone(UTC)
        start = instant.astimezone(UTC) - timedelta(seconds=QUOTE_WINDOW_SECONDS)
        after = _epoch_ns(instant) - round(entry.age_seconds * 10**9)
        lower, previous = _epoch_ns(start), _epoch_ns(end)
        for row in self._pages(symbol, "quotes", start, end, sort="desc", limit=1000):
            stamp = _quote_stamp(row)
            if not lower <= stamp <= previous:
                raise ReadError("QUOTE_WINDOW")
            if stamp <= after:
                return None
            if 0 < row["bp"] <= row["ap"]:
                return row["bp"]
            previous = stamp
        return None

    def minute_bars(self, symbol: str, day: date) -> list[dict]:
        """Return minute-open bars for a regular 09:30 to 16:00 New York session."""
        start = datetime(day.year, day.month, day.day, 9, 30, tzinfo=NEW_YORK).astimezone(UTC)
        close = start + timedelta(minutes=SESSION_MINUTES)
        # Alpaca includes the end in its filter.
        end = close - timedelta(microseconds=1)
        params = dict(timeframe="1Min", adjustment="raw", sort="asc", limit=SESSION_MINUTES)
        bars, seen = [], set()
        previous, close_ns = _epoch_ns(start) - 1, _epoch_ns(close)
        while True:
            rows, token = self._get(symbol, "bars", start, end, **params)
            for row in rows:
                stamp = _validate_bar(row)
                if stamp % (60 * 10**9) or not previous < stamp < close_ns:
                    raise ReadError("BAR_WINDOW_OR_ORDER")
                bars.append(row)
                previous = stamp
            if token is None:
                return bars
            if token in seen or len(seen) >= SESSION_MINUTES:
                raise ReadError("INVALID_PAGINATION")
            seen.add(token)
            params["page_token"] = token

    def last_quote(self, symbol: str, instant: datetime) -> Quote | None:
        """Read the newest quote in the inclusive 60 seconds ending at instant.

        None means no quote in the window, or a one-sided or crossed book.
        """
        if instant.utcoffset() is None:
            raise ReadError("TIMEZONE_REQUIRED")
        end = instant.astimezone(UTC)
        start = end - timedelta(seconds=QUOTE_WINDOW_SECONDS)
        rows, _ = self._get(symbol, "quotes", start, end, sort="desc", limit=1)
        if len(rows) > 1:
            raise ReadError("QUOTE_LIMIT")
        return _quote(rows[0], end) if rows else None
