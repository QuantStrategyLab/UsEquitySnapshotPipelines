"""Read-only historical SIP requests. Only fixed error codes may leave the reader."""

from __future__ import annotations

import json
import re
import sys
import time
from datetime import UTC, date, datetime, timedelta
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


def _quote(row: dict, end: datetime) -> Quote | None:
    if not {"t", "bp", "ap"} <= set(row) or not all(_nonnegative(row[k]) for k in ("bp", "ap")):
        raise ReadError("INVALID_QUOTE")
    age = _epoch_ns(end) - _timestamp_ns(row["t"])
    if not 0 <= age <= QUOTE_WINDOW_SECONDS * 10**9:
        raise ReadError("QUOTE_WINDOW")
    # One-sided and crossed books occur in real SIP data and are not tradable.
    if not 0 < row["bp"] <= row["ap"]:
        return None
    return Quote(row["bp"], row["ap"], age / 10**9)


def _page(raw: bytes, symbol: str, kind: str) -> tuple[list[dict], str | None]:
    if len(raw) > _MAX_BYTES:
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
    def __init__(self, config: dict, env):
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
        self._next_request = 0.0

    def _get(self, symbol: str, kind: str, start: datetime, end: datetime, **params):
        if not re.fullmatch(r"[A-Z]{1,5}", symbol):
            raise ReadError("INVALID_SYMBOL")
        if end > datetime.now(UTC) - _MIN_DELAY:
            raise ReadError("SIP_TOO_RECENT")
        query = urlencode(dict(start=start.isoformat(), end=end.isoformat(), feed="sip", **params))
        request = Request(f"{self._url}/v2/stocks/{symbol}/{kind}?{query}", headers=self._headers)
        wait = self._next_request - time.monotonic()
        if wait > 0:
            time.sleep(wait)
        self._next_request = time.monotonic() + 0.35  # At most 172 starts per minute, including pages.
        self.request_count += 1
        try:
            with self._opener.open(request, timeout=30) as response:
                if response.status != 200:
                    raise ReadError("HTTP_ERROR")
                raw = response.read(_MAX_BYTES + 1)
        except HTTPError as exc:
            exc.close()
            raise ReadError(f"HTTP_{exc.code}") from None
        except (HTTPException, OSError, ValueError):
            raise ReadError("TRANSPORT_ERROR") from None
        return _page(raw, symbol, kind)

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
