"""Synthetic HTTP responses only, including the CLI output checks."""

from datetime import UTC, date, datetime, timedelta
from io import BytesIO
import json
from pathlib import Path
import sys
from types import SimpleNamespace
from urllib.parse import parse_qs, urlsplit
from urllib.request import HTTPSHandler
from urllib.response import addinfourl

import exchange_calendars as xcals
import pytest

from scripts import run_intraday_study as study
from market_data import alpaca

ENV = {"ALPACA_API_KEY_ID": "example-id", "ALPACA_API_SECRET_KEY": "example-value"}
DAY = date(2016, 3, 15)
AT = datetime(2016, 3, 15, 14, 0, 5, tzinfo=UTC)
NOW = datetime(2027, 6, 1, tzinfo=UTC)


class FixedTime(datetime):
    @classmethod
    def now(cls, tz):
        return NOW.astimezone(tz)


def bar(stamp="2016-03-15T13:30:00Z", **fields):
    return {
        "t": stamp,
        "o": 834561,
        "h": 834563,
        "l": 834560,
        "c": 834562,
        "vw": 834561.5,
        "n": 32456,
        "v": 953287,
        **fields,
    }


def quote(stamp="2016-03-15T14:00:04.123456789Z", **fields):
    return {
        "t": stamp,
        "bp": 1234376.55,
        "ap": 1234623.45,
        "bs": 918273,
        "as": 546372,
        "bx": "Q",
        "ax": "P",
        "c": ["R"],
        "z": "C",
        **fields,
    }


def page(*rows, kind="bars", token=None, symbol="QQQ"):
    return {"symbol": symbol, kind: rows, "next_page_token": token}


def response(body, status=200):
    raw = body if isinstance(body, bytes) else json.dumps(body).encode()
    result = addinfourl(BytesIO(raw), {"location": "https://redirect.invalid/"}, "https://data.alpaca.markets", status)
    result.msg = "synthetic"
    return result


@pytest.fixture(autouse=True)
def http(monkeypatch):
    requests, starts, replies = [], [], []
    elapsed = 0.0

    def sleep(seconds):
        nonlocal elapsed
        elapsed += seconds

    def send(handler, request):
        requests.append(request)
        starts.append(elapsed)
        return replies.pop(0)

    monkeypatch.setattr(HTTPSHandler, "https_open", send)
    monkeypatch.setattr(alpaca, "time", SimpleNamespace(monotonic=lambda: elapsed, sleep=sleep))
    monkeypatch.setattr(alpaca, "datetime", FixedTime)
    monkeypatch.setattr(study, "datetime", FixedTime)
    monkeypatch.setenv("HTTPS_PROXY", "https://proxy.invalid")
    return SimpleNamespace(requests=requests, starts=starts, replies=replies)


@pytest.fixture
def reader():
    return alpaca.Alpaca(json.loads(study.CONFIG.read_text()), ENV)


def params(request):
    return {k: v[0] for k, v in parse_qs(urlsplit(request.full_url).query).items()}


def test_paginated_regular_session_and_pacing(reader, http):
    first, last = bar(), bar("2016-03-15T19:59:00Z")
    http.replies.extend([response(page(first, token="a+/=")), response(page(last))])
    assert reader.minute_bars("QQQ", DAY) == [first, last]
    assert reader.request_count == len(http.requests) == 2
    assert http.starts[1] - http.starts[0] > 60 / 179
    request, followup = http.requests
    assert request.get_method() == "GET" and not request.has_proxy()
    assert request.full_url.split("?")[0] == "https://data.alpaca.markets/v2/stocks/QQQ/bars"
    assert request.get_header("Apca-api-key-id") == ENV["ALPACA_API_KEY_ID"]
    assert request.get_header("Apca-api-secret-key") == ENV["ALPACA_API_SECRET_KEY"]
    assert params(request) == {
        "start": "2016-03-15T13:30:00+00:00",
        "end": "2016-03-15T19:59:59.999999+00:00",
        "timeframe": "1Min",
        "feed": "sip",
        "adjustment": "raw",
        "limit": "390",
        "sort": "asc",
    }
    assert params(followup) == {**params(request), "page_token": "a+/="}


@pytest.mark.parametrize("day, hour", [("2021-03-12", 14), ("2021-03-15", 13), ("2026-12-15", 14)])
def test_empty_day_and_dst(reader, http, day, hour):
    http.replies.append(response(page()))
    assert reader.minute_bars("QQQ", date.fromisoformat(day)) == []
    assert params(http.requests[0])["start"] == f"{day}T{hour}:30:00+00:00"


@pytest.mark.parametrize(
    "body",
    [
        page(bar("2016-03-15T13:29:00Z")),
        page(bar("2016-03-15T20:00:00Z")),
        page(bar("2016-03-15T13:30:00.000000001Z")),
        page(bar("2016-03-15T13:30:00")),
        page(bar(), symbol="SOXS"),
        page(bar(o=float("nan"))),
        page(bar(h=float("inf"))),
        page(bar(vw=0)),
        page(bar(v=True)),
        page({"t": "bad"}),
        {"symbol": "QQQ", "bars": []},
        page(token=1),
        b"bad json",
    ],
)
def test_reject_bad_bar_response(reader, http, body):
    http.replies.append(response(body))
    with pytest.raises(alpaca.ReadError):
        reader.minute_bars("QQQ", DAY)
    assert reader.request_count == 1


@pytest.mark.parametrize("stamp", ["13:31", "13:30"])
def test_duplicate_or_out_of_order_across_pages(reader, http, stamp):
    http.replies.extend(
        [response(page(bar("2016-03-15T13:31:00Z"), token="next")), response(page(bar(f"2016-03-15T{stamp}:00Z")))]
    )
    with pytest.raises(alpaca.ReadError, match="BAR_WINDOW_OR_ORDER"):
        reader.minute_bars("QQQ", DAY)


def test_repeated_token_stops(reader, http):
    http.replies.extend([response(page(bar(), token="x")), response(page(bar("2016-03-15T13:31:00Z"), token="x"))])
    with pytest.raises(alpaca.ReadError, match="INVALID_PAGINATION"):
        reader.minute_bars("QQQ", DAY)
    assert reader.request_count == 2


def test_empty_page_with_token_does_not_end_pagination(reader, http):
    http.replies.extend([response(page(token="next")), response(page(bar()))])
    assert reader.minute_bars("QQQ", DAY) == [bar()]
    assert params(http.requests[1])["page_token"] == "next"


def test_quote_window_and_no_pagination(reader, http):
    http.replies.extend([response(page(kind="quotes")), response(page(quote(), kind="quotes", token="older"))])
    assert reader.last_quote("QQQ", AT) is None
    assert reader.last_quote("QQQ", AT) == (1234376.55, 1234623.45, 0.876543211)
    assert len(http.requests) == 2
    assert urlsplit(http.requests[0].full_url).path == "/v2/stocks/QQQ/quotes"
    assert params(http.requests[0]) == {
        "start": "2016-03-15T13:59:05+00:00",
        "end": AT.isoformat(),
        "feed": "sip",
        "limit": "1",
        "sort": "desc",
    }


@pytest.mark.parametrize("age", [0, 60])
def test_inclusive_quote_endpoints(reader, http, age):
    stamp = (AT - timedelta(seconds=age)).isoformat()
    http.replies.append(response(page(quote(stamp, ap=1234376.55), kind="quotes")))
    assert reader.last_quote("QQQ", AT).age_seconds == age


@pytest.mark.parametrize(
    "row",
    [
        quote("2016-03-15T14:00:05.000000001Z"),
        quote("2016-03-15T13:59:04.999999999Z"),
        quote(ap=float("inf")),
        quote(bp=False),
        quote(bp=-1),
        {"t": quote()["t"], "bp": 1},
    ],
)
def test_reject_bad_quote(reader, http, row):
    http.replies.append(response(page(row, kind="quotes")))
    with pytest.raises(alpaca.ReadError):
        reader.last_quote("QQQ", AT)


@pytest.mark.parametrize("fields", [{"bp": 0}, {"ap": 0}, {"ap": 1}])
def test_one_sided_or_crossed_book_is_not_a_valid_quote(reader, http, fields):
    http.replies.append(response(page(quote(**fields), kind="quotes")))
    assert reader.last_quote("QQQ", AT) is None


def test_null_rows_and_extra_provider_fields_are_accepted(reader, http):
    extra = bar(new_field="x")
    http.replies.extend(
        [
            response({"symbol": "QQQ", "bars": None, "next_page_token": None}),
            response({"symbol": "QQQ", "quotes": None, "next_page_token": None}),
            response({**page(extra), "currency": "USD"}),
            response(page(quote(c=None, new_field="x"), kind="quotes")),
        ]
    )
    assert reader.minute_bars("QQQ", DAY) == []
    assert reader.last_quote("QQQ", AT) is None
    assert reader.minute_bars("QQQ", DAY) == [extra]
    assert reader.last_quote("QQQ", AT) is not None


@pytest.mark.parametrize("status", [301, 302, 307, 308, 401, 403, 429, 500])
def test_no_redirect_retry_or_body_on_error(reader, http, status):
    http.replies.append(response(ENV, status))
    with pytest.raises(alpaca.ReadError, match=f"^HTTP_{status}$"):
        reader.minute_bars("QQQ", DAY)
    assert reader.request_count == len(http.requests) == 1


@pytest.mark.parametrize(
    "endpoint",
    ["http://data.alpaca.markets", "https://data.alpaca.markets.invalid", "https://data.alpaca.markets@invalid.test"],
)
def test_wrong_endpoint_rejected_before_request(http, endpoint):
    config = json.loads(study.CONFIG.read_text())
    config["provider_options"]["alpaca"]["base_url"] = endpoint
    with pytest.raises(alpaca.ReadError, match="INVALID_ENDPOINT"):
        alpaca.Alpaca(config, ENV)
    assert not http.requests


def test_exact_sip_boundary(reader, http):
    boundary = NOW - timedelta(minutes=16)
    with pytest.raises(alpaca.ReadError, match="SIP_TOO_RECENT"):
        reader.last_quote("QQQ", boundary + timedelta(microseconds=1))
    with pytest.raises(alpaca.ReadError, match="TIMEZONE_REQUIRED"):
        reader.last_quote("QQQ", AT.replace(tzinfo=None))
    assert not http.requests
    http.replies.append(response(page(kind="quotes")))
    assert reader.last_quote("QQQ", boundary) is None


def test_configured_dates_and_quote_times():
    _, windows, times = study._schedule(json.loads(study.CONFIG.read_text()))
    assert windows == [
        [date(2016, 3, day) for day in (15, 16, 17)],
        [date(2021, 3, day) for day in (16, 17, 18)],
        [date(2026, 12, day) for day in (15, 16, 17)],
    ]
    assert [clock.isoformat() for clock in times] == ["10:00:05", "12:00:05", "15:30:05"]


def test_missing_credentials_or_wrong_feed_stops_before_http(http):
    result = study.probe({})
    assert result["error_code"] == "MISSING_CREDENTIALS" and result["request_count"] == 0
    config = json.loads(study.CONFIG.read_text())
    config["primary"]["feed"] = "iex"
    with pytest.raises(alpaca.ReadError, match="INVALID_SOURCE"):
        alpaca.Alpaca(config, ENV)
    assert not http.requests


def _probe_replies():
    yield response(page(bar(), bar("2016-03-15T13:31:00Z")))
    for clock, delta in [("14:00:02", 246.90), ("16:00:04", 123.45), ("19:30:03", 493.80)]:
        row = quote(f"2016-03-15T{clock}Z", bp=1234500 - delta, ap=1234500 + delta)
        yield response(page(row, kind="quotes"))
    for symbol in ("QQQ", "TQQQ", "SQQQ", "SOXX", "SOXL", "SOXS"):
        for _ in range(8 if symbol == "QQQ" else 9):
            yield response(page(symbol=symbol))
            for _ in range(3):
                yield response(page(symbol=symbol, kind="quotes"))


@pytest.mark.parametrize("failure", [None, "HTTP_403", "INVALID_QUOTE", "INVALID_JSON"])
def test_cli_summary_and_private_values(monkeypatch, tmp_path, capsys, http, failure):
    monkeypatch.chdir(tmp_path)
    for key, value in {**ENV, "GITHUB_ACTIONS": "true", "RUNNER_OS": "Linux", "GITHUB_REF": "refs/heads/main"}.items():
        monkeypatch.setenv(key, value)
    monkeypatch.setattr(sys, "argv", ["run_intraday_study.py", "--mode", "probe"])
    http.replies.extend(_probe_replies())
    if failure:
        sensitive = json.dumps([ENV, quote(), bar()]).encode()
        http.replies[13] = {
            "HTTP_403": response(sensitive, 403),
            "INVALID_QUOTE": response(page(quote(ap=-1, c=list(ENV.values())), kind="quotes")),
            "INVALID_JSON": response(b"bad" + sensitive),
        }[failure]
    assert study.main() == (1 if failure else 0)
    output = Path("intraday-summary.json").read_text()
    out, err = capsys.readouterr()
    prices = "1234376 1234623 1234253 1234746 1234006 1234993 83456"
    sizes_and_times = "32456 953287 918273 546372 2016-03-15T 14:00:02 16:00:04 19:30:03"
    for private in (*ENV.values(), *prices.split(), *sizes_and_times.split()):
        assert private not in output + out + err
    assert out == err == ""
    result = json.loads(output)
    assert result["request_count"] == len(http.requests) == (14 if failure else 216)
    assert datetime.fromisoformat(result["observed_at"]) == NOW
    records = result["results"]
    assert records[0] == {
        "symbol": "QQQ",
        "year": 2016,
        "days_checked": 3,
        "days_with_bars": 1,
        "min_bar_count": 0,
        "max_bar_count": 2,
        "missing_minutes": 1168,
        "expected_quotes": 9,
        "quotes_checked": 9,
        "valid_quotes": 3,
        "median_spread_bps": 4,
        "max_spread_bps": 8,
        "median_quote_age_seconds": 2,
    }
    if failure:
        assert result["status"] == "error" and result["error_code"] == failure
        assert len(records) == 2 and records[1]["days_checked"] == 1
        assert records[1]["missing_minutes"] == 390 and records[1]["quotes_checked"] == 0
    else:
        assert result["status"] == "ok" and len(records) == 18
        assert {(r["symbol"], r["year"]) for r in records} == {
            (s, y) for s in ("QQQ", "TQQQ", "SQQQ", "SOXX", "SOXL", "SOXS") for y in (2016, 2021, 2026)
        }
        assert all(
            r["valid_quotes"] == r["days_with_bars"] == 0
            and r["missing_minutes"] == 1170
            and r["median_spread_bps"] is None
            and r["median_quote_age_seconds"] is None
            for r in records[1:]
        )


def test_cloud_guard(monkeypatch, http):
    monkeypatch.delenv("GITHUB_ACTIONS", raising=False)
    with pytest.raises(SystemExit, match="CLOUD_ONLY"):
        study.main()
    assert not http.requests


@pytest.fixture
def resilient():
    return alpaca.Alpaca(json.loads(study.CONFIG.read_text()), ENV, study=True)


@pytest.mark.parametrize("adjustment", ["raw", "split"])
def test_range_pages_cross_dst_and_filter_extended_hours(reader, http, adjustment):
    first, last = date(2021, 3, 12), date(2021, 3, 15)
    rows = [bar(f"2021-03-12T{t}:00Z") for t in ("14:30", "20:59", "21:00")]
    rows += [bar(f"2021-03-15T{t}:00Z") for t in ("13:29", "13:30", "19:59")]
    http.replies.extend([response(page(rows[0], token="next")), response(page(*rows[1:]))])
    assert list(reader.bar_sessions("QQQ", first, last, adjustment)) == [
        (first, {0: rows[0], 389: rows[1]}),
        (last, {0: rows[4], 389: rows[5]}),
    ]
    assert params(http.requests[-1]) == {
        "start": "2021-03-12T14:30:00+00:00",
        "end": "2021-03-15T19:59:59.999999+00:00",
        "adjustment": adjustment,
        "timeframe": "1Min",
        "limit": "10000",
        "feed": "sip",
        "sort": "asc",
        "page_token": "next",
    }


def test_range_rejects_repeat_or_bad_adjustment(resilient, http):
    with pytest.raises(alpaca.ReadError, match="INVALID_RANGE"):
        list(resilient.bar_sessions("QQQ", DAY, DAY, "all"))
    http.replies.extend([response(page(bar(), token="a")), response(page(bar()))])
    with pytest.raises(alpaca.ReadError, match="BAR_WINDOW_OR_ORDER"):
        list(resilient.bar_sessions("QQQ", DAY, DAY))
    assert resilient.retry_count == 0


@pytest.mark.parametrize("status", [401, 403, 404, 302])
def test_study_fatal_http_has_no_retry(resilient, http, status):
    http.replies.append(response(ENV, status))
    with pytest.raises(alpaca.ReadError, match=f"HTTP_{status}"):
        resilient.last_quote("QQQ", AT)
    assert resilient.retry_count == 0 and resilient.request_count == 1


def test_retry_limit_and_delays(resilient, http):
    http.replies.extend(response(ENV, status) for status in [429, 500, 503, 502])
    with pytest.raises(alpaca.ReadError, match="HTTP_502"):
        resilient.last_quote("QQQ", AT)
    assert http.starts == [0, 5, 25, 85]
    assert resilient.request_count == 4 and resilient.retry_count == 3


def test_transport_retry_and_no_retry_for_malformed(resilient, http, monkeypatch):
    opened = resilient._opener.open

    def flaky(*args, **kwargs):
        if resilient.request_count == 1:
            raise TimeoutError(str(ENV))
        return opened(*args, **kwargs)

    monkeypatch.setattr(resilient._opener, "open", flaky)
    http.replies.extend([response(page(quote(), kind="quotes")), response(b"bad")])
    assert resilient.last_quote("QQQ", AT).bid == quote()["bp"]
    with pytest.raises(alpaca.ReadError, match="INVALID_JSON"):
        resilient.last_quote("QQQ", AT)
    assert resilient.request_count == 3 and resilient.retry_count == 1
    assert http.starts[0] == 5


@pytest.mark.parametrize("ns, expected", [(789, None), (790, 1234376.55)])
def test_final_bid_search_strictly_after_entry(resilient, http, ns, expected):
    http.replies.extend(
        [
            response(page(quote("2016-03-15T19:55:00Z", bp=0), kind="quotes", token="more")),
            response(page(quote(f"2016-03-15T14:00:04.123456{ns}Z"), kind="quotes")),
        ]
    )
    entry = alpaca.Quote(1, 2, 0.876543211)
    assert resilient.last_usable_bid("QQQ", AT.astimezone(alpaca.NEW_YORK), entry) == expected
    assert params(http.requests[-1])["end"] == "2016-03-15T20:00:00+00:00"
    assert params(http.requests[-1])["sort"] == "desc"


def _study_pages(signal, long):
    rows = []
    for i in range(17 if signal == "QQQ" else 16):
        start = datetime(2016, 3, 15, 13, 30, tzinfo=UTC) + timedelta(days=i)
        for minute in range(390 if i < 16 else 210):
            stamp = (start + timedelta(minutes=minute)).isoformat()
            spike = i >= 14 and minute == 29
            rows.append(bar(stamp, o=834562, c=834563 if spike else 834562))
    yield response(page(*rows, symbol=signal))
    for day in (29, 30):
        for delay in (5, 60):
            for minute in (0, 30):
                stamp = (datetime(2016, 3, day, 14, minute, tzinfo=UTC) + timedelta(seconds=delay)).isoformat()
                yield response(page(quote(stamp), kind="quotes", symbol=long))


@pytest.mark.parametrize("failure", [False, True])
def test_study_cli_aggregate_only_and_no_partial_performance(monkeypatch, tmp_path, capsys, http, failure):
    monkeypatch.chdir(tmp_path)
    for key, value in {**ENV, "GITHUB_ACTIONS": "true", "RUNNER_OS": "Linux", "GITHUB_REF": "refs/heads/main"}.items():
        monkeypatch.setenv(key, value)
    monkeypatch.setattr(sys, "argv", ["run_intraday_study.py", "--mode", "study"])
    http.replies.append(response(ENV, 429))
    qqq, soxx = list(_study_pages("QQQ", "TQQQ")), list(_study_pages("SOXX", "SOXL"))
    # Both bar histories come first, then the quotes pair by pair.
    http.replies.extend([qqq[0], soxx[0], *qqq[1:]])
    http.replies.extend([response([ENV, bar(), quote()], 403)] if failure else soxx[1:])
    assert study.main() == int(failure)
    output = Path("intraday-summary.json").read_text()
    out, err = capsys.readouterr()
    for private in (*ENV.values(), "1234376", "1234623", "83456", "953287", "918273", "2016-03-29", "14:00:05"):
        assert private not in output + out + err
    assert err == ""
    result = json.loads(output)
    assert result["coverage"]["QQQ"]["used"] == 2
    assert result["coverage"]["QQQ"]["warmup"] == 14
    assert result["end"] == "2016-03-30"
    assert result["retry_count"] == 1 and result["request_count"] == len(http.requests)
    assert params(http.requests[0])["adjustment"] == params(http.requests[2])["adjustment"] == "split"
    assert out == "QQQ 2016 sessions=2 requests=11\n" + ("" if failure else "SOXX 2016 sessions=2 requests=19\n")
    if failure:
        assert result["error_code"] == "HTTP_403" and "results" not in result
        assert "cagr" not in output and "sharpe" not in output
    else:
        assert result["status"] == "ok"
        for record in result["results"].values():
            assert record["trades"] == 2 and record["verdict"] == "FAIL"
            assert len(record["criteria"]) == 8
            assert record["statistics"]["base"]["years"]["2016"] < 0


def test_study_preserves_completed_bar_coverage_when_page_fails(http, capsys):
    http.replies.extend(
        [
            response(page(bar(), bar("2016-03-16T13:30:00Z"), token="next")),
            response(b"bad" + json.dumps(ENV).encode()),
        ]
    )
    result = study.study(ENV)
    assert result["error_code"] == "INVALID_JSON"
    assert result["coverage"]["QQQ"]["sessions_read"] == 1
    assert "results" not in result and result["retry_count"] == 0
    assert capsys.readouterr() == ("", "")


def test_early_closes_match_the_exchange_calendar():
    calendar = xcals.get_calendar("XNYS", start="2016-01-01", end="2027-12-31")
    assert alpaca.EARLY_CLOSES == {day.date() for day in calendar.early_closes}
    assert {calendar.closes[day] - calendar.opens[day] for day in calendar.early_closes} == {timedelta(minutes=210)}


def test_after_hours_bars_do_not_complete_an_early_close(resilient, http):
    # 2018-11-23 closed at 13:00, yet QQQ keeps printing until 17:00.
    start = datetime(2018, 11, 23, 14, 30, tzinfo=UTC)
    rows = [bar((start + timedelta(minutes=m)).isoformat(), c=834561 if m < 210 else 834563) for m in range(390)]
    http.replies.append(response(page(*rows)))
    ((day, bars),) = resilient.bar_sessions("QQQ", date(2018, 11, 23), date(2018, 11, 23), adjustment="split")
    item = study.session(bars)
    assert max(bars) == 209 and not item.full and item.close == 834561


@pytest.mark.parametrize("first, last", [("2015-12-31", "2016-01-05"), ("2027-12-30", "2028-01-03")])
def test_range_without_a_known_calendar_is_refused(resilient, http, first, last):
    with pytest.raises(alpaca.ReadError, match="CALENDAR_RANGE"):
        list(resilient.bar_sessions("QQQ", date.fromisoformat(first), date.fromisoformat(last)))
    assert not http.requests
