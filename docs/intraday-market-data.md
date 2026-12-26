# Intraday market data access probe

Run **Intraday market data study** manually on `main` with mode `probe`.
The job uses the two Alpaca secrets in `market-data-nonlive` for read-only
requests. It checks historical access without certifying point-in-time coverage.

## Configuration

`config/market-data/intraday-us.json` uses the following fields.

- `schema_version` is `qsl.market_data_config.v1` and `purpose` is `research`.
- `instrument_ids` lists QQQ, TQQQ, SQQQ, SOXX, SOXL and SOXS.
- `primary.provider` and `primary.feed` select Alpaca SIP. The reader accepts only
  the official HTTPS endpoint in `provider_options.alpaca.base_url`.
- `price_basis` is `raw_unadjusted`. The `regular` session in `session_scope`
  covers 09:30 inclusive to 16:00 exclusive in `market_timezone` (New York).
- `validation.expected_sessions` lists March 15–17, 2016, March 16–18, 2021
  and December 15–17, 2026.
- `quote_times` sets local samples at 10:00:05, 12:00:05 and 15:30:05.
  Each uses the last quote at or before that instant, up to
  `validation.max_age_seconds` (60 seconds) old.

## Published results

Only `intraday-summary.json` is uploaded, for 14 days. It reports UTC observation
time, status and request count including pagination and failed attempts.
Each symbol and year has day and quote counts, minimum and maximum daily
one-minute bar counts, missing minutes against 390 per checked session,
valid quotes out of nine, median and maximum spread in basis points of the
bid/ask midpoint, and median quote age in seconds. Empty sessions count as zero.
One-sided or crossed quotes are not valid. Unavailable statistics are null. Raw records and credentials stay out of logs
and artifacts.

Every request must end at least 16 minutes in the past. An HTTP or validation
failure stops the job without retry or feed change. The partial summary includes
a short error code. Only completed checks contribute to coverage statistics.
