# Intraday market data research

Dispatch **Intraday market data study** manually on `main`. The Linux job reads
Alpaca SIP with the two Alpaca secrets in `market-data-nonlive`. It places no
orders. Neither mode certifies point-in-time coverage or readiness to trade.

## Access probe

The default `probe` mode uses `config/market-data/intraday-us.json` for six
instruments and three sessions each in March 2016, March 2021 and December
2026. It checks raw minute bars from 09:30 through 15:59 New York time and
quotes at 10:00:05, 12:00:05 and 15:30:05. It never retries.

The summary includes UTC observation time, session and quote counts, minimum
and maximum bar counts, missing minutes against 390 per day, median quote age
and median and maximum full spread in midpoint basis points by symbol and year.

## Quoted-fill study

Select `study` for the frozen noise-area rule from January 4, 2016 through
the last full session at least two New York calendar days old. Signal bars use
split adjustment. Days with a 13:00 close end there and are not traded.
QQQ needs at least 380 bars including 15:59. Each signal needs
an opening bar by 09:34. Missing minutes carry the last close, initially the
first open. Even dropped days supply the next previous close.

After 14 eligible sessions, completed minutes determine half-hourly targets
from 10:00 through 15:30. A breakout must also clear VWAP. QQQ selects TQQQ
or SQQQ and SOXX selects SOXL or SOXS. Both directions buy at the ask and
sell at the bid with a 0.3 bp sale fee. The flat order is at 15:58.

Use the latest quote at decision plus 5 seconds or 60 seconds for the slow
case. Both modes reject crossed or one-sided books and quotes over 60 seconds
old. Skip unfilled entries and force missed exits at the next check. Retry a
missed final exit at 15:59:05 (base only) and 16:00. Otherwise apply a 1%
penalty to the last usable post-entry bid or, if absent, the entry fill.
More than five penalized base exits makes the pair INVALID.

The study reports coverage, fill exceptions, trades, mean half-spreads per
filled side by ETF and year, compounded yearly returns, CAGR, Sharpe, t and
drawdown. It includes separate legs, slow fills, an extra 1 bp per side,
results since June 2024, exclusion of the ten best days and a daily mix of
80% signal ETF and 20% strategy. Annualization uses 252 evaluated sessions.
All eight checks must pass for record-only consideration. FAIL drops the pair.

## Output and failures

Only `intraday-summary.json` is uploaded, for 14 days. Progress shows the pair,
year, evaluated sessions and cumulative requests. No raw market records,
daily returns or credentials are published. All requests end at least 16
minutes in the past. Study requests retry transport errors, HTTP 429 and 5xx
after 5, 20 and 60 seconds. The summary counts attempts and study retries.
A fatal error publishes a short code and coverage, with no study performance.
