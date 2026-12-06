from __future__ import annotations

from pathlib import Path

import pandas as pd

from ..pipelines.russell_1000_multi_factor_defensive_snapshot import read_table

try:
    from quant_strategy_plugins import taco_panic_rebound_research as _impl

    globals().update({name: getattr(_impl, name) for name in dir(_impl) if not name.startswith("__")})
    main = _impl.main
except ModuleNotFoundError:  # quant_strategy_plugins retired
    def price_history_to_close_matrix(price_history) -> pd.DataFrame:
        frame = (
            read_table(price_history)
            if isinstance(price_history, (str, Path))
            else pd.DataFrame(price_history).copy()
        )
        required = {"symbol", "as_of", "close"}
        missing = required - set(frame.columns)
        if missing:
            raise ValueError(f"price history missing required columns: {', '.join(sorted(missing))}")
        frame["symbol"] = frame["symbol"].astype(str).str.upper().str.strip()
        frame["as_of"] = pd.to_datetime(frame["as_of"], errors="coerce").dt.tz_localize(None).dt.normalize()
        frame["close"] = pd.to_numeric(frame["close"], errors="coerce")
        frame = frame.dropna(subset=["symbol", "as_of", "close"])
        if frame.empty:
            raise RuntimeError("No usable price history rows")
        close = frame.pivot_table(index="as_of", columns="symbol", values="close", aggfunc="last").sort_index()
        close.columns = close.columns.astype(str).str.upper()
        return close

    def main(*_args: object, **_kwargs: object) -> int:
        raise RuntimeError(
            "quant_strategy_plugins has been retired and is unavailable; "
            "legacy TACO research CLI requires an archived plugin environment."
        )

if __name__ == "__main__":
    raise SystemExit(main())
