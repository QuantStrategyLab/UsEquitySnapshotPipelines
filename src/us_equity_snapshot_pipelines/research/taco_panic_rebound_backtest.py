from __future__ import annotations

import math

import pandas as pd

try:
    from quant_strategy_plugins import taco_panic_rebound_backtest as _impl

    globals().update({name: getattr(_impl, name) for name in dir(_impl) if not name.startswith("__")})
    main = _impl.main
except ModuleNotFoundError:  # quant_strategy_plugins retired
    DEFAULT_TURNOVER_COST_BPS = 5.0

    def summarize_returns(
        returns: pd.Series,
        *,
        strategy_name: str,
        weights_history: pd.DataFrame | None = None,
        exposure_history: pd.DataFrame | None = None,
        trades: pd.DataFrame | None = None,
    ) -> dict[str, object]:
        clean = pd.to_numeric(returns, errors="coerce").dropna()
        if clean.empty:
            raise RuntimeError("No returns to summarize")
        equity = (1.0 + clean).cumprod()
        years = max((clean.index[-1] - clean.index[0]).days / 365.25, 1 / 365.25)
        total_return = float(equity.iloc[-1] - 1.0)
        cagr = float(equity.iloc[-1] ** (1.0 / years) - 1.0)
        drawdown = equity / equity.cummax() - 1.0
        max_drawdown = float(drawdown.min())
        volatility = float(clean.std(ddof=0) * math.sqrt(252))
        std = float(clean.std(ddof=0))
        sharpe = float(clean.mean() / std * math.sqrt(252)) if std else float("nan")
        calmar = float(cagr / abs(max_drawdown)) if max_drawdown < 0 else float("nan")

        turnover_per_year = float("nan")
        if weights_history is not None and not weights_history.empty:
            changes = weights_history.fillna(0.0).diff().fillna(0.0)
            if not changes.empty:
                changes.iloc[0] = 0.0
            turnover_per_year = float((0.5 * changes.abs().sum(axis=1)).sum() / years)

        avg_exposure = float("nan")
        max_exposure = float("nan")
        if exposure_history is not None and not exposure_history.empty:
            exposure = pd.to_numeric(exposure_history["target_exposure"], errors="coerce")
            avg_exposure = float(exposure.mean()) if exposure.notna().any() else float("nan")
            max_exposure = float(exposure.max()) if exposure.notna().any() else float("nan")

        return {
            "Strategy": strategy_name,
            "Start": str(clean.index[0].date()),
            "End": str(clean.index[-1].date()),
            "Total Return": total_return,
            "CAGR": cagr,
            "Max Drawdown": max_drawdown,
            "Volatility": volatility,
            "Sharpe": sharpe,
            "Calmar": calmar,
            "Trades": int(len(trades)) if trades is not None else 0,
            "Avg Exposure": avg_exposure,
            "Max Exposure": max_exposure,
            "Turnover/Year": turnover_per_year,
            "Final Equity": float(equity.iloc[-1]),
        }

    def main(*_args: object, **_kwargs: object) -> int:
        raise RuntimeError(
            "quant_strategy_plugins has been retired and is unavailable; "
            "legacy TACO backtest CLI requires an archived plugin environment."
        )

if __name__ == "__main__":
    raise SystemExit(main())
