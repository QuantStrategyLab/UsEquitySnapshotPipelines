from __future__ import annotations

try:
    from quant_strategy_plugins import taco_panic_rebound_overlay_compare as _impl

    globals().update({name: getattr(_impl, name) for name in dir(_impl) if not name.startswith("__")})
    main = _impl.main
except ModuleNotFoundError:  # quant_strategy_plugins retired
    DEFAULT_BENCHMARK_SYMBOL = "QQQ"
    DEFAULT_CASH_SYMBOL = "CASH"
    DEFAULT_PRICE_CRISIS_GUARD_MA_DAYS = 200
    DEFAULT_PRICE_CRISIS_GUARD_MA_SLOPE_DAYS = 20
    DEFAULT_SYNTHETIC_ATTACK_EXPENSE_RATE = 0.01

    def _retired_qsp(*_args: object, **_kwargs: object) -> object:
        raise RuntimeError(
            "quant_strategy_plugins has been retired and is unavailable; "
            "legacy TACO overlay compare requires an archived plugin environment."
        )

    add_synthetic_attack_close = _retired_qsp
    apply_price_crisis_guard_to_weights = _retired_qsp
    build_price_crisis_guard_signal = _retired_qsp
    build_tqqq_growth_income_base_weights = _retired_qsp
    main = _retired_qsp

if __name__ == "__main__":
    raise SystemExit(main())
