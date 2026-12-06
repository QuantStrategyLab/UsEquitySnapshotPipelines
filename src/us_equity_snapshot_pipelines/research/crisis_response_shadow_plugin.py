from __future__ import annotations

try:
    from quant_strategy_plugins.crisis_response_shadow_plugin import *  # noqa: F403
    from quant_strategy_plugins.crisis_response_shadow_plugin import main
except ModuleNotFoundError:  # quant_strategy_plugins retired
    def _retired_qsp(*_args: object, **_kwargs: object) -> object:
        raise RuntimeError(
            "quant_strategy_plugins has been retired and is unavailable; "
            "legacy plugin research modules require an archived plugin environment."
        )

    main = _retired_qsp

if __name__ == "__main__":
    raise SystemExit(main())
