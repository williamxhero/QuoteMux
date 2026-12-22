from platform_models import (
    StockDailyNoTradeItem,
    StockDividendSourceNativeItem,
    StockMoneyFlowSourceNativeItem,
    StockPytdxFinanceInfoItem,
    StockPytdxXdxrItem,
    StockTransactionItem,
    StockVolumeRatioSourceNativeItem,
)
from quotemux.capabilities.inventory import get_capability_definition
from quotemux.store.default_update_policy import get_capability_update_policy_default


CANDIDATE_CAPABILITIES = (
    "stocks.indicators.money_flow.source_native",
    "stocks.indicators.dividend_source_native",
    "stocks.indicators.volume_ratio_source_native",
    "stocks.indicators.daily_market_value_derived_candidate",
    "stocks.indicators.daily_valuation_pytdx_derived_candidate",
    "stocks.finance.pytdx_finance_info_source_native",
    "stocks.corporate_actions.pytdx_xdxr_source_native",
    "stocks.trades.transactions",
)


def test_new_platform_models_accept_provider_field_shapes() -> None:
    models = (
        StockDailyNoTradeItem(code="000001", trade_time="2026-11-19"),
        StockTransactionItem(
            code="000001",
            trade_date="2026-11-19",
            trade_time="09:30:01",
            sequence=0,
            price=10.0,
            volume_lots=100,
            buyorsell=5,
        ),
        StockMoneyFlowSourceNativeItem(
            code="000001",
            trade_date="2026-11-19",
            source="candidate",
        ),
        StockDividendSourceNativeItem(
            code="000001",
            trade_date="2026-11-19",
            source="candidate",
            candidate_field="cash_dividend_per_share",
        ),
        StockVolumeRatioSourceNativeItem(
            code="000001",
            trade_date="2026-11-19",
            source="candidate",
        ),
        StockPytdxFinanceInfoItem(
            code="000001",
            market="sz",
            target_date="2026-11-19",
            source="pytdx",
            updated_date="2026-11-18",
            updated_on_or_before_target=True,
            raw_finance_info={"zongguben": 1000},
        ),
        StockPytdxXdxrItem(
            code="000001",
            market="sz",
            trade_date="2026-11-19",
            source="pytdx",
            last_capital_change_event_date="2026-01-01",
            target_date_asof_candidate=True,
            source_event_count=1,
        ),
    )
    assert len(models) == 7
    assert all(model.model_dump() for model in models)


def test_candidate_capabilities_are_not_in_formal_source_order_or_capture() -> None:
    for capability_id in CANDIDATE_CAPABILITIES:
        definition = get_capability_definition(capability_id)
        policy = get_capability_update_policy_default(capability_id)
        assert definition.default_source_order == ()
        assert policy.capture_enabled is False


def test_no_trade_capability_is_internal_a_stock_data_only() -> None:
    definition = get_capability_definition("stocks.quotes.daily_no_trade")
    policy = get_capability_update_policy_default("stocks.quotes.daily_no_trade")
    assert definition.allowed_packages == ("a_stock_data",)
    assert definition.default_source_order == ("a_stock_data",)
    assert policy.capture_enabled is False
