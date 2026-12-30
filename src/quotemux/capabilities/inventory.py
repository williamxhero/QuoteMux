from __future__ import annotations

from dataclasses import dataclass

MODE_AUTO = "auto"
MODE_DEGRADED = "degraded"
MODE_A2_ONLY = "a2_only"

RESULT_SHAPE_SINGLE_RECORD = "single_record"
RESULT_SHAPE_KEYED_RECORDS = "keyed_records"
RESULT_SHAPE_TIME_SERIES = "time_series"
RESULT_SHAPE_REFERENCE_TABLE = "reference_table"
RESULT_SHAPE_EVENT_STREAM = "event_stream"
RESULT_SHAPE_RAW_PASSTHROUGH = "raw_passthrough"

MERGE_STRATEGY_FIRST_SUCCESS = "first_success"
MERGE_STRATEGY_PRIORITY_FALLBACK = "priority_fallback"
MERGE_STRATEGY_FRESHEST_WINS = "freshest_wins"
MERGE_STRATEGY_FIELD_CONSENSUS = "field_consensus"
MERGE_STRATEGY_APPEND_DEDUPE = "append_dedupe"

SUPPORT_LEVEL_NATIVE = "native"
SUPPORT_LEVEL_DERIVED = "derived"
SUPPORT_LEVEL_STATIC = "static"
SUPPORT_LEVEL_LOCAL_DB = "local_db"
SUPPORT_LEVEL_IMPORT_ONLY = "import_only"
DEFAULT_FRESHNESS_SECONDS = 365 * 86400


@dataclass(frozen=True)
class CapabilityDefinition:
    capability_id: str
    api_paths: tuple[str, ...]
    result_shape: str
    key_fields: tuple[str, ...]
    default_merge_strategy: str
    allowed_packages: tuple[str, ...]
    default_source_order: tuple[str, ...]
    policy_mode: str
    freshness_seconds: int
    store_enabled: bool


@dataclass(frozen=True)
class PublicApiCapabilityBinding:
    api_path: str
    capability_ids: tuple[str, ...]


PUBLIC_API_CAPABILITY_BINDINGS = (
    PublicApiCapabilityBinding("/api/futures/contracts", ("futures.contracts.catalog",)),
    PublicApiCapabilityBinding("/api/futures/contracts/main-mapping", ("futures.contracts.main_mapping",)),
    PublicApiCapabilityBinding("/api/futures/contracts/realtime", ("futures.quotes.contract.realtime",)),
    PublicApiCapabilityBinding("/api/futures/quotes/1m", ("futures.quotes.back_adjusted_continuous.1m", "futures.quotes.main_continuous.1m")),
    PublicApiCapabilityBinding("/api/futures/quotes/realtime", ("futures.quotes.main_continuous.realtime",)),
    PublicApiCapabilityBinding("/api/futures/coverage", ("futures.quotes.back_adjusted_continuous.1m", "futures.quotes.main_continuous.1m")),
    PublicApiCapabilityBinding("/api/funds/etfs", ("funds.etf.catalog",)),
    PublicApiCapabilityBinding("/api/funds/etfs/quotes/daily", ("funds.etf.quotes.daily",)),
    PublicApiCapabilityBinding("/api/stocks/quotes", ("stocks.quotes.intraday", "stocks.quotes.daily")),
    PublicApiCapabilityBinding("/api/stocks/quotes/query", ("stocks.quotes.intraday", "stocks.quotes.daily")),
    PublicApiCapabilityBinding("/api/stocks/quotes/daily-window/query", ("stocks.quotes.daily", "stocks.catalog", "markets.calendar.trading")),
    PublicApiCapabilityBinding("/api/stocks/quotes/daily-snapshot", ("stocks.quotes.daily_snapshot",)),
    PublicApiCapabilityBinding("/api/stocks/quotes/daily-local-window", ("stocks.quotes.daily",)),
    PublicApiCapabilityBinding("/api/stocks/catalog", ("stocks.catalog",)),
    PublicApiCapabilityBinding("/api/stocks/catalog/archive", ("stocks.catalog.archive",)),
    PublicApiCapabilityBinding("/api/stocks/{code}/profile/basic", ("stocks.profile.basic",)),
    PublicApiCapabilityBinding("/api/stocks/{code}/profile", ("stocks.profile.company",)),
    PublicApiCapabilityBinding("/api/stocks/{code}/profile/name-history", ("stocks.profile.name_history",)),
    PublicApiCapabilityBinding("/api/stocks/{code}/profile/managers", ("stocks.profile.managers",)),
    PublicApiCapabilityBinding("/api/stocks/{code}/profile/management-rewards", ("stocks.profile.management_rewards",)),
    PublicApiCapabilityBinding("/api/stocks/{code}/signals/hl", ("stocks.signals.hl",)),
    PublicApiCapabilityBinding("/api/stocks/signals/limit-order-amount", ("stocks.signals.limit_order_amount",)),
    PublicApiCapabilityBinding("/api/admin/capture/limit-order-amount/run-today", ("stocks.signals.limit_order_amount",)),
    PublicApiCapabilityBinding("/api/stocks/{code}/signals/nine-turn", ("stocks.signals.nine_turn",)),
    PublicApiCapabilityBinding("/api/stocks/{code}/factors/adj", ("stocks.factors.adj",)),
    PublicApiCapabilityBinding("/api/stocks/{code}/factors/technical", ("stocks.factors.technical",)),
    PublicApiCapabilityBinding("/api/stocks/factors/strategy-window", ("stocks.factors.strategy_window",)),
    PublicApiCapabilityBinding("/api/stocks/{code}/indicators/money-flow", ("stocks.indicators.money_flow",)),
    PublicApiCapabilityBinding("/api/stocks/indicators/money-flow/batch", ("stocks.indicators.money_flow.batch",)),
    PublicApiCapabilityBinding("/api/stocks/indicators/money-flow/snapshot", ("stocks.indicators.money_flow.snapshot",)),
    PublicApiCapabilityBinding("/api/stocks/indicators/margin/snapshot", ("stocks.indicators.margin.snapshot",)),
    PublicApiCapabilityBinding("/api/stocks/finance/express/snapshot", ("stocks.finance.express.snapshot",)),
    PublicApiCapabilityBinding("/api/stocks/finance/forecasts/snapshot", ("stocks.finance.forecasts.snapshot",)),
    PublicApiCapabilityBinding("/api/stocks/indicators/ah-comparisons", ("stocks.indicators.ah_comparisons",)),
    PublicApiCapabilityBinding("/api/stocks/indicators/daily-basic", ("stocks.indicators.daily_basic",)),
    PublicApiCapabilityBinding("/api/stocks/indicators/daily-valuation", ("stocks.indicators.daily_valuation",)),
    PublicApiCapabilityBinding("/api/stocks/indicators/daily-market-value", ("stocks.indicators.daily_market_value",)),
    PublicApiCapabilityBinding("/api/stocks/indicators/risk-flags", ("stocks.indicators.risk_flags",)),
    PublicApiCapabilityBinding("/api/stocks/{code}/indicators/premarket", ("stocks.indicators.premarket",)),
    PublicApiCapabilityBinding("/api/stocks/{code}/indicators/chip-distribution", ("stocks.indicators.chip_distribution",)),
    PublicApiCapabilityBinding("/api/stocks/{code}/indicators/chip-performance", ("stocks.indicators.chip_performance",)),
    PublicApiCapabilityBinding("/api/stocks/finance/statements", ("stocks.finance.statements",)),
    PublicApiCapabilityBinding("/api/stocks/finance/indicators", ("stocks.finance.indicators",)),
    PublicApiCapabilityBinding("/api/stocks/finance/pit/raw-period", ("stocks.finance.pit.raw.period",)),
    PublicApiCapabilityBinding("/api/stocks/{code}/finance/audits", ("stocks.finance.audits",)),
    PublicApiCapabilityBinding("/api/stocks/{code}/finance/disclosure-dates", ("stocks.finance.disclosure_dates",)),
    PublicApiCapabilityBinding("/api/stocks/{code}/finance/express", ("stocks.finance.express",)),
    PublicApiCapabilityBinding("/api/stocks/{code}/finance/forecasts", ("stocks.finance.forecasts",)),
    PublicApiCapabilityBinding("/api/stocks/{code}/finance/main-business", ("stocks.finance.main_business",)),
    PublicApiCapabilityBinding("/api/stocks/{code}/corporate-actions/dividends", ("stocks.corporate_actions.dividends",)),
    PublicApiCapabilityBinding("/api/stocks/{code}/corporate-actions/repurchases", ("stocks.corporate_actions.repurchases",)),
    PublicApiCapabilityBinding("/api/stocks/{code}/corporate-actions/rights-issues", ("stocks.corporate_actions.rights_issues",)),
    PublicApiCapabilityBinding("/api/stocks/{code}/corporate-actions/share-changes", ("stocks.corporate_actions.share_changes",)),
    PublicApiCapabilityBinding("/api/stocks/{code}/corporate-actions/unlock-schedules", ("stocks.corporate_actions.unlock_schedules",)),
    PublicApiCapabilityBinding("/api/stocks/{code}/ownership/ccass-holdings", ("stocks.ownership.ccass_holdings",)),
    PublicApiCapabilityBinding("/api/stocks/{code}/ownership/ccass-holding-details", ("stocks.ownership.ccass_holding_details",)),
    PublicApiCapabilityBinding("/api/stocks/{code}/ownership/hk-connect-holdings", ("stocks.ownership.hk_connect_holdings",)),
    PublicApiCapabilityBinding("/api/stocks/{code}/ownership/pledges/stats", ("stocks.ownership.pledges.stats",)),
    PublicApiCapabilityBinding("/api/stocks/{code}/ownership/pledges/details", ("stocks.ownership.pledges.details",)),
    PublicApiCapabilityBinding("/api/stocks/{code}/ownership/shareholders/count", ("stocks.ownership.shareholders.count",)),
    PublicApiCapabilityBinding("/api/stocks/{code}/ownership/shareholders/changes", ("stocks.ownership.shareholders.changes",)),
    PublicApiCapabilityBinding("/api/stocks/{code}/ownership/shareholders/top10", ("stocks.ownership.shareholders.top10",)),
    PublicApiCapabilityBinding("/api/stocks/{code}/ownership/shareholders/top10-float", ("stocks.ownership.shareholders.top10_float",)),
    PublicApiCapabilityBinding("/api/stocks/{code}/research/reports", ("stocks.research.reports",)),
    PublicApiCapabilityBinding("/api/stocks/{code}/research/surveys", ("stocks.research.surveys",)),
    PublicApiCapabilityBinding("/api/stocks/reference/bse-code-mappings", ("stocks.reference.bse_code_mappings",)),
    PublicApiCapabilityBinding("/api/stocks/reference/hk-connect-targets", ("stocks.reference.hk_connect_targets",)),
    PublicApiCapabilityBinding("/api/stocks/{code}/quotes/auctions", ("stocks.quotes.auctions",)),
    PublicApiCapabilityBinding("/api/concepts/quotes", ("concepts.quotes.daily",)),
    PublicApiCapabilityBinding("/api/concepts/quotes/daily-snapshot", ("concepts.quotes.daily",)),
    PublicApiCapabilityBinding("/api/concepts/catalog", ("concepts.catalog",)),
    PublicApiCapabilityBinding("/api/concepts/{concept_id}/profile", ("concepts.profile",)),
    PublicApiCapabilityBinding("/api/concepts/{concept_id}/members", ("concepts.members",)),
    PublicApiCapabilityBinding("/api/concepts/{concept_id}/members/history", ("concepts.members.history",)),
    PublicApiCapabilityBinding("/api/concepts/{concept_id}/indicators/money-flow", ("concepts.indicators.money_flow",)),
    PublicApiCapabilityBinding("/api/concepts/indicators/money-flow", ("concepts.indicators.money_flow.snapshot",)),
    PublicApiCapabilityBinding("/api/concepts/reference/categories", ("concepts.reference.categories",)),
    PublicApiCapabilityBinding("/api/concepts/alias/resolve", ("concepts.alias.resolve",)),
    PublicApiCapabilityBinding("/api/concepts/alias/groups", ("concepts.alias.groups",)),
    PublicApiCapabilityBinding("/api/concepts/alias/groups/{concept_id}", ("concepts.alias.groups",)),
    PublicApiCapabilityBinding("/api/indexes/catalog", ("indexes.catalog",)),
    PublicApiCapabilityBinding("/api/indexes/{index_code}/profile", ("indexes.profile",)),
    PublicApiCapabilityBinding("/api/indexes/quotes", ("indexes.quotes.daily",)),
    PublicApiCapabilityBinding("/api/indexes/{index_code}/members", ("indexes.members",)),
    PublicApiCapabilityBinding("/api/markets/calendar/trading", ("markets.calendar.trading",)),
    PublicApiCapabilityBinding("/api/markets/calendar/trading/previous", ("markets.calendar.trading.previous",)),
    PublicApiCapabilityBinding("/api/markets/calendar/trading/next", ("markets.calendar.trading.next",)),
    PublicApiCapabilityBinding("/api/markets/calendar/trading/yearly", ("markets.calendar.trading.yearly",)),
    PublicApiCapabilityBinding("/api/markets/indicators/main-capital-flow", ("markets.indicators.main_capital_flow",)),
    PublicApiCapabilityBinding("/api/markets/connect/capital-flow", ("markets.connect.capital_flow",)),
    PublicApiCapabilityBinding("/api/markets/connect/quotas", ("markets.connect.quotas",)),
    PublicApiCapabilityBinding("/api/markets/connect/active-top10", ("markets.connect.active_top10",)),
    PublicApiCapabilityBinding("/api/markets/events/block-trades", ("markets.events.block_trades",)),
    PublicApiCapabilityBinding("/api/markets/participants/dragon-tiger", ("markets.participants.dragon_tiger",)),
    PublicApiCapabilityBinding("/api/markets/participants/dragon-tiger/institutions", ("markets.participants.dragon_tiger.institutions",)),
    PublicApiCapabilityBinding("/api/markets/participants/hot-money", ("markets.participants.hot_money",)),
    PublicApiCapabilityBinding("/api/markets/participants/hot-money/details", ("markets.participants.hot_money.details",)),
    PublicApiCapabilityBinding("/api/markets/trading/open-auctions", ("markets.trading.open_auctions",)),
    PublicApiCapabilityBinding("/api/markets/trading/sessions", ("markets.trading.sessions",)),
    PublicApiCapabilityBinding("/api/markets/events/news", ("markets.events.news",)),
    PublicApiCapabilityBinding("/api/rankings/research/reports", ("rankings.research.reports",)),
    PublicApiCapabilityBinding("/api/rankings/research/broker-monthly-picks", ("rankings.research.broker_monthly_picks",)),
)

LEGACY_CAPABILITY_ALIASES = {
    "concepts.money_flow": "concepts.indicators.money_flow",
    "concepts.quotes": "concepts.quotes.daily",
    "concepts.reference": "concepts.reference.categories",
    "indexes.quotes": "indexes.quotes.daily",
    "stocks.quotes": "stocks.quotes.daily",
    "markets.trading_calendar": "markets.calendar.trading",
    "reference.stock_basic": "stocks.profile.basic",
    "stocks.daily_snapshot": "stocks.quotes.daily_snapshot",
    "stocks.money_flow": "stocks.indicators.money_flow",
}

# ?????????? capability ??????????????????????
DERIVED_CAPABILITY_BASE_IDS = {
    "markets.calendar.trading.next": "markets.calendar.trading",
    "markets.calendar.trading.previous": "markets.calendar.trading",
    "markets.calendar.trading.yearly": "markets.calendar.trading",
}

STORE_TARGET_CAPABILITIES = {
    "boards.quotes.daily",
    "stocks.quotes.intraday",
    "stocks.quotes.daily",
    "stocks.quotes.daily_snapshot",
    "funds.etf.quotes.daily",
    "stocks.signals.limit_order_amount",
    "indexes.quotes.daily",
    "markets.calendar.trading",
    "markets.events.news",
}

INTERNAL_CAPABILITY_IDS = (
    "boards.catalog",
    "boards.members.history",
    "boards.quotes.daily",
    "funds.etf.profile",
    "stocks.factors.adj.snapshot",
    "stocks.indicators.price_band_snapshot",
    "stocks.indicators.money_flow.source_native",
    "stocks.indicators.dividend_source_native",
    "stocks.indicators.volume_ratio_source_native",
    "stocks.indicators.daily_market_value_derived_candidate",
    "stocks.indicators.daily_valuation_pytdx_derived_candidate",
    "stocks.finance.pytdx_finance_info_source_native",
    "stocks.corporate_actions.pytdx_xdxr_source_native",
    "stocks.finance.report_disclosures",
    "stocks.trades.transactions",
    "stocks.quotes.daily_no_trade",
    "stocks.quotes.daily_candidate_partial",
    "stocks.suspension_status.source_native",
    "stocks.catalog.authority.replay",
)

_API_PATHS_BY_CAPABILITY: dict[str, list[str]] = {}
for binding in PUBLIC_API_CAPABILITY_BINDINGS:
    for capability_id in binding.capability_ids:
        _API_PATHS_BY_CAPABILITY.setdefault(capability_id, []).append(binding.api_path)


def _default_merge_strategy(result_shape: str) -> str:
    if result_shape == RESULT_SHAPE_EVENT_STREAM:
        return MERGE_STRATEGY_APPEND_DEDUPE
    if result_shape == RESULT_SHAPE_TIME_SERIES:
        return MERGE_STRATEGY_APPEND_DEDUPE
    if result_shape == RESULT_SHAPE_REFERENCE_TABLE:
        return MERGE_STRATEGY_PRIORITY_FALLBACK
    if result_shape == RESULT_SHAPE_SINGLE_RECORD:
        return MERGE_STRATEGY_PRIORITY_FALLBACK
    return MERGE_STRATEGY_FIELD_CONSENSUS


def _infer_result_shape(capability_id: str) -> str:
    if capability_id in {"stocks.indicators.dividend_source_native", "stocks.indicators.volume_ratio_source_native"}:
        return RESULT_SHAPE_KEYED_RECORDS
    if capability_id in {"stocks.indicators.daily_market_value_derived_candidate", "stocks.indicators.daily_valuation_pytdx_derived_candidate"}:
        return RESULT_SHAPE_KEYED_RECORDS
    if capability_id in {"stocks.finance.pytdx_finance_info_source_native", "stocks.corporate_actions.pytdx_xdxr_source_native"}:
        return RESULT_SHAPE_KEYED_RECORDS
    if capability_id == "futures.contracts.catalog":
        return RESULT_SHAPE_REFERENCE_TABLE
    if capability_id in {"futures.contracts.main_mapping", "futures.quotes.contract.realtime"}:
        return RESULT_SHAPE_KEYED_RECORDS
    if capability_id == "futures.quotes.main_continuous.realtime":
        return RESULT_SHAPE_KEYED_RECORDS
    if capability_id == "markets.events.news":
        return RESULT_SHAPE_EVENT_STREAM
    if capability_id == "stocks.factors.strategy_window":
        return RESULT_SHAPE_TIME_SERIES
    if capability_id == "stocks.trades.transactions":
        return RESULT_SHAPE_TIME_SERIES
    if capability_id == "concepts.alias.resolve":
        return RESULT_SHAPE_SINGLE_RECORD
    if capability_id.endswith(".basic") or capability_id.endswith(".company") or capability_id in {"concepts.profile", "indexes.profile"}:
        return RESULT_SHAPE_SINGLE_RECORD
    if capability_id.endswith(".catalog") or capability_id.endswith(".archive") or capability_id.startswith("stocks.reference.") or capability_id in {"concepts.reference.categories", "markets.trading.sessions", "indexes.catalog"}:
        return RESULT_SHAPE_REFERENCE_TABLE
    if (
        ".quotes." in capability_id
        or capability_id.endswith(".quotes.daily")
        or capability_id.endswith(".money_flow")
        or capability_id.endswith(".snapshot")
        or capability_id.startswith("stocks.finance.")
        or capability_id.startswith("stocks.ownership.")
        or capability_id.startswith("stocks.research.")
        or capability_id.startswith("stocks.corporate_actions.")
        or capability_id.startswith("markets.calendar.")
        or capability_id.startswith("markets.indicators.")
        or capability_id.startswith("markets.connect.")
        or capability_id.startswith("markets.events.block_trades")
        or capability_id.startswith("markets.participants.")
        or capability_id.startswith("markets.trading.open_auctions")
    ):
        return RESULT_SHAPE_TIME_SERIES
    return RESULT_SHAPE_KEYED_RECORDS


def _infer_key_fields(capability_id: str) -> tuple[str, ...]:
    if capability_id == "stocks.indicators.dividend_source_native":
        return ("code", "trade_date", "source", "candidate_field")
    if capability_id == "stocks.indicators.volume_ratio_source_native":
        return ("code", "trade_date", "source")
    if capability_id == "stocks.indicators.daily_market_value_derived_candidate":
        return ("code", "trade_date")
    if capability_id == "stocks.indicators.daily_valuation_pytdx_derived_candidate":
        return ("code", "trade_date")
    if capability_id == "stocks.finance.pytdx_finance_info_source_native":
        return ("code", "target_date", "source")
    if capability_id == "stocks.corporate_actions.pytdx_xdxr_source_native":
        return ("code", "trade_date", "source")
    if capability_id == "futures.contracts.catalog":
        return ("provider_symbol",)
    if capability_id == "futures.contracts.main_mapping":
        return ("product_code", "exchange")
    if capability_id == "futures.quotes.contract.realtime":
        return ("provider_symbol",)
    if capability_id == "futures.quotes.main_continuous.realtime":
        return ("product_code", "exchange", "quote_time")
    if capability_id.startswith("futures.quotes."):
        return ("product_code", "exchange", "series_type", "bar_time")
    if capability_id == "boards.catalog":
        return ("board_code",)
    if capability_id == "boards.members.history":
        return ("board_code", "code", "effective_date", "action")
    if capability_id == "funds.etf.quotes.daily":
        return ("ts_code", "trade_date")
    if capability_id == "funds.etf.catalog":
        return ("ts_code",)
    if capability_id == "funds.etf.profile":
        return ("code",)
    if capability_id.startswith("stocks.quotes."):
        return ("code", "trade_time", "freq")
    if capability_id == "stocks.trades.transactions":
        return ("code", "trade_date", "sequence")
    if capability_id in {"stocks.indicators.money_flow", "stocks.indicators.money_flow.snapshot"}:
        return ("code", "trade_date", "view")
    if capability_id.startswith("stocks.profile."):
        return ("code",)
    if capability_id == "stocks.finance.report_disclosures":
        return ("code", "evidence_id")
    if capability_id.startswith("stocks.finance.statements"):
        return ("code", "report_period", "report_type")
    if capability_id == "stocks.finance.express.snapshot":
        return ("code", "report_period", "announce_date")
    if capability_id == "stocks.finance.forecasts.snapshot":
        return ("code", "report_period", "announce_date", "forecast_type")
    if capability_id.startswith("stocks.finance.") or capability_id.startswith("stocks.ownership.") or capability_id.startswith("stocks.corporate_actions.") or capability_id.startswith("stocks.research.") or capability_id.startswith("stocks.indicators.") or capability_id.startswith("stocks.signals.") or capability_id.startswith("stocks.factors."):
        return ("code", "trade_date")
    if capability_id.startswith("concepts.quotes."):
        return ("concept_id", "trade_time", "freq")
    if capability_id.startswith("boards.quotes."):
        return ("board_code", "trade_time", "freq")
    if capability_id == "concepts.indicators.money_flow":
        return ("concept_id", "trade_date", "scope")
    if capability_id == "concepts.indicators.money_flow.snapshot":
        return ("concept_id", "trade_date", "scope")
    if capability_id.startswith("concepts.members"):
        return ("concept_id", "code")
    if capability_id.startswith("concepts."):
        return ("concept_id",)
    if capability_id == "concepts.alias.resolve":
        return ("concept_id",)
    if capability_id == "concepts.alias.groups":
        return ("concept_id",)
    if capability_id.startswith("indexes.quotes."):
        return ("index_code", "trade_time", "freq")
    if capability_id == "indexes.members":
        return ("index_code", "code")
    if capability_id.startswith("indexes."):
        return ("index_code",)
    if capability_id.startswith("markets.calendar."):
        return ("exchange", "trade_date")
    if capability_id.startswith("markets.events.news"):
        return ("event_id",)
    if capability_id.startswith("markets.") or capability_id.startswith("rankings."):
        return ("trade_date",)
    if capability_id.startswith("stocks.catalog"):
        return ("code",)
    if capability_id.startswith("stocks.reference."):
        return ("code",)
    return ("id",)


def _infer_allowed_packages(capability_id: str) -> tuple[str, ...]:
    if capability_id == "stocks.catalog.authority.replay":
        return ("exchange_official",)
    if capability_id == "stocks.quotes.daily_candidate_partial":
        return ("historical_partial_candidate",)
    if capability_id == "stocks.suspension_status.source_native":
        return ("historical_candidate",)
    if capability_id == "stocks.quotes.daily_no_trade":
        return ("a_stock_data",)
    if capability_id == "stocks.indicators.price_band_snapshot":
        return ("a_stock_data",)
    if capability_id == "stocks.trades.transactions":
        return ("mootdx",)
    if capability_id in {
        "futures.contracts.catalog",
        "futures.contracts.main_mapping",
        "futures.quotes.contract.realtime",
    }:
        return ("shinny_tqsdk",)
    if capability_id == "futures.quotes.main_continuous.realtime":
        return ("shinny_tqsdk",)
    if capability_id == "futures.quotes.main_continuous.1m":
        return ("shinny_edb",)
    if capability_id == "futures.quotes.back_adjusted_continuous.1m":
        return ()
    if capability_id == "stocks.finance.report_disclosures":
        return ("cninfo_evidence",)
    if capability_id in {"boards.catalog", "boards.members.history"}:
        return ("tushare",)
    if capability_id == "funds.etf.quotes.daily":
        return ("tushare", "akshare", "efinance")
    if capability_id == "funds.etf.catalog":
        return ("tushare",)
    if capability_id == "funds.etf.profile":
        return ("eastmoney_official",)
    if capability_id in DERIVED_CAPABILITY_BASE_IDS or capability_id == "stocks.factors.strategy_window":
        return ("derived_core",)
    if capability_id.startswith("concepts.alias."):
        return ("derived_core",)
    if capability_id == "boards.quotes.daily":
        return ("derived_core",)
    if capability_id == "stocks.quotes.intraday":
        return ("opentdx", "mootdx", "efinance", "akshare", "tushare")
    if capability_id == "stocks.quotes.daily":
        return (
            "tushare",
            "efinance",
            "mootdx",
            "akshare",
            "opentdx",
            "a_stock_data",
            "free_stockdb",
            "historical_candidate",
        )
    if capability_id == "indexes.quotes.daily":
        return ("tushare", "akshare", "mootdx", "opentdx")
    if capability_id == "stocks.quotes.daily_snapshot":
        return ("tushare", "efinance", "mootdx", "akshare", "opentdx", "a_stock_data")
    if capability_id in {"indexes.members"}:
        return ("tushare", "efinance", "mootdx", "akshare")
    if capability_id.startswith("markets.calendar."):
        return ("tushare", "akshare")
    if capability_id in {"stocks.indicators.money_flow", "stocks.indicators.money_flow.batch", "stocks.indicators.money_flow.snapshot", "stocks.indicators.money_flow.source_native", "stocks.indicators.dividend_source_native", "stocks.indicators.volume_ratio_source_native", "stocks.indicators.daily_market_value_derived_candidate", "stocks.indicators.daily_valuation_pytdx_derived_candidate", "stocks.indicators.margin.snapshot", "stocks.finance.pytdx_finance_info_source_native", "stocks.corporate_actions.pytdx_xdxr_source_native"}:
        if capability_id == "stocks.indicators.money_flow.source_native":
            return ("historical_candidate",)
        if capability_id == "stocks.indicators.dividend_source_native":
            return ("historical_candidate",)
        if capability_id == "stocks.indicators.volume_ratio_source_native":
            return ("historical_candidate",)
        if capability_id == "stocks.indicators.daily_market_value_derived_candidate":
            return ("historical_candidate",)
        if capability_id == "stocks.indicators.daily_valuation_pytdx_derived_candidate":
            return ("historical_candidate",)
        if capability_id in {"stocks.finance.pytdx_finance_info_source_native", "stocks.corporate_actions.pytdx_xdxr_source_native"}:
            return ("historical_candidate",)
        return ("tushare", "akshare")
    if capability_id in {"stocks.finance.express.snapshot", "stocks.finance.forecasts.snapshot"}:
        return ("tushare",)
    if capability_id == "stocks.finance.pit.raw.period":
        return ("tushare",)
    if capability_id == "concepts.indicators.money_flow":
        return ("akshare", "tushare", "derived_core")
    if capability_id == "concepts.members":
        return ("crawler_provider", "derived_core", "tushare", "akshare")
    if capability_id == "concepts.indicators.money_flow.snapshot":
        return ("tushare", "akshare", "derived_core")
    if capability_id in {"concepts.catalog", "concepts.profile", "concepts.reference.categories"}:
        if capability_id == "concepts.catalog":
            return ("crawler_provider", "tushare", "akshare")
        return ("tushare", "akshare")
    if capability_id == "concepts.quotes.daily":
        return ("crawler_provider", "tushare", "efinance", "akshare", "derived_core")
    if capability_id in {"markets.connect.capital_flow", "markets.events.block_trades", "markets.indicators.main_capital_flow", "markets.participants.dragon_tiger.institutions", "markets.trading.open_auctions"}:
        return ("tushare", "akshare")
    if capability_id == "markets.participants.hot_money.details":
        return ("akshare", "tushare")
    if capability_id == "stocks.quotes.auctions":
        return ("akshare", "tushare")
    if capability_id == "markets.participants.dragon_tiger":
        return ("tushare", "akshare", "efinance")
    if capability_id == "stocks.finance.express":
        return ("efinance", "tushare", "akshare")
    if capability_id == "stocks.finance.indicators":
        return ("tushare", "akshare", "efinance")
    if capability_id == "rankings.research.reports":
        return ("akshare", "tushare")
    if capability_id == "stocks.research.reports":
        return ("akshare", "tushare")
    if capability_id in {"stocks.finance.disclosure_dates", "stocks.finance.forecasts", "stocks.finance.main_business", "stocks.finance.statements", "stocks.profile.company", "stocks.research.surveys"}:
        return ("tushare", "akshare")
    if capability_id in {
        "stocks.corporate_actions.dividends",
        "stocks.corporate_actions.repurchases",
        "stocks.corporate_actions.rights_issues",
        "stocks.corporate_actions.share_changes",
        "stocks.corporate_actions.unlock_schedules",
        "stocks.ownership.hk_connect_holdings",
        "stocks.ownership.pledges.details",
        "stocks.ownership.pledges.stats",
    }:
        return ("tushare", "akshare")
    if capability_id in {"stocks.ownership.shareholders.top10", "stocks.ownership.shareholders.top10_float"}:
        return ("akshare", "tushare")
    if capability_id == "stocks.ownership.shareholders.changes":
        return ("derived_core", "tushare", "akshare")
    if capability_id == "stocks.ownership.shareholders.count":
        return ("tushare", "akshare", "efinance")
    if capability_id == "stocks.signals.hl":
        return ("derived_core", "tushare", "opentdx", "efinance", "mootdx", "akshare")
    if capability_id == "stocks.signals.limit_order_amount":
        return ("crawler_provider", "akshare")
    if capability_id == "stocks.signals.nine_turn":
        return ("tushare", "derived_core")
    if capability_id == "stocks.factors.technical":
        return ("derived_core", "tushare")
    if capability_id == "markets.connect.quotas":
        return ("tushare",)
    if capability_id == "markets.events.news":
        return ("akshare",)
    if capability_id in {
        "stocks.catalog",
        "stocks.profile.basic",
        "stocks.profile.name_history",
        "concepts.profile",
        "concepts.members.history",
        "concepts.indicators.money_flow.snapshot",
        "concepts.reference.categories",
        "indexes.catalog",
        "indexes.profile",
        "markets.trading.sessions",
    }:
        return ("tushare",)
    if capability_id == "stocks.factors.adj":
        return ("tushare", "akshare")
    return ("tushare",)


def _infer_source_order(capability_id: str) -> tuple[str, ...]:
    if capability_id == "stocks.catalog.authority.replay":
        return ("exchange_official",)
    if capability_id == "stocks.suspension_status.source_native":
        # Explicit development/backtest candidate capability. It must never
        # participate in a formal source order.
        return ()
    if capability_id == "stocks.quotes.daily_candidate_partial":
        # Explicit development/backtest candidate capability. It must never
        # participate in the formal daily source order.
        return ()
    if capability_id == "stocks.indicators.price_band_snapshot":
        return ("a_stock_data",)
    if capability_id == "stocks.indicators.money_flow.source_native":
        # Explicitly requested candidate research capability. It must never
        # participate in the default formal source order.
        return ()
    if capability_id == "stocks.indicators.dividend_source_native":
        return ()
    if capability_id == "stocks.indicators.volume_ratio_source_native":
        return ()
    if capability_id == "stocks.indicators.daily_market_value_derived_candidate":
        return ()
    if capability_id == "stocks.indicators.daily_valuation_pytdx_derived_candidate":
        return ()
    if capability_id in {"stocks.finance.pytdx_finance_info_source_native", "stocks.corporate_actions.pytdx_xdxr_source_native"}:
        return ()
    if capability_id in DERIVED_CAPABILITY_BASE_IDS or capability_id in {"stocks.factors.strategy_window", "stocks.factors.technical", "stocks.ownership.shareholders.changes", "stocks.signals.hl"}:
        return ("derived_core",)
    if capability_id.startswith("concepts.alias."):
        return ("derived_core",)
    if capability_id == "boards.quotes.daily":
        return ("derived_core",)
    if capability_id == "stocks.quotes.daily":
        return ("tushare", "efinance", "mootdx", "akshare", "opentdx")
    return _infer_allowed_packages(capability_id)


def _infer_policy_mode(capability_id: str) -> str:
    if capability_id in {"indexes.members", "markets.calendar.trading"}:
        return MODE_DEGRADED
    if capability_id.startswith("stocks.finance.") or capability_id.startswith("stocks.ownership.") or capability_id.startswith("stocks.research.") or capability_id.startswith("stocks.corporate_actions.") or capability_id.startswith("stocks.reference.") or capability_id in {"rankings.research.reports", "rankings.research.broker_monthly_picks"}:
        return MODE_A2_ONLY
    return MODE_AUTO


def _infer_freshness_seconds(capability_id: str) -> int:
    if capability_id in {"futures.quotes.main_continuous.realtime", "futures.quotes.contract.realtime"}:
        return 0
    if capability_id == "futures.contracts.catalog":
        return 24 * 3600
    if capability_id == "futures.contracts.main_mapping":
        return 300
    return DEFAULT_FRESHNESS_SECONDS


def _build_capability_definitions() -> tuple[CapabilityDefinition, ...]:
    definitions: list[CapabilityDefinition] = []
    capability_ids = set(_API_PATHS_BY_CAPABILITY)
    capability_ids.update(INTERNAL_CAPABILITY_IDS)
    for capability_id in sorted(capability_ids):
        result_shape = _infer_result_shape(capability_id)
        definitions.append(
            CapabilityDefinition(
                capability_id=capability_id,
                api_paths=tuple(_API_PATHS_BY_CAPABILITY.get(capability_id, ())),
                result_shape=result_shape,
                key_fields=_infer_key_fields(capability_id),
                default_merge_strategy=(
                    MERGE_STRATEGY_PRIORITY_FALLBACK
                    if capability_id == "funds.etf.quotes.daily"
                    else _default_merge_strategy(result_shape)
                ),
                allowed_packages=_infer_allowed_packages(capability_id),
                default_source_order=_infer_source_order(capability_id),
                policy_mode=_infer_policy_mode(capability_id),
                freshness_seconds=_infer_freshness_seconds(capability_id),
                store_enabled=capability_id in STORE_TARGET_CAPABILITIES,
            )
        )
    return tuple(definitions)


CAPABILITY_DEFINITIONS = _build_capability_definitions()
_CAPABILITY_BY_ID = {definition.capability_id: definition for definition in CAPABILITY_DEFINITIONS}
_PUBLIC_API_BY_PATH = {binding.api_path: binding for binding in PUBLIC_API_CAPABILITY_BINDINGS}


def normalize_capability_id(capability_id: str) -> str:
    return LEGACY_CAPABILITY_ALIASES.get(capability_id, capability_id)


def get_capability_config_root(capability_id: str) -> str:
    normalized = normalize_capability_id(capability_id)
    return DERIVED_CAPABILITY_BASE_IDS.get(normalized, normalized)


def is_derived_capability_id(capability_id: str) -> bool:
    return normalize_capability_id(capability_id) in DERIVED_CAPABILITY_BASE_IDS


def is_independently_configurable_capability_id(capability_id: str) -> bool:
    return not is_derived_capability_id(capability_id)


def get_capability_definition(capability_id: str) -> CapabilityDefinition:
    normalized = normalize_capability_id(capability_id)
    definition = _CAPABILITY_BY_ID.get(normalized)
    if definition is None:
        raise KeyError(f"?? capability: {capability_id}")
    return definition


def list_capability_definitions() -> tuple[CapabilityDefinition, ...]:
    return CAPABILITY_DEFINITIONS


def list_capability_ids() -> tuple[str, ...]:
    return tuple(definition.capability_id for definition in CAPABILITY_DEFINITIONS)


def is_known_capability_id(capability_id: str) -> bool:
    return normalize_capability_id(capability_id) in _CAPABILITY_BY_ID


def get_public_api_binding(api_path: str) -> PublicApiCapabilityBinding:
    binding = _PUBLIC_API_BY_PATH.get(api_path)
    if binding is None:
        raise KeyError(f"?? Public API: {api_path}")
    return binding


def list_public_api_bindings() -> tuple[PublicApiCapabilityBinding, ...]:
    return PUBLIC_API_CAPABILITY_BINDINGS
