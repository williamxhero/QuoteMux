from __future__ import annotations

from dataclasses import dataclass

from quotemux.capabilities import get_capability_config_root


SECONDS_PER_DAY = 86400
CACHE_NEVER_EXPIRE_TTL_DAYS = -1


@dataclass(frozen=True)
class CapabilityUpdatePolicyDefault:
    capability_id: str
    capture_enabled: bool
    capture_cadence: str
    cache_ttl_days: int


def _policy(capability_id: str, capture_enabled: bool, capture_cadence: str, cache_ttl_days: int) -> CapabilityUpdatePolicyDefault:
    return CapabilityUpdatePolicyDefault(capability_id, capture_enabled, capture_cadence, cache_ttl_days)


CAPABILITY_UPDATE_POLICY_DEFAULTS = (
    _policy("futures.contracts.catalog", True, "weekly", 30),
    _policy("futures.contracts.main_mapping", True, "daily", 1),
    _policy("futures.quotes.contract.realtime", False, "daily", 0),
    _policy("futures.quotes.back_adjusted_continuous.1m", False, "daily", CACHE_NEVER_EXPIRE_TTL_DAYS),
    _policy("futures.quotes.main_continuous.1m", True, "daily", CACHE_NEVER_EXPIRE_TTL_DAYS),
    _policy("futures.quotes.main_continuous.realtime", False, "daily", 0),
    _policy("boards.catalog", True, "monthly", 365),
    _policy("boards.members.history", False, "weekly", 365),
    _policy("boards.quotes.daily", True, "daily", 30),
    _policy("concepts.catalog", True, "monthly", 365),
    _policy("concepts.indicators.money_flow", False, "daily", 180),
    _policy("concepts.indicators.money_flow.snapshot", True, "daily", 180),
    _policy("concepts.members", True, "weekly", 365),
    _policy("concepts.members.history", False, "daily", 365),
    _policy("concepts.profile", False, "daily", 365),
    _policy("concepts.quotes.daily", True, "daily", 30),
    _policy("concepts.reference.categories", True, "monthly", CACHE_NEVER_EXPIRE_TTL_DAYS),
    _policy("concepts.alias.groups", False, "daily", 365),
    _policy("concepts.alias.resolve", False, "daily", 365),
    # Derived alias assets are explicitly requested and never scheduled as captures.
    _policy("concepts.aliases.derive", False, "daily", 0),
    _policy("funds.etf.catalog", True, "monthly", 365),
    _policy("funds.etf.profile", False, "monthly", 30),
    _policy("funds.etf.quotes.daily", False, "daily", 365),
    _policy("indexes.catalog", True, "monthly", 365),
    _policy("indexes.members", True, "weekly", 365),
    _policy("indexes.profile", False, "daily", 365),
    _policy("indexes.quotes.daily", True, "daily", 30),
    _policy("markets.calendar.trading", True, "monthly", CACHE_NEVER_EXPIRE_TTL_DAYS),
    _policy("markets.connect.active_top10", True, "daily", 180),
    _policy("markets.connect.capital_flow", True, "daily", 180),
    _policy("markets.connect.quotas", True, "daily", 180),
    _policy("markets.events.block_trades", True, "daily", 180),
    _policy("markets.events.news", False, "daily", 30),
    _policy("markets.indicators.main_capital_flow", True, "daily", 180),
    _policy("markets.participants.dragon_tiger", True, "daily", 180),
    _policy("markets.participants.dragon_tiger.institutions", True, "daily", 180),
    _policy("markets.participants.hot_money", True, "monthly", 365),
    _policy("markets.participants.hot_money.details", True, "daily", 180),
    _policy("markets.trading.open_auctions", True, "daily", 30),
    _policy("markets.trading.sessions", False, "daily", CACHE_NEVER_EXPIRE_TTL_DAYS),
    _policy("rankings.research.broker_monthly_picks", True, "weekly", 180),
    _policy("rankings.research.reports", True, "daily", 90),
    _policy("stocks.catalog", False, "daily", 365),
    # Auditable authority captures are explicit evidence inputs. They are
    # never scheduled or persisted through the ordinary update loop.
    _policy("stocks.catalog.authority.capture", False, "daily", 30),
    _policy("stocks.catalog.authority.replay", False, "daily", 30),
    # Historical membership evidence is an explicit request, never a scheduled refresh.
    _policy("indexes.members.audit_capture", False, "daily", 30),
    _policy("stocks.catalog.archive", True, "monthly", 365),
    _policy("stocks.corporate_actions.dividends", False, "daily", CACHE_NEVER_EXPIRE_TTL_DAYS),
    _policy("stocks.corporate_actions.repurchases", False, "daily", 365),
    _policy("stocks.corporate_actions.rights_issues", False, "daily", CACHE_NEVER_EXPIRE_TTL_DAYS),
    _policy("stocks.corporate_actions.share_changes", False, "daily", 365),
    _policy("stocks.corporate_actions.unlock_schedules", False, "daily", 365),
    _policy("stocks.factors.adj", False, "daily", 365),
    _policy("stocks.factors.adj.snapshot", False, "daily", 365),
    _policy("stocks.factors.strategy_window", False, "daily", 365),
    _policy("stocks.factors.technical", True, "daily", 30),
    _policy("stocks.finance.audits", False, "daily", 365),
    _policy("stocks.finance.disclosure_dates", False, "daily", 180),
    _policy("stocks.finance.report_disclosures", False, "daily", 30),
    _policy("stocks.finance.express", False, "daily", 180),
    _policy("stocks.finance.express.snapshot", False, "daily", 365),
    _policy("stocks.finance.forecasts", False, "daily", 180),
    _policy("stocks.finance.forecasts.snapshot", False, "daily", 365),
    _policy("stocks.finance.indicators", False, "daily", 365),
    _policy("stocks.finance.pit.raw.period", False, "daily", 365),
    _policy("stocks.finance.main_business", False, "daily", 365),
    _policy("stocks.finance.statements", False, "daily", 365),
    _policy("stocks.indicators.ah_comparisons", True, "daily", 180),
    _policy("stocks.indicators.chip_distribution", True, "daily", 180),
    _policy("stocks.indicators.chip_performance", True, "daily", 180),
    _policy("stocks.indicators.daily_basic", True, "daily", 180),
    _policy("stocks.indicators.daily_market_value", True, "daily", 180),
    _policy("stocks.indicators.daily_valuation", True, "daily", 180),
    _policy("stocks.indicators.price_band_snapshot", False, "daily", 180),
    _policy("stocks.indicators.money_flow", False, "daily", 180),
    _policy("stocks.indicators.money_flow.batch", True, "daily", 180),
    _policy("stocks.indicators.money_flow.snapshot", False, "daily", 180),
    # Source-native candidate research is explicit-only and never scheduled.
    _policy("stocks.indicators.money_flow.source_native", False, "daily", 30),
    _policy("stocks.indicators.dividend_source_native", False, "daily", 30),
    _policy("stocks.indicators.volume_ratio_source_native", False, "daily", 30),
    _policy("stocks.indicators.daily_market_value_derived_candidate", False, "daily", 30),
    _policy("stocks.indicators.daily_valuation_pytdx_derived_candidate", False, "daily", 30),
    _policy("stocks.finance.pytdx_finance_info_source_native", False, "daily", 30),
    _policy("stocks.corporate_actions.pytdx_xdxr_source_native", False, "daily", 30),
    # Source-native suspension candidates are explicit offline research input.
    # Keep them disabled and short-lived in the policy catalog so capability
    # discovery cannot accidentally schedule or persist them.
    _policy("stocks.suspension_status.source_native", False, "daily", 30),
    _policy("stocks.indicators.margin.snapshot", False, "daily", 365),
    _policy("stocks.indicators.premarket", True, "daily", 30),
    _policy("stocks.indicators.risk_flags", True, "daily", 180),
    _policy("stocks.ownership.ccass_holding_details", False, "daily", 180),
    _policy("stocks.ownership.ccass_holdings", False, "daily", 180),
    _policy("stocks.ownership.hk_connect_holdings", False, "daily", 180),
    _policy("stocks.ownership.pledges.details", False, "daily", 365),
    _policy("stocks.ownership.pledges.stats", False, "daily", 365),
    _policy("stocks.ownership.shareholders.changes", True, "weekly", 365),
    _policy("stocks.ownership.shareholders.count", False, "daily", 365),
    _policy("stocks.ownership.shareholders.top10", False, "daily", 365),
    _policy("stocks.ownership.shareholders.top10_float", False, "daily", 365),
    _policy("stocks.profile.basic", False, "daily", 365),
    _policy("stocks.profile.company", False, "daily", 365),
    _policy("stocks.profile.management_rewards", True, "monthly", 365),
    _policy("stocks.profile.managers", True, "monthly", 365),
    _policy("stocks.profile.name_history", False, "daily", 365),
    _policy("stocks.quotes.auctions", True, "daily", 30),
    _policy("stocks.quotes.daily", True, "daily", 30),
    # Explicit no-trade placeholders are an internal candidate/read capability.
    # Keep them out of scheduled capture while still giving the store a stable
    # policy when it builds the default policy catalog for all capabilities.
    _policy("stocks.quotes.daily_no_trade", False, "daily", 30),
    # Partial historical candidates are explicit-only research inputs.
    _policy("stocks.quotes.daily_candidate_partial", False, "daily", 30),
    _policy("stocks.quotes.daily_snapshot", True, "daily", 30),
    _policy("stocks.quotes.current.1m", False, "daily", 0),
    _policy("stocks.quotes.current.30m", False, "daily", 0),
    _policy("stocks.quotes.current.30m.derive", False, "daily", 0),
    _policy("stocks.quotes.current.price", False, "daily", 0),
    _policy("stocks.quotes.intraday", True, "daily", CACHE_NEVER_EXPIRE_TTL_DAYS),
    _policy("stocks.reference.bse_code_mappings", True, "monthly", CACHE_NEVER_EXPIRE_TTL_DAYS),
    _policy("stocks.reference.hk_connect_targets", True, "monthly", 365),
    _policy("stocks.research.reports", False, "daily", 180),
    _policy("stocks.research.surveys", False, "daily", 180),
    _policy("stocks.signals.hl", True, "daily", 1),
    _policy("stocks.signals.limit_order_amount", False, "daily", 30),
    _policy("stocks.signals.nine_turn", True, "daily", 30),
    _policy("stocks.trades.transactions", False, "daily", 0),
)

_CAPABILITY_UPDATE_POLICY_DEFAULT_BY_ID = {item.capability_id: item for item in CAPABILITY_UPDATE_POLICY_DEFAULTS}


def get_capability_update_policy_default(capability_id: str) -> CapabilityUpdatePolicyDefault:
    return _CAPABILITY_UPDATE_POLICY_DEFAULT_BY_ID[get_capability_config_root(capability_id)]


def cache_enabled_from_ttl_days(ttl_days: int) -> bool:
    return ttl_days == CACHE_NEVER_EXPIRE_TTL_DAYS or ttl_days > 0


def ttl_seconds_from_days(ttl_days: int) -> int:
    if ttl_days == CACHE_NEVER_EXPIRE_TTL_DAYS:
        return CACHE_NEVER_EXPIRE_TTL_DAYS
    return ttl_days * SECONDS_PER_DAY
