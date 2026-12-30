from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime, time, timedelta
import hashlib
import json
from typing import Sequence

import pandas as pd
from psycopg.types.json import Jsonb
from pydantic import BaseModel

from quotemux.capabilities.inventory import get_capability_template
from quotemux.capabilities.inventory import CAPABILITY_TEMPLATES
from quotemux.capabilities import get_capability_config_root, is_independently_configurable_capability_id
from quotemux.market_capital_flow import (
    MARKET_CAPITAL_FLOW_CAPABILITY,
    MARKET_CAPITAL_FLOW_SCOPE,
    market_capital_flow_closed_days,
    market_capital_flow_identity,
    market_capital_flow_observation,
    market_capital_flow_rows,
    market_capital_flow_today,
)
from quotemux.news_scope import (
    NEWS_CAPABILITY,
    NEWS_FACT_SOURCE,
    news_event_matches,
    news_page_digest,
    news_page_scope,
    news_request_identity,
    news_stock_bindings,
)
from quotemux.reports import ContractReport
from quotemux.research_rankings import (
    RANKING_CAPABILITIES,
    RANKING_SAMPLE_SCOPE,
    ranking_request_bounds,
    ranking_request_identity,
    ranking_sample_payloads,
)
from quotemux.stock_scope import STOCK_FINANCIAL_MARKET_SCOPE
from quotemux.store.cache_db import execute_many, execute_sql, query_dataframe
from quotemux.store.default_update_policy import cache_enabled_from_ttl_days, get_capability_update_policy_default, ttl_seconds_from_days
from quotemux.store.payload_store import CachePayloadRef, get_payload, put_payload
from quotemux.strict_read import is_strict_public_read, reject_in_strict_public_read
from quotemux.trading_sessions import (
    TRADING_SESSION_KEYS,
    TRADING_SESSIONS_CAPABILITY,
    TRADING_SESSIONS_PROOF,
    trading_session_payloads,
    trading_session_request_codes,
)


CACHE_HIT = "hit"
CACHE_PARTIAL_HIT = "partial_hit"
CACHE_MISS = "miss"
CACHE_STALE = "stale"
CACHE_SKIP = "skip"
CACHE_NEVER_EXPIRE_TTL_SECONDS = -1
CACHE_NEVER_EXPIRE_UNTIL = datetime.max
INDEX_CATALOG_OBSERVATION_PREFIX = "indexes.catalog.observation.v1:"
INDEX_CATALOG_OBSERVATION_SOURCE = "runtime.indexes.get_catalog"


@dataclass(frozen=True)
class CachePolicy:
    capability_id: str
    enabled: bool
    read_enabled: bool
    write_enabled: bool
    ttl_seconds: int
    time_field: str
    key_fields: tuple[str, ...]
    request_scope_fields: tuple[str, ...]
    coverage_mode: str


@dataclass(frozen=True)
class CacheScope:
    scope_identity: str
    criteria: dict[str, object]
    time_start: datetime
    time_end: datetime


@dataclass(frozen=True)
class CacheCoverage:
    scope_identity: str
    time_start: datetime
    time_end: datetime
    fresh_until: datetime
    row_count: int
    source_json: dict[str, object]


@dataclass(frozen=True)
class CacheReadResult:
    status: str
    items: tuple[dict[str, object], ...]
    scope_identity: str
    time_start: datetime | None
    time_end: datetime | None
    detail: dict[str, object]

    @property
    def hit(self) -> bool:
        return self.status == CACHE_HIT

    @property
    def partial_hit(self) -> bool:
        return self.status == CACHE_PARTIAL_HIT


@dataclass(frozen=True)
class CacheWriteResult:
    status: str
    row_count: int
    coverage_count: int


@dataclass(frozen=True)
class DefaultCachePolicySpec:
    capability_id: str
    time_field: str
    key_fields: tuple[str, ...]
    request_scope_fields: tuple[str, ...]
    coverage_mode: str
    ttl_seconds: int
    enabled: bool = True
    read_enabled: bool = True
    write_enabled: bool = True


def _time_field_for_capability(capability_id: str) -> str:
    if capability_id.startswith("stocks.quotes.current."):
        return "source_time" if capability_id.endswith(".price") else "interval_start"
    if capability_id == "indexes.catalog":
        return "as_of_date"
    if capability_id == "futures.contracts.catalog":
        return "metadata_time"
    if capability_id == "futures.contracts.main_mapping":
        return "updated_time"
    if capability_id == "futures.quotes.contract.realtime":
        return "quote_time"
    if capability_id == "funds.etf.quotes.daily":
        return "trade_date"
    if capability_id == "funds.etf.catalog":
        return "list_date"
    if capability_id in {"markets.trading.open_auctions", "stocks.quotes.auctions"}:
        return "trade_date"
    if capability_id in {"stocks.quotes.daily", "stocks.quotes.intraday", "stocks.quotes.daily_snapshot", "indexes.quotes.daily", "boards.quotes.daily"}:
        return "trade_time"
    if capability_id.startswith("concepts.quotes.") or capability_id.startswith("markets.trading.open_auctions"):
        return "trade_time"
    if capability_id in {"concepts.indicators.money_flow", "concepts.indicators.money_flow.snapshot", "stocks.indicators.daily_basic", "stocks.indicators.daily_market_value", "stocks.indicators.daily_valuation", "stocks.indicators.money_flow", "stocks.indicators.money_flow.batch", "stocks.indicators.money_flow.snapshot", "stocks.indicators.margin.snapshot"}:
        return "trade_date"
    if capability_id == "stocks.indicators.risk_flags":
        return "start_date"
    if capability_id in {"stocks.finance.express.snapshot", "stocks.finance.forecasts.snapshot"}:
        return "announce_date"
    if capability_id.startswith("markets.calendar.") or capability_id.startswith("markets.indicators.") or capability_id.startswith("markets.connect.capital_flow") or capability_id.startswith("markets.connect.active_top10") or capability_id.startswith("markets.events.block_trades") or capability_id.startswith("markets.participants.dragon_tiger") or capability_id == "markets.participants.hot_money.details":
        return "trade_date"
    if capability_id.startswith("stocks.finance."):
        return "report_period"
    if capability_id in {"stocks.corporate_actions.dividends", "stocks.corporate_actions.repurchases", "stocks.corporate_actions.rights_issues"}:
        return "announce_date"
    if capability_id == "stocks.corporate_actions.share_changes":
        return "change_date"
    if capability_id == "stocks.corporate_actions.unlock_schedules":
        return "unlock_date"
    if capability_id == "stocks.catalog" or capability_id == "stocks.profile.basic" or capability_id.startswith("indexes.catalog") or capability_id.startswith("indexes.profile"):
        return "list_date"
    if capability_id == "stocks.catalog.archive" or capability_id == "stocks.factors.adj":
        return "trade_date"
    if capability_id == "stocks.factors.technical":
        return "trade_date"
    if capability_id in {"stocks.indicators.ah_comparisons", "stocks.indicators.chip_distribution", "stocks.indicators.chip_performance", "stocks.indicators.premarket"}:
        return "trade_date"
    if capability_id == "stocks.ownership.shareholders.changes":
        return "trade_date"
    if capability_id == "stocks.profile.managers":
        return "as_of_date"
    if capability_id == "stocks.profile.management_rewards":
        return "ann_date"
    if capability_id in {"stocks.signals.hl", "stocks.signals.limit_order_amount"}:
        return "trade_date"
    if capability_id == "stocks.signals.nine_turn":
        return "trade_time"
    if capability_id == "stocks.profile.name_history":
        return "start_date"
    if capability_id == "indexes.members" or capability_id.startswith("stocks.ownership.ccass_") or capability_id == "stocks.ownership.hk_connect_holdings" or capability_id == "stocks.ownership.pledges.stats" or capability_id == "stocks.ownership.shareholders.count":
        return "trade_date"
    if capability_id == "stocks.ownership.pledges.details":
        return "start_date"
    if capability_id.startswith("stocks.ownership.shareholders.top10"):
        return "report_period"
    if capability_id == "concepts.members":
        return "join_date"
    if capability_id == "stocks.research.reports":
        return "report_date"
    if capability_id == "stocks.research.surveys":
        return "survey_date"
    if capability_id == "markets.events.news":
        return "announcement_time"
    if capability_id.startswith("concepts.members"):
        return "effective_date"
    if capability_id.startswith("stocks.reference."):
        return "effective_date"
    if capability_id == "markets.connect.quotas":
        return "trade_date"
    if capability_id == "rankings.research.broker_monthly_picks":
        return "trade_month"
    if capability_id.startswith("rankings.research."):
        return "trade_date"
    return "as_of_date"


def _key_fields_for_capability(capability_id: str) -> tuple[str, ...]:
    if capability_id.startswith("stocks.quotes.current."):
        return ("code",) if capability_id.endswith(".price") else ("code", "interval_start")
    if capability_id == "indexes.catalog":
        return ("observation_scope", "index_code")
    if capability_id == "futures.contracts.catalog":
        return ("provider_symbol",)
    if capability_id == "futures.contracts.main_mapping":
        return ("product_code", "exchange")
    if capability_id == "futures.quotes.contract.realtime":
        return ("provider_symbol",)
    if capability_id == "funds.etf.quotes.daily":
        return ("ts_code", "trade_date")
    if capability_id == "funds.etf.catalog":
        return ("ts_code",)
    if capability_id.startswith("stocks.quotes."):
        return ("code", "freq", "adjust")
    if capability_id.startswith("indexes.quotes."):
        return ("index_code", "freq")
    if capability_id.startswith("concepts.quotes."):
        return ("concept_id", "freq")
    if capability_id.startswith("boards.quotes."):
        return ("board_code", "freq")
    if capability_id.startswith("concepts.members"):
        return ("concept_id", "code")
    if capability_id == "indexes.members":
        return ("audit_namespace", "index_code", "audit_receipt_id", "code")
    if capability_id.startswith("markets.calendar."):
        return ("exchange", "trade_date")
    if capability_id == "concepts.reference.categories":
        return ("category_code",)
    if capability_id == TRADING_SESSIONS_CAPABILITY:
        return TRADING_SESSION_KEYS
    if capability_id == "markets.events.news":
        return ("event_id",)
    if capability_id.startswith("stocks.finance.statements"):
        return ("code", "report_period", "report_type", "statement_type")
    if capability_id == "stocks.finance.express.snapshot":
        return ("code", "report_period", "announce_date")
    if capability_id == "stocks.finance.forecasts.snapshot":
        return ("code", "report_period", "announce_date", "forecast_type")
    if capability_id == "stocks.finance.indicators":
        return ("code", "report_period")
    if capability_id == "stocks.finance.audits":
        return ("code", "report_period", "announce_date")
    if capability_id == "stocks.finance.disclosure_dates":
        return ("code", "report_period", "plan_date", "actual_date")
    if capability_id == "stocks.finance.express":
        return ("code", "report_period", "announce_date")
    if capability_id == "stocks.finance.forecasts":
        return ("code", "report_period", "forecast_type")
    if capability_id == "stocks.finance.main_business":
        return ("code", "report_period", "classification", "segment_name")
    if capability_id == "stocks.corporate_actions.dividends":
        return ("code", "announce_date", "record_date", "ex_date")
    if capability_id == "stocks.corporate_actions.repurchases":
        return ("code", "announce_date", "progress")
    if capability_id == "stocks.corporate_actions.rights_issues":
        return ("code", "announce_date", "record_date")
    if capability_id == "stocks.corporate_actions.share_changes":
        return ("code", "change_date", "reason")
    if capability_id == "stocks.corporate_actions.unlock_schedules":
        return ("code", "unlock_date", "holder_type", "share_type")
    if capability_id in {"markets.trading.open_auctions", "stocks.quotes.auctions"}:
        return ("code", "trade_date", "auction_time", "session")
    if capability_id == "stocks.catalog.archive":
        return ("code", "trade_date")
    if capability_id == "stocks.factors.technical":
        return ("code", "trade_date", "adjust")
    if capability_id == "stocks.indicators.ah_comparisons":
        return ("code", "trade_date")
    if capability_id == "stocks.indicators.chip_distribution":
        return ("code", "trade_date", "price")
    if capability_id in {"stocks.indicators.chip_performance", "stocks.indicators.premarket"}:
        return ("code", "trade_date")
    if capability_id == "stocks.ownership.shareholders.changes":
        return ("code", "trade_date")
    if capability_id == "stocks.profile.managers":
        return ("code", "name", "title", "begin_date")
    if capability_id == "stocks.profile.management_rewards":
        return ("code", "ann_date", "name", "title")
    if capability_id == "stocks.signals.hl":
        return ("code", "trade_date", "signal", "first_extreme")
    if capability_id == "stocks.signals.limit_order_amount":
        return ("code", "trade_date", "limit_side")
    if capability_id == "stocks.signals.nine_turn":
        return ("code", "trade_time", "freq")
    if capability_id == "stocks.ownership.ccass_holdings":
        return ("code", "trade_date")
    if capability_id == "stocks.ownership.ccass_holding_details":
        return ("code", "trade_date", "participant_id")
    if capability_id == "stocks.ownership.hk_connect_holdings":
        return ("code", "trade_date")
    if capability_id == "stocks.ownership.pledges.stats":
        return ("code", "trade_date")
    if capability_id == "stocks.ownership.pledges.details":
        return ("code", "holder_name", "start_date", "end_date", "status")
    if capability_id == "stocks.ownership.shareholders.count":
        return ("code", "trade_date")
    if capability_id in {"stocks.indicators.daily_basic", "stocks.indicators.daily_market_value", "stocks.indicators.daily_valuation", "stocks.indicators.money_flow", "stocks.indicators.money_flow.batch", "stocks.indicators.money_flow.snapshot"}:
        return ("code", "trade_date")
    if capability_id == "stocks.indicators.risk_flags":
        return ("code", "flag_type", "start_date", "end_date", "status")
    if capability_id in {"concepts.indicators.money_flow", "concepts.indicators.money_flow.snapshot"}:
        return ("concept_id", "trade_date", "scope")
    if capability_id.startswith("stocks.ownership.shareholders.top10"):
        return ("code", "report_period", "rank", "shareholder_name")
    if capability_id == "stocks.research.reports":
        return ("code", "report_date", "institution", "title")
    if capability_id == "stocks.research.surveys":
        return ("code", "survey_date", "org_name", "announcement_date")
    if capability_id == "stocks.reference.bse_code_mappings":
        return ("old_code", "new_code", "effective_date")
    if capability_id == "stocks.reference.hk_connect_targets":
        return ("code", "direction", "effective_date")
    if capability_id.startswith("stocks."):
        return ("code",)
    if capability_id.startswith("concepts."):
        if capability_id == "concepts.reference.categories":
            return ("parent_code",)
        return ("concept_id",)
    if capability_id.startswith("indexes."):
        return ("index_code",)
    if capability_id == MARKET_CAPITAL_FLOW_CAPABILITY:
        return ("market", "trade_date")
    if capability_id in {"markets.connect.capital_flow", "markets.connect.quotas"}:
        return ("market", "trade_date")
    if capability_id == "markets.connect.active_top10":
        return ("market", "trade_date", "code", "rank")
    if capability_id == "markets.events.block_trades":
        return ("trade_date", "code", "buyer", "seller")
    if capability_id == "markets.participants.dragon_tiger":
        return ("trade_date", "code", "reason")
    if capability_id == "markets.participants.dragon_tiger.institutions":
        return ("trade_date", "code", "institution_count")
    if capability_id == "markets.participants.hot_money":
        return ("name",)
    if capability_id == "markets.participants.hot_money.details":
        return ("trade_date", "name", "code")
    if capability_id.startswith("rankings.research."):
        if capability_id == "rankings.research.broker_monthly_picks":
            return ("trade_month", "code", "institution")
        return ("trade_date", "code", "institution", "title")
    return ("id",)


def _request_scope_fields_for_capability(capability_id: str) -> tuple[str, ...]:
    if capability_id.startswith("stocks.quotes.current."):
        return ("codes", "effective_now")
    if capability_id == "indexes.catalog":
        return ("observation_scope",)
    if capability_id == "futures.contracts.catalog":
        return ("codes", "include_expired")
    if capability_id == "futures.contracts.main_mapping":
        return ("codes",)
    if capability_id == "futures.quotes.contract.realtime":
        return ("symbols",)
    if capability_id == "funds.etf.catalog":
        return ("ts_codes", "name", "include_delisted")
    if capability_id == "funds.etf.quotes.daily":
        return ("ts_codes",)
    if capability_id == "stocks.catalog":
        return ("codes", "name", "exchange", "list_status", "include_delisted")
    if capability_id.startswith("stocks.quotes."):
        if capability_id == "stocks.quotes.daily_snapshot":
            return ("trade_date",)
        return ("code", "freq", "adjust")
    if capability_id.startswith("indexes.quotes."):
        return ("index_code", "freq")
    if capability_id.startswith("concepts.quotes."):
        return ("concept_id", "freq")
    if capability_id.startswith("boards.quotes."):
        return ("board_code", "freq")
    if capability_id.startswith("concepts.members"):
        return ("concept_id",)
    if capability_id == "indexes.members":
        return ("audit_namespace", "index_code")
    if capability_id == "markets.calendar.trading":
        return ("exchange", "is_open")
    if capability_id == "markets.events.news":
        return ("event_type", "stock_code", "sort_by", "include_sources", "include_content_text")
    if capability_id in {"markets.trading.open_auctions", "stocks.catalog.archive", "stocks.factors.technical", "stocks.indicators.ah_comparisons", "stocks.indicators.chip_distribution", "stocks.indicators.chip_performance", "stocks.indicators.premarket", "stocks.ownership.shareholders.changes", "stocks.profile.management_rewards", "stocks.profile.managers", "stocks.quotes.auctions", "stocks.signals.hl"}:
        return ("code",)
    if capability_id == "stocks.signals.limit_order_amount":
        return ()
    if capability_id == "stocks.signals.nine_turn":
        return ("code", "freq")
    if capability_id in {"stocks.indicators.daily_basic", "stocks.indicators.daily_market_value", "stocks.indicators.daily_valuation"}:
        return ("code",)
    if capability_id == "stocks.indicators.money_flow":
        return ("code", "view")
    if capability_id in {"stocks.indicators.money_flow.batch", "stocks.indicators.money_flow.snapshot"}:
        return ("code", "view")
    if capability_id == "stocks.indicators.risk_flags":
        return ("flag_type", "status")
    if capability_id == "concepts.indicators.money_flow.snapshot":
        return ("scope",)
    if capability_id == "concepts.indicators.money_flow":
        return ("concept_id", "scope")
    if capability_id.startswith("stocks.finance.statements"):
        return ("code", "report_type")
    if capability_id in {"stocks.finance.express.snapshot", "stocks.finance.forecasts.snapshot"}:
        return ()
    if capability_id == "stocks.finance.main_business":
        return ("code", "classification")
    if capability_id.startswith("stocks."):
        return ("code",)
    if capability_id.startswith("concepts."):
        return ("concept_id",)
    if capability_id.startswith("indexes."):
        return ("index_code",)
    if capability_id == "markets.connect.quotas":
        return ("market",)
    if capability_id == "markets.connect.active_top10":
        return ("market",)
    if capability_id == "markets.events.block_trades":
        return ("code",)
    if capability_id.startswith("markets.participants.dragon_tiger"):
        return ("code",)
    if capability_id == "markets.participants.hot_money":
        return ("name", "tag")
    if capability_id == "markets.participants.hot_money.details":
        return ("name",)
    if capability_id == "rankings.research.broker_monthly_picks":
        return ("trade_month",)
    if capability_id == TRADING_SESSIONS_CAPABILITY:
        return ("codes",)
    return ()


def _coverage_mode_for_capability(capability_id: str) -> str:
    if capability_id.startswith("stocks.quotes.current."):
        return "snapshot"
    if capability_id == "indexes.members":
        return "snapshot"
    if capability_id == "indexes.catalog":
        return "snapshot"
    if capability_id == "funds.etf.catalog":
        return "snapshot"
    if capability_id == "funds.etf.quotes.daily":
        return "trading_day_range"
    if capability_id == "stocks.catalog":
        return "snapshot"
    if capability_id == "stocks.quotes.intraday":
        return "minute_range"
    if capability_id in {"stocks.quotes.daily", "indexes.quotes.daily", "concepts.quotes.daily", "boards.quotes.daily"}:
        return "trading_day_range"
    if capability_id.startswith("stocks.finance."):
        return "period_range"
    if capability_id.startswith("markets.events.") or capability_id.startswith("stocks.research."):
        return "event_range"
    if capability_id.endswith(".snapshot") or capability_id == "stocks.quotes.daily_snapshot":
        return "snapshot"
    return "date_range"


def _build_default_policy_specs() -> tuple[DefaultCachePolicySpec, ...]:
    specs: list[DefaultCachePolicySpec] = []
    for definition in CAPABILITY_TEMPLATES:
        capability_id = definition.capability_id
        if not is_independently_configurable_capability_id(capability_id):
            continue
        policy_default = get_capability_update_policy_default(capability_id)
        cache_enabled = cache_enabled_from_ttl_days(policy_default.cache_ttl_days)
        specs.append(
            DefaultCachePolicySpec(
                capability_id=capability_id,
                time_field=_time_field_for_capability(capability_id),
                key_fields=_key_fields_for_capability(capability_id),
                request_scope_fields=_request_scope_fields_for_capability(capability_id),
                coverage_mode=_coverage_mode_for_capability(capability_id),
                ttl_seconds=ttl_seconds_from_days(policy_default.cache_ttl_days),
                enabled=cache_enabled,
                read_enabled=cache_enabled,
                write_enabled=cache_enabled,
            )
        )
    return tuple(specs)


DEFAULT_POLICY_SPECS: tuple[DefaultCachePolicySpec, ...] = _build_default_policy_specs()


SCHEMA_SQL = (
    """
    create table if not exists capability_cache_policy (
        capability_id text primary key,
        enabled boolean not null default true,
        read_enabled boolean not null default true,
        write_enabled boolean not null default true,
        ttl_seconds integer not null,
        time_field text not null,
        key_fields text[] not null,
        request_scope_fields text[] not null default '{}',
        coverage_mode text not null,
        notes text not null default '',
        created_at timestamp without time zone not null default now(),
        updated_at timestamp without time zone not null default now()
    )
    """,
    """
    create table if not exists capability_cache_rows (
        id bigserial primary key,
        capability_id text not null references capability_cache_policy(capability_id),
        time_key timestamp without time zone not null,
        identity_value text not null,
        payload_sha256 text not null,
        payload_path text not null,
        source_sha256 text not null,
        source_path text not null,
        fresh_until timestamp without time zone not null,
        created_at timestamp without time zone not null default now(),
        updated_at timestamp without time zone not null default now(),
        unique (capability_id, time_key, identity_value)
    )
    """,
    "alter table capability_cache_rows add column if not exists payload_sha256 text not null default ''",
    "alter table capability_cache_rows add column if not exists payload_path text not null default ''",
    "alter table capability_cache_rows add column if not exists source_sha256 text not null default ''",
    "alter table capability_cache_rows add column if not exists source_path text not null default ''",
    """
    do $$
    begin
        if exists (
            select 1
            from information_schema.columns
            where table_schema = 'public' and table_name = 'capability_cache_rows' and column_name = 'payload_json'
        ) then
            alter table capability_cache_rows alter column payload_json drop not null;
        end if;
    end $$;
    """,
    "create index if not exists idx_cache_rows_capability_time on capability_cache_rows (capability_id, time_key)",
    "create index if not exists idx_cache_rows_capability_fresh_until on capability_cache_rows (capability_id, fresh_until)",
    "drop index if exists idx_cache_rows_payload_gin",
    """
    create table if not exists capability_cache_coverage (
        id bigserial primary key,
        capability_id text not null references capability_cache_policy(capability_id),
        scope_identity text not null,
        time_start timestamp without time zone not null,
        time_end timestamp without time zone not null,
        fresh_until timestamp without time zone not null,
        row_count integer not null default 0,
        source_json jsonb not null default '{}'::jsonb,
        created_at timestamp without time zone not null default now(),
        updated_at timestamp without time zone not null default now(),
        unique (capability_id, scope_identity, time_start, time_end)
    )
    """,
    "create index if not exists idx_cache_coverage_capability_time on capability_cache_coverage (capability_id, time_start, time_end)",
    "create index if not exists idx_cache_coverage_capability_fresh_until on capability_cache_coverage (capability_id, fresh_until)",
    """
    create table if not exists capability_cache_audit (
        id bigserial primary key,
        capability_id text not null,
        event_type text not null,
        scope_identity text not null default '',
        time_start timestamp without time zone,
        time_end timestamp without time zone,
        package_id text not null default '',
        source_instance_id text not null default '',
        detail_json jsonb not null default '{}'::jsonb,
        created_at timestamp without time zone not null default now()
    )
    """,
    "create index if not exists idx_cache_audit_capability_time on capability_cache_audit (capability_id, created_at desc)",
    "create index if not exists idx_cache_audit_event_type_time on capability_cache_audit (event_type, created_at desc)",
)


_SCHEMA_READY = False
_SCHEMA_FAILED = False


def _serialize_value(value: object) -> object:
    if isinstance(value, datetime):
        return value.strftime("%Y-%m-%d %H:%M:%S")
    if isinstance(value, date):
        return value.strftime("%Y-%m-%d")
    if isinstance(value, BaseModel):
        return {key: _serialize_value(item) for key, item in value.model_dump().items()}
    if isinstance(value, dict):
        return {str(key): _serialize_value(item) for key, item in value.items()}
    if isinstance(value, (list, tuple, set)):
        return [_serialize_value(item) for item in value]
    return value


def _normalize_text(value: object) -> str:
    if value is None:
        return ""
    if isinstance(value, datetime):
        return value.strftime("%Y-%m-%d %H:%M:%S")
    if isinstance(value, date):
        return value.strftime("%Y-%m-%d")
    return str(value)


def _parse_time_key(value: object) -> datetime:
    text = _normalize_text(value)
    if text == "":
        raise ValueError("缓存时间字段不能为空")
    for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%d %H:%M", "%Y-%m-%d", "%Y%m%d", "%Y%m", "%Y-%m"):
        try:
            parsed = datetime.strptime(text, fmt)
            if fmt in {"%Y-%m-%d", "%Y%m%d"}:
                return datetime.combine(parsed.date(), time.min)
            if fmt in {"%Y%m", "%Y-%m"}:
                return datetime.combine(parsed.date().replace(day=1), time.min)
            return parsed
        except ValueError:
            continue
    parsed = datetime.fromisoformat(text)
    return parsed.replace(tzinfo=None)


def _datetime_from_date_text(text: str) -> datetime:
    return datetime.combine(_parse_time_key(text).date(), time.min)


def _month_range_from_text(text: str) -> tuple[datetime, datetime]:
    month_start = _parse_time_key(text)
    if month_start.month == 12:
        next_month = datetime(month_start.year + 1, 1, 1)
    else:
        next_month = datetime(month_start.year, month_start.month + 1, 1)
    return month_start, next_month - timedelta(days=1)


def build_identity_value(payload: dict[str, object], fields: Sequence[str]) -> str:
    return "|".join(f"{field}={_normalize_text(payload.get(field, ''))}" for field in fields)


def build_time_key(payload: dict[str, object], time_field: str) -> datetime:
    return _parse_time_key(payload.get(time_field, ""))


def build_scope_identity(payload: dict[str, object], fields: Sequence[str]) -> str:
    return build_identity_value(payload, fields)


def _sql_like_descendant_prefix(identity_value: str) -> str:
    return (identity_value + "|").replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_") + "%"


def _fresh_until_from_ttl(written_at: datetime, ttl_seconds: int) -> datetime:
    if ttl_seconds == CACHE_NEVER_EXPIRE_TTL_SECONDS:
        return CACHE_NEVER_EXPIRE_UNTIL
    return written_at + timedelta(seconds=ttl_seconds)


def _is_fresh(policy: CachePolicy, fresh_until: datetime, now: datetime) -> bool:
    return _policy_ignores_ttl(policy) or fresh_until > now


def _policy_ignores_ttl(policy: CachePolicy) -> bool:
    return policy.ttl_seconds == CACHE_NEVER_EXPIRE_TTL_SECONDS or (policy.ttl_seconds == 0 and policy.enabled and policy.read_enabled and policy.write_enabled)


def _policy_from_row(row: dict[str, object]) -> CachePolicy:
    return CachePolicy(
        capability_id=str(row["capability_id"]),
        enabled=bool(row["enabled"]),
        read_enabled=bool(row["read_enabled"]),
        write_enabled=bool(row["write_enabled"]),
        ttl_seconds=int(row["ttl_seconds"]),
        time_field=str(row["time_field"]),
        key_fields=tuple(str(item) for item in row["key_fields"]),
        request_scope_fields=tuple(str(item) for item in row["request_scope_fields"]),
        coverage_mode=str(row["coverage_mode"]),
    )


def _is_empty_dataframe(frame: pd.DataFrame) -> bool:
    return frame.empty


def _ensure_schema() -> bool:
    global _SCHEMA_FAILED, _SCHEMA_READY
    if is_strict_public_read():
        return True
    if _SCHEMA_READY:
        return True
    if _SCHEMA_FAILED:
        return False
    for statement in SCHEMA_SQL:
        if not execute_sql(statement):
            _SCHEMA_FAILED = True
            return False
    params = [
        (
            spec.capability_id,
            spec.enabled,
            spec.read_enabled,
            spec.write_enabled,
            spec.ttl_seconds,
            spec.time_field,
            list(spec.key_fields),
            list(spec.request_scope_fields),
            spec.coverage_mode,
            "",
        )
        for spec in DEFAULT_POLICY_SPECS
    ]
    ok = execute_many(
        """
        insert into capability_cache_policy (
            capability_id, enabled, read_enabled, write_enabled, ttl_seconds,
            time_field, key_fields, request_scope_fields, coverage_mode, notes
        )
        values (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        on conflict (capability_id) do update set
            time_field = excluded.time_field,
            key_fields = excluded.key_fields,
            request_scope_fields = excluded.request_scope_fields,
            coverage_mode = excluded.coverage_mode,
            updated_at = now()
        """,
        params,
    )
    _SCHEMA_READY = ok
    _SCHEMA_FAILED = not ok
    return ok


class CachePolicyRepository:
    def list(self) -> tuple[CachePolicy, ...]:
        if not _ensure_schema():
            return ()
        frame = query_dataframe(
            """
            select capability_id, enabled, read_enabled, write_enabled, ttl_seconds,
                   time_field, key_fields, request_scope_fields, coverage_mode
            from capability_cache_policy
            order by capability_id asc
            """,
            (),
        )
        if _is_empty_dataframe(frame):
            return ()
        return tuple(
            _policy_from_row(row)
            for row in frame.to_dict("records")
            if is_independently_configurable_capability_id(str(row["capability_id"]))
        )

    def get(self, capability_id: str) -> CachePolicy | None:
        if not _ensure_schema():
            return None
        actual_capability_id = get_capability_config_root(capability_id)
        frame = query_dataframe(
            """
            select capability_id, enabled, read_enabled, write_enabled, ttl_seconds,
                   time_field, key_fields, request_scope_fields, coverage_mode
            from capability_cache_policy
            where capability_id = %s
            """,
            (actual_capability_id,),
        )
        if _is_empty_dataframe(frame):
            return None
        return _policy_from_row(frame.iloc[0].to_dict())

    def update(self, policy: CachePolicy) -> bool:
        if not _ensure_schema():
            return False
        actual_capability_id = get_capability_config_root(policy.capability_id)
        return execute_sql(
            """
            update capability_cache_policy
            set enabled = %s,
                read_enabled = %s,
                write_enabled = %s,
                ttl_seconds = %s,
                time_field = %s,
                key_fields = %s,
                request_scope_fields = %s,
                coverage_mode = %s,
                updated_at = now()
            where capability_id = %s
            """,
            (
                policy.enabled,
                policy.read_enabled,
                policy.write_enabled,
                policy.ttl_seconds,
                policy.time_field,
                list(policy.key_fields),
                list(policy.request_scope_fields),
                policy.coverage_mode,
                actual_capability_id,
            ),
        )


class CacheAuditRepository:
    def list(self, capability_id: str = "", event_type: str = "", limit: int = 100) -> tuple[dict[str, object], ...]:
        if not _ensure_schema():
            return ()
        clauses: list[str] = []
        params: list[object] = []
        if capability_id != "":
            clauses.append("capability_id = %s")
            params.append(capability_id)
        if event_type != "":
            clauses.append("event_type = %s")
            params.append(event_type)
        where_sql = " where " + " and ".join(clauses) if clauses else ""
        params.append(max(1, min(limit, 1000)))
        frame = query_dataframe(
            f"""
            select capability_id, event_type, scope_identity, time_start, time_end,
                   package_id, source_instance_id, detail_json, created_at
            from capability_cache_audit
            {where_sql}
            order by created_at desc
            limit %s
            """,
            tuple(params),
        )
        if _is_empty_dataframe(frame):
            return ()
        return tuple(_serialize_value(row) for row in frame.to_dict("records") if isinstance(row, dict))

    def write(
        self,
        capability_id: str,
        event_type: str,
        scope_identity: str,
        time_start: datetime | None,
        time_end: datetime | None,
        detail: dict[str, object],
    ) -> None:
        if is_strict_public_read():
            return
        if not _ensure_schema():
            return
        execute_sql(
            """
            insert into capability_cache_audit (
                capability_id, event_type, scope_identity, time_start, time_end,
                package_id, source_instance_id, detail_json
            )
            values (%s, %s, %s, %s, %s, %s, %s, %s)
            """,
            (
                capability_id,
                event_type,
                scope_identity,
                time_start,
                time_end,
                str(detail.get("package_id", "")),
                str(detail.get("source_instance_id", "")),
                Jsonb(detail),
            ),
        )


class CacheCoverageRepository:
    def find_for_scope(self, capability_id: str, scope_identity: str) -> tuple[CacheCoverage, ...]:
        if not _ensure_schema():
            return ()
        frame = query_dataframe(
            """
            select scope_identity, time_start, time_end, fresh_until, row_count, source_json
            from capability_cache_coverage
            where capability_id = %s and scope_identity = %s
            order by time_start asc
            """,
            (capability_id, scope_identity),
        )
        return self._from_frame(frame)

    def find_ranking_samples(self, capability_id: str, start: datetime, end: datetime) -> tuple[CacheCoverage, ...]:
        if not _ensure_schema():
            return ()
        frame = query_dataframe(
            """
            select scope_identity, time_start, time_end, fresh_until, row_count, source_json
            from capability_cache_coverage
            where capability_id = %s and time_start = %s and time_end = %s and scope_identity like %s escape '\\'
            order by updated_at desc, id desc
            """,
            (capability_id, start, end, _sql_like_descendant_prefix(RANKING_SAMPLE_SCOPE)),
        )
        return self._from_frame(frame)

    def find_session_scopes(self, scope_identities: tuple[str, ...]) -> tuple[CacheCoverage, ...]:
        if not scope_identities or not _ensure_schema():
            return ()
        frame = query_dataframe(
            """
            select scope_identity, time_start, time_end, fresh_until, row_count, source_json
            from capability_cache_coverage
            where capability_id = %s and scope_identity = any(%s)
            order by time_start desc, time_end desc
            """,
            (TRADING_SESSIONS_CAPABILITY, list(scope_identities)),
        )
        return self._from_frame(frame)

    def find_market_capital_flow_days(self, start: datetime, end: datetime) -> tuple[CacheCoverage, ...]:
        if not _ensure_schema():
            return ()
        frame = query_dataframe(
            """
            select scope_identity, time_start, time_end, fresh_until, row_count, source_json
            from capability_cache_coverage
            where capability_id = %s and scope_identity = %s and time_start between %s and %s
              and time_start = time_end and date_trunc('day', time_start) = time_start
            order by time_start
            """,
            (MARKET_CAPITAL_FLOW_CAPABILITY, MARKET_CAPITAL_FLOW_SCOPE, start, end),
        )
        return self._from_frame(frame)

    @staticmethod
    def _from_frame(frame: pd.DataFrame) -> tuple[CacheCoverage, ...]:
        if _is_empty_dataframe(frame):
            return ()
        return tuple(
            CacheCoverage(
                scope_identity=str(row["scope_identity"]),
                time_start=pd.Timestamp(row["time_start"]).to_pydatetime(),
                time_end=pd.Timestamp(row["time_end"]).to_pydatetime(),
                fresh_until=pd.Timestamp(row["fresh_until"]).to_pydatetime(),
                row_count=int(row["row_count"]),
                source_json=row["source_json"] if isinstance(row["source_json"], dict) else {},
            )
            for row in frame.to_dict("records")
        )

    def upsert_many(self, capability_id: str, coverages: Sequence[tuple[CacheScope, int, datetime, dict[str, object]]]) -> bool:
        if not _ensure_schema():
            return False
        params = [
            (capability_id, scope.scope_identity, scope.time_start, scope.time_end, fresh_until, row_count, Jsonb(source_json))
            for scope, row_count, fresh_until, source_json in coverages
        ]
        return execute_many(
            """
            insert into capability_cache_coverage (
                capability_id, scope_identity, time_start, time_end,
                fresh_until, row_count, source_json
            )
            values (%s, %s, %s, %s, %s, %s, %s)
            on conflict (capability_id, scope_identity, time_start, time_end) do update set
                fresh_until = excluded.fresh_until,
                row_count = excluded.row_count,
                source_json = excluded.source_json,
                updated_at = now()
            """,
            params,
        )


class CacheStatusRepository:
    def list(self) -> tuple[dict[str, object], ...]:
        if not _ensure_schema():
            return ()
        frame = query_dataframe(
            """
            select
                p.capability_id,
                p.enabled,
                p.read_enabled,
                p.write_enabled,
                p.ttl_seconds,
                p.time_field,
                p.key_fields,
                p.request_scope_fields,
                p.coverage_mode,
                coalesce(r.row_count, 0) as row_count,
                coalesce(c.coverage_count, 0) as coverage_count,
                a.last_hit_at,
                a.last_miss_at,
                a.last_write_at
            from capability_cache_policy p
            left join (
                select capability_id, count(*) as row_count
                from capability_cache_rows
                group by capability_id
            ) r on r.capability_id = p.capability_id
            left join (
                select capability_id, count(*) as coverage_count
                from capability_cache_coverage
                group by capability_id
            ) c on c.capability_id = p.capability_id
            left join (
                select
                    capability_id,
                    max(created_at) filter (where event_type = 'cache_hit') as last_hit_at,
                    max(created_at) filter (where event_type = 'cache_miss') as last_miss_at,
                    max(created_at) filter (where event_type = 'cache_write') as last_write_at
                from capability_cache_audit
                group by capability_id
            ) a on a.capability_id = p.capability_id
            order by p.capability_id asc
            """,
            (),
        )
        if _is_empty_dataframe(frame):
            return ()
        return tuple(_serialize_value(row) for row in frame.to_dict("records") if isinstance(row, dict))


class CacheRowRepository:
    def read(
        self,
        capability_id: str,
        time_start: datetime,
        time_end: datetime,
        never_expires: bool,
        identity_prefix: str = "",
        *,
        source_sha256: str = "",
    ) -> tuple[dict[str, object], ...]:
        if not _ensure_schema():
            return ()
        clauses = [
            "capability_id = %s",
            "time_key >= %s",
            "time_key <= %s",
            "(%s or fresh_until > now())",
            "payload_path <> ''",
        ]
        params: list[object] = [capability_id, time_start, time_end, never_expires]
        if identity_prefix != "":
            clauses.append("(identity_value = %s or identity_value like %s escape '\\')")
            params.extend((identity_prefix, _sql_like_descendant_prefix(identity_prefix)))
        if source_sha256:
            clauses.append("source_sha256 = %s")
            params.append(source_sha256)
        frame = query_dataframe(
            f"""
            select payload_sha256, payload_path, source_sha256, source_path
            from capability_cache_rows
            where {' and '.join(clauses)}
            order by time_key asc, identity_value asc
            """,
            tuple(params),
        )
        if _is_empty_dataframe(frame):
            return ()
        payloads: list[dict[str, object]] = []
        for row in frame.to_dict("records"):
            payload = get_payload(
                CachePayloadRef(
                    str(row["payload_sha256"]),
                    str(row["payload_path"]),
                    str(row["source_sha256"]),
                    str(row["source_path"]),
                )
            )
            if payload is not None:
                payloads.append(payload)
        return tuple(payloads)

    def upsert_many(self, capability_id: str, rows: Sequence[tuple[datetime, str, dict[str, object], dict[str, object], datetime]]) -> bool:
        if not _ensure_schema():
            return False
        params = [
            (
                capability_id,
                time_key,
                identity_value,
                payload_ref.payload_sha256,
                payload_ref.payload_path,
                payload_ref.source_sha256,
                payload_ref.source_path,
                fresh_until,
            )
            for time_key, identity_value, payload_json, source_json, fresh_until in rows
            for payload_ref in (put_payload(capability_id, time_key, payload_json, source_json),)
        ]
        return execute_many(
            """
            insert into capability_cache_rows (
                capability_id, time_key, identity_value,
                payload_sha256, payload_path, source_sha256, source_path,
                fresh_until
            )
            values (%s, %s, %s, %s, %s, %s, %s, %s)
            on conflict (capability_id, time_key, identity_value) do update set
                payload_sha256 = excluded.payload_sha256,
                payload_path = excluded.payload_path,
                source_sha256 = excluded.source_sha256,
                source_path = excluded.source_path,
                fresh_until = excluded.fresh_until,
                updated_at = now()
            """,
            params,
        )


def _field_values(request_identity: dict[str, object], field: str) -> tuple[object, ...]:
    value = request_identity.get(field, "")
    if field == "adjust" and value == "":
        value = "none"
    if value == "" and field == "code":
        value = request_identity.get("codes", "")
    if value == "" and field == "index_code":
        value = request_identity.get("index_codes", "")
    if value == "" and field == "market":
        value = request_identity.get("market_type", "")
    if isinstance(value, list):
        if value == []:
            return ("",)
        return tuple(value)
    if isinstance(value, tuple):
        if value == ():
            return ("",)
        return value
    return (value,)


def _time_range_from_request(request_identity: dict[str, object]) -> tuple[datetime, datetime]:
    trade_date = _normalize_text(request_identity.get("trade_date", ""))
    if trade_date != "":
        current = _datetime_from_date_text(trade_date)
        return current, current
    report_period = _normalize_text(request_identity.get("report_period", ""))
    if report_period != "":
        current = _parse_time_key(report_period)
        return current, current
    report_date = _normalize_text(request_identity.get("report_date", ""))
    if report_date != "":
        current = _datetime_from_date_text(report_date)
        return current, current
    announcement_date = _normalize_text(request_identity.get("announcement_date", ""))
    if announcement_date != "":
        current = _datetime_from_date_text(announcement_date)
        return current, current
    crawl_date = _normalize_text(request_identity.get("crawl_date", ""))
    if crawl_date != "":
        current = _datetime_from_date_text(crawl_date)
        return current, current
    survey_date = _normalize_text(request_identity.get("survey_date", ""))
    if survey_date != "":
        current = _datetime_from_date_text(survey_date)
        return current, current
    effective_date = _normalize_text(request_identity.get("effective_date", ""))
    if effective_date != "":
        current = _datetime_from_date_text(effective_date)
        return current, current
    announce_date = _normalize_text(request_identity.get("announce_date", ""))
    if announce_date != "":
        current = _datetime_from_date_text(announce_date)
        return current, current
    unlock_date = _normalize_text(request_identity.get("unlock_date", ""))
    if unlock_date != "":
        current = _datetime_from_date_text(unlock_date)
        return current, current
    change_date = _normalize_text(request_identity.get("change_date", ""))
    if change_date != "":
        current = _datetime_from_date_text(change_date)
        return current, current
    trade_month = _normalize_text(request_identity.get("trade_month", ""))
    if trade_month != "":
        return _month_range_from_text(trade_month)
    start_time = _normalize_text(request_identity.get("start_time", ""))
    end_time = _normalize_text(request_identity.get("end_time", ""))
    if start_time != "" or end_time != "":
        start = _parse_time_key(start_time or end_time)
        end = _parse_time_key(end_time or start_time)
        return start, end
    start_period = _normalize_text(request_identity.get("start_period", ""))
    end_period = _normalize_text(request_identity.get("end_period", ""))
    if start_period != "" or end_period != "":
        start = _parse_time_key(start_period or end_period)
        end = _parse_time_key(end_period or start_period)
        return start, end
    start_date = _normalize_text(request_identity.get("start_date", ""))
    end_date = _normalize_text(request_identity.get("end_date", ""))
    if start_date != "" or end_date != "":
        start = _datetime_from_date_text(start_date or end_date)
        end = _datetime_from_date_text(end_date or start_date)
        return start, end
    start_year = _normalize_text(request_identity.get("start_year", ""))
    end_year = _normalize_text(request_identity.get("end_year", ""))
    if start_year != "" or end_year != "":
        start = _datetime_from_date_text(f"{start_year or end_year}-01-01")
        end = _datetime_from_date_text(f"{end_year or start_year}-12-31")
        return start, end
    current = datetime.combine(datetime.now().date(), time.min)
    return current, current


def _request_scopes(policy: CachePolicy, request_identity: dict[str, object]) -> tuple[CacheScope, ...]:
    if policy.capability_id == "stocks.finance.indicators":
        codes = request_identity.get("codes", ())
        if isinstance(codes, str):
            codes = codes.split(",")
        values = [request_identity.get("code", ""), *(codes or ())]
        request_identity = {**request_identity, "code": list(dict.fromkeys(filter(None, values)))}
    if policy.capability_id == "stocks.finance.statements" and (
        request_identity.get("start_period") or request_identity.get("end_period")
    ):
        period = request_identity.get("report_period", "")
        request_identity = {
            **request_identity, "report_period": "",
            "start_period": request_identity.get("start_period") or period,
            "end_period": request_identity.get("end_period") or period,
        }
    if (
        policy.capability_id == "stocks.finance.main_business"
        and _normalize_text(request_identity.get("report_period", "")) == ""
        and _normalize_text(request_identity.get("start_period", "")) == ""
        and _normalize_text(request_identity.get("end_period", "")) == ""
    ):
        time_start, time_end = datetime.min, datetime.max
    else:
        time_start, time_end = _time_range_from_request(request_identity)
    if policy.request_scope_fields == ():
        return (CacheScope("", {}, time_start, time_end),)
    scopes: list[CacheScope] = [CacheScope("", {}, time_start, time_end)]
    for field in policy.request_scope_fields:
        next_scopes: list[CacheScope] = []
        for value in _field_values(request_identity, field):
            for scope in scopes:
                criteria = dict(scope.criteria) if _normalize_text(value) == "" else {**scope.criteria, field: value}
                scope_identity = build_scope_identity(criteria, policy.request_scope_fields)
                next_scopes.append(CacheScope(scope_identity, criteria, time_start, time_end))
        scopes = next_scopes
    return tuple(scopes)


def _payload_matches_scope(payload: dict[str, object], scope: CacheScope) -> bool:
    for field, value in scope.criteria.items():
        if _normalize_text(value) == "":
            continue
        if field in {"start_year", "end_year", "is_open", "sort_by", "limit", "offset", "include_delisted", "include_sources", "include_content_text"}:
            continue
        if field in {"event_type", "stock_code"} and _normalize_text(value) == "":
            continue
        payload_value = payload.get(field, "")
        if field == "codes":
            payload_value = payload.get("code", "")
        if field == "trade_date":
            if "request_trade_date" in payload:
                payload_value = payload["request_trade_date"]
            elif "trade_time" in payload:
                payload_value = str(payload["trade_time"])[:10]
        if field == "n" and "request_n" in payload:
            payload_value = payload["request_n"]
        if field == "stock_code":
            related_codes = payload.get("related_stock_codes", [])
            if isinstance(related_codes, list):
                if _normalize_text(value) not in {_normalize_text(item) for item in related_codes}:
                    return False
                continue
        if field == "market" and payload_value == "":
            payload_value = payload.get("market_type", "")
        if _normalize_text(payload_value) != _normalize_text(value):
            return False
    return True


def _filter_payloads(payloads: Sequence[dict[str, object]], scopes: Sequence[CacheScope]) -> tuple[dict[str, object], ...]:
    if scopes == ():
        return tuple(payloads)
    result: list[dict[str, object]] = []
    seen: set[str] = set()
    for payload in payloads:
        if not any(_payload_matches_scope(payload, scope) for scope in scopes):
            continue
        marker = repr(sorted(payload.items()))
        if marker in seen:
            continue
        seen.add(marker)
        result.append(payload)
    return tuple(result)


def _scope_identity_prefix(policy: CachePolicy, scope: CacheScope) -> str:
    scope_fields = policy.request_scope_fields
    if scope_fields == () or policy.key_fields[: len(scope_fields)] != scope_fields:
        return ""
    if any(_normalize_text(scope.criteria.get(field, "")) == "" for field in scope_fields):
        return ""
    return build_identity_value(scope.criteria, scope_fields)


_CONCEPT_FLOW_CAPABILITIES = {"concepts.indicators.money_flow", "concepts.indicators.money_flow.snapshot"}


def _concept_flow_coverage(policy: CachePolicy, request: dict[str, object],
                           payloads: Sequence[dict[str, object]], fresh_until: datetime,
                           source_json: dict[str, object]) -> list[tuple[CacheScope, int, datetime, dict[str, object]]]:
    # Never let missing days suppress a later scheduled retry.
    scope, = _request_scopes(policy, request)
    bounded = any(request.get(key) for key in ("trade_date", "start_date", "end_date"))
    counts: dict[datetime, int] = {}
    for payload in payloads:
        day = build_time_key(payload, policy.time_field)
        if all(payload.get(key) is None for key in ("inflow", "outflow", "net_inflow")):
            return []
        if not payload.get("concept_id") or not _payload_matches_scope(payload, scope):
            return []
        if bounded and not scope.time_start <= day <= scope.time_end:
            return []
        counts[day] = counts.get(day, 0) + 1
    ranges: list[tuple[CacheScope, int, datetime, dict[str, object]]] = []
    for day, count in sorted(counts.items()):
        start = day
        if policy.coverage_mode != "snapshot" and ranges and day - ranges[-1][0].time_end == timedelta(days=1):
            previous, size, _, _ = ranges.pop()
            start = previous.time_start
            count += size
        ranges.append((CacheScope(scope.scope_identity, scope.criteria, start, day), count, fresh_until, source_json))
    return ranges


def _build_actual_coverage_rows(
    policy: CachePolicy,
    scopes: Sequence[CacheScope],
    payloads: Sequence[dict[str, object]],
    fresh_until: datetime,
    source_json: dict[str, object],
) -> list[tuple[CacheScope, int, datetime, dict[str, object]]]:
    if policy.capability_id == "stocks.finance.main_business" and payloads != []:
        rows: list[tuple[CacheScope, int, datetime, dict[str, object]]] = []
        for scope in scopes:
            matched_payloads = [payload for payload in payloads if _payload_matches_scope(payload, scope)]
            if matched_payloads == []:
                continue
            time_keys = [build_time_key(payload, policy.time_field) for payload in matched_payloads]
            actual_scope = CacheScope(scope.scope_identity, scope.criteria, min(time_keys), max(time_keys))
            rows.append((actual_scope, len(matched_payloads), fresh_until, source_json))
        return rows
    if policy.capability_id in {"stocks.finance.indicators", "stocks.finance.statements"}:
        return [(scope, count, fresh_until, source_json) for scope in scopes
                if (count := sum(_payload_matches_scope(payload, scope) for payload in payloads))]
    if payloads == [] or not policy.capability_id.startswith("stocks.quotes."):
        return [(scope, sum(1 for payload in payloads if _payload_matches_scope(payload, scope)), fresh_until, source_json) for scope in scopes]
    rows: list[tuple[CacheScope, int, datetime, dict[str, object]]] = []
    for scope in scopes:
        matched_payloads = [payload for payload in payloads if _payload_matches_scope(payload, scope)]
        if matched_payloads == []:
            continue
        time_keys = [build_time_key(payload, policy.time_field) for payload in matched_payloads]
        actual_scope = CacheScope(scope.scope_identity, scope.criteria, min(time_keys), max(time_keys))
        rows.append((actual_scope, len(matched_payloads), fresh_until, source_json))
    return rows


def _coverage_covers(policy: CachePolicy, coverage: CacheCoverage, scope: CacheScope, now: datetime) -> bool:
    if not _is_fresh(policy, coverage.fresh_until, now):
        return False
    if policy.coverage_mode == "snapshot":
        return coverage.scope_identity == scope.scope_identity and coverage.time_start == scope.time_start and coverage.time_end == scope.time_end
    return coverage.time_start <= scope.time_start and coverage.time_end >= scope.time_end


def _coverage_overlaps(policy: CachePolicy, coverage: CacheCoverage, scope: CacheScope, now: datetime) -> bool:
    if not _is_fresh(policy, coverage.fresh_until, now):
        return False
    if policy.coverage_mode == "snapshot":
        return coverage.scope_identity == scope.scope_identity and coverage.time_start == scope.time_start and coverage.time_end == scope.time_end
    return coverage.time_start <= scope.time_end and coverage.time_end >= scope.time_start


def _coverage_read_range(policy: CachePolicy, coverage: CacheCoverage, scope: CacheScope) -> tuple[datetime, datetime]:
    if policy.coverage_mode == "snapshot":
        return scope.time_start, scope.time_end
    start = max(coverage.time_start, scope.time_start)
    end = min(coverage.time_end, scope.time_end)
    if policy.coverage_mode == "event_range" and start == end and start.time() == time.min:
        end = end + timedelta(days=1) - timedelta(microseconds=1)
    return start, end


def _source_json(report: ContractReport) -> dict[str, object]:
    definition = get_capability_template(report.contract_name)
    packages = sorted(report.source_request_counts)
    source_instances = [item.source_instance_id for item in report.source_instance_reports if item.request_count > 0]
    return {
        "packages": packages,
        "source_instances": source_instances,
        "merge_strategy": definition.default_merge_strategy,
        "fetched_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        "report": report.to_dict(),
    }


def _is_index_catalog_observation_policy(policy: CachePolicy) -> bool:
    return (
        policy.capability_id == "indexes.catalog"
        and policy.time_field == "as_of_date"
        and policy.coverage_mode == "snapshot"
        and policy.key_fields == ("observation_scope", "index_code")
        and policy.request_scope_fields == ("observation_scope",)
    )


def _valid_index_catalog_observation_scope(value: object) -> bool:
    if not isinstance(value, str) or not value.startswith(INDEX_CATALOG_OBSERVATION_PREFIX):
        return False
    digest = value[len(INDEX_CATALOG_OBSERVATION_PREFIX):]
    return len(digest) == 64 and all(char in "0123456789abcdef" for char in digest)


def _index_catalog_observation_receipt(payloads: Sequence[dict[str, object]], observation_scope: str) -> dict[str, object]:
    """Verify one capture-owned observation without inferring provider freshness."""
    if not _valid_index_catalog_observation_scope(observation_scope) or not payloads:
        raise ValueError("indexes.catalog observation requires a namespace and nonempty payloads")
    metadata = payloads[0].get("observation")
    if not isinstance(metadata, dict):
        raise ValueError("indexes.catalog observation metadata is missing")
    observed_at_text = metadata.get("observed_at")
    as_of_date = metadata.get("as_of_date")
    try:
        observed_at = datetime.fromisoformat(str(observed_at_text))
    except (TypeError, ValueError) as exc:
        raise ValueError("indexes.catalog observation time is invalid") from exc
    if observed_at.tzinfo is None or observed_at.utcoffset() is None or observed_at.date().isoformat() != as_of_date:
        raise ValueError("indexes.catalog observation requires a timezone and matching as_of_date")
    expected_metadata = {
        "mode": "local_observation",
        "source": INDEX_CATALOG_OBSERVATION_SOURCE,
        "observed_at": observed_at_text,
        "as_of_date": as_of_date,
        "observation_scope": observation_scope,
    }
    codes: set[str] = set()
    for payload in payloads:
        code = payload.get("index_code")
        if (
            not isinstance(code, str) or not code or code in codes
            or payload.get("observation") != expected_metadata
            or payload.get("observed_at") != observed_at_text
            or payload.get("as_of_date") != as_of_date
            or payload.get("observation_scope") != observation_scope
        ):
            raise ValueError("indexes.catalog observation payloads are incoherent")
        codes.add(code)
    canonical_payloads = json.dumps(sorted(payloads, key=lambda payload: str(payload["index_code"])), sort_keys=True, ensure_ascii=False, separators=(",", ":"))
    return {
        **expected_metadata,
        "row_count": len(payloads),
        "payload_sha256": hashlib.sha256(canonical_payloads.encode("utf-8")).hexdigest(),
    }


def _news_page_identity(request_identity: dict[str, object]) -> dict[str, object] | None:
    filters = dict(request_identity)
    if filters.pop("news_page_source", NEWS_FACT_SOURCE) != NEWS_FACT_SOURCE:
        return None
    return news_request_identity(filters)


def _news_page_valid(payloads: Sequence[dict[str, object]], identity: dict[str, object]) -> bool:
    if not 0 < len(payloads) <= identity["limit"]:
        return False
    seen = set()
    for payload in payloads:
        event_id = payload.get("event_id")
        if not isinstance(event_id, str) or not event_id or event_id in seen:
            return False
        seen.add(event_id)
        bindings = news_stock_bindings(payload)
        if bindings is None or any(payload.get(key) != value for key, value in bindings.items()):
            return False
        if not news_event_matches(payload, identity):
            return False
        if (not identity["include_sources"] and payload.get("sources")) or (
            not identity["include_content_text"] and payload.get("content_text")
        ):
            return False
    return True


def _adopted_sample_source(capability_id: str, source: dict[str, object]) -> dict[str, str] | None:
    """Recover the single adopted instance from a coherent sample report."""
    report = source.get("report")
    if not isinstance(report, dict) or report.get("capability_id") != capability_id or report.get("contract_name") != capability_id:
        return None
    hits = report.get("source_hit_counts")
    reported_requests = report.get("source_request_counts")
    instances = report.get("source_instance_reports")
    if not isinstance(hits, dict) or not isinstance(reported_requests, dict) or not isinstance(instances, list):
        return None
    selected = None
    request_counts: dict[str, int] = {}
    requested_instances: list[str] = []
    seen_instances: set[str] = set()
    for instance in instances:
        if not isinstance(instance, dict):
            return None
        package, instance_id, handler = (instance.get(key) for key in ("package_id", "source_instance_id", "handler"))
        if not all(isinstance(value, str) and value.strip() for value in (package, instance_id, handler)):
            return None
        if instance_id in seen_instances:
            return None
        seen_instances.add(instance_id)
        requests, successes, errors = (instance.get(key) for key in ("request_count", "success_count", "error_count"))
        if not all(type(count) is int and count >= 0 for count in (requests, successes, errors)) or requests != successes + errors:
            return None
        request_counts[package] = request_counts.get(package, 0) + requests
        if requests:
            requested_instances.append(instance_id)
        adopted = instance.get("adopted", False)
        if type(adopted) is not bool:
            return None
        if adopted:
            if selected is not None or (requests, successes, errors) != (1, 1, 0):
                return None
            selected = {"provider": package, "source_instance_id": instance_id, "handler": handler}
    if selected is None or any(type(count) is not int for count in (*hits.values(), *reported_requests.values())):
        return None
    expected_hits = {package: int(package == selected["provider"]) for package in request_counts}
    if (
        hits != expected_hits
        or reported_requests != request_counts
        or source.get("packages") != sorted(request_counts)
        or source.get("source_instances") != requested_instances
    ):
        return None
    return selected


_ranking_sample_source = _adopted_sample_source


def _sample_digest(value: object) -> str:
    canonical = json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False)
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


_ranking_sample_digest = _sample_digest


_MARKET_CAPITAL_FLOW_RECEIPT_KEY = "market_capital_flow"


def _market_capital_flow_rowset(digest: str) -> str:
    return f"{MARKET_CAPITAL_FLOW_SCOPE}|rowset={digest}"


def _market_capital_flow_receipt(
    payload: dict[str, object], source: dict[str, object], selected: dict[str, str],
) -> dict[str, str]:
    metadata = {
        "scope": MARKET_CAPITAL_FLOW_SCOPE,
        "capability_id": MARKET_CAPITAL_FLOW_CAPABILITY,
        "market_scope": STOCK_FINANCIAL_MARKET_SCOPE,
        "net_measure": "native_shsz_cny",
        # Optional gross amounts describe the source response, not proof
        # of complete stock-level coverage for that date.
        "gross_measure": (
            "same_source_observed_cny"
            if payload["main_inflow"] is not None or payload["main_outflow"] is not None
            else "unavailable"
        ),
        "trade_date": str(payload["trade_date"]),
        **selected,
        "source_report_sha256": _sample_digest(source),
    }
    return {**metadata, "rowset_sha256": _sample_digest({**metadata, "item": payload})}


_TRADING_SESSION_RECEIPT_KEY = "trading_sessions_snapshot"


def _trading_session_scope(code: str) -> str:
    return f"{TRADING_SESSIONS_PROOF}|codes={code}"


def _trading_session_rowset(digest: str) -> str:
    return f"{TRADING_SESSIONS_PROOF}|rowset={digest}"


def _trading_session_receipt(
    code: str, day: str, payloads: Sequence[dict[str, object]], source: dict[str, object], selected: dict[str, str],
) -> dict[str, str]:
    metadata = {
        "scope": TRADING_SESSIONS_PROOF,
        "capability_id": TRADING_SESSIONS_CAPABILITY,
        "code": code,
        "as_of_date": day,
        **selected,
        "source_report_sha256": _sample_digest(source),
    }
    return {**metadata, "rowset_sha256": _sample_digest({**metadata, "items": payloads})}


def _ranking_sample_receipt(
    capability_id: str,
    identity: dict[str, object],
    payloads: tuple[dict[str, object], ...],
    source: dict[str, object],
    selected: dict[str, str],
) -> dict[str, object]:
    metadata = {
        "scope": RANKING_SAMPLE_SCOPE,
        "capability_id": capability_id,
        "request": identity,
        "observed_count": len(payloads),
        **selected,
        "source_report_sha256": _ranking_sample_digest(source),
    }
    return {**metadata, "rowset_sha256": _ranking_sample_digest({**metadata, "items": payloads})}


_RANKING_SAMPLE_LIMIT_PREFIX = f"{RANKING_SAMPLE_SCOPE}|limit="


def _ranking_sample_rowset(digest: str) -> str:
    return f"{RANKING_SAMPLE_SCOPE}|rowset={digest}"


class UnifiedPostgresCacheStore:
    def __init__(self) -> None:
        self.policies = CachePolicyRepository()
        self.rows = CacheRowRepository()
        self.coverage = CacheCoverageRepository()
        self.audit = CacheAuditRepository()
        self.status = CacheStatusRepository()

    def read(self, capability_id: str, request_identity: dict[str, object]) -> CacheReadResult:
        session_codes = trading_session_request_codes(request_identity) if capability_id == TRADING_SESSIONS_CAPABILITY else ()
        policy = self.policies.get(capability_id)
        if policy is None or not policy.enabled or not policy.read_enabled:
            self.audit.write(capability_id, "cache_skip", "", None, None, {"reason": "policy_disabled"})
            return CacheReadResult(CACHE_SKIP, (), "", None, None, {"reason": "policy_disabled"})
        if _is_index_catalog_observation_policy(policy):
            return self._read_index_catalog_observation(policy, request_identity)
        if capability_id == "indexes.members":
            return self._read_audited_index_members(policy, request_identity)
        if capability_id == NEWS_CAPABILITY:
            return self._read_news_page(policy, request_identity)
        if capability_id in RANKING_CAPABILITIES:
            return self._read_ranking_sample(policy, request_identity)
        if capability_id == MARKET_CAPITAL_FLOW_CAPABILITY:
            return self._read_market_capital_flow(policy, request_identity)
        if capability_id == TRADING_SESSIONS_CAPABILITY:
            return self._read_trading_sessions(policy, session_codes)
        scopes = _request_scopes(policy, request_identity)
        now = datetime.now()
        full_coverages: list[tuple[CacheScope, CacheCoverage]] = []
        partial_coverages: list[tuple[CacheScope, CacheCoverage]] = []
        stale_count = 0
        for scope in scopes:
            coverages = self.coverage.find_for_scope(capability_id, scope.scope_identity)
            stale_count += sum(1 for item in coverages if not _is_fresh(policy, item.fresh_until, now))
            if capability_id.startswith("stocks.finance."):
                # Prefer an exact receipt when a wider interval also covers this request.
                coverages = sorted(coverages, key=lambda item: item.time_end - item.time_start)
            full = next((item for item in coverages if _coverage_covers(policy, item, scope, now)), None)
            if full is not None:
                full_coverages.append((scope, full))
                continue
            partial_coverages.extend((scope, item) for item in coverages if _coverage_overlaps(policy, item, scope, now))
        if len(full_coverages) == len(scopes):
            detail = {}
            if capability_id.startswith("stocks.finance.") and not is_strict_public_read():
                # A newer write can replace rows within an older coverage interval.
                # Verify the rowset against the same receipt before reusing its binding.
                verified = []
                bindings = set()
                for scope, coverage in full_coverages:
                    rows = self.rows.read(
                        capability_id, coverage.time_start, coverage.time_end, _policy_ignores_ttl(policy),
                        _scope_identity_prefix(policy, scope), source_sha256=_sample_digest(coverage.source_json),
                    )
                    matched = [row for row in rows if _payload_matches_scope(row, scope)]
                    if not matched or len(matched) != coverage.row_count:
                        return CacheReadResult(CACHE_MISS, (), scope.scope_identity, scope.time_start, scope.time_end,
                                               {"reason": "incomplete_finance_receipt"})
                    verified.extend(row for row in matched if scope.time_start <= build_time_key(row, policy.time_field) <= scope.time_end)
                    bindings.add(coverage.source_json.get("report", {}).get("source_binding", ""))
                detail["source_bindings"] = sorted(bindings)
                payloads = tuple(verified)
            else:
                has_binding_receipt = any(
                    coverage.source_json.get("report", {}).get("source_binding")
                    for _, coverage in full_coverages
                )
                if has_binding_receipt and not is_strict_public_read():
                    verified = []
                    bindings = set()
                    for scope, coverage in full_coverages:
                        rows = self.rows.read(
                            capability_id, coverage.time_start, coverage.time_end,
                            _policy_ignores_ttl(policy), _scope_identity_prefix(policy, scope),
                            source_sha256=_sample_digest(coverage.source_json),
                        )
                        matched = [row for row in rows if _payload_matches_scope(row, scope)]
                        if not matched or len(matched) != coverage.row_count:
                            return CacheReadResult(
                                CACHE_MISS, (), scope.scope_identity, scope.time_start, scope.time_end,
                                {"reason": "incomplete_source_binding_receipt"},
                            )
                        verified.extend(
                            row for row in matched
                            if scope.time_start <= build_time_key(row, policy.time_field) <= scope.time_end
                        )
                        bindings.add(coverage.source_json.get("report", {}).get("source_binding", ""))
                    payloads = tuple(verified)
                    detail["source_bindings"] = sorted(bindings)
                else:
                    payloads = self._read_covered_payloads(policy, capability_id, full_coverages)
                    if not is_strict_public_read():
                        detail["source_bindings"] = sorted({
                            str(coverage.source_json.get("report", {}).get("source_binding", ""))
                            for _, coverage in full_coverages
                        })
            items = _filter_payloads(payloads, scopes)
            scope_identity = "|".join(scope.scope_identity for scope in scopes)
            first_scope = scopes[0]
            self.audit.write(capability_id, "cache_hit", scope_identity, first_scope.time_start, first_scope.time_end, {"row_count": len(items)})
            return CacheReadResult(CACHE_HIT, items, scope_identity, first_scope.time_start, first_scope.time_end, {"row_count": len(items), **detail})
        if partial_coverages != []:
            payloads = self._read_covered_payloads(policy, capability_id, partial_coverages)
            items = _filter_payloads(payloads, scopes)
            first_scope = scopes[0]
            scope_identity = "|".join(scope.scope_identity for scope in scopes)
            self.audit.write(capability_id, "cache_partial_hit", scope_identity, first_scope.time_start, first_scope.time_end, {"row_count": len(items)})
            return CacheReadResult(CACHE_PARTIAL_HIT, items, scope_identity, first_scope.time_start, first_scope.time_end, {"row_count": len(items)})
        first_scope = scopes[0]
        scope_identity = "|".join(scope.scope_identity for scope in scopes)
        event_type = "cache_stale" if stale_count else "cache_miss"
        self.audit.write(capability_id, event_type, scope_identity, first_scope.time_start, first_scope.time_end, {"stale_count": stale_count})
        status = CACHE_STALE if stale_count else CACHE_MISS
        return CacheReadResult(status, (), scope_identity, first_scope.time_start, first_scope.time_end, {"stale_count": stale_count})

    def _read_news_page(self, policy: CachePolicy, request_identity: dict[str, object]) -> CacheReadResult:
        identity = _news_page_identity(request_identity)
        if identity is None or not identity["trade_date"] or not identity["limit"]:
            return CacheReadResult(CACHE_MISS, (), "", None, None, {})
        key = news_page_scope(identity, NEWS_FACT_SOURCE)
        day = datetime.fromisoformat(identity["trade_date"])
        miss = CacheReadResult(CACHE_MISS, (), key, day, day, {})
        entries = [
            entry for entry in self.coverage.find_for_scope(NEWS_CAPABILITY, key)
            if entry.scope_identity == key and entry.time_start == day and entry.time_end == day
        ]
        if len(entries) != 1:
            return miss
        entry = entries[0]
        if not _is_fresh(policy, entry.fresh_until, datetime.now()) or not 0 < entry.row_count <= identity["limit"]:
            return miss
        digest = entry.source_json.get("rowset_sha256")
        if not isinstance(digest, str) or len(digest) != 64 or any(char not in "0123456789abcdef" for char in digest):
            return miss
        receipt = {"source": NEWS_FACT_SOURCE, "request": identity, "row_count": entry.row_count, "rowset_sha256": digest}
        if entry.source_json != receipt:
            return miss
        items = self.rows.read(
            NEWS_CAPABILITY, day, day, _policy_ignores_ttl(policy), f"{key}|rows={digest}",
            source_sha256=news_page_digest(receipt),
        )
        if len(items) != entry.row_count or not _news_page_valid(items, identity):
            return miss
        try:
            if news_page_digest(items) != digest:
                return miss
        except (TypeError, ValueError):
            return miss
        return CacheReadResult(CACHE_HIT, items, key, day, day, {"news_page": receipt})

    def _write_news_page(
        self, policy: CachePolicy, request_identity: dict[str, object], items: Sequence[object], report: ContractReport,
    ) -> CacheWriteResult:
        skip = CacheWriteResult(CACHE_SKIP, 0, 0)
        identity = _news_page_identity(request_identity)
        if (
            not policy.enabled or identity is None or not identity["trade_date"]
            or report.contract_name != NEWS_CAPABILITY
            or report.source_hit_counts != {NEWS_FACT_SOURCE: 1}
            or report.source_request_counts != {NEWS_FACT_SOURCE: 1}
        ):
            return skip
        # Preserve the SDK fields, including the original timestamp strings.
        payloads = tuple(
            BaseModel.model_dump(item) if isinstance(item, BaseModel) else _serialize_value(item)
            for item in items
        )
        if not all(isinstance(item, dict) for item in payloads) or not _news_page_valid(payloads, identity):
            return skip
        try:
            digest = news_page_digest(payloads)
        except (TypeError, ValueError):
            return skip
        day = datetime.fromisoformat(identity["trade_date"])
        key = news_page_scope(identity, NEWS_FACT_SOURCE)
        receipt = {"source": NEWS_FACT_SOURCE, "request": identity, "row_count": len(payloads), "rowset_sha256": digest}
        fresh_until = _fresh_until_from_ttl(datetime.now(), policy.ttl_seconds)
        # Distinct content and ordinals keep retained versions apart and preserve page order.
        rows = [
            (day, f"{key}|rows={digest}|position={position:018d}", payload, receipt, fresh_until)
            for position, payload in enumerate(payloads)
        ]
        if not self.rows.upsert_many(NEWS_CAPABILITY, rows):
            return skip
        scope = CacheScope(key, {}, day, day)
        coverage_ok = self.coverage.upsert_many(NEWS_CAPABILITY, ((scope, len(rows), fresh_until, receipt),))
        return CacheWriteResult("write" if coverage_ok else CACHE_SKIP, len(rows), int(coverage_ok))

    def _read_ranking_sample(self, policy: CachePolicy, request_identity: dict[str, object]) -> CacheReadResult:
        capability = policy.capability_id
        if request_identity.get("market_scope") != STOCK_FINANCIAL_MARKET_SCOPE:
            return CacheReadResult(CACHE_MISS, (), RANKING_SAMPLE_SCOPE, None, None, {"reason": "market_scope_required"})
        identity = ranking_request_identity(capability, request_identity)
        start, end = ranking_request_bounds(identity)
        limit = int(identity["limit"])
        miss = CacheReadResult(CACHE_MISS, (), RANKING_SAMPLE_SCOPE, start, end, {})
        for entry in self.coverage.find_ranking_samples(capability, start, end):
            suffix = entry.scope_identity.removeprefix(_RANKING_SAMPLE_LIMIT_PREFIX)
            if not suffix.isascii() or not suffix.isdecimal():
                continue
            try:
                captured_limit = int(suffix)
            except ValueError:
                continue
            if captured_limit >= limit and entry.scope_identity == f"{_RANKING_SAMPLE_LIMIT_PREFIX}{captured_limit}":
                break
        else:
            return miss
        if (
            entry.time_start != start or entry.time_end != end
            or not _is_fresh(policy, entry.fresh_until, datetime.now())
            or not 0 < entry.row_count <= captured_limit
        ):
            return miss
        source = {key: value for key, value in entry.source_json.items() if key != "research_ranking"}
        selected = _ranking_sample_source(capability, source)
        receipt = entry.source_json.get("research_ranking")
        if selected is None or not isinstance(receipt, dict):
            return miss
        digest = receipt.get("rowset_sha256")
        if not isinstance(digest, str) or len(digest) != 64 or any(char not in "0123456789abcdef" for char in digest):
            return miss
        captured_identity = {**identity, "limit": captured_limit}
        try:
            payloads = self.rows.read(
                capability, start, end, _policy_ignores_ttl(policy), _ranking_sample_rowset(digest),
                source_sha256=_ranking_sample_digest(entry.source_json),
            )
            if len(payloads) != entry.row_count or payloads != ranking_sample_payloads(capability, captured_identity, payloads):
                return miss
            if receipt != _ranking_sample_receipt(capability, captured_identity, payloads, source, selected):
                return miss
        except (TypeError, ValueError):
            return miss
        return CacheReadResult(CACHE_HIT, payloads[:limit], entry.scope_identity, start, end, {"research_ranking": receipt})

    def _write_ranking_sample(
        self, policy: CachePolicy, request_identity: dict[str, object], items: Sequence[object], report: ContractReport,
    ) -> CacheWriteResult:
        skip = CacheWriteResult(CACHE_SKIP, 0, 0)
        capability = policy.capability_id
        if not policy.enabled or request_identity.get("market_scope") != STOCK_FINANCIAL_MARKET_SCOPE or report.capability_id != capability:
            return skip
        identity = ranking_request_identity(capability, request_identity)
        if not 0 < len(items) <= int(identity["limit"]):
            return skip
        source = _source_json(report)
        selected = _ranking_sample_source(capability, source)
        payloads = ranking_sample_payloads(capability, identity, items)
        if selected is None or not payloads or len(payloads) != len(items):
            return skip
        try:
            receipt = _ranking_sample_receipt(capability, identity, payloads, source, selected)
        except (TypeError, ValueError):
            return skip
        source_json = {**source, "research_ranking": receipt}
        prefix = _ranking_sample_rowset(str(receipt["rowset_sha256"]))
        start, end = ranking_request_bounds(identity)
        fresh_until = _fresh_until_from_ttl(datetime.now(), policy.ttl_seconds)
        rows = [
            (
                datetime.fromisoformat(str(payload["trade_date"])) if "trade_date" in payload else start,
                f"{prefix}|position={position:018d}",
                payload,
                source_json,
                fresh_until,
            )
            for position, payload in enumerate(payloads)
        ]
        if not self.rows.upsert_many(capability, rows):
            return skip
        scope = CacheScope(f"{_RANKING_SAMPLE_LIMIT_PREFIX}{identity['limit']}", {}, start, end)
        coverage_ok = self.coverage.upsert_many(capability, ((scope, len(rows), fresh_until, source_json),))
        return CacheWriteResult("write" if coverage_ok else CACHE_SKIP, len(rows), int(coverage_ok))

    def _read_market_capital_flow(self, policy: CachePolicy, request_identity: dict[str, object]) -> CacheReadResult:
        if request_identity.get("market_scope") != STOCK_FINANCIAL_MARKET_SCOPE:
            return CacheReadResult(CACHE_MISS, (), "", None, None, {"reason": "market_scope_required", "closed_days": []})
        now = datetime.now()
        today = market_capital_flow_today()
        identity = market_capital_flow_identity(request_identity, today)
        start, end = identity["start_date"], identity["end_date"]
        start_day, end_day = datetime.fromisoformat(start), datetime.fromisoformat(end)
        through = min(end, today.isoformat())
        closed: set[str] = set()
        found: dict[str, dict[str, object]] = {}
        if start <= through:
            closed = market_capital_flow_closed_days(start, through)
            for coverage in self.coverage.find_market_capital_flow_days(start_day, datetime.fromisoformat(through)):
                day = coverage.time_start.date().isoformat()
                if day in closed or not _is_fresh(policy, coverage.fresh_until, now):
                    continue
                payload = self._verified_market_capital_flow_day(policy, coverage, day)
                if payload is not None:
                    found[day] = payload
        complete = len(found) + len(closed) == (end_day - start_day).days + 1
        status = CACHE_HIT if complete else CACHE_PARTIAL_HIT if found else CACHE_MISS
        items = tuple(found[day] for day in sorted(found))
        detail = {"closed_days": sorted(closed)}
        self.audit.write(
            policy.capability_id, f"cache_{status}", MARKET_CAPITAL_FLOW_SCOPE,
            start_day, end_day, {**detail, "row_count": len(items)},
        )
        return CacheReadResult(status, items, MARKET_CAPITAL_FLOW_SCOPE, start_day, end_day, detail)

    def _verified_market_capital_flow_day(
        self, policy: CachePolicy, coverage: CacheCoverage, day: str,
    ) -> dict[str, object] | None:
        if coverage.row_count != 1:
            return None
        capability = policy.capability_id
        source_json = coverage.source_json
        receipt = source_json.get(_MARKET_CAPITAL_FLOW_RECEIPT_KEY)
        source = {key: value for key, value in source_json.items() if key != _MARKET_CAPITAL_FLOW_RECEIPT_KEY}
        selected = _adopted_sample_source(capability, source)
        if selected is None or not isinstance(receipt, dict):
            return None
        digest = receipt.get("rowset_sha256")
        if not isinstance(digest, str) or len(digest) != 64 or any(char not in "0123456789abcdef" for char in digest):
            return None
        try:
            payloads = self.rows.read(
                capability, coverage.time_start, coverage.time_end, _policy_ignores_ttl(policy),
                _market_capital_flow_rowset(digest), source_sha256=_sample_digest(source_json),
            )
            if len(payloads) != 1:
                return None
            payload = payloads[0]
            item = market_capital_flow_observation(payload)
            if item is None or item.trade_date != day or payload != item.model_dump():
                return None
            return payload if receipt == _market_capital_flow_receipt(payload, source, selected) else None
        except (TypeError, ValueError):
            return None

    def _write_market_capital_flow(
        self, policy: CachePolicy, request_identity: dict[str, object], items: Sequence[object], report: ContractReport,
    ) -> CacheWriteResult:
        skip = CacheWriteResult(CACHE_SKIP, 0, 0)
        capability = policy.capability_id
        if not policy.enabled or request_identity.get("market_scope") != STOCK_FINANCIAL_MARKET_SCOPE or report.capability_id != capability:
            return skip
        now = datetime.now()
        today = market_capital_flow_today()
        identity = market_capital_flow_identity(request_identity, today)
        source = _source_json(report)
        selected = _adopted_sample_source(capability, source)
        if selected is None:
            return skip
        observations = market_capital_flow_rows(
            tuple(items), identity["start_date"], min(identity["end_date"], today.isoformat()), set(),
        )
        if not observations:
            return skip
        closed = market_capital_flow_closed_days(min(observations), max(observations))
        fresh_until = _fresh_until_from_ttl(now, policy.ttl_seconds)
        rows = []
        coverages = []
        try:
            for day in sorted(observations.keys() - closed):
                payload = observations[day].model_dump()
                receipt = _market_capital_flow_receipt(payload, source, selected)
                source_json = {**source, _MARKET_CAPITAL_FLOW_RECEIPT_KEY: receipt}
                time_key = datetime.fromisoformat(day)
                rows.append((time_key, _market_capital_flow_rowset(receipt["rowset_sha256"]), payload, source_json, fresh_until))
                scope = CacheScope(MARKET_CAPITAL_FLOW_SCOPE, {"market_scope": identity["market_scope"]}, time_key, time_key)
                coverages.append((scope, 1, fresh_until, source_json))
        except (TypeError, ValueError):
            return skip
        if not rows or not self.rows.upsert_many(capability, rows):
            return skip
        coverage_ok = self.coverage.upsert_many(capability, coverages)
        written = len(coverages) if coverage_ok else 0
        self.audit.write(
            capability, "cache_write" if coverage_ok else "cache_skip", MARKET_CAPITAL_FLOW_SCOPE,
            rows[0][0], rows[-1][0], {**selected, "row_count": len(rows), "coverage_count": written},
        )
        return CacheWriteResult("write" if coverage_ok else CACHE_SKIP, len(rows), written)

    def _read_trading_sessions(self, policy: CachePolicy, codes: tuple[str, ...]) -> CacheReadResult:
        scopes = tuple(_trading_session_scope(code) for code in codes)
        if not scopes:
            return CacheReadResult(CACHE_MISS, (), "", None, None, {})
        now = datetime.now()
        newest: dict[str, CacheCoverage] = {}
        for entry in self.coverage.find_session_scopes(scopes):
            if entry.time_start == entry.time_end and entry.time_start.time() == time.min and entry.time_start <= now:
                newest.setdefault(entry.scope_identity, entry)

        items = []
        days = []
        for code, scope in zip(codes, scopes):
            entry = newest.get(scope)
            if entry is None or not _is_fresh(policy, entry.fresh_until, now):
                continue
            verified = self._verified_trading_sessions(policy, code, entry)
            if verified:
                items.extend(verified)
                days.append(entry.time_start)
        status = CACHE_HIT if len(days) == len(codes) else CACHE_PARTIAL_HIT if days else CACHE_MISS
        return CacheReadResult(
            status, tuple(items), "|".join(scopes), min(days) if days else None, max(days) if days else None,
            {"row_count": len(items)},
        )

    def _verified_trading_sessions(
        self, policy: CachePolicy, code: str, coverage: CacheCoverage,
    ) -> tuple[dict[str, object], ...]:
        capability = policy.capability_id
        source = {key: value for key, value in coverage.source_json.items() if key != _TRADING_SESSION_RECEIPT_KEY}
        selected = _adopted_sample_source(capability, source)
        receipt = coverage.source_json.get(_TRADING_SESSION_RECEIPT_KEY)
        if selected is None or not isinstance(receipt, dict) or coverage.row_count != 5:
            return ()
        digest = receipt.get("rowset_sha256")
        if not isinstance(digest, str) or len(digest) != 64 or any(char not in "0123456789abcdef" for char in digest):
            return ()
        day = coverage.time_start.date().isoformat()
        try:
            payloads = self.rows.read(
                capability, coverage.time_start, coverage.time_end, _policy_ignores_ttl(policy),
                _trading_session_rowset(digest), source_sha256=_sample_digest(coverage.source_json),
            )
            canonical = trading_session_payloads(payloads, (code,))
            if not canonical:
                return ()
            rows = tuple({**row, "as_of_date": day} for row in canonical)
            stored = tuple(sorted(payloads, key=lambda row: row["start_time"]))
            if stored != rows or receipt != _trading_session_receipt(code, day, rows, source, selected):
                return ()
        except (TypeError, ValueError):
            return ()
        return rows

    def _write_trading_sessions(
        self, policy: CachePolicy, codes: tuple[str, ...], items: Sequence[object], report: ContractReport,
    ) -> CacheWriteResult:
        skip = CacheWriteResult(CACHE_SKIP, 0, 0)
        capability = policy.capability_id
        if not policy.enabled or not codes or report.capability_id != capability:
            return skip
        payloads = trading_session_payloads(items, codes)
        if not payloads:
            return skip
        source = _source_json(report)
        selected = _adopted_sample_source(capability, source)
        if selected is None:
            return skip

        written_at = datetime.now()
        day = datetime.combine(written_at.date(), time.min)
        day_text = day.date().isoformat()
        fresh_until = _fresh_until_from_ttl(written_at, policy.ttl_seconds)
        by_code: dict[str, list[dict[str, object]]] = {code: [] for code in codes}
        for payload in payloads:
            by_code[payload["code"]].append({**payload, "as_of_date": day_text})
        rows = []
        coverages = []
        try:
            for code, code_rows in by_code.items():
                receipt = _trading_session_receipt(code, day_text, code_rows, source, selected)
                source_json = {**source, _TRADING_SESSION_RECEIPT_KEY: receipt}
                prefix = _trading_session_rowset(receipt["rowset_sha256"])
                rows.extend(
                    (day, f"{prefix}|{build_identity_value(payload, TRADING_SESSION_KEYS)}", payload, source_json, fresh_until)
                    for payload in code_rows
                )
                scope = CacheScope(_trading_session_scope(code), {"codes": code}, day, day)
                coverages.append((scope, len(code_rows), fresh_until, source_json))
        except (TypeError, ValueError):
            return skip
        rows_ok = self.rows.upsert_many(capability, rows)
        coverage_ok = rows_ok and self.coverage.upsert_many(capability, coverages)
        row_count = len(rows) if rows_ok else 0
        coverage_count = len(coverages) if coverage_ok else 0
        self.audit.write(
            capability, "cache_write" if coverage_ok else "cache_skip",
            "|".join(scope.scope_identity for scope, _, _, _ in coverages), day, day,
            {"row_count": row_count, "coverage_count": coverage_count},
        )
        return CacheWriteResult("write" if coverage_ok else CACHE_SKIP, row_count, coverage_count)

    def _read_audited_index_members(self, policy: CachePolicy, request_identity: dict[str, object]) -> CacheReadResult:
        from quotemux.index_member_capture import AUDIT_NAMESPACE, is_audited_policy, snapshot_receipt

        if not is_audited_policy(policy) or request_identity.get("audit_namespace") != AUDIT_NAMESPACE:
            return CacheReadResult(CACHE_SKIP, (), "", None, None, {"reason": "audited_namespace_required"})
        scope_identity = build_scope_identity(request_identity, policy.request_scope_fields)
        coverages = self.coverage.find_for_scope(policy.capability_id, scope_identity)
        requested_date = str(request_identity.get("trade_date", ""))
        if requested_date:
            requested_day = _datetime_from_date_text(requested_date)
            coverages = tuple(item for item in coverages if item.time_start == requested_day and item.time_end == requested_day)
        fresh = [item for item in coverages if _is_fresh(policy, item.fresh_until, datetime.now())]
        if not fresh:
            return CacheReadResult(CACHE_STALE if coverages else CACHE_MISS, (), scope_identity, None, None, {"stale_count": len(coverages)})
        coverage = max(fresh, key=lambda item: (item.time_start, item.time_end))
        try:
            receipt = coverage.source_json.get("member_snapshot")
            if not isinstance(receipt, dict) or not isinstance(receipt.get("receipt_id"), str):
                raise ValueError("audited index member coverage receipt is missing")
            prefix = build_identity_value({**request_identity, "audit_receipt_id": receipt["receipt_id"]}, policy.key_fields[:-1])
            payloads = self.rows.read(policy.capability_id, coverage.time_start, coverage.time_end, _policy_ignores_ttl(policy), prefix)
            actual_receipt = snapshot_receipt(payloads)
            observed_day = _datetime_from_date_text(str(actual_receipt["request_identity"]["trade_date"]))
            if (
                receipt != actual_receipt or coverage.row_count != len(payloads)
                or actual_receipt["request_identity"]["index_code"] != request_identity.get("index_code")
                or coverage.time_start != observed_day or coverage.time_end != observed_day
                or coverage.scope_identity != scope_identity
            ):
                raise ValueError("audited index member coverage is incoherent")
        except (TypeError, ValueError, KeyError) as exc:
            return CacheReadResult(CACHE_PARTIAL_HIT, (), scope_identity, coverage.time_start, coverage.time_end, {"reason": "invalid_member_snapshot", "error": str(exc)})
        return CacheReadResult(CACHE_HIT, tuple(payloads), scope_identity, coverage.time_start, coverage.time_end, {"row_count": len(payloads), "member_snapshot": receipt, "fresh_until": coverage.fresh_until.isoformat()})

    def _read_index_catalog_observation(self, policy: CachePolicy, request_identity: dict[str, object]) -> CacheReadResult:
        observation_scope = request_identity.get("observation_scope", "")
        if not _valid_index_catalog_observation_scope(observation_scope):
            return CacheReadResult(CACHE_SKIP, (), "", None, None, {"reason": "observation_scope_required"})
        scope_identity = build_scope_identity(request_identity, policy.request_scope_fields)
        coverages = self.coverage.find_for_scope(policy.capability_id, scope_identity)
        fresh = [coverage for coverage in coverages if _is_fresh(policy, coverage.fresh_until, datetime.now())]
        if not fresh:
            return CacheReadResult(CACHE_STALE if coverages else CACHE_MISS, (), scope_identity, None, None, {"stale_count": len(coverages)})
        # This contract owns dated directory observations.  Other snapshot
        # capabilities retain their existing history-reading behavior.
        coverage = max(fresh, key=lambda item: (item.time_start, item.time_end))
        scope = CacheScope(scope_identity, {"observation_scope": observation_scope}, coverage.time_start, coverage.time_end)
        payloads = self.rows.read(policy.capability_id, coverage.time_start, coverage.time_end, _policy_ignores_ttl(policy), _scope_identity_prefix(policy, scope))
        try:
            stored_receipt = coverage.source_json.get("observation")
            if not isinstance(stored_receipt, dict) or not stored_receipt.get("observed_at"):
                raise ValueError("indexes.catalog observation coverage metadata is missing")
            # Several observations can share the same calendar date.  Retained
            # rows from an earlier observation must not join the selected set.
            payloads = tuple(payload for payload in payloads if payload.get("observed_at") == stored_receipt["observed_at"])
            receipt = _index_catalog_observation_receipt(payloads, str(observation_scope))
            observed_day = _datetime_from_date_text(str(receipt["as_of_date"]))
            if (
                coverage.scope_identity != scope_identity
                or coverage.time_start != observed_day or coverage.time_end != observed_day
                or coverage.row_count != len(payloads)
                or coverage.source_json.get("observation") != receipt
            ):
                raise ValueError("indexes.catalog observation coverage is incoherent")
        except (TypeError, ValueError) as exc:
            return CacheReadResult(CACHE_PARTIAL_HIT, (), scope_identity, coverage.time_start, coverage.time_end, {"reason": "invalid_observation", "error": str(exc)})
        detail = {"row_count": len(payloads), "observation": receipt, "fresh_until": coverage.fresh_until.isoformat()}
        return CacheReadResult(CACHE_HIT, tuple(payloads), scope_identity, coverage.time_start, coverage.time_end, detail)

    def _read_covered_payloads(self, policy: CachePolicy, capability_id: str, coverages: Sequence[tuple[CacheScope, CacheCoverage]]) -> tuple[dict[str, object], ...]:
        payloads: list[dict[str, object]] = []
        seen: set[str] = set()
        never_expires = _policy_ignores_ttl(policy)
        for scope, coverage in coverages:
            if policy.coverage_mode == "snapshot" and policy.capability_id != "concepts.indicators.money_flow.snapshot":
                start, end = datetime.min, datetime.max
            else:
                start, end = _coverage_read_range(policy, coverage, scope)
            identity_prefix = _scope_identity_prefix(policy, scope)
            for payload in self.rows.read(capability_id, start, end, never_expires, identity_prefix):
                marker = repr(sorted(payload.items()))
                if marker in seen:
                    continue
                seen.add(marker)
                payloads.append(payload)
        return tuple(payloads)

    def write(self, capability_id: str, request_identity: dict[str, object], items: Sequence[object], report: ContractReport) -> CacheWriteResult:
        reject_in_strict_public_read(f"cache_write:{capability_id}")
        session_codes = trading_session_request_codes(request_identity) if capability_id == TRADING_SESSIONS_CAPABILITY else ()
        policy = self.policies.get(capability_id)
        if policy is None or not policy.write_enabled:
            self.audit.write(capability_id, "cache_skip", "", None, None, {"reason": "policy_disabled"})
            return CacheWriteResult(CACHE_SKIP, 0, 0)
        if capability_id == NEWS_CAPABILITY:
            return self._write_news_page(policy, request_identity, items, report)
        if capability_id in RANKING_CAPABILITIES:
            return self._write_ranking_sample(policy, request_identity, items, report)
        if capability_id == MARKET_CAPITAL_FLOW_CAPABILITY:
            return self._write_market_capital_flow(policy, request_identity, items, report)
        if capability_id == TRADING_SESSIONS_CAPABILITY:
            return self._write_trading_sessions(policy, session_codes, items, report)
        written_at = datetime.now()
        fresh_until = _fresh_until_from_ttl(written_at, policy.ttl_seconds)
        source_json = _source_json(report)
        payloads = [_serialize_value(item) for item in items]
        typed_payloads = [payload for payload in payloads if isinstance(payload, dict)]
        member_receipt = None
        if capability_id == "indexes.members":
            from quotemux.index_member_capture import AUDIT_NAMESPACE, is_audited_policy, snapshot_receipt

            if not policy.enabled or not is_audited_policy(policy) or request_identity.get("audit_namespace") != AUDIT_NAMESPACE:
                raise ValueError("indexes.members write requires the audited namespace/policy")
            member_receipt = snapshot_receipt(typed_payloads)
            if member_receipt["request_identity"] != {"index_code": request_identity.get("index_code"), "trade_date": request_identity.get("trade_date")}:
                raise ValueError("indexes.members request does not match audited rowset")
            source_json["member_snapshot"] = member_receipt
            source_json["fetched_at"] = member_receipt["provider_fetched_at"]
        if _is_index_catalog_observation_policy(policy):
            if not policy.enabled:
                return CacheWriteResult(CACHE_SKIP, 0, 0)
            receipt = _index_catalog_observation_receipt(typed_payloads, str(request_identity.get("observation_scope", "")))
            if request_identity.get("as_of_date") != receipt["as_of_date"]:
                raise ValueError("indexes.catalog observation request date must match its payloads")
            source_json["observation"] = receipt
        flow_coverage = None
        if capability_id in _CONCEPT_FLOW_CAPABILITIES:
            source_json["concept_flow_actual_days"] = True
            flow_coverage = _concept_flow_coverage(policy, request_identity, typed_payloads, fresh_until, source_json)
            if not flow_coverage or len(typed_payloads) != len(payloads):
                self.audit.write(capability_id, "cache_skip", "", None, None, {"reason": "empty_or_invalid_concept_flow"})
                return CacheWriteResult(CACHE_SKIP, 0, 0)
        rows = [
            (build_time_key(payload, policy.time_field), build_identity_value(payload, policy.key_fields), payload, source_json, fresh_until)
            for payload in typed_payloads
        ]
        rows_ok = self.rows.upsert_many(capability_id, rows)
        if (member_receipt is not None or flow_coverage is not None) and not rows_ok:
            return CacheWriteResult(CACHE_SKIP, len(rows), 0)
        if _is_index_catalog_observation_policy(policy):
            if not rows_ok:
                return CacheWriteResult(CACHE_SKIP, len(rows), 0)
            # The observation date belongs to capture; never substitute the
            # reader's current day or the provider's optional business date.
            observed_day = build_time_key(typed_payloads[0], policy.time_field)
            scopes = (CacheScope(
                build_scope_identity(request_identity, policy.request_scope_fields),
                {"observation_scope": request_identity["observation_scope"]},
                observed_day,
                observed_day,
            ),)
        else:
            scopes = _request_scopes(policy, request_identity)
        coverages = flow_coverage or _build_actual_coverage_rows(policy, scopes, typed_payloads, fresh_until, source_json)
        coverage_ok = self.coverage.upsert_many(capability_id, coverages)
        if flow_coverage is not None and not coverage_ok:
            return CacheWriteResult(CACHE_SKIP, len(rows), 0)
        status = "write" if rows_ok and coverage_ok else CACHE_SKIP
        first_scope = scopes[0]
        self.audit.write(
            capability_id,
            "cache_write" if status == "write" else "cache_skip",
            "|".join(scope.scope_identity for scope in scopes),
            first_scope.time_start,
            first_scope.time_end,
            {"row_count": len(rows), "coverage_count": len(coverages)},
        )
        return CacheWriteResult(status, len(rows), len(coverages))

    def list_policies(self) -> tuple[CachePolicy, ...]:
        return self.policies.list()

    def get_policy(self, capability_id: str) -> CachePolicy | None:
        return self.policies.get(capability_id)

    def update_policy(self, policy: CachePolicy) -> bool:
        return self.policies.update(policy)

    def list_status(self) -> tuple[dict[str, object], ...]:
        return self.status.list()

    def list_audit(self, capability_id: str = "", event_type: str = "", limit: int = 100) -> tuple[dict[str, object], ...]:
        return self.audit.list(capability_id, event_type, limit)


_STORE = UnifiedPostgresCacheStore()


def get_postgres_cache_store() -> UnifiedPostgresCacheStore:
    return _STORE
