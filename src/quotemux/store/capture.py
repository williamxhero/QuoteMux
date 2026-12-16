from __future__ import annotations

import hashlib
import json
import os
import re
import time as time_module
from calendar import monthrange
from contextlib import closing, contextmanager
from dataclasses import dataclass
from datetime import date, datetime, time, timedelta
from itertools import groupby
from operator import itemgetter
from pathlib import Path
from threading import Lock
from typing import Callable, Iterator, Protocol, Sequence, cast
from zoneinfo import ZoneInfo

import pandas as pd
import psycopg
from platform_models import ConceptMoneyFlowItem, ConceptQuoteItem, IndexCatalogItem
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb

from quotemux.capabilities import (
    get_capability_config_root,
    is_independently_configurable_capability_id,
)
from quotemux.capabilities.inventory import list_capability_ids
from quotemux.common import EXPECTED_INTRADAY_BAR_TIMES
from quotemux.concepts import QuoteMuxConcepts, is_concept_id
from quotemux.fact_ref_writes import (
    CONCEPT_MEMBER_REPAIR_RECEIPT_VERSION,
    CONCEPT_QUOTE_REPAIR_RECEIPT_VERSION,
    StockIntradayCommitUnknown,
    get_fact_ref_writer,
    verify_concept_member_repair_receipt,
    verify_concept_quote_repair_receipt,
    write_concept_member_observations,
    write_stock_intraday,
    write_verified_concept_member_observations,
    write_verified_concept_quote_repair,
)
from quotemux.infra.common import (
    format_date_value,
    format_datetime_value,
    normalize_stock_code,
    parse_date_text,
)
from quotemux.infra.db.client import (
    execute_many,
    execute_sql,
    query_dataframe,
    stream_query_batches,
)
from quotemux.infra.db.config import (
    DB_CONNECT_TIMEOUT,
    DB_HOST,
    DB_NAME,
    DB_PASSWORD,
    DB_PORT,
    DB_USER,
)
from quotemux.infra.db.reference_reads import (
    load_index_catalog_frame,
    load_scoped_concept_alias_catalog_frame,
    load_stock_active_codes_frame,
    load_trade_calendar_frame,
)
from quotemux.member_source_approval import (
    MEMBER_SOURCE_MANIFEST_FORMAT,
    MEMBER_SOURCE_MANIFEST_FORMAT_V2,
    ApprovedMemberSource,
    is_member_source_sha256,
    load_approved_member_source,
)
from quotemux.reports import ContractReport
from quotemux.requests.indexes import IndexMembersRequest, IndexQuotesRequest
from quotemux.requests.markets import TradingCalendarRequest
from quotemux.requests.stocks import StockDailySnapshotRequest, StockQuotesRequest
from quotemux.source_packages.installed_derived_core import (
    CONCEPT_MONEY_FLOW_FINANCE_REVIEW_DAY,
    CONCEPT_MONEY_FLOW_FINANCE_REVIEW_REVISION,
)
from quotemux.source_packages.registry import get_default_source_package_registry
from quotemux.index_scope import index_in_scope, index_item_in_scope, index_members_allowed, is_bse_market
from quotemux.market_capital_flow import MARKET_CAPITAL_FLOW_CAPABILITY, MARKET_CAPITAL_FLOW_SCOPE, market_capital_flow_window
from quotemux.connect_scope import (
    CONNECT_CAPTURE_LIMIT, CONNECT_HANDLERS, CONNECT_MARKET_SCOPE, CONNECT_SAMPLE_SCOPE, CONNECT_TARGETS, CONNECT_TOP10,
    connect_request_identity,
)
from quotemux.news_scope import NEWS_CACHE_SCOPE, NEWS_CAPABILITY, news_request_identity, news_stock_code
from quotemux.research_rankings import (
    BROKER_PICKS_CAPABILITY, RANKING_CAPTURE_LIMIT, RANKING_HANDLERS, RANKING_SAMPLE_SCOPE, RESEARCH_REPORTS_CAPABILITY,
    ranking_request_identity,
)
from quotemux.stock_reference_authority import LEGACY_CATALOG_REFRESH_PAUSED
from quotemux.stock_scope import (
    AH_COMPARISONS_CAPABILITY, AH_COMPARISONS_PAUSED, SINGLE_STOCK_HOLDINGS_CAPABILITIES,
    BLOCK_TRADES_CAPABILITY,
    CONCEPT_VALUE_MARKET_SCOPE,
    DRAGON_TIGER_CAPABILITY,
    DRAGON_TIGER_INSTITUTIONS_CAPABILITY,
    HOT_MONEY_DETAILS_CAPABILITY,
    HOT_MONEY_SAMPLE_SCOPE,
    OPEN_AUCTIONS_CAPABILITY,
    OPEN_AUCTION_SAMPLE_SCOPE,
    SCOPED_MARKET_EVENT_KEYS,
    STOCK_FINANCIAL_MARKET_SCOPE,
    STOCK_FINANCIAL_SCOPED_COVERAGE,
    scoped_stock_code,
    hot_money_sample_dates,
    hot_money_sample_name,
    open_auction_codes,
    open_auction_trade_date,
    stock_in_scope,
    stock_market_condition,
)
from quotemux.trading_sessions import TRADING_SESSIONS_CAPABILITY, TRADING_SESSIONS_PROOF, trading_session_request_codes
from quotemux.store.capture_gaps import STOCK_1M_FACT_COVERAGE_SQL, CaptureGap, CaptureGapRepository
from quotemux.store.default_update_policy import get_capability_update_policy_default
from quotemux.store.planner import CacheMissingPlanner, CacheMissingRange
from quotemux.store.postgres import (
    INDEX_CATALOG_OBSERVATION_PREFIX,
    INDEX_CATALOG_OBSERVATION_SOURCE,
    _ensure_schema,
    _field_values,
    _index_catalog_observation_receipt,
    _is_fresh,
    _is_index_catalog_observation_policy,
    _time_range_from_request,
    build_scope_identity,
    get_postgres_cache_store,
    _request_scopes,
)
from quotemux.store.postgres import _serialize_value as _serialize_cache_payload
from quotemux.store.runtime import observe_snapshot_store_receipt, store_result
from quotemux.strict_read import reject_in_strict_public_read
from quotemux.trading_calendar_capture import (
    CALENDAR_AUTHORITY_KEY,
    MARKETS as OFFICIAL_CALENDAR_MARKETS,
    calendar_request_identity,
    calendar_year_requests,
    capture_official_calendar_year,
)

CAPTURE_RUNNING = "running"
CAPTURE_SUCCESS = "success"
CAPTURE_PARTIAL = "partial"
CAPTURE_FAILED = "failed"
CAPTURE_SKIPPED = "skipped"
CAPTURE_MARKET_DATA_READY_TIME = time(15, 5)
DAILY_SNAPSHOT_RETRY_ATTEMPTS_ENV = "QUOTEMUX_DAILY_SNAPSHOT_RETRY_ATTEMPTS"
DAILY_SNAPSHOT_RETRY_DELAY_SECONDS_ENV = "QUOTEMUX_DAILY_SNAPSHOT_RETRY_DELAY_SECONDS"
DEFAULT_DAILY_SNAPSHOT_RETRY_ATTEMPTS = 2
DEFAULT_DAILY_SNAPSHOT_RETRY_DELAY_SECONDS = 5.0
# A minute batch is bounded by the 180-second capability deadline.  Fifty
# batches finish within the six-hour Task Center limit even at that ceiling.
MAX_INTRADAY_CAPTURE_REQUESTS_PER_RUN = 50

CADENCE_DAILY = "daily"
CADENCE_WEEKLY = "weekly"
CADENCE_MONTHLY = "monthly"
CADENCE_YEARLY = "yearly"
VALID_CADENCES = (CADENCE_DAILY, CADENCE_WEEKLY, CADENCE_MONTHLY, CADENCE_YEARLY)

PROFILE_ACTIVE_STOCKS_RECENT_TRADING_DAYS = "active_stocks_recent_trading_days"
PROFILE_INDEXES_RECENT_TRADING_DAYS = "indexes_recent_trading_days"
PROFILE_DAILY_SNAPSHOT_RECENT_TRADING_DAYS = "daily_snapshot_recent_trading_days"
PROFILE_TRADING_CALENDAR_YEAR_WINDOW = "trading_calendar_year_window"
PROFILE_CONCEPTS_RECENT_TRADING_DAYS = "concepts_recent_trading_days"
CONCEPT_MEMBERSHIP_CAPTURE_SCOPE = "shsz-a-share-v2"
CONCEPT_MEMBERSHIP_CAPTURE_CAPABILITIES = frozenset({"concepts.members", "concepts.members.history"})
CONCEPT_MONEY_FLOW_CAPTURE_CAPABILITIES = frozenset({
    "concepts.indicators.money_flow", "concepts.indicators.money_flow.snapshot",
})
CONCEPT_VALUE_CAPTURE_CAPABILITIES = CONCEPT_MONEY_FLOW_CAPTURE_CAPABILITIES | {"concepts.quotes.daily"}
_DUE_CAPTURE_OWNER = re.compile(r"due-owner\.[A-Za-z0-9]{10}")
PROFILE_BOARDS_RECENT_TRADING_DAYS = "boards_recent_trading_days"
PROFILE_CATALOG_SNAPSHOT = "catalog_snapshot"
PROFILE_SINGLE_ENTITY_SNAPSHOT = "single_entity_snapshot"
PROFILE_MARKET_RECENT_TRADING_DAYS = "market_recent_trading_days"
PROFILE_ACTIVE_STOCKS_RECENT_REPORT_PERIODS = "active_stocks_recent_report_periods"
PROFILE_CORPORATE_ACTIONS_RECENT_ANNOUNCEMENTS = "corporate_actions_recent_announcements"
PROFILE_OWNERSHIP_RECENT_TRADING_DAYS = "ownership_recent_trading_days"
PROFILE_RESEARCH_RECENT_DATES = "research_recent_dates"
PROFILE_RESEARCH_RECENT_MONTHS = "research_recent_months"
PROFILE_TRADING_SESSIONS_SNAPSHOT = "trading_sessions_snapshot"
PROFILE_STOCK_REFERENCE_SNAPSHOT = "stock_reference_snapshot"
PROFILE_NEWS_EVENT_UPDATE = "news_event_update"

PROFILE_LABELS = {
    PROFILE_ACTIVE_STOCKS_RECENT_TRADING_DAYS: "活跃股票最近交易日",
    PROFILE_INDEXES_RECENT_TRADING_DAYS: "指数最近交易日",
    PROFILE_DAILY_SNAPSHOT_RECENT_TRADING_DAYS: "股票全市场日快照",
    PROFILE_TRADING_CALENDAR_YEAR_WINDOW: "交易日历年度窗口",
    PROFILE_CONCEPTS_RECENT_TRADING_DAYS: "题材概念最近交易日",
    PROFILE_BOARDS_RECENT_TRADING_DAYS: "行业板块最近交易日",
    PROFILE_CATALOG_SNAPSHOT: "目录快照",
    PROFILE_SINGLE_ENTITY_SNAPSHOT: "单实体快照",
    PROFILE_MARKET_RECENT_TRADING_DAYS: "市场最近交易日",
    PROFILE_ACTIVE_STOCKS_RECENT_REPORT_PERIODS: "活跃股票最近报告期",
    PROFILE_CORPORATE_ACTIONS_RECENT_ANNOUNCEMENTS: "企业行为公告窗口",
    PROFILE_OWNERSHIP_RECENT_TRADING_DAYS: "股东持仓最近交易日",
    PROFILE_RESEARCH_RECENT_DATES: "研究数据最近日期",
    PROFILE_RESEARCH_RECENT_MONTHS: "研究排行最近月份",
    PROFILE_TRADING_SESSIONS_SNAPSHOT: "交易时段快照",
    PROFILE_STOCK_REFERENCE_SNAPSHOT: "股票参考快照",
    PROFILE_NEWS_EVENT_UPDATE: "新闻专用更新",
}


@dataclass(frozen=True)
class CapturePolicy:
    capability_id: str
    enabled: bool
    cadence: str
    run_time: time
    timezone: str
    weekday: int | None
    month: int | None
    month_day: int | None
    scope_profile: str
    window_count: int
    batch_size: int
    notes: str


@dataclass(frozen=True)
class CaptureRun:
    id: int
    capability_id: str
    status: str
    planned_time: datetime
    started_at: datetime
    finished_at: datetime | None
    row_count: int
    coverage_count: int
    error_message: str
    detail_json: dict[str, object]


@dataclass(frozen=True)
class CapturePolicyUpdate:
    capability_id: str
    enabled: bool
    cadence: str
    run_time: time
    timezone: str
    weekday: int | None
    month: int | None
    month_day: int | None
    scope_profile: str
    window_count: int
    batch_size: int
    notes: str


@dataclass(frozen=True)
class DefaultCapturePolicySpec:
    capability_id: str
    enabled: bool
    cadence: str
    run_time: time
    timezone: str
    scope_profile: str
    window_count: int
    batch_size: int


@dataclass(frozen=True)
class CaptureRequest:
    capability_id: str
    request_identity: dict[str, object]
    verify_member_observations: bool = False
    verify_concept_quotes: bool = False
    member_source: ApprovedMemberSource | None = None
    refresh_block_trades: bool = False
    refresh_market_event: bool = False


@dataclass(frozen=True)
class CaptureRequestPlan:
    capability_id: str
    planned_time: datetime
    manifest: dict[str, object]
    manifest_sha256: str


class CaptureCheckpointError(ValueError):
    """A persisted capture checkpoint cannot be resumed without ambiguity."""


def _validate_due_capture_owner(due_owner: str) -> None:
    if not isinstance(due_owner, str) or _DUE_CAPTURE_OWNER.fullmatch(due_owner) is None:
        raise ValueError("invalid scheduled capture owner")


@dataclass(frozen=True)
class CaptureExecutionResult:
    row_count: int
    coverage_count: int
    partial_batches: tuple[dict[str, object], ...]
    failed_batches: tuple[dict[str, object], ...]
    publication: dict[str, object] | None = None
    snapshot_receipts: tuple[dict[str, object], ...] = ()
    deferred_batches: tuple[dict[str, object], ...] = ()
    completed_request_count: int | None = None


@dataclass(frozen=True)
class _CaptureRuntimeReport:
    contract_name: str
    store_write_count: int = 1
    snapshot_receipt: dict[str, object] | None = None


@dataclass(frozen=True)
class _CaptureBatchResult:
    items: tuple[object, ...]
    store_write_count: int
    partial_issues: tuple[str, ...] = ()
    row_count_override: int | None = None
    publication: dict[str, object] | None = None
    snapshot_receipt: dict[str, object] | None = None


class BackAdjustedRepairEvidenceRegistry(Protocol):
    """MarketHub-owned resolver for a pre-registered immutable evidence bundle."""

    def resolve(self, registry_id: str) -> tuple[bytes, dict[str, object]]: ...


class DatasetVersionGuard(Protocol):
    def require_current(self, capability_id: str, expected_version: str) -> str: ...


def _default_profile_for_capability(capability_id: str) -> str:
    if capability_id == "futures.quotes.main_continuous.1m":
        return PROFILE_MARKET_RECENT_TRADING_DAYS
    if capability_id in {"stocks.quotes.daily", "stocks.quotes.intraday"}:
        return PROFILE_ACTIVE_STOCKS_RECENT_TRADING_DAYS
    if capability_id == "stocks.quotes.daily_snapshot":
        return PROFILE_DAILY_SNAPSHOT_RECENT_TRADING_DAYS
    if capability_id in {"indexes.quotes.daily", "indexes.members"}:
        return PROFILE_INDEXES_RECENT_TRADING_DAYS
    if capability_id in {"concepts.quotes.daily", "concepts.members", "concepts.members.history", "concepts.indicators.money_flow"}:
        return PROFILE_CONCEPTS_RECENT_TRADING_DAYS
    if capability_id == "boards.quotes.daily":
        return PROFILE_BOARDS_RECENT_TRADING_DAYS
    if capability_id == "markets.calendar.trading":
        return PROFILE_TRADING_CALENDAR_YEAR_WINDOW
    if capability_id in {"futures.contracts.catalog", "futures.contracts.main_mapping", "stocks.catalog", "stocks.catalog.archive", "indexes.catalog", "concepts.catalog", "concepts.reference.categories", "markets.participants.hot_money"}:
        return PROFILE_CATALOG_SNAPSHOT
    if capability_id in {"stocks.profile.basic", "stocks.profile.company", "stocks.profile.managers", "stocks.profile.management_rewards", "stocks.profile.name_history", "indexes.profile", "concepts.profile"}:
        return PROFILE_SINGLE_ENTITY_SNAPSHOT
    if capability_id.startswith("stocks.reference."):
        return PROFILE_STOCK_REFERENCE_SNAPSHOT
    if capability_id in {"markets.trading.sessions"}:
        return PROFILE_TRADING_SESSIONS_SNAPSHOT
    if capability_id.startswith("stocks.finance.") or capability_id in {"stocks.ownership.shareholders.top10", "stocks.ownership.shareholders.top10_float"}:
        return PROFILE_ACTIVE_STOCKS_RECENT_REPORT_PERIODS
    if capability_id.startswith("stocks.corporate_actions."):
        return PROFILE_CORPORATE_ACTIONS_RECENT_ANNOUNCEMENTS
    if capability_id.startswith("stocks.ownership."):
        return PROFILE_OWNERSHIP_RECENT_TRADING_DAYS
    if capability_id in {"stocks.research.reports", "stocks.research.surveys", "rankings.research.reports"}:
        return PROFILE_RESEARCH_RECENT_DATES
    if capability_id == "rankings.research.broker_monthly_picks":
        return PROFILE_RESEARCH_RECENT_MONTHS
    if capability_id == "markets.events.news":
        return PROFILE_NEWS_EVENT_UPDATE
    if capability_id.startswith("markets.") or capability_id == "concepts.indicators.money_flow.snapshot":
        return PROFILE_MARKET_RECENT_TRADING_DAYS
    if capability_id.startswith("stocks."):
        return PROFILE_ACTIVE_STOCKS_RECENT_TRADING_DAYS
    return PROFILE_MARKET_RECENT_TRADING_DAYS


def _default_cadence_for_profile(scope_profile: str) -> str:
    if scope_profile in {PROFILE_CATALOG_SNAPSHOT, PROFILE_SINGLE_ENTITY_SNAPSHOT, PROFILE_STOCK_REFERENCE_SNAPSHOT, PROFILE_TRADING_SESSIONS_SNAPSHOT, PROFILE_TRADING_CALENDAR_YEAR_WINDOW}:
        return CADENCE_MONTHLY
    if scope_profile in {PROFILE_ACTIVE_STOCKS_RECENT_REPORT_PERIODS, PROFILE_RESEARCH_RECENT_MONTHS}:
        return CADENCE_WEEKLY
    return CADENCE_DAILY


def _default_window_for_profile(scope_profile: str, capability_id: str) -> int:
    if capability_id == "futures.quotes.main_continuous.1m":
        return 2
    if capability_id == "stocks.quotes.intraday":
        return 5
    if scope_profile in {PROFILE_ACTIVE_STOCKS_RECENT_TRADING_DAYS, PROFILE_INDEXES_RECENT_TRADING_DAYS, PROFILE_CONCEPTS_RECENT_TRADING_DAYS, PROFILE_BOARDS_RECENT_TRADING_DAYS, PROFILE_MARKET_RECENT_TRADING_DAYS, PROFILE_OWNERSHIP_RECENT_TRADING_DAYS, PROFILE_RESEARCH_RECENT_DATES, PROFILE_CORPORATE_ACTIONS_RECENT_ANNOUNCEMENTS}:
        return 30
    if scope_profile == PROFILE_DAILY_SNAPSHOT_RECENT_TRADING_DAYS:
        return 5
    if scope_profile == PROFILE_ACTIVE_STOCKS_RECENT_REPORT_PERIODS:
        return 8
    if scope_profile == PROFILE_RESEARCH_RECENT_MONTHS:
        return 6
    if scope_profile == PROFILE_TRADING_CALENDAR_YEAR_WINDOW:
        return 2
    return 1


def _default_batch_size_for_profile(scope_profile: str) -> int:
    if scope_profile in {PROFILE_CATALOG_SNAPSHOT, PROFILE_DAILY_SNAPSHOT_RECENT_TRADING_DAYS, PROFILE_TRADING_CALENDAR_YEAR_WINDOW, PROFILE_TRADING_SESSIONS_SNAPSHOT, PROFILE_STOCK_REFERENCE_SNAPSHOT, PROFILE_MARKET_RECENT_TRADING_DAYS, PROFILE_RESEARCH_RECENT_MONTHS, PROFILE_NEWS_EVENT_UPDATE}:
        return 1
    return 100


def _build_default_capture_policy_specs() -> tuple[DefaultCapturePolicySpec, ...]:
    specs: list[DefaultCapturePolicySpec] = []
    for capability_id in list_capability_ids():
        if not is_independently_configurable_capability_id(capability_id):
            continue
        scope_profile = _default_profile_for_capability(capability_id)
        policy_default = get_capability_update_policy_default(capability_id)
        run_time = time(0, 30) if capability_id == "futures.quotes.main_continuous.1m" else time(18, 0)
        specs.append(
            DefaultCapturePolicySpec(
                capability_id,
                policy_default.capture_enabled,
                policy_default.capture_cadence,
                run_time,
                "Asia/Shanghai",
                scope_profile,
                _default_window_for_profile(scope_profile, capability_id),
                _default_batch_size_for_profile(scope_profile),
            )
        )
    return tuple(specs)


DEFAULT_CAPTURE_POLICY_SPECS: tuple[DefaultCapturePolicySpec, ...] = _build_default_capture_policy_specs()


CAPTURE_SCHEMA_SQL = (
    """
    create table if not exists capability_capture_policy (
        capability_id text primary key references capability_cache_policy(capability_id),
        enabled boolean not null default false,
        cadence text not null,
        run_time time not null,
        timezone text not null default 'Asia/Shanghai',
        weekday integer,
        month integer,
        month_day integer,
        scope_profile text not null,
        window_count integer not null,
        batch_size integer not null,
        notes text not null default '',
        managed_by_default boolean not null default true,
        created_at timestamp without time zone not null default now(),
        updated_at timestamp without time zone not null default now()
    )
    """,
    "alter table capability_capture_policy add column if not exists month integer",
    "alter table capability_capture_policy add column if not exists managed_by_default boolean",
    "create unique index if not exists idx_capture_policy_capability_id_unique on capability_capture_policy (capability_id)",
    """
    create table if not exists capability_capture_runs (
        id bigserial primary key,
        capability_id text not null,
        status text not null,
        planned_time timestamp without time zone not null,
        started_at timestamp without time zone not null default now(),
        finished_at timestamp without time zone,
        row_count integer not null default 0,
        coverage_count integer not null default 0,
        error_message text not null default '',
        detail_json jsonb not null default '{}'::jsonb
    )
    """,
    "create index if not exists idx_capture_runs_capability_time on capability_capture_runs (capability_id, started_at desc)",
    "create index if not exists idx_capture_runs_status_time on capability_capture_runs (status, started_at desc)",
    """
    create table if not exists capability_capture_request_plans (
        capability_id text not null,
        planned_time timestamp without time zone not null,
        manifest jsonb not null,
        manifest_sha256 text not null,
        created_at timestamp without time zone not null default now(),
        primary key (capability_id, planned_time)
    )
    """,
)


_CACHE_MISSING_PLANNER = CacheMissingPlanner()


_CAPTURE_SCHEMA_READY = False
_CAPTURE_SCHEMA_LOCK = Lock()

_ARCHIVED_MAPPING = "stocks.reference.bse_code_mappings"
_PAUSED_CAPTURE_REASONS = {
    AH_COMPARISONS_CAPABILITY: AH_COMPARISONS_PAUSED,
    _ARCHIVED_MAPPING: "北交所代码映射仅供历史查阅",
    "stocks.catalog": LEGACY_CATALOG_REFRESH_PAUSED,
}

_LEGACY_CAPTURE_ENABLED_OVERRIDES = {
    # This was enabled before the batch endpoint became the scheduled default.
    "stocks.indicators.money_flow": True,
}


def _ensure_capture_schema() -> bool:
    global _CAPTURE_SCHEMA_READY
    if _CAPTURE_SCHEMA_READY:
        return True
    with _CAPTURE_SCHEMA_LOCK:
        if not _CAPTURE_SCHEMA_READY:
            _CAPTURE_SCHEMA_READY = _initialize_capture_schema()
        return _CAPTURE_SCHEMA_READY


def _initialize_capture_schema() -> bool:
    if not _ensure_schema():
        return False
    for statement in CAPTURE_SCHEMA_SQL:
        if not execute_sql(statement):
            return False
    # Existing rows predate provenance. Only rows that still exactly match the
    # former shipped defaults are safe to keep managing; every other row is a
    # user configuration and must survive future default changes untouched.
    legacy_params = [
        (
            spec.capability_id,
            _LEGACY_CAPTURE_ENABLED_OVERRIDES.get(spec.capability_id, spec.enabled),
            spec.cadence,
            spec.run_time,
            spec.timezone,
            spec.scope_profile,
            spec.window_count,
            spec.batch_size,
        )
        for spec in DEFAULT_CAPTURE_POLICY_SPECS
    ]
    if not execute_many(
        """
        update capability_capture_policy
        set managed_by_default = true
        where managed_by_default is null
          and capability_id = %s
          and enabled = %s
          and cadence = %s
          and run_time = %s
          and timezone = %s
          and weekday is null
          and month is null
          and month_day is null
          and scope_profile = %s
          and window_count = %s
          and batch_size = %s
          and notes = ''
        """,
        legacy_params,
    ):
        return False
    for statement in (
        "update capability_capture_policy set managed_by_default = false where managed_by_default is null",
        "alter table capability_capture_policy alter column managed_by_default set default true, alter column managed_by_default set not null",
    ):
        if not execute_sql(statement):
            return False
    params = [
        (
            spec.capability_id,
            spec.enabled,
            spec.cadence,
            spec.run_time,
            spec.timezone,
            None,
            None,
            None,
            spec.scope_profile,
            spec.window_count,
            spec.batch_size,
            "",
            True,
        )
        for spec in DEFAULT_CAPTURE_POLICY_SPECS
    ]
    ok = execute_many(
        """
        insert into capability_capture_policy (
            capability_id, enabled, cadence, run_time, timezone, weekday,
            month, month_day, scope_profile, window_count, batch_size, notes,
            managed_by_default
        )
        values (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        on conflict (capability_id) do update set
            scope_profile = case
                when capability_capture_policy.managed_by_default
                then excluded.scope_profile
                else capability_capture_policy.scope_profile
            end,
            cadence = capability_capture_policy.cadence,
            updated_at = now()
        """,
        params,
    )
    if ok:
        ok = execute_sql(
            """
            update capability_capture_policy single_policy
            set enabled = false,
                updated_at = now()
            where single_policy.capability_id = 'stocks.indicators.money_flow'
              and single_policy.managed_by_default
              and exists (
                  select 1
                  from capability_capture_policy batch_policy
                  where batch_policy.capability_id = 'stocks.indicators.money_flow.batch'
                    and batch_policy.enabled
              )
            """
        )
    return ok


def _is_empty_dataframe(frame: pd.DataFrame) -> bool:
    return frame.empty


def _datetime_from_value(value: object) -> datetime:
    return pd.Timestamp(value).to_pydatetime()


def _time_from_value(value: object) -> time:
    if isinstance(value, time):
        return value
    if isinstance(value, str):
        parts = value.split(":")
        if len(parts) == 2:
            return time(int(parts[0]), int(parts[1]))
        return time(int(parts[0]), int(parts[1]), int(float(parts[2])))
    if isinstance(value, timedelta):
        total_seconds = int(value.total_seconds())
        return time(total_seconds // 3600, total_seconds % 3600 // 60, total_seconds % 60)
    return pd.Timestamp(value).time()


def _policy_from_row(row: dict[str, object]) -> CapturePolicy:
    return CapturePolicy(
        capability_id=str(row["capability_id"]),
        enabled=bool(row["enabled"]) and str(row["capability_id"]) not in _PAUSED_CAPTURE_REASONS,
        cadence=str(row["cadence"]),
        run_time=_time_from_value(row["run_time"]),
        timezone=str(row["timezone"]),
        weekday=None if pd.isna(row["weekday"]) else int(row["weekday"]),
        month=None if pd.isna(row["month"]) else int(row["month"]),
        month_day=None if pd.isna(row["month_day"]) else int(row["month_day"]),
        scope_profile=str(row["scope_profile"]),
        window_count=int(row["window_count"]),
        batch_size=int(row["batch_size"]),
        notes=str(row["notes"]),
    )


def _run_from_row(row: dict[str, object]) -> CaptureRun:
    detail_json = row["detail_json"] if isinstance(row["detail_json"], dict) else {}
    finished_at = None if pd.isna(row["finished_at"]) else _datetime_from_value(row["finished_at"])
    return CaptureRun(
        id=int(row["id"]),
        capability_id=str(row["capability_id"]),
        status=str(row["status"]),
        planned_time=_datetime_from_value(row["planned_time"]),
        started_at=_datetime_from_value(row["started_at"]),
        finished_at=finished_at,
        row_count=int(row["row_count"]),
        coverage_count=int(row["coverage_count"]),
        error_message=str(row["error_message"]),
        detail_json=detail_json,
    )


def _serialize_value(value: object) -> object:
    if isinstance(value, datetime):
        return value.strftime("%Y-%m-%d %H:%M:%S")
    if isinstance(value, date):
        return value.strftime("%Y-%m-%d")
    if isinstance(value, dict):
        return {str(key): _serialize_value(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [_serialize_value(item) for item in value]
    return value


def _validate_capture_scope(capability_id: str, identity: dict[str, object]) -> None:
    """Check the original identity before normalization or a successful repair lookup."""
    if capability_id in SINGLE_STOCK_HOLDINGS_CAPABILITIES and "code" in identity and not stock_in_scope(identity["code"]):
        raise CaptureCheckpointError("持股查询仅支持单个沪深 A 股代码")
    paused_reason = _PAUSED_CAPTURE_REASONS.get(capability_id)
    if paused_reason is not None:
        raise CaptureCheckpointError(paused_reason)
    if capability_id == NEWS_CAPABILITY:
        code = identity.get("stock_code", "")
        if code != "":
            try:
                news_stock_code(code)
            except ValueError as exc:
                raise CaptureCheckpointError("新闻请求包含无效或范围外股票代码") from exc
        return
    if capability_id == HOT_MONEY_DETAILS_CAPABILITY:
        hot_money_sample_name(identity.get("name", ""))
        if identity.get("sample_scope", HOT_MONEY_SAMPLE_SCOPE) != HOT_MONEY_SAMPLE_SCOPE:
            raise CaptureCheckpointError("游资明细请求包含不支持的来源采样范围")
    if capability_id == OPEN_AUCTIONS_CAPABILITY:
        codes = _auction_capture_codes(identity)
        expected = "" if codes else OPEN_AUCTION_SAMPLE_SCOPE
        if identity.get("sample_scope", expected) != expected:
            raise CaptureCheckpointError("开盘竞价请求包含不匹配的样本范围")
    if capability_id == TRADING_SESSIONS_CAPABILITY:
        _session_capture_codes(identity)
        if identity.keys() - {"code", "codes", "market_scope"}:
            raise CaptureCheckpointError("交易时段请求包含不支持的范围字段")
    if capability_id == MARKET_CAPITAL_FLOW_CAPABILITY:
        if identity.keys() - {"trade_date", "start_date", "end_date", "market_scope"}:
            raise CaptureCheckpointError("市场主力资金流请求包含不支持的范围字段")
        if identity.get("market_scope", STOCK_FINANCIAL_MARKET_SCOPE) != STOCK_FINANCIAL_MARKET_SCOPE:
            raise CaptureCheckpointError("市场主力资金流采集仅支持沪深范围")
        _market_capital_flow_capture_window(identity)
    if capability_id in RANKING_HANDLERS:
        selection = {"trade_month"} if capability_id == BROKER_PICKS_CAPABILITY else {"trade_date", "start_date", "end_date"}
        if identity.keys() - (selection | {"limit", "market_scope"}):
            raise CaptureCheckpointError(f"{capability_id} 请求包含不支持的范围字段")
        if identity.get("market_scope", STOCK_FINANCIAL_MARKET_SCOPE) != STOCK_FINANCIAL_MARKET_SCOPE:
            raise CaptureCheckpointError(f"{capability_id} 采集仅支持沪深范围")
        ranking_request_identity(capability_id, identity)
    if capability_id in CONNECT_HANDLERS:
        selection = {"direction", "status", "effective_date"} if capability_id == CONNECT_TARGETS else {
            "trade_date", "start_date", "end_date", "market_type", "limit",
        }
        if identity.keys() - (selection | {"market_scope"}):
            raise CaptureCheckpointError(f"{capability_id} 请求包含不支持的范围字段")
        if identity.get("market_scope", CONNECT_MARKET_SCOPE) != CONNECT_MARKET_SCOPE:
            raise CaptureCheckpointError(f"{capability_id} 只支持沪深 A 股北向范围")
        connect_request_identity(capability_id, identity)
    if capability_id in SCOPED_MARKET_EVENT_KEYS:
        if identity.get("market_scope", STOCK_FINANCIAL_MARKET_SCOPE) != STOCK_FINANCIAL_MARKET_SCOPE:
            raise CaptureCheckpointError(f"{capability_id} 采集仅支持沪深范围")
        code = identity.get("code", "")
        if not isinstance(code, str) or (code.strip() and not stock_in_scope(code)):
            raise CaptureCheckpointError(f"{capability_id} 采集只接受一个沪深股票代码")
    if not capability_id.startswith(("stocks.", "indexes.", "markets.calendar.")) and capability_id not in {
        "markets.trading.open_auctions", "markets.events.block_trades",
        "markets.participants.dragon_tiger", "markets.participants.dragon_tiger.institutions",
    }:
        return
    if any(is_bse_market(identity.get(field, "")) for field in ("exchange", "market", "publisher")):
        raise CaptureCheckpointError("采集范围不包含北交所")
    is_index = capability_id.startswith("indexes.")
    fields = ("index_code", "index_codes") if is_index else ("code", "codes", "stock_code")
    for field in fields:
        value = identity.get(field, "")
        values = value if isinstance(value, (list, tuple)) else (value,)
        for item in values:
            for code in str(item or "").split(","):
                if capability_id == "indexes.members" and code.strip() and not index_members_allowed(
                    code, identity.get("market", ""), identity.get("publisher", "")
                ):
                    raise CaptureCheckpointError("该指数不展开成分股")
                if code.strip() and not (index_in_scope(code) if is_index else stock_in_scope(code)):
                    raise CaptureCheckpointError("采集清单含范围外代码")


def _require_market_event_scope(capability_id: str, identity: dict[str, object]) -> None:
    if capability_id in SCOPED_MARKET_EVENT_KEYS and identity.get("market_scope") != STOCK_FINANCIAL_MARKET_SCOPE:
        raise CaptureCheckpointError(f"{capability_id} 请求清单缺少沪深范围")
    if capability_id == TRADING_SESSIONS_CAPABILITY and identity.get("market_scope") != STOCK_FINANCIAL_MARKET_SCOPE:
        raise CaptureCheckpointError("交易时段请求清单缺少沪深范围")
    if capability_id == MARKET_CAPITAL_FLOW_CAPABILITY and identity.get("market_scope") != STOCK_FINANCIAL_MARKET_SCOPE:
        raise CaptureCheckpointError("市场主力资金流请求清单缺少沪深范围")
    if capability_id in RANKING_HANDLERS and identity.get("market_scope") != STOCK_FINANCIAL_MARKET_SCOPE:
        raise CaptureCheckpointError(f"{capability_id} 请求清单缺少沪深范围")
    if capability_id in CONNECT_HANDLERS and identity.get("market_scope") != CONNECT_MARKET_SCOPE:
        raise CaptureCheckpointError(f"{capability_id} 请求清单缺少沪深 A 股北向范围")
    if capability_id == HOT_MONEY_DETAILS_CAPABILITY and identity.get("sample_scope") != HOT_MONEY_SAMPLE_SCOPE:
        raise CaptureCheckpointError("游资明细请求清单缺少来源采样范围")
    if capability_id == OPEN_AUCTIONS_CAPABILITY:
        if not _auction_capture_codes(identity) and identity.get("sample_scope") != OPEN_AUCTION_SAMPLE_SCOPE:
            raise CaptureCheckpointError("开盘竞价请求清单缺少来源采样范围")
        try:
            open_auction_trade_date(identity.get("trade_date"))
        except ValueError as exc:
            raise CaptureCheckpointError("开盘竞价请求清单需要有效交易日") from exc


def _auction_capture_codes(identity: dict[str, object]) -> tuple[str, ...]:
    try:
        codes = open_auction_codes(identity.get("codes", identity.get("code", "")))
        if "codes" in identity and "code" in identity and codes != open_auction_codes(identity["code"]):
            raise ValueError("开盘竞价股票代码参数冲突")
    except ValueError as exc:
        raise CaptureCheckpointError(str(exc)) from exc
    return codes


def _session_capture_codes(identity: dict[str, object]) -> tuple[str, ...]:
    try:
        return trading_session_request_codes(identity)
    except ValueError as exc:
        raise CaptureCheckpointError(str(exc)) from exc


def _market_capital_flow_capture_window(identity: dict[str, object]) -> tuple[str, str]:
    values = tuple(identity.get(field, "") for field in ("trade_date", "start_date", "end_date"))
    if any(not isinstance(value, str) for value in values):
        raise CaptureCheckpointError("市场主力资金流请求需要有效日期")
    try:
        return market_capital_flow_window(*values)
    except ValueError as exc:
        raise CaptureCheckpointError(str(exc)) from exc


def _validate_capture_requests(requests: Sequence[CaptureRequest]) -> None:
    for request in requests:
        _validate_capture_scope(request.capability_id, request.request_identity)
        _require_market_event_scope(request.capability_id, request.request_identity)


def _request_manifest(
    capability_id: str,
    planned_time: datetime,
    request_limit: int,
    requests: Sequence[CaptureRequest],
) -> dict[str, object]:
    return {
        "version": 1,
        "capability_id": get_capability_config_root(capability_id),
        "planned_time": _serialize_value(planned_time),
        "request_limit": request_limit,
        "requests": [
            {
                "capability_id": get_capability_config_root(request.capability_id),
                "request_identity": _serialize_value(request.request_identity),
            }
            for request in requests
        ],
    }


def _request_manifest_sha256(manifest: dict[str, object]) -> str:
    payload = json.dumps(manifest, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def _matches_pending_checkpoint(batch: object, end: int, request_total: int) -> bool:
    return (
        isinstance(batch, dict)
        and batch == {"checkpoint": "pending", "next_request_index": end, "request_total": request_total}
        and type(batch["next_request_index"]) is int
        and type(batch["request_total"]) is int
    )


def _has_terminal_checkpoint_result(run: CaptureRun) -> bool:
    # Maintenance can mark an orphan failed even after the provider committed.
    # Only the normal completion path records the outcome of the whole window.
    detail = run.detail_json
    return (
        run.finished_at is not None
        and detail.get("phase") == "后处理"
        and not any(
            key in detail
            for key in ("reason", "reconciled_at", "is_base_exception", "error_type", "error")
        )
        and not run.error_message.startswith(
            ("auto-superseded:", "stale-reconciled:", "interrupted(", "exception(")
        )
    )


_SCHEDULED_CONCEPT_QUOTE_COVERAGE_VERSION = "concept-quote-scheduled-day-v1"


def _scheduled_concept_quote_day(identity: object) -> str:
    if isinstance(identity, dict) and set(identity) == {"trade_date", "market_scope"}:
        day = identity["trade_date"]
        if identity["market_scope"] == CONCEPT_VALUE_MARKET_SCOPE and isinstance(day, str):
            try:
                if date.fromisoformat(day).isoformat() == day:
                    return day
            except ValueError:
                pass
    raise CaptureCheckpointError("概念日线定时请求需要一个有效的沪深交易日")


def _has_scheduled_concept_quote_coverage(run: CaptureRun) -> bool:
    detail = run.detail_json
    count = detail.get("request_total")
    counts = (count, detail.get("request_start_index"), detail.get("request_next_index"),
              detail.get("completed_request_count"), run.row_count, run.coverage_count)
    if (
        run.capability_id != "concepts.quotes.daily" or run.status != CAPTURE_SUCCESS
        or detail.get("mode") != "scheduled" or detail.get("market_scope") != CONCEPT_VALUE_MARKET_SCOPE
        or not _has_terminal_checkpoint_result(run) or run.error_message != ""
        or not all(type(value) is int and value >= 0 for value in counts)
        or detail["request_start_index"] != 0 or detail["request_next_index"] != count
        or detail["completed_request_count"] != count
        or detail.get("partial_batches") != [] or detail.get("failed_batches") != []
    ):
        raise CaptureCheckpointError("已完成概念日线任务缺少有效的沪深定时终态")
    if "scheduled_concept_quote_coverage_version" not in detail and "snapshot_receipts" not in detail:
        # Historical single-day success can prove one day from its totals. A
        # historical multi-day run could have skipped a day with the same totals.
        return count == 1 and run.row_count > 0 and run.coverage_count > 0

    receipts = detail.get("snapshot_receipts")
    if (detail.get("scheduled_concept_quote_coverage_version") != _SCHEDULED_CONCEPT_QUOTE_COVERAGE_VERSION
            or not isinstance(receipts, list) or len(receipts) != count or not receipts):
        raise CaptureCheckpointError("已完成概念日线任务缺少完整的逐日覆盖凭据")
    days = set()
    rows = writes = 0
    for receipt in receipts:
        if not isinstance(receipt, dict) or set(receipt) != {"request_identity", "scheduled_concept_quote_coverage"}:
            raise CaptureCheckpointError("概念日线逐日覆盖凭据无效")
        day = _scheduled_concept_quote_day(receipt["request_identity"])
        proof = receipt["scheduled_concept_quote_coverage"]
        if (
            day in days or not isinstance(proof, dict) or set(proof) != {"version", "row_count", "coverage_count"}
            or proof["version"] != _SCHEDULED_CONCEPT_QUOTE_COVERAGE_VERSION
            or not all(type(proof[key]) is int and proof[key] > 0 for key in ("row_count", "coverage_count"))
        ):
            raise CaptureCheckpointError("概念日线逐日覆盖凭据无效")
        days.add(day)
        rows += proof["row_count"]
        writes += proof["coverage_count"]
    if (rows, writes) != (run.row_count, run.coverage_count):
        raise CaptureCheckpointError("概念日线逐日覆盖凭据与终态计数不符")
    return True


def _require_concept_membership_run_scope(run: CaptureRun) -> None:
    if run.detail_json.get("market_scope") != CONCEPT_MEMBERSHIP_CAPTURE_SCOPE:
        raise CaptureCheckpointError("概念成分历史任务的范围与当前沪深请求不匹配")


def _fact_repair_snapshot(
    receipts: object,
    scope: dict[str, object],
    row_count: int,
    coverage_count: int,
    *,
    receipt_key: str,
    receipt_version: str,
) -> dict[str, object]:
    if isinstance(receipts, (list, tuple)) and len(receipts) == 1:
        snapshot = receipts[0]
        if isinstance(snapshot, dict) and snapshot.get("request_identity") == scope:
            receipt = snapshot.get(receipt_key)
            if (
                isinstance(receipt, dict)
                and receipt.get("version") == receipt_version
                and type(receipt.get("row_count")) is int
                and receipt["row_count"] == row_count == coverage_count > 0
            ):
                return snapshot
    raise CaptureCheckpointError("补数缺少匹配请求与行数的事实回执")


def _require_concept_value_run_scope(run: CaptureRun) -> None:
    if run.detail_json.get("market_scope") != CONCEPT_VALUE_MARKET_SCOPE:
        raise CaptureCheckpointError("概念指标历史任务的范围与当前沪深请求不匹配")


def _has_concept_money_review_revision(run: CaptureRun) -> bool:
    revision = run.detail_json.get("finance_review_revision")
    return type(revision) is int and revision == CONCEPT_MONEY_FLOW_FINANCE_REVIEW_REVISION


def _needs_concept_money_capture_revalidation(run: CaptureRun) -> bool:
    return (
        run.capability_id in CONCEPT_MONEY_FLOW_CAPTURE_CAPABILITIES
        and run.status == CAPTURE_SUCCESS
        and (
            run.detail_json.get("mode") != "scheduled" or not _has_concept_money_review_revision(run)
        )
    )


def _concept_value_capture_dates(identity: dict[str, object]) -> tuple[str, str]:
    day = format_date_value(identity.get("trade_date"))
    return (
        day or format_date_value(identity.get("start_date")),
        day or format_date_value(identity.get("end_date")),
    )


def _requires_concept_money_review(capability_id: str, identity: dict[str, object]) -> bool:
    if capability_id not in CONCEPT_MONEY_FLOW_CAPTURE_CAPABILITIES:
        return False
    start, end = _concept_value_capture_dates(identity)
    return bool(start and start <= CONCEPT_MONEY_FLOW_FINANCE_REVIEW_DAY <= end)


def _concept_value_capture_request(identity: dict[str, object]) -> tuple[list[str], str, str]:
    if identity.get("market_scope") != CONCEPT_VALUE_MARKET_SCOPE:
        raise CaptureCheckpointError("概念指标请求缺少沪深范围凭据")
    start, end = _concept_value_capture_dates(identity)
    if not start or not end or start > end:
        raise ValueError("沪深概念指标需要有效日期")
    if "concept_ids" in identity:
        ids = identity["concept_ids"]
        if not isinstance(ids, list) or any(not isinstance(item, str) for item in ids):
            raise ValueError("沪深概念指标需要标准概念 ID 列表")
    else:
        concept_id = str(identity.get("concept_id") or "")
        ids = [concept_id] if concept_id else []
    return ids, start, end


def _require_concept_quote_repair_keys(
    keys: Sequence[tuple[str, str]],
    scope: dict[str, object],
    excluded: tuple[str, ...] = (),
) -> None:
    if not keys:
        raise CaptureCheckpointError("概念日线补数没有可核验的沪深行情")
    if "expected_keys" in scope:
        if excluded or [list(key) for key in keys] != scope["expected_keys"]:
            raise CaptureCheckpointError("概念日线报告未覆盖批准的完整概念日期清单")
        return
    ids, start, end = _concept_value_capture_request(scope)
    observed = {concept_id for _, concept_id in keys}
    if (
        any(not start <= day <= end for day, _ in keys)
        or (ids and observed.union(excluded) != set(ids))
        or any(concept_id in observed or concept_id not in ids for concept_id in excluded)
    ):
        raise CaptureCheckpointError("概念日线报告未覆盖请求中的沪深概念或日期")


def _checkpoint_needs_retry(
    run: CaptureRun, window: Sequence[CaptureRequest], end: int, total: int,
) -> bool:
    detail = run.detail_json
    completed = detail.get("completed_request_count")
    failed = detail.get("failed_batches")
    partial = detail.get("partial_batches")
    if (
        run.status not in {CAPTURE_FAILED, CAPTURE_PARTIAL}
        or not _has_terminal_checkpoint_result(run)
        or type(completed) is not int
        or completed != len(window)
        or not isinstance(failed, list)
        or not isinstance(partial, list)
        or bool(failed) != (run.status == CAPTURE_FAILED)
        or not (failed or partial)
    ):
        raise CaptureCheckpointError("capture checkpoint has no confirmed window result")
    if run.status == CAPTURE_PARTIAL and end < total:
        if not _matches_pending_checkpoint(partial[-1], end, total):
            raise CaptureCheckpointError("source run has no matching pending checkpoint")
        partial = partial[:-1]

    # A pending marker alone advances the chain. Every other issue must name
    # an actual request in this exact manifest window.
    positions = {
        json.dumps(request.request_identity, sort_keys=True): i
        for i, request in enumerate(window)
    }
    failed_positions: set[int] = set()
    for batches in (failed, partial):
        previous_position = -1
        for batch in batches:
            if (
                not isinstance(batch, dict)
                or set(batch) != {"request_identity", "error"}
                or not isinstance(batch["error"], str)
                or not batch["error"].strip()
            ):
                raise CaptureCheckpointError("capture checkpoint has invalid batch results")
            position = positions.get(json.dumps(batch["request_identity"], sort_keys=True))
            if position is None or position in failed_positions or position < previous_position:
                raise CaptureCheckpointError("capture checkpoint batch does not match its window")
            if batches is failed:
                failed_positions.add(position)
            previous_position = position
    return bool(failed or partial)


def _requests_from_manifest(
    capability_id: str,
    planned_time: datetime,
    manifest: dict[str, object],
    manifest_sha256: str,
) -> tuple[CaptureRequest, ...]:
    if _request_manifest_sha256(manifest) != manifest_sha256:
        raise CaptureCheckpointError("persisted request manifest hash mismatch")
    version = manifest.get("version")
    if not isinstance(version, int) or isinstance(version, bool) or version != 1:
        raise CaptureCheckpointError("unsupported request manifest version")
    if manifest.get("capability_id") != get_capability_config_root(capability_id):
        raise CaptureCheckpointError("request manifest capability mismatch")
    if manifest.get("planned_time") != _serialize_value(planned_time):
        raise CaptureCheckpointError("request manifest planned_time mismatch")
    rows = manifest.get("requests")
    if not isinstance(rows, list) or any(not isinstance(row, dict) for row in rows):
        raise CaptureCheckpointError("request manifest has invalid requests")
    request_limit = manifest.get("request_limit")
    if not isinstance(request_limit, int) or isinstance(request_limit, bool) or request_limit < 1:
        raise CaptureCheckpointError("request manifest has invalid request_limit")
    _validate_capture_scope(capability_id, {})
    requests: list[CaptureRequest] = []
    seen_identities: set[str] = set()
    for row in rows:
        request_identity = row.get("request_identity")
        if row.get("capability_id") != get_capability_config_root(capability_id) or not isinstance(request_identity, dict):
            raise CaptureCheckpointError("request manifest request identity mismatch")
        _validate_capture_scope(capability_id, request_identity)
        _require_market_event_scope(capability_id, request_identity)
        if capability_id == "concepts.members":
            concept_id = request_identity.get("concept_id")
            trade_date = request_identity.get("trade_date")
            invalid_request = "request manifest contains an invalid concept member request"
            if (
                set(request_identity) != {"concept_id", "trade_date", "market_scope"}
                or request_identity.get("market_scope") != CONCEPT_MEMBERSHIP_CAPTURE_SCOPE
                or not isinstance(concept_id, str)
                or not concept_id.strip()
                or not isinstance(trade_date, str)
            ):
                raise CaptureCheckpointError(invalid_request)
            try:
                day = date.fromisoformat(trade_date)
            except ValueError as exc:
                raise CaptureCheckpointError(invalid_request) from exc
            if trade_date != day.isoformat():
                raise CaptureCheckpointError(invalid_request)
        identity_key = json.dumps(request_identity, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
        if identity_key in seen_identities:
            raise CaptureCheckpointError("request manifest contains duplicate request identities")
        seen_identities.add(identity_key)
        requests.append(CaptureRequest(capability_id, request_identity))
    return tuple(requests)


def _validate_capture_policy(policy: CapturePolicy) -> None:
    if policy.enabled and policy.capability_id == _ARCHIVED_MAPPING:
        raise ValueError("北交所代码映射已暂停采集")
    if policy.enabled and policy.capability_id == "stocks.catalog":
        raise ValueError(LEGACY_CATALOG_REFRESH_PAUSED)
    if policy.cadence not in VALID_CADENCES:
        raise ValueError(f"未知 capture 周期: {policy.cadence}")
    if policy.timezone == "":
        raise ValueError("capture timezone 不能为空")
    if policy.cadence == CADENCE_WEEKLY and policy.weekday is not None and not 0 <= policy.weekday <= 6:
        raise ValueError("weekly weekday 必须在 0 到 6 之间")
    if policy.cadence == CADENCE_YEARLY and policy.month is not None and not 1 <= policy.month <= 12:
        raise ValueError("yearly month 必须在 1 到 12 之间")
    if policy.cadence in {CADENCE_MONTHLY, CADENCE_YEARLY} and policy.month_day is not None and not 1 <= policy.month_day <= 31:
        raise ValueError("month_day 必须在 1 到 31 之间")
    if policy.window_count < 1:
        raise ValueError("window_count 必须大于 0")
    if policy.batch_size < 1:
        raise ValueError("batch_size 必须大于 0")


class CapturePolicyUnavailable(ConnectionError):
    """Capture policy storage could not answer a lookup."""


class CapturePolicyRepository:
    def list(self) -> tuple[CapturePolicy, ...]:
        if not _ensure_capture_schema():
            raise CapturePolicyUnavailable("采集策略存储暂不可用")
        # A successful query always returns a row, even when there are no policies.
        frame = query_dataframe(
            """
            select capability_id, enabled, cadence, run_time, timezone, weekday,
                   month, month_day, scope_profile, window_count, batch_size, notes
            from (values (1)) as storage_probe(id)
            left join capability_capture_policy on true
            order by capability_id asc
            """,
            (),
        )
        if _is_empty_dataframe(frame):
            raise CapturePolicyUnavailable("采集策略存储暂不可用")
        if pd.isna(frame.iloc[0]["capability_id"]):
            return ()
        return tuple(_policy_from_row(row) for row in frame.to_dict("records") if is_independently_configurable_capability_id(str(row["capability_id"])))

    def get(self, capability_id: str) -> CapturePolicy | None:
        if not _ensure_capture_schema():
            raise CapturePolicyUnavailable("采集策略存储暂不可用")
        root_capability_id = get_capability_config_root(capability_id)
        frame = query_dataframe(
            """
            select capability_id, enabled, cadence, run_time, timezone, weekday,
                   month, month_day, scope_profile, window_count, batch_size, notes
            from (values (%s::text)) as requested(id)
            left join capability_capture_policy on capability_id = requested.id
            """,
            (root_capability_id,),
        )
        if _is_empty_dataframe(frame):
            raise CapturePolicyUnavailable("采集策略存储暂不可用")
        if pd.isna(frame.iloc[0]["capability_id"]):
            return None
        return _policy_from_row(frame.iloc[0].to_dict())

    def update(self, policy: CapturePolicy) -> bool:
        _validate_capture_policy(policy)
        if not _ensure_capture_schema():
            return False
        root_capability_id = get_capability_config_root(policy.capability_id)
        return execute_sql(
            """
            update capability_capture_policy
            set enabled = %s,
                cadence = %s,
                run_time = %s,
                timezone = %s,
                weekday = %s,
                month = %s,
                month_day = %s,
                scope_profile = %s,
                window_count = %s,
                batch_size = %s,
                notes = %s,
                managed_by_default = false,
                updated_at = now()
            where capability_id = %s
            """,
            (
                policy.enabled,
                policy.cadence,
                policy.run_time,
                policy.timezone,
                policy.weekday,
                policy.month,
                policy.month_day,
                policy.scope_profile,
                policy.window_count,
                policy.batch_size,
                policy.notes,
                root_capability_id,
            ),
        )


class CaptureRunRepository:
    def get_by_id(self, run_id: int, *, initialize_schema: bool = True) -> CaptureRun | None:
        statement = """
            select id, capability_id, status, planned_time, started_at, finished_at,
                   row_count, coverage_count, error_message, detail_json
            from capability_capture_runs
            where id = %s
            limit 1
        """
        if not initialize_schema:
            try:
                with psycopg.connect(
                    host=DB_HOST, port=DB_PORT, dbname=DB_NAME, user=DB_USER,
                    password=DB_PASSWORD, connect_timeout=DB_CONNECT_TIMEOUT, row_factory=dict_row,
                ) as connection, connection.cursor() as cursor:
                    cursor.execute("set transaction read only")
                    cursor.execute("set local statement_timeout = '5s'")
                    row = cursor.execute(statement, (run_id,)).fetchone()
            except psycopg.Error:
                return None
            return None if row is None else _run_from_row(row)

        if not _ensure_capture_schema():
            return None
        frame = query_dataframe(statement, (run_id,))
        if _is_empty_dataframe(frame):
            return None
        return _run_from_row(frame.iloc[0].to_dict())

    def list(self, capability_id: str = "", status: str = "", limit: int = 100) -> tuple[CaptureRun, ...]:
        if not _ensure_capture_schema():
            return ()
        clauses: list[str] = []
        params: list[object] = []
        if capability_id != "":
            clauses.append("capability_id = %s")
            params.append(get_capability_config_root(capability_id))
        if status != "":
            clauses.append("status = %s")
            params.append(status)
        where_sql = " where " + " and ".join(clauses) if clauses else ""
        params.append(max(1, min(limit, 1000)))
        frame = query_dataframe(
            f"""
            select id, capability_id, status, planned_time, started_at, finished_at,
                   row_count, coverage_count, error_message, detail_json
            from capability_capture_runs
            {where_sql}
            order by started_at desc, id desc
            limit %s
            """,
            tuple(params),
        )
        if _is_empty_dataframe(frame):
            return ()
        return tuple(_run_from_row(row) for row in frame.to_dict("records"))

    def latest_for_planned_time(self, capability_id: str, planned_time: datetime) -> CaptureRun | None:
        root_capability_id = get_capability_config_root(capability_id)
        checkpointed = root_capability_id in CONCEPT_MEMBERSHIP_CAPTURE_CAPABILITIES
        if not _ensure_capture_schema():
            if checkpointed:
                raise CaptureCheckpointError("capture checkpoint run storage is unavailable")
            return None
        frame = query_dataframe(
            """
            select latest.*
            from (values (1)) as probe(id)
            left join lateral (
                select id, capability_id, status, planned_time, started_at, finished_at,
                       row_count, coverage_count, error_message, detail_json
                from capability_capture_runs
                where capability_id = %s and planned_time = %s
                  and (not %s or detail_json ->> 'mode' is distinct from 'repair')
                  and (not %s or case
                      -- A misleading audit label must not hide a later scheduled window.
                      when detail_json ?| array[
                          'request_manifest_sha256', 'checkpoint_window',
                          'checkpoint_source_run_id', 'resume_source_run_id', 'source_run_id'
                      ] then true
                      -- Explicit repairs have their own scope and share generic progress fields.
                      when detail_json ->> 'mode' = 'repair'
                          and jsonb_typeof(detail_json -> 'repair_scope') = 'object'
                          and detail_json ->> 'repair_fingerprint' <> '' then false
                      when row_count <> 0 or coverage_count <> 0 or detail_json ?| array[
                          'request_total', 'request_limit', 'request_start_index',
                          'request_next_index', 'completed_request_count', 'row_count_so_far',
                          'coverage_count_so_far', 'partial_batch_count_so_far',
                          'failed_batch_count_so_far', 'partial_batches', 'failed_batches'
                      ] then true
                      else status <> 'skipped'
                          and detail_json ->> 'mode' is distinct from 'repair'
                          and (status <> 'failed'
                              or detail_json ->> 'phase' is distinct from '准备失败')
                  end)
                order by started_at desc, id desc
                limit 1
            ) as latest on true
            """,
            (root_capability_id, planned_time,
             root_capability_id in SCOPED_MARKET_EVENT_KEYS or root_capability_id in RANKING_HANDLERS or root_capability_id in CONNECT_HANDLERS
             or root_capability_id == MARKET_CAPITAL_FLOW_CAPABILITY,
             checkpointed),
        )
        if _is_empty_dataframe(frame):
            if checkpointed:
                raise CaptureCheckpointError("capture checkpoint run storage is unavailable")
            return None
        if pd.isna(frame.iloc[0]["id"]):
            return None
        return _run_from_row(frame.iloc[0].to_dict())

    def latest_success_for_repair_fingerprint(self, capability_id: str, fingerprint: str) -> CaptureRun | None:
        if not _ensure_capture_schema():
            return None
        frame = query_dataframe(
            """
            select id, capability_id, status, planned_time, started_at, finished_at,
                   row_count, coverage_count, error_message, detail_json
            from capability_capture_runs
            where capability_id = %s
              and status = 'success'
              and detail_json ->> 'repair_fingerprint' = %s
            order by started_at desc
            limit 1
            """,
            (get_capability_config_root(capability_id), fingerprint),
        )
        if _is_empty_dataframe(frame):
            return None
        return _run_from_row(frame.iloc[0].to_dict())

    def list_running_started_before(self, started_before: datetime, capability_id: str = "") -> tuple[CaptureRun, ...]:
        if not _ensure_capture_schema():
            raise RuntimeError("capture schema 初始化失败")
        clauses = ["status = 'running'"]
        params: list[object] = []
        if capability_id != "":
            clauses.append("capability_id = %s")
            params.append(get_capability_config_root(capability_id))
        clauses.append("started_at <= %s")
        params.append(started_before)
        # Deployment distinguishes an empty ledger from a failed observation.
        batches = stream_query_batches(
            f"""
            select id, capability_id, status, planned_time, started_at, finished_at,
                   row_count, coverage_count, error_message, detail_json
            from capability_capture_runs
            where {" and ".join(clauses)}
            order by capability_id asc, started_at asc
            """,
            tuple(params),
        )
        with closing(batches):
            return tuple(_run_from_row(row) for batch in batches for row in batch)

    def fail_stale_running(self, run_ids: tuple[int, ...], detail_json: dict[str, object]) -> bool:
        if run_ids == ():
            return True
        if not _ensure_capture_schema():
            return False
        return execute_sql(
            """
            update capability_capture_runs
            set status = 'failed',
                finished_at = now(),
                error_message = 'stale-reconciled: capture 进程已退出且 capability advisory lock 空闲',
                detail_json = coalesce(detail_json, '{}'::jsonb) || %s
            where id = any(%s) and status = 'running'
            """,
            (Jsonb(detail_json), list(run_ids)),
        )

    def create(self, capability_id: str, status: str, planned_time: datetime, detail_json: dict[str, object]) -> CaptureRun:
        reject_in_strict_public_read("sql_write:capture_run_create")
        if not _ensure_capture_schema():
            raise RuntimeError("capture schema 初始化失败")
        root_capability_id = get_capability_config_root(capability_id)
        with psycopg.connect(
            host=DB_HOST, port=DB_PORT, dbname=DB_NAME, user=DB_USER,
            password=DB_PASSWORD, connect_timeout=DB_CONNECT_TIMEOUT, row_factory=dict_row,
        ) as connection, connection.cursor() as cursor:
            if status == CAPTURE_RUNNING:
                cursor.execute(
                    """
                    update capability_capture_runs
                    set status = 'failed',
                        finished_at = now(),
                        error_message = 'auto-superseded: 新 capture run 启动，自动作废残留 running 行'
                    where capability_id = %s and status = 'running'
                    """,
                    (root_capability_id,),
                )
            cursor.execute(
                """
                insert into capability_capture_runs (capability_id, status, planned_time, detail_json)
                values (%s, %s, %s, %s)
                returning id, capability_id, status, planned_time, started_at, finished_at,
                          row_count, coverage_count, error_message, detail_json
                """,
                (root_capability_id, status, planned_time, Jsonb(detail_json)),
            )
            row = cursor.fetchone()
            if row is None:
                raise RuntimeError("capture run 创建失败")
            return _run_from_row(row)

    def finish(self, run_id: int, status: str, row_count: int, coverage_count: int, error_message: str, detail_json: dict[str, object]) -> bool:
        if not _ensure_capture_schema():
            return False
        return execute_sql(
            """
            update capability_capture_runs
            set status = %s,
                finished_at = now(),
                row_count = %s,
                coverage_count = %s,
                error_message = %s,
                detail_json = %s
            where id = %s
            """,
            (status, row_count, coverage_count, error_message, Jsonb(detail_json), run_id),
        )

    def finish_running(
        self,
        run: CaptureRun,
        status: str,
        row_count: int,
        coverage_count: int,
        error_message: str,
        detail_json: dict[str, object],
    ) -> CaptureRun:
        """Return the committed outcome only if this running row was finalized."""
        reject_in_strict_public_read("sql_write:capture_finish_running")
        detail = Jsonb(detail_json)
        try:
            with psycopg.connect(
                host=DB_HOST, port=DB_PORT, dbname=DB_NAME, user=DB_USER,
                password=DB_PASSWORD, connect_timeout=DB_CONNECT_TIMEOUT, row_factory=dict_row,
            ) as connection, connection.cursor() as cursor:
                cursor.execute("set local statement_timeout = '10s'")
                row = cursor.execute(
                    """
                    update capability_capture_runs
                    set status = %s,
                        finished_at = now(),
                        row_count = %s,
                        coverage_count = %s,
                        error_message = %s,
                        detail_json = %s
                    where id = %s and capability_id = %s and planned_time = %s
                      and status = 'running' and finished_at is null
                    returning id, capability_id, status, planned_time, started_at, finished_at,
                              row_count, coverage_count, error_message, detail_json,
                              detail_json = %s::jsonb as matching_detail
                    """,
                    (
                        status, row_count, coverage_count, error_message, detail,
                        run.id, run.capability_id, run.planned_time, detail,
                    ),
                ).fetchone()
                if row is None:
                    raise CaptureCheckpointError(f"{run.capability_id} capture terminal status could not be confirmed")
                stored = _run_from_row(row)
                if (
                    stored.id != run.id or stored.capability_id != run.capability_id
                    or stored.planned_time != run.planned_time or stored.started_at != run.started_at
                    or stored.finished_at is None or stored.status != status
                    or stored.row_count != row_count or stored.coverage_count != coverage_count
                    or stored.error_message != error_message or row["matching_detail"] is not True
                ):
                    raise CaptureCheckpointError(f"{run.capability_id} capture terminal status did not match the finished run")
        except psycopg.Error as exc:
            raise CaptureCheckpointError(f"{run.capability_id} capture terminal status could not be saved") from exc
        return stored

    def update_progress(self, run_id: int, detail_json: dict[str, object]) -> bool:
        """Persist an in-flight checkpoint without changing the terminal status."""
        if not _ensure_capture_schema():
            return False
        return execute_sql(
            """
            update capability_capture_runs
            set detail_json = %s
            where id = %s and status = 'running'
            """,
            (Jsonb(detail_json), run_id),
        )

    def finalize_catalog_repair_publication(self, run_id: int, publication: dict[str, object]) -> CaptureRun:
        """Atomically attach MarketHub's finalized dataset evidence to one repair run."""
        if not _ensure_capture_schema():
            raise RuntimeError("capture schema 初始化失败")
        if not isinstance(publication, dict):
            raise TypeError("publication 必须是对象")
        snapshot_id = str(publication.get("snapshot_id", ""))
        checksum = str(publication.get("content_checksum", ""))
        if snapshot_id == "" or checksum == "":
            raise ValueError("publication 必须包含 snapshot_id 和 content_checksum")
        connection = psycopg.connect(
            host=DB_HOST, port=DB_PORT, dbname=DB_NAME, user=DB_USER,
            password=DB_PASSWORD, connect_timeout=DB_CONNECT_TIMEOUT, row_factory=dict_row,
        )
        try:
            with connection.cursor() as cursor:
                cursor.execute(
                    """
                    update capability_capture_runs
                    set detail_json = jsonb_set(detail_json, '{publication}', %s::jsonb, true)
                    where id = %s
                      and capability_id = 'futures.contracts.catalog'
                      and status = 'success'
                      and detail_json ->> 'mode' = 'repair'
                      and detail_json -> 'publication' ->> 'snapshot_id' = %s
                      and detail_json -> 'publication' ->> 'content_checksum' = %s
                    returning id, capability_id, status, planned_time, started_at, finished_at,
                              row_count, coverage_count, error_message, detail_json
                    """,
                    (Jsonb(publication), run_id, snapshot_id, checksum),
                )
                row = cursor.fetchone()
            connection.commit()
        except Exception:
            connection.rollback()
            raise
        finally:
            connection.close()
        if row is None:
            raise ValueError("repair run 不存在、未成功、非 catalog 或 publication snapshot/checksum 不匹配")
        return _run_from_row(row)


class CaptureRequestPlanRepository:
    """Store one immutable, ordered request plan for a bounded scheduled capture."""

    def get(self, capability_id: str, planned_time: datetime) -> CaptureRequestPlan | None:
        if not _ensure_capture_schema():
            raise RuntimeError("capture schema 初始化失败")
        root_capability_id = get_capability_config_root(capability_id)
        frame = query_dataframe(
            """
            select plans.capability_id, plans.planned_time, plans.manifest, plans.manifest_sha256
            from (values (%s::text, %s::timestamp)) as requested(capability_id, planned_time)
            left join capability_capture_request_plans as plans using (capability_id, planned_time)
            """,
            (root_capability_id, planned_time),
        )
        if _is_empty_dataframe(frame):
            raise CaptureCheckpointError("capture request plan storage is unavailable")
        row = frame.iloc[0].to_dict()
        if pd.isna(row["capability_id"]):
            return None
        manifest = row["manifest"]
        if isinstance(manifest, str):
            manifest = json.loads(manifest)
        if not isinstance(manifest, dict):
            raise CaptureCheckpointError("persisted request manifest is not an object")
        return CaptureRequestPlan(
            capability_id=str(row["capability_id"]),
            planned_time=_datetime_from_value(row["planned_time"]),
            manifest=manifest,
            manifest_sha256=str(row["manifest_sha256"]),
        )

    def create_if_absent(self, plan: CaptureRequestPlan) -> CaptureRequestPlan:
        if not _ensure_capture_schema():
            raise RuntimeError("capture schema 初始化失败")
        root_capability_id = get_capability_config_root(plan.capability_id)
        if not execute_sql(
            """
            insert into capability_capture_request_plans (
                capability_id, planned_time, manifest, manifest_sha256
            ) values (%s, %s, %s, %s)
            on conflict (capability_id, planned_time) do nothing
            """,
            (
                root_capability_id,
                plan.planned_time,
                Jsonb(plan.manifest),
                plan.manifest_sha256,
            ),
        ):
            raise RuntimeError("capture request plan 保存失败")
        stored = self.get(root_capability_id, plan.planned_time)
        if stored is None:
            raise RuntimeError("capture request plan 保存后读回失败")
        return stored


def _connect_capture_lock_database() -> psycopg.Connection:
    return psycopg.connect(
        host=DB_HOST,
        port=DB_PORT,
        dbname=DB_NAME,
        user=DB_USER,
        password=DB_PASSWORD,
        connect_timeout=DB_CONNECT_TIMEOUT,
        row_factory=dict_row,
    )


_CAPTURE_LOCK_SQL = "select pg_try_advisory_lock(hashtext(%s)) as locked"


class CaptureMaintenanceBusy(RuntimeError):
    """The capture locks could not be reserved for maintenance."""


@contextmanager
def reserve_capture_locks_for_maintenance() -> Iterator[None]:
    """Exclude new capture work until the caller finishes stopping the old API."""
    try:
        with closing(_connect_capture_lock_database()) as connection:
            connection.autocommit = True
            persisted = connection.execute("select capability_id from capability_capture_policy").fetchall()
            capabilities = {row["capability_id"] for row in persisted}
            capabilities.update(spec.capability_id for spec in DEFAULT_CAPTURE_POLICY_SPECS)
            capabilities.update(get_capability_config_root(capability) for capability in tuple(capabilities))
            for capability in sorted(capabilities):
                result = connection.execute(_CAPTURE_LOCK_SQL, (capability,)).fetchone()
                if result is None or result["locked"] is not True:
                    raise CaptureMaintenanceBusy(f"capture advisory lock is active: {capability}")
            yield
    except psycopg.Error as exc:
        raise CaptureMaintenanceBusy("capture advisory lock database is unavailable") from exc


class PostgresAdvisoryLock:
    def __init__(self, capability_id: str) -> None:
        self._capability_id = capability_id
        self._connection: psycopg.Connection | None = None

    def acquire(self) -> bool:
        connection = _connect_capture_lock_database()
        with connection.cursor() as cursor:
            cursor.execute(_CAPTURE_LOCK_SQL, (self._capability_id,))
            row = cursor.fetchone()
        connection.commit()
        locked = bool(row["locked"]) if isinstance(row, dict) else False
        if not locked:
            connection.close()
            return False
        self._connection = connection
        return True

    def release(self) -> None:
        if self._connection is None:
            return
        try:
            with self._connection.cursor() as cursor:
                cursor.execute("select pg_advisory_unlock(hashtext(%s))", (self._capability_id,))
            self._connection.commit()
        finally:
            self._connection.close()
            self._connection = None


class PostgresAdvisoryLockFactory:
    def create(self, capability_id: str) -> PostgresAdvisoryLock:
        return PostgresAdvisoryLock(capability_id)


class CaptureRunMaintenance:
    """Reconcile orphaned run rows without overriding a live lock owner."""

    def __init__(
        self,
        runs: CaptureRunRepository | None = None,
        locks: PostgresAdvisoryLockFactory | None = None,
        now_provider: Callable[[], datetime] | None = None,
    ) -> None:
        self._runs = runs or CaptureRunRepository()
        self._locks = locks or PostgresAdvisoryLockFactory()
        self._now_provider = now_provider or _current_datetime

    def reconcile_stale_running(self, started_before: datetime | None = None) -> dict[str, object]:
        cutoff = (started_before or self._now_provider()).replace(tzinfo=None)
        candidates = self._runs.list_running_started_before(cutoff)
        capability_ids = sorted({run.capability_id for run in candidates})
        reconciled_run_ids: list[int] = []
        active_capability_ids: list[str] = []

        for capability_id in capability_ids:
            lock = self._locks.create(capability_id)
            if not lock.acquire():
                active_capability_ids.append(capability_id)
                continue
            try:
                # A run may finish between the initial scan and lock acquisition.
                # Re-read while holding the same lock every capture job holds.
                stale_runs = self._runs.list_running_started_before(cutoff, capability_id)
                stale_run_ids = tuple(run.id for run in stale_runs)
                if stale_run_ids == ():
                    continue
                detail_json = {
                    "phase": "maintenance",
                    "reason": "stale_running_after_process_exit",
                    "reconciled_at": _serialize_value(cutoff),
                }
                if not self._runs.fail_stale_running(stale_run_ids, detail_json):
                    raise RuntimeError(f"capture running 状态修复失败: {capability_id}")
                reconciled_run_ids.extend(stale_run_ids)
            finally:
                lock.release()

        return {
            "started_before": _serialize_value(cutoff),
            "candidate_count": len(candidates),
            "reconciled_run_ids": reconciled_run_ids,
            "active_capability_ids": active_capability_ids,
        }


def _chunk(items: Sequence[str], size: int) -> tuple[tuple[str, ...], ...]:
    actual_size = max(1, size)
    return tuple(tuple(items[index: index + actual_size]) for index in range(0, len(items), actual_size))


def _normalized_capture_items(capability_id: str, request_identity: dict[str, object], items: Sequence[object]) -> list[object]:
    if capability_id == "concepts.members":
        trade_date = format_date_value(request_identity.get("trade_date", ""))
        return [item.model_copy(update={"join_date": trade_date}) if getattr(item, "join_date", "") == "" and trade_date != "" and hasattr(item, "model_copy") else item for item in items]
    return list(items)


def _date_range_end_text(now: datetime) -> str:
    return now.strftime("%Y-%m-%d")


def _recent_trading_days(window_count: int, now: datetime) -> tuple[str, ...]:
    end_day = now.date() if now.time() >= CAPTURE_MARKET_DATA_READY_TIME else now.date() - timedelta(days=1)
    end_text = end_day.strftime("%Y-%m-%d")
    start_day = end_day - timedelta(days=max(10, window_count * 3))
    frame = load_trade_calendar_frame("SSE", start_day.strftime("%Y-%m-%d"), end_text, True)
    if _is_empty_dataframe(frame):
        return ()
    values = [format_date_value(row["trade_date"]) for row in frame.to_dict("records")]
    return tuple(item for item in values if item != "")[-window_count:]


def _recent_calendar_days(window_count: int, now: datetime) -> tuple[str, ...]:
    if window_count < 1:
        return ()
    start_day = now.date() - timedelta(days=window_count - 1)
    return tuple((start_day + timedelta(days=offset)).strftime("%Y-%m-%d") for offset in range(window_count))


def _active_stock_codes(trade_date: str) -> tuple[str, ...]:
    frame = load_stock_active_codes_frame(trade_date)
    if _is_empty_dataframe(frame):
        return ()
    return tuple(scoped_stock_code(row["code"]) for row in frame.to_dict("records") if stock_in_scope(row["code"], row.get("market", "")))


def _intraday_missing_stock_codes(trade_date: str) -> tuple[str, ...]:
    frame = query_dataframe(
        f"""
        with expected_codes as (
            select daily.market, daily.code
            from fact.stock_daily_1d daily
            where daily.trade_date = %s
              and {stock_market_condition("daily")}
              and not coalesce(daily.is_suspended, false)
              and not exists (
                  select 1 from fact.stock_suspension_history suspension
                  where suspension.market = daily.market
                    and suspension.code = daily.code
                    and suspension.status = 'suspended'
                    and daily.volume = 0 and daily.amount = 0
                    and daily.trade_date between suspension.suspend_start_date and suspension.suspend_end_date
              )
        ), standard_coverage as (
            {STOCK_1M_FACT_COVERAGE_SQL}
        )
        select distinct expected.code
        from expected_codes expected
        left join standard_coverage coverage on coverage.market = expected.market and coverage.code = expected.code
        where coalesce(coverage.bar_count, 0) < %s
        order by expected.code
        """,
        (trade_date, trade_date, trade_date, list(EXPECTED_INTRADAY_BAR_TIMES["1m"]), len(EXPECTED_INTRADAY_BAR_TIMES["1m"])),
    )
    if _is_empty_dataframe(frame):
        return ()
    return tuple(scoped_stock_code(row["code"]) for row in frame.to_dict("records") if stock_in_scope(row["code"], row.get("market", "")))


def _intraday_missing_universe_dates(trading_days: Sequence[str]) -> tuple[str, ...]:
    if trading_days == ():
        return ()
    frame = query_dataframe(
        f"""
        select requested.trade_date
        from unnest(%s::date[]) as requested(trade_date)
        left join fact.stock_daily_1d daily
          on daily.trade_date = requested.trade_date
         and {stock_market_condition("daily")}
         and not coalesce(daily.is_suspended, false)
         and not exists (
             select 1 from fact.stock_suspension_history suspension
             where suspension.market = daily.market and suspension.code = daily.code
               and suspension.status = 'suspended'
               and daily.volume = 0 and daily.amount = 0
               and daily.trade_date between suspension.suspend_start_date and suspension.suspend_end_date
         )
        group by requested.trade_date
        having count(daily.code) = 0
        order by requested.trade_date
        """,
        (list(trading_days),),
    )
    if _is_empty_dataframe(frame):
        return ()
    return tuple(format_date_value(row["trade_date"]) for row in frame.to_dict("records") if format_date_value(row["trade_date"]) != "")


def _intraday_request_identity(codes: Sequence[str], trade_date: str) -> dict[str, object]:
    return {
        "codes": [scoped_stock_code(code) for code in codes],
        "freq": "1m",
        "trade_date": "",
        "start_date": trade_date,
        "end_date": trade_date,
        "start_time": "",
        "end_time": "",
        "count": None,
        "adjust": "none",
        "limit": max(5000, len(codes) * 240),
    }


def _intraday_gap_requests(policy: CapturePolicy, gaps: Sequence[CaptureGap]) -> tuple[CaptureRequest, ...]:
    codes_by_date: dict[str, list[str]] = {}
    for gap in gaps:
        if stock_in_scope(gap.code, gap.market):
            codes_by_date.setdefault(gap.trade_date, []).append(scoped_stock_code(gap.code))
    requests: list[CaptureRequest] = []
    for trade_date in sorted(codes_by_date, reverse=True):
        for batch in _chunk(tuple(dict.fromkeys(codes_by_date[trade_date])), policy.batch_size):
            requests.append(CaptureRequest(policy.capability_id, _intraday_request_identity(batch, trade_date)))
    return tuple(requests)


def _index_codes(*, members: bool = False) -> tuple[str, ...]:
    frame = load_index_catalog_frame([])
    if _is_empty_dataframe(frame):
        return ()
    return tuple(dict.fromkeys(
        str(row["index_code"]) for row in frame.to_dict("records")
        if str(row["index_code"]).strip() and (index_members_allowed if members else index_in_scope)(
            row["index_code"], row.get("market", ""), row.get("publisher", "")
        )
    ))


def _scope_identities(capability_id: str, request_identity: dict[str, object]) -> tuple[str, ...]:
    policy = get_postgres_cache_store().get_policy(capability_id)
    if policy is None:
        return ("",)
    if capability_id in STOCK_FINANCIAL_SCOPED_COVERAGE:
        scoped_request = {**request_identity, "market_scope": STOCK_FINANCIAL_MARKET_SCOPE}
        return tuple(dict.fromkeys(scope.scope_identity for scope in _request_scopes(policy, scoped_request)))
    if policy.request_scope_fields == ():
        return ("",)
    scope_ids: list[str] = [""]
    for field in policy.request_scope_fields:
        next_scope_ids: list[str] = []
        for value in _field_values(request_identity, field):
            for current_scope_id in scope_ids:
                if str(value) == "":
                    next_scope_ids.append(current_scope_id)
                    continue
                criteria: dict[str, object] = {}
                if current_scope_id != "":
                    for pair in current_scope_id.split("|"):
                        if pair == "" or "=" not in pair:
                            continue
                        key, current_value = pair.split("=", 1)
                        criteria[key] = current_value
                criteria[field] = value
                next_scope_ids.append(build_scope_identity(criteria, policy.request_scope_fields))
        scope_ids = next_scope_ids
    unique_scope_ids = tuple(dict.fromkeys(scope_ids))
    return unique_scope_ids if unique_scope_ids != () else ("",)


def _cached_coverages(capability_id: str, request_identity: dict[str, object]) -> tuple[CacheMissingRange, ...]:
    store = get_postgres_cache_store()
    policy = store.get_policy(capability_id)
    if policy is None:
        return ()
    if capability_id in SCOPED_MARKET_EVENT_KEYS:
        identity = {**request_identity, "market_scope": STOCK_FINANCIAL_MARKET_SCOPE}
        scope = _request_scopes(policy, identity)[0]
        return tuple(CacheMissingRange(start, end) for start, end in store.scoped_market_event_covered_ranges(policy, scope))
    time_start, time_end = _time_range_from_request(request_identity)
    now = datetime.now()
    coverage_ranges: list[CacheMissingRange] = []
    for scope_identity in _scope_identities(capability_id, request_identity):
        coverages = store.coverage.find_for_scope(capability_id, scope_identity)
        for coverage in coverages:
            if not _is_fresh(policy, coverage.fresh_until, now):
                continue
            if coverage.time_end < time_start or coverage.time_start > time_end:
                continue
            coverage_ranges.append(
                CacheMissingRange(
                    max(time_start, coverage.time_start),
                    min(time_end, coverage.time_end),
                )
            )
    return tuple(coverage_ranges)


def _date_missing_ranges(capability_id: str, request_identity: dict[str, object], expected_dates: Sequence[str]) -> tuple[tuple[str, str], ...]:
    time_start, time_end = _time_range_from_request(request_identity)
    missing_ranges = _CACHE_MISSING_PLANNER.plan(
        "date_range",
        time_start,
        time_end,
        _cached_coverages(capability_id, request_identity),
        tuple(datetime.strptime(item, "%Y-%m-%d") for item in expected_dates if item != ""),
    )
    return tuple((item.time_start.strftime("%Y-%m-%d"), item.time_end.strftime("%Y-%m-%d")) for item in missing_ranges)


def _single_date_missing(capability_id: str, request_identity: dict[str, object]) -> bool:
    trade_date = format_date_value(request_identity.get("trade_date", ""))
    if trade_date == "":
        return True
    return _date_missing_ranges(capability_id, request_identity, (trade_date,)) != ()


def _single_point_missing(capability_id: str, request_identity: dict[str, object]) -> bool:
    time_start, time_end = _time_range_from_request(request_identity)
    if time_start != time_end:
        return True
    return _date_missing_ranges(capability_id, request_identity, (time_start.strftime("%Y-%m-%d"),)) != ()


def _fact_daily_count(table_name: str, trade_date: str, where_sql: str = "") -> int:
    actual_trade_date = format_date_value(trade_date)
    if actual_trade_date == "":
        return 0
    query = f"select count(*) as row_count from {table_name} where trade_date = %s::date {where_sql}"
    frame = query_dataframe(query, (actual_trade_date,))
    if _is_empty_dataframe(frame):
        return 0
    return int(frame.iloc[0].to_dict().get("row_count", 0) or 0)


def _complete_board_daily_count(trade_date: str) -> int:
    actual_trade_date = format_date_value(trade_date)
    if actual_trade_date == "":
        return 0
    frame = query_dataframe(
        """
        select count(*) as row_count
        from fact.board_daily_1d
        where trade_date = %s::date
          and left(board_code, 9) = 'INDUSTRY:'
          and open is not null
          and high is not null
          and low is not null
          and close is not null
          and pre_close is not null
          and change is not null
        """,
        (actual_trade_date,),
    )
    if _is_empty_dataframe(frame):
        return 0
    return int(frame.iloc[0].to_dict().get("row_count", 0) or 0)


def _daily_count_complete(actual_count: int, expected_count: int) -> bool:
    if actual_count <= 0:
        return False
    if expected_count <= 0:
        return True
    return actual_count >= int(expected_count * 0.9)


def _complete_stock_daily_count(trade_date: str) -> int:
    actual_trade_date = format_date_value(trade_date)
    if actual_trade_date == "":
        return 0
    frame = query_dataframe(
        f"""
        select count(*) as row_count
        from fact.stock_daily_1d daily
        where trade_date = %s::date
          and {stock_market_condition("daily")}
          and open is not null
          and high is not null
          and low is not null
          and close is not null
          and pre_close is not null
          and pct_chg is not null
          and volume is not null
          and amount is not null
        """,
        (actual_trade_date,),
    )
    if _is_empty_dataframe(frame):
        return 0
    return int(frame.iloc[0].to_dict().get("row_count", 0) or 0)


def _recent_stock_daily_count(trade_date: str) -> int:
    actual_trade_date = format_date_value(trade_date)
    if actual_trade_date == "":
        return 0
    frame = query_dataframe(
        f"""
        select coalesce(max(day_count), 0) as row_count
        from (
            select count(*) as day_count
            from fact.stock_daily_1d daily
            where trade_date < %s::date
              and {stock_market_condition("daily")}
              and trade_date >= %s::date - interval '45 days'
              and open is not null
              and high is not null
              and low is not null
              and close is not null
              and pre_close is not null
              and pct_chg is not null
              and volume is not null
              and amount is not null
            group by trade_date
        ) daily_counts
        """,
        (actual_trade_date, actual_trade_date),
    )
    if _is_empty_dataframe(frame):
        return 0
    return int(frame.iloc[0].to_dict().get("row_count", 0) or 0)


def _stock_daily_fact_missing(trade_date: str) -> bool:
    actual_count = _complete_stock_daily_count(trade_date)
    expected_codes = _active_stock_codes(trade_date)
    if expected_codes != ():
        # A market-wide snapshot is a strict active-universe contract.  The
        # historical 90%-of-recent-peak heuristic can silently accept a small
        # but real provider gap, which then makes the scheduler stop retrying.
        return actual_count != len(expected_codes)
    expected_count = _recent_stock_daily_count(trade_date)
    return not _daily_count_complete(actual_count, expected_count)


def _board_daily_fact_missing(trade_date: str) -> bool:
    return not _daily_count_complete(_complete_board_daily_count(trade_date), _industry_count())


def _report_period_dates(periods: Sequence[str]) -> tuple[str, ...]:
    return tuple(format_date_value(item) for item in periods if format_date_value(item) != "")


def _report_period_missing_periods(capability_id: str, request_identity: dict[str, object], periods: Sequence[str]) -> tuple[str, ...]:
    expected_dates = _report_period_dates(periods)
    if expected_dates == ():
        return ()
    missing_ranges = _date_missing_ranges(capability_id, request_identity, expected_dates)
    missing_periods: list[str] = []
    for range_start, range_end in missing_ranges:
        for expected_date in expected_dates:
            if range_start <= expected_date <= range_end:
                missing_periods.append(expected_date.replace("-", ""))
    return tuple(dict.fromkeys(missing_periods))


def _append_missing_range_requests(
    requests: list[CaptureRequest],
    capability_id: str,
    request_identity: dict[str, object],
    expected_dates: Sequence[str],
) -> None:
    for missing_start, missing_end in _date_missing_ranges(capability_id, request_identity, expected_dates):
        requests.append(CaptureRequest(capability_id, {**request_identity, "start_date": missing_start, "end_date": missing_end}))


def _concept_ids() -> tuple[str, ...]:
    return tuple(group.concept_id for group in QuoteMuxConcepts().list_alias_groups("") if group.concept_id != "")


def _industry_count() -> int:
    frame = query_dataframe("select count(distinct industry) as industry_count from ref.stock where industry <> ''", ())
    if _is_empty_dataframe(frame):
        return 0
    return int(frame.iloc[0].to_dict().get("industry_count", 0) or 0)


def _industry_codes() -> tuple[str, ...]:
    frame = query_dataframe(
        "select distinct industry from ref.stock where industry <> '' order by industry",
        (),
    )
    if _is_empty_dataframe(frame):
        return ()
    return tuple(
        f"INDUSTRY:{str(row.get('industry', '')).strip()}"
        for row in frame.to_dict("records")
        if str(row.get("industry", "")).strip() != ""
    )


def _active_stock_requests(policy: CapturePolicy, capability_id: str, now: datetime) -> tuple[CaptureRequest, ...]:
    trading_days = _recent_trading_days(policy.window_count, now)
    if trading_days == ():
        return ()
    freq = "1d" if capability_id == "stocks.quotes.daily" else "1m"
    requests: list[CaptureRequest] = []
    if capability_id == "stocks.quotes.intraday":
        missing_universe_dates = _intraday_missing_universe_dates(trading_days)
        if missing_universe_dates != ():
            raise RuntimeError(f"股票 1m 分钟线缺少日线股票池: trade_dates={','.join(missing_universe_dates)}")
        for trade_date in reversed(trading_days):
            codes = _intraday_missing_stock_codes(trade_date)
            for batch in _chunk(codes, policy.batch_size):
                requests.append(CaptureRequest(capability_id, _intraday_request_identity(batch, trade_date)))
        return tuple(requests)
    codes = _active_stock_codes(trading_days[-1])
    if codes == ():
        return ()
    for batch in _chunk(codes, policy.batch_size):
        request_identity = {
            "codes": list(batch),
            "freq": freq,
            "trade_date": "",
            "start_date": trading_days[0],
            "end_date": trading_days[-1],
            "start_time": "",
            "end_time": "",
            "count": None,
            "adjust": "none",
            "limit": 5000,
        }
        for missing_start, missing_end in _date_missing_ranges(capability_id, request_identity, trading_days):
            requests.append(
                CaptureRequest(
                    capability_id,
                    {
                        **request_identity,
                        "start_date": missing_start,
                        "end_date": missing_end,
                    },
                )
            )
    return tuple(requests)


def _index_quote_requests(policy: CapturePolicy, capability_id: str, now: datetime) -> tuple[CaptureRequest, ...]:
    trading_days = _recent_trading_days(policy.window_count, now)
    if trading_days == ():
        return ()
    codes = _index_codes()
    if codes == ():
        return ()
    requests: list[CaptureRequest] = []
    for batch in _chunk(codes, policy.batch_size):
        request_identity = {
            "index_codes": list(batch),
            "freq": "1d",
            "trade_date": "",
            "start_date": trading_days[0],
            "end_date": trading_days[-1],
            "count": None,
            "limit": 5000,
        }
        for missing_start, missing_end in _date_missing_ranges(capability_id, request_identity, trading_days):
            requests.append(
                CaptureRequest(
                    capability_id,
                    {
                        **request_identity,
                        "start_date": missing_start,
                        "end_date": missing_end,
                    },
                )
            )
    return tuple(requests)


def _daily_snapshot_requests(policy: CapturePolicy, capability_id: str, now: datetime) -> tuple[CaptureRequest, ...]:
    trading_days = _recent_trading_days(policy.window_count, now)
    if trading_days == ():
        return ()
    # This capability gates daily close readiness, so it must be exact for the
    # newest completed trading day.  Historical gaps remain visible to health
    # and repair workflows; replaying them here would make today's readiness
    # task fail for unrelated backlog.
    trade_date = trading_days[-1]
    if not _stock_daily_fact_missing(trade_date):
        return ()
    return (CaptureRequest(capability_id, {"trade_date": trade_date, "limit": 10000, "offset": 0}),)


def _daily_snapshot_retry_config() -> tuple[int, float]:
    try:
        attempts = max(1, int(os.getenv(DAILY_SNAPSHOT_RETRY_ATTEMPTS_ENV, "")))
    except ValueError:
        attempts = DEFAULT_DAILY_SNAPSHOT_RETRY_ATTEMPTS
    try:
        delay_seconds = max(0.0, float(os.getenv(DAILY_SNAPSHOT_RETRY_DELAY_SECONDS_ENV, "")))
    except ValueError:
        delay_seconds = DEFAULT_DAILY_SNAPSHOT_RETRY_DELAY_SECONDS
    return attempts, delay_seconds


def _is_retryable_daily_snapshot_error(error: Exception) -> bool:
    message = str(error)
    return "股票日线快照" in message or "全市场占位数据" in message


def _trading_calendar_requests(policy: CapturePolicy, capability_id: str, now: datetime) -> tuple[CaptureRequest, ...]:
    exchange_time = now.astimezone(ZoneInfo("Asia/Shanghai")) if now.tzinfo is not None else now
    start_year = exchange_time.year
    end_year = start_year + max(1, policy.window_count) - 1
    return tuple(
        CaptureRequest(
            capability_id,
            calendar_request_identity(market, year, required=year == start_year),
        )
        for year in range(start_year, end_year + 1)
        for market in OFFICIAL_CALENDAR_MARKETS
    )


def _recent_concept_trading_days(window_count: int, now: datetime) -> tuple[str, ...]:
    end = now.date() if now.time() >= CAPTURE_MARKET_DATA_READY_TIME else now.date() - timedelta(days=1)
    frame = query_dataframe(
        """
        select distinct trade_date::text as trade_date
        from ref.trade_calendar
        where exchange in ('SHSE', 'SZSE') and is_open and trade_date <= %s::date
        order by trade_date desc limit %s
        """,
        (end, window_count),
    )
    return tuple(sorted(str(day) for day in frame.get("trade_date", ())))


def _concept_quote_requests(policy: CapturePolicy, capability_id: str, now: datetime) -> tuple[CaptureRequest, ...]:
    return tuple(
        CaptureRequest(capability_id, {"trade_date": day, "market_scope": CONCEPT_VALUE_MARKET_SCOPE})
        for day in _recent_concept_trading_days(policy.window_count, now)
    )


def _board_quote_requests(policy: CapturePolicy, capability_id: str, now: datetime) -> tuple[CaptureRequest, ...]:
    trading_days = _recent_trading_days(policy.window_count, now)
    board_codes = list(_industry_codes())
    return tuple(
        CaptureRequest(
            capability_id,
            {
                "board_codes": board_codes,
                "freq": "1d",
                "trade_date": trade_date,
                "start_date": "",
                "end_date": "",
                "start_time": "",
                "end_time": "",
                "count": None,
            },
        )
        for trade_date in trading_days
        if _board_daily_fact_missing(trade_date)
    )


def _index_member_requests(policy: CapturePolicy, capability_id: str, now: datetime) -> tuple[CaptureRequest, ...]:
    trading_days = _recent_trading_days(policy.window_count, now)
    if trading_days == ():
        return ()
    from quotemux.index_member_capture import AUDIT_NAMESPACE

    index_codes = _index_codes(members=True)
    return tuple(
        CaptureRequest(capability_id, {"index_code": index_code, "trade_date": trade_date})
        for trade_date in trading_days
        for index_code in index_codes
        if _single_date_missing(capability_id, {"audit_namespace": AUDIT_NAMESPACE, "index_code": index_code, "trade_date": trade_date})
    )


def _concept_member_requests(policy: CapturePolicy, capability_id: str, now: datetime) -> tuple[CaptureRequest, ...]:
    trading_days = _recent_trading_days(policy.window_count, now)
    return tuple(
        CaptureRequest(capability_id, {"concept_id": concept_id, "trade_date": trade_date, "market_scope": CONCEPT_MEMBERSHIP_CAPTURE_SCOPE})
        for trade_date in trading_days
        for concept_id in _scoped_concept_ids(trade_date, trade_date)
    )


def _scoped_concept_ids(start_date: str, end_date: str) -> tuple[str, ...]:
    frame = load_scoped_concept_alias_catalog_frame(
        None, 0, start_date=start_date, end_date=end_date, include_unobserved=True
    )
    return tuple(str(row["concept_id"]) for row in frame.to_dict("records"))


def _date_window(policy: CapturePolicy, now: datetime) -> tuple[str, str]:
    trading_days = _recent_trading_days(policy.window_count, now)
    if trading_days == ():
        end_date = _date_range_end_text(now)
        start_date = (now.date() - timedelta(days=max(1, policy.window_count))).strftime("%Y-%m-%d")
        return start_date, end_date
    return trading_days[0], trading_days[-1]


def _recent_report_periods(window_count: int, now: datetime) -> tuple[str, ...]:
    quarter_days = ((3, 31), (6, 30), (9, 30), (12, 31))
    periods: list[str] = []
    year = now.year
    while len(periods) < window_count:
        for month, day in reversed(quarter_days):
            candidate = date(year, month, day)
            if candidate <= now.date():
                periods.append(candidate.strftime("%Y%m%d"))
                if len(periods) == window_count:
                    break
        year -= 1
    return tuple(periods)


def _recent_months(window_count: int, now: datetime) -> tuple[str, ...]:
    months: list[str] = []
    year = now.year
    month = now.month
    while len(months) < window_count:
        months.append(f"{year:04d}{month:02d}")
        month -= 1
        if month == 0:
            year -= 1
            month = 12
    return tuple(months)


def _catalog_snapshot_requests(policy: CapturePolicy, capability_id: str, now: datetime) -> tuple[CaptureRequest, ...]:
    start_date, end_date = _date_window(policy, now)
    identities = {
        "futures.contracts.catalog": {"codes": [], "include_expired": False},
        "futures.contracts.main_mapping": {"codes": []},
        "stocks.catalog": {"codes": [], "name": "", "exchange": "", "list_status": "", "include_delisted": True, "limit": 10000, "offset": 0, "refresh": True},
        "stocks.catalog.archive": {"trade_date": end_date, "code": "", "name": "", "industry": "", "area": "", "limit": 10000, "offset": 0},
        "indexes.catalog": {"category": "", "market": "", "publisher": "", "status": "active", "limit": 10000, "offset": 0},
        "concepts.catalog": {"category": "", "market": "", "status": "active", "limit": 10000, "offset": 0},
        "concepts.reference.categories": {"parent_code": "", "level": None},
        "markets.participants.hot_money": {"name": "", "tag": "", "limit": 10000, "offset": 0},
    }
    identity = identities.get(capability_id)
    if identity is None:
        return ()
    return (CaptureRequest(capability_id, identity),)


def _single_entity_snapshot_requests(policy: CapturePolicy, capability_id: str, now: datetime) -> tuple[CaptureRequest, ...]:
    start_date, end_date = _date_window(policy, now)
    if capability_id.startswith("stocks.profile."):
        if capability_id == "stocks.profile.name_history":
            return (CaptureRequest(capability_id, {"code": "", "start_date": "", "end_date": ""}),)
        trading_days = _recent_trading_days(1, now)
        codes = _active_stock_codes(trading_days[-1]) if trading_days != () else ()
        if capability_id == "stocks.profile.basic":
            return tuple(CaptureRequest(capability_id, {"code": code}) for code in codes)
        if capability_id == "stocks.profile.company":
            return tuple(CaptureRequest(capability_id, {"code": code}) for code in codes)
        if capability_id == "stocks.profile.managers":
            return tuple(CaptureRequest(capability_id, {"code": code}) for code in codes)
        if capability_id == "stocks.profile.management_rewards":
            return tuple(CaptureRequest(capability_id, {"code": code, "start_date": start_date, "end_date": end_date}) for code in codes)
    if capability_id == "indexes.profile":
        return tuple(CaptureRequest(capability_id, {"index_code": index_code}) for index_code in _index_codes())
    if capability_id == "concepts.profile":
        return tuple(CaptureRequest(capability_id, {"concept_id": concept_id}) for concept_id in _concept_ids())
    return ()


def _market_recent_trading_day_requests(policy: CapturePolicy, capability_id: str, now: datetime) -> tuple[CaptureRequest, ...]:
    if capability_id == "concepts.indicators.money_flow.snapshot":
        return _concept_money_flow_requests(policy, capability_id, now)
    start_date, end_date = _date_window(policy, now)
    if capability_id == CONNECT_TOP10:
        ranges = ((end_date, end_date),) if start_date == end_date else ((end_date, end_date), (start_date, end_date))
        identities = (connect_request_identity(capability_id, {"start_date": first, "end_date": last, "limit": CONNECT_CAPTURE_LIMIT})
                      for first, last in ranges)
        store = get_postgres_cache_store()
        return tuple(CaptureRequest(capability_id, identity) for identity in identities if not store.read(capability_id, identity).hit)
    recent_days = _recent_trading_days(policy.window_count, now)
    if capability_id == HOT_MONEY_DETAILS_CAPABILITY:
        samples = (
            {
                "trade_date": trade_date, "name": "", "market_scope": STOCK_FINANCIAL_MARKET_SCOPE,
                "sample_scope": HOT_MONEY_SAMPLE_SCOPE,
            }
            for trade_date in dict.fromkeys(recent_days)
        )
        return tuple(
            CaptureRequest(capability_id, identity)
            for identity in samples if _single_date_missing(capability_id, identity)
        )
    identities = {
        "markets.connect.capital_flow": {"trade_date": "", "start_date": start_date, "end_date": end_date},
        "markets.connect.quotas": {"trade_date": "", "start_date": start_date, "end_date": end_date, "market_type": ""},
    }
    if capability_id == MARKET_CAPITAL_FLOW_CAPABILITY:
        identity = {"start_date": start_date, "end_date": end_date, "market_scope": STOCK_FINANCIAL_MARKET_SCOPE}
        if recent_days:
            identity = {**identity, "start_date": min(recent_days), "end_date": max(recent_days)}
        read = get_postgres_cache_store().read(capability_id, identity)
        if read.hit:
            return ()
        if recent_days:
            observed = {item["trade_date"] for item in read.items}
            missing = [day for day in recent_days if day not in observed]
            if not missing:
                return ()
            identity = {**identity, "start_date": min(missing), "end_date": max(missing)}
        return (CaptureRequest(capability_id, identity),)
    if capability_id == OPEN_AUCTIONS_CAPABILITY:
        samples = (
            {"codes": "", "trade_date": trade_date, "market_scope": STOCK_FINANCIAL_MARKET_SCOPE,
             "sample_scope": OPEN_AUCTION_SAMPLE_SCOPE}
            for trade_date in dict.fromkeys(recent_days)
        )
        return tuple(
            CaptureRequest(capability_id, identity)
            for identity in samples if _single_date_missing(capability_id, identity)
        )
    if capability_id in SCOPED_MARKET_EVENT_KEYS:
        identity = {
            "trade_date": "", "start_date": start_date, "end_date": end_date,
            "code": "", "limit": 10000, "market_scope": STOCK_FINANCIAL_MARKET_SCOPE,
        }
    else:
        identity = identities.get(capability_id)
    if identity is None:
        return ()
    if recent_days == ():
        return (CaptureRequest(capability_id, identity),)
    return tuple(
        CaptureRequest(capability_id, {**identity, "start_date": missing_start, "end_date": missing_end})
        for missing_start, missing_end in _date_missing_ranges(capability_id, identity, recent_days)
    )


def _stock_trading_day_requests(policy: CapturePolicy, capability_id: str, now: datetime) -> tuple[CaptureRequest, ...]:
    start_date, end_date = _date_window(policy, now)
    recent_days = _recent_trading_days(policy.window_count, now)
    active_days = _recent_trading_days(1, now)
    codes = _active_stock_codes(active_days[-1]) if active_days != () else ()
    if codes == ():
        return ()
    if capability_id == "stocks.indicators.risk_flags":
        request_identity = {"trade_date": "", "start_date": start_date, "end_date": end_date, "flag_type": "", "status": "", "limit": 10000, "offset": 0}
        if recent_days == ():
            return (CaptureRequest(capability_id, request_identity),)
        return tuple(
            CaptureRequest(capability_id, {**request_identity, "start_date": missing_start, "end_date": missing_end})
            for missing_start, missing_end in _date_missing_ranges(capability_id, request_identity, recent_days)
        )
    if capability_id == "stocks.quotes.auctions":
        # Tushare's auction endpoints are market-wide per trade date. Splitting
        # them by stock multiplied one 30-day refresh into thousands of identical
        # source requests and kept the scheduled capture lock for hours.
        request_identity = {"code": "", "session": "", "trade_date": "", "start_date": start_date, "end_date": end_date}
        if recent_days == ():
            return (CaptureRequest(capability_id, request_identity),)
        requests: list[CaptureRequest] = []
        _append_missing_range_requests(requests, capability_id, request_identity, recent_days)
        return tuple(requests)
    batch_requests = {
        "stocks.indicators.daily_basic": lambda batch: {"code": "", "codes": ",".join(batch), "trade_date": "", "start_date": start_date, "end_date": end_date},
        "stocks.indicators.daily_valuation": lambda batch: {"code": "", "codes": ",".join(batch), "trade_date": "", "start_date": start_date, "end_date": end_date},
        "stocks.indicators.daily_market_value": lambda batch: {"code": "", "codes": ",".join(batch), "trade_date": "", "start_date": start_date, "end_date": end_date},
        "stocks.indicators.money_flow.batch": lambda batch: {"codes": ",".join(batch), "trade_date": start_date, "view": "main"},
    }
    batch_builder = batch_requests.get(capability_id)
    if batch_builder is not None:
        requests: list[CaptureRequest] = []
        for batch in _chunk(codes, policy.batch_size):
            if capability_id == "stocks.indicators.money_flow.batch":
                for trade_date in recent_days:
                    request_identity = {"codes": ",".join(batch), "trade_date": trade_date, "view": "main"}
                    if _single_date_missing(capability_id, request_identity):
                        requests.append(CaptureRequest(capability_id, request_identity))
                continue
            request_identity = batch_builder(batch)
            if recent_days == ():
                requests.append(CaptureRequest(capability_id, request_identity))
                continue
            _append_missing_range_requests(requests, capability_id, request_identity, recent_days)
        return tuple(requests)
    per_code = {
        "stocks.factors.adj": lambda code: {"code": code, "start_date": start_date, "end_date": end_date, "base_date": ""},
        "stocks.factors.technical": lambda code: {"code": code, "trade_date": "", "start_date": start_date, "end_date": end_date, "adjust": "none"},
        "stocks.indicators.money_flow": lambda code: {"code": code, "trade_date": "", "start_date": start_date, "end_date": end_date, "view": ""},
        "stocks.indicators.premarket": lambda code: {"code": code, "trade_date": "", "start_date": start_date, "end_date": end_date},
        "stocks.indicators.chip_distribution": lambda code: {"code": code, "trade_date": "", "start_date": start_date, "end_date": end_date},
        "stocks.indicators.chip_performance": lambda code: {"code": code, "trade_date": "", "start_date": start_date, "end_date": end_date},
        "stocks.indicators.ah_comparisons": lambda code: {"code": code, "trade_date": "", "start_date": start_date, "end_date": end_date, "limit": 10000, "offset": 0},
        "stocks.signals.hl": lambda code: {"code": code, "trade_date": "", "start_date": start_date, "end_date": end_date},
        "stocks.signals.nine_turn": lambda code: {"code": code, "freq": "D", "trade_date": "", "start_date": start_date, "end_date": end_date},
    }
    builder = per_code.get(capability_id)
    if builder is None:
        return ()
    requests: list[CaptureRequest] = []
    for code in codes:
        request_identity = builder(code)
        if recent_days == ():
            requests.append(CaptureRequest(capability_id, request_identity))
            continue
        _append_missing_range_requests(requests, capability_id, request_identity, recent_days)
    return tuple(requests)


def _concept_member_history_requests(policy: CapturePolicy, capability_id: str, now: datetime) -> tuple[CaptureRequest, ...]:
    trading_days = _recent_trading_days(policy.window_count, now)
    if trading_days == ():
        return ()
    start_date, end_date = trading_days[0], trading_days[-1]
    return tuple(
        CaptureRequest(capability_id, {"concept_id": concept_id, "start_date": start_date, "end_date": end_date, "market_scope": CONCEPT_MEMBERSHIP_CAPTURE_SCOPE})
        for concept_id in _scoped_concept_ids(start_date, end_date)
    )


def _concept_money_flow_requests(policy: CapturePolicy, capability_id: str, now: datetime) -> tuple[CaptureRequest, ...]:
    return tuple(
        CaptureRequest(capability_id, {"trade_date": day, "scope": "concept", "market_scope": CONCEPT_VALUE_MARKET_SCOPE})
        for day in _recent_concept_trading_days(policy.window_count, now)
    )


def _report_period_requests(policy: CapturePolicy, capability_id: str, now: datetime) -> tuple[CaptureRequest, ...]:
    trading_days = _recent_trading_days(1, now)
    codes = _active_stock_codes(trading_days[-1]) if trading_days != () else ()
    periods = _recent_report_periods(policy.window_count, now)
    if codes == () or periods == ():
        return ()
    window_start = periods[-1]
    window_end = periods[0]
    if capability_id == "stocks.finance.statements":
        requests: list[CaptureRequest] = []
        for batch in _chunk(codes, policy.batch_size):
            request_identity = {"codes": list(batch), "report_period": "", "start_period": window_start, "end_period": window_end, "report_type": ""}
            for report_period in _report_period_missing_periods(capability_id, request_identity, periods):
                requests.append(CaptureRequest(capability_id, {"codes": list(batch), "report_period": report_period, "start_period": "", "end_period": "", "report_type": ""}))
        return tuple(requests)
    if capability_id == "stocks.finance.indicators":
        requests: list[CaptureRequest] = []
        for batch in _chunk(codes, policy.batch_size):
            request_identity = {"code": "", "codes": ",".join(batch), "report_period": "", "start_period": window_start, "end_period": window_end}
            for report_period in _report_period_missing_periods(capability_id, request_identity, periods):
                requests.append(CaptureRequest(capability_id, {"code": "", "codes": ",".join(batch), "report_period": report_period, "start_period": "", "end_period": ""}))
        return tuple(requests)
    per_code = {
        "stocks.finance.audits": lambda code: {"code": code, "report_period": "", "start_period": window_start, "end_period": window_end},
        "stocks.finance.disclosure_dates": lambda code: {"code": code, "report_period": "", "start_period": window_start, "end_period": window_end},
        "stocks.finance.express": lambda code: {"code": code, "report_period": "", "start_period": window_start, "end_period": window_end},
        "stocks.finance.forecasts": lambda code: {"code": code, "report_period": "", "start_period": window_start, "end_period": window_end},
        "stocks.finance.main_business": lambda code: {"code": code, "report_period": "", "start_period": window_start, "end_period": window_end, "classification": ""},
        "stocks.ownership.shareholders.top10": lambda code: {"code": code, "report_period": "", "start_period": window_start, "end_period": window_end},
        "stocks.ownership.shareholders.top10_float": lambda code: {"code": code, "report_period": "", "start_period": window_start, "end_period": window_end},
    }
    builder = per_code.get(capability_id)
    if builder is None:
        return ()
    requests: list[CaptureRequest] = []
    for code in codes:
        request_identity = builder(code)
        for report_period in _report_period_missing_periods(capability_id, request_identity, periods):
            requests.append(CaptureRequest(capability_id, {**request_identity, "report_period": report_period, "start_period": "", "end_period": ""}))
    return tuple(requests)


def _corporate_action_requests(policy: CapturePolicy, capability_id: str, now: datetime) -> tuple[CaptureRequest, ...]:
    recent_days = _recent_calendar_days(policy.window_count, now)
    if recent_days == ():
        return ()
    start_date, end_date = recent_days[0], recent_days[-1]
    trading_days = _recent_trading_days(1, now)
    codes = _active_stock_codes(trading_days[-1]) if trading_days != () else ()
    builders = {
        "stocks.corporate_actions.dividends": lambda code: {"code": code, "start_date": start_date, "end_date": end_date},
        "stocks.corporate_actions.repurchases": lambda code: {"code": code, "start_date": start_date, "end_date": end_date},
        "stocks.corporate_actions.rights_issues": lambda code: {"code": code, "start_date": start_date, "end_date": end_date},
        "stocks.corporate_actions.share_changes": lambda code: {"code": code, "trade_date": "", "start_date": start_date, "end_date": end_date},
        "stocks.corporate_actions.unlock_schedules": lambda code: {"code": code, "unlock_date": "", "start_date": start_date, "end_date": end_date},
    }
    builder = builders.get(capability_id)
    if builder is None:
        return ()
    requests: list[CaptureRequest] = []
    for code in codes:
        request_identity = builder(code)
        _append_missing_range_requests(requests, capability_id, request_identity, recent_days)
    return tuple(requests)


def _ownership_trading_day_requests(policy: CapturePolicy, capability_id: str, now: datetime) -> tuple[CaptureRequest, ...]:
    recent_trading_days = _recent_trading_days(policy.window_count, now)
    recent_calendar_days = _recent_calendar_days(policy.window_count, now)
    start_date, end_date = _date_window(policy, now)
    trading_days = _recent_trading_days(1, now)
    codes = _active_stock_codes(trading_days[-1]) if trading_days != () else ()
    range_builders = {
        "stocks.ownership.ccass_holdings": lambda code: {"code": code, "trade_date": "", "start_date": start_date, "end_date": end_date},
        "stocks.ownership.ccass_holding_details": lambda code: {"code": code, "trade_date": "", "start_date": start_date, "end_date": end_date},
        "stocks.ownership.hk_connect_holdings": lambda code: {"code": code, "trade_date": "", "start_date": start_date, "end_date": end_date},
        "stocks.ownership.pledges.stats": lambda code: {"code": code, "trade_date": "", "start_date": start_date, "end_date": end_date},
        "stocks.ownership.shareholders.count": lambda code: {"code": code, "trade_date": "", "start_date": start_date, "end_date": end_date},
        "stocks.ownership.shareholders.changes": lambda code: {"code": code, "trade_date": "", "start_date": start_date, "end_date": end_date},
    }
    if capability_id in range_builders:
        if recent_trading_days == ():
            return ()
        requests: list[CaptureRequest] = []
        builder = range_builders[capability_id]
        for code in codes:
            request_identity = builder(code)
            _append_missing_range_requests(requests, capability_id, request_identity, recent_trading_days)
        return tuple(requests)
    if capability_id == "stocks.ownership.pledges.details":
        if recent_calendar_days == ():
            return ()
        requests: list[CaptureRequest] = []
        for code in codes:
            request_identity = {"code": code, "start_date": recent_calendar_days[0], "end_date": recent_calendar_days[-1], "status": ""}
            _append_missing_range_requests(requests, capability_id, request_identity, recent_calendar_days)
        return tuple(requests)
    return ()


def _research_date_requests(policy: CapturePolicy, capability_id: str, now: datetime) -> tuple[CaptureRequest, ...]:
    recent_days = _recent_calendar_days(policy.window_count, now)
    if recent_days == ():
        return ()
    start_date, end_date = recent_days[0], recent_days[-1]
    if capability_id == RESEARCH_REPORTS_CAPABILITY:
        ranges = ((end_date, end_date),) if start_date == end_date else ((end_date, end_date), (start_date, end_date))
        return _missing_ranking_samples(capability_id, tuple({"start_date": first, "end_date": last} for first, last in ranges))
    trading_days = _recent_trading_days(1, now)
    codes = _active_stock_codes(trading_days[-1]) if trading_days != () else ()
    builders = {
        "stocks.research.reports": lambda code: {"code": code, "report_date": "", "start_date": start_date, "end_date": end_date},
        "stocks.research.surveys": lambda code: {"code": code, "survey_date": "", "start_date": start_date, "end_date": end_date},
    }
    builder = builders.get(capability_id)
    if builder is None:
        return ()
    requests: list[CaptureRequest] = []
    for code in codes:
        request_identity = builder(code)
        _append_missing_range_requests(requests, capability_id, request_identity, recent_days)
    return tuple(requests)


def _research_month_requests(policy: CapturePolicy, capability_id: str, now: datetime) -> tuple[CaptureRequest, ...]:
    if capability_id != BROKER_PICKS_CAPABILITY:
        return ()
    return _missing_ranking_samples(capability_id, tuple({"trade_month": month} for month in _recent_months(policy.window_count, now)))


def _missing_ranking_samples(capability_id: str, selections: tuple[dict[str, object], ...]) -> tuple[CaptureRequest, ...]:
    store = get_postgres_cache_store()
    identities = (ranking_request_identity(capability_id, {**selection, "limit": RANKING_CAPTURE_LIMIT}) for selection in selections)
    return tuple(CaptureRequest(capability_id, identity) for identity in identities if not store.read(capability_id, identity).hit)


def _stock_reference_requests(policy: CapturePolicy, capability_id: str, now: datetime) -> tuple[CaptureRequest, ...]:
    if capability_id == CONNECT_TARGETS:
        identity = connect_request_identity(capability_id, {}, today=now.date())
        if not get_postgres_cache_store().read(capability_id, identity).hit:
            return (CaptureRequest(capability_id, {**identity, "effective_date": ""}),)
    return ()


def _news_event_requests(policy: CapturePolicy, capability_id: str, now: datetime) -> tuple[CaptureRequest, ...]:
    if capability_id != NEWS_CAPABILITY:
        return ()
    store = get_postgres_cache_store()
    candidates = (
        news_request_identity({"trade_date": day, "limit": 10000, "include_sources": True})
        for day in _recent_calendar_days(policy.window_count, now)
    )
    return tuple(
        CaptureRequest(capability_id, identity) for identity in candidates if not store.read(capability_id, identity).hit
    )


def build_capture_requests(policy: CapturePolicy, now: datetime) -> tuple[CaptureRequest, ...]:
    if policy.capability_id in _PAUSED_CAPTURE_REASONS:
        return ()
    if policy.capability_id == "futures.quotes.main_continuous.1m":
        return (CaptureRequest(policy.capability_id, {"overlap_days": max(1, policy.window_count)}),)
    if policy.scope_profile == PROFILE_ACTIVE_STOCKS_RECENT_TRADING_DAYS and policy.capability_id in {"stocks.quotes.daily", "stocks.quotes.intraday"}:
        return _active_stock_requests(policy, policy.capability_id, now)
    if policy.scope_profile == PROFILE_ACTIVE_STOCKS_RECENT_TRADING_DAYS:
        return _stock_trading_day_requests(policy, policy.capability_id, now)
    if policy.scope_profile == PROFILE_INDEXES_RECENT_TRADING_DAYS and policy.capability_id == "indexes.quotes.daily":
        return _index_quote_requests(policy, policy.capability_id, now)
    if policy.scope_profile == PROFILE_DAILY_SNAPSHOT_RECENT_TRADING_DAYS and policy.capability_id == "stocks.quotes.daily_snapshot":
        return _daily_snapshot_requests(policy, policy.capability_id, now)
    if policy.scope_profile == PROFILE_TRADING_CALENDAR_YEAR_WINDOW and policy.capability_id == "markets.calendar.trading":
        return _trading_calendar_requests(policy, policy.capability_id, now)
    if policy.scope_profile == PROFILE_CONCEPTS_RECENT_TRADING_DAYS and policy.capability_id == "concepts.quotes.daily":
        return _concept_quote_requests(policy, policy.capability_id, now)
    if policy.scope_profile == PROFILE_BOARDS_RECENT_TRADING_DAYS and policy.capability_id == "boards.quotes.daily":
        return _board_quote_requests(policy, policy.capability_id, now)
    if policy.scope_profile == PROFILE_INDEXES_RECENT_TRADING_DAYS and policy.capability_id == "indexes.members":
        return _index_member_requests(policy, policy.capability_id, now)
    if policy.scope_profile == PROFILE_CONCEPTS_RECENT_TRADING_DAYS and policy.capability_id == "concepts.members":
        return _concept_member_requests(policy, policy.capability_id, now)
    if policy.scope_profile == PROFILE_CONCEPTS_RECENT_TRADING_DAYS and policy.capability_id == "concepts.members.history":
        return _concept_member_history_requests(policy, policy.capability_id, now)
    if policy.scope_profile == PROFILE_CONCEPTS_RECENT_TRADING_DAYS and policy.capability_id == "concepts.indicators.money_flow":
        return _concept_money_flow_requests(policy, policy.capability_id, now)
    if policy.scope_profile == PROFILE_CATALOG_SNAPSHOT:
        return _catalog_snapshot_requests(policy, policy.capability_id, now)
    if policy.scope_profile == PROFILE_SINGLE_ENTITY_SNAPSHOT:
        return _single_entity_snapshot_requests(policy, policy.capability_id, now)
    if policy.scope_profile == PROFILE_MARKET_RECENT_TRADING_DAYS:
        return _market_recent_trading_day_requests(policy, policy.capability_id, now)
    if policy.scope_profile == PROFILE_ACTIVE_STOCKS_RECENT_REPORT_PERIODS:
        return _report_period_requests(policy, policy.capability_id, now)
    if policy.scope_profile == PROFILE_CORPORATE_ACTIONS_RECENT_ANNOUNCEMENTS:
        return _corporate_action_requests(policy, policy.capability_id, now)
    if policy.scope_profile == PROFILE_OWNERSHIP_RECENT_TRADING_DAYS:
        return _ownership_trading_day_requests(policy, policy.capability_id, now)
    if policy.scope_profile == PROFILE_RESEARCH_RECENT_DATES:
        return _research_date_requests(policy, policy.capability_id, now)
    if policy.scope_profile == PROFILE_RESEARCH_RECENT_MONTHS:
        return _research_month_requests(policy, policy.capability_id, now)
    if policy.scope_profile == PROFILE_STOCK_REFERENCE_SNAPSHOT:
        return _stock_reference_requests(policy, policy.capability_id, now)
    if policy.scope_profile == PROFILE_NEWS_EVENT_UPDATE:
        return _news_event_requests(policy, policy.capability_id, now)
    return ()


def _scheduled_time(policy: CapturePolicy, now: datetime) -> datetime | None:
    local_now = now.astimezone(ZoneInfo(policy.timezone)) if now.tzinfo is not None else now.replace(tzinfo=ZoneInfo(policy.timezone))
    local_date = local_now.date()
    timezone = ZoneInfo(policy.timezone)

    def occurrence(year: int, month: int, day: int) -> datetime:
        return datetime.combine(date(year, month, day), policy.run_time, timezone)

    if policy.cadence == CADENCE_DAILY:
        scheduled = occurrence(local_date.year, local_date.month, local_date.day)
        if scheduled > local_now:
            previous_day = local_date - timedelta(days=1)
            scheduled = occurrence(previous_day.year, previous_day.month, previous_day.day)
    elif policy.cadence == CADENCE_WEEKLY:
        expected_weekday = 6 if policy.weekday is None else policy.weekday
        scheduled_day = local_date - timedelta(days=(local_date.weekday() - expected_weekday) % 7)
        scheduled = occurrence(scheduled_day.year, scheduled_day.month, scheduled_day.day)
        if scheduled > local_now:
            scheduled_day -= timedelta(days=7)
            scheduled = occurrence(scheduled_day.year, scheduled_day.month, scheduled_day.day)
    elif policy.cadence == CADENCE_MONTHLY:
        expected_day = monthrange(local_date.year, local_date.month)[1] if policy.month_day is None else min(policy.month_day, monthrange(local_date.year, local_date.month)[1])
        scheduled = occurrence(local_date.year, local_date.month, expected_day)
        if scheduled > local_now:
            previous_year = local_date.year if local_date.month > 1 else local_date.year - 1
            previous_month = local_date.month - 1 if local_date.month > 1 else 12
            previous_day = monthrange(previous_year, previous_month)[1] if policy.month_day is None else min(policy.month_day, monthrange(previous_year, previous_month)[1])
            scheduled = occurrence(previous_year, previous_month, previous_day)
    elif policy.cadence == CADENCE_YEARLY:
        expected_month = 12 if policy.month is None else policy.month
        expected_day = monthrange(local_date.year, expected_month)[1] if policy.month_day is None else min(policy.month_day, monthrange(local_date.year, expected_month)[1])
        scheduled = occurrence(local_date.year, expected_month, expected_day)
        if scheduled > local_now:
            previous_year = local_date.year - 1
            previous_day = monthrange(previous_year, expected_month)[1] if policy.month_day is None else min(policy.month_day, monthrange(previous_year, expected_month)[1])
            scheduled = occurrence(previous_year, expected_month, previous_day)
    else:
        scheduled = occurrence(local_date.year, local_date.month, local_date.day)
        if scheduled > local_now:
            previous_day = local_date - timedelta(days=1)
            scheduled = occurrence(previous_day.year, previous_day.month, previous_day.day)
    return scheduled.replace(tzinfo=None)


def is_capture_due(policy: CapturePolicy, runs: CaptureRunRepository, now: datetime) -> bool:
    if not policy.enabled or policy.capability_id in _PAUSED_CAPTURE_REASONS:
        return False
    planned_time = _scheduled_time(policy, now)
    if planned_time is None:
        return False
    previous = runs.latest_for_planned_time(policy.capability_id, planned_time)
    if previous is not None and previous.detail_json.get("mode") == "scheduled":
        # A planned time owns an immutable manifest. Leave legacy slots untouched.
        # Start A-only scheduling at the next occurrence, never by relabeling a run.
        prior_scope = previous.detail_json.get("market_scope")
        if policy.capability_id in CONCEPT_MEMBERSHIP_CAPTURE_CAPABILITIES and prior_scope == "shsz-v1":
            return False
        if policy.capability_id in CONCEPT_VALUE_CAPTURE_CAPABILITIES and prior_scope == "SHSE,SZSE/derived_core-daily-v1":
            return False
    if policy.capability_id in SCOPED_MARKET_EVENT_KEYS and previous is not None:
        if previous.detail_json.get("market_scope") != STOCK_FINANCIAL_MARKET_SCOPE:
            return True
        if policy.capability_id == HOT_MONEY_DETAILS_CAPABILITY and previous.detail_json.get("sample_scope") != HOT_MONEY_SAMPLE_SCOPE:
            return True
        if policy.capability_id == OPEN_AUCTIONS_CAPABILITY and previous.detail_json.get("sample_scope") != OPEN_AUCTION_SAMPLE_SCOPE:
            return True
    if policy.capability_id == MARKET_CAPITAL_FLOW_CAPABILITY and previous is not None:
        if previous.detail_json.get("market_capital_flow_scope") != MARKET_CAPITAL_FLOW_SCOPE:
            return True
    if policy.capability_id in RANKING_HANDLERS and previous is not None:
        if previous.detail_json.get("research_ranking_scope") != RANKING_SAMPLE_SCOPE:
            return True
    if policy.capability_id in CONNECT_HANDLERS and previous is not None:
        if previous.detail_json.get("connect_sample_scope") != CONNECT_SAMPLE_SCOPE:
            return True
    if policy.capability_id == NEWS_CAPABILITY and previous is not None:
        if previous.detail_json.get("news_stock_binding_scope") != NEWS_CACHE_SCOPE:
            return True
    if previous is not None and policy.capability_id in CONCEPT_MEMBERSHIP_CAPTURE_CAPABILITIES:
        _require_concept_membership_run_scope(previous)
    if previous is not None and policy.capability_id in CONCEPT_VALUE_CAPTURE_CAPABILITIES:
        if _needs_concept_money_capture_revalidation(previous):
            return True
        _require_concept_value_run_scope(previous)
        if policy.capability_id == "concepts.quotes.daily" and previous.status == CAPTURE_SUCCESS:
            return not _has_scheduled_concept_quote_coverage(previous)
    return previous is None or previous.status in {CAPTURE_PARTIAL, CAPTURE_FAILED, CAPTURE_SKIPPED}


CAPTURE_DUE_PRIORITY: dict[str, int] = {
    "stocks.quotes.daily_snapshot": 1,
    "stocks.quotes.daily": 2,
    "boards.quotes.daily": 3,
    "concepts.members.history": 3,
    "concepts.members": 4,
    "concepts.quotes.daily": 5,
    "indexes.quotes.daily": 6,
    "markets.calendar.trading": 7,
    "futures.quotes.main_continuous.1m": 1000,
    "stocks.quotes.intraday": 1001,
}


def _due_policy_sort_key(policy: CapturePolicy) -> tuple[int, str]:
    return (CAPTURE_DUE_PRIORITY.get(policy.capability_id, 100), policy.capability_id)


def _current_datetime() -> datetime:
    return datetime.now().astimezone()


def _policy_local_now(policy: CapturePolicy, now: datetime) -> datetime:
    if now.tzinfo is None:
        now = now.replace(tzinfo=ZoneInfo(policy.timezone))
    return now.astimezone(ZoneInfo(policy.timezone))


_SCOPED_MARKET_EVENT_CAPTURE_METHODS = {
    BLOCK_TRADES_CAPABILITY: "get_block_trades_with_report",
    DRAGON_TIGER_CAPABILITY: "get_dragon_tiger_with_report",
    DRAGON_TIGER_INSTITUTIONS_CAPABILITY: "get_dragon_tiger_institutions_with_report",
    HOT_MONEY_DETAILS_CAPABILITY: "get_hot_money_details_with_report",
}


RUNTIME_METHODS: dict[str, tuple[str, str]] = {
    # The public facade is a strict local read.  Capture alone is allowed to
    # invoke the provider and publish a new immutable catalog snapshot.
    "futures.contracts.catalog": ("futures", "capture_contract_catalog"),
    "futures.contracts.main_mapping": ("futures", "get_main_contract_mappings"),
    "concepts.catalog": ("concepts", "get_catalog"),
    "concepts.profile": ("concepts", "get_profile"),
    "concepts.reference.categories": ("concepts", "get_categories"),
    "indexes.catalog": ("indexes", "get_catalog"),
    "indexes.profile": ("indexes", "get_profile"),
    "markets.connect.capital_flow": ("markets", "get_connect_capital_flow"),
    "markets.connect.quotas": ("markets", "get_connect_quotas"),
    "markets.participants.hot_money": ("markets", "get_hot_money"),
    "stocks.catalog": ("stocks", "get_catalog"),
    "stocks.catalog.archive": ("stocks", "get_archive"),
    "stocks.corporate_actions.dividends": ("stocks", "get_dividends"),
    "stocks.corporate_actions.repurchases": ("stocks", "get_repurchases"),
    "stocks.corporate_actions.rights_issues": ("stocks", "get_rights_issues"),
    "stocks.corporate_actions.share_changes": ("stocks", "get_share_changes"),
    "stocks.corporate_actions.unlock_schedules": ("stocks", "get_unlock_schedules"),
    "stocks.factors.adj": ("stocks", "get_adj_factors"),
    "stocks.factors.technical": ("stocks", "get_technical_factors"),
    "stocks.finance.audits": ("stocks", "get_audits"),
    "stocks.finance.disclosure_dates": ("stocks", "get_disclosure_dates"),
    "stocks.finance.express": ("stocks", "get_express"),
    "stocks.finance.forecasts": ("stocks", "get_forecasts"),
    "stocks.finance.indicators": ("stocks", "get_finance_indicators"),
    "stocks.finance.main_business": ("stocks", "get_main_business"),
    "stocks.finance.statements": ("stocks", "get_financial_statements"),
    "stocks.indicators.ah_comparisons": ("stocks", "get_ah_comparisons"),
    "stocks.indicators.chip_distribution": ("stocks", "get_chip_distribution"),
    "stocks.indicators.chip_performance": ("stocks", "get_chip_performance"),
    "stocks.indicators.daily_basic": ("stocks", "get_daily_basic"),
    "stocks.indicators.daily_market_value": ("stocks", "get_daily_market_value"),
    "stocks.indicators.daily_valuation": ("stocks", "get_daily_valuation"),
    "stocks.indicators.money_flow": ("stocks", "get_money_flow"),
    "stocks.indicators.money_flow.batch": ("stocks", "get_money_flow_batch"),
    "stocks.indicators.premarket": ("stocks", "get_premarket"),
    "stocks.indicators.risk_flags": ("stocks", "get_risk_flags"),
    "stocks.ownership.ccass_holding_details": ("stocks", "get_ccass_holding_details"),
    "stocks.ownership.ccass_holdings": ("stocks", "get_ccass_holdings"),
    "stocks.ownership.hk_connect_holdings": ("stocks", "get_hk_connect_holdings"),
    "stocks.ownership.pledges.details": ("stocks", "get_pledge_details"),
    "stocks.ownership.pledges.stats": ("stocks", "get_pledge_stats"),
    "stocks.ownership.shareholders.changes": ("stocks", "get_shareholder_changes"),
    "stocks.ownership.shareholders.count": ("stocks", "get_shareholder_count"),
    "stocks.ownership.shareholders.top10": ("stocks", "get_shareholder_top10"),
    "stocks.ownership.shareholders.top10_float": ("stocks", "get_shareholder_top10_float"),
    "stocks.profile.basic": ("stocks", "get_basic"),
    "stocks.profile.company": ("stocks", "get_profile"),
    "stocks.profile.management_rewards": ("stocks", "get_management_rewards"),
    "stocks.profile.managers": ("stocks", "get_managers"),
    "stocks.profile.name_history": ("stocks", "get_name_history"),
    "stocks.quotes.auctions": ("stocks", "get_auctions"),
    "stocks.research.reports": ("stocks", "get_research_reports"),
    "stocks.research.surveys": ("stocks", "get_surveys"),
    "stocks.signals.hl": ("stocks", "get_hl_signal"),
    "stocks.signals.nine_turn": ("stocks", "get_nine_turn"),
}


_INNER_STORED_OBSERVATION_CAPABILITIES = frozenset({
    "stocks.profile.managers",
    "concepts.reference.categories",
    "markets.participants.hot_money",
})


class QuoteMuxCaptureJob:
    def __init__(
        self,
        runtime: object | None = None,
        policies: CapturePolicyRepository | None = None,
        runs: CaptureRunRepository | None = None,
        locks: PostgresAdvisoryLockFactory | None = None,
        now_provider: Callable[[], datetime] | None = None,
        cache_store: object | None = None,
        gaps: CaptureGapRepository | None = None,
        back_adjusted_repair_evidence: BackAdjustedRepairEvidenceRegistry | None = None,
        dataset_version_guard: DatasetVersionGuard | None = None,
        request_plans: CaptureRequestPlanRepository | None = None,
    ) -> None:
        if runtime is None:
            from quotemux.runtime import QuoteMux

            self._runtime = QuoteMux()
        else:
            self._runtime = runtime
        self._policies = policies or CapturePolicyRepository()
        self._runs = runs or CaptureRunRepository()
        self._request_plans = request_plans or CaptureRequestPlanRepository()
        self._locks = locks or PostgresAdvisoryLockFactory()
        self._now_provider = now_provider or _current_datetime
        self._cache_store = cache_store or get_postgres_cache_store()
        self._gaps = gaps or CaptureGapRepository()
        self._back_adjusted_repair_evidence = back_adjusted_repair_evidence
        self._dataset_version_guard = dataset_version_guard

    def list_policies(self) -> tuple[dict[str, object], ...]:
        return tuple(self._policy_to_dict(policy) for policy in self._policies.list())

    def get_policy(self, capability_id: str) -> dict[str, object]:
        root_capability_id = get_capability_config_root(capability_id)
        policy = self._get_policy(root_capability_id)
        return self._policy_to_dict(policy)

    def update_policy(self, update: CapturePolicyUpdate) -> dict[str, object]:
        current = self._get_policy(update.capability_id)
        policy = CapturePolicy(
            capability_id=current.capability_id,
            enabled=update.enabled,
            cadence=update.cadence,
            run_time=update.run_time,
            timezone=update.timezone,
            weekday=update.weekday,
            month=update.month,
            month_day=update.month_day,
            scope_profile=update.scope_profile,
            window_count=update.window_count,
            batch_size=update.batch_size,
            notes=update.notes,
        )
        _validate_capture_policy(policy)
        if not self._policies.update(policy):
            raise RuntimeError(f"capture 策略更新失败: {update.capability_id}")
        return self._policy_to_dict(policy)

    def list_runs(self, capability_id: str = "", status: str = "", limit: int = 100) -> tuple[dict[str, object], ...]:
        return tuple(self._run_to_dict(run) for run in self._runs.list(capability_id, status, limit))

    def get_due_concept_quote_run(self, run_id: int, due_owner: str) -> dict[str, object] | None:
        _validate_due_capture_owner(due_owner)
        if type(run_id) is not int or not 0 < run_id < 2**63:
            raise ValueError("invalid scheduled capture run id")
        run = self._runs.get_by_id(run_id, initialize_schema=False)
        if (
            run is None or run.id != run_id or run.capability_id != "concepts.quotes.daily"
            or run.status != CAPTURE_SUCCESS
            or run.detail_json.get("due_capture_owner") != due_owner
        ):
            return None
        try:
            return self._run_to_dict(run) if _has_scheduled_concept_quote_coverage(run) else None
        except CaptureCheckpointError:
            return None

    def list_gaps(self, capability_id: str = "", status: str = "", limit: int = 500) -> tuple[dict[str, object], ...]:
        return self._gaps.list(capability_id, status, limit)

    def audit_intraday_gaps(self, window_count: int = 30) -> dict[str, object]:
        return self._gaps.audit_intraday(window_count).to_dict()

    def retry_intraday_gaps(self, window_count: int = 30) -> dict[str, object]:
        policy = self._get_policy("stocks.quotes.intraday")
        audit_before = self._gaps.audit_intraday(window_count)
        gaps_before = self._gaps.list_retryable(policy.capability_id, window_count)
        if gaps_before == ():
            return {
                "status": CAPTURE_SUCCESS,
                "audit_before": audit_before.to_dict(),
                "capture_run": {},
                "audit_after": audit_before.to_dict(),
                "resolved_trade_dates": [],
            }
        requests = _intraday_gap_requests(policy, gaps_before)
        capture_run = self._run_capture_requests(policy, requests, {"mode": "gap_only", "gap_count": len(gaps_before)})
        audit_after = self._gaps.audit_intraday(window_count)
        unresolved_after = {
            (gap.code, gap.trade_date)
            for gap in self._gaps.list_unresolved(policy.capability_id, window_count)
        }
        resolved_trade_dates = sorted({
            gap.trade_date
            for gap in gaps_before
            if (gap.code, gap.trade_date) not in unresolved_after
        })
        return {
            "status": str(capture_run["status"]),
            "audit_before": audit_before.to_dict(),
            "capture_run": capture_run,
            "audit_after": audit_after.to_dict(),
            "resolved_trade_dates": resolved_trade_dates,
        }

    def run_due_captures(self, *, due_owner: str | None = None) -> tuple[dict[str, object], ...]:
        if due_owner is not None:
            _validate_due_capture_owner(due_owner)
        now = self._now_provider()
        runs: list[dict[str, object]] = []
        due_policies: list[tuple[CapturePolicy, datetime]] = []
        for policy in self._policies.list():
            if policy.capability_id in _PAUSED_CAPTURE_REASONS:
                continue
            planned_time = _scheduled_time(policy, now)
            try:
                due = planned_time is not None and is_capture_due(policy, self._runs, now)
            except CaptureCheckpointError as exc:
                runs.append({"capability_id": policy.capability_id, "status": CAPTURE_FAILED, "error": str(exc), "error_type": type(exc).__name__})
                continue
            if not due:
                continue
            due_policies.append((policy, planned_time))
        for policy, planned_time in sorted(due_policies, key=lambda item: _due_policy_sort_key(item[0])):
            try:
                if due_owner is not None and policy.capability_id == "concepts.quotes.daily":
                    runs.append(self.run_capture(policy.capability_id, planned_time, due_owner=due_owner))
                else:
                    runs.append(self.run_capture(policy.capability_id, planned_time))
            except BaseException as exc:
                runs.append({"capability_id": policy.capability_id, "status": "failed", "error": str(exc), "error_type": type(exc).__name__})
        return tuple(runs)

    def run_capture(
        self, capability_id: str, planned_time: datetime | None = None, *, due_owner: str | None = None,
    ) -> dict[str, object]:
        root_capability_id = get_capability_config_root(capability_id)
        _validate_capture_scope(root_capability_id, {})
        detail = {"mode": "scheduled"}
        if due_owner is not None:
            _validate_due_capture_owner(due_owner)
            if root_capability_id != "concepts.quotes.daily" or planned_time is None:
                raise ValueError("capture owner is only supported for scheduled concept daily quotes")
            detail["due_capture_owner"] = due_owner
        policy = self._get_policy(root_capability_id)
        actual_planned_time = planned_time or self._now_provider().replace(tzinfo=None)
        skipped = self._precheck_skip(policy, actual_planned_time)
        if skipped is not None:
            return self._run_to_dict(skipped)
        lock = self._locks.create(root_capability_id)
        if not lock.acquire():
            run = self._create_finished_run(policy, actual_planned_time, CAPTURE_SKIPPED, 0, 0, "", {"reason": "advisory_lock_busy"})
            return self._run_to_dict(run)
        return self._run_capture_requests(policy, None, detail, actual_planned_time, lock)

    def resume_capture_checkpoint(self, capability_id: str, source_run_id: int) -> dict[str, object]:
        root_capability_id = get_capability_config_root(capability_id)
        if root_capability_id != "concepts.members":
            raise CaptureCheckpointError("checkpoint resume is only supported for concepts.members")
        lock = self._locks.create(root_capability_id)
        if not lock.acquire():
            raise CaptureCheckpointError("capture checkpoint capability lock is busy")
        handed_off = False
        try:
            source_run = self._runs.get_by_id(source_run_id)
            if source_run is None or source_run.capability_id != root_capability_id:
                raise CaptureCheckpointError("source run does not exist for this capability")
            _require_concept_membership_run_scope(source_run)
            if source_run.status != CAPTURE_PARTIAL or source_run.detail_json.get("mode") != "scheduled":
                raise CaptureCheckpointError("source run is not a scheduled partial checkpoint")
            latest = self._runs.latest_for_planned_time(root_capability_id, source_run.planned_time)
            if latest is None or latest.id != source_run.id or latest.status != CAPTURE_PARTIAL:
                raise CaptureCheckpointError("source run is not the latest partial checkpoint")
            policy = self._get_policy(root_capability_id)
            cache_policy = self._cache_store.get_policy(root_capability_id)
            if not policy.enabled:
                raise CaptureCheckpointError("capture policy is disabled")
            if cache_policy is None or not cache_policy.write_enabled:
                raise CaptureCheckpointError("capture cache writes are disabled")
            if policy.window_count < 1 or policy.batch_size < 1:
                raise CaptureCheckpointError("capture checkpoint policy has an empty window")
            plan = self._request_plans.get(root_capability_id, source_run.planned_time)
            if plan is None:
                raise CaptureCheckpointError("source run has no immutable request manifest")
            if source_run.detail_json.get("request_manifest_sha256") != plan.manifest_sha256:
                raise CaptureCheckpointError("source run request manifest hash does not match")
            requests = _requests_from_manifest(root_capability_id, source_run.planned_time, plan.manifest, plan.manifest_sha256)
            manifest_request_limit = plan.manifest["request_limit"]
            request_total = len(requests)
            request_next = self._validate_checkpoint_chain(source_run, plan, request_total, manifest_request_limit)
            next_index = min(request_total, request_next + manifest_request_limit)
            window = requests[request_next:next_index]
            if len(window) != next_index - request_next:
                raise CaptureCheckpointError("request manifest next window is incomplete")
            run_detail = {
                "mode": "scheduled",
                "source_run_id": source_run.id,
                "resume_source_run_id": source_run.id,
                "request_manifest_sha256": plan.manifest_sha256,
                "request_total": request_total,
                "request_start_index": request_next,
                "request_next_index": next_index,
                "request_limit": manifest_request_limit,
                "checkpoint_source_run_id": source_run.id,
                "checkpoint_window": True,
            }
            handed_off = True
            return self._run_capture_requests(policy, window, run_detail, source_run.planned_time, lock)
        finally:
            if not handed_off:
                lock.release()

    def _validate_checkpoint_chain(
        self,
        source_run: CaptureRun,
        plan: CaptureRequestPlan,
        request_total: int,
        request_limit: int,
    ) -> int:
        run = source_run
        expected_end = None
        source_end = None
        while True:
            _require_concept_membership_run_scope(run)
            detail = run.detail_json
            start = detail.get("request_start_index")
            end = detail.get("request_next_index")
            if (
                run.capability_id != plan.capability_id
                or run.planned_time != plan.planned_time
                or run.status != CAPTURE_PARTIAL
                or not _has_terminal_checkpoint_result(run)
                or detail.get("mode") != "scheduled"
                or detail.get("request_manifest_sha256") != plan.manifest_sha256
                or any(type(value) is not int for value in (
                    start, end, detail.get("request_total"), detail.get("request_limit"),
                    detail.get("completed_request_count"),
                ))
                or not 0 <= start < end < request_total
                or end != min(request_total, start + request_limit)
                or detail["request_total"] != request_total
                or detail["request_limit"] != request_limit
                or detail["completed_request_count"] != end - start
                or detail.get("failed_batches") != []
                or (expected_end is not None and end != expected_end)
            ):
                raise CaptureCheckpointError("checkpoint source run link or completion is not contiguous")
            batches = detail.get("partial_batches")
            if not isinstance(batches, list) or len(batches) != 1 or not _matches_pending_checkpoint(batches[0], end, request_total):
                raise CaptureCheckpointError("source run has no matching pending checkpoint")
            if source_end is None:
                source_end = end
            parent_id = detail.get("checkpoint_source_run_id")
            if start == 0:
                if parent_id is not None:
                    raise CaptureCheckpointError("initial checkpoint must not name a parent run")
                return source_end
            if type(parent_id) is not int or not 0 < parent_id < run.id:
                raise CaptureCheckpointError("checkpoint source run link is not contiguous")
            parent = self._runs.get_by_id(parent_id)
            if parent is None:
                raise CaptureCheckpointError("checkpoint source run link is not contiguous")
            run = parent
            expected_end = start

    def _require_completed_membership_checkpoint(
        self, run: CaptureRun, plan: CaptureRequestPlan, request_total: int,
    ) -> None:
        detail = run.detail_json
        start = detail.get("request_start_index")
        request_limit = plan.manifest["request_limit"]
        if (
            detail.get("request_manifest_sha256") != plan.manifest_sha256
            or detail.get("mode") != "scheduled"
            or detail.get("request_total") != request_total
            or detail.get("request_limit") != request_limit
            or type(start) is not int
            or not 0 <= start <= request_total
            or (start == request_total and request_total != 0)
            or min(start + request_limit, request_total) != request_total
            or detail.get("request_next_index") != request_total
            or detail.get("completed_request_count") != request_total - start
            or detail.get("failed_batches") != []
            or detail.get("partial_batches") != []
            or not _has_terminal_checkpoint_result(run)
        ):
            raise CaptureCheckpointError("已完成概念成分任务与当前沪深请求清单不匹配")
        parent_id = detail.get("checkpoint_source_run_id")
        if start == 0:
            if parent_id is not None:
                raise CaptureCheckpointError("已完成概念成分任务的检查点祖先不连续")
            return
        if type(parent_id) is not int or not 0 < parent_id < run.id:
            raise CaptureCheckpointError("已完成概念成分任务的检查点祖先不连续")
        parent = self._runs.get_by_id(parent_id)
        if parent is None or self._validate_checkpoint_chain(parent, plan, request_total, request_limit) != start:
            raise CaptureCheckpointError("已完成概念成分任务的检查点祖先不连续")

    @staticmethod
    def repair_fingerprint(dataset: str, scope: dict[str, object], dataset_version: str = "") -> str:
        root_capability_id = get_capability_config_root(dataset)
        canonical_scope, actual_dataset_version = _repair_scope_and_version(scope, dataset_version)
        canonical_scope = _normalize_repair_scope_for_capability(root_capability_id, canonical_scope)
        if root_capability_id == "futures.quotes.back_adjusted_continuous.1m":
            canonical_scope = QuoteMuxCaptureJob._validate_back_adjusted_repair_scope(canonical_scope)
        payload_data = {"dataset": root_capability_id, "dataset_version": actual_dataset_version, "scope": canonical_scope}
        if root_capability_id == "stocks.quotes.intraday":
            # Old successful repairs could count unwritten input as fact coverage.
            payload_data["write_receipt"] = "stock_1m_code_day_v1"
        if root_capability_id == "indexes.quotes.daily":
            # The former receipt did not verify every requested code and session.
            payload_data["write_receipt"] = "index_1d_code_day_v1"
        if root_capability_id == "concepts.members":
            payload_data["write_receipt"] = CONCEPT_MEMBER_REPAIR_RECEIPT_VERSION
            if "source_manifest_sha256" in canonical_scope:
                payload_data["source_manifest_format"] = canonical_scope.get(
                    "source_manifest_format", MEMBER_SOURCE_MANIFEST_FORMAT,
                )
        if root_capability_id == "concepts.quotes.daily":
            payload_data["write_receipt"] = CONCEPT_QUOTE_REPAIR_RECEIPT_VERSION
        if root_capability_id == NEWS_CAPABILITY:
            payload_data["write_receipt"] = NEWS_CACHE_SCOPE
        if _requires_concept_money_review(root_capability_id, canonical_scope):
            payload_data["finance_review_revision"] = CONCEPT_MONEY_FLOW_FINANCE_REVIEW_REVISION
        payload = json.dumps(
            payload_data,
            ensure_ascii=False,
            sort_keys=True,
            separators=(",", ":"),
        )
        return hashlib.sha256(payload.encode("utf-8")).hexdigest()

    def run_repair(
        self,
        dataset: str,
        scope: dict[str, object],
        dataset_version: str = "",
        locked_precondition: Callable[[], None] | None = None,
        *,
        member_source_bundle: str | Path | None = None,
    ) -> dict[str, object]:
        """Run one explicit, idempotent repair through the existing capture executor."""
        root_capability_id = get_capability_config_root(dataset)
        _validate_capture_scope(root_capability_id, scope)
        policy = self._get_policy(root_capability_id)
        supplied_scope, actual_dataset_version = _repair_scope_and_version(scope, dataset_version)
        canonical_scope = _normalize_repair_scope_for_capability(root_capability_id, supplied_scope)
        if root_capability_id == "futures.quotes.back_adjusted_continuous.1m":
            canonical_scope = self._validate_back_adjusted_repair_scope(canonical_scope)
        requires_finance_review = _requires_concept_money_review(root_capability_id, canonical_scope)
        verify_member_observations = root_capability_id == "concepts.members"
        verify_concept_quotes = root_capability_id == "concepts.quotes.daily"
        member_source = None
        source_pin = canonical_scope.get("source_manifest_sha256")
        if source_pin is not None or member_source_bundle is not None:
            if (
                not verify_member_observations
                or not isinstance(member_source_bundle, (str, Path))
                or not isinstance(source_pin, str)
            ):
                raise CaptureCheckpointError("概念成分原件补数必须同时指定本地数据包和独立审核摘要")
            member_source = load_approved_member_source(
                member_source_bundle,
                source_pin,
                str(canonical_scope["concept_id"]),
                str(canonical_scope["trade_date"]),
                str(canonical_scope.get("source_manifest_format", MEMBER_SOURCE_MANIFEST_FORMAT)),
            )
        fingerprint = self.repair_fingerprint(root_capability_id, canonical_scope, actual_dataset_version)
        planned_time = self._now_provider().replace(tzinfo=None)
        detail = {
            "mode": "repair",
            "repair_dataset": root_capability_id,
            "repair_scope": canonical_scope,
            "repair_fingerprint": fingerprint,
            "repair_dataset_version": actual_dataset_version,
        }
        lock = self._locks.create(root_capability_id)
        if not lock.acquire():
            run = self._create_finished_run(
                policy,
                planned_time,
                CAPTURE_SKIPPED,
                0,
                0,
                "",
                {**detail, "reason": "advisory_lock_busy"},
            )
            return self._run_to_dict(run)
        try:
            # Callers with an external dataset-version gate re-check only after
            # this capability's advisory lock is held.  This closes the stale
            # repair window between an API precheck and capture execution.
            if locked_precondition is not None:
                locked_precondition()
            existing = self._runs.latest_success_for_repair_fingerprint(root_capability_id, fingerprint)
            if root_capability_id == NEWS_CAPABILITY and existing is not None:
                if existing.detail_json.get("news_stock_binding_scope") != NEWS_CACHE_SCOPE:
                    existing = None
            if (
                existing is not None
                and root_capability_id in {
                    HOT_MONEY_DETAILS_CAPABILITY, OPEN_AUCTIONS_CAPABILITY, TRADING_SESSIONS_CAPABILITY,
                    MARKET_CAPITAL_FLOW_CAPABILITY, NEWS_CAPABILITY, *RANKING_HANDLERS, *CONNECT_HANDLERS,
                }
                and not self._cache_store.read(root_capability_id, canonical_scope).hit
            ):
                existing = None
            if existing is not None and (
                not requires_finance_review or _has_concept_money_review_revision(existing)
            ):
                if root_capability_id in CONCEPT_MEMBERSHIP_CAPTURE_CAPABILITIES:
                    _require_concept_membership_run_scope(existing)
                    if existing.detail_json.get("repair_scope") != canonical_scope:
                        raise CaptureCheckpointError("概念成分历史补数范围与当前沪深请求不匹配")
                    if verify_member_observations:
                        self._verify_member_repair(existing, canonical_scope, member_source)
                if root_capability_id in CONCEPT_VALUE_CAPTURE_CAPABILITIES:
                    _require_concept_value_run_scope(existing)
                    if existing.detail_json.get("repair_scope") != canonical_scope:
                        raise CaptureCheckpointError("概念指标历史补数范围与当前沪深请求不匹配")
                    if verify_concept_quotes:
                        self._verify_concept_quote_repair(existing, canonical_scope)
                if requires_finance_review:
                    self._read_complete_scoped_concept_money_flow(root_capability_id, canonical_scope)
                lock.release()
                return {**self._run_to_dict(existing), "repair_reused": True}
            skipped = self._precheck_repair_skip(policy, planned_time)
            if skipped is not None:
                lock.release()
                return {**self._run_to_dict(skipped), "repair_fingerprint": fingerprint}
        except BaseException:
            lock.release()
            raise
        try:
            request_scope = canonical_scope
            if root_capability_id == "futures.quotes.back_adjusted_continuous.1m":
                request_scope = {**canonical_scope, "_repair_dataset_version": actual_dataset_version}
            if root_capability_id == "indexes.quotes.daily":
                request_scope = {**canonical_scope, "index_codes": supplied_scope["index_codes"], "freq": "1d"}
            request = CaptureRequest(
                root_capability_id,
                request_scope,
                verify_member_observations=verify_member_observations,
                verify_concept_quotes=verify_concept_quotes,
                member_source=member_source,
                refresh_market_event=(
                    root_capability_id in SCOPED_MARKET_EVENT_KEYS
                    or root_capability_id in {TRADING_SESSIONS_CAPABILITY, MARKET_CAPITAL_FLOW_CAPABILITY, *RANKING_HANDLERS, *CONNECT_HANDLERS}
                ),
            )
            return self._run_capture_requests(
                policy,
                (request,),
                detail,
                planned_time,
                lock,
            )
        except BaseException:
            lock.release()
            raise

    def get_repair_run(self, run_id: int) -> dict[str, object]:
        run = self._runs.get_by_id(run_id)
        if run is None or run.detail_json.get("mode") != "repair":
            raise KeyError(f"未知 repair run: {run_id}")
        return self._run_to_dict(run)

    def _verify_member_repair(
        self, run: CaptureRun, scope: dict[str, object], bundle: ApprovedMemberSource | None,
    ) -> None:
        if run.status != CAPTURE_SUCCESS or not _has_terminal_checkpoint_result(run):
            raise CaptureCheckpointError("概念成分补数缺少已完成的持久终态")
        snapshot = _fact_repair_snapshot(
            run.detail_json.get("snapshot_receipts"), scope, run.row_count, run.coverage_count,
            receipt_key="member_observations", receipt_version=CONCEPT_MEMBER_REPAIR_RECEIPT_VERSION,
        )
        if bundle is not None:
            self._require_approved_member_source_snapshot(snapshot, bundle)
            try:
                self._runtime.concepts.read_approved_members(bundle)
            except (RuntimeError, ValueError, OSError, ImportError, psycopg.Error) as exc:
                raise CaptureCheckpointError("概念成分补数已审核的来源分片无法复核") from exc
        try:
            verify_concept_member_repair_receipt(
                snapshot["member_observations"], str(scope["concept_id"]), str(scope["trade_date"]),
                approved_aliases=bundle.aliases if bundle is not None else None,
            )
        except (RuntimeError, ValueError, psycopg.Error) as exc:
            raise CaptureCheckpointError("概念成分补数回执无法复核已保存的事实") from exc

    @staticmethod
    def _require_approved_member_source_snapshot(
        snapshot: dict[str, object], bundle: ApprovedMemberSource,
    ) -> None:
        receipt = cast(dict[str, object], snapshot["member_observations"])
        expected = [[market, code, None] for market, code in bundle.expected_members]
        if snapshot.get("approved_source") != bundle.receipt() or receipt.get("observations") != expected:
            raise CaptureCheckpointError("概念成分补数回执与独立审核的原件和沪深键不匹配")

    def _verify_concept_quote_repair(self, run: CaptureRun, scope: dict[str, object]) -> None:
        if run.status != CAPTURE_SUCCESS or not _has_terminal_checkpoint_result(run):
            raise CaptureCheckpointError("概念日线补数缺少已完成的持久终态")
        snapshot = _fact_repair_snapshot(
            run.detail_json.get("snapshot_receipts"), scope, run.row_count, run.coverage_count,
            receipt_key="quote_facts", receipt_version=CONCEPT_QUOTE_REPAIR_RECEIPT_VERSION,
        )
        receipt = cast(dict[str, object], snapshot["quote_facts"])
        raw_excluded = snapshot.get("excluded_concept_ids", [])
        if (
            not isinstance(raw_excluded, list)
            or any(not isinstance(value, str) for value in raw_excluded)
            or raw_excluded != sorted(set(raw_excluded))
        ):
            raise CaptureCheckpointError("概念日线补数回执的范围排除项无效")
        approved_digest = scope.get("expected_values_sha256")
        if approved_digest and receipt.get("values_sha256") != approved_digest:
            raise CaptureCheckpointError("概念日线补数回执与批准数值摘要不匹配")
        try:
            keys = verify_concept_quote_repair_receipt(receipt)
        except (RuntimeError, ValueError, psycopg.Error) as exc:
            raise CaptureCheckpointError("概念日线补数回执无法复核已保存的事实") from exc
        _require_concept_quote_repair_keys(keys, scope, tuple(raw_excluded))
        if raw_excluded:
            self._recheck_concept_quote_repair_exclusions(raw_excluded, scope)

    def _recheck_concept_quote_repair_exclusions(
        self, excluded: list[str], scope: dict[str, object],
    ) -> None:
        _, start, end = _concept_value_capture_request(scope)
        try:
            report, _ = self._runtime.concepts.scoped_daily_quote_report(
                excluded, start, end, for_repair=True,
            )
        except (RuntimeError, ValueError, psycopg.Error) as exc:
            raise CaptureCheckpointError("概念日线补数回执无法复核范围排除项") from exc
        if report.excluded_concept_ids != tuple(excluded):
            raise CaptureCheckpointError("概念日线补数回执的范围排除项已变化")

    def finalize_catalog_repair_publication(self, run_id: int, publication: dict[str, object]) -> dict[str, object]:
        run = self._runs.finalize_catalog_repair_publication(run_id, publication)
        return self._run_to_dict(run)

    def _run_capture_requests(
        self,
        policy: CapturePolicy,
        requests: Sequence[CaptureRequest] | None,
        run_detail: dict[str, object],
        planned_time: datetime | None = None,
        acquired_lock: object | None = None,
    ) -> dict[str, object]:
        actual_planned_time = planned_time or self._now_provider().replace(tzinfo=None)
        lock = acquired_lock or self._locks.create(policy.capability_id)
        if acquired_lock is None and not lock.acquire():
            run = self._create_finished_run(policy, actual_planned_time, CAPTURE_SKIPPED, 0, 0, "", {"reason": "advisory_lock_busy"})
            return self._run_to_dict(run)
        checkpoint_capture = policy.capability_id == "concepts.members" and run_detail.get("mode") == "scheduled"
        scheduled_concept_quotes = policy.capability_id == "concepts.quotes.daily" and run_detail.get("mode") == "scheduled"
        scoped_membership_capture = policy.capability_id in CONCEPT_MEMBERSHIP_CAPTURE_CAPABILITIES
        scoped_value_capture = policy.capability_id in CONCEPT_VALUE_CAPTURE_CAPABILITIES
        scheduled_membership_history = scoped_membership_capture and not checkpoint_capture and run_detail.get("mode") == "scheduled"
        if scoped_membership_capture:
            run_detail = {**run_detail, "market_scope": CONCEPT_MEMBERSHIP_CAPTURE_SCOPE}
        if scoped_value_capture:
            run_detail = {**run_detail, "market_scope": CONCEPT_VALUE_MARKET_SCOPE}
        if scheduled_concept_quotes:
            run_detail = {**run_detail, "scheduled_concept_quote_coverage_version": _SCHEDULED_CONCEPT_QUOTE_COVERAGE_VERSION}
        if policy.capability_id in SCOPED_MARKET_EVENT_KEYS:
            run_detail = {**run_detail, "market_scope": STOCK_FINANCIAL_MARKET_SCOPE}
        if policy.capability_id == HOT_MONEY_DETAILS_CAPABILITY:
            run_detail = {**run_detail, "sample_scope": HOT_MONEY_SAMPLE_SCOPE}
        if policy.capability_id == OPEN_AUCTIONS_CAPABILITY and run_detail.get("mode") == "scheduled":
            run_detail = {**run_detail, "sample_scope": OPEN_AUCTION_SAMPLE_SCOPE}
        if policy.capability_id == TRADING_SESSIONS_CAPABILITY:
            run_detail = {**run_detail, "market_scope": STOCK_FINANCIAL_MARKET_SCOPE, "session_scope": TRADING_SESSIONS_PROOF}
        if policy.capability_id == MARKET_CAPITAL_FLOW_CAPABILITY:
            run_detail = {**run_detail, "market_scope": STOCK_FINANCIAL_MARKET_SCOPE, "market_capital_flow_scope": MARKET_CAPITAL_FLOW_SCOPE}
        if policy.capability_id in RANKING_HANDLERS:
            run_detail = {**run_detail, "market_scope": STOCK_FINANCIAL_MARKET_SCOPE, "research_ranking_scope": RANKING_SAMPLE_SCOPE}
        if policy.capability_id in CONNECT_HANDLERS:
            run_detail = {**run_detail, "market_scope": CONNECT_MARKET_SCOPE, "connect_sample_scope": CONNECT_SAMPLE_SCOPE}
        if policy.capability_id == NEWS_CAPABILITY:
            run_detail = {**run_detail, "news_stock_binding_scope": NEWS_CACHE_SCOPE}
        if policy.capability_id in CONCEPT_MONEY_FLOW_CAPTURE_CAPABILITIES:
            run_detail = {
                **run_detail,
                "finance_review_revision": CONCEPT_MONEY_FLOW_FINANCE_REVIEW_REVISION,
            }
        scheduled_official_calendar = (
            policy.capability_id == "markets.calendar.trading" and run_detail.get("mode") == "scheduled" and requests is None
        )
        previous = None
        plan = None
        preserve_checkpoint = checkpoint_capture
        run: CaptureRun | None = None
        starting_detail = {"phase": "准备失败", **run_detail}
        try:
            if (checkpoint_capture or scheduled_official_calendar) and requests is None:
                previous = self._runs.latest_for_planned_time(policy.capability_id, actual_planned_time)
                if previous is not None:
                    if checkpoint_capture:
                        _require_concept_membership_run_scope(previous)
                    elif previous.status == CAPTURE_SUCCESS:
                        return self._run_to_dict(previous)
                plan = self._request_plans.get(policy.capability_id, actual_planned_time)
                if plan is None:
                    if previous is not None:
                        if scheduled_official_calendar:
                            raise CaptureCheckpointError("previous calendar capture has no immutable official request manifest")
                        raise CaptureCheckpointError("既有概念成分任务缺少沪深范围的不可变请求清单")
                    preserve_checkpoint = False
                    planning_time = (
                        actual_planned_time if scheduled_official_calendar else self._now_provider()
                    )
                    all_requests = build_capture_requests(policy, _policy_local_now(policy, planning_time))
                    manifest = _request_manifest(policy.capability_id, actual_planned_time, policy.batch_size, all_requests)
                    manifest_sha256 = _request_manifest_sha256(manifest)
                    _requests_from_manifest(policy.capability_id, actual_planned_time, manifest, manifest_sha256)
                    preserve_checkpoint = True
                    plan = self._request_plans.create_if_absent(
                        CaptureRequestPlan(policy.capability_id, actual_planned_time, manifest, manifest_sha256)
                    )
                all_requests = _requests_from_manifest(
                    policy.capability_id, actual_planned_time, plan.manifest, plan.manifest_sha256,
                )
                if previous is not None and previous.status == CAPTURE_SUCCESS:
                    self._require_completed_membership_checkpoint(previous, plan, len(all_requests))
                    return self._run_to_dict(previous)
                if scheduled_official_calendar:
                    calendar_year_requests(tuple(request.request_identity for request in all_requests))
                run_detail = {**run_detail, "request_manifest_sha256": plan.manifest_sha256}
            else:
                if scoped_value_capture and run_detail.get("mode") == "scheduled":
                    previous_value = self._runs.latest_for_planned_time(policy.capability_id, actual_planned_time)
                    if previous_value is not None and not _needs_concept_money_capture_revalidation(
                        previous_value
                    ):
                        _require_concept_value_run_scope(previous_value)
                        if previous_value.status == CAPTURE_SUCCESS:
                            if scheduled_concept_quotes:
                                if _has_scheduled_concept_quote_coverage(previous_value):
                                    return self._run_to_dict(previous_value)
                            elif previous_value.detail_json.get("mode") != "scheduled" or not _has_terminal_checkpoint_result(previous_value):
                                raise CaptureCheckpointError("已完成概念指标任务缺少当前沪深范围的确认结果")
                            else:
                                return self._run_to_dict(previous_value)
                if scheduled_membership_history:
                    previous_history = self._runs.latest_for_planned_time(policy.capability_id, actual_planned_time)
                    if previous_history is not None:
                        _require_concept_membership_run_scope(previous_history)
                        if previous_history.status == CAPTURE_SUCCESS:
                            if previous_history.detail_json.get("mode") != "scheduled" or not _has_terminal_checkpoint_result(previous_history):
                                raise CaptureCheckpointError("已完成概念成分历史任务缺少当前沪深范围的确认结果")
                            return self._run_to_dict(previous_history)
                all_requests = build_capture_requests(policy, _policy_local_now(policy, self._now_provider())) if requests is None else tuple(requests)
            _validate_capture_scope(policy.capability_id, {})
            _validate_capture_requests(all_requests)
            if run_detail.get("checkpoint_window") is True:
                actual_requests = all_requests
                checkpoint = {
                    key: run_detail[key]
                    for key in (
                        "request_total",
                        "request_start_index",
                        "request_next_index",
                        "request_limit",
                        "checkpoint_source_run_id",
                    )
                    if key in run_detail
                }
                if checkpoint.get("request_next_index", 0) - checkpoint.get("request_start_index", 0) != len(actual_requests):
                    raise CaptureCheckpointError("explicit checkpoint window length does not match its indexes")
            else:
                actual_requests, checkpoint = self._request_checkpoint_window(
                    policy,
                    actual_planned_time,
                    all_requests,
                    plan=plan,
                    previous=previous,
                )
            starting_detail = {"phase": "执行中", **run_detail, **checkpoint}
            run = self._runs.create(policy.capability_id, CAPTURE_RUNNING, actual_planned_time, starting_detail)
            update_progress = getattr(self._runs, "update_progress", None)

            def persist_progress(completed: int, row_count: int, coverage_count: int, partial_count: int, failed_count: int) -> None:
                if not callable(update_progress):
                    return
                update_progress(
                    run.id,
                    {
                        **starting_detail,
                        "completed_request_count": completed,
                        "row_count_so_far": row_count,
                        "coverage_count_so_far": coverage_count,
                        "partial_batch_count_so_far": partial_count,
                        "failed_batch_count_so_far": failed_count,
                    },
                )

            if scheduled_concept_quotes:
                result = self._execute_requests(policy, actual_requests, persist_progress, scheduled_concept_quotes=True)
            else:
                result = self._execute_requests(policy, actual_requests, persist_progress)
            if checkpoint.get("request_next_index", 0) < checkpoint.get("request_total", 0) and result.failed_batches == ():
                next_index = int(checkpoint["request_next_index"])
                result = CaptureExecutionResult(
                    result.row_count,
                    result.coverage_count,
                    (*result.partial_batches, {"checkpoint": "pending", "next_request_index": next_index, "request_total": checkpoint["request_total"]}),
                    result.failed_batches,
                    result.publication,
                    result.snapshot_receipts,
                )
            if run_detail.get("mode") == "repair":
                result = self._require_repair_write_result(result, actual_requests)
            status = self._execution_status(result)
            error_message = ""
            if status == CAPTURE_FAILED:
                error_message = "部分 batch 采集失败"
            elif status == CAPTURE_PARTIAL:
                error_message = "存在未解决数据缺口"
            detail_json = {
                "phase": "后处理",
                **run_detail,
                **checkpoint,
                "completed_request_count": (
                    len(actual_requests) if result.completed_request_count is None else result.completed_request_count
                ),
                "partial_batches": list(result.partial_batches),
                "failed_batches": list(result.failed_batches),
            }
            if status == CAPTURE_SUCCESS and result.publication is not None:
                # Evidence is from the snapshot this invocation published, never
                # re-read from the mutable current-publication pointer.
                detail_json["publication"] = result.publication
            if result.snapshot_receipts:
                detail_json["snapshot_receipts"] = list(result.snapshot_receipts)
            if result.deferred_batches:
                detail_json["deferred_batches"] = list(result.deferred_batches)
        except BaseException as exc:
            if run is None and (preserve_checkpoint or isinstance(exc, CaptureCheckpointError)):
                raise
            is_base = not isinstance(exc, Exception)
            prefix = "interrupted" if is_base else "exception"
            error_message = f"{prefix}({type(exc).__name__}): {exc}"[:1000]
            status = CAPTURE_FAILED
            result = CaptureExecutionResult(0, 0, (), ())
            detail_json = {
                **(starting_detail if checkpoint_capture else run_detail),
                "phase": "准备失败" if run is None else "后处理",
                "error": str(exc), "error_type": type(exc).__name__, "is_base_exception": is_base,
            }
            if run is None:
                run = self._runs.create(policy.capability_id, CAPTURE_RUNNING, actual_planned_time, {"phase": "准备失败", **run_detail})
            return self._finish_capture_run(
                run, status, result, error_message, detail_json, checkpoint_capture or scheduled_official_calendar,
            )
        else:
            return self._finish_capture_run(
                run, status, result, error_message, detail_json, checkpoint_capture or scheduled_official_calendar,
            )
        finally:
            lock.release()

    def _finish_capture_run(
        self,
        run: CaptureRun,
        status: str,
        result: CaptureExecutionResult,
        error_message: str,
        detail_json: dict[str, object],
        checkpoint_capture: bool,
    ) -> dict[str, object]:
        if run.capability_id in {"concepts.members", "concepts.quotes.daily"}:
            return self._run_to_dict(
                self._runs.finish_running(run, status, result.row_count, result.coverage_count, error_message, detail_json)
            )
        persisted = self._runs.finish(run.id, status, result.row_count, result.coverage_count, error_message, detail_json)
        if checkpoint_capture and not persisted:
            raise CaptureCheckpointError("capture checkpoint terminal status could not be saved")
        return self._run_to_dict(
            self._merge_finished_run(run, status, result.row_count, result.coverage_count, error_message, detail_json)
        )

    def _execute(self, policy: CapturePolicy) -> CaptureExecutionResult:
        policy_now = _policy_local_now(policy, self._now_provider())
        return self._execute_requests(
            policy, build_capture_requests(policy, policy_now), scheduled_concept_quotes=policy.capability_id == "concepts.quotes.daily",
        )

    def _request_checkpoint_window(
        self,
        policy: CapturePolicy,
        planned_time: datetime,
        requests: Sequence[CaptureRequest],
        plan: CaptureRequestPlan | None = None,
        previous: CaptureRun | None = None,
    ) -> tuple[tuple[CaptureRequest, ...], dict[str, int]]:
        """Bound long captures; minute gaps are rebuilt from facts on each retry."""
        all_requests = tuple(requests)
        if policy.capability_id == "stocks.quotes.intraday":
            selected = all_requests[:MAX_INTRADAY_CAPTURE_REQUESTS_PER_RUN]
            return selected, {
                "request_total": len(all_requests),
                "request_start_index": 0,
                "request_next_index": len(selected),
                "request_limit": MAX_INTRADAY_CAPTURE_REQUESTS_PER_RUN,
            }
        if policy.capability_id != "concepts.members":
            return all_requests, {"request_total": len(all_requests), "request_start_index": 0, "request_next_index": len(all_requests)}
        request_total = len(all_requests)
        request_limit = plan.manifest["request_limit"] if plan is not None else policy.batch_size
        start_index = 0
        parent_id = None
        if previous is not None:
            if plan is None:
                raise CaptureCheckpointError("partial capture has no immutable request manifest")
            detail = previous.detail_json
            start = detail.get("request_start_index")
            end = detail.get("request_next_index")
            if (
                previous.capability_id != policy.capability_id
                or previous.planned_time != planned_time
                or detail.get("mode") != "scheduled"
                or detail.get("request_manifest_sha256") != plan.manifest_sha256
                or type(start) is not int
                or type(end) is not int
                or type(detail.get("request_total")) is not int
                or detail["request_total"] != request_total
                or type(detail.get("request_limit")) is not int
                or detail["request_limit"] != request_limit
                or not 0 <= start <= end <= request_total
                or end != min(request_total, start + request_limit)
                or (start == end and request_total != 0)
            ):
                raise CaptureCheckpointError("capture checkpoint window does not match its request manifest")
            if _checkpoint_needs_retry(previous, all_requests[start:end], end, request_total):
                # Retry the same window from the last completed checkpoint.
                start_index = start
                parent_id = detail.get("checkpoint_source_run_id")
                if start > 0:
                    if type(parent_id) is not int or not 0 < parent_id < previous.id:
                        raise CaptureCheckpointError("capture window retry has no valid checkpoint parent")
                    parent = self._runs.get_by_id(parent_id)
                    if parent is None or self._validate_checkpoint_chain(parent, plan, request_total, request_limit) != start:
                        raise CaptureCheckpointError("capture window retry parent is not contiguous")
                elif parent_id is not None:
                    raise CaptureCheckpointError("initial capture retry must not name a parent run")
            else:
                start_index = self._validate_checkpoint_chain(previous, plan, request_total, request_limit)
                parent_id = previous.id
        selected = all_requests[start_index:start_index + request_limit]
        checkpoint = {
            "request_total": request_total,
            "request_start_index": start_index,
            "request_next_index": start_index + len(selected),
            "request_limit": request_limit,
        }
        if parent_id is not None:
            checkpoint["checkpoint_source_run_id"] = parent_id
        return selected, checkpoint

    def _execute_requests(
        self,
        policy: CapturePolicy,
        requests: Sequence[CaptureRequest],
        on_progress: Callable[[int, int, int, int, int], None] | None = None,
        *, scheduled_concept_quotes: bool = False,
    ) -> CaptureExecutionResult:
        _validate_capture_requests(requests)
        if policy.capability_id == "markets.calendar.trading" and any(
            CALENDAR_AUTHORITY_KEY in request.request_identity for request in requests
        ):
            return self._execute_official_calendar_requests(requests, on_progress)
        row_count = 0
        coverage_count = 0
        partial_batches: list[dict[str, object]] = []
        failed_batches: list[dict[str, object]] = []
        publication: dict[str, object] | None = None
        snapshot_receipts: list[dict[str, object]] = []
        if scheduled_concept_quotes and not requests:
            partial_batches.append({"request_identity": {}, "error": "概念日线定时任务没有已知沪深交易日"})
        seen_concept_days = set()
        for completed, request in enumerate(requests, start=1):
            try:
                if scheduled_concept_quotes:
                    day = _scheduled_concept_quote_day(request.request_identity)
                    if request.capability_id != "concepts.quotes.daily" or day in seen_concept_days:
                        raise CaptureCheckpointError("概念日线定时任务包含重复日期或另一采集能力")
                    seen_concept_days.add(day)
                batch_result = self._run_capture_batch(request)
                batch_rows = batch_result.row_count_override if batch_result.row_count_override is not None else len(batch_result.items)
                row_count += batch_rows
                coverage_count += batch_result.store_write_count
                if scheduled_concept_quotes:
                    if batch_rows <= 0 or batch_result.store_write_count <= 0:
                        partial_batches.append({"request_identity": request.request_identity, "error": "概念日线当日没有结果或未写入事实"})
                    else:
                        snapshot_receipts.append({
                            "request_identity": request.request_identity,
                            "scheduled_concept_quote_coverage": {
                                "version": _SCHEDULED_CONCEPT_QUOTE_COVERAGE_VERSION,
                                "row_count": batch_rows,
                                "coverage_count": batch_result.store_write_count,
                            },
                        })
                if batch_result.snapshot_receipt is not None:
                    snapshot_receipts.append({"request_identity": request.request_identity, **batch_result.snapshot_receipt})
                if batch_result.publication is not None:
                    if publication is not None:
                        raise RuntimeError("单个 capture run 不能记录多个 catalog publication")
                    publication = batch_result.publication
                for issue in batch_result.partial_issues:
                    partial_batches.append({"request_identity": request.request_identity, "error": issue})
            except StockIntradayCommitUnknown as exc:
                failed_batches.append({
                    "request_identity": request.request_identity,
                    "error": str(exc), "code": "STOCK_INTRADAY_COMMIT_UNKNOWN", "xid": exc.xid,
                })
                if on_progress is not None:
                    on_progress(completed, row_count, coverage_count, len(partial_batches), len(failed_batches))
                break
            except Exception as exc:
                if request.capability_id == "stocks.quotes.intraday":
                    trade_date = format_date_value(request.request_identity.get("start_date", request.request_identity.get("trade_date", "")))
                    for code in request.request_identity.get("codes", []):
                        self._gaps.record_system_failure(request.capability_id, str(code), trade_date, str(exc))
                failed_batches.append({"request_identity": request.request_identity, "error": str(exc)})
            if on_progress is not None:
                on_progress(completed, row_count, coverage_count, len(partial_batches), len(failed_batches))
        if policy.capability_id == "stocks.quotes.intraday" and requests != () and row_count == 0 and partial_batches == () and failed_batches == ():
            failed_batches.append({"request_identity": {}, "error": "股票 1m 分钟线本轮未获取到任何数据"})
        if policy.capability_id == "stocks.quotes.intraday" and row_count > 0 and coverage_count == 0:
            failed_batches.append({"request_identity": {}, "error": "股票 1m 分钟线本轮未写入 fact.stock_bar_1m"})
        if policy.capability_id == "stocks.catalog" and requests != () and row_count == 0:
            failed_batches.append({"request_identity": {}, "error": "股票目录权威刷新未返回任何数据"})
        if policy.capability_id == "boards.quotes.daily" and requests != () and row_count == 0:
            failed_batches.append({"request_identity": {}, "error": f"{policy.capability_id} 本轮未获取到任何数据"})
        if not scheduled_concept_quotes and policy.capability_id in {"concepts.quotes.daily", "boards.quotes.daily"} and row_count > 0 and coverage_count == 0:
            failed_batches.append({"request_identity": {}, "error": f"{policy.capability_id} 本轮未写入事实表"})
        return CaptureExecutionResult(row_count, coverage_count, tuple(partial_batches), tuple(failed_batches), publication, tuple(snapshot_receipts))

    def _execute_official_calendar_requests(
        self,
        requests: Sequence[CaptureRequest],
        on_progress: Callable[[int, int, int, int, int], None] | None,
    ) -> CaptureExecutionResult:
        if any(request.capability_id != "markets.calendar.trading" for request in requests):
            raise ValueError("official calendar plan contains another capability")
        years = calendar_year_requests(tuple(request.request_identity for request in requests))
        row_count = 0
        completed = 0
        receipts: list[dict[str, object]] = []
        failures: list[dict[str, object]] = []
        deferred: list[dict[str, object]] = []
        for request in years:
            try:
                result = capture_official_calendar_year(request)
            except Exception as exc:
                failures.append({"year": request.year, "request_identities": request.identities, "error": str(exc)})
            else:
                if result.unavailable_markets:
                    deferred.append({
                        "year": request.year,
                        "unavailable_markets": list(result.unavailable_markets),
                        "reason": "official_calendar_approval_unavailable",
                    })
                else:
                    for identity, receipt in zip(request.identities, result.receipts, strict=True):
                        row_count += int(receipt["row_count"])
                        receipts.append({"request_identity": identity, **receipt})
            completed += len(request.identities)
            if on_progress is not None:
                on_progress(completed, row_count, len(receipts), 0, len(failures))
            if failures:
                break
        return CaptureExecutionResult(
            row_count,
            len(receipts),
            (),
            tuple(failures),
            snapshot_receipts=tuple(receipts),
            deferred_batches=tuple(deferred),
            completed_request_count=completed,
        )

    def _execution_status(self, result: CaptureExecutionResult) -> str:
        if result.failed_batches != ():
            return CAPTURE_FAILED
        if result.partial_batches != ():
            return CAPTURE_PARTIAL
        return CAPTURE_SUCCESS

    @staticmethod
    def _require_repair_write_result(
        result: CaptureExecutionResult,
        requests: Sequence[CaptureRequest],
    ) -> CaptureExecutionResult:
        """An explicit repair needs evidence of its facts in published storage."""
        failures = list(result.failed_batches)
        request_identity = requests[0].request_identity if requests else {}
        partial_batches = result.partial_batches
        if requests and requests[0].capability_id == "indexes.quotes.daily" and result.row_count > 0:
            from quotemux.indexes import index_daily_repair_gap

            issue = index_daily_repair_gap(IndexQuotesRequest(**request_identity))
            if issue:
                partial_batches = (*partial_batches, {"request_identity": request_identity, "error": issue})
        if result.row_count <= 0:
            failures.append({"request_identity": request_identity, "error": "repair returned zero rows"})
        if result.coverage_count <= 0:
            failures.append({"request_identity": request_identity, "error": "repair wrote zero rows"})
        if requests and not failures and not partial_batches:
            QuoteMuxCaptureJob._require_verified_repair_result(requests[0], result)
        return CaptureExecutionResult(
            result.row_count,
            result.coverage_count,
            partial_batches,
            tuple(failures),
            result.publication,
            result.snapshot_receipts,
        )

    @staticmethod
    def _require_verified_repair_result(request: CaptureRequest, result: CaptureExecutionResult) -> None:
        if request.verify_member_observations:
            receipt_key, version = "member_observations", CONCEPT_MEMBER_REPAIR_RECEIPT_VERSION
        elif request.verify_concept_quotes:
            receipt_key, version = "quote_facts", CONCEPT_QUOTE_REPAIR_RECEIPT_VERSION
        else:
            return
        snapshot = _fact_repair_snapshot(
            result.snapshot_receipts, request.request_identity, result.row_count, result.coverage_count,
            receipt_key=receipt_key, receipt_version=version,
        )
        if request.member_source is not None:
            QuoteMuxCaptureJob._require_approved_member_source_snapshot(snapshot, request.member_source)

    def _run_capture_batch(self, request: CaptureRequest) -> _CaptureBatchResult:
        _validate_capture_requests((request,))
        if request.capability_id in CONNECT_HANDLERS:
            identity = connect_request_identity(request.capability_id, request.request_identity)
            if request.capability_id == CONNECT_TARGETS:
                initial_day = request.request_identity.get("effective_date", "")
                items, report = self._runtime.stocks.get_hk_connect_targets_with_report(
                    str(identity["direction"]), str(identity["status"]), str(identity["effective_date"]) if initial_day else "",
                    refresh=request.refresh_market_event,
                )
            else:
                items, report = self._runtime.markets.get_connect_active_top10_with_report(
                    "", str(identity["start_date"]), str(identity["end_date"]), str(identity["market_type"]), int(identity["limit"]),
                    refresh=request.refresh_market_event,
                )
            if not (report.store_hit or report.store_write_count):
                return _CaptureBatchResult(tuple(items), 0, ("互联互通缺少有效的沪深 A 股北向样本凭据",))
            return _CaptureBatchResult(tuple(items), report.store_write_count)
        if request.capability_id == NEWS_CAPABILITY:
            items, report = self._run_news_update(request)
            if not report.store_write_count:
                return _CaptureBatchResult(tuple(items), 0, ("新闻缺少可核验的本地分页凭据",))
            return _CaptureBatchResult(tuple(items), report.store_write_count)
        if request.capability_id in RANKING_HANDLERS:
            identity = ranking_request_identity(request.capability_id, request.request_identity)
            limit = int(identity["limit"])
            if request.capability_id == BROKER_PICKS_CAPABILITY:
                items, report = self._runtime.rankings.get_broker_monthly_picks_with_report(
                    str(identity["trade_month"]), limit, refresh=request.refresh_market_event,
                )
            else:
                items, report = self._runtime.rankings.get_research_reports_with_report(
                    "", str(identity["start_date"]), str(identity["end_date"]), limit, refresh=request.refresh_market_event,
                )
            if not (report.store_hit or report.store_write_count):
                return _CaptureBatchResult(tuple(items), 0, ("研究排行缺少有效的沪深样本凭据",))
            return _CaptureBatchResult(tuple(items), report.store_write_count)
        if request.capability_id == MARKET_CAPITAL_FLOW_CAPABILITY:
            start, end = _market_capital_flow_capture_window(request.request_identity)
            items, report = self._runtime.markets.get_main_capital_flow_with_report(
                "", start, end, refresh=request.refresh_market_event,
            )
            if report.degraded or not (report.store_hit or report.store_write_count):
                return _CaptureBatchResult(tuple(items), report.store_write_count, ("市场主力资金流缺少有效的沪深逐日凭据",))
            return _CaptureBatchResult(tuple(items), report.store_write_count)
        if request.capability_id == TRADING_SESSIONS_CAPABILITY:
            items, report = self._runtime.markets.get_sessions_with_report(
                ",".join(_session_capture_codes(request.request_identity)), refresh=request.refresh_market_event,
            )
            if not (report.store_hit or report.store_write_count):
                return _CaptureBatchResult(tuple(items), 0, ("交易时段缺少完整沪深覆盖",))
            return _CaptureBatchResult(tuple(items), report.store_write_count)
        if request.capability_id == OPEN_AUCTIONS_CAPABILITY:
            identity = request.request_identity
            items, report = self._runtime.markets.get_open_auctions_with_report(
                ",".join(_auction_capture_codes(identity)), str(identity["trade_date"]),
                refresh=request.refresh_market_event,
            )
            if not (report.store_hit or report.store_write_count):
                return _CaptureBatchResult(tuple(items), 0, ("开盘竞价缺少可核验的沪深覆盖",))
            return _CaptureBatchResult(tuple(items), report.store_write_count)
        scoped_event_method = _SCOPED_MARKET_EVENT_CAPTURE_METHODS.get(request.capability_id)
        if scoped_event_method is not None:
            selection = {"name": "", "offset": 0} if request.capability_id == HOT_MONEY_DETAILS_CAPABILITY else {"code": ""}
            identity = {
                "trade_date": "", "start_date": "", "end_date": "", "limit": 10000,
                **selection, **request.request_identity,
            }
            identity.pop("market_scope")
            identity.pop("sample_scope", None)
            capture_event = getattr(self._runtime.markets, scoped_event_method)
            block_trade_refresh = request.capability_id == BLOCK_TRADES_CAPABILITY and request.refresh_block_trades
            items, report = capture_event(**identity, refresh=request.refresh_market_event or block_trade_refresh)
            if not (report.store_hit or report.store_write_count):
                return _CaptureBatchResult(tuple(items), 0, (f"{request.capability_id} 缺少可核验的沪深覆盖",))
            return _CaptureBatchResult(tuple(items), report.store_write_count)
        if request.capability_id == "futures.quotes.back_adjusted_continuous.1m":
            return self._run_back_adjusted_repair_batch(request)
        if request.capability_id == "futures.contracts.catalog":
            # Catalog publication is an atomic snapshot transaction owned by the
            # futures runtime; do not also feed it through mutable generic cache rows.
            items = tuple(self._runtime.futures.capture_contract_catalog(**request.request_identity))
            if items == ():
                raise RuntimeError("期货合约目录 capture 未发布任何快照行")
            first = items[0]
            publication = {
                "snapshot_id": first.snapshot_id,
                "catalog_dataset_version": first.catalog_dataset_version,
                "content_checksum": first.content_checksum,
                "captured_at": first.captured_at,
                "source": first.source,
                "schema_version": first.catalog_schema_version,
                "row_count": len(items),
                "product_count": len({item.product_code for item in items}),
                "scope": {"codes": [], "include_expired": bool(request.request_identity.get("include_expired", False))},
            }
            return _CaptureBatchResult(items, len(items), row_count_override=len(items), publication=publication)
        if request.capability_id == "futures.quotes.main_continuous.1m":
            result = self._runtime.futures.update_main_continuous(**request.request_identity)
            errors = tuple(str(item.get("error", "")) for item in result.get("errors", []) if isinstance(item, dict))
            return _CaptureBatchResult(
                items=(),
                store_write_count=int(result.get("updated_products", 0)),
                partial_issues=errors,
                row_count_override=int(result.get("fetched_rows", 0)),
            )
        if request.capability_id == "stocks.quotes.intraday":
            return self._run_intraday_capture_batch(request)
        if request.capability_id == "stocks.quotes.daily":
            return self._run_daily_capture_batch(request)
        if request.capability_id == "indexes.members":
            from quotemux.index_member_capture import capture_members

            captured = capture_members(IndexMembersRequest(**request.request_identity), self._runtime.settings, self._cache_store)
            return _CaptureBatchResult(captured.items, captured.store_write_count, snapshot_receipt={"member_snapshot": captured.receipt})
        if request.capability_id == "stocks.quotes.daily_snapshot":
            items, report = self._run_daily_snapshot_with_retry(request)
        else:
            items, report = self._run_runtime_request(request)
        normalized_items = tuple(self._normalize_runtime_items(items))
        return _CaptureBatchResult(normalized_items, int(getattr(report, "store_write_count", 0)), snapshot_receipt=getattr(report, "snapshot_receipt", None))

    def _run_daily_snapshot_with_retry(self, request: CaptureRequest):
        attempts, delay_seconds = _daily_snapshot_retry_config()
        for attempt in range(1, attempts + 1):
            try:
                return self._run_runtime_request(request)
            except Exception as exc:
                if attempt >= attempts or not _is_retryable_daily_snapshot_error(exc):
                    raise
                if delay_seconds > 0:
                    time_module.sleep(delay_seconds)
        raise RuntimeError("股票日线快照重试未返回结果")

    def _run_daily_capture_batch(self, request: CaptureRequest) -> _CaptureBatchResult:
        result, _report = self._runtime.stocks.get_quotes_query_result_with_report(
            StockQuotesRequest(**request.request_identity),
            write_fact_ref=False,
        )
        incomplete_summaries = tuple(summary for summary in result.meta.codes if not summary.complete)
        incomplete_codes = {summary.code for summary in incomplete_summaries}
        complete_items = tuple(item for item in result.items if item.code not in incomplete_codes)
        write_count = self._write_fact_ref_items(request.capability_id, complete_items)
        if incomplete_summaries == ():
            return _CaptureBatchResult(complete_items, write_count)
        samples = ",".join(
            f"{summary.code}:{','.join(summary.missing_trade_dates[:3])}"
            for summary in incomplete_summaries[:10]
        )
        issue = (
            "股票日线 provider batch 覆盖不完整: "
            f"incomplete_codes={len(incomplete_summaries)} sample={samples}"
        )
        return _CaptureBatchResult(complete_items, write_count, (issue,))

    def _run_back_adjusted_repair_batch(self, request: CaptureRequest) -> _CaptureBatchResult:
        if self._back_adjusted_repair_evidence is None or self._dataset_version_guard is None:
            raise RuntimeError("back-adjusted repair evidence registry or dataset version guard is unavailable")
        from quotemux.store.futures_back_adjusted_repair import FuturesBackAdjustedRepairPublisher

        registry_id = str(request.request_identity["repair_registry_id"])
        artifact_bytes, manifest = self._back_adjusted_repair_evidence.resolve(registry_id)
        expected_version = str(request.request_identity.get("_repair_dataset_version", ""))
        if expected_version == "" or str(manifest.get("frozen_dataset_version", "")) != expected_version:
            raise RuntimeError("registered repair evidence does not match requested dataset_version")
        result = FuturesBackAdjustedRepairPublisher(self._dataset_version_guard).publish(artifact_bytes, manifest)
        row_count = int(result.get("row_count", 0))
        return _CaptureBatchResult((), row_count, row_count_override=row_count)

    def _run_intraday_capture_batch(self, request: CaptureRequest) -> _CaptureBatchResult:
        result, report = self._runtime.stocks.get_quotes_query_result_with_report(
            StockQuotesRequest(**{**request.request_identity, "meta_detail": "full"}),
            write_fact_ref=False,
        )
        written_days = write_stock_intraday(result.items) if result.items else set()
        bars_per_day = len(EXPECTED_INTRADAY_BAR_TIMES["1m"])
        written_dates: dict[str, list[str]] = {}
        for code, day in written_days or ():
            written_dates.setdefault(code, []).append(day)
        write_count = len(written_days or ()) * bars_per_day
        trade_date = format_date_value(
            next((request.request_identity[key] for key in ("start_date", "trade_date", "start_time") if request.request_identity.get(key)), "")
        )[:10]
        provider_results = report.to_dict()
        provider_success_count = sum(int(item.get("success_count", 0) or 0) for item in report.package_reports())
        system_failed = report.source_error_count > 0 and provider_success_count == 0 and sum(report.source_hit_counts.values()) == 0
        unverified = [summary for summary in result.meta.codes if not summary.complete or (
            len(written_dates.get(summary.code.zfill(6), ())) * bars_per_day < summary.expected_bar_count
        )]
        for summary in result.meta.codes:
            for day in sorted(written_dates.get(summary.code.zfill(6), ())):
                self._gaps.resolve(request.capability_id, summary.code, day, bars_per_day)
        if not unverified:
            return _CaptureBatchResult(tuple(result.items), write_count)

        codes = {summary.code.zfill(6) for summary in unverified}
        observed: dict[str, set[str]] = {}
        for item in result.items:
            code = normalize_stock_code(item.code)
            if not code or code.zfill(6) not in codes:
                continue
            day = format_datetime_value(item.trade_time, "1m")[:10]
            if day:
                observed.setdefault(code.zfill(6), set()).add(day)
        for summary in unverified:
            code = summary.code.zfill(6)
            missing_by_day: dict[str, int] = {}
            for missing in summary.missing_trade_times:
                day = missing[:10]
                missing_by_day[day] = missing_by_day.get(day, 0) + 1
            days = set(summary.missing_trade_dates) | missing_by_day.keys() | observed.get(code, set())
            if not days and trade_date:
                days.add(trade_date)
            if not days and summary.expected_bar_count > 0:
                raise RuntimeError(f"股票 1m 缺口缺少交易日: code={summary.code}")
            for day in sorted(days.difference(written_dates.get(code, ()))):
                missing_count = missing_by_day.get(day)
                if missing_count is None and summary.expected_bar_count == bars_per_day and not summary.complete:
                    missing_count = bars_per_day - summary.actual_bar_count
                actual_count = bars_per_day - missing_count if missing_count is not None else 0
                if written_days is None or system_failed:
                    error = "股票 1m 写入失败" if written_days is None else "所有 provider 调用失败"
                    actual_count = 0
                elif missing_count is not None or not summary.complete:
                    error = f"所有可用 provider 均未返回完整 {bars_per_day} 根分钟线"
                else:
                    error = "股票 1m 整日未通过事实写入条件"
                self._gaps.record_incomplete(
                    request.capability_id, summary.code, day, bars_per_day, actual_count, provider_results,
                    written_days is None or system_failed, error,
                )
        sample_codes = ",".join(summary.code for summary in unverified[:10])
        issue = f"股票 1m 覆盖不完整或未写入: incomplete_codes={len(unverified)} sample={sample_codes}"
        return _CaptureBatchResult(tuple(result.items), write_count, (issue,))

    def _run_runtime_request(self, request: CaptureRequest):
        _validate_capture_scope(request.capability_id, request.request_identity)
        if request.capability_id == "indexes.catalog":
            return self._run_index_catalog_observation(request)
        if request.capability_id == "stocks.quotes.daily":
            return self._runtime.stocks.get_quotes_with_report(StockQuotesRequest(**request.request_identity))
        if request.capability_id == "stocks.quotes.daily_snapshot":
            return self._runtime.stocks.get_daily_snapshot_with_report(StockDailySnapshotRequest(**request.request_identity))
        if request.capability_id == "indexes.quotes.daily":
            return self._runtime.indexes.get_quotes_with_report(IndexQuotesRequest(**request.request_identity))
        if request.capability_id == "markets.calendar.trading":
            return self._runtime.markets.get_trading_calendar_with_report(TradingCalendarRequest(**request.request_identity))
        if request.capability_id == "indexes.members":
            return self._runtime.indexes.get_members_with_report(IndexMembersRequest(**request.request_identity))
        if request.capability_id in CONCEPT_VALUE_CAPTURE_CAPABILITIES:
            from quotemux.concept_runtime import (
                require_complete_concept_report,
                store_scoped_concept_money_flow,
                store_scoped_concept_quotes,
            )

            identity = request.request_identity
            if request.capability_id == "concepts.quotes.daily":
                if request.verify_concept_quotes:
                    return self._write_verified_concept_quote_repair(request)
                ids, start, end = _concept_value_capture_request(identity)
                report, items = self._runtime.concepts.scoped_daily_quote_report(ids, start, end)
                require_complete_concept_report(report)
                if start == end and any(format_date_value(item.trade_time) != start for item in items):
                    raise CaptureCheckpointError("概念日线结果含有请求日期外的记录")
                written = store_scoped_concept_quotes(items)
            else:
                items = self._read_complete_scoped_concept_money_flow(request.capability_id, identity)
                written = store_scoped_concept_money_flow(items)
            return items, _CaptureRuntimeReport(request.capability_id, written)
        if request.capability_id == "boards.quotes.daily":
            handler = get_default_source_package_registry().get_handler("derived_core", "get_industry_board_quotes")
            items = self._normalize_runtime_items(handler(**request.request_identity))
            expected_count = _industry_count()
            if expected_count > 0 and len(items) < int(expected_count * 0.9):
                raise RuntimeError(f"行业板块日线快照覆盖不完整: expected={expected_count} actual={len(items)}")
            normalized_items = _normalized_capture_items(request.capability_id, request.request_identity, items)
            store_result(request.capability_id, request.request_identity, normalized_items, ContractReport(contract_name=request.capability_id))
            fact_write_count = self._write_fact_ref_items(request.capability_id, normalized_items)
            return normalized_items, _CaptureRuntimeReport("boards.quotes.daily", fact_write_count)
        if request.capability_id in CONCEPT_MEMBERSHIP_CAPTURE_CAPABILITIES:
            identity = dict(request.request_identity)
            if identity.pop("market_scope", None) != CONCEPT_MEMBERSHIP_CAPTURE_SCOPE:
                raise CaptureCheckpointError("概念成分请求缺少沪深范围凭据")
            if request.capability_id == "concepts.members":
                if request.verify_member_observations:
                    bundle = request.member_source
                    if bundle is None:
                        observations = self._runtime.concepts.refresh_members(**identity, verified_repair=True)
                    else:
                        observations = self._runtime.concepts.read_approved_members(bundle)
                    accepted, receipt = write_verified_concept_member_observations(
                        observations, str(identity["concept_id"]), str(identity["trade_date"]),
                        approved_aliases=bundle.aliases if bundle is not None else None,
                    )
                    snapshot: dict[str, object] = {"member_observations": receipt}
                    if bundle is not None:
                        snapshot["approved_source"] = bundle.receipt()
                    return accepted, _CaptureRuntimeReport(request.capability_id, len(accepted), snapshot)
                observations = self._runtime.concepts.refresh_members(**identity)
                if not observations:
                    raise RuntimeError("概念成分缺少已验证的沪深原始身份和观察日期")
                accepted = write_concept_member_observations(observations)
                if not accepted:
                    raise RuntimeError("沪深概念成分未写入事实记录")
                return accepted, _CaptureRuntimeReport(request.capability_id, len(accepted))
            else:
                items = self._runtime.concepts.refresh_member_history(**identity)
                written = self._write_fact_ref_items(request.capability_id, items)
            if not items:
                raise RuntimeError("概念成分缺少已验证的沪深原始身份和观察日期")
            if not written:
                raise RuntimeError("沪深概念成分未写入事实记录")
            return items, _CaptureRuntimeReport(request.capability_id, written)
        method_spec = RUNTIME_METHODS.get(request.capability_id)
        if method_spec is not None:
            component_name, method_name = method_spec
            component = getattr(self._runtime, component_name)
            if request.capability_id in _INNER_STORED_OBSERVATION_CAPABILITIES:
                with observe_snapshot_store_receipt(request.capability_id, request.request_identity) as observation:
                    items = getattr(component, method_name)(**request.request_identity)
                normalized_items = self._normalize_runtime_items(items)
                receipt, write_count = observation.verify(normalized_items)
                return normalized_items, _CaptureRuntimeReport(request.capability_id, write_count, receipt)
            items = getattr(component, method_name)(**request.request_identity)
            normalized_items = self._normalize_runtime_items(items)
            if request.capability_id == "indexes.profile":
                normalized_items = [item for item in normalized_items if index_item_in_scope(item)]
                if not normalized_items:
                    return [], _CaptureRuntimeReport(request.capability_id, 0)
            if request.capability_id == "concepts.catalog":
                return self._store_local_concept_observation(request, normalized_items)
            write_result = store_result(request.capability_id, request.request_identity, normalized_items, ContractReport(contract_name=request.capability_id))
            return normalized_items, _CaptureRuntimeReport(request.capability_id, write_result.coverage_count)
        raise ValueError(f"未支持 capture capability: {request.capability_id}")

    def _write_verified_concept_quote_repair(
        self,
        request: CaptureRequest,
    ) -> tuple[list[ConceptQuoteItem], _CaptureRuntimeReport]:
        from quotemux.concept_runtime import require_complete_concept_report

        identity = request.request_identity
        expected: Sequence[tuple[str, str]]
        items: list[ConceptQuoteItem]
        excluded: tuple[str, ...] = ()
        if "expected_keys" in identity:
            expected = [
                (day, concept_id) for day, concept_id in cast(list[list[str]], identity["expected_keys"])
            ]
            items = []
            for day, group in groupby(expected, key=itemgetter(0)):
                day_keys = tuple(group)
                report, quotes = self._runtime.concepts.scoped_daily_quote_report(
                    [concept_id for _, concept_id in day_keys], day, day, for_repair=True,
                )
                require_complete_concept_report(report)
                if report.expected_keys != day_keys:
                    raise CaptureCheckpointError("概念日线报告未覆盖批准的完整概念日期清单")
                items.extend(quotes)
        else:
            ids, start, end = _concept_value_capture_request(identity)
            report, items = self._runtime.concepts.scoped_daily_quote_report(ids, start, end, for_repair=True)
            require_complete_concept_report(report)
            expected = report.expected_keys
            excluded = report.excluded_concept_ids
        _require_concept_quote_repair_keys(expected, identity, excluded)
        receipt = write_verified_concept_quote_repair(
            items, expected, str(identity.get("expected_values_sha256", "")),
        )
        snapshot: dict[str, object] = {"quote_facts": receipt}
        if excluded:
            snapshot["excluded_concept_ids"] = list(excluded)
        return items, _CaptureRuntimeReport(request.capability_id, len(expected), snapshot)

    def _run_index_catalog_observation(self, request: CaptureRequest):
        _validate_capture_scope(request.capability_id, request.request_identity)
        policy = self._cache_store.get_policy(request.capability_id)
        if policy is None or not _is_index_catalog_observation_policy(policy) or not (policy.enabled and policy.read_enabled and policy.write_enabled):
            raise RuntimeError("indexes.catalog observation policy is disabled or incompatible")
        # An old all-exchange receipt must neither block the new catalog nor be
        # overwritten or mistaken for an observation of the narrower scope.
        scoped_identity = {"request": request.request_identity, "scope": "exclude_bse_v1"}
        canonical_request = json.dumps(_serialize_cache_payload(scoped_identity), sort_keys=True, ensure_ascii=False, separators=(",", ":"))
        observation_scope = INDEX_CATALOG_OBSERVATION_PREFIX + hashlib.sha256(canonical_request.encode("utf-8")).hexdigest()
        cache_identity = {"observation_scope": observation_scope}
        cached = self._cache_store.read(request.capability_id, cache_identity)
        if cached.hit:
            try:
                receipt = _index_catalog_observation_receipt(cached.items, observation_scope)
                if any(not index_item_in_scope(IndexCatalogItem(**item)) for item in cached.items):
                    raise ValueError("archived index catalog has a different exchange scope")
                if cached.detail.get("observation") != receipt or not cached.detail.get("fresh_until"):
                    raise ValueError("observation coverage metadata is missing or mismatched")
                datetime.fromisoformat(str(cached.detail["fresh_until"]))
            except (TypeError, ValueError) as exc:
                raise RuntimeError("indexes.catalog observation cache evidence is invalid") from exc
            evidence = {**receipt, "mode": "cache_receipt_reused", "fresh_until": cached.detail["fresh_until"], "store_write_count": 0}
            return [IndexCatalogItem(**payload) for payload in cached.items], _CaptureRuntimeReport(request.capability_id, 0, evidence)
        if cached.status not in {"miss", "stale"}:
            raise RuntimeError("indexes.catalog observation requires a complete coherent cache read")
        reject_in_strict_public_read("cache_write:indexes.catalog")
        # get_catalog may read ref.index or invoke its established provider/fact
        # path.  Capture records only that this runtime result was observed.
        items = [item for item in self._normalize_runtime_items(self._runtime.indexes.get_catalog(**request.request_identity)) if index_item_in_scope(item)]
        if not items:
            raise RuntimeError("indexes.catalog observation returned no catalog items")
        observed_at = self._now_provider()
        if observed_at.tzinfo is None:
            observed_at = observed_at.astimezone()
        metadata = {
            "mode": "local_observation",
            "source": INDEX_CATALOG_OBSERVATION_SOURCE,
            "observed_at": observed_at.isoformat(),
            "as_of_date": observed_at.date().isoformat(),
            "observation_scope": observation_scope,
        }
        payloads = [
            {**_serialize_cache_payload(item), "as_of_date": metadata["as_of_date"], "observed_at": metadata["observed_at"], "observation_scope": observation_scope, "observation": metadata}
            for item in items
        ]
        receipt = _index_catalog_observation_receipt(payloads, observation_scope)
        write_result = self._cache_store.write(request.capability_id, {**cache_identity, "as_of_date": metadata["as_of_date"]}, payloads, ContractReport(contract_name=request.capability_id))
        if write_result.status != "write" or write_result.coverage_count != 1 or write_result.row_count != len(payloads):
            raise RuntimeError("indexes.catalog observation snapshot write failed")
        return items, _CaptureRuntimeReport(request.capability_id, write_result.coverage_count, {**receipt, "store_write_count": write_result.coverage_count})

    def _store_local_concept_observation(self, request: CaptureRequest, items: list[object]):
        if not items:
            raise RuntimeError("concepts.catalog local observation returned no snapshot items")
        observed_at = self._now_provider()
        source = "derived.concept_alias_groups"
        receipt = {"mode": "local_observation", "source": source, "observed_at": observed_at.isoformat()}
        payloads = [
            {**_serialize_cache_payload(item), "as_of_date": observed_at.date().isoformat(), "observation": receipt}
            for item in items
        ]
        report = ContractReport.empty(request.capability_id, source, True)
        write_result = store_result(request.capability_id, request.request_identity, payloads, report)
        if write_result.status != "write" or write_result.coverage_count <= 0 or write_result.row_count != len(payloads):
            raise RuntimeError("concepts.catalog local observation snapshot write failed")
        return items, _CaptureRuntimeReport(request.capability_id, write_result.coverage_count, receipt)

    def _run_news_update(self, request: CaptureRequest):
        return self._runtime.news.update_events_capture(**news_request_identity(request.request_identity))

    def _normalize_runtime_items(self, value: object) -> list[object]:
        if value is None:
            return []
        events = getattr(value, "events", None)
        if isinstance(events, list):
            return list(events)
        if isinstance(value, list):
            return value
        if isinstance(value, tuple):
            return list(value)
        return [value]

    def _write_fact_ref_items(self, capability_id: str, items: object) -> int:
        normalized_items = self._normalize_runtime_items(items)
        if normalized_items == []:
            return 0
        writer = get_fact_ref_writer(capability_id)
        if writer is None:
            return 0
        return len(normalized_items) if writer(normalized_items) else 0

    def _precheck_skip(self, policy: CapturePolicy, planned_time: datetime) -> CaptureRun | None:
        if not policy.enabled:
            return self._create_finished_run(policy, planned_time, CAPTURE_SKIPPED, 0, 0, "", {"reason": "capture_policy_disabled"})
        # These capabilities write through dedicated fact/ref stores; generic
        # response-cache policy does not govern their durable capture writes.
        if policy.capability_id not in {"futures.contracts.catalog", "stocks.quotes.daily_snapshot"}:
            cache_policy = self._cache_store.get_policy(policy.capability_id)
            if cache_policy is None or not cache_policy.write_enabled:
                return self._create_finished_run(policy, planned_time, CAPTURE_SKIPPED, 0, 0, "", {"reason": "cache_policy_disabled"})
        if policy.window_count < 1:
            return self._create_finished_run(policy, planned_time, CAPTURE_SKIPPED, 0, 0, "", {"reason": "empty_window"})
        if policy.batch_size < 1:
            return self._create_finished_run(policy, planned_time, CAPTURE_SKIPPED, 0, 0, "", {"reason": "empty_batch_size"})
        return None

    def _precheck_repair_skip(self, policy: CapturePolicy, planned_time: datetime) -> CaptureRun | None:
        """Keep explicit repair independent of scheduler enablement, but never weaken write gates."""
        cache_policy = self._cache_store.get_policy(policy.capability_id)
        if cache_policy is None or not cache_policy.write_enabled:
            return self._create_finished_run(policy, planned_time, CAPTURE_SKIPPED, 0, 0, "", {"reason": "cache_policy_disabled"})
        if not self._has_executable_repair_path(policy.capability_id):
            return self._create_finished_run(policy, planned_time, CAPTURE_SKIPPED, 0, 0, "", {"reason": "repair_path_unavailable"})
        if policy.window_count < 1:
            return self._create_finished_run(policy, planned_time, CAPTURE_SKIPPED, 0, 0, "", {"reason": "empty_window"})
        if policy.batch_size < 1:
            return self._create_finished_run(policy, planned_time, CAPTURE_SKIPPED, 0, 0, "", {"reason": "empty_batch_size"})
        return None

    def _read_complete_scoped_concept_money_flow(
        self, capability_id: str, identity: dict[str, object]
    ) -> list[ConceptMoneyFlowItem]:
        from quotemux.concept_runtime import require_complete_concept_report

        ids, start, end = _concept_value_capture_request(identity)
        if identity.get("scope", "concept") != "concept":
            raise ValueError("沪深概念资金流只支持 concept")
        report, items = self._runtime.concepts.scoped_money_flow_report(
            ids, start, end, capability=capability_id
        )
        require_complete_concept_report(report)
        return items

    def _has_executable_repair_path(self, capability_id: str) -> bool:
        if capability_id == "futures.quotes.back_adjusted_continuous.1m":
            return self._back_adjusted_repair_evidence is not None and self._dataset_version_guard is not None
        return capability_id in {
            MARKET_CAPITAL_FLOW_CAPABILITY,
            TRADING_SESSIONS_CAPABILITY,
            "futures.quotes.main_continuous.1m",
            "stocks.quotes.daily",
            "stocks.quotes.intraday",
            "indexes.quotes.daily",
            "indexes.members",
            "concepts.quotes.daily",
            "boards.quotes.daily",
            "concepts.members",
            "markets.events.news",
            *SCOPED_MARKET_EVENT_KEYS,
            *RANKING_HANDLERS,
            *CONNECT_HANDLERS,
        } or (
            capability_id in CONCEPT_VALUE_CAPTURE_CAPABILITIES
            or capability_id in CONCEPT_MEMBERSHIP_CAPTURE_CAPABILITIES
            or capability_id in RUNTIME_METHODS
        )

    @staticmethod
    def _validate_back_adjusted_repair_scope(scope: dict[str, object]) -> dict[str, object]:
        if set(scope) != {"repair_registry_id"}:
            raise ValueError("back-adjusted repair scope must contain only repair_registry_id")
        registry_id = str(scope["repair_registry_id"]).strip()
        if registry_id == "":
            raise ValueError("repair_registry_id must be non-empty")
        return {"repair_registry_id": registry_id}

    def _create_finished_run(
        self,
        policy: CapturePolicy,
        planned_time: datetime,
        status: str,
        row_count: int,
        coverage_count: int,
        error_message: str,
        detail_json: dict[str, object],
    ) -> CaptureRun:
        if policy.capability_id in CONCEPT_MONEY_FLOW_CAPTURE_CAPABILITIES:
            detail_json = {
                **detail_json,
                "market_scope": CONCEPT_VALUE_MARKET_SCOPE,
                "finance_review_revision": CONCEPT_MONEY_FLOW_FINANCE_REVIEW_REVISION,
            }
        run = self._runs.create(policy.capability_id, status, planned_time, detail_json)
        self._runs.finish(run.id, status, row_count, coverage_count, error_message, detail_json)
        return self._merge_finished_run(run, status, row_count, coverage_count, error_message, detail_json)

    def _merge_finished_run(self, run: CaptureRun, status: str, row_count: int, coverage_count: int, error_message: str, detail_json: dict[str, object]) -> CaptureRun:
        return CaptureRun(
            id=run.id,
            capability_id=run.capability_id,
            status=status,
            planned_time=run.planned_time,
            started_at=run.started_at,
            finished_at=self._now_provider().replace(tzinfo=None),
            row_count=row_count,
            coverage_count=coverage_count,
            error_message=error_message,
            detail_json=detail_json,
        )

    def _get_policy(self, capability_id: str) -> CapturePolicy:
        root_capability_id = get_capability_config_root(capability_id)
        policy = self._policies.get(root_capability_id)
        if policy is None:
            raise KeyError(f"未知 capture 策略: {capability_id}")
        return policy

    def _policy_to_dict(self, policy: CapturePolicy) -> dict[str, object]:
        return {
            "capability_id": policy.capability_id,
            "enabled": policy.enabled and policy.capability_id not in _PAUSED_CAPTURE_REASONS,
            "cadence": policy.cadence,
            "run_time": policy.run_time.strftime("%H:%M:%S"),
            "timezone": policy.timezone,
            "weekday": policy.weekday,
            "month": policy.month,
            "month_day": policy.month_day,
            "scope_profile": policy.scope_profile,
            "scope_profile_label": PROFILE_LABELS.get(policy.scope_profile, policy.scope_profile),
            "window_count": policy.window_count,
            "batch_size": policy.batch_size,
            "notes": policy.notes,
        }

    def _run_to_dict(self, run: CaptureRun) -> dict[str, object]:
        return {
            "id": run.id,
            "capability_id": run.capability_id,
            "status": run.status,
            "planned_time": _serialize_value(run.planned_time),
            "started_at": _serialize_value(run.started_at),
            "finished_at": _serialize_value(run.finished_at),
            "row_count": run.row_count,
            "coverage_count": run.coverage_count,
            "error_message": run.error_message,
            "detail_json": _serialize_value(run.detail_json),
        }


def _canonical_repair_scope(scope: dict[str, object]) -> dict[str, object]:
    if not isinstance(scope, dict):
        raise TypeError("repair scope must be an object")

    def normalize(value: object, key: str = "") -> object:
        if isinstance(value, dict):
            return {
                str(item_key): normalize(item_value, str(item_key))
                for item_key, item_value in sorted(value.items(), key=lambda item: str(item[0]))
            }
        if isinstance(value, (list, tuple)):
            items = [normalize(item) for item in value]
            if key in {"codes", "concept_ids", "index_codes", "product_codes"}:
                return sorted(set(str(item) for item in items))
            return items
        if isinstance(value, (date, datetime)):
            return value.isoformat()
        if value is None or isinstance(value, (str, int, float, bool)):
            return value
        raise TypeError(f"repair scope contains unsupported value: {type(value).__name__}")

    return normalize(scope)  # type: ignore[return-value]


def _repair_scope_and_version(scope: dict[str, object], dataset_version: str) -> tuple[dict[str, object], str]:
    raw_scope = dict(scope)
    scope_version = str(raw_scope.pop("dataset_version", ""))
    explicit_version = str(dataset_version)
    if explicit_version != "" and scope_version != "" and explicit_version != scope_version:
        raise ValueError("conflicting repair dataset_version values")
    return _canonical_repair_scope(raw_scope), explicit_version or scope_version


def _concept_quote_repair_scope(scope: dict[str, object]) -> dict[str, object]:
    market_scope = CONCEPT_VALUE_MARKET_SCOPE
    approval_fields = {"expected_keys", "expected_values_sha256"}
    if scope.keys() & approval_fields:
        if scope.keys() != approval_fields | {"market_scope"}:
            raise CaptureCheckpointError("概念日线批准补数必须提供完整日期清单及数值摘要")
        keys = scope["expected_keys"]
        digest = scope["expected_values_sha256"]
        if not isinstance(keys, list) or not keys:
            raise CaptureCheckpointError("概念日线批准补数必须提供非空日期清单")
        if not isinstance(digest, str) or re.fullmatch(r"[0-9a-f]{64}", digest) is None:
            raise CaptureCheckpointError("概念日线批准数值摘要必须是 SHA-256")
        normalized_keys: set[tuple[str, str]] = set()
        for key in keys:
            if (
                not isinstance(key, list)
                or len(key) != 2
                or any(not isinstance(value, str) for value in key)
            ):
                raise CaptureCheckpointError("概念日线批准清单必须包含交易日与概念 ID")
            trade_date, concept_id = key
            day = parse_date_text(trade_date)
            if day is None or day.isoformat() != trade_date or not is_concept_id(concept_id):
                raise CaptureCheckpointError("概念日线批准清单须使用 ISO 交易日与标准概念 ID")
            canonical = (trade_date, concept_id.strip())
            if canonical in normalized_keys:
                raise CaptureCheckpointError("概念日线批准清单存在重复概念日期")
            normalized_keys.add(canonical)
        return {
            "expected_keys": [list(key) for key in sorted(normalized_keys)],
            "expected_values_sha256": digest,
            "market_scope": market_scope,
        }

    allowed = {"market_scope", "concept_id", "concept_ids", "trade_date", "start_date", "end_date"}
    if scope.keys() - allowed or {"concept_id", "concept_ids"} <= scope.keys():
        raise CaptureCheckpointError("概念日线补数范围含未识别或歧义字段")
    if scope.get("trade_date") and (scope.get("start_date") or scope.get("end_date")):
        raise CaptureCheckpointError("概念日线补数不能同时指定单日和日期区间")
    ids, start, end = _concept_value_capture_request(scope)
    first_day = parse_date_text(start)
    last_day = parse_date_text(end)
    if first_day is None or last_day is None or first_day > last_day:
        raise CaptureCheckpointError("概念日线补数须指定有效交易日或日期区间")
    concept_ids = sorted({concept_id.strip().upper() for concept_id in ids})
    if any(not is_concept_id(concept_id) for concept_id in concept_ids):
        raise CaptureCheckpointError("概念日线补数范围应使用标准概念 ID")
    return {
        "concept_ids": concept_ids,
        "start_date": first_day.isoformat(),
        "end_date": last_day.isoformat(),
        "market_scope": market_scope,
    }


def _normalize_repair_scope_for_capability(capability_id: str, scope: dict[str, object]) -> dict[str, object]:
    """Keep explicit repairs aligned with the fact table they are meant to write."""
    _validate_capture_scope(capability_id, scope)
    if capability_id in CONNECT_HANDLERS:
        return connect_request_identity(capability_id, scope)
    if capability_id == NEWS_CAPABILITY:
        identity = news_request_identity(scope)
        if not identity["trade_date"] or not identity["limit"]:
            raise CaptureCheckpointError("新闻补数需要有效交易日和正的分页上限")
        return identity
    if capability_id in RANKING_HANDLERS:
        return ranking_request_identity(capability_id, scope)
    if capability_id == MARKET_CAPITAL_FLOW_CAPABILITY:
        start, end = _market_capital_flow_capture_window(scope)
        today = datetime.now().date().isoformat()
        return {"start_date": start or today, "end_date": end or today, "market_scope": STOCK_FINANCIAL_MARKET_SCOPE}
    if capability_id == TRADING_SESSIONS_CAPABILITY:
        return {"codes": ",".join(_session_capture_codes(scope)), "market_scope": STOCK_FINANCIAL_MARKET_SCOPE}
    if capability_id == OPEN_AUCTIONS_CAPABILITY:
        if scope.keys() - {"code", "codes", "trade_date", "start_date", "end_date", "market_scope", "sample_scope"}:
            raise CaptureCheckpointError("开盘竞价补数范围包含不支持的字段")
        try:
            days = {open_auction_trade_date(scope[field]) for field in ("trade_date", "start_date", "end_date") if scope.get(field)}
        except ValueError as exc:
            raise CaptureCheckpointError("开盘竞价补数需要有效交易日") from exc
        if len(days) != 1:
            raise CaptureCheckpointError("开盘竞价补数只支持单个交易日")
        codes = _auction_capture_codes(scope)
        identity = {"codes": ",".join(codes), "trade_date": days.pop(), "market_scope": STOCK_FINANCIAL_MARKET_SCOPE}
        return identity if codes else {**identity, "sample_scope": OPEN_AUCTION_SAMPLE_SCOPE}
    if capability_id == HOT_MONEY_DETAILS_CAPABILITY:
        if scope.keys() - {"name", "trade_date", "start_date", "end_date", "limit", "offset", "market_scope", "sample_scope"}:
            raise CaptureCheckpointError("游资明细补数范围包含不支持的字段")
        limit, offset = scope.get("limit", 10000), scope.get("offset", 0)
        if type(limit) is not int or limit < 1 or type(offset) is not int or offset < 0:
            raise CaptureCheckpointError("游资明细补数分页参数无效")
        start, end = hot_money_sample_dates(
            str(scope.get("trade_date", "")), str(scope.get("start_date", "")), str(scope.get("end_date", "")),
        )
        return {
            "start_date": start.isoformat(), "end_date": end.isoformat(),
            "name": hot_money_sample_name(scope.get("name", "")), "market_scope": STOCK_FINANCIAL_MARKET_SCOPE,
            "sample_scope": HOT_MONEY_SAMPLE_SCOPE,
        }
    if capability_id in SCOPED_MARKET_EVENT_KEYS:
        if scope.keys() - {"code", "trade_date", "start_date", "end_date", "limit", "market_scope"}:
            raise CaptureCheckpointError(f"{capability_id} 补数范围包含不支持的字段")
        code = scope.get("code", "")
        return {
            **scope, "code": scoped_stock_code(code) if code.strip() else "",
            "market_scope": STOCK_FINANCIAL_MARKET_SCOPE,
        }
    if capability_id in CONCEPT_VALUE_CAPTURE_CAPABILITIES:
        if scope.get("market_scope", CONCEPT_VALUE_MARKET_SCOPE) != CONCEPT_VALUE_MARKET_SCOPE:
            raise CaptureCheckpointError("概念指标补数仅支持沪深派生范围")
        scoped = {**scope, "market_scope": CONCEPT_VALUE_MARKET_SCOPE}
        return _concept_quote_repair_scope(scoped) if capability_id == "concepts.quotes.daily" else scoped
    if capability_id in CONCEPT_MEMBERSHIP_CAPTURE_CAPABILITIES:
        if scope.get("market_scope", CONCEPT_MEMBERSHIP_CAPTURE_SCOPE) != CONCEPT_MEMBERSHIP_CAPTURE_SCOPE:
            raise CaptureCheckpointError("概念成分补数仅支持沪深范围")
        if capability_id == "concepts.members":
            concept_id = str(scope.get("concept_id", "")).strip().upper()
            extra_fields = scope.keys() - {
                "concept_id", "trade_date", "market_scope", "source_manifest_sha256", "source_manifest_format",
            }
            try:
                trade_date = parse_date_text(str(scope.get("trade_date", "")).strip())
            except ValueError as exc:
                raise CaptureCheckpointError("概念成分补数的观察日期无效") from exc
            if not is_concept_id(concept_id) or trade_date is None or extra_fields:
                raise CaptureCheckpointError("概念成分补数必须指定单个概念和观察日期")
            normalized_member_scope: dict[str, object] = {
                "concept_id": concept_id,
                "trade_date": trade_date.isoformat(),
                "market_scope": CONCEPT_MEMBERSHIP_CAPTURE_SCOPE,
            }
            if "source_manifest_sha256" in scope:
                digest = scope["source_manifest_sha256"]
                if not is_member_source_sha256(digest):
                    raise CaptureCheckpointError("成分补数来源清单摘要必须是 SHA-256")
                normalized_member_scope["source_manifest_sha256"] = digest
            if "source_manifest_format" in scope:
                if "source_manifest_sha256" not in scope or scope["source_manifest_format"] != MEMBER_SOURCE_MANIFEST_FORMAT_V2:
                    raise CaptureCheckpointError("双编号成分补数必须指定 v2 清单格式和独立审核摘要")
                normalized_member_scope["source_manifest_format"] = MEMBER_SOURCE_MANIFEST_FORMAT_V2
            return normalized_member_scope
        return {**scope, "market_scope": CONCEPT_MEMBERSHIP_CAPTURE_SCOPE}
    if capability_id == "indexes.quotes.daily":
        request = IndexQuotesRequest(**scope)
        if request.freq.strip().lower() not in {"", "1d"} or not request.index_codes:
            raise ValueError("indexes.quotes.daily repair requires index_codes and freq=1d")
        start = parse_date_text((request.trade_date or request.start_date).strip())
        end = parse_date_text((request.trade_date or request.end_date).strip())
        if start is None or end is None or start > end:
            raise ValueError("indexes.quotes.daily repair requires trade_date or an ordered start_date and end_date")
        if request.count is not None:
            raise ValueError("indexes.quotes.daily repair covers every session in its fixed date scope and does not accept count")
        if request.limit <= 0:
            raise ValueError("indexes.quotes.daily repair scope.limit must be positive")
        normalized: dict[str, object] = {
            "index_codes": sorted(request.index_codes),
            **request.model_dump(include={"limit"}, exclude_defaults=True),
        }
        if start == end:
            normalized["trade_date"] = start.isoformat()
        else:
            normalized.update(start_date=start.isoformat(), end_date=end.isoformat())
        return normalized
    if capability_id != "stocks.quotes.intraday":
        return scope
    normalized = dict(scope)
    freq = str(normalized.get("freq", "1m")).strip().lower()
    if freq != "1m":
        raise ValueError("stocks.quotes.intraday repair scope.freq must be 1m")
    adjust = str(normalized.get("adjust", "none")).strip().lower()
    if adjust != "none":
        raise ValueError("stocks.quotes.intraday repair scope.adjust must be none")
    normalized["freq"] = "1m"
    normalized["adjust"] = "none"
    return normalized


def run_due_captures() -> tuple[dict[str, object], ...]:
    return QuoteMuxCaptureJob().run_due_captures()


def run_capture(capability_id: str) -> dict[str, object]:
    return QuoteMuxCaptureJob().run_capture(capability_id)


def run_repair(
    dataset: str,
    scope: dict[str, object],
    dataset_version: str = "",
    *,
    member_source_bundle: str | Path | None = None,
) -> dict[str, object]:
    return QuoteMuxCaptureJob().run_repair(
        dataset, scope, dataset_version, member_source_bundle=member_source_bundle,
    )


def reconcile_stale_capture_runs(started_before: datetime | None = None) -> dict[str, object]:
    """Fail orphaned running rows whose capability advisory lock is free."""
    return CaptureRunMaintenance().reconcile_stale_running(started_before)
