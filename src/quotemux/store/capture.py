from __future__ import annotations

import hashlib
import json
import os
import re
import time as time_module
from calendar import monthrange
from contextlib import contextmanager
from dataclasses import dataclass, replace
from datetime import date, datetime, time, timedelta
from typing import Callable, Iterator, Protocol, Sequence
from zoneinfo import ZoneInfo

import pandas as pd
import psycopg
from platform_models import IndexCatalogItem
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb

from quotemux.capabilities import (
    get_capability_config_root,
    is_independently_configurable_capability_id,
)
from quotemux.capabilities.inventory import list_capability_ids, package_orders
from quotemux.concepts import QuoteMuxConcepts
from quotemux.common import EXPECTED_INTRADAY_BAR_TIMES
from quotemux.fact_ref_writes import StockIntradayCommitUnknown, get_fact_ref_writer, write_stock_intraday
from quotemux.infra.common import format_date_value, format_datetime_value, normalize_stock_code
from quotemux.infra.db.client import execute_many, execute_sql, query_dataframe
from quotemux.infra.db.config import (
    DB_CONNECT_TIMEOUT,
    DB_HOST,
    DB_NAME,
    DB_PASSWORD,
    DB_PORT,
    DB_USER,
)
from quotemux.infra.db.reference_reads import (
    load_concept_catalog_frame,
    load_derivable_concept_ids_frame,
    load_index_catalog_frame,
    load_stock_active_codes_frame,
    load_trade_calendar_frame,
)
from quotemux.market_capital_flow import (
    MARKET_CAPITAL_FLOW_CAPABILITY,
    MARKET_CAPITAL_FLOW_SCOPE,
    market_capital_flow_closed_days,
    market_capital_flow_identity,
    market_capital_flow_rows,
)
from quotemux.news_scope import NEWS_CACHE_SCOPE, NEWS_CAPABILITY, news_request_identity
from quotemux.reports import ContractReport
from quotemux.research_rankings import (
    BROKER_PICKS_CAPABILITY,
    RANKING_CAPTURE_LIMIT,
    RANKING_CAPABILITIES,
    RANKING_SAMPLE_SCOPE,
    RESEARCH_REPORTS_CAPABILITY,
    ranking_request_identity,
)
from quotemux.stock_scope import CONCEPT_VALUE_MARKET_SCOPE, STOCK_FINANCIAL_MARKET_SCOPE, scoped_stock_item_code
from quotemux.requests.indexes import IndexMembersRequest, IndexQuotesRequest
from quotemux.requests.markets import TradingCalendarRequest
from quotemux.requests.stocks import StockDailySnapshotRequest, StockQuotesRequest
from quotemux.stock_scope import valid_stock_minute, intraday_daily_eligible, stock_daily_observed, stock_in_scope, stock_market_condition
from quotemux.source_packages.registry import get_default_source_package_registry
from quotemux.runtime_core.executor import SourceInstanceExecutor, run_fallback_chain_with_report
from quotemux.store.capture_gaps import CaptureGap, CaptureGapRepository
from quotemux.stock_reference_authority import LEGACY_CATALOG_REFRESH_PAUSED
from quotemux.store.default_update_policy import get_capability_update_policy_default
from quotemux.store.planner import CacheMissingPlanner, CacheMissingRange
from quotemux.store.postgres import (
    INDEX_CATALOG_OBSERVATION_PREFIX,
    INDEX_CATALOG_OBSERVATION_SOURCE,
    _ensure_schema,
    _CONCEPT_FLOW_CAPABILITIES,
    _policy_ignores_ttl,
    build_time_key,
    _field_values,
    _index_catalog_observation_receipt,
    _is_fresh,
    _is_index_catalog_observation_policy,
    _time_range_from_request,
    build_scope_identity,
    get_postgres_cache_store,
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
from quotemux.trading_sessions import (
    TRADING_SESSIONS_CAPABILITY,
    TRADING_SESSIONS_PROOF,
    trading_session_payloads,
    trading_session_request_codes,
)

CAPTURE_RUNNING = "running"
CAPTURE_SUCCESS = "success"
CAPTURE_PARTIAL = "partial"
CAPTURE_FAILED = "failed"
CAPTURE_SKIPPED = "skipped"
_CAPTURE_SCOPE_MARKERS = {
    MARKET_CAPITAL_FLOW_CAPABILITY: ("market_capital_flow_scope", MARKET_CAPITAL_FLOW_SCOPE),
    NEWS_CAPABILITY: ("news_stock_binding_scope", NEWS_CACHE_SCOPE),
    TRADING_SESSIONS_CAPABILITY: ("session_scope", TRADING_SESSIONS_PROOF),
    **dict.fromkeys(RANKING_CAPABILITIES, ("research_ranking_scope", RANKING_SAMPLE_SCOPE)),
}
_CHECKPOINT_GAP_FIELDS = {
    MARKET_CAPITAL_FLOW_CAPABILITY: "market_capital_flow_unresolved_batches",
    NEWS_CAPABILITY: "news_unresolved_batches",
    TRADING_SESSIONS_CAPABILITY: "trading_session_unresolved_batches",
    **dict.fromkeys(RANKING_CAPABILITIES, "ranking_unresolved_batches"),
}
_PLANNED_SCOPE_CAPABILITIES = RANKING_CAPABILITIES | {MARKET_CAPITAL_FLOW_CAPABILITY, TRADING_SESSIONS_CAPABILITY}
_MARKET_SCOPE_CAPABILITIES = {MARKET_CAPITAL_FLOW_CAPABILITY, TRADING_SESSIONS_CAPABILITY}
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
    refresh_ranking: bool = False
    refresh_sessions: bool = False
    refresh_market_capital_flow: bool = False


@dataclass(frozen=True)
class CaptureRequestPlan:
    capability_id: str
    planned_time: datetime
    manifest: dict[str, object]
    manifest_sha256: str


class CaptureCheckpointError(ValueError):
    """A persisted capture checkpoint cannot be resumed without ambiguity."""


class CapturePolicyUnavailable(ConnectionError):
    """Capture policy storage could not answer a lookup."""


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
    deferred_request_index: int | None = None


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
    if capability_id == TRADING_SESSIONS_CAPABILITY:
        return PROFILE_TRADING_SESSIONS_SNAPSHOT
    if capability_id.startswith("stocks.finance.") or capability_id in {"stocks.ownership.shareholders.top10", "stocks.ownership.shareholders.top10_float"}:
        return PROFILE_ACTIVE_STOCKS_RECENT_REPORT_PERIODS
    if capability_id.startswith("stocks.corporate_actions."):
        return PROFILE_CORPORATE_ACTIONS_RECENT_ANNOUNCEMENTS
    if capability_id.startswith("stocks.ownership."):
        return PROFILE_OWNERSHIP_RECENT_TRADING_DAYS
    if capability_id in {"stocks.research.reports", "stocks.research.surveys", RESEARCH_REPORTS_CAPABILITY}:
        return PROFILE_RESEARCH_RECENT_DATES
    if capability_id == BROKER_PICKS_CAPABILITY:
        return PROFILE_RESEARCH_RECENT_MONTHS
    if capability_id == NEWS_CAPABILITY:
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
_CAPTURE_SCHEMA_FAILED = False

_LEGACY_CAPTURE_ENABLED_OVERRIDES = {
    # Match the former shipped default only during provenance migration.
    "stocks.catalog": True,
    # This was enabled before the batch endpoint became the scheduled default.
    "stocks.indicators.money_flow": True,
}


def _ensure_capture_schema() -> bool:
    global _CAPTURE_SCHEMA_FAILED, _CAPTURE_SCHEMA_READY
    if _CAPTURE_SCHEMA_READY:
        return True
    if _CAPTURE_SCHEMA_FAILED:
        return False
    if not _ensure_schema():
        _CAPTURE_SCHEMA_FAILED = True
        return False
    for statement in CAPTURE_SCHEMA_SQL:
        if not execute_sql(statement):
            _CAPTURE_SCHEMA_FAILED = True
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
        _CAPTURE_SCHEMA_FAILED = True
        return False
    for statement in (
        "update capability_capture_policy set managed_by_default = false where managed_by_default is null",
        "alter table capability_capture_policy alter column managed_by_default set default true, alter column managed_by_default set not null",
    ):
        if not execute_sql(statement):
            _CAPTURE_SCHEMA_FAILED = True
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
            enabled = case
                when capability_capture_policy.managed_by_default
                    and excluded.capability_id = 'stocks.catalog'
                then false
                else capability_capture_policy.enabled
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
    _CAPTURE_SCHEMA_READY = ok
    _CAPTURE_SCHEMA_FAILED = not ok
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


def _require_active_capture(capability_id: str) -> None:
    # Never route historical V1 refresh plans through the local catalog reader.
    if get_capability_config_root(capability_id) == "stocks.catalog":
        raise CaptureCheckpointError(LEGACY_CATALOG_REFRESH_PAUSED)


def _policy_from_row(row: dict[str, object]) -> CapturePolicy:
    return CapturePolicy(
        capability_id=str(row["capability_id"]),
        enabled=bool(row["enabled"]) and row["capability_id"] != "stocks.catalog",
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


def _news_capture_identity(request: dict[str, object]) -> dict[str, object]:
    try:
        identity = news_request_identity(request)
    except ValueError as exc:
        raise CaptureCheckpointError(str(exc)) from exc
    if not identity["trade_date"] or not identity["limit"]:
        raise CaptureCheckpointError("新闻采集需要有效交易日和正的分页上限")
    return identity


def _ranking_capture_identity(capability_id: str, request: dict[str, object]) -> dict[str, object]:
    selectors = {"trade_month"} if capability_id == BROKER_PICKS_CAPABILITY else {"trade_date", "start_date", "end_date"}
    if request.keys() - (selectors | {"limit", "market_scope"}):
        raise CaptureCheckpointError(f"{capability_id} 请求包含不支持的范围字段")
    if request.get("market_scope", STOCK_FINANCIAL_MARKET_SCOPE) != STOCK_FINANCIAL_MARKET_SCOPE:
        raise CaptureCheckpointError(f"{capability_id} 采集仅支持沪深范围")
    try:
        return ranking_request_identity(capability_id, request)
    except ValueError as exc:
        raise CaptureCheckpointError(str(exc)) from exc


def _session_capture_codes(request: dict[str, object]) -> tuple[str, ...]:
    try:
        codes = trading_session_request_codes(request)
    except ValueError as exc:
        raise CaptureCheckpointError(str(exc)) from exc
    if not codes:
        raise CaptureCheckpointError("交易时段采集需要显式指定沪深股票代码")
    return codes


def _session_capture_identity(request: dict[str, object]) -> dict[str, object]:
    codes = _session_capture_codes(request)
    return {"codes": ",".join(codes), "market_scope": STOCK_FINANCIAL_MARKET_SCOPE}


def _market_capital_flow_capture_identity(request: dict[str, object]) -> dict[str, str]:
    try:
        return market_capital_flow_identity(request, datetime.now(ZoneInfo("Asia/Shanghai")).date())
    except ValueError as exc:
        raise CaptureCheckpointError(str(exc)) from exc


def _capture_scope_detail(capability_id: str) -> dict[str, str]:
    marker = _CAPTURE_SCOPE_MARKERS.get(capability_id)
    detail = {marker[0]: marker[1]} if marker is not None else {}
    if capability_id in _MARKET_SCOPE_CAPABILITIES:
        detail["market_scope"] = STOCK_FINANCIAL_MARKET_SCOPE
    return detail


def _has_current_capture_scope(run: CaptureRun) -> bool:
    return all(run.detail_json.get(key) == value for key, value in _capture_scope_detail(run.capability_id).items())


def _request_manifest(
    capability_id: str,
    planned_time: datetime,
    request_limit: int,
    requests: Sequence[CaptureRequest],
) -> dict[str, object]:
    root_capability_id = get_capability_config_root(capability_id)
    manifest = {
        "version": 1,
        "capability_id": root_capability_id,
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
    manifest.update(_capture_scope_detail(root_capability_id))
    return manifest


def _request_manifest_sha256(manifest: dict[str, object]) -> str:
    payload = json.dumps(manifest, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def _prioritize_recent_requests(requests: Sequence[CaptureRequest]) -> tuple[CaptureRequest, ...]:
    def request_date(request: CaptureRequest) -> str:
        identity = request.request_identity
        for key in ("trade_date", "end_date", "report_period", "announcement_date"):
            value = identity.get(key)
            if isinstance(value, (date, datetime)):
                return value.isoformat()
            if isinstance(value, str) and value:
                return value
        return ""

    # Stable sorting keeps the provider's order within the same date.
    return tuple(sorted(requests, key=request_date, reverse=True))


def _requests_from_manifest(
    capability_id: str,
    planned_time: datetime,
    manifest: dict[str, object],
    manifest_sha256: str,
) -> tuple[CaptureRequest, ...]:
    if _request_manifest_sha256(manifest) != manifest_sha256:
        raise CaptureCheckpointError("persisted request manifest hash mismatch")
    _require_active_capture(capability_id)
    version = manifest.get("version")
    if not isinstance(version, int) or isinstance(version, bool) or version != 1:
        raise CaptureCheckpointError("unsupported request manifest version")
    if manifest.get("capability_id") != get_capability_config_root(capability_id):
        raise CaptureCheckpointError("request manifest capability mismatch")
    if capability_id == NEWS_CAPABILITY and manifest.get("news_stock_binding_scope") != NEWS_CACHE_SCOPE:
        raise CaptureCheckpointError("新闻旧请求清单缺少当前沪深股票范围")
    if capability_id in RANKING_CAPABILITIES and manifest.get("research_ranking_scope") != RANKING_SAMPLE_SCOPE:
        raise CaptureCheckpointError("研究排行旧请求清单缺少当前沪深股票范围")
    if capability_id in _MARKET_SCOPE_CAPABILITIES and any(
        manifest.get(key) != value for key, value in _capture_scope_detail(capability_id).items()
    ):
        raise CaptureCheckpointError(f"{capability_id} 旧请求清单缺少当前沪深样本凭据")
    if manifest.get("planned_time") != _serialize_value(planned_time):
        raise CaptureCheckpointError("request manifest planned_time mismatch")
    rows = manifest.get("requests")
    if not isinstance(rows, list) or any(not isinstance(row, dict) for row in rows):
        raise CaptureCheckpointError("request manifest has invalid requests")
    if capability_id == "stocks.profile.name_history" and not rows:
        raise CaptureCheckpointError("更名历史请求清单为空")
    if capability_id == TRADING_SESSIONS_CAPABILITY and not rows:
        raise CaptureCheckpointError("交易时段请求清单没有显式沪深股票代码")
    request_limit = manifest.get("request_limit")
    if not isinstance(request_limit, int) or isinstance(request_limit, bool) or request_limit < 1:
        raise CaptureCheckpointError("request manifest has invalid request_limit")
    requests: list[CaptureRequest] = []
    seen_identities: set[str] = set()
    for row in rows:
        request_identity = row.get("request_identity")
        if row.get("capability_id") != get_capability_config_root(capability_id) or not isinstance(request_identity, dict):
            raise CaptureCheckpointError("request manifest request identity mismatch")
        if capability_id == "stocks.profile.name_history" and not stock_in_scope(request_identity.get("code")):
            raise CaptureCheckpointError("更名历史旧清单缺少有效沪深股票代码，请使用新计划")
        if capability_id == NEWS_CAPABILITY and _news_capture_identity(request_identity) != request_identity:
            raise CaptureCheckpointError("新闻请求清单包含未规范化的请求")
        if capability_id in RANKING_CAPABILITIES and _ranking_capture_identity(capability_id, request_identity) != request_identity:
            raise CaptureCheckpointError("研究排行请求清单包含未规范化的请求")
        if capability_id == TRADING_SESSIONS_CAPABILITY and _session_capture_identity(request_identity) != request_identity:
            raise CaptureCheckpointError("交易时段请求清单包含未规范化的请求")
        if capability_id == MARKET_CAPITAL_FLOW_CAPABILITY:
            identity = _market_capital_flow_capture_identity(request_identity)
            if identity != request_identity or identity["start_date"] != identity["end_date"]:
                raise CaptureCheckpointError("市场主力资金流请求清单包含未规范化的单日请求")
        identity_key = json.dumps(request_identity, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
        if identity_key in seen_identities:
            raise CaptureCheckpointError("request manifest contains duplicate request identities")
        seen_identities.add(identity_key)
        requests.append(CaptureRequest(capability_id, request_identity))
    return tuple(requests)


def _validate_capture_policy(policy: CapturePolicy) -> None:
    if policy.enabled:
        _require_active_capture(policy.capability_id)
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
            return None
        root_capability_id = get_capability_config_root(capability_id)
        frame = query_dataframe(
            """
            select capability_id, enabled, cadence, run_time, timezone, weekday,
                   month, month_day, scope_profile, window_count, batch_size, notes
            from capability_capture_policy
            where capability_id = %s
            """,
            (root_capability_id,),
        )
        if _is_empty_dataframe(frame):
            return None
        return _policy_from_row(frame.iloc[0].to_dict())

    def update(self, policy: CapturePolicy) -> bool:
        if policy.enabled:
            _require_active_capture(policy.capability_id)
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


_DUE_CAPTURE_OWNER = re.compile(r"due-owner\.[A-Za-z0-9]{10}")


def _validate_due_capture_owner(due_owner: str) -> None:
    if not isinstance(due_owner, str) or _DUE_CAPTURE_OWNER.fullmatch(due_owner) is None:
        raise ValueError("invalid scheduled capture owner")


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


def _has_scheduled_concept_quote_failure(run: CaptureRun) -> bool:
    """Check that a failed scheduled run has a complete, partitioned request window."""
    detail = run.detail_json
    count = detail.get("request_total")
    counts = (
        count,
        detail.get("request_start_index"),
        detail.get("request_next_index"),
        detail.get("completed_request_count"),
        run.row_count,
        run.coverage_count,
    )
    if (
        run.capability_id != "concepts.quotes.daily"
        or run.status != CAPTURE_FAILED
        or detail.get("mode") != "scheduled"
        or detail.get("market_scope") != CONCEPT_VALUE_MARKET_SCOPE
        or not _has_terminal_checkpoint_result(run)
        or not isinstance(run.error_message, str)
        or run.error_message == ""
        or not all(type(value) is int and value >= 0 for value in counts)
        or count == 0
        or detail["request_start_index"] != 0
        or detail["request_next_index"] != count
        or detail["completed_request_count"] != count
    ):
        return False

    receipts = detail.get("snapshot_receipts", [])
    partial = detail.get("partial_batches")
    failed = detail.get("failed_batches")
    if (
        not isinstance(receipts, list)
        or not isinstance(partial, list)
        or not isinstance(failed, list)
        or not failed
    ):
        return False

    outcomes: dict[str, set[str]] = {}
    proof_rows = 0
    proof_coverage = 0
    aggregate_failure_seen = False

    def add_identity(value: object, kind: str) -> bool:
        try:
            day = _scheduled_concept_quote_day(value)
        except CaptureCheckpointError:
            return False
        kinds = outcomes.setdefault(day, set())
        if kinds:
            return False
        kinds.add(kind)
        return True

    for receipt in receipts:
        if not isinstance(receipt, dict) or "scheduled_concept_quote_coverage" not in receipt:
            return False
        proof = receipt["scheduled_concept_quote_coverage"]
        if (
            not isinstance(proof, dict)
            or set(proof) != {"version", "row_count", "coverage_count"}
            or proof.get("version") != _SCHEDULED_CONCEPT_QUOTE_COVERAGE_VERSION
            or type(proof.get("row_count")) is not int
            or proof["row_count"] <= 0
            or type(proof.get("coverage_count")) is not int
            or proof["coverage_count"] <= 0
            or not add_identity(receipt.get("request_identity"), "success")
        ):
            return False
        proof_rows += proof["row_count"]
        proof_coverage += proof["coverage_count"]

    for batches, is_failure in ((partial, False), (failed, True)):
        for batch in batches:
            if not isinstance(batch, dict) or not isinstance(batch.get("error"), str) or batch["error"] == "":
                return False
            identity = batch.get("request_identity")
            # An empty identity is an aggregate failure emitted after every request
            # completed. It does not count as a request outcome.
            if identity == {}:
                if (
                    not is_failure
                    or aggregate_failure_seen
                    or (run.row_count > 0 and run.coverage_count > 0)
                ):
                    return False
                aggregate_failure_seen = True
                continue
            if not add_identity(identity, "partial" if not is_failure else "failed"):
                return False

    return (
        len(outcomes) == count
        and proof_rows == run.row_count
        and proof_coverage == run.coverage_count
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

    def list_due_concept_quote_runs(self, due_owner: str) -> tuple[CaptureRun, ...]:
        """Read at most two runs for one owner so duplicate owner bindings fail closed."""
        _validate_due_capture_owner(due_owner)
        try:
            with psycopg.connect(
                host=DB_HOST,
                port=DB_PORT,
                dbname=DB_NAME,
                user=DB_USER,
                password=DB_PASSWORD,
                connect_timeout=DB_CONNECT_TIMEOUT,
                row_factory=dict_row,
            ) as connection, connection.cursor() as cursor:
                cursor.execute("set transaction read only")
                cursor.execute("set local statement_timeout = '5s'")
                rows = cursor.execute(
                    """
                    select id, capability_id, status, planned_time, started_at, finished_at,
                           row_count, coverage_count, error_message, detail_json
                    from capability_capture_runs
                    where detail_json ->> 'due_capture_owner' = %s
                    order by started_at desc, id desc
                    limit 2
                    """,
                    (due_owner,),
                ).fetchall()
        except psycopg.Error:
            return ()
        return tuple(_run_from_row(row) for row in rows)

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
        if not _ensure_capture_schema():
            return None
        root_capability_id = get_capability_config_root(capability_id)
        marker = _CAPTURE_SCOPE_MARKERS.get(root_capability_id) if root_capability_id in _PLANNED_SCOPE_CAPABILITIES else None
        frame = query_dataframe(
            """
            select id, capability_id, status, planned_time, started_at, finished_at,
                   row_count, coverage_count, error_message, detail_json
            from capability_capture_runs
            where capability_id = %s and planned_time = %s
              and (not %s or (
                detail_json ->> 'mode' is distinct from 'repair'
                and (status <> 'skipped' or detail_json ->> 'reason' is distinct from 'advisory_lock_busy')
              ))
              and (not %s or detail_json ->> cast(%s as text) = %s)
              and (not %s or detail_json ->> 'market_scope' = %s)
            order by started_at desc, id desc
            limit 1
            """,
            (
                root_capability_id, planned_time, root_capability_id in _CAPTURE_SCOPE_MARKERS,
                marker is not None, *(marker or ("", "")),
                root_capability_id in _MARKET_SCOPE_CAPABILITIES, STOCK_FINANCIAL_MARKET_SCOPE,
            ),
        )
        if _is_empty_dataframe(frame):
            return None
        return _run_from_row(frame.iloc[0].to_dict())

    def latest_for_capability(self, capability_id: str) -> CaptureRun | None:
        if not _ensure_capture_schema():
            return None
        root_capability_id = get_capability_config_root(capability_id)
        marker = _CAPTURE_SCOPE_MARKERS.get(root_capability_id) if root_capability_id in _PLANNED_SCOPE_CAPABILITIES else None
        frame = query_dataframe(
            """
            select id, capability_id, status, planned_time, started_at, finished_at,
                   row_count, coverage_count, error_message, detail_json
            from capability_capture_runs
            where capability_id = %s
              and (not %s or (
                detail_json ->> 'mode' is distinct from 'repair'
                and (status <> 'skipped' or detail_json ->> 'reason' is distinct from 'advisory_lock_busy')
              ))
              and (not %s or detail_json ->> cast(%s as text) = %s)
              and (not %s or detail_json ->> 'market_scope' = %s)
            order by started_at desc, id desc
            limit 1
            """,
            (
                root_capability_id, root_capability_id in _CAPTURE_SCOPE_MARKERS,
                marker is not None, *(marker or ("", "")),
                root_capability_id in _MARKET_SCOPE_CAPABILITIES, STOCK_FINANCIAL_MARKET_SCOPE,
            ),
        )
        return None if _is_empty_dataframe(frame) else _run_from_row(frame.iloc[0].to_dict())

    def count_failed_for_retry_day(self, capability_id: str, retry_day: str, planned_time: datetime) -> int:
        if not _ensure_capture_schema():
            return 0
        root_capability_id = get_capability_config_root(capability_id)
        marker = _CAPTURE_SCOPE_MARKERS.get(root_capability_id)
        frame = query_dataframe(
            """
            select count(*) as run_count
            from capability_capture_runs
            where capability_id = %s and status in ('failed', 'partial')
              and (not %s or (
                detail_json ->> %s::text = %s
                and detail_json ->> 'mode' is distinct from 'repair'
              ))
              and (not %s or detail_json ->> 'market_scope' = %s)
              and (not %s or planned_time = %s)
              -- Match _has_pending_request_checkpoint. Missing evidence counts as failure.
              and (
                status = 'partial'
                and detail_json ->> 'mode' = 'scheduled'
                and jsonb_typeof(detail_json -> 'request_manifest_sha256') = 'string'
                and jsonb_typeof(detail_json -> 'request_next_index') = 'number'
                and jsonb_typeof(detail_json -> 'request_total') = 'number'
                and detail_json ->> 'request_next_index' ~ '^[0-9]+$'
                and detail_json ->> 'request_total' ~ '^[0-9]+$'
                and (detail_json -> 'request_next_index') < (detail_json -> 'request_total')
                and jsonb_typeof(detail_json -> 'partial_batches') = 'array'
                and detail_json -> 'partial_batches' -> 1 is null
                and detail_json #>> '{partial_batches,0,checkpoint}' = 'pending'
                and jsonb_typeof(detail_json #> '{partial_batches,0,next_request_index}') = 'number'
                and detail_json #>> '{partial_batches,0,next_request_index}' = detail_json ->> 'request_next_index'
                and coalesce(detail_json -> 'failed_batches', '[]'::jsonb) = '[]'::jsonb
              ) is not true
              and (detail_json ->> 'retry_day' = %s or (planned_time = %s and detail_json ->> 'retry_day' is null))
            """,
            (
                root_capability_id, marker is not None, *(marker or ("", "")),
                root_capability_id in _MARKET_SCOPE_CAPABILITIES, STOCK_FINANCIAL_MARKET_SCOPE,
                root_capability_id in _PLANNED_SCOPE_CAPABILITIES, planned_time, retry_day, planned_time,
            ),
        )
        if _is_empty_dataframe(frame):
            return 0
        return int(frame.iloc[0].to_dict().get("run_count", 0) or 0)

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
        frame = query_dataframe(
            f"""
            select id, capability_id, status, planned_time, started_at, finished_at,
                   row_count, coverage_count, error_message, detail_json
            from capability_capture_runs
            where {" and ".join(clauses)}
            order by capability_id asc, started_at asc
            """,
            tuple(params),
        )
        if _is_empty_dataframe(frame):
            return ()
        return tuple(_run_from_row(row) for row in frame.to_dict("records"))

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
        if (
            run.status != CAPTURE_RUNNING or run.finished_at is not None
            or status not in {CAPTURE_SUCCESS, CAPTURE_PARTIAL, CAPTURE_FAILED}
            or run.detail_json.get("due_capture_owner") != detail_json.get("due_capture_owner")
        ):
            raise CaptureCheckpointError("capture terminal status or owner mismatch")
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
                      and started_at = %s
                      and (detail_json ->> 'due_capture_owner') is not distinct from %s
                    returning id, capability_id, status, planned_time, started_at, finished_at,
                              row_count, coverage_count, error_message, detail_json,
                              detail_json = %s::jsonb as matching_detail
                    """,
                    (
                        status, row_count, coverage_count, error_message, detail,
                        run.id, run.capability_id, run.planned_time, run.started_at,
                        run.detail_json.get("due_capture_owner"), detail,
                    ),
                ).fetchone()
                if row is None:
                    raise CaptureCheckpointError("capture terminal status could not be confirmed")
                stored = _run_from_row(row)
                if (
                    stored.id != run.id or stored.capability_id != run.capability_id
                    or stored.planned_time != run.planned_time or stored.started_at != run.started_at
                    or stored.finished_at is None or stored.status != status
                    or stored.row_count != row_count or stored.coverage_count != coverage_count
                    or stored.error_message != error_message or row["matching_detail"] is not True
                ):
                    raise CaptureCheckpointError("capture terminal status did not match the finished run")
        except psycopg.Error as exc:
            raise CaptureCheckpointError("capture terminal status could not be saved") from exc
        return stored

    def update_progress(self, run_id: int, detail_json: dict[str, object]) -> bool:
        """Persist an in-flight checkpoint without changing the terminal status."""
        if not _ensure_capture_schema():
            return False
        return execute_sql(
            """
            update capability_capture_runs
            set detail_json = %s
            where id = %s and status = 'running' and finished_at is null
              and (detail_json ->> 'due_capture_owner') is not distinct from %s
            """,
            (Jsonb(detail_json), run_id, detail_json.get("due_capture_owner")),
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

    @staticmethod
    def _storage_capability_id(root_capability_id: str) -> str:
        # Preserve historical manifests at their original immutable keys.
        marker = _CAPTURE_SCOPE_MARKERS.get(root_capability_id)
        return f"{root_capability_id}:{marker[1]}" if marker is not None else root_capability_id

    def get(self, capability_id: str, planned_time: datetime) -> CaptureRequestPlan | None:
        if not _ensure_capture_schema():
            raise RuntimeError("capture schema 初始化失败")
        root_capability_id = get_capability_config_root(capability_id)
        frame = query_dataframe(
            """
            select capability_id, planned_time, manifest, manifest_sha256
            from capability_capture_request_plans
            where capability_id = %s and planned_time = %s
            limit 1
            """,
            (self._storage_capability_id(root_capability_id), planned_time),
        )
        if _is_empty_dataframe(frame):
            return None
        row = frame.iloc[0].to_dict()
        manifest = row["manifest"]
        if isinstance(manifest, str):
            manifest = json.loads(manifest)
        if not isinstance(manifest, dict):
            raise CaptureCheckpointError("persisted request manifest is not an object")
        return CaptureRequestPlan(
            capability_id=root_capability_id,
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
                self._storage_capability_id(root_capability_id),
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
    """Exclude capture work while a deployment changes the provider service."""
    try:
        connection = _connect_capture_lock_database()
    except psycopg.Error as exc:
        raise CaptureMaintenanceBusy(
            "capture advisory lock database is unavailable"
        ) from exc
    try:
        connection.autocommit = True
        persisted = connection.execute(
            "select capability_id from capability_capture_policy"
        ).fetchall()
        capabilities = {row["capability_id"] for row in persisted}
        capabilities.update(spec.capability_id for spec in DEFAULT_CAPTURE_POLICY_SPECS)
        capabilities.update(
            get_capability_config_root(capability) for capability in tuple(capabilities)
        )
        for capability in sorted(capabilities):
            result = connection.execute(_CAPTURE_LOCK_SQL, (capability,)).fetchone()
            if result is None or result["locked"] is not True:
                raise CaptureMaintenanceBusy(
                    f"capture advisory lock is active: {capability}"
                )
    except psycopg.Error as exc:
        connection.close()
        raise CaptureMaintenanceBusy(
            "capture advisory lock database is unavailable"
        ) from exc
    except BaseException:
        connection.close()
        raise
    try:
        yield
    finally:
        connection.close()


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
    return tuple(
        code
        for row in frame.to_dict("records")
        for code in (str(row["code"]).strip(),)
        if code and stock_in_scope(code)
    )


def _intraday_missing_stock_codes(trade_date: str) -> tuple[str, ...]:
    frame = query_dataframe(
        f"""
        with expected_codes as (
            select distinct daily.code
            from fact.stock_daily_1d daily
            where daily.trade_date = %s
              and {intraday_daily_eligible("daily")}
        ), standard_coverage as (
            select code, count(distinct bars.bar_time) as bar_count
            from fact.stock_bar_1m bars
            where bar_time >= %s::date
              and {stock_market_condition("bars")}
              and bar_time < %s::date + interval '1 day'
              and {valid_stock_minute("bars")}
            group by code
        )
        select expected.code
        from expected_codes expected
        left join standard_coverage coverage on coverage.code = expected.code
        where coalesce(coverage.bar_count, 0) < 240
        order by expected.code
        """,
        (trade_date, trade_date, trade_date),
    )
    if _is_empty_dataframe(frame):
        return ()
    return tuple(str(row["code"]) for row in frame.to_dict("records") if str(row["code"]) != "")


def _intraday_missing_universe_dates(trading_days: Sequence[str]) -> tuple[str, ...]:
    if trading_days == ():
        return ()
    frame = query_dataframe(
        f"""
        select requested.trade_date
        from unnest(%s::date[]) as requested(trade_date)
        left join fact.stock_daily_1d daily
          on daily.trade_date = requested.trade_date
         and {intraday_daily_eligible("daily")}
        group by requested.trade_date
        having count(daily.code) = 0
        order by requested.trade_date
        """,
        (list(trading_days),),
    )
    if _is_empty_dataframe(frame):
        return ()
    return tuple(format_date_value(row["trade_date"]) for row in frame.to_dict("records") if format_date_value(row["trade_date"]) != "")


def _intraday_start_day(identity: dict[str, object]) -> str:
    return format_date_value(identity.get("start_date") or identity.get("trade_date") or identity.get("start_time"))[:10]


def _intraday_request_identity(codes: Sequence[str], trade_date: str) -> dict[str, object]:
    return {
        "codes": list(codes),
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
        # Capture-gap rows can predate the current SH/SZ scope filter. Keep a
        # defensive boundary here so stale BSE/HK/B-share rows can never reach
        # a provider request, even if they were persisted by an older runtime.
        if not stock_in_scope(gap.code, gap.market):
            continue
        codes_by_date.setdefault(gap.trade_date, []).append(gap.code)
    requests: list[CaptureRequest] = []
    for trade_date in sorted(codes_by_date, reverse=True):
        for batch in _chunk(tuple(dict.fromkeys(codes_by_date[trade_date])), policy.batch_size):
            requests.append(CaptureRequest(policy.capability_id, _intraday_request_identity(batch, trade_date)))
    return tuple(requests)


def _index_codes() -> tuple[str, ...]:
    frame = load_index_catalog_frame([])
    if _is_empty_dataframe(frame):
        return ()
    return tuple(str(row["index_code"]) for row in frame.to_dict("records") if str(row["index_code"]) != "")


def _scope_identities(capability_id: str, request_identity: dict[str, object]) -> tuple[str, ...]:
    policy = get_postgres_cache_store().get_policy(capability_id)
    if policy is None:
        return ("",)
    if policy.request_scope_fields == ():
        return ("",)
    if capability_id == "stocks.quotes.auctions" and request_identity.get("code") == "" and not request_identity.get("codes"):
        # PostgreSQL retains empty fields in the market-wide scope key.
        return (build_scope_identity(request_identity, policy.request_scope_fields),)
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
    policy = get_postgres_cache_store().get_policy(capability_id)
    if policy is None:
        return ()
    time_start, time_end = _time_range_from_request(request_identity)
    now = datetime.now()
    coverage_ranges: list[CacheMissingRange] = []
    for scope_identity in _scope_identities(capability_id, request_identity):
        coverages = get_postgres_cache_store().coverage.find_for_scope(capability_id, scope_identity)
        for coverage in coverages:
            if not _is_fresh(policy, coverage.fresh_until, now):
                continue
            if coverage.time_end < time_start or coverage.time_start > time_end:
                continue
            if capability_id in _CONCEPT_FLOW_CAPABILITIES:
                if coverage.row_count <= 0:
                    continue
                if not coverage.source_json.get("concept_flow_actual_days"):
                    # Old coverage recorded requested bounds even for sparse results.
                    # Reconstruct only the dates backed by usable, unexpired rows.
                    concept = request_identity.get("concept_id", "")
                    prefix = build_scope_identity(request_identity, ("concept_id",)) if concept else ""
                    payloads = get_postgres_cache_store().rows.read(
                        capability_id, max(time_start, coverage.time_start), min(time_end, coverage.time_end),
                        _policy_ignores_ttl(policy), prefix,
                    )
                    days = {
                        build_time_key(row, policy.time_field) for row in payloads
                        if row.get("scope") == request_identity.get("scope")
                        and (not concept or row.get("concept_id") == concept)
                        and any(row.get(field) is not None for field in ("inflow", "outflow", "net_inflow"))
                    }
                    coverage_ranges.extend(CacheMissingRange(day, day) for day in sorted(days))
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


def _concept_daily_fact_missing(trade_date: str) -> bool:
    expected_ids = _derivable_concept_ids(trade_date)
    if expected_ids == ():
        return False
    frame = query_dataframe(
        """
        select concept_id
        from fact.concept_daily_1d
        where trade_date = %s::date
          and concept_id = any(%s)
          and amount is not null
          and pct_chg is not null
        """,
        (trade_date, list(expected_ids)),
    )
    actual_ids = set() if _is_empty_dataframe(frame) else {str(row["concept_id"]) for row in frame.to_dict("records")}
    return actual_ids != set(expected_ids)


def _complete_stock_daily_count(trade_date: str, expected_codes: Sequence[str] = ()) -> int:
    actual_trade_date = format_date_value(trade_date)
    if actual_trade_date == "":
        return 0
    frame = query_dataframe(
        f"""
        select count(*) as row_count
        from fact.stock_daily_1d daily
        where trade_date = %s::date
          and {stock_market_condition("daily")}
          and {stock_daily_observed("daily")}
          and (%s or daily.code = any(%s::character(6)[]))
          and open is not null
          and high is not null
          and low is not null
          and close is not null
          and pre_close is not null
          and pct_chg is not null
          and volume is not null
          and amount is not null
        """,
        (actual_trade_date, not expected_codes, list(expected_codes)),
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
              and {stock_daily_observed("daily")}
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
    expected_codes = _active_stock_codes(trade_date)
    actual_count = _complete_stock_daily_count(trade_date, expected_codes)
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


def _derivable_concept_ids(trade_date: str, concept_ids: Sequence[str] | None = None) -> tuple[str, ...]:
    requested_ids = list(dict.fromkeys(concept_ids or _concept_ids()))
    frame = load_derivable_concept_ids_frame(requested_ids, trade_date)
    if _is_empty_dataframe(frame):
        return ()
    return tuple(str(row["concept_id"]) for row in frame.to_dict("records") if str(row["concept_id"]) != "")


def _missing_derivable_concept_ids(items: Sequence[object], expected_ids: Sequence[str]) -> tuple[str, ...]:
    complete_ids = {
        str(getattr(item, "concept_id", ""))
        for item in items
        if getattr(item, "amount", None) is not None and getattr(item, "pct_chg", None) is not None
    }
    return tuple(sorted(set(expected_ids) - complete_ids))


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
    index_codes = _index_codes()
    return tuple(
        CaptureRequest(capability_id, {"index_code": index_code, "trade_date": trade_date})
        for trade_date in trading_days
        for index_code in index_codes
        if _single_date_missing(capability_id, {"index_code": index_code, "trade_date": trade_date})
    )


def _concept_member_requests(policy: CapturePolicy, capability_id: str, now: datetime) -> tuple[CaptureRequest, ...]:
    trading_days = _recent_trading_days(policy.window_count, now)
    if trading_days == ():
        return ()
    concept_ids = _concept_ids()
    return tuple(
        CaptureRequest(capability_id, {"concept_id": concept_id, "trade_date": trade_date})
        for trade_date in trading_days
        for concept_id in concept_ids
    )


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
    _require_active_capture(capability_id)
    start_date, end_date = _date_window(policy, now)
    identities = {
        "futures.contracts.catalog": {"codes": [], "include_expired": False},
        "futures.contracts.main_mapping": {"codes": []},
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
        trading_days = _recent_trading_days(1, now)
        codes = _active_stock_codes(trading_days[-1]) if trading_days != () else ()
        if capability_id == "stocks.profile.name_history":
            return tuple(
                CaptureRequest(capability_id, {"code": code, "start_date": "", "end_date": ""})
                for code in codes
            )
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


def _market_capital_flow_requests(policy: CapturePolicy, now: datetime) -> tuple[CaptureRequest, ...]:
    latest_day = now.date() if now.time() >= CAPTURE_MARKET_DATA_READY_TIME else now.date() - timedelta(days=1)
    recent_days = _recent_trading_days(policy.window_count, now)
    first_day = latest_day - timedelta(days=policy.window_count - 1)
    if recent_days:
        first_day = min(first_day, date.fromisoformat(recent_days[0]))
    start, end = first_day.isoformat(), latest_day.isoformat()
    closed = market_capital_flow_closed_days(start, end)
    days = {
        (first_day + timedelta(days=offset)).isoformat()
        for offset in range((latest_day - first_day).days + 1)
    } - closed
    if not days:
        return ()
    identity = market_capital_flow_identity({"start_date": start, "end_date": end})
    read = get_postgres_cache_store().read(MARKET_CAPITAL_FLOW_CAPABILITY, identity)
    observed = market_capital_flow_rows(read.items, start, end, closed)
    return tuple(
        CaptureRequest(MARKET_CAPITAL_FLOW_CAPABILITY, market_capital_flow_identity({"trade_date": day}))
        for day in sorted(days - observed.keys(), reverse=True)
    )


def _market_recent_trading_day_requests(policy: CapturePolicy, capability_id: str, now: datetime) -> tuple[CaptureRequest, ...]:
    start_date, end_date = _date_window(policy, now)
    recent_days = _recent_trading_days(policy.window_count, now)
    if capability_id == "concepts.indicators.money_flow.snapshot":
        request_scope = {"scope": "concept", "limit": 10000, "offset": 0}
        return tuple(
            CaptureRequest(capability_id, {"trade_date": trade_date, **request_scope})
            for trade_date in recent_days
            if _single_date_missing(capability_id, {"trade_date": trade_date, **request_scope})
        )
    identities = {
        "markets.connect.capital_flow": {"trade_date": "", "start_date": start_date, "end_date": end_date},
        "markets.connect.quotas": {"trade_date": "", "start_date": start_date, "end_date": end_date, "market_type": ""},
        "markets.connect.active_top10": {"trade_date": "", "start_date": start_date, "end_date": end_date, "market_type": "", "limit": 10000},
        "markets.events.block_trades": {"trade_date": "", "start_date": start_date, "end_date": end_date, "code": "", "limit": 10000},
        "markets.participants.dragon_tiger": {"trade_date": "", "start_date": start_date, "end_date": end_date, "code": "", "limit": 10000},
        "markets.participants.dragon_tiger.institutions": {"trade_date": "", "start_date": start_date, "end_date": end_date, "code": "", "limit": 10000},
        "markets.participants.hot_money.details": {"trade_date": "", "start_date": start_date, "end_date": end_date, "name": "", "limit": 10000, "offset": 0},
    }
    if capability_id == "markets.trading.open_auctions":
        return tuple(
            CaptureRequest(capability_id, {"codes": "", "trade_date": trade_date})
            for trade_date in recent_days
            if _single_date_missing(capability_id, {"codes": "", "trade_date": trade_date})
        )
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
    requests: list[CaptureRequest] = []
    for concept_id in _concept_ids():
        request_identity = {"concept_id": concept_id, "start_date": trading_days[0], "end_date": trading_days[-1]}
        _append_missing_range_requests(requests, capability_id, request_identity, trading_days)
    return tuple(requests)


def _concept_money_flow_requests(policy: CapturePolicy, capability_id: str, now: datetime) -> tuple[CaptureRequest, ...]:
    trading_days = _recent_trading_days(policy.window_count, now)
    if trading_days == ():
        return ()
    requests: list[CaptureRequest] = []
    for concept_id in _concept_ids():
        request_identity = {"concept_id": concept_id, "trade_date": "", "start_date": trading_days[0], "end_date": trading_days[-1], "scope": "concept"}
        _append_missing_range_requests(requests, capability_id, request_identity, trading_days)
    return tuple(requests)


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
        return _missing_ranking_samples(
            capability_id, tuple({"start_date": first, "end_date": last} for first, last in ranges),
        )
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
    return _missing_ranking_samples(
        capability_id, tuple({"trade_month": month} for month in _recent_months(policy.window_count, now)),
    )


def _missing_ranking_samples(capability_id: str, selections: Sequence[dict[str, object]]) -> tuple[CaptureRequest, ...]:
    store = get_postgres_cache_store()
    requests: list[CaptureRequest] = []
    for selection in selections:
        identity = ranking_request_identity(capability_id, {**selection, "limit": RANKING_CAPTURE_LIMIT})
        read = store.read(capability_id, identity)
        if not read.hit or not read.items:
            requests.append(CaptureRequest(capability_id, identity))
    return tuple(requests)


def _stock_reference_requests(policy: CapturePolicy, capability_id: str, now: datetime) -> tuple[CaptureRequest, ...]:
    if capability_id == "stocks.reference.bse_code_mappings":
        return (CaptureRequest(capability_id, {"old_code": "", "new_code": "", "status": ""}),)
    if capability_id == "stocks.reference.hk_connect_targets":
        return (CaptureRequest(capability_id, {"direction": "", "status": "", "effective_date": ""}),)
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
    _require_active_capture(policy.capability_id)
    if policy.capability_id == MARKET_CAPITAL_FLOW_CAPABILITY:
        return _market_capital_flow_requests(policy, now)
    if policy.capability_id == TRADING_SESSIONS_CAPABILITY:
        raise CaptureCheckpointError("交易时段采集需要显式指定沪深股票代码")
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
        requests = _single_entity_snapshot_requests(policy, policy.capability_id, now)
        if policy.capability_id == "stocks.profile.name_history" and not requests:
            raise CaptureCheckpointError("更名历史缺少交易日或有效沪深股票名单")
        return requests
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
    if not policy.enabled or policy.capability_id == "stocks.catalog":
        return False
    planned_time = _scheduled_time(policy, now)
    if planned_time is None:
        return False
    previous = runs.latest_for_planned_time(policy.capability_id, planned_time)
    if previous is not None and not _has_current_capture_scope(previous):
        return True
    if policy.capability_id == "concepts.quotes.daily" and previous is not None and previous.status == CAPTURE_SUCCESS:
        try:
            return not _has_scheduled_concept_quote_coverage(previous)
        except CaptureCheckpointError:
            return True
    if previous is not None and previous.status in {CAPTURE_FAILED, CAPTURE_PARTIAL} and not _has_pending_request_checkpoint(previous):
        retry_day = _policy_local_now(policy, now).date().isoformat()
        count_failed = getattr(runs, "count_failed_for_retry_day", None)
        if callable(count_failed) and count_failed(policy.capability_id, retry_day, planned_time) >= 2:
            return False
    return previous is None or previous.status in {CAPTURE_PARTIAL, CAPTURE_FAILED, CAPTURE_SKIPPED}


def _clean_member_progress(run: CaptureRun, total: int, limit: int) -> bool:
    """Check one completed prefix of the immutable membership request window."""
    detail = run.detail_json
    if not isinstance(detail, dict):
        return False
    start = detail.get("request_start_index")
    end = detail.get("request_next_index")
    completed = detail.get("completed_request_count")
    if (
        any(type(value) is not int for value in (start, end, completed, detail.get("request_total"), detail.get("request_limit")))
        or detail["request_total"] != total or detail["request_limit"] != limit
        or not 0 <= start < end < total or completed != end - start or completed > limit
        or detail.get("phase") != "后处理" or detail.get("failed_batches") != []
        or not _has_pending_request_checkpoint(run)
    ):
        return False
    marker = detail["partial_batches"][0]
    if (type(marker.get("request_total")) is not int
            or marker != {"checkpoint": "pending", "next_request_index": end, "request_total": total}):
        return False
    parent_id = detail.get("checkpoint_source_run_id")
    if (start == 0 and parent_id is not None) or (
        start > 0 and (type(parent_id) is not int or not 0 < parent_id < run.id)
    ):
        return False
    # Only terminal scheduled receipts can establish a clean prefix.
    fields = {
        "mode", "phase", "request_manifest_sha256", "request_total", "request_limit",
        "request_start_index", "request_next_index", "completed_request_count",
        "partial_batches", "failed_batches",
    }
    if start:
        fields.add("checkpoint_source_run_id")
    if "automatic_retry" in detail or "retry_day" in detail:
        retry_day = detail.get("retry_day")
        if detail.get("automatic_retry") is not True or not isinstance(retry_day, str):
            return False
        try:
            retry_date = date.fromisoformat(retry_day)
        except ValueError:
            return False
        if retry_date.isoformat() != retry_day or retry_date < run.planned_time.date():
            return False
        fields.update(("automatic_retry", "retry_day"))
    if completed == limit:
        if "checkpoint_window" in detail:
            if (
                not start or detail["checkpoint_window"] is not True or "automatic_retry" in detail
                or any(type(detail.get(key)) is not int or detail[key] != parent_id
                       for key in ("source_run_id", "resume_source_run_id"))
            ):
                return False
            fields.update(("checkpoint_window", "source_run_id", "resume_source_run_id"))
        return detail.keys() == fields

    # Named resumes cannot produce deadline-shortened windows.
    if "deadline_deferred_request_index" in detail:
        deferred = detail["deadline_deferred_request_index"]
        if type(deferred) is not int or deferred != end:
            return False
        fields.add("deadline_deferred_request_index")
    elif not start or detail.get("automatic_retry") is not True:
        # Earlier due passes recorded the retry day and parent, but not the
        # deadline stop. Accept only that exact historical receipt shape.
        return False
    return detail.keys() == fields


def _has_pending_request_checkpoint(run: CaptureRun) -> bool:
    detail = run.detail_json
    partial_batches = detail.get("partial_batches")
    return (
        run.status == CAPTURE_PARTIAL
        and _has_current_capture_scope(run)
        and detail.get("mode") == "scheduled"
        and isinstance(detail.get("request_manifest_sha256"), str)
        and type(detail.get("request_total")) is int
        and type(detail.get("request_next_index")) is int
        and 0 <= detail["request_next_index"] < detail["request_total"]
        and isinstance(partial_batches, list)
        and len(partial_batches) == 1
        and isinstance(partial_batches[0], dict)
        and partial_batches[0].get("checkpoint") == "pending"
        and type(partial_batches[0].get("next_request_index")) is int
        and partial_batches[0]["next_request_index"] == detail["request_next_index"]
        and detail.get("failed_batches", []) == []
    )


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


RUNTIME_METHODS: dict[str, tuple[str, str]] = {
    # The public facade is a strict local read.  Capture alone is allowed to
    # invoke the provider and publish a new immutable catalog snapshot.
    "futures.contracts.catalog": ("futures", "capture_contract_catalog"),
    "futures.contracts.main_mapping": ("futures", "get_main_contract_mappings"),
    "concepts.catalog": ("concepts", "get_catalog"),
    "concepts.indicators.money_flow": ("concepts", "get_money_flow"),
    "concepts.indicators.money_flow.snapshot": ("concepts", "get_market_money_flow"),
    "concepts.members.history": ("concepts", "get_member_history"),
    "concepts.profile": ("concepts", "get_profile"),
    "concepts.reference.categories": ("concepts", "get_categories"),
    "indexes.catalog": ("indexes", "get_catalog"),
    "indexes.profile": ("indexes", "get_profile"),
    "markets.connect.active_top10": ("markets", "get_connect_active_top10"),
    "markets.connect.capital_flow": ("markets", "get_connect_capital_flow"),
    "markets.connect.quotas": ("markets", "get_connect_quotas"),
    "markets.events.block_trades": ("markets", "get_block_trades"),
    "markets.participants.dragon_tiger": ("markets", "get_dragon_tiger"),
    "markets.participants.dragon_tiger.institutions": ("markets", "get_dragon_tiger_institutions"),
    "markets.participants.hot_money": ("markets", "get_hot_money"),
    "markets.participants.hot_money.details": ("markets", "get_hot_money_details"),
    "markets.trading.open_auctions": ("markets", "get_open_auctions"),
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
    "stocks.reference.bse_code_mappings": ("stocks", "get_bse_code_mappings"),
    "stocks.reference.hk_connect_targets": ("stocks", "get_hk_connect_targets"),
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
            or run.detail_json.get("scheduled_concept_quote_coverage_version") != _SCHEDULED_CONCEPT_QUOTE_COVERAGE_VERSION
        ):
            return None
        try:
            return self._run_to_dict(run) if _has_scheduled_concept_quote_coverage(run) else None
        except CaptureCheckpointError:
            return None

    def get_due_concept_quote_failure(
        self, run_id: int, due_owner: str, planned_time: datetime
    ) -> dict[str, object] | None:
        _validate_due_capture_owner(due_owner)
        if type(run_id) is not int or not 0 < run_id < 2**63:
            raise ValueError("invalid scheduled capture run id")
        if not isinstance(planned_time, datetime):
            raise ValueError("invalid scheduled capture planned time")
        matches = self._runs.list_due_concept_quote_runs(due_owner)
        if len(matches) != 1:
            return None
        run = matches[0]
        if (
            run.id != run_id
            or run.detail_json.get("due_capture_owner") != due_owner
            or run.planned_time != planned_time
            or not _has_scheduled_concept_quote_failure(run)
        ):
            return None
        return self._run_to_dict(run)

    def get_due_concept_quote_failure_for_owner(
        self, due_owner: str
    ) -> dict[str, object] | None:
        _validate_due_capture_owner(due_owner)
        matches = self._runs.list_due_concept_quote_runs(due_owner)
        if len(matches) != 1:
            return None
        run = matches[0]
        if run.detail_json.get("due_capture_owner") != due_owner or not _has_scheduled_concept_quote_failure(run):
            return None
        return self._run_to_dict(run)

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

    def run_due_captures(
        self, *, due_owner: str | None = None, max_duration_seconds: float = 900.0,
    ) -> tuple[dict[str, object], ...]:
        if due_owner is not None:
            _validate_due_capture_owner(due_owner)
        if max_duration_seconds <= 0:
            raise ValueError("due capture duration must be positive")
        deadline = time_module.monotonic() + max_duration_seconds
        now = self._now_provider()
        runs: list[dict[str, object]] = []
        due_policies: list[tuple[CapturePolicy, datetime]] = []
        for policy in self._policies.list():
            if not policy.enabled or policy.capability_id == "stocks.catalog":
                continue
            latest_for_capability = getattr(self._runs, "latest_for_capability", None)
            try:
                latest = latest_for_capability(policy.capability_id) if callable(latest_for_capability) else None
            except Exception as exc:
                runs.append({
                    "capability_id": policy.capability_id,
                    "planned_time": "",
                    "status": CAPTURE_FAILED,
                    "error": str(exc),
                    "error_type": type(exc).__name__,
                })
                continue
            try:
                if latest is not None and _has_pending_request_checkpoint(latest):
                    planned_time = latest.planned_time
                else:
                    planned_time = _scheduled_time(policy, now)
                    if planned_time is None or not is_capture_due(policy, self._runs, now):
                        continue
                # The cap applies across planned times. Exclude exhausted policies
                # before dispatch so a previous run cannot become this pass's receipt.
                count_failed = getattr(self._runs, "count_failed_for_retry_day", None)
                if callable(count_failed):
                    retry_day = _policy_local_now(policy, now).date().isoformat()
                    if count_failed(policy.capability_id, retry_day, planned_time) >= 2:
                        continue
                due_policies.append((policy, planned_time))
            except Exception as exc:
                runs.append({
                    "capability_id": policy.capability_id,
                    "planned_time": "",
                    "status": CAPTURE_FAILED,
                    "error": str(exc),
                    "error_type": type(exc).__name__,
                })
        for policy, planned_time in sorted(due_policies, key=lambda item: _due_policy_sort_key(item[0])):
            if time_module.monotonic() >= deadline:
                runs.append({
                    "capability_id": policy.capability_id,
                    "planned_time": planned_time.isoformat(),
                    "status": CAPTURE_PARTIAL,
                    "reason": "due_pass_budget_exhausted",
                })
                continue
            try:
                if due_owner is not None and policy.capability_id == "concepts.quotes.daily":
                    runs.append(self.run_capture(policy.capability_id, planned_time, due_owner=due_owner, deadline_monotonic=deadline, automatic_retry=True))
                else:
                    runs.append(self.run_capture(policy.capability_id, planned_time, deadline_monotonic=deadline, automatic_retry=True))
            except BaseException as exc:
                runs.append({"capability_id": policy.capability_id, "status": "failed", "error": str(exc), "error_type": type(exc).__name__})
        return tuple(runs)

    def run_capture(
        self, capability_id: str, planned_time: datetime | None = None, *, due_owner: str | None = None,
        deadline_monotonic: float | None = None, automatic_retry: bool = False,
    ) -> dict[str, object]:
        root_capability_id = get_capability_config_root(capability_id)
        _require_active_capture(root_capability_id)
        policy = self._get_policy(root_capability_id)
        detail = {"mode": "scheduled"}
        if due_owner is not None:
            _validate_due_capture_owner(due_owner)
            if root_capability_id != "concepts.quotes.daily" or planned_time is None:
                raise ValueError("capture owner is only supported for scheduled concept daily quotes")
            detail["due_capture_owner"] = due_owner
        now = self._now_provider()
        local_now = _policy_local_now(policy, now)
        default_time = local_now if root_capability_id in RANKING_CAPABILITIES | {MARKET_CAPITAL_FLOW_CAPABILITY} else now
        actual_planned_time = planned_time or default_time.replace(tzinfo=None)
        retry_day = local_now.date().isoformat()
        if automatic_retry:
            detail["automatic_retry"] = True
            detail["retry_day"] = retry_day
        if automatic_retry:
            count_failed = getattr(self._runs, "count_failed_for_retry_day", None)
            if callable(count_failed) and count_failed(root_capability_id, retry_day, actual_planned_time) >= 2:
                latest_for_capability = getattr(self._runs, "latest_for_capability", None)
                previous = latest_for_capability(root_capability_id) if callable(latest_for_capability) else None
                if previous is not None and previous.status == CAPTURE_FAILED and _has_current_capture_scope(previous):
                    return self._run_to_dict(previous)
                return {
                    "capability_id": root_capability_id,
                    "status": CAPTURE_FAILED,
                    "planned_time": actual_planned_time.isoformat(),
                    "error_message": "该 capability 今日自动重试次数已用完",
                    "detail_json": {**detail, "reason": "daily_retry_limit_reached"},
                }
        skipped = self._precheck_skip(policy, actual_planned_time)
        if skipped is not None:
            return self._run_to_dict(skipped)
        lock = self._locks.create(root_capability_id)
        if not lock.acquire():
            run = self._create_finished_run(policy, actual_planned_time, CAPTURE_SKIPPED, 0, 0, "", {"reason": "advisory_lock_busy"})
            return self._run_to_dict(run)
        try:
            if root_capability_id == "concepts.members" and deadline_monotonic is None:
                previous = self._runs.latest_for_planned_time(root_capability_id, actual_planned_time)
                if (
                    previous is not None
                    and previous.status == CAPTURE_PARTIAL
                    and self._request_plans.get(root_capability_id, actual_planned_time) is None
                ):
                    raise CaptureCheckpointError("legacy partial capture has no immutable request manifest")
        except Exception:
            lock.release()
            raise
        return self._run_capture_requests(policy, None, detail, actual_planned_time, lock, deadline_monotonic=deadline_monotonic)

    def resume_capture_checkpoint(self, capability_id: str, source_run_id: int) -> dict[str, object]:
        root_capability_id = get_capability_config_root(capability_id)
        _require_active_capture(root_capability_id)
        lock = self._locks.create(root_capability_id)
        if not lock.acquire():
            raise CaptureCheckpointError("capture checkpoint capability lock is busy")
        handed_off = False
        try:
            source_run = self._runs.get_by_id(source_run_id)
            if source_run is None or source_run.capability_id != root_capability_id or not isinstance(source_run.detail_json, dict):
                raise CaptureCheckpointError("source run does not exist for this capability")
            if not _has_current_capture_scope(source_run):
                raise CaptureCheckpointError(f"{root_capability_id} 旧断点缺少当前沪深股票范围，请使用新计划")
            if source_run.detail_json.get("request_manifest_sha256") is None:
                raise CaptureCheckpointError("source run has no immutable request manifest")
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
            detail = source_run.detail_json
            request_total = detail.get("request_total")
            request_start = detail.get("request_start_index")
            request_next = detail.get("request_next_index")
            checkpoint_request_limit = detail.get("request_limit")
            completed = detail.get("completed_request_count")
            if any(not isinstance(value, int) or isinstance(value, bool) for value in (request_total, request_start, request_next, checkpoint_request_limit, completed)):
                raise CaptureCheckpointError("source run checkpoint indexes are invalid")
            if request_total != len(requests) or request_start < 0 or request_next > request_total or request_next < request_start:
                raise CaptureCheckpointError("source run checkpoint indexes do not match the manifest")
            if request_total < 1 or manifest_request_limit < 1 or checkpoint_request_limit < 1:
                raise CaptureCheckpointError("source run checkpoint window size is invalid")
            if checkpoint_request_limit != manifest_request_limit:
                raise CaptureCheckpointError("source run request_limit does not match its manifest")
            window_end = min(request_total, request_start + manifest_request_limit)
            short_members = root_capability_id == "concepts.members" and request_next < window_end
            if root_capability_id == "concepts.members" and not short_members and "deadline_deferred_request_index" in detail:
                raise CaptureCheckpointError("full membership window cannot have a deadline stop")
            if short_members and (
                type(source_run_id) is not int or type(source_run.id) is not int
                or source_run.id != source_run_id or source_run_id <= 0
                or latest.capability_id != root_capability_id or latest.planned_time != source_run.planned_time
                or latest.detail_json != detail
                or not _clean_member_progress(source_run, request_total, manifest_request_limit)
            ):
                raise CaptureCheckpointError("source run has no consistent bounded membership checkpoint")
            if request_next > window_end or (
                root_capability_id not in _CHECKPOINT_GAP_FIELDS and request_next != window_end and not short_members
            ):
                raise CaptureCheckpointError("source run checkpoint window size is inconsistent")
            if completed != request_next - request_start or detail.get("failed_batches"):
                raise CaptureCheckpointError("source run checkpoint completion is inconsistent")
            checkpoint_source_run_id = detail.get("checkpoint_source_run_id")
            if request_start == 0:
                if checkpoint_source_run_id is not None:
                    raise CaptureCheckpointError("initial checkpoint must not name a parent run")
            else:
                if not isinstance(checkpoint_source_run_id, int) or isinstance(checkpoint_source_run_id, bool):
                    raise CaptureCheckpointError("non-initial checkpoint has no source run link")
                parent = self._runs.get_by_id(checkpoint_source_run_id)
                if (
                    parent is None
                    or parent.capability_id != root_capability_id
                    or parent.planned_time != source_run.planned_time
                    or parent.status != CAPTURE_PARTIAL
                    or (short_members and (
                        type(parent.id) is not int or parent.id != checkpoint_source_run_id
                        or not _clean_member_progress(parent, request_total, manifest_request_limit)
                    ))
                    or not _has_current_capture_scope(parent)
                    or (root_capability_id in _CHECKPOINT_GAP_FIELDS and not _has_pending_request_checkpoint(parent))
                    or parent.detail_json.get("request_manifest_sha256") != plan.manifest_sha256
                    or parent.detail_json.get("request_next_index") != request_start
                    or parent.detail_json.get("request_total") != request_total
                ):
                    raise CaptureCheckpointError("checkpoint source run link is not contiguous")
            partial_batches = detail.get("partial_batches")
            if not isinstance(partial_batches, list) or len(partial_batches) != 1 or not (
                isinstance(partial_batches[0], dict)
                and partial_batches[0].get("checkpoint") == "pending"
                and partial_batches[0].get("next_request_index") == request_next
                and partial_batches[0].get("request_total") == request_total
            ):
                raise CaptureCheckpointError("source run has no matching pending checkpoint")
            if request_next >= request_total:
                raise CaptureCheckpointError("source request plan is already complete")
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

    @staticmethod
    def repair_fingerprint(dataset: str, scope: dict[str, object], dataset_version: str = "") -> str:
        root_capability_id = get_capability_config_root(dataset)
        canonical_scope, actual_dataset_version = _repair_scope_and_version(root_capability_id, scope, dataset_version)
        if root_capability_id == "futures.quotes.back_adjusted_continuous.1m":
            canonical_scope = QuoteMuxCaptureJob._validate_back_adjusted_repair_scope(canonical_scope)
        payload_data = {"dataset": root_capability_id, "dataset_version": actual_dataset_version, "scope": canonical_scope}
        if root_capability_id == "stocks.quotes.intraday":
            payload_data["write_receipt"] = "stock_1m_code_day_v1"
        marker = _CAPTURE_SCOPE_MARKERS.get(root_capability_id)
        if marker is not None:
            payload_data["write_receipt"] = marker[1]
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
    ) -> dict[str, object]:
        """Run one explicit, idempotent repair through the existing capture executor."""
        root_capability_id = get_capability_config_root(dataset)
        _require_active_capture(root_capability_id)
        policy = self._get_policy(root_capability_id)
        canonical_scope, actual_dataset_version = _repair_scope_and_version(root_capability_id, scope, dataset_version)
        if root_capability_id == "futures.quotes.back_adjusted_continuous.1m":
            canonical_scope = self._validate_back_adjusted_repair_scope(canonical_scope)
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
            if existing is not None and root_capability_id in _CAPTURE_SCOPE_MARKERS:
                read = self._cache_store.read(root_capability_id, canonical_scope) if _has_current_capture_scope(existing) else None
                if read is None or not read.hit or (root_capability_id in RANKING_CAPABILITIES and not read.items):
                    existing = None
                elif root_capability_id == TRADING_SESSIONS_CAPABILITY and not trading_session_payloads(
                    read.items, trading_session_request_codes(canonical_scope),
                ):
                    existing = None
                elif root_capability_id == MARKET_CAPITAL_FLOW_CAPABILITY:
                    start, end = canonical_scope["start_date"], canonical_scope["end_date"]
                    closed = market_capital_flow_closed_days(start, end)
                    expected = (date.fromisoformat(end) - date.fromisoformat(start)).days + 1 - len(closed)
                    rows = market_capital_flow_rows(read.items, start, end, closed)
                    if len(rows) != expected or len(rows) != len(read.items):
                        existing = None
            if existing is not None:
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
            return self._run_capture_requests(
                policy,
                (CaptureRequest(
                    root_capability_id, request_scope,
                    refresh_ranking=root_capability_id in RANKING_CAPABILITIES,
                    refresh_sessions=root_capability_id == TRADING_SESSIONS_CAPABILITY,
                    refresh_market_capital_flow=root_capability_id == MARKET_CAPITAL_FLOW_CAPABILITY,
                ),),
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
        *, deadline_monotonic: float | None = None,
    ) -> dict[str, object]:
        _require_active_capture(policy.capability_id)
        actual_planned_time = planned_time or self._now_provider().replace(tzinfo=None)
        scheduled_official_calendar = (
            policy.capability_id == "markets.calendar.trading" and run_detail.get("mode") == "scheduled" and requests is None
        )
        scheduled_concept_quotes = policy.capability_id == "concepts.quotes.daily" and run_detail.get("mode") == "scheduled"
        gap_field = _CHECKPOINT_GAP_FIELDS.get(policy.capability_id) if run_detail.get("mode") == "scheduled" else None
        if scheduled_concept_quotes:
            run_detail = {
                **run_detail, "market_scope": CONCEPT_VALUE_MARKET_SCOPE,
                "scheduled_concept_quote_coverage_version": _SCHEDULED_CONCEPT_QUOTE_COVERAGE_VERSION,
            }
        run_detail = {**run_detail, **_capture_scope_detail(policy.capability_id)}
        lock = acquired_lock or self._locks.create(policy.capability_id)
        if acquired_lock is None and not lock.acquire():
            run = self._create_finished_run(policy, actual_planned_time, CAPTURE_SKIPPED, 0, 0, "", {"reason": "advisory_lock_busy"})
            return self._run_to_dict(run)
        run: CaptureRun | None = None
        finalizing = False
        try:
            if scheduled_concept_quotes:
                prior = self._runs.latest_for_planned_time(policy.capability_id, actual_planned_time)
                if prior is not None and prior.status == CAPTURE_SUCCESS:
                    try:
                        if _has_scheduled_concept_quote_coverage(prior):
                            return self._run_to_dict(prior)
                    except CaptureCheckpointError:
                        # Keep the original receipt intact and run a fresh scoped window.
                        pass
            planning_time = (
                actual_planned_time
                if scheduled_official_calendar or policy.capability_id in RANKING_CAPABILITIES | {MARKET_CAPITAL_FLOW_CAPABILITY}
                else self._now_provider()
            )
            all_requests: tuple[CaptureRequest, ...]
            if requests is not None:
                all_requests = tuple(requests)
            else:
                all_requests = ()
            plan: CaptureRequestPlan | None = None
            if scheduled_official_calendar or (
                run_detail.get("mode") == "scheduled"
                and run_detail.get("checkpoint_window") is not True
                and requests is None
                and (deadline_monotonic is not None or policy.capability_id == "concepts.members" or gap_field is not None)
            ):
                plan = self._request_plans.get(policy.capability_id, actual_planned_time)
                if scheduled_official_calendar:
                    previous = self._runs.latest_for_planned_time(policy.capability_id, actual_planned_time)
                    if previous is not None and plan is None:
                        # Lock contention and preparation failures never dispatched a calendar request.
                        if previous.status != CAPTURE_SKIPPED and not (
                            previous.status == CAPTURE_FAILED and previous.detail_json.get("calendar_pre_dispatch") is True
                        ):
                            raise CaptureCheckpointError("previous calendar capture has no immutable official request manifest")
                if plan is None:
                    all_requests = build_capture_requests(policy, _policy_local_now(policy, planning_time)) if requests is None else tuple(requests)
                    # Calendar pairs must stay in year order with the required year first.
                    if not scheduled_official_calendar:
                        all_requests = _prioritize_recent_requests(all_requests)
                    manifest = _request_manifest(
                        policy.capability_id,
                        actual_planned_time,
                        (
                            MAX_INTRADAY_CAPTURE_REQUESTS_PER_RUN
                            if policy.capability_id == "stocks.quotes.intraday"
                            else policy.batch_size
                        ),
                        all_requests,
                    )
                    plan = self._request_plans.create_if_absent(
                        CaptureRequestPlan(
                            capability_id=policy.capability_id,
                            planned_time=actual_planned_time,
                            manifest=manifest,
                            manifest_sha256=_request_manifest_sha256(manifest),
                        )
                    )
                all_requests = _requests_from_manifest(
                    policy.capability_id,
                    actual_planned_time,
                    plan.manifest,
                    plan.manifest_sha256,
                )
                if not scheduled_official_calendar:
                    previous = self._runs.latest_for_planned_time(policy.capability_id, actual_planned_time)
                    if (
                        previous is not None and previous.status == CAPTURE_SUCCESS
                        and _has_current_capture_scope(previous)
                        and previous.detail_json.get("request_manifest_sha256") != plan.manifest_sha256
                    ):
                        raise CaptureCheckpointError("capture success does not match its request plan")
                if scheduled_official_calendar:
                    years = calendar_year_requests(tuple(request.request_identity for request in all_requests))
                    year = _policy_local_now(policy, actual_planned_time).astimezone(ZoneInfo("Asia/Shanghai")).year
                    if years[0].year != year:
                        raise CaptureCheckpointError("official calendar plan year does not match scheduled occurrence")
                    if previous is not None and previous.status == CAPTURE_SUCCESS:
                        if previous.detail_json.get("request_manifest_sha256") != plan.manifest_sha256:
                            raise CaptureCheckpointError("calendar success does not match its request plan")
                        return self._run_to_dict(previous)
                run_detail = {**run_detail, "request_manifest_sha256": plan.manifest_sha256}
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
                if requests is None and plan is None:
                    all_requests = build_capture_requests(policy, _policy_local_now(policy, planning_time))
                actual_requests, checkpoint = self._request_checkpoint_window(
                    policy,
                    actual_planned_time,
                    all_requests,
                    request_limit=(
                        int(plan.manifest["request_limit"])
                        if plan is not None and run_detail.get("mode") == "scheduled" and requests is None
                        and policy.capability_id != "markets.calendar.trading"
                        and (policy.capability_id != "concepts.members" or deadline_monotonic is not None)
                        else None
                    ),
                    request_manifest_sha256=plan.manifest_sha256 if plan is not None else None,
                )
            prior_gaps = self._checkpoint_gaps(
                policy.capability_id, gap_field, actual_planned_time, run_detail.get("request_manifest_sha256"), checkpoint,
            ) if gap_field is not None else ()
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

            if deadline_monotonic is None:
                result = self._execute_requests(
                    policy, actual_requests, persist_progress,
                    scheduled_concept_quotes=scheduled_concept_quotes,
                ) if scheduled_concept_quotes else self._execute_requests(policy, actual_requests, persist_progress)
            elif scheduled_concept_quotes:
                result = self._execute_requests(
                    policy, actual_requests, persist_progress, scheduled_concept_quotes=True,
                    deadline_monotonic=deadline_monotonic,
                    request_start_index=int(checkpoint.get("request_start_index", 0)),
                )
            else:
                result = self._execute_requests(
                    policy, actual_requests, persist_progress,
                    deadline_monotonic=deadline_monotonic,
                    request_start_index=int(checkpoint.get("request_start_index", 0)),
                )
            if result.deferred_request_index is not None:
                checkpoint = {**checkpoint, "request_next_index": result.deferred_request_index}
                if (policy.capability_id == "concepts.members" and deadline_monotonic is not None
                        and run_detail.get("mode") == "scheduled"):
                    run_detail = {**run_detail, "deadline_deferred_request_index": result.deferred_request_index}
                starting_detail = {**starting_detail, **checkpoint}
            checkpoint_pending = (
                checkpoint.get("request_next_index", 0) < checkpoint.get("request_total", 0)
                and not result.failed_batches
            )
            if gap_field is not None:
                unresolved_gaps = (*prior_gaps, *result.partial_batches)
                if checkpoint_pending and unresolved_gaps:
                    run_detail = {**run_detail, gap_field: list(unresolved_gaps)}
                    result = replace(result, partial_batches=())
                else:
                    result = replace(result, partial_batches=unresolved_gaps)
            if checkpoint_pending:
                next_index = int(checkpoint["request_next_index"])
                result = CaptureExecutionResult(
                    result.row_count,
                    result.coverage_count,
                    (*result.partial_batches, {"checkpoint": "pending", "next_request_index": next_index, "request_total": checkpoint["request_total"]}),
                    result.failed_batches,
                    result.publication,
                    result.snapshot_receipts,
                    completed_request_count=result.completed_request_count,
                    deferred_request_index=result.deferred_request_index,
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
                "completed_request_count": result.completed_request_count if result.completed_request_count is not None else len(actual_requests),
                "partial_batches": list(result.partial_batches),
                "failed_batches": list(result.failed_batches),
            }
            if status == CAPTURE_SUCCESS and result.publication is not None:
                # Evidence is from the snapshot this invocation published, never
                # re-read from the mutable current-publication pointer.
                detail_json["publication"] = result.publication
            if result.snapshot_receipts:
                detail_json["snapshot_receipts"] = list(result.snapshot_receipts)
            if result.completed_request_count is not None:
                detail_json["completed_request_count"] = result.completed_request_count
            if result.deferred_batches:
                detail_json["deferred_batches"] = list(result.deferred_batches)
            if scheduled_concept_quotes or scheduled_official_calendar:
                finalizing = True
                return self._run_to_dict(self._runs.finish_running(
                    run, status, result.row_count, result.coverage_count, error_message, detail_json,
                ))
            self._runs.finish(run.id, status, result.row_count, result.coverage_count, error_message, detail_json)
            return self._run_to_dict(self._merge_finished_run(run, status, result.row_count, result.coverage_count, error_message, detail_json))
        except BaseException as exc:
            if finalizing:
                raise
            is_base = not isinstance(exc, Exception)
            prefix = "interrupted" if is_base else "exception"
            error_message = f"{prefix}({type(exc).__name__}): {exc}"[:1000]
            detail_json = {"phase": "后处理", "error": str(exc), "error_type": type(exc).__name__, "is_base_exception": is_base}
            if run is None:
                if scheduled_official_calendar:
                    if isinstance(exc, CaptureCheckpointError):
                        raise
                    detail_json["calendar_pre_dispatch"] = True
                run = self._runs.create(policy.capability_id, CAPTURE_RUNNING, actual_planned_time, {"phase": "准备失败", **run_detail})
            if scheduled_concept_quotes or scheduled_official_calendar:
                return self._run_to_dict(self._runs.finish_running(
                    run, CAPTURE_FAILED, 0, 0, error_message, {**run_detail, **detail_json},
                ))
            detail_json = {**run_detail, **detail_json}
            self._runs.finish(run.id, CAPTURE_FAILED, 0, 0, error_message, detail_json)
            return self._run_to_dict(self._merge_finished_run(run, CAPTURE_FAILED, 0, 0, error_message, detail_json))
        finally:
            lock.release()

    def _execute(self, policy: CapturePolicy) -> CaptureExecutionResult:
        policy_now = _policy_local_now(policy, self._now_provider())
        return self._execute_requests(
            policy, build_capture_requests(policy, policy_now), scheduled_concept_quotes=policy.capability_id == "concepts.quotes.daily",
        )

    def _checkpoint_gaps(
        self,
        capability_id: str,
        gap_field: str,
        planned_time: datetime,
        manifest_sha256: object,
        checkpoint: dict[str, int],
    ) -> tuple[dict[str, object], ...]:
        if checkpoint.get("request_start_index", 0) == 0:
            return ()
        parent_id = checkpoint.get("checkpoint_source_run_id")
        parent = self._runs.get_by_id(parent_id) if parent_id is not None else None
        if (
            parent is None
            or parent.capability_id != capability_id
            or parent.planned_time != planned_time
            or not _has_pending_request_checkpoint(parent)
            or parent.detail_json.get("request_manifest_sha256") != manifest_sha256
            or parent.detail_json.get("request_next_index") != checkpoint["request_start_index"]
        ):
            raise CaptureCheckpointError(f"{capability_id} 请求窗口缺少连续的当前断点")
        gaps = parent.detail_json.get(gap_field, [])
        if not isinstance(gaps, list) or any(
            not isinstance(gap, dict)
            or not isinstance(gap.get("request_identity"), dict)
            or not isinstance(gap.get("error"), str)
            for gap in gaps
        ):
            raise CaptureCheckpointError(f"{capability_id} 断点的待解决批次凭据无效")
        return tuple(gaps)

    def _request_checkpoint_window(
        self,
        policy: CapturePolicy,
        planned_time: datetime,
        requests: Sequence[CaptureRequest],
        request_limit: int | None = None,
        request_manifest_sha256: str | None = None,
    ) -> tuple[tuple[CaptureRequest, ...], dict[str, int]]:
        """Bound long captures; minute gaps are rebuilt from facts on each retry."""
        all_requests = tuple(requests)
        if policy.capability_id == "stocks.quotes.intraday" and request_limit is None:
            selected = all_requests[:MAX_INTRADAY_CAPTURE_REQUESTS_PER_RUN]
            return selected, {
                "request_total": len(all_requests),
                "request_start_index": 0,
                "request_next_index": len(selected),
                "request_limit": MAX_INTRADAY_CAPTURE_REQUESTS_PER_RUN,
            }
        if policy.capability_id == "markets.calendar.trading" or (
            policy.capability_id != "concepts.members" and request_limit is None
        ):
            return all_requests, {"request_total": len(all_requests), "request_start_index": 0, "request_next_index": len(all_requests)}
        previous = self._runs.latest_for_planned_time(policy.capability_id, planned_time)
        previous_detail = previous.detail_json if previous is not None and previous.status == CAPTURE_PARTIAL else {}
        scoped_checkpoint = policy.capability_id in _CHECKPOINT_GAP_FIELDS
        if scoped_checkpoint:
            if (
                previous is not None and previous.status in {CAPTURE_PARTIAL, CAPTURE_FAILED}
                and request_manifest_sha256 is not None
                and _has_current_capture_scope(previous)
                and previous.detail_json.get("request_manifest_sha256") == request_manifest_sha256
                and (
                    previous.status == CAPTURE_FAILED
                    or previous.detail_json.get("request_next_index") != len(all_requests)
                )
            ):
                previous_detail = previous.detail_json
            else:
                previous_detail = {}
        previous_start = previous_detail.get("request_start_index")
        previous_next = previous_detail.get("request_next_index")
        previous_total = previous_detail.get("request_total")
        previous_partial = previous_detail.get("partial_batches")
        has_contiguous_checkpoint = (
            isinstance(previous_start, int)
            and not isinstance(previous_start, bool)
            and isinstance(previous_next, int)
            and not isinstance(previous_next, bool)
            and previous_total == len(all_requests)
            and isinstance(previous_partial, list)
            and len(previous_partial) == 1
            and isinstance(previous_partial[0], dict)
            and previous_partial[0].get("checkpoint") == "pending"
            and previous_partial[0].get("next_request_index") == previous_next
            and previous_partial[0].get("request_total") == len(all_requests)
            and previous_next > previous_start
            and not previous_detail.get("failed_batches")
        )
        if scoped_checkpoint and previous is not None:
            has_contiguous_checkpoint = has_contiguous_checkpoint and _has_pending_request_checkpoint(previous)
        retry_window_start = (
            previous_start
            if isinstance(previous_start, int)
            and not isinstance(previous_start, bool)
            and isinstance(previous_next, int)
            and not isinstance(previous_next, bool)
            and previous_total == len(all_requests)
            and 0 <= previous_start <= previous_next <= len(all_requests)
            and (scoped_checkpoint or previous_start < previous_next)
            else 0
        )
        start_index = previous_next if has_contiguous_checkpoint else retry_window_start
        request_limit = max(1, request_limit if request_limit is not None else policy.batch_size)
        selected = all_requests[start_index:start_index + request_limit]
        checkpoint = {
            "request_total": len(all_requests),
            "request_start_index": start_index,
            "request_next_index": start_index + len(selected),
            "request_limit": request_limit,
        }
        if start_index > 0 and previous is not None:
            if scoped_checkpoint and not has_contiguous_checkpoint:
                parent_id = previous_detail.get("checkpoint_source_run_id")
                if type(parent_id) is not int:
                    raise CaptureCheckpointError(f"{policy.capability_id} 重试窗口缺少之前的断点")
                checkpoint["checkpoint_source_run_id"] = parent_id
            else:
                checkpoint["checkpoint_source_run_id"] = previous.id
        return selected, checkpoint

    def _execute_requests(
        self,
        policy: CapturePolicy,
        requests: Sequence[CaptureRequest],
        on_progress: Callable[[int, int, int, int, int], None] | None = None,
        *, scheduled_concept_quotes: bool = False,
        deadline_monotonic: float | None = None,
        request_start_index: int = 0,
    ) -> CaptureExecutionResult:
        _require_active_capture(policy.capability_id)
        for request in requests:
            _require_active_capture(request.capability_id)
        if policy.capability_id == "markets.calendar.trading" and (
            not requests or any(CALENDAR_AUTHORITY_KEY in request.request_identity for request in requests)
        ):
            return self._execute_official_calendar_requests(requests, on_progress)
        row_count = 0
        coverage_count = 0
        partial_batches: list[dict[str, object]] = []
        failed_batches: list[dict[str, object]] = []
        publication: dict[str, object] | None = None
        snapshot_receipts: list[dict[str, object]] = []
        deferred_request_index: int | None = None
        if scheduled_concept_quotes and not requests:
            partial_batches.append({"request_identity": {}, "error": "概念日线定时任务没有已知沪深交易日"})
        seen_concept_days = set()
        for completed, request in enumerate(requests, start=1):
            if deadline_monotonic is not None and time_module.monotonic() >= deadline_monotonic:
                deferred_request_index = request_start_index + completed - 1
                break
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
                    trade_date = _intraday_start_day(request.request_identity)
                    for code in request.request_identity.get("codes", []):
                        self._gaps.record_system_failure(request.capability_id, str(code), trade_date, str(exc))
                failed_batch = {"request_identity": request.request_identity, "error": str(exc)}
                diagnostics = getattr(exc, "capture_diagnostics", None)
                if (
                    request.capability_id == "stocks.quotes.daily_snapshot"
                    and getattr(exc, "capture_diagnostics_version", None) == 1
                    and isinstance(diagnostics, dict)
                ):
                    failed_batch["diagnostics"] = diagnostics
                if request.capability_id == MARKET_CAPITAL_FLOW_CAPABILITY:
                    partial_batches.append(failed_batch)
                else:
                    failed_batches.append(failed_batch)
            if on_progress is not None:
                on_progress(completed, row_count, coverage_count, len(partial_batches), len(failed_batches))
        if policy.capability_id == "stocks.quotes.intraday" and requests != () and row_count == 0 and partial_batches == () and failed_batches == ():
            failed_batches.append({"request_identity": {}, "error": "股票 1m 分钟线本轮未获取到任何数据"})
        if policy.capability_id == "stocks.quotes.intraday" and row_count > 0 and coverage_count == 0:
            failed_batches.append({"request_identity": {}, "error": "股票 1m 分钟线本轮未写入 fact.stock_bar_1m"})
        if policy.capability_id in {"concepts.quotes.daily", "boards.quotes.daily", "indexes.quotes.daily"} and requests != () and row_count == 0:
            failed_batches.append({"request_identity": {}, "error": f"{policy.capability_id} 本轮未获取到任何数据"})
        if policy.capability_id in {"concepts.quotes.daily", "boards.quotes.daily"} and row_count > 0 and coverage_count == 0:
            failed_batches.append({"request_identity": {}, "error": f"{policy.capability_id} 本轮未写入事实表"})
        completed_count = completed - 1 if deferred_request_index is not None else len(requests)
        return CaptureExecutionResult(
            row_count, coverage_count, tuple(partial_batches), tuple(failed_batches), publication,
            tuple(snapshot_receipts), completed_request_count=completed_count,
            deferred_request_index=deferred_request_index,
        )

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
        """An explicit repair is not successful until it has changed published storage."""
        if (
            len(requests) == 1 and requests[0].capability_id == MARKET_CAPITAL_FLOW_CAPABILITY
            and not result.partial_batches and not result.failed_batches
            and result.row_count == 0 and result.coverage_count == 0
        ):
            # This batch returns an empty success only for jointly closed dates.
            return result
        failures = list(result.failed_batches)
        request_identity = requests[0].request_identity if requests else {}
        if result.row_count <= 0:
            failures.append({"request_identity": request_identity, "error": "repair returned zero rows"})
        if result.coverage_count <= 0:
            failures.append({"request_identity": request_identity, "error": "repair wrote zero rows"})
        return CaptureExecutionResult(
            result.row_count,
            result.coverage_count,
            result.partial_batches,
            tuple(failures),
            result.publication,
            result.snapshot_receipts,
        )

    def _run_capture_batch(self, request: CaptureRequest) -> _CaptureBatchResult:
        _require_active_capture(request.capability_id)
        if request.capability_id == MARKET_CAPITAL_FLOW_CAPABILITY:
            return self._run_market_capital_flow_capture_batch(request)
        if request.capability_id == TRADING_SESSIONS_CAPABILITY:
            codes = _session_capture_codes(request.request_identity)
            items, report = self._runtime.markets.get_sessions_with_report(
                ",".join(codes), refresh=request.refresh_sessions,
            )
            written = report.store_write_count
            if report.store_hit:
                confirmed = not request.refresh_sessions and written == 0
            else:
                confirmed = (len(codes) if request.refresh_sessions else 1) <= written <= len(codes)
            if not confirmed or report.degraded or not trading_session_payloads(items, codes):
                return _CaptureBatchResult(tuple(items), 0, ("交易时段缺少完整沪深样本凭据",))
            return _CaptureBatchResult(tuple(items), written)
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
        if request.capability_id == NEWS_CAPABILITY:
            items, report = self._run_news_update(request)
            if not report.store_write_count:
                return _CaptureBatchResult(tuple(items), 0, ("新闻缺少可核验的本地分页凭据",))
            return _CaptureBatchResult(tuple(items), report.store_write_count)
        if request.capability_id in RANKING_CAPABILITIES:
            items, report = self._run_runtime_request(request)
            if not items or not (report.store_hit or report.store_write_count > 0):
                return _CaptureBatchResult(tuple(items), 0, ("研究排行缺少可核验的沪深样本凭据",))
            return _CaptureBatchResult(tuple(items), report.store_write_count)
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

    def _run_market_capital_flow_capture_batch(self, request: CaptureRequest) -> _CaptureBatchResult:
        identity = _market_capital_flow_capture_identity(request.request_identity)
        start, end = identity["start_date"], identity["end_date"]
        closed = market_capital_flow_closed_days(start, end)
        expected = (date.fromisoformat(end) - date.fromisoformat(start)).days + 1 - len(closed)
        if not expected:
            return _CaptureBatchResult((), 0)
        refresh = request.refresh_market_capital_flow
        items, report = self._runtime.markets.get_main_capital_flow_with_report("", start, end, refresh=refresh)
        rows = market_capital_flow_rows(items, start, end, closed)
        actual = tuple(rows.values())
        written = report.store_write_count
        valid = len(rows) == len(items)
        complete = valid and len(rows) == expected and not report.degraded
        if not refresh and report.store_hit and written == 0:
            # The SDK has already verified the complete stored range.
            pass
        elif valid and not report.store_hit and 0 < written == len(rows) and (refresh or complete):
            read = self._cache_store.read(MARKET_CAPITAL_FLOW_CAPABILITY, identity)
            stored = market_capital_flow_rows(read.items, start, end, closed)
            verified = all(stored.get(day) == item for day, item in rows.items())
            complete = complete and read.hit and verified
            if not verified or (not refresh and not complete):
                written = 0
        else:
            complete, written = False, 0
        if not complete:
            return _CaptureBatchResult(actual, written, ("市场主力资金流缺少有效的沪深逐日凭据",))
        return _CaptureBatchResult(actual, written)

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
        query = StockQuotesRequest(**{**request.request_identity, "meta_detail": "full"})
        result, report = self._runtime.stocks.get_quotes_query_result_with_report(
            query,
            write_fact_ref=False,
        )
        trade_date = _intraday_start_day(request.request_identity)
        end_day = format_date_value(query.end_date or query.trade_date or query.end_time)[:10]
        requested = set(query.codes)
        for summary in result.meta.codes:
            if summary.code not in requested or any(
                (trade_date and value[:10] < trade_date) or (end_day and value[:10] > end_day)
                for value in (*summary.missing_trade_dates, *summary.missing_trade_times)
            ):
                raise ValueError("stock minute summary outside capture scope")
        for item in result.items:
            day = format_datetime_value(item.trade_time, "1m")[:10]
            if (item.freq != "1m" or item.adjust != "none" or item.code not in requested
                    or (trade_date and day < trade_date) or (end_day and day > end_day)):
                raise ValueError("stock minute result outside capture scope")
        written_days = write_stock_intraday(result.items) if result.items else set()
        bars_per_day = len(EXPECTED_INTRADAY_BAR_TIMES["1m"])
        written_dates: dict[str, list[str]] = {}
        for code, day in written_days or ():
            written_dates.setdefault(code, []).append(day)
        write_count = len(written_days or ()) * bars_per_day
        provider_results = report.to_dict()
        provider_success_count = sum(int(item.get("success_count", 0) or 0) for item in report.package_reports())
        system_failed = report.source_error_count > 0 and provider_success_count == 0 and sum(report.source_hit_counts.values()) == 0
        unverified = [summary for summary in result.meta.codes if not summary.complete or (
            len(written_dates.get(summary.code.zfill(6), ())) * bars_per_day < max(bars_per_day, summary.expected_bar_count)
        )]
        for code, day in sorted(written_days or ()):
            self._gaps.resolve(request.capability_id, code, day, bars_per_day)
        missing_summaries = requested.difference(summary.code for summary in result.meta.codes)
        for code in sorted(missing_summaries):
            if trade_date and trade_date not in written_dates.get(code, ()):
                self._gaps.record_incomplete(
                    request.capability_id, code, trade_date, bars_per_day, 0, provider_results,
                    written_days is None or system_failed, "股票 1m 缺少证券覆盖摘要",
                )
        if not unverified and not missing_summaries:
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
            if summary.complete and summary.expected_bar_count == 0:
                # No eligible session in the query. Keep the original gap evidence.
                continue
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
        issue = f"股票 1m 覆盖不完整或未写入: incomplete_codes={len(unverified) + len(missing_summaries)} sample={sample_codes}"
        return _CaptureBatchResult(tuple(result.items), write_count, (issue,))

    def _run_market_auction_range(self, request: CaptureRequest):
        identity = request.request_identity
        session = identity.get("session")
        if session not in ("", "open") or identity.get("trade_date") != "":
            raise ValueError("invalid market auction range")
        start = date.fromisoformat(identity["start_date"])
        end = date.fromisoformat(identity["end_date"])
        if start > end:
            raise ValueError("reversed market auction range")
        rows = self._runtime.stocks._capture_market_auctions(session or "open", start.isoformat(), end.isoformat())
        members: dict[date, set[str]] = {}
        by_day: dict[date, list[object]] = {}
        for row in rows:
            try:
                day = date.fromisoformat(row.trade_date)
                code = scoped_stock_item_code(row)
            except (TypeError, ValueError):
                continue
            if not start <= day <= end or row.session != (session or "open") or row.code != code:
                continue
            if day not in members:
                members[day] = set(_active_stock_codes(day.isoformat()))
                if not members[day]:
                    raise RuntimeError(f"missing market auction roster for {day}")
            if code in members[day]:
                by_day.setdefault(day, []).append(row)
        if not by_day:
            raise RuntimeError("no eligible market auction rows")
        # Generic quote coverage spans the first and last row. Keep gaps refillable.
        items = []
        coverage_count = 0
        for day, daily_rows in sorted(by_day.items()):
            daily_identity = {**identity, "start_date": day.isoformat(), "end_date": day.isoformat()}
            result = store_result(request.capability_id, daily_identity, daily_rows, ContractReport(contract_name=request.capability_id))
            if result.status != "write" or result.coverage_count <= 0 or result.row_count != len(daily_rows):
                raise RuntimeError(f"incomplete market auction cache write for {day}")
            items.extend(daily_rows)
            coverage_count += result.coverage_count
        return items, _CaptureRuntimeReport(request.capability_id, coverage_count)

    def _run_runtime_request(self, request: CaptureRequest):
        _require_active_capture(request.capability_id)
        if request.capability_id == "stocks.quotes.auctions" and request.request_identity.get("code") == "":
            return self._run_market_auction_range(request)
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
        if request.capability_id == "concepts.quotes.daily":
            if "market_scope" in request.request_identity:
                from quotemux.concept_runtime import require_complete_concept_report, store_scoped_concept_quotes

                day = _scheduled_concept_quote_day(request.request_identity)
                report, items = self._runtime.concepts.scoped_daily_quote_report([], day, day)
                require_complete_concept_report(report)
                if any(item.trade_time != day for item in items) or tuple(
                    (item.trade_time, item.concept_id) for item in items
                ) != report.expected_keys:
                    raise CaptureCheckpointError("概念日线结果与请求日期或范围不符")
                return items, _CaptureRuntimeReport(request.capability_id, store_scoped_concept_quotes(items))
            if "concept_ids" in request.request_identity:
                items = self._normalize_runtime_items(self._runtime.concepts.get_quotes(**request.request_identity))
            else:
                items = self._normalize_runtime_items(self._runtime.concepts.get_market_daily_snapshot(**request.request_identity))
            trade_date = format_date_value(request.request_identity.get("trade_date", ""))
            requested_ids = request.request_identity.get("concept_ids")
            candidate_ids = tuple(str(item) for item in requested_ids) if isinstance(requested_ids, list) else _concept_ids()
            expected_ids = _derivable_concept_ids(trade_date, candidate_ids)
            missing_ids = _missing_derivable_concept_ids(items, expected_ids)
            if missing_ids != ():
                sample = ",".join(missing_ids[:10])
                raise RuntimeError(
                    f"概念日线快照覆盖不完整: expected={len(expected_ids)} "
                    f"actual={len(expected_ids) - len(missing_ids)} missing={len(missing_ids)} sample={sample}"
                )
            normalized_items = _normalized_capture_items(request.capability_id, request.request_identity, items)
            store_result(request.capability_id, request.request_identity, normalized_items, ContractReport(contract_name=request.capability_id))
            fact_write_count = self._write_fact_ref_items(request.capability_id, normalized_items)
            return normalized_items, _CaptureRuntimeReport("concepts.quotes.daily", fact_write_count)
        if request.capability_id == "boards.quotes.daily":
            capability = request.capability_id
            registry = get_default_source_package_registry()
            manifests = tuple(registry.list_packages())
            declared_order, _ = package_orders(manifests).get(capability, ((), ()))
            handlers = {}
            for manifest in manifests:
                if not manifest.supports_capability(capability):
                    continue
                handler_name = manifest.get_handler_name_for_capability(capability)
                if handler_name:
                    handlers[handler_name] = (
                        lambda instance, handler_name=handler_name: lambda: registry.get_handler(
                            instance.package_id, handler_name
                        )(**request.request_identity)
                    )
            settings = getattr(self._runtime, "settings", None)
            if settings is None:
                raise RuntimeError("boards.quotes.daily capture requires runtime source settings")
            steps = SourceInstanceExecutor(settings).build_steps(capability, handlers, declared_order)
            if not steps:
                raise RuntimeError("boards.quotes.daily has no enabled configured source handler")
            items, fallback_report = run_fallback_chain_with_report(
                capability,
                [],
                ("board_code", "trade_time", "freq"),
                lambda current_items: [()] if current_items == [] else [],
                steps,
                settings.get_contract_source_order(capability, declared_order),
            )
            items = self._normalize_runtime_items(items)
            if not items:
                raise RuntimeError("boards.quotes.daily returned no rows")
            expected_count = _industry_count()
            if expected_count > 0 and len(items) < int(expected_count * 0.9):
                raise RuntimeError(f"行业板块日线快照覆盖不完整: expected={expected_count} actual={len(items)}")
            normalized_items = _normalized_capture_items(request.capability_id, request.request_identity, items)
            report = ContractReport.from_fallback_report(capability, fallback_report, "", bool(items))
            store_result(request.capability_id, request.request_identity, normalized_items, report)
            fact_write_count = self._write_fact_ref_items(request.capability_id, normalized_items)
            return normalized_items, _CaptureRuntimeReport("boards.quotes.daily", fact_write_count)
        if request.capability_id == "concepts.members":
            refresh_members = getattr(self._runtime.concepts, "refresh_members", self._runtime.concepts.get_members)
            items = self._normalize_runtime_items(refresh_members(**request.request_identity))
            normalized_items = _normalized_capture_items(request.capability_id, request.request_identity, items)
            write_result = store_result(request.capability_id, request.request_identity, normalized_items, ContractReport(contract_name=request.capability_id))
            self._write_fact_ref_items(request.capability_id, normalized_items)
            return normalized_items, _CaptureRuntimeReport("concepts.members", write_result.coverage_count)
        if request.capability_id == NEWS_CAPABILITY:
            return self._run_news_update(request)
        if request.capability_id in RANKING_CAPABILITIES:
            identity = _ranking_capture_identity(request.capability_id, request.request_identity)
            if request.capability_id == BROKER_PICKS_CAPABILITY:
                return self._runtime.rankings.get_broker_monthly_picks_with_report(
                    str(identity["trade_month"]), int(identity["limit"]), refresh=request.refresh_ranking,
                )
            return self._runtime.rankings.get_research_reports_with_report(
                "", str(identity["start_date"]), str(identity["end_date"]), int(identity["limit"]),
                refresh=request.refresh_ranking,
            )
        if request.capability_id in {"concepts.indicators.money_flow", "concepts.indicators.money_flow.snapshot"}:
            # The concept runtime owns fresh writes. Rewriting merged hits here
            # would extend their TTL and replace provider evidence with an empty report.
            items, written = self._runtime.concepts.capture_money_flow(request.capability_id, request.request_identity)
            return items, _CaptureRuntimeReport(request.capability_id, written)
        method_spec = RUNTIME_METHODS.get(request.capability_id)
        if method_spec is not None:
            component_name, method_name = method_spec
            component = getattr(self._runtime, component_name)
            if request.capability_id == "stocks.signals.hl" or request.capability_id.startswith("stocks.finance."):
                # The stock facade already owns the cache transaction. Never
                # publish empty coverage or refresh a hit from the outer job.
                identity = request.request_identity
                if request.capability_id.startswith("stocks.finance."):
                    from quotemux.stocks import finance_capture_identity

                    identity = finance_capture_identity(request.capability_id, identity)
                with observe_snapshot_store_receipt(request.capability_id, identity) as observation:
                    items = getattr(component, method_name)(**identity)
                normalized_items = self._normalize_runtime_items(items)
                if not normalized_items:
                    raise RuntimeError("empty stock facade result")
                if observation.writes:
                    if len(observation.writes) != 1:
                        raise RuntimeError("unexpected multiple stock facade cache writes")
                    write = observation.writes[0]
                    result = write.result
                    if (result is None or result.status != "write" or result.coverage_count <= 0
                            or result.row_count != len(normalized_items)
                            or list(write.payloads) != [item.model_dump() for item in normalized_items]):
                        raise RuntimeError("incomplete stock facade cache write")
                    return normalized_items, _CaptureRuntimeReport(request.capability_id, result.coverage_count)
                if observation.read is None or not observation.read.hit:
                    raise RuntimeError("missing stock facade cache hit or write")
                return normalized_items, _CaptureRuntimeReport(request.capability_id, 0)
            if request.capability_id in _INNER_STORED_OBSERVATION_CAPABILITIES:
                with observe_snapshot_store_receipt(request.capability_id, request.request_identity) as observation:
                    items = getattr(component, method_name)(**request.request_identity)
                normalized_items = self._normalize_runtime_items(items)
                receipt, write_count = observation.verify(normalized_items)
                return normalized_items, _CaptureRuntimeReport(request.capability_id, write_count, receipt)
            items = getattr(component, method_name)(**request.request_identity)
            if request.capability_id == "concepts.members.history":
                return items, _CaptureRuntimeReport(request.capability_id, self._write_fact_ref_items(request.capability_id, items))
            normalized_items = self._normalize_runtime_items(items)
            if request.capability_id == "concepts.catalog":
                return self._store_local_concept_observation(request, normalized_items)
            write_result = store_result(request.capability_id, request.request_identity, normalized_items, ContractReport(contract_name=request.capability_id))
            return normalized_items, _CaptureRuntimeReport(request.capability_id, write_result.coverage_count)
        raise ValueError(f"未支持 capture capability: {request.capability_id}")

    def _run_index_catalog_observation(self, request: CaptureRequest):
        policy = self._cache_store.get_policy(request.capability_id)
        if policy is None or not _is_index_catalog_observation_policy(policy) or not (policy.enabled and policy.read_enabled and policy.write_enabled):
            raise RuntimeError("indexes.catalog observation policy is disabled or incompatible")
        canonical_request = json.dumps(_serialize_cache_payload(request.request_identity), sort_keys=True, ensure_ascii=False, separators=(",", ":"))
        observation_scope = INDEX_CATALOG_OBSERVATION_PREFIX + hashlib.sha256(canonical_request.encode("utf-8")).hexdigest()
        cache_identity = {"observation_scope": observation_scope}
        cached = self._cache_store.read(request.capability_id, cache_identity)
        if cached.hit:
            try:
                receipt = _index_catalog_observation_receipt(cached.items, observation_scope)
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
        items = self._normalize_runtime_items(self._runtime.indexes.get_catalog(**request.request_identity))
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
        return self._runtime.news.update_events_capture(**_news_capture_identity(request.request_identity))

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

    def _has_executable_repair_path(self, capability_id: str) -> bool:
        if capability_id == "futures.quotes.back_adjusted_continuous.1m":
            return self._back_adjusted_repair_evidence is not None and self._dataset_version_guard is not None
        return capability_id in {
            MARKET_CAPITAL_FLOW_CAPABILITY,
            "futures.quotes.main_continuous.1m",
            "stocks.quotes.daily",
            "stocks.quotes.intraday",
            "indexes.quotes.daily",
            "indexes.members",
            "concepts.quotes.daily",
            "boards.quotes.daily",
            "concepts.members",
            NEWS_CAPABILITY,
            TRADING_SESSIONS_CAPABILITY,
            *RANKING_CAPABILITIES,
        } or capability_id in RUNTIME_METHODS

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
        detail_json = {**detail_json, **_capture_scope_detail(policy.capability_id)}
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
            "enabled": policy.enabled and policy.capability_id != "stocks.catalog",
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


def _repair_scope_and_version(capability_id: str, scope: dict[str, object], dataset_version: str) -> tuple[dict[str, object], str]:
    raw_scope = dict(scope)
    scope_version = str(raw_scope.pop("dataset_version", ""))
    explicit_version = str(dataset_version)
    if explicit_version != "" and scope_version != "" and explicit_version != scope_version:
        raise ValueError("conflicting repair dataset_version values")
    if capability_id != TRADING_SESSIONS_CAPABILITY:
        raw_scope = _canonical_repair_scope(raw_scope)
    return _normalize_repair_scope_for_capability(capability_id, raw_scope), explicit_version or scope_version


def _normalize_repair_scope_for_capability(capability_id: str, scope: dict[str, object]) -> dict[str, object]:
    """Keep explicit repairs aligned with the fact table they are meant to write."""
    if capability_id == MARKET_CAPITAL_FLOW_CAPABILITY:
        return _market_capital_flow_capture_identity(scope)
    if capability_id == TRADING_SESSIONS_CAPABILITY:
        return _session_capture_identity(scope)
    if capability_id == NEWS_CAPABILITY:
        return _news_capture_identity(scope)
    if capability_id in RANKING_CAPABILITIES:
        return _ranking_capture_identity(capability_id, scope)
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


def run_repair(dataset: str, scope: dict[str, object], dataset_version: str = "") -> dict[str, object]:
    return QuoteMuxCaptureJob().run_repair(dataset, scope, dataset_version)


def reconcile_stale_capture_runs(started_before: datetime | None = None) -> dict[str, object]:
    """Fail orphaned running rows whose capability advisory lock is free."""
    return CaptureRunMaintenance().reconcile_stale_running(started_before)
