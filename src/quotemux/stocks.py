from __future__ import annotations

from collections.abc import Mapping
from dataclasses import replace
from datetime import UTC, date, datetime, timedelta
from hashlib import sha256
import inspect
from math import isfinite
import os

from platform_models import AdjFactorItem, AuditItem, AuctionItem, BSECodeMappingItem, CcassHoldingDetailItem, CcassHoldingItem, ChipDistributionItem, ChipPerformanceItem, CorporateActionCoverage, DisclosureDateItem, DividendItem, DividendPage, ExpressItem, ForecastItem, HKConnectHoldingItem, HKConnectTargetItem, HLSignalItem, LimitOrderAmountItem, MainBusinessItem, ManagementRewardItem, NameHistoryItem, NineTurnItem, PledgeDetailItem, PledgeStatItem, RepurchaseItem, ResearchReportItem, RightsIssueItem, RightsIssuePage, ShareChangeItem, ShareholderChangeItem, ShareholderCountItem, ShareholderTop10Item, StockAHComparisonItem, StockArchiveItem, StockBasicInfo, StockDailyBasicItem, StockDailyMarketValueItem, StockDailyValuationItem, StockFinanceIndicatorItem, StockFinancialPitRawItem, StockFinancialStatementItem, StockManagerItem, StockMarginItem, StockMoneyFlowItem, StockPremarketItem, StockProfileItem, StockQuoteCodeSummary, StockQuoteItem, StockQuotesMeta, StockQuotesQueryResult, StockRiskFlagItem, StockStrategyFactorItem, SurveyItem, TechnicalFactorItem, UnlockScheduleItem
from quotemux.stock_scope import (
    STOCK_FINANCIAL_MARKET_SCOPE,
    STOCK_FINANCIAL_SCOPED_COVERAGE,
    invalid_daily_volume,
    scoped_stock_code,
    scoped_stock_item_code,
    stock_in_scope,
)
from quotemux.infra.common import build_time_bounds, format_date_value, format_datetime_value, normalize_stock_code, parse_date_text
from quotemux.infra.db.reference_reads import load_stock_active_codes_frame, load_stock_catalog_frame
from quotemux.infra.db.market_reads import load_stock_suspension_history_frame
from quotemux.runtime_core.executor import ProviderStep, SourceInstanceExecutor, run_fallback_chain_with_report
from quotemux.infra.tushare.helpers import normalize_date_range
from quotemux.common import MARKET_DAILY_SNAPSHOT_LIMIT, build_missing_expected_date_ranges, ensure_limit, expected_intraday_trade_times, has_enough_stock_quote_rows, missing_expected_keys, sort_items, trim_items_per_key
from quotemux.connect_scope import (
    CONNECT_HANDLERS, CONNECT_TARGETS, connect_request_identity, connect_source_handler,
    connect_target_payloads, observed_target_identity,
)
from quotemux.fact_ref_writes import get_fact_ref_writer
from quotemux.local_daily import get_local_stock_adj_factors, get_stock_codes_missing_adj_factors, get_stock_daily_local_window as get_local_stock_daily_local_window, get_stock_daily_snapshot_full as get_local_stock_daily_snapshot_full, get_stock_quotes as get_local_stock_quotes
from quotemux.local_stock_finance import FORMAL_FINANCE_DAY, read_stock_finance
from quotemux.local_store import get_local_stock_catalog, get_local_stock_hl_signal, get_local_stock_intraday_quotes, get_local_stock_name_history, get_local_trading_calendar
from quotemux.query_engine import CapabilityQuerySpec, execute_capability_query, filter_provider_steps
from quotemux.reports import ContractReport
from quotemux.requests.stocks import StockDailyLocalWindowRequest, StockDailySnapshotRequest, StockQuotesRequest
from quotemux.source_packages.installed_derived_core import load_installed_derived_core_handler
from quotemux.provider_timeout.runtime import run_provider_request
from quotemux.source_packages.registry import get_default_source_package_registry
from quotemux.stock_reference_authority import (
    LEGACY_CATALOG_REFRESH_PAUSED,
    REQUIRED_AUTHORITY_SHARDS,
    StockAuthorityInputError,
    StockReferenceReconciliationResult,
    freeze_stock_authority_input,
    load_latest_completed_trading_day,
    reconcile_stock_authority_input,
    record_rejected_stock_authority_input,
)
from quotemux.store import load_store_result, store_result
from quotemux.store.cache_db import query_dataframe as query_cache_dataframe
from quotemux.store.postgres import CACHE_SKIP, get_postgres_cache_store
from quotemux.settings import QuoteMuxSettings
from quotemux.strict_read import StrictReadViolation, is_strict_public_read, reject_in_strict_public_read, strict_public_read_boundary


MAX_DAILY_INDICATOR_CODES = 200
QUOTE_REQUEST_CODE_BATCH_SIZE = 20
SNAPSHOT_FULL_REFRESH_MISSING_THRESHOLD = 100
MONEY_FLOW_REQUEST_CODE_BATCH_SIZE = 10
FINANCIAL_SOURCE_PAGE_SIZE = 500
HL_SIGNAL_RECENT_WINDOW_DAYS = 20
LIMIT_PRICE_TOLERANCE = 0.001
LIMIT_ORDER_AMOUNT_CAPABILITY = "stocks.signals.limit_order_amount"
STRATEGY_WINDOW_CAPABILITY = "stocks.factors.strategy_window"
BSE_CODE_MAPPING_CACHE_REVISION = 1
DAILY_QUOTE_SOURCE_ORDER = ("tushare", "efinance", "mootdx", "akshare", "opentdx")
INTRADAY_QUOTE_SOURCE_ORDER = ("opentdx", "mootdx", "efinance", "akshare", "tushare")
_FINANCE_HISTORY_CACHE_READABLE = """
    with required(table_name, columns) as (values
        ('capability_cache_policy', array['capability_id', 'enabled', 'read_enabled',
            'write_enabled', 'ttl_seconds', 'time_field', 'key_fields', 'request_scope_fields', 'coverage_mode']),
        ('capability_cache_coverage', array['capability_id', 'scope_identity', 'time_start',
            'time_end', 'fresh_until', 'row_count', 'source_json']),
        ('capability_cache_rows', array['capability_id', 'time_key', 'identity_value',
            'payload_sha256', 'payload_path', 'source_sha256', 'source_path', 'fresh_until'])
    )
    select count(*) = 3 and coalesce(bool_and(
        pg_catalog.has_table_privilege(relation.oid, 'SELECT')
        and not exists (
            select from unnest(required.columns) column_name
            where not exists (
                select from pg_catalog.pg_attribute attribute
                where attribute.attrelid = relation.oid and attribute.attname = column_name
                  and attribute.attnum > 0 and not attribute.attisdropped
            )
        )), false) as readable
    from required join pg_catalog.pg_class relation on relation.relname = required.table_name
    where relation.relkind in ('r', 'p') and pg_catalog.pg_table_is_visible(relation.oid)
      and pg_catalog.has_schema_privilege(relation.relnamespace, 'USAGE')
"""


def _catalog_item_in_scope(item: StockBasicInfo) -> bool:
    return stock_in_scope(item.code, item.exchange)


def _today_text() -> str:
    from datetime import datetime

    return datetime.now().strftime("%Y-%m-%d")


def _payloads_with_as_of_date(items: list[object]) -> list[dict[str, object]]:
    return [{**item.model_dump(), "as_of_date": _today_text()} for item in items if hasattr(item, "model_dump")]


def _stock_daily_basic_has_value(item: StockDailyBasicItem) -> bool:
    return any(
        value is not None
        for value in [
            item.turnover_rate,
            item.volume_ratio,
            item.pe,
            item.pb,
            item.total_share,
            item.float_share,
            item.free_share,
        ]
    )


def _price_matches(left: float | None, right: float | None) -> bool:
    if left is None or right is None:
        return False
    return abs(left - right) <= LIMIT_PRICE_TOLERANCE


def _limit_order_candidates(
    quote_items: list[StockQuoteItem],
    premarket_items: list[StockPremarketItem],
    trade_date: str,
) -> list[LimitOrderAmountItem]:
    limits_by_code = {item.code: item for item in premarket_items if item.trade_date == trade_date}
    candidates: list[LimitOrderAmountItem] = []
    for quote in quote_items:
        quote_date = format_date_value(quote.trade_time)
        if quote_date != trade_date:
            continue
        limits = limits_by_code.get(quote.code)
        if limits is None:
            continue
        if _price_matches(quote.close, limits.limit_up):
            candidates.append(
                LimitOrderAmountItem(
                    code=quote.code,
                    trade_date=trade_date,
                    limit_side="up",
                    market="",
                    close=quote.close,
                    limit_price=limits.limit_up,
                    captured_at="",
                )
            )
        if _price_matches(quote.close, limits.limit_down):
            candidates.append(
                LimitOrderAmountItem(
                    code=quote.code,
                    trade_date=trade_date,
                    limit_side="down",
                    market="",
                    close=quote.close,
                    limit_price=limits.limit_down,
                    captured_at="",
                )
            )
    return candidates


def _source_package_call(package_id: str, handler_name: str, *args: object) -> object:
    handler = get_default_source_package_registry().get_handler(package_id, handler_name)
    return handler(*args)


def _source_package_singleton(package_id: str, handler_name: str, *args: object) -> list[object]:
    item = _source_package_call(package_id, handler_name, *args)
    return [item] if item is not None else []


def _fetch_tushare_authority_shards(
    settings: QuoteMuxSettings,
) -> dict[str, list[StockBasicInfo]]:
    instances = tuple(
        instance
        for instance in settings.get_contract_source_instances("stocks.catalog", ("tushare",))
        if instance.package_id == "tushare"
    )
    if instances == ():
        raise StockAuthorityInputError("stocks.catalog has no configured Tushare authority instance")
    authority_instance = instances[0]
    shards: dict[str, list[StockBasicInfo]] = {}
    for status in REQUIRED_AUTHORITY_SHARDS:
        try:
            def fetch_shard(current_status: str = status) -> list[StockBasicInfo]:
                result = _source_package_call(
                    authority_instance.package_id,
                    "get_stock_catalog",
                    [],
                    "",
                    "",
                    current_status,
                    True,
                    10_000,
                    0,
                    True,
                )
                if not isinstance(result, (list, tuple)):
                    raise TypeError(
                        f"Tushare authority shard returned an invalid payload: {current_status}"
                    )
                return list(result)

            result = run_provider_request(
                "stocks.catalog",
                authority_instance.package_id,
                authority_instance.instance_id,
                "get_stock_catalog",
                authority_instance,
                fetch_shard,
                None,
            )
        except Exception as exc:
            counts = {name: len(items) for name, items in shards.items()}
            raise StockAuthorityInputError(
                f"Tushare authority shard request failed: {status}: {exc}",
                shard_counts=counts,
            ) from exc
        shards[status] = list(result)
    return shards


def _refresh_tushare_authoritative_catalog(
    settings: QuoteMuxSettings,
) -> StockReferenceReconciliationResult:
    try:
        shards = _fetch_tushare_authority_shards(settings)
    except StockAuthorityInputError as exc:
        failed_at = datetime.now(UTC)
        record_rejected_stock_authority_input(
            exc,
            source_refreshed_at_utc=failed_at,
            fresh_through=None,
        )
        raise

    refreshed_at = datetime.now(UTC)
    shard_counts = {name: len(items) for name, items in shards.items()}
    try:
        fresh_through = load_latest_completed_trading_day(refreshed_at)
    except Exception as exc:
        authority_error = StockAuthorityInputError(
            f"authoritative trading calendar unavailable: {exc}",
            shard_counts=shard_counts,
        )
        record_rejected_stock_authority_input(
            authority_error,
            source_refreshed_at_utc=refreshed_at,
            fresh_through=None,
        )
        raise authority_error from exc
    authority_input = freeze_stock_authority_input(
        shards,
        source_refreshed_at_utc=refreshed_at,
        fresh_through=fresh_through,
    )
    return reconcile_stock_authority_input(authority_input)


def _fallback_quote_freq(freq: str) -> str:
    return freq


def _fallback_quote_count(freq: str, count: int | None) -> int | None:
    return count


def _build_missing_date_ranges(start_date: str, end_date: str, existing_dates: set[str]) -> list[tuple[str, str]]:
    start_day = parse_date_text(start_date)
    end_day = parse_date_text(end_date)
    if start_day is None or end_day is None or start_day > end_day:
        return []
    missing_ranges: list[tuple[str, str]] = []
    current_start = None
    current_day = start_day
    while current_day <= end_day:
        current_text = current_day.strftime("%Y-%m-%d")
        if current_text not in existing_dates:
            if current_start is None:
                current_start = current_day
        elif current_start is not None:
            missing_ranges.append((current_start.strftime("%Y-%m-%d"), (current_day - timedelta(days=1)).strftime("%Y-%m-%d")))
            current_start = None
        current_day += timedelta(days=1)
    if current_start is not None:
        missing_ranges.append((current_start.strftime("%Y-%m-%d"), end_day.strftime("%Y-%m-%d")))
    return missing_ranges


def _expected_trade_dates(start_date: str, end_date: str, settings: QuoteMuxSettings) -> list[str]:
    from quotemux.markets import QuoteMuxMarkets
    from quotemux.requests.markets import TradingCalendarRequest

    items = QuoteMuxMarkets(settings).get_trading_calendar(
        TradingCalendarRequest(exchange="SSE", start_date=start_date, end_date=end_date, is_open=True)
    )
    return list(dict.fromkeys(format_date_value(item.trade_date) for item in items if format_date_value(item.trade_date) != ""))


def _chunk_quote_codes(codes: list[str]) -> list[list[str]]:
    return [codes[index: index + QUOTE_REQUEST_CODE_BATCH_SIZE] for index in range(0, len(codes), QUOTE_REQUEST_CODE_BATCH_SIZE)]


def _chunk_money_flow_codes(codes: list[str]) -> list[list[str]]:
    return [codes[index: index + MONEY_FLOW_REQUEST_CODE_BATCH_SIZE] for index in range(0, len(codes), MONEY_FLOW_REQUEST_CODE_BATCH_SIZE)]


def _build_quote_range_requests(grouped_ranges: dict[tuple[str, str], list[str]]) -> list[tuple[list[str], str, str]]:
    requests: list[tuple[list[str], str, str]] = []
    for (range_start, range_end), range_codes in grouped_ranges.items():
        for code_batch in _chunk_quote_codes(range_codes):
            requests.append((code_batch, range_start, range_end))
    return requests


def _stock_listing_windows(codes: list[str]) -> dict[str, tuple[str, str]]:
    listing_frame = load_stock_catalog_frame(codes, "", "", "")
    return {
        str(row["code"]).zfill(6): (
            format_date_value(row["listed_date"]) if row.get("listed_date") is not None else "",
            format_date_value(row["delisted_date"]) if row.get("delisted_date") is not None else "",
        )
        for row in listing_frame.to_dict("records")
    }


def _stock_suspension_windows(codes: list[str]) -> dict[str, list[tuple[str, str]]]:
    suspension_frame = load_stock_suspension_history_frame(codes)
    windows: dict[str, list[tuple[str, str]]] = {}
    for row in suspension_frame.to_dict("records"):
        code = str(row["code"]).zfill(6)
        start_date = format_date_value(row.get("suspend_start_date"))
        end_date = format_date_value(row.get("suspend_end_date"))
        if start_date == "" or end_date == "":
            continue
        windows.setdefault(code, []).append((start_date, end_date))
    return windows


def _is_suspended_trade_date(trade_date: str, windows: list[tuple[str, str]]) -> bool:
    return any(start_date <= trade_date <= end_date for start_date, end_date in windows)


def _code_expected_trade_dates(
    codes: list[str],
    expected_dates: list[str],
) -> dict[str, list[str]]:
    listing_windows = _stock_listing_windows(codes)
    suspension_windows = _stock_suspension_windows(codes)
    return {
        code: [
            trade_date
            for trade_date in expected_dates
            if (listing_windows.get(code, ("", ""))[0] == "" or trade_date >= listing_windows[code][0])
            and (listing_windows.get(code, ("", ""))[1] == "" or trade_date < listing_windows[code][1])
            and not _is_suspended_trade_date(trade_date, suspension_windows.get(code, []))
        ]
        for code in codes
    }


def _clip_recent_hl_range(range_start: str, range_end: str) -> tuple[str, str] | None:
    start_day = parse_date_text(range_start)
    end_day = parse_date_text(range_end)
    if start_day is None or end_day is None or start_day > end_day:
        return None
    window_start = end_day - timedelta(days=HL_SIGNAL_RECENT_WINDOW_DAYS - 1)
    clipped_start = max(start_day, window_start)
    if clipped_start > end_day:
        return None
    return clipped_start.strftime("%Y-%m-%d"), end_day.strftime("%Y-%m-%d")


def _build_hl_signal_requests(
    items: list[HLSignalItem],
    trade_date: str,
    start_date: str,
    end_date: str,
    settings: QuoteMuxSettings,
) -> list[tuple[str, str]]:
    actual_trade_date = format_date_value(trade_date)
    existing_dates = {item.trade_date for item in items}
    if actual_trade_date != "":
        return [] if actual_trade_date in existing_dates else [(actual_trade_date, actual_trade_date)]

    actual_start = format_date_value(start_date)
    actual_end = format_date_value(end_date)
    if actual_start == "" and actual_end == "":
        return [] if items != [] else [("", "")]
    if actual_start == "":
        actual_start = actual_end
    if actual_end == "":
        actual_end = actual_start

    expected_dates = _expected_trade_dates(actual_start, actual_end, settings)
    missing_ranges = build_missing_expected_date_ranges(expected_dates, existing_dates) if expected_dates != [] else _build_missing_date_ranges(actual_start, actual_end, existing_dates)
    clipped_ranges: list[tuple[str, str]] = []
    for missing_start, missing_end in missing_ranges:
        clipped = _clip_recent_hl_range(missing_start, missing_end)
        if clipped is not None:
            clipped_ranges.append(clipped)
    return clipped_ranges


def _report_period_candidates(report_period: str, start_period: str, end_period: str) -> list[str]:
    actual_period = format_date_value(report_period)
    if actual_period != "":
        return [actual_period]
    actual_start = format_date_value(start_period)
    actual_end = format_date_value(end_period)
    if actual_start == "" or actual_end == "":
        return []
    start_day = parse_date_text(actual_start)
    end_day = parse_date_text(actual_end)
    if start_day is None or end_day is None or start_day > end_day:
        return []
    rows: list[str] = []
    for year in range(start_day.year, end_day.year + 1):
        for month, day in ((3, 31), (6, 30), (9, 30), (12, 31)):
            current = start_day.replace(year=year, month=month, day=day)
            if start_day <= current <= end_day:
                rows.append(current.strftime("%Y-%m-%d"))
    return rows


def _build_shareholder_top10_requests(
    items: list[ShareholderTop10Item],
    report_period: str,
    start_period: str,
    end_period: str,
) -> list[tuple[str, str, str]]:
    expected_periods = _report_period_candidates(report_period, start_period, end_period)
    if expected_periods == []:
        return [] if items != [] else [(report_period, start_period, end_period)]
    existing_ranks_by_period: dict[str, set[int]] = {}
    for item in items:
        existing_ranks_by_period.setdefault(item.report_period, set()).add(item.rank)
    requests: list[tuple[str, str, str]] = []
    for period in expected_periods:
        existing_ranks = existing_ranks_by_period.get(period, set())
        if len(existing_ranks) < 10:
            requests.append((period, "", ""))
    return requests


def _expected_quote_trade_times(freq: str, expected_dates: list[str]) -> list[str]:
    return expected_intraday_trade_times(freq, expected_dates)


def _build_missing_time_date_ranges(expected_dates: list[str], missing_trade_times: list[str]) -> list[tuple[str, str]]:
    missing_dates = {trade_time[:10] for trade_time in missing_trade_times}
    covered_dates = {trade_date for trade_date in expected_dates if trade_date not in missing_dates}
    return build_missing_expected_date_ranges(expected_dates, covered_dates)


def _missing_quote_time_keys(code: str, freq: str, expected_trade_times: list[str], code_items: list[StockQuoteItem]) -> list[tuple[object, ...]]:
    expected_keys = [(code, trade_time, freq) for trade_time in expected_trade_times]
    existing_keys = {(item.code, _quote_time_key(item), item.freq) for item in code_items}
    return missing_expected_keys(expected_keys, existing_keys)


def _group_quote_items_by_code(items: list[StockQuoteItem], freq: str = "") -> dict[str, list[StockQuoteItem]]:
    grouped: dict[str, list[StockQuoteItem]] = {}
    for item in items:
        if (freq != "" and item.freq != freq) or invalid_daily_volume(item):
            continue
        grouped.setdefault(item.code, []).append(item)
    return grouped


def _quote_time_key(item: StockQuoteItem) -> str:
    trade_time = item.trade_time.strip().replace("T", " ")
    if len(trade_time) == 16:
        trade_time += ":00"
    if (
        len(trade_time) == 19
        and trade_time[4] == "-"
        and trade_time[7] == "-"
        and trade_time[10] == " "
        and trade_time[13] == ":"
        and trade_time[16] == ":"
    ):
        return trade_time
    return format_datetime_value(trade_time, item.freq)


def _quote_item_date(item: StockQuoteItem) -> str:
    return format_date_value(item.trade_time)


def _filter_standard_intraday_items(items: list[StockQuoteItem], freq: str, expected_dates: list[str]) -> list[StockQuoteItem]:
    if freq != "1m" or expected_dates == []:
        return items
    expected_trade_times = set(_expected_quote_trade_times(freq, expected_dates))
    return [item for item in items if _quote_time_key(item) in expected_trade_times]


def _quote_expected_dates(
    trade_date: str,
    start_date: str,
    end_date: str,
    start_time: str,
    end_time: str,
    count: int | None,
    intraday: bool,
    settings: QuoteMuxSettings,
) -> list[str]:
    if trade_date == "" and start_date == "" and end_date == "" and start_time == "" and end_time == "" and count:
        return []
    try:
        request_start_dt, request_end_dt = build_time_bounds(trade_date, start_date, end_date, start_time, end_time, count, intraday)
    except ValueError:
        start_text = start_time[:10] or end_time[:10]
        end_text = end_time[:10] or start_time[:10]
        return _expected_trade_dates(start_text, end_text, settings) if start_text != "" and end_text != "" else []
    if request_start_dt is None or request_end_dt is None:
        return []
    actual_start = request_start_dt.strftime("%Y-%m-%d")
    actual_end = request_end_dt.strftime("%Y-%m-%d")
    return _expected_trade_dates(actual_start, actual_end, settings)


def _local_quote_expected_dates(
    trade_date: str,
    start_date: str,
    end_date: str,
    start_time: str,
    end_time: str,
    count: int | None,
    intraday: bool,
) -> list[str]:
    if trade_date == "" and start_date == "" and end_date == "" and start_time == "" and end_time == "" and count:
        return []
    request_start_dt, request_end_dt = build_time_bounds(trade_date, start_date, end_date, start_time, end_time, count, intraday)
    if request_start_dt is None or request_end_dt is None:
        return []
    return [item.trade_date for item in get_local_trading_calendar("SSE", request_start_dt.strftime("%Y-%m-%d"), request_end_dt.strftime("%Y-%m-%d"), True)]


def _limit_quote_items(items: list[StockQuoteItem], limit: int | None) -> list[StockQuoteItem]:
    if limit is None:
        return items
    if limit < 1:
        raise ValueError("limit 蹇呴』澶т簬 0")
    return items[:limit]


def _build_quote_code_summaries(
    codes: list[str],
    total_items: list[StockQuoteItem],
    returned_items: list[StockQuoteItem],
    coverage_items: list[StockQuoteItem],
    freq: str,
    expected_dates: list[str],
    count: int | None,
    excluded_st_codes: set[str],
    meta_detail: str = "summary",
) -> list[StockQuoteCodeSummary]:
    summaries: list[StockQuoteCodeSummary] = []
    expected_trade_times = _expected_quote_trade_times(freq, expected_dates)
    expected_bar_count = len(expected_dates) if freq in {"1d", "1w", "1mo"} else len(expected_trade_times)
    code_expected_dates_by_code = _code_expected_trade_dates(codes, expected_dates)
    total_items_by_code = _group_quote_items_by_code(total_items, freq)
    returned_items_by_code = total_items_by_code if returned_items is total_items else _group_quote_items_by_code(returned_items, freq)
    coverage_items_by_code = total_items_by_code if coverage_items is total_items else _group_quote_items_by_code(coverage_items, freq)
    for code in codes:
        code_total_items = total_items_by_code.get(code, [])
        code_returned_items = returned_items_by_code.get(code, [])
        code_coverage_items = coverage_items_by_code.get(code, [])
        trade_times = [item.trade_time for item in code_returned_items]
        excluded_by_st = code in excluded_st_codes
        if excluded_by_st:
            summaries.append(
                StockQuoteCodeSummary(
                    code=code,
                    row_count=0,
                    expected_bar_count=expected_bar_count,
                    actual_bar_count=0,
                    missing_count=0,
                    first_trade_time="",
                    last_trade_time="",
                    complete=False,
                    truncated=False,
                    missing_trade_dates=[],
                    missing_trade_times=[],
                )
            )
            continue
        code_expected_dates = code_expected_dates_by_code.get(code, [])
        code_expected_trade_times = _expected_quote_trade_times(freq, code_expected_dates)
        code_expected_trade_time_set = set(code_expected_trade_times)
        normalized_coverage_times = {_quote_time_key(item) for item in code_coverage_items}
        if freq in {"1d", "1w", "1mo"}:
            code_expected_date_set = set(code_expected_dates)
            actual_dates = {
                _quote_item_date(item)
                for item in code_coverage_items
                if _quote_item_date(item) in code_expected_date_set
            }
        else:
            actual_dates = {
                trade_time[:10]
                for trade_time in normalized_coverage_times
                if trade_time in code_expected_trade_time_set
            }
        missing_time_keys = _missing_quote_time_keys(code, freq, code_expected_trade_times, code_coverage_items)
        missing_trade_dates = [trade_date for trade_date in code_expected_dates if trade_date not in actual_dates]
        full_missing_trade_times = [str(key[1]) for key in missing_time_keys]
        truncated = len(code_returned_items) < len(code_total_items)
        enough_count = count is None or len(code_total_items) >= count
        complete = missing_trade_dates == [] and full_missing_trade_times == [] and enough_count and not truncated
        summaries.append(
            StockQuoteCodeSummary(
                code=code,
                row_count=len(code_returned_items),
                expected_bar_count=len(code_expected_dates) if freq in {"1d", "1w", "1mo"} else len(code_expected_trade_times),
                actual_bar_count=len(actual_dates) if freq in {"1d", "1w", "1mo"} else len(normalized_coverage_times & code_expected_trade_time_set),
                missing_count=len(full_missing_trade_times) if code_expected_trade_times else len(missing_trade_dates),
                first_trade_time=min(trade_times) if trade_times else "",
                last_trade_time=max(trade_times) if trade_times else "",
                complete=complete,
                truncated=truncated,
                missing_trade_dates=missing_trade_dates,
                missing_trade_times=full_missing_trade_times if meta_detail == "full" else [],
            )
        )
    return summaries


def _build_stock_quotes_query_result(
    codes: list[str],
    total_items: list[StockQuoteItem],
    returned_source_items: list[StockQuoteItem],
    coverage_items: list[StockQuoteItem],
    freq: str,
    limit: int | None,
    expected_dates: list[str],
    count: int | None,
    excluded_st_codes: set[str],
    meta_detail: str = "summary",
    data_version: str = "",
) -> StockQuotesQueryResult:
    returned_items = _limit_quote_items(returned_source_items, limit)
    summaries = _build_quote_code_summaries(codes, total_items, returned_items, coverage_items, freq, expected_dates, count, excluded_st_codes, meta_detail)
    truncated = len(returned_items) < len(returned_source_items)
    complete = all(item.complete for item in summaries) and not truncated
    return StockQuotesQueryResult(
        items=returned_items,
        meta=StockQuotesMeta(
            data_version=data_version,
            total_rows=len(total_items),
            returned_rows=len(returned_items),
            complete=complete,
            truncated=truncated,
            codes=summaries,
        ),
    )


def _base_source_report(contract_name: str, base_source_name: str, base_hit: bool) -> ContractReport:
    from quotemux.config_runtime.runtime import get_config_runtime

    active_snapshot = get_config_runtime().get_active_snapshot()
    return ContractReport(
        contract_name=contract_name,
        profile_id=active_snapshot.profile_id,
        profile_version=active_snapshot.version,
        source_hit_counts={base_source_name: int(base_hit)},
        source_request_counts={base_source_name: 1},
    )


def _has_explicit_quote_window(request: StockQuotesRequest) -> bool:
    return request.trade_date != "" or request.start_date != "" or request.end_date != "" or request.start_time != "" or request.end_time != ""


def _missing_ranges_are_future(missing_requests: list[tuple[list[str], str, str]]) -> bool:
    today_text = _today_text()
    for _, missing_start, missing_end in missing_requests:
        missing_date = missing_end or missing_start
        if missing_date == "" or missing_date <= today_text:
            return False
    return True


def _should_return_local_daily(request: StockQuotesRequest, missing_requests: list[tuple[list[str], str, str]]) -> bool:
    if missing_requests == []:
        return True
    if not _has_explicit_quote_window(request):
        return False
    return _missing_ranges_are_future(missing_requests)


def _missing_daily_placeholder_keys(missing_requests: list[tuple[list[str], str, str]]) -> set[tuple[str, str]]:
    keys: set[tuple[str, str]] = set()
    for codes, missing_start, missing_end in missing_requests:
        start_day = parse_date_text(missing_start)
        end_day = parse_date_text(missing_end or missing_start)
        if start_day is None or end_day is None or start_day > end_day:
            continue
        current_day = start_day
        while current_day <= end_day:
            trade_date = current_day.strftime("%Y-%m-%d")
            for code in codes:
                normalized_code = normalize_stock_code(code)
                if normalized_code != "":
                    keys.add((normalized_code.zfill(6), trade_date))
            current_day += timedelta(days=1)
    return keys


def _drop_missing_daily_placeholders(items: list[StockQuoteItem], missing_requests: list[tuple[list[str], str, str]]) -> list[StockQuoteItem]:
    items = [item for item in items if not invalid_daily_volume(item)]
    placeholder_keys = _missing_daily_placeholder_keys(missing_requests)
    if placeholder_keys == set():
        return items
    return [
        item
        for item in items
        if not (
            _is_suspended_zero_amount_daily_item(item)
            and (normalize_stock_code(item.code).zfill(6), format_date_value(item.trade_time)) in placeholder_keys
        )
    ]


def _drop_daily_snapshot_placeholders(trade_date: str, items: list[StockQuoteItem]) -> list[StockQuoteItem]:
    return [item for item in items if not _is_snapshot_placeholder(item, trade_date) and not invalid_daily_volume(item)]


def _filter_suspended_quote_items(items: list[StockQuoteItem], skip_suspended: bool, fill_missing: bool, freq: str) -> list[StockQuoteItem]:
    if freq not in {"1d", "1w", "1mo"}:
        return items
    if not skip_suspended:
        return items
    return [item for item in items if not item.is_suspended]


def _find_st_codes(items: list[StockQuoteItem]) -> set[str]:
    return {item.code for item in items if item.is_st}


def _filter_st_quote_items(items: list[StockQuoteItem], skip_st: bool, freq: str) -> tuple[list[StockQuoteItem], set[str]]:
    if not skip_st or freq not in {"1d", "1w", "1mo"}:
        return items, set()
    excluded_codes = _find_st_codes(items)
    if not excluded_codes:
        return items, set()
    return [item for item in items if item.code not in excluded_codes], excluded_codes


def _apply_quote_filters(items: list[StockQuoteItem], skip_suspended: bool, skip_st: bool, fill_missing: bool, freq: str) -> tuple[list[StockQuoteItem], set[str]]:
    filtered_items, excluded_st_codes = _filter_st_quote_items(items, skip_st, freq)
    return _filter_suspended_quote_items(filtered_items, skip_suspended, fill_missing, freq), excluded_st_codes


def _apply_snapshot_filters(items: list[StockQuoteItem], skip_suspended: bool, skip_st: bool) -> list[StockQuoteItem]:
    filtered_items, _ = _apply_quote_filters(items, skip_suspended, skip_st, True, "1d")
    return filtered_items


def _build_local_daily_query_result(
    contract_name: str,
    request: StockQuotesRequest,
    local_items: list[StockQuoteItem],
    actual_freq: str,
    actual_limit: int | None,
    actual_adjust: str,
    request_freq: str,
    request_count: int | None,
    settings: QuoteMuxSettings,
) -> tuple[StockQuotesQueryResult, ContractReport]:
    st_filtered_items, excluded_st_codes = _filter_st_quote_items(local_items, request.skip_st, actual_freq)
    filtered_items = _filter_suspended_quote_items(st_filtered_items, request.skip_suspended, request.fill_missing, actual_freq)
    trimmed_items = trim_items_per_key(filtered_items, "code", "trade_time", request.count)
    sorted_items = sort_items(trimmed_items, ("code", "trade_time"))
    expected_dates = _local_quote_expected_dates(request.trade_date, request.start_date, request.end_date, request.start_time, request.end_time, request_count, request_freq != "1d") if request.data_version != "" else _quote_expected_dates(request.trade_date, request.start_date, request.end_date, request.start_time, request.end_time, request_count, request_freq != "1d", settings)
    report = _base_source_report(contract_name, "fact.stock_daily_1d", local_items != [])
    return _build_stock_quotes_query_result(request.codes, filtered_items, sorted_items, st_filtered_items, actual_freq, actual_limit, expected_dates, request.count, excluded_st_codes, request.meta_detail, request.data_version), report


def _build_missing_quote_requests(
    codes: list[str],
    current_items: list[StockQuoteItem],
    freq: str,
    trade_date: str,
    start_date: str,
    end_date: str,
    start_time: str,
    end_time: str,
    count: int | None,
    settings: QuoteMuxSettings,
) -> list[tuple[list[str], str, str]]:
    if freq == "1d":
        current_items = [item for item in current_items if not invalid_daily_volume(item)]
    current_items_by_code = _group_quote_items_by_code(current_items, freq)
    if trade_date == "" and start_date == "" and end_date == "" and start_time == "" and end_time == "" and count:
        if has_enough_stock_quote_rows(current_items, codes, count, "code"):
            return []
        missing_codes = [code for code in codes if len(current_items_by_code.get(code, [])) < count]
        return [(code_batch, "", "") for code_batch in _chunk_quote_codes(missing_codes)] if missing_codes else []
    if freq in {"1w", "1mo"}:
        return [] if current_items else [(codes, trade_date or start_date, trade_date or end_date)]
    if freq != "1d":
        if has_enough_stock_quote_rows(current_items, codes, count, "code"):
            return []
        request_start_dt, request_end_dt = build_time_bounds(trade_date, start_date, end_date, start_time, end_time, count, True)
        actual_start_date = request_start_dt.strftime("%Y-%m-%d") if request_start_dt is not None else ""
        actual_end_date = request_end_dt.strftime("%Y-%m-%d") if request_end_dt is not None else ""
        if actual_start_date == "" and actual_end_date == "":
            missing_codes = [code for code in codes if len(current_items_by_code.get(code, [])) < (count or 1)]
            return [(code_batch, "", "") for code_batch in _chunk_quote_codes(missing_codes)]
        if actual_start_date == "":
            actual_start_date = actual_end_date
        if actual_end_date == "":
            actual_end_date = actual_start_date
        grouped_ranges: dict[tuple[str, str], list[str]] = {}
        expected_trade_dates = _expected_trade_dates(actual_start_date, actual_end_date, settings)
        expected_trade_times = _expected_quote_trade_times(freq, expected_trade_dates)
        code_expected_dates_by_code = _code_expected_trade_dates(codes, expected_trade_dates)
        for code in codes:
            code_items = current_items_by_code.get(code, [])
            existing_dates = {_quote_item_date(item) for item in code_items if not _is_suspended_zero_amount_daily_item(item)}
            code_expected_dates = code_expected_dates_by_code.get(code, [])
            code_expected_trade_times = _expected_quote_trade_times(freq, code_expected_dates)
            if code_expected_trade_times:
                missing_times = [str(key[1]) for key in _missing_quote_time_keys(code, freq, code_expected_trade_times, code_items)]
                missing_ranges = _build_missing_time_date_ranges(code_expected_dates, missing_times)
            else:
                missing_ranges = build_missing_expected_date_ranges(code_expected_dates, existing_dates)
            if missing_ranges == [] and expected_trade_dates == []:
                missing_ranges = _build_missing_date_ranges(actual_start_date, actual_end_date, existing_dates)
            for missing_start, missing_end in missing_ranges:
                grouped_ranges.setdefault((missing_start, missing_end), []).append(code)
        return _build_quote_range_requests(grouped_ranges)
    request_start_dt, request_end_dt = build_time_bounds(trade_date, start_date, end_date, start_time, end_time, count, False)
    actual_start_date = request_start_dt.strftime("%Y-%m-%d") if request_start_dt is not None else ""
    actual_end_date = request_end_dt.strftime("%Y-%m-%d") if request_end_dt is not None else ""
    if actual_start_date == "" and actual_end_date == "":
        if has_enough_stock_quote_rows(current_items, codes, count, "code"):
            return []
        missing_codes = [code for code in codes if sum(1 for item in current_items if item.code == code) < (count or 1)]
        return [(code_batch, "", "") for code_batch in _chunk_quote_codes(missing_codes)] if missing_codes else []
    if actual_start_date == "":
        actual_start_date = actual_end_date
    if actual_end_date == "":
        actual_end_date = actual_start_date
    expected_trade_dates = _expected_trade_dates(actual_start_date, actual_end_date, settings)
    code_expected_dates_by_code = _code_expected_trade_dates(codes, expected_trade_dates)
    grouped_ranges: dict[tuple[str, str], list[str]] = {}
    for code in codes:
        existing_dates = {_quote_item_date(item) for item in current_items_by_code.get(code, []) if not _is_suspended_zero_amount_daily_item(item)}
        code_expected_dates = code_expected_dates_by_code.get(code, [])
        missing_ranges = build_missing_expected_date_ranges(code_expected_dates, existing_dates)
        if missing_ranges == [] and expected_trade_dates == []:
            missing_ranges = _build_missing_date_ranges(actual_start_date, actual_end_date, existing_dates)
        for missing_start, missing_end in missing_ranges:
            grouped_ranges.setdefault((missing_start, missing_end), []).append(code)
    return _build_quote_range_requests(grouped_ranges)


def _has_complete_stock_snapshot_item(item: StockQuoteItem) -> bool:
    return not invalid_daily_volume(item) and not _is_suspended_zero_amount_daily_item(item) and item.close is not None and item.pre_close is not None and item.pct_chg is not None and item.amount is not None


def _is_suspended_zero_amount_daily_item(item: StockQuoteItem) -> bool:
    return item.freq == "1d" and item.is_suspended and (item.amount is None or item.amount == 0)


def _is_snapshot_placeholder(item: StockQuoteItem, trade_date: str) -> bool:
    return format_date_value(item.trade_time) == trade_date and _is_suspended_zero_amount_daily_item(item)


def _scoped_quotes(items: list[StockQuoteItem]) -> list[StockQuoteItem]:
    return [item for item in items if stock_in_scope(item.code, getattr(item, "market", ""))]


def _ordinary_a_snapshot_code(value: object, market: object = "") -> str | None:
    try:
        code = scoped_stock_code(value, market)
    except ValueError:
        return None
    if code.startswith(("600", "601", "603", "605", "688")):
        return code
    if code.startswith(("000", "001", "002", "003", "300", "301", "302")):
        return code
    return None


def _validate_daily_snapshot_codes(codes: list[str]) -> list[str]:
    if not codes:
        return []
    validated: list[str] = []
    for raw_code in codes:
        code = _ordinary_a_snapshot_code(raw_code)
        if code is None:
            raise ValueError(f"日线快照目标必须是沪深普通 A 股: {raw_code!r}")
        validated.append(code)
    return list(dict.fromkeys(validated))


def _validate_snapshot_response(items: list[StockQuoteItem] | None, requested_codes: list[str]) -> list[StockQuoteItem]:
    if items is None:
        raise RuntimeError("日线快照 provider 返回 None")
    if not isinstance(items, list):
        raise TypeError("日线快照 provider 必须返回 StockQuoteItem 列表")
    requested = set(requested_codes)
    validated: list[StockQuoteItem] = []
    for item in items:
        if not isinstance(item, StockQuoteItem):
            raise TypeError("日线快照 provider 返回了非 StockQuoteItem")
        code = _ordinary_a_snapshot_code(item.code, getattr(item, "market", ""))
        if code is None or code not in requested:
            raise ValueError(f"日线快照 provider 返回目标范围外证券: {item.code!r}")
        validated.append(item)
    return _provider_quotes(validated)


def _usable_quotes(items: list[StockQuoteItem]) -> list[StockQuoteItem]:
    return [item for item in _scoped_quotes(items) if not invalid_daily_volume(item)]


def _provider_quotes(items: list[StockQuoteItem]) -> list[StockQuoteItem]:
    # A partial response must not seed the merge with invalid high-priority
    # values or allow the rest of the same corrupt batch to be persisted.
    scoped = _scoped_quotes(items)
    if any(invalid_daily_volume(item) for item in scoped):
        raise ValueError("正成交额股票日线缺少有效整数股数")
    return scoped


def _snapshot_complete_codes(active_frame, items: list[StockQuoteItem], trade_date: str) -> tuple[list[str], set[str]]:
    active_codes: list[str] = []
    suspended_codes: set[str] = set()
    for row in active_frame.to_dict("records"):
        code = _ordinary_a_snapshot_code(row["code"], row.get("market", ""))
        if code is None:
            continue
        if bool(row.get("has_authoritative_suspension", False)):
            continue
        active_codes.append(code)
        if bool(row.get("is_suspended", False)):
            suspended_codes.add(code)
    complete_codes = {
        scoped_stock_code(item.code)
        for item in items
        if item.freq == "1d" and stock_in_scope(item.code)
        and format_date_value(item.trade_time) == trade_date
        and _has_complete_stock_snapshot_item(item)
    }
    suspended_fact_codes = {
        scoped_stock_code(item.code)
        for item in items
        if item.freq == "1d" and stock_in_scope(item.code)
        and format_date_value(item.trade_time) == trade_date
        and _is_suspended_zero_amount_daily_item(item)
        and item.close is not None
        and item.pre_close is not None
        and item.pct_chg is not None
    }
    return active_codes, complete_codes | (suspended_codes & suspended_fact_codes)


def _has_market_wide_snapshot_placeholders(trade_date: str, items: list[StockQuoteItem], active_count: int) -> bool:
    if active_count < SNAPSHOT_FULL_REFRESH_MISSING_THRESHOLD:
        return False
    placeholder_count = sum(1 for item in items if _is_snapshot_placeholder(item, trade_date))
    return placeholder_count >= int(active_count * 0.9)


def _missing_snapshot_codes(trade_date: str, items: list[StockQuoteItem], limit: int = MARKET_DAILY_SNAPSHOT_LIMIT, offset: int = 0, active_frame=None) -> list[str]:
    if active_frame is None:
        active_frame = load_stock_active_codes_frame(trade_date)
    if active_frame.empty:
        return [item.code for item in _scoped_quotes(items) if item.freq == "1d" and format_date_value(item.trade_time) == trade_date and not _has_complete_stock_snapshot_item(item)]
    active_codes, complete_codes = _snapshot_complete_codes(active_frame, items, trade_date)
    page_codes = active_codes[: offset + limit]
    existing_codes = complete_codes
    return [code for code in dict.fromkeys(page_codes) if code != "" and code not in existing_codes]


def _build_snapshot_requests(trade_date: str, items: list[StockQuoteItem], limit: int = MARKET_DAILY_SNAPSHOT_LIMIT, offset: int = 0, invalid_codes: set[str] | None = None) -> list[tuple[list[str], str]]:
    active_frame = load_stock_active_codes_frame(trade_date)
    items = _scoped_quotes(items)
    if not active_frame.empty:
        active_codes, complete_codes = _snapshot_complete_codes(active_frame, items, trade_date)
        expected_codes = set(active_codes[: offset + limit])
        expected_count = len(expected_codes)
        actual_codes = complete_codes
        if len(actual_codes & expected_codes) == expected_count:
            return []
    missing_codes = _missing_snapshot_codes(trade_date, items, limit, offset, active_frame)
    if active_frame.empty and invalid_codes:
        missing_codes = sorted(set(missing_codes) | _unrepaired_daily_codes(trade_date, items, invalid_codes))
    if missing_codes != []:
        # Keep the provider timeout and package checkpoint at one security per
        # request.  The Tushare rate limiter can legitimately wait almost one
        # minute for a slot.  A multi-code call would hide successes behind a
        # later timeout, while per-code calls let the package persist each
        # completed identity and safely skip it on a retry.
        return [([code], trade_date) for code in dict.fromkeys(missing_codes)]
    if any(not _has_complete_stock_snapshot_item(item) for item in items):
        return []
    return []


def _unrepaired_daily_codes(trade_date: str, items: list[StockQuoteItem], invalid_codes: set[str]) -> set[str]:
    return invalid_codes - {
        item.code for item in items
        if item.freq == "1d" and format_date_value(item.trade_time) == trade_date and _has_complete_stock_snapshot_item(item)
    }


def _assert_daily_snapshot_coverage(trade_date: str, items: list[StockQuoteItem], limit: int, offset: int, invalid_codes: set[str] | None = None) -> None:
    active_frame = load_stock_active_codes_frame(trade_date)
    if active_frame.empty:
        if invalid_codes and _unrepaired_daily_codes(trade_date, items, invalid_codes):
            raise RuntimeError(f"股票日线快照缺少有效成交股数：trade_date={trade_date}")
        raise RuntimeError(f"股票日线快照无法验证覆盖率：沪深 A 股目录为空，trade_date={trade_date}")
    items = _scoped_quotes(items)
    active_codes, actual_codes = _snapshot_complete_codes(active_frame, items, trade_date)
    if _has_market_wide_snapshot_placeholders(trade_date, items, len(active_codes)):
        raise RuntimeError(f"股票日线快照为全市场占位数据：trade_date={trade_date}")
    active_code_set = set(active_codes)
    expected_count = min(len(active_codes), offset + limit)
    actual_count = len(actual_codes & set(sorted(active_code_set)[: offset + limit]))
    if actual_count != expected_count:
        raise RuntimeError(f"股票日线快照不完整：trade_date={trade_date} expected={expected_count} actual={actual_count}")


def _build_steps(freq: str, request_freq: str, request_count: int | None, actual_adjust: str, settings: QuoteMuxSettings) -> tuple[ProviderStep[StockQuoteItem], ...]:
    handlers = {
        "get_stock_quotes": lambda instance: lambda missing_codes, missing_start, missing_end: _provider_quotes(_source_package_call(instance.package_id, "get_stock_quotes", missing_codes, request_freq, "", missing_start, missing_end, "", "", request_count, actual_adjust)),
    }
    if freq in {"1d", "1w", "1mo"}:
        fallback_order = DAILY_QUOTE_SOURCE_ORDER
    else:
        fallback_order = INTRADAY_QUOTE_SOURCE_ORDER
    capability_id = "stocks.quotes.daily" if freq in {"1d", "1w", "1mo"} else "stocks.quotes.intraday"
    return SourceInstanceExecutor(settings).build_steps(capability_id, handlers, fallback_order)


def _build_daily_snapshot_steps(settings: QuoteMuxSettings) -> tuple[ProviderStep[StockQuoteItem], ...]:
    def supports_targeted_snapshot(package_id: str, handler: object) -> bool:
        try:
            signature = inspect.signature(handler)
        except (TypeError, ValueError):
            signature = None
        if signature is not None:
            explicit = any(
                parameter.kind not in (inspect.Parameter.VAR_POSITIONAL, inspect.Parameter.VAR_KEYWORD)
                for parameter in signature.parameters.values()
            )
            if explicit:
                try:
                    signature.bind("2026-12-16", ["600000"])
                except TypeError:
                    return False
                return True
        # Isolated handlers expose a generic (*args, **kwargs) wrapper. The
        # Tushare package advertises the target-list contract through its
        # manifest version so older installed wheels safely use get_stock_quotes.
        if package_id != "tushare":
            return False
        try:
            version = tuple(int(part) for part in get_default_source_package_registry().get_manifest(package_id).version.split("."))
        except (AttributeError, TypeError, ValueError):
            return False
        return version >= (2026, 4, 31)

    def fetch_snapshot(package_id: str, missing_codes: list[str], request_trade_date: str) -> list[StockQuoteItem]:
        target_codes = _validate_daily_snapshot_codes(missing_codes)
        if target_codes == []:
            return []
        registry = get_default_source_package_registry()
        snapshot_handler = registry.get_handler(package_id, "get_stock_daily_snapshot_full")
        if not supports_targeted_snapshot(package_id, snapshot_handler):
            if package_id == "tushare":
                raise RuntimeError(
                    "Tushare package does not advertise the targeted daily snapshot contract; upgrade the package before use"
                )
            # An older installed handler can only be used through bounded,
            # per-code quote requests. Each response is checked before merge.
            quote_items: list[StockQuoteItem] = []
            for code in target_codes:
                response = _provider_quotes(
                    _source_package_call(
                        package_id,
                        "get_stock_quotes",
                        [code],
                        "1d",
                        request_trade_date,
                        "",
                        "",
                        "",
                        "",
                        None,
                        "none",
                    )
                )
                quote_items.extend(_validate_snapshot_response(response, [code]))
            return quote_items
        snapshot_items = _provider_quotes(_source_package_call(package_id, "get_stock_daily_snapshot_full", request_trade_date, target_codes))
        return _validate_snapshot_response(snapshot_items, target_codes)

    def fetch_quotes(package_id: str, missing_codes: list[str], request_trade_date: str) -> list[StockQuoteItem]:
        target_codes = _validate_daily_snapshot_codes(missing_codes)
        if target_codes == []:
            return []
        quote_items: list[StockQuoteItem] = []
        for code in target_codes:
            response = _provider_quotes(
                _source_package_call(
                    package_id,
                    "get_stock_quotes",
                    [code],
                    "1d",
                    request_trade_date,
                    "",
                    "",
                    "",
                    "",
                    None,
                    "none",
                )
            )
            quote_items.extend(_validate_snapshot_response(response, [code]))
        return quote_items

    handlers = {
        "get_stock_daily_snapshot_full": lambda instance: lambda missing_codes, request_trade_date: fetch_snapshot(instance.package_id, missing_codes, request_trade_date),
        "get_stock_quotes": lambda instance: lambda missing_codes, request_trade_date: fetch_quotes(instance.package_id, missing_codes, request_trade_date),
    }
    return SourceInstanceExecutor(settings).build_steps(
        "stocks.quotes.daily_snapshot",
        handlers,
        ("tushare", "efinance", "akshare", "mootdx", "opentdx", "a_stock_data"),
    )


def _financial_codes(codes: str) -> list[str]:
    if codes == "":
        return []
    return list(dict.fromkeys(scoped_stock_code(code) for code in codes.split(",")))


def _indicator_codes_from_params(code: str, codes: str) -> list[str]:
    explicit = [scoped_stock_code(code)] if code else []
    return list(dict.fromkeys(explicit + _financial_codes(codes)))


_CCASS_CAPABILITIES = {"stocks.ownership.ccass_holdings", "stocks.ownership.ccass_holding_details"}
_HK_MARKETS = {"HK", "HKEX", "XHKG", "SEHK", "香港", "港股"}


def _hong_kong_stock_code(value: object) -> str:
    code, dot, exchange = str(value).strip().upper().partition(".")
    if dot and code in _HK_MARKETS:
        code, exchange = exchange, code
    if 1 <= len(code) <= 5 and code.isascii() and code.isdigit() and (not dot or exchange in _HK_MARKETS):
        return code
    return ""


def _financial_item_code(item: object, capability_id: str) -> str:
    def field(name: str) -> object:
        return item.get(name, "") if isinstance(item, Mapping) else getattr(item, name, "")

    if capability_id in _CCASS_CAPABILITIES or (
        capability_id == "stocks.reference.hk_connect_targets" and field("direction") == "southbound"
    ):
        code = _hong_kong_stock_code(field("code"))
        if code:
            for name in ("market", "exchange", "stock_market"):
                value = field(name)
                if value is not None and str(value).strip().upper() not in _HK_MARKETS | {"", "NAN", "<NA>"}:
                    raise ValueError(f"conflicting Hong Kong stock market: {value}")
            ts_code = field("ts_code")
            if ts_code and _hong_kong_stock_code(ts_code) != code:
                raise ValueError(f"conflicting Hong Kong stock identities: {code}, {ts_code}")
            return code
    return scoped_stock_item_code(item)


def _financial_item_in_scope(
    item: object, requested_codes: frozenset[str] = frozenset(), capability_id: str = "",
) -> bool:
    try:
        code = _financial_item_code(item, capability_id)
    except ValueError:
        return False
    return not requested_codes or code in requested_codes


def _scoped_financial_items(
    items: list, requested_codes: frozenset[str] = frozenset(), capability_id: str = "",
) -> list:
    scoped_items = []
    for item in items:
        try:
            code = _financial_item_code(item, capability_id)
        except ValueError:
            continue
        if requested_codes and code not in requested_codes:
            continue
        scoped_items.append(item if item.code == code else item.model_copy(update={"code": code}))
    return scoped_items


def _financial_request_codes(identity: dict[str, object]) -> frozenset[str]:
    requested = set()
    for key in ("code", "codes"):
        value = identity.get(key, "")
        if isinstance(value, str):
            requested.update(_financial_codes(value))
        elif isinstance(value, (list, tuple)):
            requested.update(scoped_stock_code(code) for code in value)
    return frozenset(requested)


def _ccass_request_codes(code: str) -> frozenset[str]:
    return frozenset({_hong_kong_stock_code(code) or scoped_stock_code(code)}) if code else frozenset()


def _execute_financial_query(spec: CapabilityQuerySpec):
    if spec.capability_id in _CCASS_CAPABILITIES:
        requested_codes = _ccass_request_codes(str(spec.store_identity.get("code", "")))
    else:
        requested_codes = _financial_request_codes(spec.store_identity)
    store_identity = spec.store_identity
    if spec.capability_id in STOCK_FINANCIAL_SCOPED_COVERAGE:
        store_identity = {**store_identity, "market_scope": STOCK_FINANCIAL_MARKET_SCOPE}
    return execute_capability_query(replace(
        spec,
        store_identity=store_identity,
        filter_items=lambda items: _scoped_financial_items(items, requested_codes, spec.capability_id),
        filter_store_payload=lambda payload: _financial_item_in_scope(payload, requested_codes, spec.capability_id),
    ))


def _fetch_financial_rows(fetch) -> list:
    """Read provider pages before applying the caller's market-scoped offset."""
    result = []
    offset = 0
    seen_pages: set[str] = set()
    while True:
        page = fetch(FINANCIAL_SOURCE_PAGE_SIZE, offset)
        if not page:
            return result
        page_digest = sha256(repr([item.model_dump() for item in page]).encode("utf-8")).hexdigest()
        if page_digest in seen_pages:
            raise RuntimeError("financial provider repeated a page")
        seen_pages.add(page_digest)
        result.extend(page)
        if len(page) < FINANCIAL_SOURCE_PAGE_SIZE:
            return result
        offset += len(page)


def _missing_financial_code_request(items: list, requested_codes: list[str]) -> list[tuple[list[str]]]:
    if not requested_codes:
        return [] if items else [([],)]
    present = {item.code for item in items}
    missing = [code for code in requested_codes if code not in present]
    return [(missing,)] if missing else []


def _single_day_indicator_request(trade_date: str, start_date: str, end_date: str) -> str:
    actual_trade_date = format_date_value(trade_date)
    if actual_trade_date:
        return actual_trade_date
    actual_start = format_date_value(start_date)
    actual_end = format_date_value(end_date)
    if actual_start and not actual_end:
        return actual_start
    if actual_end and not actual_start:
        return actual_end
    if actual_start and actual_end and actual_start == actual_end:
        return actual_start
    return ""


def _stock_finance_window(trade_date: str, start_date: str = "", end_date: str = "") -> tuple[date, date]:
    first, last = normalize_date_range(trade_date, start_date, end_date)
    start, end = date.fromisoformat(first), date.fromisoformat(last)
    if start > end:
        raise ValueError("start_date 不能晚于 end_date")
    return start, end


def _use_local_stock_finance(window: tuple[date, date]) -> bool:
    return is_strict_public_read() or window[0] <= FORMAL_FINANCE_DAY <= window[1]


def _stock_finance_history_windows(start: date, end: date) -> list[tuple[date, date]]:
    if not start <= FORMAL_FINANCE_DAY <= end:
        return [(start, end)]
    windows = []
    if start < FORMAL_FINANCE_DAY:
        windows.append((start, FORMAL_FINANCE_DAY - timedelta(days=1)))
    if end > FORMAL_FINANCE_DAY:
        windows.append((FORMAL_FINANCE_DAY + timedelta(days=1), end))
    return windows


def _stock_finance_history_matches(
    item: object, window: tuple[date, date], codes: frozenset[str], view: str
) -> bool:
    try:
        code = scoped_stock_item_code(item)
        raw_day = item.get("trade_date") if isinstance(item, Mapping) else item.trade_date
        day = date.fromisoformat(format_date_value(raw_day))
    except (AttributeError, TypeError, ValueError):
        return False
    return (
        (not codes or code in codes)
        and window[0] <= day <= window[1]
        and day != FORMAL_FINANCE_DAY
        and (not view or (item.get("view") if isinstance(item, Mapping) else item.view) == view)
    )


def _load_stock_finance_history(
    capability_id: str, model_type: type[object], codes: list[str],
    window: tuple[date, date], view: str,
) -> list:
    first, last = (day.isoformat() for day in window)
    requested_codes = frozenset(codes)

    def matches(payload: object) -> bool:
        return _stock_finance_history_matches(payload, window, requested_codes, view)

    def load(selected: list[str]):
        identity = {
            "code": selected, "trade_date": first if first == last else "",
            "start_date": first, "end_date": last,
        }
        if view:
            identity["view"] = view
        try:
            items, receipt = load_store_result(capability_id, identity, model_type, payload_filter=matches)
        except (TypeError, ValueError):
            return [], None
        return [item for item in items if matches(item)], receipt

    items, receipt = load(codes)
    # The shared cache can miss the group while one code has a complete historical receipt.
    if len(codes) > 1 and (receipt is None or not receipt.hit and receipt.status != CACHE_SKIP):
        present = {scoped_stock_item_code(item) for item in items}
        for code in codes:
            if code not in present:
                covered, _ = load([code])
                items.extend(covered)
    return items


def _read_stock_finance_with_history(
    capability_id: str,
    model_type: type[object],
    codes: list[str],
    window: tuple[date, date],
    *,
    view: str = "",
) -> list:
    kind = "money_flow" if model_type is StockMoneyFlowItem else capability_id.rsplit(".", 1)[1]
    if kind == "money_flow":
        view = view or "main"
    start, end = window
    history_windows = _stock_finance_history_windows(start, end)
    # SDK calls crossing the protected day use the same read-only boundary as the HTTP routes.
    with strict_public_read_boundary():
        facts = read_stock_finance(kind, codes, start.isoformat(), end.isoformat(), view=view or "main")
        cache_ready = query_cache_dataframe(_FINANCE_HISTORY_CACHE_READABLE) if history_windows else None
        if cache_ready is None or cache_ready.empty or not bool(cache_ready.iloc[0]["readable"]):
            return facts
        result = {(item.code, item.trade_date): item for item in facts}
        for history_window in history_windows:
            for item in _load_stock_finance_history(capability_id, model_type, codes, history_window, view):
                code, day = scoped_stock_item_code(item), format_date_value(item.trade_date)
                local = result.get((code, day))
                updates = {"code": code, "trade_date": day}
                for field, value in item.model_dump(exclude={"code", "trade_date", "view"}).items():
                    if value is None or not isfinite(value):
                        updates[field] = getattr(local, field, None)
                result[(code, day)] = item.model_copy(update=updates)
        return [result[key] for key in sorted(result)]


class QuoteMuxStocks:
    def __init__(self, settings: QuoteMuxSettings) -> None:
        self._settings = settings

    def _store_list(
        self,
        capability_id: str,
        store_identity: dict[str, object],
        model_type: type[object],
        unique_fields: tuple[str, ...],
        sort_fields: tuple[str, ...],
        fetcher,
        payload_builder=None,
    ) -> list[object]:
        items, _ = self._store_list_with_report(
            capability_id,
            store_identity,
            model_type,
            unique_fields,
            sort_fields,
            fetcher,
            payload_builder,
        )
        return items

    def _store_list_with_report(
        self,
        capability_id: str,
        store_identity: dict[str, object],
        model_type: type[object],
        unique_fields: tuple[str, ...],
        sort_fields: tuple[str, ...],
        fetcher,
        payload_builder=None,
    ) -> tuple[list[object], ContractReport]:
        items, report = _execute_financial_query(
            CapabilityQuerySpec(
                capability_id=capability_id,
                store_identity=store_identity,
                model_type=model_type,
                key_fields=unique_fields,
                sort_fields=sort_fields,
                request_builder=lambda current_items: [()] if current_items == [] else [],
                provider_steps=(ProviderStep(name="provider", fetcher=lambda: list(fetcher())),),
                source_order=("provider",),
                payload_builder=payload_builder,
            )
        )
        return list(items), report

    def _source_list(
        self, capability_id: str, handlers: dict[str, object], source_order: tuple[str, ...],
        key_fields: tuple[str, ...], *, code: str = "", codes: str | list[str] = "",
    ) -> list[object]:
        requested_codes = (
            _ccass_request_codes(code) if capability_id in _CCASS_CAPABILITIES
            else _financial_request_codes({"code": code, "codes": codes})
        )
        steps = SourceInstanceExecutor(self._settings).build_steps(capability_id, handlers, source_order)

        items, _ = run_fallback_chain_with_report(
            capability_id,
            [],
            key_fields,
            lambda current_items: [] if current_items else [()],
            filter_provider_steps(steps, lambda items: _scoped_financial_items(items, requested_codes, capability_id)),
            self._settings.get_contract_source_order(capability_id, source_order),
        )
        return items

    def _store_single(self, capability_id: str, store_identity: dict[str, object], model_type: type[object], fetcher, payload_builder=None):
        items = self._store_list(
            capability_id,
            store_identity,
            model_type,
            ("code",),
            ("code",),
            lambda: [item for item in [fetcher()] if item is not None],
            payload_builder,
        )
        return items[0] if items else None

    def get_quotes(self, request: StockQuotesRequest) -> list[StockQuoteItem]:
        items, _ = self.get_quotes_with_report(request)
        return items

    def get_quotes_with_report(self, request: StockQuotesRequest) -> tuple[list[StockQuoteItem], ContractReport]:
        result, report = self.get_quotes_query_result_with_report(request)
        return result.items, report

    def get_quotes_query_result(self, request: StockQuotesRequest) -> StockQuotesQueryResult:
        result, _ = self.get_quotes_query_result_with_report(request)
        return result

    def _hydrate_missing_daily_adjustment_factors(
        self,
        missing_requests: list[tuple[list[str], str, str]],
        adjustment_base_date: str,
    ) -> None:
        requested: set[tuple[str, str, str]] = set()
        for codes, start_date, end_date in missing_requests:
            if start_date == "" or end_date == "":
                continue
            for code in codes:
                normalized_code = normalize_stock_code(code)
                if normalized_code != "":
                    requested.add((normalized_code, start_date, end_date))
        for code, start_date, end_date in sorted(requested):
            self.get_adj_factors(code, start_date, end_date, adjustment_base_date)

    def get_quotes_query_result_with_report(self, request: StockQuotesRequest, *, write_fact_ref: bool = True) -> tuple[StockQuotesQueryResult, ContractReport]:
        # model_copy(update=...) bypasses Pydantic field validation.
        codes = [scoped_stock_code(code) for code in request.codes]
        if codes != request.codes:
            request = request.model_copy(update={"codes": codes})
        if request.codes == []:
            return StockQuotesQueryResult(items=[], meta=StockQuotesMeta(total_rows=0, returned_rows=0, complete=True, truncated=False)), ContractReport.empty("stocks.quotes")
        actual_limit = None if request.limit is None else ensure_limit(request.limit)
        actual_freq = request.freq or "1d"
        actual_adjust = request.adjust or "none"
        request_freq = _fallback_quote_freq(actual_freq)
        request_count = _fallback_quote_count(actual_freq, request.count)
        contract_name = "stocks.quotes.intraday" if request_freq in {"1m", "5m", "15m", "30m", "60m", "tick"} else "stocks.quotes.daily"
        store_enabled = actual_freq not in {"1w", "1mo", "30m"}
        fact_ref_writer = get_fact_ref_writer(contract_name) if request_freq in {"1d", "1m", "30m"} and actual_adjust == "none" else None
        store_identity = {
            "codes": list(request.codes),
            "freq": actual_freq,
            "trade_date": request.trade_date,
            "start_date": request.start_date,
            "end_date": request.end_date,
            "start_time": request.start_time,
            "end_time": request.end_time,
            "count": request.count,
            "adjust": actual_adjust,
        }
        local_items: list[StockQuoteItem] = []
        local_missing_requests: list[tuple[list[str], str, str]] = []
        if request_freq == "1d":
            if actual_adjust in {"qfq", "hfq"}:
                adjustment_base_date = os.getenv("QUOTEMUX_ADJUSTMENT_BASE_DATE", "")
                if adjustment_base_date == "":
                    raise RuntimeError("QUOTEMUX_ADJUSTMENT_BASE_DATE 未配置，拒绝返回未冻结复权行情")
            else:
                adjustment_base_date = ""
            local_items = _usable_quotes(get_local_stock_quotes(request.codes, request_freq, request.trade_date, request.start_date, request.end_date, request.start_time, request.end_time, request_count, actual_adjust, adjustment_base_date))
            if request.data_version != "":
                return _build_local_daily_query_result(contract_name, request, local_items, actual_freq, actual_limit, actual_adjust, request_freq, request_count, self._settings)
            local_missing_requests = _build_missing_quote_requests(request.codes, local_items, request_freq, request.trade_date, request.start_date, request.end_date, request.start_time, request.end_time, request_count, self._settings)
            if actual_adjust in {"qfq", "hfq"} and local_missing_requests != [] and not _missing_ranges_are_future(local_missing_requests):
                raw_request = request.model_copy(update={"adjust": "none"})
                self.get_quotes_query_result_with_report(raw_request)
                self._hydrate_missing_daily_adjustment_factors(local_missing_requests, adjustment_base_date)
                local_items = _usable_quotes(get_local_stock_quotes(request.codes, request_freq, request.trade_date, request.start_date, request.end_date, request.start_time, request.end_time, request_count, actual_adjust, adjustment_base_date))
                local_missing_requests = _build_missing_quote_requests(request.codes, local_items, request_freq, request.trade_date, request.start_date, request.end_date, request.start_time, request.end_time, request_count, self._settings)
            if actual_adjust in {"qfq", "hfq"} or _should_return_local_daily(request, local_missing_requests):
                return _build_local_daily_query_result(contract_name, request, local_items, actual_freq, actual_limit, actual_adjust, request_freq, request_count, self._settings)
            base_items = _drop_missing_daily_placeholders(local_items, local_missing_requests)
        else:
            local_items = _scoped_quotes(get_local_stock_intraday_quotes(request.codes, request_freq, request.trade_date, request.start_date, request.end_date, request.start_time, request.end_time, request_count))
            base_items = local_items
        merged_items, report = execute_capability_query(
            CapabilityQuerySpec(
                capability_id=contract_name,
                store_identity=store_identity,
                model_type=StockQuoteItem,
                filter_items=_usable_quotes,
                key_fields=("code", "trade_time", "freq"),
                sort_fields=("code", "trade_time"),
                request_builder=lambda items: _build_missing_quote_requests(request.codes, items, request_freq, request.trade_date, request.start_date, request.end_date, request.start_time, request.end_time, request_count, self._settings),
                provider_steps=lambda: _build_steps(request_freq, request_freq, request_count, actual_adjust, self._settings),
                source_order=self._settings.get_contract_source_order(
                    contract_name,
                    INTRADAY_QUOTE_SOURCE_ORDER if contract_name == "stocks.quotes.intraday" else DAILY_QUOTE_SOURCE_ORDER,
                ),
                base_items=base_items,
                base_source_name="fact.stock_daily_1d" if request_freq == "1d" else ("fact.stock_bar_30m" if request_freq == "30m" else "fact.stock_bar_1m"),
                store_enabled=store_enabled and write_fact_ref,
                fact_ref_writer=fact_ref_writer if write_fact_ref else None,
            )
        )
        st_filtered_items, excluded_st_codes = _filter_st_quote_items(_usable_quotes(merged_items), request.skip_st, actual_freq)
        filtered_items = _filter_suspended_quote_items(st_filtered_items, request.skip_suspended, request.fill_missing, actual_freq)
        trimmed_items = trim_items_per_key(filtered_items, "code", "trade_time", request.count)
        sorted_items = sort_items(trimmed_items, ("code", "trade_time"))
        expected_dates = _quote_expected_dates(request.trade_date, request.start_date, request.end_date, request.start_time, request.end_time, request_count, request_freq != "1d", self._settings)
        contract_total_items = _filter_standard_intraday_items(filtered_items, actual_freq, expected_dates)
        contract_returned_items = _filter_standard_intraday_items(sorted_items, actual_freq, expected_dates)
        contract_coverage_items = _filter_standard_intraday_items(st_filtered_items, actual_freq, expected_dates)
        return _build_stock_quotes_query_result(request.codes, contract_total_items, contract_returned_items, contract_coverage_items, actual_freq, actual_limit, expected_dates, request.count, excluded_st_codes, request.meta_detail, request.data_version), report

    def get_daily_snapshot(self, request: StockDailySnapshotRequest) -> list[StockQuoteItem]:
        items, _ = self.get_daily_snapshot_with_report(request)
        return items

    def get_daily_snapshot_with_report(self, request: StockDailySnapshotRequest) -> tuple[list[StockQuoteItem], ContractReport]:
        actual_trade_date = format_date_value(request.trade_date)
        if actual_trade_date == "":
            raise ValueError("trade_date 不能为空")
        if request.limit < 1 or request.limit > MARKET_DAILY_SNAPSHOT_LIMIT:
            raise ValueError("limit 超出允许范围")
        if request.offset < 0:
            raise ValueError("offset 不能小于 0")
        invalid_codes: set[str] = set()

        def snapshot_items(rows: list[StockQuoteItem]) -> list[StockQuoteItem]:
            # Keep bad keys across local, cached and merged inputs even when
            # the active catalog is unavailable. Never let their values merge.
            usable = []
            for item in rows:
                if _ordinary_a_snapshot_code(item.code) is None:
                    continue
                if invalid_daily_volume(item):
                    if format_date_value(item.trade_time) == actual_trade_date:
                        invalid_codes.add(item.code)
                else:
                    usable.append(item)
            return usable

        def snapshot_payload(rows: list[StockQuoteItem]) -> list[object]:
            # Query cache writes precede fact writes. A failed repair must not
            # replace the only evidence that these keys were missing.
            _assert_daily_snapshot_coverage(actual_trade_date, rows, request.limit, request.offset, invalid_codes)
            return list(rows)

        local_items = snapshot_items(get_local_stock_daily_snapshot_full(actual_trade_date))
        base_items = _drop_daily_snapshot_placeholders(actual_trade_date, local_items)
        fact_ref_writer = get_fact_ref_writer("stocks.quotes.daily_snapshot")
        items, report = execute_capability_query(
            CapabilityQuerySpec(
                capability_id="stocks.quotes.daily_snapshot",
                store_identity={"trade_date": actual_trade_date},
                model_type=StockQuoteItem,
                filter_items=snapshot_items,
                payload_builder=snapshot_payload,
                key_fields=("code", "trade_time", "freq"),
                sort_fields=("code", "trade_time"),
                request_builder=lambda current_items: _build_snapshot_requests(actual_trade_date, current_items, request.limit, request.offset, invalid_codes),
                provider_steps=lambda: _build_daily_snapshot_steps(self._settings),
                source_order=self._settings.get_contract_source_order(
                    "stocks.quotes.daily_snapshot",
                    ("tushare", "efinance", "akshare", "mootdx", "opentdx", "a_stock_data"),
                ),
                base_items=base_items,
                base_source_name="fact.stock_daily_1d",
                fact_ref_writer=None,
            )
        )
        items = snapshot_items(items)
        _assert_daily_snapshot_coverage(actual_trade_date, items, request.limit, request.offset, invalid_codes)
        if fact_ref_writer is not None:
            base_by_key = {
                (item.code, item.trade_time, item.freq): item.model_dump()
                for item in base_items
            }
            provider_items = [
                item
                for item in items
                if base_by_key.get((item.code, item.trade_time, item.freq)) != item.model_dump()
            ]
            if provider_items:
                if not fact_ref_writer(provider_items):
                    raise RuntimeError("fact ref 写入失败: stocks.quotes.daily_snapshot")
                report = report.with_store_stats(write=True)
        filtered_items = _apply_snapshot_filters(items, request.skip_suspended, request.skip_st)
        return filtered_items[request.offset: request.offset + request.limit], report
    def get_daily_local_window(self, request: StockDailyLocalWindowRequest) -> list[StockQuoteItem]:
        actual_start_date = format_date_value(request.start_date)
        actual_end_date = format_date_value(request.end_date)
        if actual_start_date == "" or actual_end_date == "" or actual_start_date > actual_end_date:
            raise ValueError("start_date ? end_date ????????? start_date ???? end_date")
        if request.limit < 1:
            raise ValueError("limit ???? 0")
        if request.offset < 0:
            raise ValueError("offset ???? 0")
        items = _usable_quotes(get_local_stock_daily_local_window(actual_start_date, actual_end_date, None, 0))
        filtered_items = _apply_snapshot_filters(items, request.skip_suspended, request.skip_st)
        return filtered_items[request.offset: request.offset + request.limit]


    def _build_missing_money_flow_requests(self, items: list[StockMoneyFlowItem], trade_date: str, start_date: str, end_date: str) -> list[tuple[str, str]]:
        actual_trade_date = format_date_value(trade_date)
        if actual_trade_date:
            return [] if any(item.trade_date == actual_trade_date for item in items) else [(actual_trade_date, actual_trade_date)]
        actual_start_date = format_date_value(start_date)
        actual_end_date = format_date_value(end_date)
        if actual_start_date == "" and actual_end_date == "":
            return [("", "")] if items == [] else []
        if actual_start_date == "":
            actual_start_date = actual_end_date
        if actual_end_date == "":
            actual_end_date = actual_start_date
        expected_trade_dates = _expected_trade_dates(actual_start_date, actual_end_date, self._settings)
        existing_dates = {item.trade_date for item in items}
        missing_ranges = build_missing_expected_date_ranges(expected_trade_dates, existing_dates)
        if missing_ranges == [] and expected_trade_dates == []:
            return _build_missing_date_ranges(actual_start_date, actual_end_date, existing_dates)
        return missing_ranges

    def get_money_flow(self, code: str, trade_date: str, start_date: str, end_date: str, view: str) -> list[StockMoneyFlowItem]:
        code = scoped_stock_code(code) if code else ""
        window = _stock_finance_window(trade_date, start_date, end_date)
        if _use_local_stock_finance(window):
            return _read_stock_finance_with_history(
                "stocks.indicators.money_flow", StockMoneyFlowItem, [code] if code else [], window, view=view,
            )
        store_identity = {"code": code, "trade_date": trade_date, "start_date": start_date, "end_date": end_date, "view": view}
        handlers = {
            "get_stock_money_flow": lambda instance: lambda missing_start, missing_end: _source_package_call(instance.package_id, "get_stock_money_flow", code, trade_date, missing_start, missing_end, view),
        }
        sorted_items, _ = _execute_financial_query(
            CapabilityQuerySpec(
                capability_id="stocks.indicators.money_flow",
                store_identity=store_identity,
                model_type=StockMoneyFlowItem,
                key_fields=("code", "trade_date", "view"),
                sort_fields=("code", "trade_date"),
                request_builder=lambda items: self._build_missing_money_flow_requests(items, trade_date, start_date, end_date),
                provider_steps=lambda: SourceInstanceExecutor(self._settings).build_steps("stocks.indicators.money_flow", handlers, ("tushare", "akshare")),
                source_order=self._settings.get_contract_source_order("stocks.indicators.money_flow", ("tushare", "akshare")),
            )
        )
        return sorted_items

    def get_money_flow_batch(self, codes: str, trade_date: str, view: str) -> list[StockMoneyFlowItem]:
        """批量查询多只股票指定日期的资金流数据"""
        normalized_codes = _financial_codes(codes)
        if not normalized_codes:
            return []
        requested_codes = set(normalized_codes)
        actual_trade_date = format_date_value(trade_date)
        if actual_trade_date:
            window = _stock_finance_window(actual_trade_date)
            if _use_local_stock_finance(window):
                return _read_stock_finance_with_history(
                    "stocks.indicators.money_flow.batch", StockMoneyFlowItem, normalized_codes, window, view=view,
                )
        elif is_strict_public_read():
            raise ValueError("trade_date 不能为空")

        def build_missing_batch_requests(current_items: list[StockMoneyFlowItem]) -> list[tuple[object, ...]]:
            existing_codes = {
                item.code
                for item in current_items
                if item.trade_date == actual_trade_date and item.view == view
            }
            missing_codes = [code for code in normalized_codes if code not in existing_codes]
            return [(code_batch,) for code_batch in _chunk_money_flow_codes(missing_codes)]

        store_identity = {"code": normalized_codes, "trade_date": trade_date, "view": view}
        handlers = {
            "get_stock_money_flow_batch": lambda instance: lambda code_batch: _source_package_call(instance.package_id, "get_stock_money_flow_batch", ",".join(code_batch), trade_date, view),
        }
        sorted_items, _ = _execute_financial_query(
            CapabilityQuerySpec(
                capability_id="stocks.indicators.money_flow.batch",
                store_identity=store_identity,
                model_type=StockMoneyFlowItem,
                key_fields=("code", "trade_date", "view"),
                sort_fields=("code", "trade_date"),
                request_builder=build_missing_batch_requests,
                provider_steps=lambda: SourceInstanceExecutor(self._settings).build_steps("stocks.indicators.money_flow.batch", handlers, ("tushare", "akshare")),
                source_order=self._settings.get_contract_source_order("stocks.indicators.money_flow.batch", ("tushare", "akshare")),
            )
        )
        return [item for item in sorted_items if item.code in requested_codes and item.trade_date == actual_trade_date and item.view == view]

    def get_money_flow_snapshot(self, trade_date: str, view: str) -> list[StockMoneyFlowItem]:
        actual_trade_date = format_date_value(trade_date)
        if actual_trade_date == "":
            raise ValueError("trade_date 不能为空")
        window = _stock_finance_window(actual_trade_date)
        if _use_local_stock_finance(window):
            return _read_stock_finance_with_history(
                "stocks.indicators.money_flow.snapshot", StockMoneyFlowItem, [], window, view=view,
            )
        handlers = {
            "get_stock_money_flow_snapshot": lambda instance: lambda: _source_package_call(
                instance.package_id,
                "get_stock_money_flow_snapshot",
                actual_trade_date,
                view,
            ),
        }
        return self._store_list(
            "stocks.indicators.money_flow.snapshot",
            {"trade_date": actual_trade_date, "view": view},
            StockMoneyFlowItem,
            ("code", "trade_date", "view"),
            ("code", "trade_date"),
            lambda: self._source_list(
                "stocks.indicators.money_flow.snapshot",
                handlers,
                ("tushare",),
                ("code", "trade_date", "view"),
            ),
        )

    def get_margin_snapshot(self, trade_date: str) -> list[StockMarginItem]:
        actual_trade_date = format_date_value(trade_date)
        if actual_trade_date == "":
            raise ValueError("trade_date 不能为空")
        handlers = {
            "get_stock_margin_snapshot": lambda instance: lambda: _source_package_call(
                instance.package_id,
                "get_stock_margin_snapshot",
                actual_trade_date,
            ),
        }
        return self._store_list(
            "stocks.indicators.margin.snapshot",
            {"trade_date": actual_trade_date},
            StockMarginItem,
            ("code", "trade_date"),
            ("code", "trade_date"),
            lambda: self._source_list(
                "stocks.indicators.margin.snapshot",
                handlers,
                ("tushare",),
                ("code", "trade_date"),
            ),
        )

    def get_express_snapshot(self, announce_date: str) -> list[ExpressItem]:
        actual_announce_date = format_date_value(announce_date)
        if actual_announce_date == "":
            raise ValueError("announce_date 不能为空")
        handlers = {
            "get_stock_express_snapshot": lambda instance: lambda: _source_package_call(instance.package_id, "get_stock_express_snapshot", actual_announce_date),
        }
        return self._store_list(
            "stocks.finance.express.snapshot",
            {"announce_date": actual_announce_date},
            ExpressItem,
            ("code", "report_period", "announce_date"),
            ("announce_date", "code", "report_period"),
            lambda: self._source_list("stocks.finance.express.snapshot", handlers, ("tushare",), ("code", "report_period", "announce_date")),
        )

    def get_forecast_snapshot(self, announce_date: str) -> list[ForecastItem]:
        actual_announce_date = format_date_value(announce_date)
        if actual_announce_date == "":
            raise ValueError("announce_date 不能为空")
        handlers = {
            "get_stock_forecast_snapshot": lambda instance: lambda: _source_package_call(instance.package_id, "get_stock_forecast_snapshot", actual_announce_date),
        }
        return self._store_list(
            "stocks.finance.forecasts.snapshot",
            {"announce_date": actual_announce_date},
            ForecastItem,
            ("code", "report_period", "announce_date", "forecast_type"),
            ("announce_date", "code", "report_period", "forecast_type"),
            lambda: self._source_list("stocks.finance.forecasts.snapshot", handlers, ("tushare",), ("code", "report_period", "announce_date", "forecast_type")),
        )

    def get_financial_statements(self, codes: list[str], report_period: str, start_period: str, end_period: str, report_type: str) -> list[StockFinancialStatementItem]:
        codes = list(dict.fromkeys(scoped_stock_code(code) for code in codes))
        capability_id = "stocks.finance.statements"
        source_order = ("tushare", "akshare")
        handlers = {
            "get_stock_financial_statements": lambda instance: lambda missing_codes: _source_package_call(
                instance.package_id, "get_stock_financial_statements", missing_codes, report_period, start_period, end_period, report_type,
            ),
        }
        items, _ = _execute_financial_query(CapabilityQuerySpec(
            capability_id=capability_id,
            store_identity={
                "codes": codes, "report_period": report_period, "start_period": start_period,
                "end_period": end_period, "report_type": report_type,
            },
            model_type=StockFinancialStatementItem,
            key_fields=("code", "report_period", "report_type", "announce_date"),
            sort_fields=("code", "report_period", "announce_date", "report_type"),
            request_builder=lambda items: _missing_financial_code_request(items, codes),
            provider_steps=lambda: SourceInstanceExecutor(self._settings).build_steps(capability_id, handlers, source_order),
            source_order=self._settings.get_contract_source_order(capability_id, source_order),
        ))
        return items

    def get_finance_indicators(self, code: str, codes: str, report_period: str, start_period: str, end_period: str) -> list[StockFinanceIndicatorItem]:
        code = scoped_stock_code(code) if code else ""
        codes = ",".join(_financial_codes(codes))
        requested_codes = _indicator_codes_from_params(code, codes)
        capability_id = "stocks.finance.indicators"
        source_order = ("tushare", "akshare", "efinance")
        handlers = {
            "get_stock_finance_indicators": lambda instance: lambda missing_codes: _source_package_call(
                instance.package_id, "get_stock_finance_indicators",
                code if code in missing_codes else "", ",".join(item for item in missing_codes if item != code),
                report_period, start_period, end_period,
            ),
        }
        items, _ = _execute_financial_query(CapabilityQuerySpec(
            capability_id=capability_id,
            store_identity={
                "code": code, "codes": codes, "report_period": report_period, "start_period": start_period,
                "end_period": end_period,
            },
            model_type=StockFinanceIndicatorItem,
            key_fields=("code", "report_period"),
            sort_fields=("code", "report_period"),
            request_builder=lambda items: _missing_financial_code_request(items, requested_codes),
            provider_steps=lambda: SourceInstanceExecutor(self._settings).build_steps(capability_id, handlers, source_order),
            source_order=self._settings.get_contract_source_order(capability_id, source_order),
        ))
        return items

    def get_catalog(self, codes: list[str], name: str, exchange: str, list_status: str, include_delisted: bool, limit: int, offset: int, refresh: bool = False, data_version: str = "") -> list[StockBasicInfo]:
        codes = [scoped_stock_code(code) for code in codes]
        if exchange.strip().upper() in {"BJ", "BSE", "BJSE", "XBSE"}:
            raise ValueError(f"invalid stock exchange: {exchange}")
        if data_version != "":
            items = [item for item in get_local_stock_catalog(codes, name, exchange, list_status, include_delisted) if _catalog_item_in_scope(item)]
            return items[offset: offset + ensure_limit(limit)]
        is_authority_refresh = (
            refresh
            and not codes
            and not name
            and not exchange
            and not list_status
            and include_delisted
            and ensure_limit(limit) >= 4000
            and offset == 0
        )
        if is_authority_refresh:
            raise StockAuthorityInputError(LEGACY_CATALOG_REFRESH_PAUSED)
        items = [
            item
            for item in get_local_stock_catalog(
                codes,
                name,
                exchange,
                list_status,
                include_delisted,
            )
            if _catalog_item_in_scope(item)
        ]
        return items[offset: offset + ensure_limit(limit)]

    def get_archive(self, trade_date: str, code: str, name: str, industry: str, area: str, limit: int, offset: int) -> list[StockArchiveItem]:
        code = scoped_stock_code(code) if code else ""
        actual_limit = ensure_limit(limit)
        store_identity = {"trade_date": trade_date, "code": code, "name": name, "industry": industry, "area": area, "limit": ensure_limit(limit), "offset": offset}
        handlers = {
            "get_stock_archive": lambda instance: lambda: _fetch_financial_rows(
                lambda raw_limit, raw_offset: _source_package_call(
                    instance.package_id, "get_stock_archive", trade_date, code, name, industry, area, raw_limit, raw_offset,
                )
            ),
        }
        items = self._store_list(
            "stocks.catalog.archive",
            store_identity,
            StockArchiveItem,
            ("code", "trade_date"),
            ("trade_date", "code"),
            lambda: self._source_list("stocks.catalog.archive", handlers, ("tushare",), ("code", "trade_date"), code=code),
        )
        return items[offset:offset + actual_limit]

    def get_basic(self, code: str) -> StockBasicInfo | None:
        code = scoped_stock_code(code) if code else ""
        store_identity = {"code": code}
        handlers = {
            "get_stock_basic": lambda instance: lambda: _source_package_singleton(instance.package_id, "get_stock_basic", code),
        }
        items, _ = _execute_financial_query(
            CapabilityQuerySpec(
                capability_id="stocks.profile.basic",
                store_identity=store_identity,
                model_type=StockBasicInfo,
                key_fields=("code",),
                sort_fields=("code",),
                request_builder=lambda current_items: [()] if current_items == [] else [],
                provider_steps=lambda: SourceInstanceExecutor(self._settings).build_steps("stocks.profile.basic", handlers, ("tushare",)),
                source_order=self._settings.get_contract_source_order("stocks.profile.basic", ("tushare",)),
                base_items=get_local_stock_catalog([code], "", "", "", True),
                base_source_name="ref.stock",
                fact_ref_writer=get_fact_ref_writer("stocks.profile.basic"),
            )
        )
        return items[0] if items else None

    def get_profile(self, code: str) -> StockProfileItem | None:
        code = scoped_stock_code(code) if code else ""
        store_identity = {"code": code}
        handlers = {
            "get_company_profile": lambda instance: lambda: _source_package_singleton(instance.package_id, "get_company_profile", code),
        }
        items, _ = _execute_financial_query(
            CapabilityQuerySpec(
                capability_id="stocks.profile.company",
                store_identity=store_identity,
                model_type=StockProfileItem,
                key_fields=("code",),
                sort_fields=("code",),
                request_builder=lambda current_items: [()] if current_items == [] else [],
                provider_steps=lambda: SourceInstanceExecutor(self._settings).build_steps("stocks.profile.company", handlers, ("tushare", "akshare")),
                source_order=self._settings.get_contract_source_order("stocks.profile.company", ("tushare", "akshare")),
                payload_builder=_payloads_with_as_of_date,
            )
        )
        return items[0] if items else None

    def get_name_history(self, code: str, start_date: str, end_date: str) -> list[NameHistoryItem]:
        code = scoped_stock_code(code) if code else ""
        store_identity = {"code": code, "start_date": start_date, "end_date": end_date}
        handlers = {
            "get_stock_name_history": lambda instance: lambda: _source_package_call(instance.package_id, "get_stock_name_history", code, start_date, end_date),
        }
        items, _ = _execute_financial_query(
            CapabilityQuerySpec(
                capability_id="stocks.profile.name_history",
                store_identity=store_identity,
                model_type=NameHistoryItem,
                key_fields=("code", "start_date", "end_date", "name"),
                sort_fields=("code", "start_date", "end_date", "name"),
                request_builder=lambda current_items: [()] if current_items == [] else [],
                provider_steps=lambda: SourceInstanceExecutor(self._settings).build_steps("stocks.profile.name_history", handlers, ("tushare",)),
                source_order=self._settings.get_contract_source_order("stocks.profile.name_history", ("tushare",)),
                base_items=get_local_stock_name_history(code, start_date, end_date),
                base_source_name="ref.stock_name_history",
                fact_ref_writer=get_fact_ref_writer("stocks.profile.name_history"),
            )
        )
        return items

    def get_managers(self, code: str) -> list[StockManagerItem]:
        code = scoped_stock_code(code) if code else ""
        store_identity = {"code": code}
        handlers = {
            "get_managers": lambda instance: lambda: _source_package_call(instance.package_id, "get_managers", code),
        }
        return self._store_list(
            "stocks.profile.managers",
            store_identity,
            StockManagerItem,
            ("code", "name", "title", "begin_date"),
            ("code", "name", "begin_date"),
            lambda: self._source_list("stocks.profile.managers", handlers, ("tushare",), ("code", "name", "title", "begin_date"), code=code),
            _payloads_with_as_of_date,
        )

    def get_management_rewards(self, code: str, start_date: str, end_date: str) -> list[ManagementRewardItem]:
        code = scoped_stock_code(code) if code else ""
        store_identity = {"code": code, "start_date": start_date, "end_date": end_date}
        handlers = {
            "get_management_rewards": lambda instance: lambda: _source_package_call(instance.package_id, "get_management_rewards", code, start_date, end_date),
        }
        return self._store_list(
            "stocks.profile.management_rewards",
            store_identity,
            ManagementRewardItem,
            ("code", "ann_date", "name", "title"),
            ("code", "ann_date", "name"),
            lambda: self._source_list("stocks.profile.management_rewards", handlers, ("tushare",), ("code", "ann_date", "name", "title"), code=code),
        )

    def get_hl_signal(self, code: str, trade_date: str, start_date: str, end_date: str) -> list[HLSignalItem]:
        code = scoped_stock_code(code) if code else ""
        normalized = normalize_stock_code(code)
        if normalized == "":
            return []
        store_identity = {"code": normalized, "trade_date": trade_date, "start_date": start_date, "end_date": end_date}
        handlers = {
            "get_hl_signal": lambda instance: lambda missing_start, missing_end: _source_package_call(instance.package_id, "get_hl_signal", normalized, "", missing_start, missing_end),
        }
        items, _ = _execute_financial_query(
            CapabilityQuerySpec(
                capability_id="stocks.signals.hl",
                store_identity=store_identity,
                model_type=HLSignalItem,
                key_fields=("code", "trade_date", "signal", "first_extreme"),
                sort_fields=("code", "trade_date", "signal"),
                request_builder=lambda current_items: _build_hl_signal_requests(current_items, trade_date, start_date, end_date, self._settings),
                provider_steps=lambda: SourceInstanceExecutor(self._settings).build_steps("stocks.signals.hl", handlers, ("derived_core",)),
                source_order=self._settings.get_contract_source_order("stocks.signals.hl", ("derived_core",)),
                base_items=get_local_stock_hl_signal(normalized, trade_date, start_date, end_date),
                base_source_name="fact.stock_daily_1d",
            )
        )
        return list(items)

    def get_nine_turn(self, code: str, freq: str, trade_date: str, start_date: str, end_date: str) -> list[NineTurnItem]:
        code = scoped_stock_code(code) if code else ""
        if freq not in {"", "D", "daily"}:
            items = _source_package_call("derived_core", "get_nine_turn", code, freq, trade_date, start_date, end_date)
            return sorted([item for item in items if isinstance(item, NineTurnItem)], key=lambda item: (item.code, item.trade_time, item.freq)) if isinstance(items, list) else []
        store_identity = {"code": code, "freq": freq, "trade_date": trade_date, "start_date": start_date, "end_date": end_date}
        handlers = {
            "get_nine_turn": lambda instance: lambda: _source_package_call(instance.package_id, "get_nine_turn", code, freq, trade_date, start_date, end_date),
        }
        return self._store_list(
            "stocks.signals.nine_turn",
            store_identity,
            NineTurnItem,
            ("code", "trade_time", "freq"),
            ("code", "trade_time", "freq"),
            lambda: self._source_list("stocks.signals.nine_turn", handlers, ("tushare", "derived_core"), ("code", "trade_time", "freq"), code=code),
        )

    def get_adj_factors(self, code: str, start_date: str, end_date: str, base_date: str) -> list[AdjFactorItem]:
        if not code.strip():
            return []
        normalized_code = scoped_stock_code(code)
        def requested_factors(rows: list[AdjFactorItem]) -> list[AdjFactorItem]:
            return [row for row in rows if stock_in_scope(row.code) and scoped_stock_code(row.code) == normalized_code]

        local_items = requested_factors(get_local_stock_adj_factors(normalized_code, start_date, end_date))
        missing_codes = get_stock_codes_missing_adj_factors([normalized_code], start_date, end_date)
        if normalized_code not in missing_codes:
            return local_items
        store_identity = {"code": code, "start_date": start_date, "end_date": end_date, "base_date": base_date}
        handlers = {
            "get_adj_factors": lambda instance: lambda: _source_package_call(instance.package_id, "get_adj_factors", normalized_code, start_date, end_date, base_date),
        }
        items, report = execute_capability_query(
            CapabilityQuerySpec(
                capability_id="stocks.factors.adj",
                store_identity={"code": normalized_code, "start_date": start_date, "end_date": end_date, "base_date": base_date},
                model_type=AdjFactorItem,
                filter_items=requested_factors,
                key_fields=("code", "trade_date"),
                sort_fields=("code", "trade_date"),
                request_builder=lambda current_items: [()],
                provider_steps=lambda: SourceInstanceExecutor(self._settings).build_steps("stocks.factors.adj", handlers, ("tushare", "akshare")),
                source_order=self._settings.get_contract_source_order("stocks.factors.adj", ("tushare", "akshare")),
                base_items=local_items,
                base_source_name="fact.stock_daily_1d",
                fact_ref_writer=get_fact_ref_writer("stocks.factors.adj"),
            )
        )
        if report.source_error_count > 0:
            return local_items
        return items

    def get_technical_factors(self, code: str, trade_date: str, start_date: str, end_date: str, adjust: str) -> list[TechnicalFactorItem]:
        code = scoped_stock_code(code) if code else ""
        normalized = normalize_stock_code(code)
        if normalized == "":
            return []
        store_identity = {"code": normalized, "trade_date": trade_date, "start_date": start_date, "end_date": end_date, "adjust": adjust}
        handlers = {
            "get_technical_factors": lambda instance: lambda: _source_package_call(instance.package_id, "get_technical_factors", normalized, trade_date, start_date, end_date, adjust),
        }
        return self._store_list(
            "stocks.factors.technical",
            store_identity,
            TechnicalFactorItem,
            ("code", "trade_date", "adjust"),
            ("code", "trade_date", "adjust"),
            lambda: self._source_list("stocks.factors.technical", handlers, ("derived_core",), ("code", "trade_date", "adjust"), code=code),
        )

    def get_strategy_factor_window(self, start_date: str, end_date: str, codes: str = "") -> list[StockStrategyFactorItem]:
        requested_codes = _financial_codes(codes)
        codes = ",".join(requested_codes)
        if is_strict_public_read():
            return self._read_strict_strategy_factor_window(start_date, end_date, codes, requested_codes)
        handlers = {
            "get_strategy_factor_window": lambda instance: lambda: _source_package_call(
                instance.package_id,
                "get_strategy_factor_window",
                start_date,
                end_date,
                codes,
            ),
        }
        items, report = run_fallback_chain_with_report(
            STRATEGY_WINDOW_CAPABILITY,
            [],
            ("code", "trade_date"),
            lambda current_items: [()] if current_items == [] else [],
            filter_provider_steps(
                SourceInstanceExecutor(self._settings).build_steps(
                    STRATEGY_WINDOW_CAPABILITY, handlers, ("derived_core",)
                ),
                lambda items: _scoped_financial_items(items, frozenset(requested_codes)),
            ),
            self._settings.get_contract_source_order(
                STRATEGY_WINDOW_CAPABILITY, ("derived_core",)
            ),
        )
        if report.total_error_count() > 0:
            raise RuntimeError("MarketHub strategy factor provider 执行失败")
        return items

    def _read_strict_strategy_factor_window(
        self, start_date: str, end_date: str, codes: str, requested_codes: list[str]
    ) -> list[StockStrategyFactorItem]:
        invalid_span = "start_date 和 end_date 必须是有效日期，且 start_date 不得晚于 end_date"
        try:
            start, end = parse_date_text(start_date), parse_date_text(end_date)
        except (TypeError, ValueError) as exc:
            raise ValueError(invalid_span) from exc
        if start is None or end is None or start > end:
            raise ValueError(invalid_span)

        try:
            enabled = self._settings.is_published_source_enabled(
                STRATEGY_WINDOW_CAPABILITY, "derived_core"
            )
        except (OSError, TypeError, ValueError) as exc:
            raise StrictReadViolation(
                f"{STRATEGY_WINDOW_CAPABILITY}:published_profile_unavailable"
            ) from exc
        if not enabled:
            raise StrictReadViolation(f"{STRATEGY_WINDOW_CAPABILITY}:derived_core_disabled")
        try:
            handler = load_installed_derived_core_handler(
                STRATEGY_WINDOW_CAPABILITY, "get_strategy_factor_window"
            )
        except Exception as exc:
            raise StrictReadViolation(
                f"{STRATEGY_WINDOW_CAPABILITY}:derived_core_unavailable"
            ) from exc
        items = handler(start.isoformat(), end.isoformat(), codes)
        if not isinstance(items, list) or any(
            not isinstance(item, StockStrategyFactorItem) for item in items
        ):
            raise StrictReadViolation(f"{STRATEGY_WINDOW_CAPABILITY}:invalid_derived_core_items")
        return _scoped_financial_items(items, frozenset(requested_codes))

    def get_financial_pit_period(self, report_period: str) -> list[StockFinancialPitRawItem]:
        handlers = {
            "get_stock_financial_pit_period": lambda instance: lambda: _source_package_call(
                instance.package_id,
                "get_stock_financial_pit_period",
                report_period,
            ),
        }
        return self._store_list(
            "stocks.finance.pit.raw.period",
            {"report_period": report_period},
            StockFinancialPitRawItem,
            ("code", "report_period", "announcement_date", "update_flag"),
            ("code", "report_period", "announcement_date", "update_flag"),
            lambda: self._source_list(
                "stocks.finance.pit.raw.period",
                handlers,
                ("tushare",),
                ("code", "report_period", "announcement_date", "update_flag"),
            ),
        )

    def get_ah_comparisons(self, code: str, trade_date: str, start_date: str, end_date: str, limit: int, offset: int) -> list[StockAHComparisonItem]:
        code = scoped_stock_code(code) if code else ""
        actual_limit = ensure_limit(limit)
        store_identity = {"code": code, "trade_date": trade_date, "start_date": start_date, "end_date": end_date, "limit": ensure_limit(limit), "offset": offset}
        handlers = {
            "get_stock_ah_comparisons": lambda instance: lambda: _fetch_financial_rows(
                lambda raw_limit, raw_offset: _source_package_call(
                    instance.package_id, "get_stock_ah_comparisons", code, trade_date, start_date, end_date, raw_limit, raw_offset,
                )
            ),
        }
        items = self._store_list(
            "stocks.indicators.ah_comparisons",
            store_identity,
            StockAHComparisonItem,
            ("code", "trade_date"),
            ("trade_date", "code"),
            lambda: self._source_list("stocks.indicators.ah_comparisons", handlers, ("tushare",), ("code", "trade_date"), code=code),
        )
        return items[offset:offset + actual_limit]

    def _resolve_indicator_request(self, code: str, codes: str, trade_date: str, start_date: str, end_date: str) -> tuple[list[str], str, str, str]:
        actual_codes = _indicator_codes_from_params(code, codes)
        if actual_codes:
            if len(actual_codes) > MAX_DAILY_INDICATOR_CODES:
                raise ValueError("閺冦儵顣堕幐鍥ㄧ垼閹恒儱褰涙稉宥嗘暜閹镐椒绔村▎鈥茬炊閸忋儴绉存潻?200 閸欘亣鍋傜粊顭掔幢閸忋劌绔堕崷鍝勫絿閺佹媽顕幐?trade_date 閸楁洘妫╅弻銉嚄閿涘奔绗夌憰浣风炊 code 閹?codes")
            actual_start, actual_end = normalize_date_range(trade_date, start_date, end_date)
            if actual_start == actual_end:
                return actual_codes, actual_start, "", ""
            return actual_codes, "", actual_start, actual_end
        actual_trade_date = _single_day_indicator_request(trade_date, start_date, end_date)
        if actual_trade_date == "":
            raise ValueError("閺堫亙绱?code 閹?codes 閺冭绱濇禒鍛暜閹镐礁宕熼弮銉ュ弿鐢倸婧€閺屻儴顕楅敍宀冾嚞娴ｈ法鏁?trade_date")
        return [], actual_trade_date, "", ""

    def get_daily_basic(self, code: str, codes: str, trade_date: str, start_date: str, end_date: str) -> list[StockDailyBasicItem]:
        items = self._get_daily_indicator("stocks.indicators.daily_basic", StockDailyBasicItem, "get_stock_daily_basic", code, codes, trade_date, start_date, end_date)
        return [item for item in items if _stock_daily_basic_has_value(item)]

    def get_daily_valuation(self, code: str, codes: str, trade_date: str, start_date: str, end_date: str) -> list[StockDailyValuationItem]:
        return self._get_daily_indicator("stocks.indicators.daily_valuation", StockDailyValuationItem, "get_stock_daily_valuation", code, codes, trade_date, start_date, end_date)

    def get_daily_market_value(self, code: str, codes: str, trade_date: str, start_date: str, end_date: str) -> list[StockDailyMarketValueItem]:
        return self._get_daily_indicator("stocks.indicators.daily_market_value", StockDailyMarketValueItem, "get_stock_daily_market_value", code, codes, trade_date, start_date, end_date)

    def _get_daily_indicator(self, capability_id: str, model_type: type[object], source_method_name: str, code: str, codes: str, trade_date: str, start_date: str, end_date: str) -> list[object]:
        actual_codes, actual_trade_date, actual_start, actual_end = self._resolve_indicator_request(code, codes, trade_date, start_date, end_date)
        window = _stock_finance_window(actual_trade_date, actual_start, actual_end)
        if _use_local_stock_finance(window):
            return _read_stock_finance_with_history(capability_id, model_type, actual_codes, window)
        store_identity = {"code": ",".join(actual_codes), "trade_date": actual_trade_date, "start_date": actual_start, "end_date": actual_end}
        handlers = {
            source_method_name: lambda instance: lambda: _source_package_call(
                instance.package_id,
                source_method_name,
                "" if actual_codes == [] else actual_codes[0] if len(actual_codes) == 1 else "",
                "" if actual_codes == [] else ",".join(actual_codes),
                actual_trade_date,
                "" if actual_codes == [] else actual_start,
                "" if actual_codes == [] else actual_end,
            ),
        }
        sorted_items, _ = _execute_financial_query(
            CapabilityQuerySpec(
                capability_id=capability_id,
                store_identity=store_identity,
                model_type=model_type,
                key_fields=("code", "trade_date"),
                sort_fields=("code", "trade_date"),
                request_builder=lambda current_items: (
                    [()] if not current_items or set(actual_codes) - {item.code for item in current_items} else []
                ),
                provider_steps=lambda: SourceInstanceExecutor(self._settings).build_steps(capability_id, handlers, ("tushare",)),
                source_order=self._settings.get_contract_source_order(capability_id, ("tushare",)),
            )
        )
        return sorted_items

    def get_risk_flags(self, trade_date: str, start_date: str, end_date: str, flag_type: str, status: str, limit: int, offset: int) -> list[StockRiskFlagItem]:
        actual_limit = ensure_limit(limit)
        store_identity = {"trade_date": trade_date, "start_date": start_date, "end_date": end_date, "flag_type": flag_type, "status": status, "limit": actual_limit, "offset": offset}
        handlers = {
            "get_stock_risk_flags": lambda instance: lambda: _fetch_financial_rows(
                lambda raw_limit, raw_offset: _source_package_call(
                    instance.package_id, "get_stock_risk_flags", trade_date, start_date, end_date, flag_type, status, raw_limit, raw_offset,
                )
            ),
        }
        items = self._store_list(
            "stocks.indicators.risk_flags",
            store_identity,
            StockRiskFlagItem,
            ("code", "flag_type", "start_date", "end_date", "status"),
            ("start_date", "code", "flag_type"),
            lambda: self._source_list("stocks.indicators.risk_flags", handlers, ("tushare",), ("code", "flag_type", "start_date", "end_date", "status")),
        )
        return items[offset:offset + actual_limit]

    def get_premarket(self, code: str, trade_date: str, start_date: str, end_date: str) -> list[StockPremarketItem]:
        code = scoped_stock_code(code) if code else ""
        window = _stock_finance_window(trade_date, start_date, end_date)
        if _use_local_stock_finance(window):
            return _read_stock_finance_with_history(
                "stocks.indicators.premarket", StockPremarketItem, [code] if code else [], window,
            )
        store_identity = {"code": code, "trade_date": trade_date, "start_date": start_date, "end_date": end_date}
        handlers = {
            "get_premarket": lambda instance: lambda: _source_package_call(instance.package_id, "get_premarket", code, trade_date, start_date, end_date),
        }
        return self._store_list(
            "stocks.indicators.premarket",
            store_identity,
            StockPremarketItem,
            ("code", "trade_date"),
            ("code", "trade_date"),
            lambda: self._source_list("stocks.indicators.premarket", handlers, ("tushare",), ("code", "trade_date"), code=code),
        )

    def get_limit_order_amount(self, trade_date: str) -> list[LimitOrderAmountItem]:
        actual_trade_date = format_date_value(trade_date)
        if actual_trade_date == "":
            raise ValueError("trade_date 不能为空")
        store_identity = {"trade_date": actual_trade_date}
        items, _ = load_store_result(
            LIMIT_ORDER_AMOUNT_CAPABILITY, store_identity, LimitOrderAmountItem, payload_filter=_financial_item_in_scope,
        )
        items = _scoped_financial_items(items)
        if items == [] and self._settings.is_source_enabled("crawler_provider"):
            raw_items = _source_package_call("crawler_provider", "get_limit_order_amount", actual_trade_date)
            if not isinstance(raw_items, list):
                raise RuntimeError("crawler_provider 涨跌停封单额返回值不是列表")
            items = _scoped_financial_items([item for item in raw_items if isinstance(item, LimitOrderAmountItem)])
            if items != []:
                report = ContractReport(contract_name=LIMIT_ORDER_AMOUNT_CAPABILITY, source_hit_counts={"crawler_provider": 1}, source_request_counts={"crawler_provider": 1})
                write_result = store_result(LIMIT_ORDER_AMOUNT_CAPABILITY, store_identity, items, report, report.quarantine_count)
                report.with_store_stats(miss=True, write=write_result.status == "write")
        if items == [] and self._settings.is_source_enabled("akshare"):
            raw_items = _source_package_call("akshare", "get_limit_order_amount", actual_trade_date)
            if not isinstance(raw_items, list):
                raise RuntimeError("akshare 涨跌停封单额返回值不是列表")
            items = _scoped_financial_items([item for item in raw_items if isinstance(item, LimitOrderAmountItem)])
            if items != []:
                report = ContractReport(contract_name=LIMIT_ORDER_AMOUNT_CAPABILITY, source_hit_counts={"akshare": 1}, source_request_counts={"akshare": 1})
                write_result = store_result(LIMIT_ORDER_AMOUNT_CAPABILITY, store_identity, items, report, report.quarantine_count)
                report.with_store_stats(miss=True, write=write_result.status == "write")
        return sorted(items, key=lambda item: (item.trade_date, item.limit_side, item.code))

    def build_limit_order_amount_candidates(self, trade_date: str) -> list[LimitOrderAmountItem]:
        actual_trade_date = format_date_value(trade_date)
        if actual_trade_date == "":
            raise ValueError("trade_date 不能为空")
        candidates = _source_package_call("crawler_provider", "get_limit_stock_candidates", actual_trade_date)
        if not isinstance(candidates, list):
            raise RuntimeError("crawler_provider 涨跌停候选返回值不是列表")
        return sorted(_scoped_financial_items(candidates), key=lambda item: (item.limit_side, item.code))

    def run_limit_order_amount_capture(self, trade_date: str) -> dict[str, object]:
        actual_trade_date = format_date_value(trade_date) or datetime.now().strftime("%Y-%m-%d")
        raw_items = _source_package_call("crawler_provider", "get_limit_order_amount", actual_trade_date)
        if not isinstance(raw_items, list):
            raise RuntimeError("crawler_provider 涨跌停封单额返回值不是列表")
        items = _scoped_financial_items([item for item in raw_items if isinstance(item, LimitOrderAmountItem)])
        sorted_items = sorted(items, key=lambda item: (item.limit_side, item.code))
        report = ContractReport(contract_name=LIMIT_ORDER_AMOUNT_CAPABILITY, source_hit_counts={"crawler_provider": 1}, source_request_counts={"crawler_provider": 1})
        if sorted_items == []:
            return {
                "status": "failed",
                "trade_date": actual_trade_date,
                "candidate_count": 0,
                "row_count": len(sorted_items),
                "items": [item.model_dump() for item in sorted_items],
                "error_message": "crawler_provider 运行库未找到涨跌停封单额数据，已跳过写入",
                "report": report.to_dict(),
            }
        write_result = store_result(LIMIT_ORDER_AMOUNT_CAPABILITY, {"trade_date": actual_trade_date}, sorted_items, report, report.quarantine_count)
        report = report.with_store_stats(miss=True, write=write_result.status == "write")
        return {
            "status": "success",
            "trade_date": actual_trade_date,
            "candidate_count": len(sorted_items),
            "row_count": len(sorted_items),
            "items": [item.model_dump() for item in sorted_items],
            "report": report.to_dict(),
        }

    def get_chip_distribution(self, code: str, trade_date: str, start_date: str, end_date: str) -> list[ChipDistributionItem]:
        code = scoped_stock_code(code) if code else ""
        store_identity = {"code": code, "trade_date": trade_date, "start_date": start_date, "end_date": end_date}
        handlers = {
            "get_chip_distribution": lambda instance: lambda: _source_package_call(instance.package_id, "get_chip_distribution", code, trade_date, start_date, end_date),
        }
        return self._store_list(
            "stocks.indicators.chip_distribution",
            store_identity,
            ChipDistributionItem,
            ("code", "trade_date", "price"),
            ("code", "trade_date", "price"),
            lambda: self._source_list("stocks.indicators.chip_distribution", handlers, ("tushare",), ("code", "trade_date", "price"), code=code),
        )

    def get_chip_performance(self, code: str, trade_date: str, start_date: str, end_date: str) -> list[ChipPerformanceItem]:
        code = scoped_stock_code(code) if code else ""
        store_identity = {"code": code, "trade_date": trade_date, "start_date": start_date, "end_date": end_date}
        handlers = {
            "get_chip_performance": lambda instance: lambda: _source_package_call(instance.package_id, "get_chip_performance", code, trade_date, start_date, end_date),
        }
        return self._store_list(
            "stocks.indicators.chip_performance",
            store_identity,
            ChipPerformanceItem,
            ("code", "trade_date"),
            ("code", "trade_date"),
            lambda: self._source_list("stocks.indicators.chip_performance", handlers, ("tushare",), ("code", "trade_date"), code=code),
        )

    def get_dividends(self, code: str, start_date: str, end_date: str) -> list[DividendItem]:
        code = scoped_stock_code(code) if code else ""
        store_identity = {"code": code, "start_date": start_date, "end_date": end_date}
        handlers = {
            "get_dividends": lambda instance: lambda: _source_package_call(instance.package_id, "get_dividends", code, start_date, end_date),
        }
        return self._store_list(
            "stocks.corporate_actions.dividends",
            store_identity,
            DividendItem,
            ("code", "announce_date", "record_date", "ex_date"),
            ("code", "announce_date", "record_date", "ex_date"),
            lambda: self._source_list("stocks.corporate_actions.dividends", handlers, ("tushare", "akshare"), ("code", "announce_date", "record_date", "ex_date"), code=code),
        )

    def get_repurchases(self, code: str, start_date: str, end_date: str) -> list[RepurchaseItem]:
        code = scoped_stock_code(code) if code else ""
        store_identity = {"code": code, "start_date": start_date, "end_date": end_date}
        handlers = {
            "get_repurchases": lambda instance: lambda: _source_package_call(instance.package_id, "get_repurchases", code, start_date, end_date),
        }
        return self._store_list(
            "stocks.corporate_actions.repurchases",
            store_identity,
            RepurchaseItem,
            ("code", "announce_date", "progress"),
            ("code", "announce_date", "progress"),
            lambda: self._source_list("stocks.corporate_actions.repurchases", handlers, ("tushare", "akshare"), ("code", "announce_date", "progress"), code=code),
        )

    def get_rights_issues(self, code: str, start_date: str, end_date: str) -> list[RightsIssueItem]:
        code = scoped_stock_code(code) if code else ""
        store_identity = {"code": code, "start_date": start_date, "end_date": end_date}
        handlers = {
            "get_rights_issues": lambda instance: lambda: _source_package_call(instance.package_id, "get_rights_issues", code, start_date, end_date),
        }
        return self._store_list(
            "stocks.corporate_actions.rights_issues",
            store_identity,
            RightsIssueItem,
            ("code", "announce_date", "record_date"),
            ("code", "announce_date", "record_date"),
            lambda: self._source_list("stocks.corporate_actions.rights_issues", handlers, ("tushare", "akshare"), ("code", "announce_date", "record_date"), code=code),
        )

    def get_dividends_page(self, codes: str, start_date: str, end_date: str, offset: int, limit: int) -> DividendPage:
        items = self._get_corporate_actions_page("stocks.corporate_actions.dividends", DividendItem, codes, start_date, end_date)
        return DividendPage(items=items[offset:offset + limit], total=len(items), offset=offset, limit=limit, coverage=self._get_corporate_action_coverage("stocks.corporate_actions.dividends", start_date, end_date))

    def get_rights_issues_page(self, codes: str, start_date: str, end_date: str, offset: int, limit: int) -> RightsIssuePage:
        items = self._get_corporate_actions_page("stocks.corporate_actions.rights_issues", RightsIssueItem, codes, start_date, end_date)
        return RightsIssuePage(items=items[offset:offset + limit], total=len(items), offset=offset, limit=limit, coverage=self._get_corporate_action_coverage("stocks.corporate_actions.rights_issues", start_date, end_date))

    def _get_corporate_action_coverage(self, capability_id: str, start_date: str, end_date: str) -> CorporateActionCoverage:
        actual_start = format_date_value(start_date)
        actual_end = format_date_value(end_date)
        if actual_start == "" or actual_end == "" or actual_start > actual_end:
            raise ValueError("start_date 和 end_date 必须是有效日期，且 start_date 不得晚于 end_date")
        current_start = datetime.fromisoformat(actual_start).date()
        requested_end = datetime.fromisoformat(actual_end).date()
        missing_ranges: list[str] = []
        scope = f"market_scope={STOCK_FINANCIAL_MARKET_SCOPE}"
        for coverage in get_postgres_cache_store().coverage.find_for_scope(capability_id, scope):
            covered_start = coverage.time_start.date()
            covered_end = coverage.time_end.date()
            if coverage.fresh_until <= datetime.now() or covered_end < current_start:
                continue
            if covered_start > current_start:
                gap_end = min(requested_end, covered_start - timedelta(days=1))
                missing_ranges.append(f"{current_start:%Y-%m-%d}/{gap_end:%Y-%m-%d}")
            current_start = covered_end + timedelta(days=1)
            if current_start > requested_end:
                break
        if current_start <= requested_end:
            missing_ranges.append(f"{current_start:%Y-%m-%d}/{requested_end:%Y-%m-%d}")
        return CorporateActionCoverage(complete=missing_ranges == [], missing_date_ranges=missing_ranges)

    def _get_corporate_actions_page(
        self,
        capability_id: str,
        model_type: type[DividendItem] | type[RightsIssueItem],
        codes: str,
        start_date: str,
        end_date: str,
    ) -> list[DividendItem] | list[RightsIssueItem]:
        """从统一缓存事实读取公司行动，保持单股接口同一字段和单位。"""
        actual_start = format_date_value(start_date)
        actual_end = format_date_value(end_date)
        if actual_start == "" or actual_end == "" or actual_start > actual_end:
            raise ValueError("start_date 和 end_date 必须是有效日期，且 start_date 不得晚于 end_date")
        requested_codes = frozenset(_financial_codes(codes))
        payloads = get_postgres_cache_store().rows.read(
            capability_id,
            datetime.fromisoformat(actual_start),
            datetime.fromisoformat(actual_end) + timedelta(days=1) - timedelta(microseconds=1),
            False,
        )
        items = [
            model_type.model_validate({**payload, "code": scoped_stock_item_code(payload)})
            for payload in payloads
            if _financial_item_in_scope(payload, requested_codes)
        ]
        return sorted(items, key=lambda item: (item.announce_date, item.code, item.record_date))

    def get_share_changes(self, code: str, trade_date: str, start_date: str, end_date: str) -> list[ShareChangeItem]:
        code = scoped_stock_code(code) if code else ""
        store_identity = {"code": code, "trade_date": trade_date, "start_date": start_date, "end_date": end_date}
        handlers = {
            "get_share_changes": lambda instance: lambda: _source_package_call(instance.package_id, "get_share_changes", code, trade_date, start_date, end_date),
        }
        return self._store_list(
            "stocks.corporate_actions.share_changes",
            store_identity,
            ShareChangeItem,
            ("code", "change_date", "reason"),
            ("code", "change_date", "reason"),
            lambda: self._source_list("stocks.corporate_actions.share_changes", handlers, ("tushare", "akshare"), ("code", "change_date", "reason"), code=code),
        )

    def get_unlock_schedules(self, code: str, unlock_date: str, start_date: str, end_date: str) -> list[UnlockScheduleItem]:
        code = scoped_stock_code(code) if code else ""
        store_identity = {"code": code, "unlock_date": unlock_date, "start_date": start_date, "end_date": end_date}
        handlers = {
            "get_unlock_schedules": lambda instance: lambda: _source_package_call(instance.package_id, "get_unlock_schedules", code, unlock_date, start_date, end_date),
        }
        return self._store_list(
            "stocks.corporate_actions.unlock_schedules",
            store_identity,
            UnlockScheduleItem,
            ("code", "unlock_date", "holder_type", "share_type"),
            ("code", "unlock_date", "holder_type", "share_type"),
            lambda: self._source_list("stocks.corporate_actions.unlock_schedules", handlers, ("tushare", "akshare"), ("code", "unlock_date", "holder_type", "share_type"), code=code),
        )

    def get_audits(self, code: str, report_period: str, start_period: str, end_period: str) -> list[AuditItem]:
        code = scoped_stock_code(code) if code else ""
        store_identity = {"code": code, "report_period": report_period, "start_period": start_period, "end_period": end_period}
        handlers = {
            "get_audits": lambda instance: lambda: _source_package_call(instance.package_id, "get_audits", code, report_period, start_period, end_period),
        }
        return self._store_list(
            "stocks.finance.audits",
            store_identity,
            AuditItem,
            ("code", "report_period", "announce_date"),
            ("code", "report_period", "announce_date"),
            lambda: self._source_list("stocks.finance.audits", handlers, ("tushare",), ("code", "report_period", "announce_date"), code=code),
        )

    def get_disclosure_dates(self, code: str, report_period: str, start_period: str, end_period: str) -> list[DisclosureDateItem]:
        code = scoped_stock_code(code) if code else ""
        store_identity = {"code": code, "report_period": report_period, "start_period": start_period, "end_period": end_period}
        handlers = {
            "get_disclosure_dates": lambda instance: lambda: _source_package_call(instance.package_id, "get_disclosure_dates", code, report_period, start_period, end_period),
        }
        return self._store_list(
            "stocks.finance.disclosure_dates",
            store_identity,
            DisclosureDateItem,
            ("code", "report_period", "plan_date", "actual_date"),
            ("code", "report_period", "plan_date", "actual_date"),
            lambda: self._source_list("stocks.finance.disclosure_dates", handlers, ("tushare", "akshare"), ("code", "report_period", "plan_date", "actual_date"), code=code),
        )

    def get_express(self, code: str, report_period: str, start_period: str, end_period: str) -> list[ExpressItem]:
        code = scoped_stock_code(code) if code else ""
        store_identity = {"code": code, "report_period": report_period, "start_period": start_period, "end_period": end_period}
        handlers = {
            "get_express": lambda instance: lambda: _source_package_call(instance.package_id, "get_express", code, report_period, start_period, end_period),
        }
        return self._store_list(
            "stocks.finance.express",
            store_identity,
            ExpressItem,
            ("code", "report_period", "announce_date"),
            ("code", "report_period", "announce_date"),
            lambda: self._source_list("stocks.finance.express", handlers, ("efinance", "tushare", "akshare"), ("code", "report_period", "announce_date"), code=code),
        )

    def get_forecasts(self, code: str, report_period: str, start_period: str, end_period: str) -> list[ForecastItem]:
        code = scoped_stock_code(code) if code else ""
        store_identity = {"code": code, "report_period": report_period, "start_period": start_period, "end_period": end_period}
        handlers = {
            "get_forecasts": lambda instance: lambda: _source_package_call(instance.package_id, "get_forecasts", code, report_period, start_period, end_period),
        }
        return self._store_list(
            "stocks.finance.forecasts",
            store_identity,
            ForecastItem,
            ("code", "report_period", "forecast_type"),
            ("code", "report_period", "forecast_type"),
            lambda: self._source_list("stocks.finance.forecasts", handlers, ("tushare", "akshare"), ("code", "report_period", "forecast_type"), code=code),
        )

    def get_main_business(self, code: str, report_period: str, start_period: str, end_period: str, classification: str) -> list[MainBusinessItem]:
        code = scoped_stock_code(code) if code else ""
        store_identity = {
            "code": code,
            "report_period": report_period,
            "start_period": start_period,
            "end_period": end_period,
            "classification": classification,
        }
        return self._store_list(
            "stocks.finance.main_business",
            store_identity,
            MainBusinessItem,
            ("code", "report_period", "classification", "segment_name"),
            ("code", "report_period", "classification", "segment_name"),
            lambda: self._source_list(
                "stocks.finance.main_business",
                {
                    "get_main_business": lambda instance: lambda: _source_package_call(instance.package_id, "get_main_business", code, report_period, start_period, end_period, classification),
                },
                ("tushare", "akshare"),
                ("code", "report_period", "classification", "segment_name"),
                code=code,
            ),
        )

    def get_ccass_holdings(self, code: str, trade_date: str, start_date: str, end_date: str) -> list[CcassHoldingItem]:
        code = (_hong_kong_stock_code(code) or scoped_stock_code(code)) if code else ""
        store_identity = {"code": code, "trade_date": trade_date, "start_date": start_date, "end_date": end_date}
        handlers = {
            "get_ccass_holdings": lambda instance: lambda: _source_package_call(instance.package_id, "get_ccass_holdings", code, trade_date, start_date, end_date),
        }
        return self._store_list(
            "stocks.ownership.ccass_holdings",
            store_identity,
            CcassHoldingItem,
            ("code", "trade_date"),
            ("code", "trade_date"),
            lambda: self._source_list("stocks.ownership.ccass_holdings", handlers, ("tushare",), ("code", "trade_date"), code=code),
        )

    def get_ccass_holding_details(self, code: str, trade_date: str, start_date: str, end_date: str) -> list[CcassHoldingDetailItem]:
        code = (_hong_kong_stock_code(code) or scoped_stock_code(code)) if code else ""
        store_identity = {"code": code, "trade_date": trade_date, "start_date": start_date, "end_date": end_date}
        handlers = {
            "get_ccass_holding_details": lambda instance: lambda: _source_package_call(instance.package_id, "get_ccass_holding_details", code, trade_date, start_date, end_date),
        }
        return self._store_list(
            "stocks.ownership.ccass_holding_details",
            store_identity,
            CcassHoldingDetailItem,
            ("code", "trade_date", "participant_id"),
            ("code", "trade_date", "participant_id"),
            lambda: self._source_list("stocks.ownership.ccass_holding_details", handlers, ("tushare",), ("code", "trade_date", "participant_id"), code=code),
        )

    def get_hk_connect_holdings(self, code: str, trade_date: str, start_date: str, end_date: str) -> list[HKConnectHoldingItem]:
        code = scoped_stock_code(code) if code else ""
        store_identity = {"code": code, "trade_date": trade_date, "start_date": start_date, "end_date": end_date}
        handlers = {
            "get_hk_connect_holdings": lambda instance: lambda: _source_package_call(instance.package_id, "get_hk_connect_holdings", code, trade_date, start_date, end_date),
        }
        return self._store_list(
            "stocks.ownership.hk_connect_holdings",
            store_identity,
            HKConnectHoldingItem,
            ("code", "trade_date"),
            ("code", "trade_date"),
            lambda: self._source_list("stocks.ownership.hk_connect_holdings", handlers, ("tushare", "akshare"), ("code", "trade_date"), code=code),
        )

    def get_pledge_stats(self, code: str, trade_date: str, start_date: str, end_date: str) -> list[PledgeStatItem]:
        code = scoped_stock_code(code) if code else ""
        store_identity = {"code": code, "trade_date": trade_date, "start_date": start_date, "end_date": end_date}
        handlers = {
            "get_pledge_stats": lambda instance: lambda: _source_package_call(instance.package_id, "get_pledge_stats", code, trade_date, start_date, end_date),
        }
        return self._store_list(
            "stocks.ownership.pledges.stats",
            store_identity,
            PledgeStatItem,
            ("code", "trade_date"),
            ("code", "trade_date"),
            lambda: self._source_list("stocks.ownership.pledges.stats", handlers, ("tushare", "akshare"), ("code", "trade_date"), code=code),
        )

    def get_pledge_details(self, code: str, start_date: str, end_date: str, status: str) -> list[PledgeDetailItem]:
        code = scoped_stock_code(code) if code else ""
        store_identity = {"code": code, "start_date": start_date, "end_date": end_date, "status": status}
        handlers = {
            "get_pledge_details": lambda instance: lambda: _source_package_call(instance.package_id, "get_pledge_details", code, start_date, end_date, status),
        }
        return self._store_list(
            "stocks.ownership.pledges.details",
            store_identity,
            PledgeDetailItem,
            ("code", "holder_name", "start_date", "end_date", "status"),
            ("code", "start_date", "end_date", "holder_name"),
            lambda: self._source_list("stocks.ownership.pledges.details", handlers, ("tushare", "akshare"), ("code", "holder_name", "start_date", "end_date", "status"), code=code),
        )

    def get_shareholder_count(self, code: str, trade_date: str, start_date: str, end_date: str) -> list[ShareholderCountItem]:
        code = scoped_stock_code(code) if code else ""
        store_identity = {"code": code, "trade_date": trade_date, "start_date": start_date, "end_date": end_date}
        handlers = {
            "get_shareholder_count": lambda instance: lambda: _source_package_call(instance.package_id, "get_shareholder_count", code, trade_date, start_date, end_date),
        }
        return self._store_list(
            "stocks.ownership.shareholders.count",
            store_identity,
            ShareholderCountItem,
            ("code", "trade_date"),
            ("code", "trade_date"),
            lambda: self._source_list("stocks.ownership.shareholders.count", handlers, ("tushare", "akshare", "efinance"), ("code", "trade_date"), code=code),
        )

    def get_shareholder_changes(self, code: str, trade_date: str, start_date: str, end_date: str) -> list[ShareholderChangeItem]:
        code = scoped_stock_code(code) if code else ""
        store_identity = {"code": code, "trade_date": trade_date, "start_date": start_date, "end_date": end_date}
        handlers = {
            "get_shareholder_changes": lambda instance: lambda: _source_package_call(instance.package_id, "get_shareholder_changes", code, trade_date, start_date, end_date),
        }
        return self._store_list(
            "stocks.ownership.shareholders.changes",
            store_identity,
            ShareholderChangeItem,
            ("code", "trade_date"),
            ("code", "trade_date"),
            lambda: self._source_list("stocks.ownership.shareholders.changes", handlers, ("derived_core",), ("code", "trade_date"), code=code),
        )

    def get_shareholder_top10(self, code: str, report_period: str, start_period: str, end_period: str) -> list[ShareholderTop10Item]:
        code = scoped_stock_code(code) if code else ""
        store_identity = {"code": code, "report_period": report_period, "start_period": start_period, "end_period": end_period}
        handlers = {
            "get_shareholder_top10": lambda instance: lambda missing_report_period, missing_start_period, missing_end_period: _source_package_call(instance.package_id, "get_shareholder_top10", code, missing_report_period, missing_start_period, missing_end_period, False),
        }
        items, _ = _execute_financial_query(
            CapabilityQuerySpec(
                capability_id="stocks.ownership.shareholders.top10",
                store_identity=store_identity,
                model_type=ShareholderTop10Item,
                key_fields=("code", "report_period", "rank", "shareholder_name"),
                sort_fields=("code", "report_period", "rank"),
                request_builder=lambda current_items: _build_shareholder_top10_requests(current_items, report_period, start_period, end_period),
                provider_steps=lambda: SourceInstanceExecutor(self._settings).build_steps("stocks.ownership.shareholders.top10", handlers, ("akshare", "tushare")),
                source_order=self._settings.get_contract_source_order("stocks.ownership.shareholders.top10", ("akshare", "tushare")),
            )
        )
        return list(items)

    def get_shareholder_top10_float(self, code: str, report_period: str, start_period: str, end_period: str) -> list[ShareholderTop10Item]:
        code = scoped_stock_code(code) if code else ""
        store_identity = {"code": code, "report_period": report_period, "start_period": start_period, "end_period": end_period}
        handlers = {
            "get_shareholder_top10": lambda instance: lambda missing_report_period, missing_start_period, missing_end_period: _source_package_call(instance.package_id, "get_shareholder_top10", code, missing_report_period, missing_start_period, missing_end_period, True),
        }
        items, _ = _execute_financial_query(
            CapabilityQuerySpec(
                capability_id="stocks.ownership.shareholders.top10_float",
                store_identity=store_identity,
                model_type=ShareholderTop10Item,
                key_fields=("code", "report_period", "rank", "shareholder_name"),
                sort_fields=("code", "report_period", "rank"),
                request_builder=lambda current_items: _build_shareholder_top10_requests(current_items, report_period, start_period, end_period),
                provider_steps=lambda: SourceInstanceExecutor(self._settings).build_steps("stocks.ownership.shareholders.top10_float", handlers, ("akshare", "tushare")),
                source_order=self._settings.get_contract_source_order("stocks.ownership.shareholders.top10_float", ("akshare", "tushare")),
            )
        )
        return list(items)

    def get_research_reports(self, code: str, report_date: str, start_date: str, end_date: str):
        code = scoped_stock_code(code) if code else ""
        store_identity = {"code": code, "report_date": report_date, "start_date": start_date, "end_date": end_date}
        handlers = {
            "get_research_reports": lambda instance: lambda: _source_package_call(instance.package_id, "get_research_reports", code, report_date, start_date, end_date),
        }
        return self._store_list(
            "stocks.research.reports",
            store_identity,
            ResearchReportItem,
            ("code", "report_date", "institution", "title"),
            ("code", "report_date", "institution", "title"),
            lambda: self._source_list("stocks.research.reports", handlers, ("akshare", "tushare"), ("code", "report_date", "institution", "title"), code=code),
        )

    def get_surveys(self, code: str, survey_date: str, start_date: str, end_date: str) -> list[SurveyItem]:
        code = scoped_stock_code(code) if code else ""
        store_identity = {"code": code, "survey_date": survey_date, "start_date": start_date, "end_date": end_date}
        handlers = {
            "get_surveys": lambda instance: lambda: _source_package_call(instance.package_id, "get_surveys", code, survey_date, start_date, end_date),
        }
        return self._store_list(
            "stocks.research.surveys",
            store_identity,
            SurveyItem,
            ("code", "survey_date", "org_name", "announcement_date"),
            ("code", "survey_date", "announcement_date", "org_name"),
            lambda: self._source_list("stocks.research.surveys", handlers, ("tushare", "akshare"), ("code", "survey_date", "org_name", "announcement_date"), code=code),
        )

    def get_bse_code_mappings(self, old_code: str, new_code: str, status: str) -> list[BSECodeMappingItem]:
        old_code = normalize_stock_code(old_code)
        new_code = normalize_stock_code(new_code)
        store_identity = {
            "reference_revision": BSE_CODE_MAPPING_CACHE_REVISION,
            "old_code": old_code,
            "new_code": new_code,
            "status": status,
        }
        # Archived code mappings are read-only, including on a miss or partial hit.
        items, read = load_store_result("stocks.reference.bse_code_mappings", store_identity, BSECodeMappingItem)
        return sorted(items, key=lambda item: (item.effective_date, item.old_code, item.new_code)) if read.hit else []

    def get_hk_connect_targets(self, direction: str, status: str, effective_date: str) -> list[HKConnectTargetItem]:
        items, _ = self.get_hk_connect_targets_with_report(direction, status, effective_date)
        return items

    def get_hk_connect_targets_with_report(
        self, direction: str, status: str, effective_date: str, *, refresh: bool = False,
    ) -> tuple[list[HKConnectTargetItem], ContractReport]:
        identity = connect_request_identity(CONNECT_TARGETS, {"direction": direction, "status": status, "effective_date": effective_date})
        if not refresh:
            cached, read = load_store_result(CONNECT_TARGETS, identity, HKConnectTargetItem)
            if read.hit:
                return cached, ContractReport.empty(CONNECT_TARGETS).with_store_stats(hit=True)
        reject_in_strict_public_read(f"connect_sample_missing:{CONNECT_TARGETS}")
        if identity["status"] != "active":
            return [], ContractReport.empty(CONNECT_TARGETS)

        def observe(package: str) -> list[HKConnectTargetItem]:
            handler = connect_source_handler(get_default_source_package_registry(), package, CONNECT_TARGETS)
            if handler is None:
                return []
            raw = handler(identity["direction"], identity["status"], identity["effective_date"] if effective_date else "")
            if not isinstance(raw, (list, tuple)):
                return []
            observed = observed_target_identity(identity, raw, recent=not effective_date)
            return [HKConnectTargetItem(**item) for item in connect_target_payloads(observed, raw)] if observed is not None else []

        handlers = {CONNECT_HANDLERS[CONNECT_TARGETS]: lambda instance: lambda: observe(instance.package_id)}
        items, fallback = run_fallback_chain_with_report(
            CONNECT_TARGETS, [], ("effective_date", "direction", "code"), lambda current: [()] if not current else [],
            SourceInstanceExecutor(self._settings).build_steps(CONNECT_TARGETS, handlers, ("tushare",)),
            self._settings.get_contract_source_order(CONNECT_TARGETS, ("tushare",)),
        )
        report = ContractReport.from_fallback_report(CONNECT_TARGETS, fallback, degraded=not items)
        observed = observed_target_identity(identity, items, recent=not effective_date)
        stored = store_result(CONNECT_TARGETS, observed, items, report) if observed is not None else None
        return items, report.with_store_stats(miss=True, write=stored is not None and stored.status == "write")

    def get_auctions(self, code: str, session: str, trade_date: str, start_date: str, end_date: str) -> list[AuctionItem]:
        code = scoped_stock_code(code) if code else ""
        store_identity = {"code": code, "session": session, "trade_date": trade_date, "start_date": start_date, "end_date": end_date}
        handlers = {
            "get_auctions": lambda instance: lambda: _source_package_call(instance.package_id, "get_auctions", code, session, trade_date, start_date, end_date),
        }
        return self._store_list(
            "stocks.quotes.auctions",
            store_identity,
            AuctionItem,
            ("code", "trade_date", "auction_time", "session"),
            ("trade_date", "code", "auction_time"),
            lambda: self._source_list("stocks.quotes.auctions", handlers, ("akshare", "tushare"), ("code", "trade_date", "auction_time", "session"), code=code),
        )
