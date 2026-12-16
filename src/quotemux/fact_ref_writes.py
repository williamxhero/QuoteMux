from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Callable, Iterable, Sequence
from datetime import date
from itertools import chain
from math import isfinite

from psycopg import Cursor
from pydantic import BaseModel

from platform_models import BoardCatalogItem, BoardMemberHistoryItem, BoardQuoteItem, ConceptCatalogItem, ConceptMemberHistoryItem, ConceptMemberItem, ConceptMoneyFlowItem, ConceptQuoteItem, EtfCatalogItem, EtfDailyQuoteItem, IndexCatalogItem, IndexQuoteItem, NameHistoryItem, StockBasicInfo, StockQuoteItem, TradingCalendarItem
from quotemux.common import EXPECTED_INTRADAY_BAR_TIMES
from quotemux.concepts import is_concept_id
from quotemux.index_scope import index_item_in_scope, is_bse_market, concept_member_in_scope
from quotemux.stock_scope import dated_concept_stock_condition, invalid_daily_volume, scoped_stock_code, scoped_stock_item_code, stock_in_scope, stock_market_condition
from quotemux.infra.common import format_date_value, format_datetime_value, normalize_index_code, normalize_stock_code, stock_market_name
from quotemux.infra.db.client import _acquire_connection, _drop_connection, _release_connection, execute_many, execute_sql, is_db_available, query_dataframe, write_journaled_fact_batch
from quotemux.infra.db.locks import acquire_stock_fact_publication_lock
from quotemux.infra.db.reference_reads import load_active_concept_member_aliases
from quotemux.infra.provider_runtime.core import call_provider_api_once
from quotemux.stock_reference_authority import ensure_stock_reference_authority_schema
from quotemux.strict_read import reject_in_strict_public_read


CONCEPT_MEMBER_REPAIR_RECEIPT_VERSION = "concept_member_observation_v1"
CONCEPT_QUOTE_REPAIR_RECEIPT_VERSION = "concept_quote_facts_v1"


KNOWN_INDEX_CATALOG: dict[str, IndexCatalogItem] = {
    "000001": IndexCatalogItem(index_code="000001", index_name="上证指数", category="broad_market", market="SHSE", publisher="SSE", status="active"),
    "000300": IndexCatalogItem(index_code="000300", index_name="沪深300", category="broad_market", market="A_SHARE", publisher="CSI", status="active"),
    "000688": IndexCatalogItem(index_code="000688", index_name="科创50", category="broad_market", market="SHSE", publisher="SSE", status="active"),
    "000852": IndexCatalogItem(index_code="000852", index_name="中证1000", category="broad_market", market="A_SHARE", publisher="CSI", status="active"),
    "000905": IndexCatalogItem(index_code="000905", index_name="中证500", category="broad_market", market="A_SHARE", publisher="CSI", status="active"),
    "000985": IndexCatalogItem(index_code="000985", index_name="中证全指", category="broad_market", market="A_SHARE", publisher="CSI", list_date="2011-08-02", status="active"),
    "399001": IndexCatalogItem(index_code="399001", index_name="深证成指", category="broad_market", market="SZSE", publisher="SZSE", status="active"),
    "399006": IndexCatalogItem(index_code="399006", index_name="创业板指", category="broad_market", market="SZSE", publisher="SZSE", status="active"),
    "899050": IndexCatalogItem(index_code="899050", index_name="北证50", category="broad_market", market="BJSE", publisher="BSE", status="active"),
}


def _existing_columns(table_schema: str, table_name: str) -> set[str]:
    frame = query_dataframe(
        """
        select column_name
        from information_schema.columns
        where table_schema = %s
          and table_name = %s
        """,
        (table_schema, table_name),
    )
    if frame.empty:
        return set()
    return {str(row["column_name"]) for _, row in frame.iterrows()}


def _table_exists(table_schema: str, table_name: str) -> bool:
    frame = query_dataframe(
        """
        select 1
        from information_schema.tables
        where table_schema = %s
          and table_name = %s
        limit 1
        """,
        (table_schema, table_name),
    )
    return not frame.empty


def _optional_update_assignments(existing_columns: set[str], column_names: tuple[str, ...]) -> str:
    assignments = [f"{column_name} = excluded.{column_name}" for column_name in column_names if column_name in existing_columns]
    if assignments == []:
        return ""
    return ",\n            " + ",\n            ".join(assignments)


def _ensure_concept_membership_table() -> bool:
    statements = (
        "create schema if not exists ref",
        """
        create table if not exists ref.concept_stock_membership (
            concept_id character varying not null,
            stock_market character varying not null,
            stock_code character varying not null,
            valid_from date not null,
            valid_to date,
            weight double precision,
            updated_at timestamp with time zone not null default now(),
            primary key (concept_id, stock_market, stock_code, valid_from)
        )
        """,
        "create index if not exists concept_stock_membership_stock_idx on ref.concept_stock_membership (stock_code, valid_from, valid_to)",
    )
    for statement in statements:
        if not execute_sql(statement):
            return False
    return True


def _ensure_etf_tables() -> bool:
    statements = (
        "create schema if not exists ref",
        "create schema if not exists fact",
        """
        create table if not exists ref.etf (
            market character varying not null,
            code character varying not null,
            ts_code character varying not null unique,
            name text not null default '',
            fund_type text not null default '',
            management text not null default '',
            custodian text not null default '',
            listed_date date,
            delisted_date date,
            updated_at timestamp with time zone not null default now(),
            primary key (market, code)
        )
        """,
        """
        create table if not exists fact.etf_daily_1d (
            market character varying not null,
            code character varying not null,
            trade_date date not null,
            open double precision,
            high double precision,
            low double precision,
            close double precision,
            pre_close double precision,
            change double precision,
            pct_chg double precision,
            volume double precision,
            amount double precision,
            loaded_at timestamp with time zone not null default now(),
            primary key (market, code, trade_date),
            foreign key (market, code) references ref.etf (market, code)
        )
        """,
        "create index if not exists etf_daily_1d_trade_date_idx on fact.etf_daily_1d (trade_date, market, code)",
    )
    return all(execute_sql(statement) for statement in statements)


def _stock_market(code: str) -> str:
    return stock_market_name(code)


def _exchange_to_ref(value: str) -> str:
    text = value.upper()
    if text in {"SSE", "SH", "SHSE", "STAR_MARKET"}:
        return "SHSE"
    if text in {"SZSE", "SZ", "CHI_NEXT"}:
        return "SZSE"
    if text in {"BSE", "BJ", "BJSE", "BEIJING"}:
        return "BJSE"
    return value


def _stock_status_to_delisted_date(item: StockBasicInfo) -> str:
    if item.delist_date:
        return format_date_value(item.delist_date)
    if item.list_status.upper() in {"D", "DELISTED", "INACTIVE"}:
        return format_date_value(item.delist_date)
    return ""


def _fallback_index_market(index_code: str) -> str:
    if index_code.startswith(("0", "9")):
        return "SHSE"
    if index_code.startswith("3"):
        return "SZSE"
    return ""


def _index_catalog_from_quotes(items: Sequence[IndexQuoteItem]) -> list[IndexCatalogItem]:
    index_codes = []
    for item in items:
        if item.freq != "1d" or not index_item_in_scope(item):
            continue
        index_code = normalize_index_code(item.index_code)
        if index_code != "":
            index_codes.append(index_code)
    catalog_items: list[IndexCatalogItem] = []
    for index_code in dict.fromkeys(index_codes):
        known_item = KNOWN_INDEX_CATALOG.get(index_code)
        if known_item is not None:
            catalog_items.append(known_item)
            continue
        catalog_items.append(
            IndexCatalogItem(
                index_code=index_code,
                index_name=index_code,
                category="",
                market=_fallback_index_market(index_code),
                publisher="",
                status="active",
            )
        )
    return catalog_items


def _upsert_stock_daily(items: Sequence[StockQuoteItem]) -> bool:
    items = [item for item in items if item.freq == "1d" and stock_in_scope(item.code)]
    if not items:
        return True
    if any(invalid_daily_volume(item) for item in items):
        return False
    existing_columns = _existing_columns("fact", "stock_daily_1d")
    optional_columns = tuple(column_name for column_name in ("pre_close", "change", "pct_chg") if column_name in existing_columns)
    params: list[tuple[object, ...]] = []
    daily_codes: list[str] = []
    for item in items:
        code = scoped_stock_code(item.code)
        trade_date = format_date_value(item.trade_time)
        if code == "" or trade_date == "":
            continue
        daily_codes.append(code)
        optional_values = tuple(getattr(item, column_name) for column_name in optional_columns)
        params.append((
            _stock_market(code),
            code,
            trade_date,
            item.open,
            item.high,
            item.low,
            item.close,
            int(item.volume) if item.volume is not None else 0,
            item.amount,
            item.is_suspended,
            item.is_st,
            *optional_values,
        ))
    if params == []:
        return True
    return _write_stock_daily_transaction(
        params,
        list(dict.fromkeys(daily_codes)),
        existing_columns,
        optional_columns,
    )


def _write_stock_daily_transaction(
    params: list[tuple[object, ...]],
    daily_codes: list[str],
    existing_columns: set[str],
    optional_columns: tuple[str, ...],
    *,
    connection_factory: Callable[[], object] | None = None,
) -> bool:
    """Commit provisional references and their daily facts as one unit."""

    optional_column_sql = "".join(f", {column_name}" for column_name in optional_columns)
    optional_placeholder_sql = "".join(", %s" for _ in optional_columns)
    fact_upsert_sql = f"""
        insert into fact.stock_daily_1d (market, code, trade_date, open, high, low, close, volume, amount, is_suspended, is_st{optional_column_sql})
        values (%s, %s, %s::date, %s, %s, %s, %s, %s, %s, %s, %s{optional_placeholder_sql})
        on conflict (market, code, trade_date) do update set
            open = excluded.open,
            high = excluded.high,
            low = excluded.low,
            close = excluded.close,
            volume = excluded.volume,
            amount = excluded.amount,
            is_suspended = excluded.is_suspended,
            is_st = excluded.is_st{_optional_update_assignments(existing_columns, optional_columns)},
            loaded_at = now()
    """
    unique_references = list(
        dict.fromkeys((_stock_market(code), code) for code in daily_codes)
    )
    try:
        ensure_stock_reference_authority_schema()
        factory = connection_factory or _acquire_connection
        connection = factory()
    except Exception as exc:
        print(f"stock daily authority preflight failed: {exc}")
        return False
    owns_connection = connection_factory is None
    try:
        with connection.cursor() as cursor:
            acquire_stock_fact_publication_lock(cursor)
            cursor.executemany(
                """
                insert into ref.stock (
                    market, code, name, industry, listing_board, listed_date,
                    delisted_date, area, board_type, identity_status, identity_source
                )
                values (%s, %s, '', '', '', null, null, '', '', 'provisional', 'stock_daily_1d')
                on conflict (market, code) do nothing
                """,
                unique_references,
            )
            cursor.executemany(fact_upsert_sql, params)
            cursor.execute(_STOCK_LISTED_DATE_REPAIR_SQL, (daily_codes,))
            cursor.execute(_STOCK_DAILY_METRICS_REPAIR_SQL, (daily_codes,))
        connection.commit()
        return True
    except Exception as exc:
        connection.rollback()
        print(f"stock daily transaction failed: {exc}")
        return False
    finally:
        if owns_connection:
            _release_connection(connection)


_STOCK_ADJ_FACTOR_UPDATE_SQL = """
    update fact.stock_daily_1d as daily_rows
    set adj_factor = incoming.adj_factor, loaded_at = now()
    from (values (%s, %s, %s::date, %s)) as incoming(market, code, trade_date, adj_factor)
    where daily_rows.market = incoming.market
      and daily_rows.code = incoming.code
      and daily_rows.trade_date = incoming.trade_date
      and daily_rows.adj_factor is null
"""


def _upsert_stock_adj_factors(items: Sequence[object], *, cursor: Cursor | None = None) -> bool:
    """Fill missing positive factors, optionally as part of a caller's transaction."""
    params: list[tuple[object, ...]] = []
    for item in items:
        if not stock_in_scope(getattr(item, "code", "")):
            continue
        code = scoped_stock_code(item.code)
        trade_date = format_date_value(str(getattr(item, "trade_date", "")))
        factor = getattr(item, "adj_factor", None)
        if code == "" or trade_date == "" or factor is None:
            continue
        try:
            factor_value = float(factor)
        except (TypeError, ValueError, OverflowError):
            continue
        if not isfinite(factor_value) or factor_value <= 0:
            continue
        code = code.zfill(6)
        params.append((_stock_market(code), code, trade_date, factor_value))
    if not params:
        return False
    if cursor is not None:
        reject_in_strict_public_read("stock_adj_factor_artifact_write")
        cursor.executemany(_STOCK_ADJ_FACTOR_UPDATE_SQL, params)
        return True
    if "adj_factor" not in _existing_columns("fact", "stock_daily_1d"):
        return False
    return execute_many(_STOCK_ADJ_FACTOR_UPDATE_SQL, params, lock_stock_publication=True)


def _upsert_stock_money_flow_snapshot(items: Sequence[object]) -> bool:
    """Fill missing provider-native stock money-flow facts without replacing valid values."""
    params: list[tuple[object, ...]] = []
    for item in items:
        try:
            code = scoped_stock_item_code(item)
        except ValueError:
            continue
        trade_date = format_date_value(str(getattr(item, "trade_date", "")))
        if code == "" or trade_date == "":
            continue
        params.append(
            (
                _stock_market(code),
                code,
                trade_date,
                getattr(item, "main_inflow", None),
                getattr(item, "main_outflow", None),
                getattr(item, "net_inflow", None),
                "tushare",
                getattr(item, "active_buy_amount", None),
            )
        )
    if not params or not _table_exists("fact", "stock_money_flow_daily"):
        return False
    return execute_many(
        """
        insert into fact.stock_money_flow_daily
          (market, code, trade_date, main_inflow, main_outflow, net_inflow, source, active_buy_amount)
        values (%s, %s, %s::date, %s, %s, %s, %s, %s)
        on conflict (market, code, trade_date) do update set
          main_inflow = coalesce(fact.stock_money_flow_daily.main_inflow, excluded.main_inflow),
          main_outflow = coalesce(fact.stock_money_flow_daily.main_outflow, excluded.main_outflow),
          net_inflow = coalesce(fact.stock_money_flow_daily.net_inflow, excluded.net_inflow),
          source = coalesce(nullif(fact.stock_money_flow_daily.source, ''), excluded.source),
          active_buy_amount = coalesce(fact.stock_money_flow_daily.active_buy_amount, excluded.active_buy_amount),
          loaded_at = now()
        """,
        params,
    )


_STOCK_LISTED_DATE_REPAIR_SQL = f"""
    with target_codes as (
        select unnest(%s::text[]) as code
    ),
    first_daily as (
        select day_rows.market, day_rows.code, min(day_rows.trade_date) as listed_date
        from fact.stock_daily_1d day_rows
        join target_codes target on target.code = day_rows.code
        where {stock_market_condition("day_rows")}
        group by day_rows.market, day_rows.code
    )
    update ref.stock stock_ref
    set listed_date = first_daily.listed_date,
        updated_at = now()
    from first_daily
    where stock_ref.market = first_daily.market
      and stock_ref.code = first_daily.code
      and stock_ref.identity_status = 'provisional'
      and stock_ref.listed_date is null
"""


def _repair_stock_listed_dates_from_daily(codes: Sequence[str]) -> bool:
    if not codes:
        return True
    return execute_sql(_STOCK_LISTED_DATE_REPAIR_SQL, (list(codes),))


_STOCK_DAILY_METRICS_REPAIR_SQL = f"""
    with target_codes as (
        select unnest(%s::text[]) as code
    ),
    metric_rows as (
        select
            daily_rows.market,
            daily_rows.code,
            daily_rows.trade_date,
            daily_rows.close,
            lag(daily_rows.close) over (
                partition by daily_rows.market, daily_rows.code order by daily_rows.trade_date
            ) as previous_close
        from fact.stock_daily_1d daily_rows
        join target_codes target on target.code = daily_rows.code
        where {stock_market_condition("daily_rows")}
    )
    update fact.stock_daily_1d target
    set pre_close = coalesce(target.pre_close, metric_rows.previous_close, metric_rows.close),
        change = coalesce(
            target.change,
            metric_rows.close - coalesce(metric_rows.previous_close, metric_rows.close)
        ),
        pct_chg = coalesce(
            target.pct_chg,
            (metric_rows.close - coalesce(metric_rows.previous_close, metric_rows.close))
            / nullif(coalesce(metric_rows.previous_close, metric_rows.close), 0) * 100
        ),
        loaded_at = now()
    from metric_rows
    where target.market = metric_rows.market
      and target.code = metric_rows.code
      and target.trade_date = metric_rows.trade_date
      and metric_rows.close is not null
      and (target.pre_close is null or target.change is null or target.pct_chg is null)
"""


def _repair_stock_daily_metrics(codes: Sequence[str]) -> bool:
    if not codes:
        return True
    return execute_sql(_STOCK_DAILY_METRICS_REPAIR_SQL, (list(codes),))


def _complete_stock_1m_days(items: Sequence[StockQuoteItem]) -> dict[tuple[str, str], dict[str, StockQuoteItem]]:
    expected_times = set(EXPECTED_INTRADAY_BAR_TIMES["1m"])
    grouped: dict[tuple[str, str], dict[str, StockQuoteItem]] = {}
    invalid_days: set[tuple[str, str]] = set()
    for item in items:
        if item.freq != "1m" or not stock_in_scope(item.code):
            continue
        code = scoped_stock_code(item.code)
        trade_time = format_datetime_value(item.trade_time, "1m")
        if code == "" or len(trade_time) < 19:
            continue
        bar_time = trade_time[11:19]
        if bar_time not in expected_times:
            continue
        key = (code.zfill(6), trade_time[:10])
        if None in (item.open, item.high, item.low, item.close, item.amount):
            invalid_days.add(key)
            continue
        grouped.setdefault(key, {})[bar_time] = item

    # Every key admitted above is on the grid; a full key count means a full day.
    return {key: day for key, day in grouped.items() if key not in invalid_days and len(day) == len(expected_times)}


class StockIntradayCommitUnknown(RuntimeError):
    def __init__(self, xid: str):
        self.xid = xid
        super().__init__(f"stock intraday commit outcome unknown: xid={xid}")


def write_stock_intraday(items: Sequence[StockQuoteItem]) -> set[tuple[str, str]] | None:
    """Return confirmed 1m keys or None on failure; raise when commit is unknown."""
    reject_in_strict_public_read("fact_write:stocks.quotes.intraday")
    complete_days = _complete_stock_1m_days(items)
    params_1m: list[tuple[object, ...]] = []
    params_30m: list[tuple[object, ...]] = []
    writable_items = chain(
        (complete_days[key][bar_time] for key in sorted(complete_days) for bar_time in EXPECTED_INTRADAY_BAR_TIMES["1m"]),
        (item for item in items if item.freq == "30m" and stock_in_scope(item.code)),
    )
    for item in writable_items:
        code = scoped_stock_code(item.code)
        trade_time = format_datetime_value(item.trade_time, item.freq)
        if code == "" or trade_time == "":
            continue
        code = code.zfill(6)
        open_price, high_price, low_price, close_price = item.open, item.high, item.low, item.close
        if open_price is not None and high_price is not None and low_price is not None and close_price is not None:
            open_price, high_price, low_price, close_price = _normalized_ohlc(
                float(open_price),
                float(high_price),
                float(low_price),
                float(close_price),
                int(item.volume) if item.volume is not None else 0,
                float(item.amount) if item.amount is not None else 0,
            )
        params = (
            _stock_market(code),
            code,
            trade_time,
            open_price,
            high_price,
            low_price,
            close_price,
            int(item.volume) if item.volume is not None else 0,
            item.amount,
        )
        if item.freq == "1m":
            params_1m.append(params)
        else:
            params_30m.append(params)
    query_1m = """
        insert into fact.stock_bar_1m (market, code, bar_time, open, high, low, close, volume, amount)
        values (%s, %s, %s::timestamp, %s, %s, %s, %s, %s, %s)
        on conflict (market, code, bar_time) do update set
            open = excluded.open,
            high = excluded.high,
            low = excluded.low,
            close = excluded.close,
            volume = excluded.volume,
            amount = excluded.amount,
            loaded_at = now()
    """
    if not params_1m and not params_30m:
        return set()
    if not is_db_available():
        return None

    commit_xid: str | None = None
    committed = False

    def persist() -> None:
        nonlocal commit_xid, committed
        connection = _acquire_connection()
        discard = False
        try:
            with connection.cursor() as cursor:
                write_journaled_fact_batch(cursor, query_1m, params_1m, "stock_bar_1m", 2)
                if params_30m:
                    query_30m = query_1m.replace("fact.stock_bar_1m", "fact.stock_bar_30m")
                    write_journaled_fact_batch(cursor, query_30m, params_30m, "stock_bar_30m", 2)
                if params_1m:
                    _refresh_stock_1m_daily_coverage(cursor, complete_days)
                    bar_times = [str(params[2]) for params in params_1m]
                    cursor.execute(
                        """
                        insert into audit.stock_bar_1m_write_event
                          (source_semantics, min_bar_time, max_bar_time, row_count)
                        values (%s, %s::timestamp, %s::timestamp, %s)
                        """,
                        ("quotemux.fact_ref_writer.complete_standard_grid", min(bar_times), max(bar_times), len(params_1m)),
                    )
                commit_xid = cursor.execute("select pg_current_xact_id()::text as xid").fetchone()["xid"]
            connection.commit()
            committed = True
        except BaseException:
            # A failed COMMIT acknowledgement cannot establish that it rolled back.
            discard = commit_xid is not None
            try:
                connection.rollback()
            except Exception as exc:
                discard = True
                print(f"stock intraday rollback failed: {exc}")
            raise
        finally:
            if discard:
                _drop_connection(connection)
            else:
                _release_connection(connection)

    try:
        call_provider_api_once("store_db", "write_stock_intraday", persist)
    except Exception as exc:
        print(f"stock intraday transaction or connection cleanup failed: {exc}")
    if not committed and commit_xid is not None:
        # Read the exact transaction, not the rows that a different batch could have written.
        outcome = query_dataframe("select pg_xact_status(%s::xid8) as status", (commit_xid,))
        status = outcome.iloc[0]["status"] if not outcome.empty else None
        if status == "committed":
            committed = True
        elif status != "aborted":
            raise StockIntradayCommitUnknown(commit_xid)
    return set(complete_days) if committed else None


def _upsert_stock_intraday(items: Sequence[StockQuoteItem]) -> bool:
    return write_stock_intraday(items) is not None


def _refresh_stock_1m_daily_coverage(cursor, days: Iterable[tuple[str, str]]) -> None:
    affected = sorted((_stock_market(code), code, trade_date) for code, trade_date in days)
    markets = [market for market, _code, _trade_date in affected]
    codes = [code for _market, code, _trade_date in affected]
    trade_dates = [trade_date for _market, _code, trade_date in affected]
    cursor.execute(
        """
        with affected as (
            select market, code, trade_date
            from unnest(%s::text[], %s::character(6)[], %s::date[])
              as affected(market, code, trade_date)
        ), refreshed as (
            select
                bars.market,
                bars.code,
                affected.trade_date,
                count(*)::bigint as row_count,
                min(bars.bar_time) as first_bar_time,
                max(bars.bar_time) as last_bar_time
            from fact.stock_bar_1m bars
            join affected
             on affected.market = bars.market
             and affected.code = bars.code
             and bars.bar_time >= affected.trade_date::timestamp
             and bars.bar_time < affected.trade_date::timestamp + interval '1 day'
            group by bars.market, bars.code, affected.trade_date
        )
        insert into readmodel.stock_bar_1m_daily_coverage
          (market, code, trade_date, row_count, first_bar_time, last_bar_time, updated_at)
        select market, code, trade_date, row_count, first_bar_time, last_bar_time, now()
        from refreshed
        on conflict (market, code, trade_date) do update set
            row_count = excluded.row_count,
            first_bar_time = excluded.first_bar_time,
            last_bar_time = excluded.last_bar_time,
            updated_at = excluded.updated_at
        """,
        (markets, codes, trade_dates),
    )


def _normalized_ohlc(open_price: float, high_price: float, low_price: float, close_price: float, volume: int, amount: float) -> tuple[float, float, float, float]:
    if volume == 0 and amount == 0 and open_price == high_price == low_price and close_price > high_price:
        return open_price, high_price, low_price, open_price
    if open_price == 0 and low_price <= close_price <= high_price and close_price > 0:
        return close_price, high_price, low_price, close_price
    return open_price, max(open_price, high_price, low_price, close_price), min(open_price, high_price, low_price, close_price), close_price


def _upsert_index_daily(items: Sequence[IndexQuoteItem]) -> bool:
    items = [item for item in items if item.freq == "1d" and index_item_in_scope(item)]
    if not items:
        return True
    existing_columns = _existing_columns("fact", "index_bar_1d")
    optional_columns = tuple(column_name for column_name in ("pre_close", "change", "pct_chg") if column_name in existing_columns)
    params: list[tuple[object, ...]] = []
    for item in items:
        if item.freq != "1d":
            continue
        index_code = normalize_index_code(item.index_code)
        trade_date = format_date_value(item.trade_time)
        if index_code == "" or trade_date == "":
            continue
        optional_values = tuple(getattr(item, column_name) for column_name in optional_columns)
        params.append((index_code, trade_date, item.open, item.high, item.low, item.close, item.volume, item.amount, *optional_values))
    optional_column_sql = "".join(f", {column_name}" for column_name in optional_columns)
    optional_placeholder_sql = "".join(", %s" for _ in optional_columns)
    daily_ok = execute_many(
        f"""
        insert into fact.index_bar_1d (index_code, trade_date, open, high, low, close, volume, amount{optional_column_sql})
        values (%s, %s::date, %s, %s, %s, %s, %s, %s{optional_placeholder_sql})
        on conflict (index_code, trade_date) do update set
            open = excluded.open,
            high = excluded.high,
            low = excluded.low,
            close = excluded.close,
            volume = excluded.volume,
            amount = excluded.amount{_optional_update_assignments(existing_columns, optional_columns)},
            loaded_at = now()
        """,
        params,
    )
    if not daily_ok:
        return False
    return _upsert_index_catalog(_index_catalog_from_quotes(items))


def _upsert_concept_daily(items: Sequence[ConceptQuoteItem]) -> bool:
    if not _table_exists("fact", "concept_daily_1d"):
        return False
    existing_columns = _existing_columns("fact", "concept_daily_1d")
    optional_columns = tuple(column_name for column_name in ("pre_close", "change", "pct_chg") if column_name in existing_columns)
    params: list[tuple[object, ...]] = []
    for item in items:
        if item.freq != "1d":
            continue
        trade_date = format_date_value(item.trade_time)
        if item.concept_id == "" or trade_date == "":
            continue
        optional_values = tuple(getattr(item, column_name) for column_name in optional_columns)
        params.append((item.concept_id, trade_date, item.open, item.high, item.low, item.close, item.volume, item.amount, *optional_values))
    optional_column_sql = "".join(f", {column_name}" for column_name in optional_columns)
    optional_placeholder_sql = "".join(", %s" for _ in optional_columns)
    optional_update_sql = "".join(
        f",\n            {column_name} = coalesce(excluded.{column_name}, existing.{column_name})"
        for column_name in optional_columns
    )
    return execute_many(
        f"""
        insert into fact.concept_daily_1d as existing (concept_id, trade_date, open, high, low, close, volume, amount{optional_column_sql})
        values (%s, %s::date, %s, %s, %s, %s, %s, %s{optional_placeholder_sql})
        on conflict (concept_id, trade_date) do update set
            open = coalesce(excluded.open, existing.open),
            high = coalesce(excluded.high, existing.high),
            low = coalesce(excluded.low, existing.low),
            close = coalesce(excluded.close, existing.close),
            volume = coalesce(excluded.volume, existing.volume),
            amount = coalesce(excluded.amount, existing.amount){optional_update_sql},
            loaded_at = now()
        """,
        params,
    )


def _upsert_board_daily(items: Sequence[BoardQuoteItem]) -> bool:
    if not _table_exists("fact", "board_daily_1d"):
        return False
    existing_columns = _existing_columns("fact", "board_daily_1d")
    optional_columns = tuple(column_name for column_name in ("pre_close", "change", "pct_chg") if column_name in existing_columns)
    params: list[tuple[object, ...]] = []
    board_params: list[tuple[object, ...]] = []
    trade_dates: set[str] = set()
    for item in items:
        if item.freq != "1d":
            continue
        trade_date = format_date_value(item.trade_time)
        if item.board_code == "" or trade_date == "":
            continue
        trade_dates.add(trade_date)
        optional_values = tuple(getattr(item, column_name) for column_name in optional_columns)
        params.append((item.board_code, trade_date, item.open, item.high, item.low, item.close, item.volume, item.amount, *optional_values))
        board_params.append((item.board_code, item.board_name, "industry"))
    for trade_date in sorted(trade_dates):
        if not execute_sql(
            "delete from fact.board_daily_1d where trade_date = %s::date and left(board_code, 9) = 'INDUSTRY:'",
            (trade_date,),
        ):
            return False
    if not execute_many(
        """
        insert into ref.board (board_code, name, board_type)
        values (%s, %s, %s)
        on conflict (board_code) do update set
            name = excluded.name,
            board_type = excluded.board_type,
            updated_at = now()
        """,
        list(dict.fromkeys(board_params)),
    ):
        return False
    optional_column_sql = "".join(f", {column_name}" for column_name in optional_columns)
    optional_placeholder_sql = "".join(", %s" for _ in optional_columns)
    return execute_many(
        f"""
        insert into fact.board_daily_1d (board_code, trade_date, open, high, low, close, volume, amount{optional_column_sql})
        values (%s, %s::date, %s, %s, %s, %s, %s, %s{optional_placeholder_sql})
        on conflict (board_code, trade_date) do update set
            open = excluded.open,
            high = excluded.high,
            low = excluded.low,
            close = excluded.close,
            volume = excluded.volume,
            amount = excluded.amount{_optional_update_assignments(existing_columns, optional_columns)},
            loaded_at = now()
        """,
        params,
    )


def _upsert_board_catalog(items: Sequence[BoardCatalogItem]) -> bool:
    params = [
        (item.board_code, item.board_name, item.category, item.market, item.status, format_date_value(item.start_date), format_date_value(item.end_date))
        for item in items
        if item.board_code != ""
    ]
    return execute_many(
        """
        insert into ref.board (board_code, name, board_type, market, status, listed_date, delisted_date)
        values (%s, %s, %s, %s, %s, nullif(%s, '')::date, nullif(%s, '')::date)
        on conflict (board_code) do update set
            name = excluded.name,
            board_type = excluded.board_type,
            market = excluded.market,
            status = excluded.status,
            listed_date = coalesce(excluded.listed_date, ref.board.listed_date),
            delisted_date = excluded.delisted_date,
            updated_at = now()
        """,
        params,
    )


def _board_membership_changes(
    existing: dict[date, date | None], events: set[tuple[date, str]],
) -> list[tuple[date, date | None]] | None:
    intervals = existing.copy()
    for day, action in sorted(events):
        if action == "add":
            # A history window can start within a membership that already exists.
            if not any(start <= day and (end is None or day <= end) for start, end in intervals.items()):
                intervals[day] = None
        elif day not in intervals.values():
            open_starts = [start for start, end in intervals.items() if start <= day and end is None]
            if len(open_starts) != 1:
                return None
            intervals[open_starts[0]] = day

    ordered = sorted(intervals.items())
    if any(end is not None and end < start for start, end in ordered):
        return None
    if any(end is None or end >= next_start for (_, end), (next_start, _) in zip(ordered, ordered[1:])):
        return None
    return [(start, end) for start, end in ordered if start not in existing or existing[start] != end]


def _upsert_board_member_history(items: Sequence[BoardMemberHistoryItem]) -> bool:
    grouped: dict[tuple[str, str, str], set[tuple[date, str]]] = {}
    actions = {"add": "add", "in": "add", "remove": "remove", "out": "remove"}
    for item in items:
        try:
            if not concept_member_in_scope(item.code):
                continue
            code = scoped_stock_item_code(item)
            effective_date = date.fromisoformat(format_date_value(item.effective_date))
        except ValueError:
            return False
        if not item.board_code.strip() or item.action not in actions:
            return False
        key = (item.board_code, _stock_market(code), code)
        grouped.setdefault(key, set()).add((effective_date, actions[item.action]))
    if not grouped:
        return True

    connection = _acquire_connection()
    try:
        with connection.transaction(), connection.cursor() as cursor:
            # Serialize membership writers across the read and the conditional upsert.
            cursor.execute("lock table ref.board_stock_membership in share row exclusive mode")
            cursor.execute(
                """
                select requested.board_code, requested.stock_market, requested.stock_code,
                       stock_ref.listed_date, stock_ref.delisted_date,
                       membership.valid_from, membership.valid_to
                from unnest(%s::text[], %s::text[], %s::text[]) requested(board_code, stock_market, stock_code)
                join ref.stock stock_ref
                  on stock_ref.market = requested.stock_market and stock_ref.code = requested.stock_code
                 and stock_ref.identity_status = 'authoritative' and stock_ref.listed_date is not null
                left join ref.board_stock_membership membership
                  on membership.board_code = requested.board_code
                 and membership.stock_market = requested.stock_market
                 and membership.stock_code = requested.stock_code
                for share of stock_ref
                """,
                tuple(list(column) for column in zip(*grouped)),
            )
            existing: dict[tuple[str, str, str], dict[date, date | None]] = {}
            for row in cursor.fetchall():
                key = (row["board_code"], row["stock_market"], row["stock_code"])
                if key not in existing:
                    listed, delisted = row["listed_date"], row["delisted_date"]
                    if any(day < listed or (delisted is not None and day > delisted) for day, _ in grouped[key]):
                        return False
                intervals = existing.setdefault(key, {})
                if row["valid_from"] is not None:
                    intervals[row["valid_from"]] = row["valid_to"]
            if existing.keys() != grouped.keys():
                return False

            params = []
            for key, events in grouped.items():
                changes = _board_membership_changes(existing[key], events)
                if changes is None:
                    return False
                params.extend((*key, start, end) for start, end in changes)
            if params:
                cursor.executemany(
                    """
                    insert into ref.board_stock_membership as membership
                        (board_code, stock_market, stock_code, valid_from, valid_to)
                    values (%s, %s, %s, %s, %s)
                    on conflict (board_code, stock_market, stock_code, valid_from) do update set
                        valid_to = excluded.valid_to,
                        updated_at = now()
                    where membership.valid_to is null and excluded.valid_to is not null
                    """,
                    params,
                )
    finally:
        _release_connection(connection)
    return True


def _upsert_trading_calendar(items: Sequence[TradingCalendarItem]) -> bool:
    params: list[tuple[object, ...]] = []
    for item in items:
        trade_date = format_date_value(item.trade_date)
        if trade_date == "":
            continue
        if not is_bse_market(item.exchange):
            params.append((_exchange_to_ref(item.exchange), trade_date, item.is_open))
    if not params:
        return True
    return execute_many(
        """
        insert into ref.trade_calendar (exchange, trade_date, is_open)
        values (%s, %s::date, %s)
        on conflict (exchange, trade_date) do update set
            is_open = excluded.is_open
        """,
        params,
    )


def _upsert_stock_catalog(items: Sequence[StockBasicInfo]) -> bool:
    params: list[tuple[object, ...]] = []
    existing_columns = _existing_columns("ref", "stock")
    has_board_type = "board_type" in existing_columns
    has_authority_lifecycle = {"identity_status", "identity_source"} <= existing_columns
    for item in items:
        try:
            code = scoped_stock_item_code(item)
        except ValueError:
            continue
        if code == "":
            continue
        market = _stock_market(code)
        listing_board = item.listing_board or item.market or _stock_catalog_listing_board(code, market)
        params.append((market, code, item.name, item.industry, listing_board, format_date_value(item.list_date), _stock_status_to_delisted_date(item), item.area))
    board_type_repair_params = [
        (str(item[0]), str(item[1]), str(item[4]))
        for item in params
        if str(item[4]).strip() != ""
    ]
    board_type_column_sql = ", board_type" if has_board_type else ""
    board_type_value_sql = ", %s" if has_board_type else ""
    update_board_type_sql = ",\n            board_type = excluded.board_type" if has_board_type else ""
    authority_column_sql = ", identity_status, identity_source" if has_authority_lifecycle else ""
    authority_value_sql = ", 'provisional', 'catalog_partial'" if has_authority_lifecycle else ""
    authority_update_sql = (
        ",\n            identity_source = case "
        "when ref.stock.identity_source = 'legacy' then 'catalog_partial' "
        "else ref.stock.identity_source end"
        if has_authority_lifecycle
        else ""
    )
    provisional_only_sql = (
        "\n        where ref.stock.identity_status = 'provisional'"
        if has_authority_lifecycle
        else ""
    )
    if has_board_type:
        params = [(*item, item[4]) for item in params]
    if not execute_many(
        f"""
        insert into ref.stock (market, code, name, industry, listing_board, listed_date, delisted_date, area{board_type_column_sql}{authority_column_sql})
        values (%s, %s, %s, %s, %s, nullif(%s, '')::date, nullif(%s, '')::date, %s{board_type_value_sql}{authority_value_sql})
        on conflict (market, code) do update set
            name = excluded.name,
            industry = excluded.industry,
            listing_board = excluded.listing_board,
            listed_date = excluded.listed_date,
            delisted_date = excluded.delisted_date,
            area = excluded.area{update_board_type_sql}{authority_update_sql},
            updated_at = now()
        {provisional_only_sql}
        """,
        params,
    ):
        return False
    if has_board_type and has_authority_lifecycle and board_type_repair_params:
        # The catalog contract exposes listing_board as the canonical board
        # value. Keep the denormalized board_type aligned even for rows that
        # are already authoritative; this changes only the duplicate field.
        return execute_many(
            """
            update ref.stock as stock_ref
            set board_type = incoming.board_type,
                updated_at = now()
            from (values (%s, %s, %s)) as incoming(market, code, board_type)
            where stock_ref.market = incoming.market
              and stock_ref.code = incoming.code
              and coalesce(stock_ref.board_type, '') <> incoming.board_type
              and incoming.board_type <> ''
            """,
            board_type_repair_params,
        )
    return True


def _stock_catalog_listing_board(code: str, market: str) -> str:
    """Classify catalog entries where an upstream source omits the board value.

    B-share prefixes and the Beijing exchange are exchange-defined identifiers,
    not an inferred market-data attribute.  Keeping this narrow fallback at the
    reference-table boundary ensures every catalog provider yields a usable
    canonical board type when its raw field is empty.
    """

    normalized_code = normalize_stock_code(code).zfill(6)
    normalized_market = market.strip().upper()
    if normalized_market == "BJSE":
        return "北交所"
    if (normalized_market == "SHSE" and normalized_code.startswith("900")) or (
        normalized_market == "SZSE" and normalized_code.startswith("200")
    ):
        return "B股"
    return ""


def _upsert_stock_name_history(items: Sequence[NameHistoryItem]) -> bool:
    params: list[tuple[object, ...]] = []
    for item in items:
        try:
            code = scoped_stock_item_code(item)
        except ValueError:
            continue
        valid_from = format_date_value(item.start_date)
        if code == "" or valid_from == "":
            continue
        params.append((_stock_market(code), code, item.name, valid_from, format_date_value(item.end_date), format_date_value(item.ann_date)))
    return execute_many(
        """
        insert into ref.stock_name_history (market, code, name, valid_from, valid_to, ann_date)
        values (%s, %s, %s, %s::date, nullif(%s, '')::date, nullif(%s, '')::date)
        on conflict (market, code, name, valid_from) do update set
            valid_to = excluded.valid_to,
            ann_date = excluded.ann_date,
            updated_at = now()
        """,
        params,
    )


def _upsert_concept_catalog(items: Sequence[ConceptCatalogItem]) -> bool:
    params: list[tuple[object, ...]] = []
    for item in items:
        if item.concept_id == "":
            continue
        params.append((item.concept_id, item.category, item.concept_name, item.market, item.status))
    return execute_many(
        """
        insert into ref.concept (concept_id, concept_type, name, market, status)
        values (%s, %s, %s, %s, %s)
        on conflict (concept_id) do update set
            concept_type = excluded.concept_type,
            name = excluded.name,
            market = excluded.market,
            status = excluded.status,
            updated_at = now()
        """,
        params,
    )


_CONCEPT_DAILY_SHSZ_TABLE_SQL = """
        create table if not exists derived.concept_daily_shsz_1d (
            concept_id text not null,
            trade_date date not null,
            volume double precision not null,
            amount double precision not null,
            pct_chg double precision not null,
            observed_at timestamptz not null default clock_timestamp(),
            primary key (concept_id, trade_date)
        )
"""


def write_scoped_concept_quotes(items: Sequence[ConceptQuoteItem]) -> bool:
    """Materialize the derived daily lane without modifying provider concept facts."""
    if not items:
        return True
    if not execute_sql("create schema if not exists derived"):
        return False
    if not execute_sql(_CONCEPT_DAILY_SHSZ_TABLE_SQL):
        return False
    return execute_many(
        """
        insert into derived.concept_daily_shsz_1d (concept_id, trade_date, volume, amount, pct_chg)
        values (%s, %s::date, %s, %s, %s)
        on conflict (concept_id, trade_date) do update set
            volume = excluded.volume,
            amount = excluded.amount,
            pct_chg = excluded.pct_chg,
            observed_at = clock_timestamp()
        """,
        [(item.concept_id, item.trade_time, item.volume, item.amount, item.pct_chg) for item in items],
    )


_ConceptQuoteFactKey = tuple[str, str]
_ConceptQuoteFactRow = tuple[str, str, float, float, float]


def _concept_quote_fact_key(value: object) -> _ConceptQuoteFactKey:
    if not isinstance(value, (tuple, list)) or len(value) != 2:
        raise ValueError("expected a concept quote fact key with trade date and concept ID")
    day, concept_id = value
    if not isinstance(day, str) or len(day) != 10 or date.fromisoformat(day).isoformat() != day:
        raise ValueError("concept quote fact requires a canonical ISO trade date")
    if not isinstance(concept_id, str) or concept_id != concept_id.strip() or not is_concept_id(concept_id):
        raise ValueError("concept quote fact requires a canonical concept ID")
    return day, concept_id


def _concept_quote_fact_row(
    key: _ConceptQuoteFactKey, volume: object, amount: object, pct_chg: object,
) -> _ConceptQuoteFactRow:
    values = (volume, amount, pct_chg)
    if any(type(value) not in (int, float) or not isfinite(value) for value in values):
        raise ValueError("concept quote fact requires finite volume, amount and pct_chg")
    volume, amount, pct_chg = (float(value) for value in values)
    if volume < 0 or amount <= 0:
        raise ValueError("concept quote fact has invalid volume or amount")
    return (*key, volume, amount, pct_chg)


def scoped_concept_quote_values_sha256(rows: Sequence[_ConceptQuoteFactRow]) -> str:
    """Hash the canonical date, concept and float8 values of scoped daily facts."""
    payload = [
        [day, concept_id, *((0.0 if value == 0 else value).hex() for value in values)]
        for day, concept_id, *values in sorted(rows)
    ]
    return hashlib.sha256(json.dumps(payload, separators=(",", ":")).encode("utf-8")).hexdigest()


def _read_scoped_concept_quote_facts(
    cursor: Cursor, keys: tuple[_ConceptQuoteFactKey, ...], *, lock_rows: bool = False,
) -> list[_ConceptQuoteFactRow]:
    lock_clause = "for share of fact" if lock_rows else ""
    cursor.execute(
        f"""
        select fact.trade_date, fact.concept_id, fact.volume, fact.amount, fact.pct_chg
        from unnest(%s::date[], %s::text[]) as expected(trade_date, concept_id)
        join derived.concept_daily_shsz_1d fact using (trade_date, concept_id)
        order by fact.trade_date, fact.concept_id
        {lock_clause}
        """,
        tuple(list(column) for column in zip(*keys, strict=True)),
    )
    return sorted(
        _concept_quote_fact_row(
            (row["trade_date"].isoformat(), row["concept_id"]), row["volume"], row["amount"], row["pct_chg"],
        )
        for row in cursor.fetchall()
    )


def write_verified_concept_quote_repair(
    items: Sequence[ConceptQuoteItem],
    expected_keys: Sequence[_ConceptQuoteFactKey],
    expected_values_sha256: str = "",
) -> dict[str, object]:
    """Commit only a complete batch whose SQL readback matches the repair scope."""
    reject_in_strict_public_read("sql_write:verified_concept_quote_repair")
    keys = tuple(sorted(_concept_quote_fact_key(key) for key in expected_keys))
    if not keys or len(keys) != len(set(keys)):
        raise ValueError("concept quote repair requires nonempty, unique fact keys")
    rows = sorted(
        _concept_quote_fact_row(
            _concept_quote_fact_key((item.trade_time, item.concept_id)), item.volume, item.amount, item.pct_chg,
        )
        for item in items
    )
    if any(item.freq != "1d" for item in items) or tuple(row[:2] for row in rows) != keys:
        raise ValueError("concept quote repair results do not cover the exact requested daily fact keys")
    values_sha256 = scoped_concept_quote_values_sha256(rows)
    if expected_values_sha256 and values_sha256 != expected_values_sha256:
        raise ValueError("concept quote repair results do not match the expected values SHA-256")

    connection = _acquire_connection()
    try:
        with connection.cursor() as cursor:
            cursor.execute("create schema if not exists derived")
            cursor.execute(_CONCEPT_DAILY_SHSZ_TABLE_SQL)
            cursor.execute(
                """
                insert into derived.concept_daily_shsz_1d as fact (trade_date, concept_id, volume, amount, pct_chg)
                select * from unnest(%s::date[], %s::text[], %s::float8[], %s::float8[], %s::float8[])
                as incoming(trade_date, concept_id, volume, amount, pct_chg)
                order by trade_date, concept_id
                on conflict (concept_id, trade_date) do update set
                    volume = excluded.volume,
                    amount = excluded.amount,
                    pct_chg = excluded.pct_chg,
                    observed_at = clock_timestamp()
                where (fact.volume, fact.amount, fact.pct_chg)
                    is distinct from (excluded.volume, excluded.amount, excluded.pct_chg)
                returning trade_date, concept_id
                """,
                tuple(list(column) for column in zip(*rows, strict=True)),
            )
            written = {(row["trade_date"].isoformat(), row["concept_id"]) for row in cursor.fetchall()}
            if written - set(keys):
                raise RuntimeError("concept quote repair attempted to write an unexpected fact key")
            if _read_scoped_concept_quote_facts(cursor, keys, lock_rows=True) != rows:
                raise RuntimeError("persisted concept quote repair facts do not match the expected batch")
        connection.commit()
    except BaseException:
        connection.rollback()
        raise
    finally:
        _release_connection(connection)
    return {
        "version": CONCEPT_QUOTE_REPAIR_RECEIPT_VERSION,
        "row_count": len(keys),
        "keys": [list(key) for key in keys],
        "values_sha256": values_sha256,
    }


def verify_concept_quote_repair_receipt(receipt: object) -> tuple[_ConceptQuoteFactKey, ...]:
    """Validate an earlier repair's exact set of facts in a read-only transaction."""
    if (
        not isinstance(receipt, dict)
        or set(receipt) != {"version", "row_count", "keys", "values_sha256"}
        or receipt["version"] != CONCEPT_QUOTE_REPAIR_RECEIPT_VERSION
    ):
        raise ValueError("invalid concept quote repair receipt version or fields")
    raw_keys = receipt["keys"]
    row_count = receipt["row_count"]
    values_sha256 = receipt["values_sha256"]
    if (
        not isinstance(raw_keys, list) or type(row_count) is not int or not 0 < row_count == len(raw_keys)
        or not isinstance(values_sha256, str) or re.fullmatch(r"[0-9a-f]{64}", values_sha256) is None
    ):
        raise ValueError("invalid concept quote repair receipt counts or SHA-256")
    keys = tuple(_concept_quote_fact_key(key) for key in raw_keys)
    if keys != tuple(sorted(set(keys))):
        raise ValueError("concept quote repair receipt keys must be ordered and unique")

    connection = _acquire_connection()
    try:
        with connection.cursor() as cursor:
            cursor.execute("set transaction read only")
            rows = _read_scoped_concept_quote_facts(cursor, keys)
            if tuple(row[:2] for row in rows) != keys or scoped_concept_quote_values_sha256(rows) != values_sha256:
                raise RuntimeError("persisted concept quote facts no longer match the prior repair receipt")
    finally:
        try:
            connection.rollback()
        finally:
            _release_connection(connection)
    return keys


def write_scoped_concept_money_flow(items: Sequence[ConceptMoneyFlowItem]) -> bool:
    if not items:
        return True
    if not execute_sql("create schema if not exists derived"):
        return False
    if not execute_sql(
        """
        create table if not exists derived.concept_money_flow_shsz_1d (
            concept_id text not null,
            trade_date date not null,
            inflow double precision not null,
            outflow double precision not null,
            net_inflow double precision not null,
            observed_at timestamptz not null default clock_timestamp(),
            primary key (concept_id, trade_date)
        )
        """
    ):
        return False
    return execute_many(
        """
        insert into derived.concept_money_flow_shsz_1d (concept_id, trade_date, inflow, outflow, net_inflow)
        values (%s, %s::date, %s, %s, %s)
        on conflict (concept_id, trade_date) do update set
            inflow = excluded.inflow,
            outflow = excluded.outflow,
            net_inflow = excluded.net_inflow,
            observed_at = clock_timestamp()
        """,
        [(item.concept_id, item.trade_date, item.inflow, item.outflow, item.net_inflow) for item in items],
    )


def _upsert_concept_members(items: Sequence[ConceptMemberItem]) -> bool:
    return bool(write_concept_member_observations(items))


def write_concept_member_observations(items: Sequence[ConceptMemberItem]) -> list[ConceptMemberItem]:
    if not _ensure_concept_membership_table():
        return []
    observations: dict[tuple[str, str, str, str], ConceptMemberItem] = {}
    for item in items:
        valid_from = format_date_value(item.join_date)
        if not item.concept_id or not valid_from or not stock_in_scope(item.code):
            continue
        code = scoped_stock_code(item.code)
        market = _stock_market(code)
        observations.setdefault((item.concept_id, market, code, valid_from), item)
    valid_params = _filter_concept_member_params([
        (*identity, item.weight) for identity, item in observations.items()
    ])
    if not valid_params:
        return []
    valid_identities = {tuple(row[:4]) for row in valid_params}
    accepted = [(identity, item) for identity, item in observations.items() if identity in valid_identities]
    if not _fill_concept_stock_names([(key[1], key[2], item.name) for key, item in accepted if item.name]):
        return []
    # Scoped observations need not be a full snapshot. They cannot authorize a
    # prune of the original membership or invalidate the underlying concept bars.
    wrote = execute_many(
        """
        insert into ref.concept_stock_membership (concept_id, stock_market, stock_code, valid_from, valid_to, weight)
        values (%s, %s, %s, %s::date, null, %s)
        on conflict (concept_id, stock_market, stock_code, valid_from) do nothing
        """,
        valid_params,
    )
    return [item for _, item in accepted] if wrote else []


# Bare source codes are resolved before this step. Each observation here is
# matched against its exact SH/SZ authority and its own daily fact.
_CONCEPT_MEMBER_REPAIR_STOCK_CONDITION = dated_concept_stock_condition(
    "stock_ref", "incoming.valid_from", exclude_bse_competitors=True,
)
_CONCEPT_MEMBER_REPAIR_ELIGIBLE_SQL = f"""
    with incoming as (
        select %s::text as concept_id, %s::date as valid_from, incoming.*
        from unnest(%s::text[], %s::text[], %s::double precision[])
          as incoming(stock_market, stock_code, weight)
    ), eligible as (
        select incoming.*
        from incoming
        where exists (
            select 1 from ref.stock stock_ref
            where stock_ref.market = incoming.stock_market
              and stock_ref.code = incoming.stock_code
              and {_CONCEPT_MEMBER_REPAIR_STOCK_CONDITION}
        )
          and exists (
              select 1 from fact.stock_daily_1d daily_rows
              where daily_rows.market = incoming.stock_market
                and daily_rows.code = incoming.stock_code
                and daily_rows.trade_date = incoming.valid_from
          )
    )
"""


def _validate_concept_member_repair_scope(concept_id: str, trade_date: str) -> None:
    if not is_concept_id(concept_id) or concept_id != concept_id.strip():
        raise ValueError(f"invalid concept member repair concept: {concept_id}")
    if date.fromisoformat(trade_date).isoformat() != trade_date:
        raise ValueError(f"invalid concept member repair day: {trade_date}")


def _concept_member_repair_weight(value: object) -> float | None:
    if value is None:
        return None
    if type(value) not in (int, float) or not isfinite(value):
        raise ValueError("concept member repair weight must be finite or null")
    return float(value)


def _require_persisted_concept_member_repair(
    cursor: Cursor,
    params: tuple[object, ...],
    expected: Sequence[tuple[str, str, float | None]],
    *,
    lock_rows: bool = False,
) -> None:
    # The source observation owns its start date. An inclusive lifecycle end
    # and a stored weight absent from the source are both compatible.
    lock_clause = "for share of membership" if lock_rows else ""
    cursor.execute(
        _CONCEPT_MEMBER_REPAIR_ELIGIBLE_SQL + f"""
        select membership.stock_market, membership.stock_code
        from eligible
        join ref.concept_stock_membership membership
          on membership.concept_id = eligible.concept_id
         and membership.stock_market = eligible.stock_market
         and membership.stock_code = eligible.stock_code
         and membership.valid_from = eligible.valid_from
        where (membership.valid_to is null or membership.valid_to >= eligible.valid_from)
          and (eligible.weight is null or membership.weight is not distinct from eligible.weight)
        order by membership.stock_market, membership.stock_code
        {lock_clause}
        """,
        params,
    )
    found = {(row["stock_market"], row["stock_code"]) for row in cursor.fetchall()}
    missing = [(market, code) for market, code, _ in expected if (market, code) not in found]
    if missing:
        market, code = missing[0]
        raise RuntimeError(
            f"persisted concept member repair could not verify {len(missing)} of {len(expected)} "
            f"observations for {params[0]} on {params[1]}, including {market}.{code}"
        )


def write_verified_concept_member_observations(
    items: Sequence[ConceptMemberItem],
    concept_id: str,
    trade_date: str,
    *,
    approved_aliases: tuple[tuple[str, str], ...] | None = None,
) -> tuple[list[ConceptMemberItem], dict[str, object]]:
    """Commit an exact scoped observation batch and return its persisted coverage."""
    reject_in_strict_public_read("sql_write:verified_concept_member_observations")
    _validate_concept_member_repair_scope(concept_id, trade_date)
    unique: dict[tuple[str, str], tuple[ConceptMemberItem, float | None]] = {}
    for item in items:
        if not concept_member_in_scope(item.code):
            continue
        if item.concept_id != concept_id or format_date_value(item.join_date) != trade_date:
            raise ValueError("concept member observation is outside the repair concept and day")
        code = scoped_stock_code(item.code)
        identity = (_stock_market(code), code)
        weight = _concept_member_repair_weight(item.weight)
        existing = unique.get(identity)
        if existing is None or existing[1] is None:
            unique[identity] = (item, weight)
        elif weight is not None and existing[1] != weight:
            raise ValueError(f"conflicting concept member repair weights for {identity[0]}.{code}")
    if not unique:
        raise ValueError("concept member repair has no Shanghai or Shenzhen observations")
    ordered = sorted(unique.items())
    expected = [(market, code, value[1]) for (market, code), value in ordered]
    params = (concept_id, trade_date, *(list(column) for column in zip(*expected, strict=True)))
    if not _ensure_concept_membership_table():
        raise RuntimeError("concept membership schema is unavailable")

    connection = _acquire_connection()
    try:
        with connection.cursor() as cursor:
            acquire_stock_fact_publication_lock(cursor)
            if approved_aliases is not None:
                # Prevent alias refreshes and catalog market changes until these facts commit.
                cursor.execute(
                    "lock table derived.concept_alias_members, derived.concept_alias_groups, ref.concept in share mode"
                )
                _require_approved_concept_member_aliases(cursor, concept_id, trade_date, approved_aliases)
            cursor.execute(
                _CONCEPT_MEMBER_REPAIR_ELIGIBLE_SQL + """
                insert into ref.concept_stock_membership
                  (concept_id, stock_market, stock_code, valid_from, weight)
                select concept_id, stock_market, stock_code, valid_from, weight
                from eligible
                order by stock_market, stock_code
                on conflict (concept_id, stock_market, stock_code, valid_from) do nothing
                """,
                params,
            )
            inserted_rows = cursor.rowcount
            # A separate statement sees any concurrent row that won an insert conflict.
            _require_persisted_concept_member_repair(cursor, params, expected, lock_rows=True)
        connection.commit()
    except BaseException:
        connection.rollback()
        raise
    finally:
        _release_connection(connection)
    return [value[0] for _, value in ordered], {
        "version": CONCEPT_MEMBER_REPAIR_RECEIPT_VERSION,
        "row_count": len(expected),
        "inserted_rows": inserted_rows,
        "observations": [list(row) for row in expected],
    }


def _require_approved_concept_member_aliases(
    cursor: Cursor, concept_id: str, trade_date: str, aliases: tuple[tuple[str, str], ...],
) -> None:
    if load_active_concept_member_aliases(concept_id, trade_date, cursor=cursor) != aliases:
        raise RuntimeError("成分原始清单与当前事实事务中的有效来源别名不符")


def verify_concept_member_repair_receipt(
    receipt: object,
    concept_id: str,
    trade_date: str,
    *,
    approved_aliases: tuple[tuple[str, str], ...] | None = None,
) -> int:
    """Recheck receipt identities against published facts without changing storage."""
    _validate_concept_member_repair_scope(concept_id, trade_date)
    if (
        not isinstance(receipt, dict)
        or set(receipt) != {"version", "row_count", "inserted_rows", "observations"}
        or receipt["version"] != CONCEPT_MEMBER_REPAIR_RECEIPT_VERSION
    ):
        raise ValueError("invalid concept member repair receipt version or fields")
    observations = receipt["observations"]
    row_count = receipt["row_count"]
    inserted_rows = receipt["inserted_rows"]
    if (
        type(row_count) is not int or type(inserted_rows) is not int
        or not isinstance(observations, list) or not 0 < row_count == len(observations)
        or not 0 <= inserted_rows <= row_count
    ):
        raise ValueError("invalid concept member repair receipt counts")

    expected: list[tuple[str, str, float | None]] = []
    previous = ("", "")
    for row in observations:
        if not isinstance(row, list) or len(row) != 3:
            raise ValueError("invalid concept member repair receipt observation")
        market, code, weight = row
        if (
            market not in ("SHSE", "SZSE") or not isinstance(code, str)
            or scoped_stock_code(code, market) != code or (market, code) <= previous
        ):
            raise ValueError("invalid or duplicate concept member repair receipt identity")
        previous = (market, code)
        expected.append((market, code, _concept_member_repair_weight(weight)))

    params = (concept_id, trade_date, *(list(column) for column in zip(*expected, strict=True)))
    connection = _acquire_connection()
    try:
        with connection.cursor() as cursor:
            if approved_aliases is None:
                cursor.execute("set transaction read only")
            else:
                cursor.execute("set transaction isolation level repeatable read, read only")
                _require_approved_concept_member_aliases(cursor, concept_id, trade_date, approved_aliases)
            _require_persisted_concept_member_repair(cursor, params, expected)
    finally:
        try:
            connection.rollback()
        finally:
            _release_connection(connection)
    return row_count


def _fill_concept_stock_names(
    stock_params: list[tuple[object, ...]],
    *,
    connection_factory: Callable[[], object] | None = None,
) -> bool:
    if not stock_params:
        return True
    reject_in_strict_public_read("sql_write:concept_stock_names")
    # The first nonempty name wins when an input repeats a stock key.
    first_names: dict[tuple[str, str], str] = {}
    for market, code, name in stock_params:
        first_names.setdefault((str(market), str(code)), str(name))
    try:
        connection = (connection_factory or _acquire_connection)()
    except Exception as exc:
        print(f"concept stock name connection failed: {exc}")
        return False
    try:
        with connection.cursor() as cursor:
            acquire_stock_fact_publication_lock(cursor)
            cursor.execute(
                """
                select market, code, name from ref.stock
                where (market, code) in (
                    select * from unnest(%s::text[], %s::text[])
                )
                """,
                (list(key[0] for key in first_names), list(key[1] for key in first_names)),
            )
            existing = {(row["market"], row["code"]): row["name"] for row in cursor.fetchall()}
            changes = [
                (market, code, name)
                for (market, code), name in first_names.items()
                if (market, code) not in existing or existing[(market, code)] == ""
            ]
            if changes:
                cursor.executemany(
                    """
                    insert into ref.stock (market, code, name)
                    values (%s, %s, %s)
                    on conflict (market, code) do update set
                        name = case when ref.stock.name = '' then excluded.name else ref.stock.name end,
                        updated_at = now()
                    """,
                    changes,
                )
        connection.commit()
        return True
    except Exception as exc:
        connection.rollback()
        print(f"concept stock name transaction failed: {exc}")
        return False
    finally:
        if connection_factory is None:
            _release_connection(connection)


def _filter_concept_member_params(params: list[tuple[object, ...]]) -> list[tuple[object, ...]]:
    if params == []:
        return []
    concept_ids = [str(item[0]) for item in params]
    markets = [str(item[1]) for item in params]
    codes = [str(item[2]) for item in params]
    valid_froms = [str(item[3]) for item in params]
    weights = [item[4] for item in params]
    frame = query_dataframe(
        f"""
        with incoming as (
            select *
            from unnest(%s::text[], %s::text[], %s::text[], %s::date[], %s::double precision[])
              as rows(concept_id, stock_market, stock_code, valid_from, weight)
        )
        select incoming.concept_id,
               incoming.stock_market,
               incoming.stock_code,
               incoming.valid_from::text as valid_from,
               incoming.weight
        from incoming
        where exists (
            select 1
            from ref.stock stock_ref
            where stock_ref.market = incoming.stock_market
              and stock_ref.code = incoming.stock_code
              and {dated_concept_stock_condition('stock_ref', 'incoming.valid_from')}
        )
          and exists (
              select 1
              from fact.stock_daily_1d daily_rows
              where daily_rows.market = incoming.stock_market
                and daily_rows.code = incoming.stock_code
                and daily_rows.trade_date = incoming.valid_from
          )
        """,
        (concept_ids, markets, codes, valid_froms, weights),
    )
    if frame.empty:
        return []
    return [
        (row["concept_id"], row["stock_market"], row["stock_code"], row["valid_from"], row["weight"])
        for row in frame.to_dict("records")
    ]


def _upsert_concept_member_history(items: Sequence[ConceptMemberHistoryItem]) -> bool:
    if not _ensure_concept_membership_table():
        return False
    in_params: list[tuple[object, ...]] = []
    out_params: list[tuple[object, ...]] = []
    for item in items:
        effective_date = format_date_value(item.effective_date)
        if not item.concept_id or not effective_date or not stock_in_scope(item.code):
            continue
        code = scoped_stock_code(item.code)
        if item.action == "out":
            out_params.append((effective_date, item.concept_id, _stock_market(code), code, effective_date))
        elif item.action == "in":
            in_params.append((item.concept_id, _stock_market(code), code, effective_date))
    insert_ok = execute_many(
        """
        insert into ref.concept_stock_membership (concept_id, stock_market, stock_code, valid_from, valid_to)
        values (%s, %s, %s, %s::date, null)
        on conflict (concept_id, stock_market, stock_code, valid_from) do nothing
        """,
        in_params,
    )
    update_ok = execute_many(
        """
        update ref.concept_stock_membership
        set valid_to = %s::date,
            updated_at = now()
        where concept_id = %s
          and stock_market = %s
          and stock_code = %s
          and valid_from <= %s::date
          and valid_to is null
        """,
        out_params,
    )
    return insert_ok and update_ok


def _upsert_index_catalog(items: Sequence[IndexCatalogItem]) -> bool:
    params: list[tuple[object, ...]] = []
    for item in items:
        if not index_item_in_scope(item):
            continue
        index_code = normalize_index_code(item.index_code)
        if index_code == "":
            continue
        stable_item = KNOWN_INDEX_CATALOG.get(index_code, item)
        params.append((index_code, stable_item.index_name, stable_item.category, stable_item.market, stable_item.publisher, format_date_value(stable_item.list_date), stable_item.status))
    if not params:
        return True
    return execute_many(
        """
        insert into ref.index (index_code, index_name, category, market, publisher, list_date, status)
        values (%s, %s, %s, %s, %s, nullif(%s, '')::date, %s)
        on conflict (index_code) do update set
            index_name = excluded.index_name,
            category = excluded.category,
            market = excluded.market,
            publisher = excluded.publisher,
            list_date = excluded.list_date,
            status = excluded.status,
            updated_at = now()
        """,
        params,
    )


def _etf_market(ts_code: str) -> str:
    return "SHSE" if ts_code.endswith(".SH") else "SZSE" if ts_code.endswith(".SZ") else ""


def _upsert_etf_catalog(items: Sequence[EtfCatalogItem]) -> bool:
    if not _ensure_etf_tables():
        return False
    params: list[tuple[object, ...]] = []
    for item in items:
        ts_code = item.ts_code.upper()
        market = item.market or _etf_market(ts_code)
        code = item.code.zfill(6)
        if market == "" or code == "" or ts_code == "":
            continue
        params.append((market, code, ts_code, item.name, item.fund_type, item.management, item.custodian, format_date_value(item.list_date), format_date_value(item.delist_date)))
    return execute_many(
        """
        insert into ref.etf (market, code, ts_code, name, fund_type, management, custodian, listed_date, delisted_date)
        values (%s, %s, %s, %s, %s, %s, %s, nullif(%s, '')::date, nullif(%s, '')::date)
        on conflict (market, code) do update set
            ts_code = excluded.ts_code,
            name = case when excluded.name = '' then ref.etf.name else excluded.name end,
            fund_type = case when excluded.fund_type = '' then ref.etf.fund_type else excluded.fund_type end,
            management = case when excluded.management = '' then ref.etf.management else excluded.management end,
            custodian = case when excluded.custodian = '' then ref.etf.custodian else excluded.custodian end,
            listed_date = coalesce(excluded.listed_date, ref.etf.listed_date),
            delisted_date = coalesce(excluded.delisted_date, ref.etf.delisted_date),
            updated_at = now()
        """,
        params,
    )


def _upsert_etf_daily(items: Sequence[EtfDailyQuoteItem]) -> bool:
    if not _ensure_etf_tables():
        return False
    catalog_items = [
        EtfCatalogItem(ts_code=item.ts_code, code=item.ts_code[:6], market=_etf_market(item.ts_code), name="")
        for item in items
        if item.ts_code != ""
    ]
    if not _upsert_etf_catalog(catalog_items):
        return False
    params: list[tuple[object, ...]] = []
    for item in items:
        market = _etf_market(item.ts_code)
        trade_date = format_date_value(item.trade_date)
        if market == "" or trade_date == "":
            continue
        params.append((market, item.ts_code[:6], trade_date, item.open, item.high, item.low, item.close, item.pre_close, item.change, item.pct_chg, item.volume, item.amount))
    return execute_many(
        """
        insert into fact.etf_daily_1d (market, code, trade_date, open, high, low, close, pre_close, change, pct_chg, volume, amount)
        values (%s, %s, %s::date, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        on conflict (market, code, trade_date) do update set
            open = excluded.open,
            high = excluded.high,
            low = excluded.low,
            close = excluded.close,
            pre_close = excluded.pre_close,
            change = excluded.change,
            pct_chg = excluded.pct_chg,
            volume = excluded.volume,
            amount = excluded.amount,
            loaded_at = now()
        """,
        params,
    )


def get_fact_ref_writer(capability_id: str) -> Callable[[list[BaseModel]], bool] | None:
    if capability_id == "stocks.quotes.intraday":
        return _upsert_stock_intraday
    writers: dict[str, Callable[[Sequence[object]], bool]] = {
        "stocks.quotes.daily": _upsert_stock_daily,
        "stocks.quotes.daily_snapshot": _upsert_stock_daily,
        "stocks.factors.adj": _upsert_stock_adj_factors,
        "stocks.indicators.money_flow.snapshot": _upsert_stock_money_flow_snapshot,
        "funds.etf.catalog": _upsert_etf_catalog,
        "funds.etf.quotes.daily": _upsert_etf_daily,
        "boards.quotes.daily": _upsert_board_daily,
        "boards.catalog": _upsert_board_catalog,
        "boards.members.history": _upsert_board_member_history,
        "indexes.quotes.daily": _upsert_index_daily,
        "concepts.quotes.daily": _upsert_concept_daily,
        "markets.calendar.trading": _upsert_trading_calendar,
        "stocks.catalog": _upsert_stock_catalog,
        "stocks.profile.basic": _upsert_stock_catalog,
        "stocks.profile.name_history": _upsert_stock_name_history,
        "concepts.catalog": _upsert_concept_catalog,
        "concepts.profile": _upsert_concept_catalog,
        "concepts.members": _upsert_concept_members,
        "concepts.members.history": _upsert_concept_member_history,
        "indexes.catalog": _upsert_index_catalog,
        "indexes.profile": _upsert_index_catalog,
    }
    writer = writers.get(capability_id)
    if writer is None:
        return None
    def guarded_writer(items: list[BaseModel]) -> bool:
        reject_in_strict_public_read(f"fact_write:{capability_id}")
        return writer(items)

    return guarded_writer
