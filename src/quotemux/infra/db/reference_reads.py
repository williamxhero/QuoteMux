from __future__ import annotations

import pandas as pd

from quotemux.infra.db.client import query_dataframe
from quotemux.stock_scope import concept_membership_market_condition, scoped_stock_code, stock_market_condition


def _normalize_exchange(value: str) -> str:
    text = value.upper()
    if text in {"SSE", "SH", "SHSE"}:
        return "SHSE"
    if text in {"SZSE", "SZ"}:
        return "SZSE"
    if text in {"BSE", "BJ", "BJSE"}:
        return "BJSE"
    return value


def load_stock_catalog_frame(codes: list[str], name: str, market: str, listed_filter: str) -> pd.DataFrame:
    where_clauses = ["code <> '000000'", "identity_status = 'authoritative'", stock_market_condition("stock")]
    params: list[object] = []
    if codes:
        where_clauses.append("code = any(%s)")
        params.append([scoped_stock_code(code) for code in codes])
    if name:
        where_clauses.append("name ilike %s")
        params.append(f"%{name}%")
    if market:
        where_clauses.append("market = %s")
        params.append(market)
    if listed_filter == "listed":
        where_clauses.append("(delisted_date is null or delisted_date >= current_date)")
    elif listed_filter == "delisted":
        where_clauses.append("delisted_date < current_date")
    query = f"""
        select distinct on (code)
            market,
            code,
            name,
            industry,
            listing_board,
            listed_date::text as listed_date,
            delisted_date::text as delisted_date
        from ref.stock
        where {' and '.join(where_clauses)}
        order by code, (delisted_date is null) desc, listed_date desc, market
    """
    return query_dataframe(query, tuple(params))


def load_etf_catalog_frame(ts_codes: list[str], name: str, include_delisted: bool) -> pd.DataFrame:
    exists_frame = query_dataframe(
        """
        select 1
        from information_schema.tables
        where table_schema = 'ref' and table_name = 'etf'
        limit 1
        """
    )
    if exists_frame.empty:
        return pd.DataFrame()
    where_clauses = ["ts_code <> ''"]
    params: list[object] = []
    if ts_codes != []:
        where_clauses.append("ts_code = any(%s)")
        params.append(ts_codes)
    if name != "":
        where_clauses.append("name ilike %s")
        params.append(f"%{name}%")
    if not include_delisted:
        where_clauses.append("(delisted_date is null or delisted_date >= current_date)")
    query = f"""
        select
            ts_code,
            code,
            market,
            name,
            fund_type,
            management,
            custodian,
            listed_date::text as list_date,
            delisted_date::text as delist_date
        from ref.etf
        where {' and '.join(where_clauses)}
        order by ts_code
    """
    return query_dataframe(query, tuple(params))


def load_stock_active_codes_frame(trade_date: str) -> pd.DataFrame:
    if not trade_date:
        return pd.DataFrame()
    query = f"""
        select
            s.code,
            coalesce(d.is_suspended, false) as is_suspended,
            exists (
                select 1
                from fact.stock_suspension_history suspension
                where suspension.market = s.market
                  and suspension.code = s.code
                  and suspension.status = 'suspended'
                  and suspension.suspend_start_date <= %s
                  and suspension.suspend_end_date >= %s
            ) as has_authoritative_suspension
        from ref.stock s
        left join fact.stock_daily_1d d
          on d.market = s.market
         and d.code = s.code
         and d.trade_date = %s
        where s.code <> '000000'
          and {stock_market_condition("s")}
          and s.listed_date <= %s
          and (s.delisted_date is null or s.delisted_date > %s)
          and s.identity_status = 'authoritative'
          -- B-share history is not covered by the configured stock-daily
          -- providers with the required amount/pre-close contract.
          and not (s.market = 'SHSE' and left(s.code, 3) = '900')
          and not (s.market = 'SZSE' and left(s.code, 3) = '200')
        order by s.code
    """
    return query_dataframe(query, (trade_date, trade_date, trade_date, trade_date, trade_date))


def load_stock_name_history_frame(code: str, start_date: str, end_date: str) -> pd.DataFrame:
    where_clauses = ["code = %s"]
    params: list[object] = [code]
    if start_date:
        where_clauses.append("valid_from >= %s")
        params.append(start_date)
    if end_date:
        where_clauses.append("valid_from <= %s")
        params.append(end_date)
    query = f"""
        select
            code,
            name,
            valid_from::text as valid_from,
            valid_to::text as valid_to
        from ref.stock_name_history
        where {' and '.join(where_clauses)}
        order by valid_from
    """
    return query_dataframe(query, tuple(params))


def load_stock_hl_frame(code: str, trade_date: str, start_date: str, end_date: str) -> pd.DataFrame:
    where_clauses = ["code = %s"]
    params: list[object] = [code]
    if trade_date:
        where_clauses.append("trade_date = %s")
        params.append(trade_date)
    else:
        if start_date:
            where_clauses.append("trade_date >= %s")
            params.append(start_date)
        if end_date:
            where_clauses.append("trade_date <= %s")
            params.append(end_date)
    query = f"""
        select
            code,
            trade_date::text as trade_date,
            h_time::text as h_time,
            l_time::text as l_time
        from fact.stock_daily_1d
        where {' and '.join(where_clauses)}
        order by trade_date
    """
    return query_dataframe(query, tuple(params))


def load_concept_catalog_frame(status_filter: str) -> pd.DataFrame:
    where_clauses = ["concept_id <> '000000'"]
    if status_filter == "active":
        where_clauses.append("(delisted_date is null or delisted_date >= current_date)")
    elif status_filter == "inactive":
        where_clauses.append("delisted_date < current_date")
    query = f"""
        select
            concept_id,
            concept_type,
            name,
            listed_date::text as listed_date,
            delisted_date::text as delisted_date
        from ref.concept
        where {' and '.join(where_clauses)}
        order by concept_id
    """
    return query_dataframe(query)


def _concept_catalog_market_condition(concept_id: str) -> str:
    return f"""not exists (
        select 1 from ref.concept catalog
        where catalog.concept_id = {concept_id}
          and upper(btrim(coalesce(catalog.market, ''))) in
              ('BJ', 'BSE', 'BJSE', 'XBEI', 'XBSE', 'BEIJING', '北交所', '北京证券交易所')
    )"""


def load_scoped_concept_alias_catalog_frame(
    limit: int | None,
    offset: int,
    concept_id: str = "",
    *,
    start_date: str = "",
    end_date: str = "",
    include_unobserved: bool = False,
) -> pd.DataFrame:
    return query_dataframe(
        f"""
        select g.concept_id, g.canonical_name, g.start_date, g.end_date
        from derived.concept_alias_groups g
        cross join (
            select coalesce(nullif(%s, '')::date, (current_timestamp at time zone 'Asia/Shanghai')::date) as start_date,
                   coalesce(nullif(%s, '')::date, (current_timestamp at time zone 'Asia/Shanghai')::date) as end_date
        ) target
        where g.concept_id ~ '^C[0-9]+$'
          and (%s = '' or g.concept_id = %s)
          and {_concept_catalog_market_condition('g.concept_id')}
          and (
              exists (
                  select 1 from ref.concept_stock_membership m
                  where m.concept_id = g.concept_id
                    and {concept_membership_market_condition('m')}
                    and m.valid_from <= target.end_date
                    and (m.valid_to is null or m.valid_to >= target.start_date)
              )
              or (%s and not exists (
                  select 1 from ref.concept_stock_membership observed where observed.concept_id = g.concept_id
              ))
          )
        order by substring(g.concept_id from 2)::integer, g.concept_id
        limit %s offset %s
        """,
        (start_date, end_date, concept_id, concept_id, include_unobserved, limit, offset),
    )


def concept_capture_market_allowed(concept_id: str, start_date: str, end_date: str) -> bool:
    return not load_scoped_concept_alias_catalog_frame(
        1, 0, concept_id, start_date=start_date, end_date=end_date, include_unobserved=True
    ).empty


def load_dated_concept_stock_codes(codes: list[str], trade_date: str) -> set[str]:
    """Bind bare codes from an exact-date source to a single authoritative venue."""
    if not codes:
        return set()
    frame = query_dataframe(
        f"""
        with target as (select %s::date as day)
        select stock.code
        from ref.stock stock cross join target
        where stock.code = any(%s)
          and stock.code ~ '^[0-9]{{6}}$'
          and {stock_market_condition('stock')}
          and stock.identity_status = 'authoritative'
          and stock.listed_date <= target.day
          and (stock.delisted_date is null or stock.delisted_date >= target.day)
          and not exists (
              select 1 from ref.stock competing
              where competing.code = stock.code and competing.market <> stock.market
                and (competing.listed_date is null or competing.listed_date <= target.day)
                and (competing.delisted_date is null or competing.delisted_date >= target.day)
          )
        """,
        (trade_date, codes),
    )
    return {str(row["code"]) for row in frame.to_dict("records")}


def load_concept_members_frame(concept_id: str, trade_date: str) -> pd.DataFrame:
    query = f"""
        with target as (
            select coalesce(nullif(%s, '')::date, (current_timestamp at time zone 'Asia/Shanghai')::date) as day
        ), available_trade_date as (
            select 1 from fact.stock_daily_1d d cross join target
            where d.trade_date = target.day
              and d.code ~ '^[0-9]{{6}}$' and {stock_market_condition('d')}
            limit 1
        )
        select
            m.concept_id,
            m.stock_code as code,
            coalesce(s.name, '') as name,
            m.valid_from::text as join_date
        from ref.concept_stock_membership m cross join target
        left join ref.stock s on s.market = m.stock_market and s.code = m.stock_code
        where m.concept_id = %s
          and {_concept_catalog_market_condition('m.concept_id')}
          and {concept_membership_market_condition('m')}
          and m.valid_from <= target.day
          and (m.valid_to is null or m.valid_to >= target.day)
          and (not exists (select 1 from available_trade_date) or exists (
              select 1
              from fact.stock_daily_1d d
              where d.market = m.stock_market
                and d.code = m.stock_code
                 and d.trade_date = target.day
          ))
        order by m.stock_code, m.valid_from
    """
    return query_dataframe(query, (trade_date, concept_id))


def load_derivable_concept_ids_frame(concept_ids: list[str], trade_date: str) -> pd.DataFrame:
    if concept_ids == [] or trade_date == "":
        return pd.DataFrame()
    return query_dataframe(
        """
        with snapshot_dates as (
            select
                membership.concept_id,
                coalesce(
                    max(membership.valid_from) filter (where membership.valid_from <= %s::date),
                    min(membership.valid_from)
                ) as valid_from
            from ref.concept_stock_membership membership
            where membership.concept_id = any(%s)
            group by membership.concept_id
        ),
        member_rows as (
            select
                membership.concept_id,
                membership.stock_market,
                membership.stock_code
            from ref.concept_stock_membership membership
            join snapshot_dates snapshot
              on snapshot.concept_id = membership.concept_id
             and snapshot.valid_from = membership.valid_from
            where membership.valid_to is null or membership.valid_to >= %s::date
        ),
        previous_trade_date as (
            select max(trade_date) as trade_date
            from fact.stock_daily_1d
            where trade_date < %s::date
        )
        select member_rows.concept_id
        from member_rows
        join fact.stock_daily_1d stock_rows
          on stock_rows.market = member_rows.stock_market
         and stock_rows.code = member_rows.stock_code
         and stock_rows.trade_date = %s::date
        join fact.stock_daily_1d previous_rows
          on previous_rows.market = stock_rows.market
         and previous_rows.code = stock_rows.code
         and previous_rows.trade_date = (select trade_date from previous_trade_date)
        where coalesce(stock_rows.is_suspended, false) = false
          and coalesce(stock_rows.is_st, false) = false
          and stock_rows.close is not null
          and stock_rows.amount is not null
          and stock_rows.amount > 0
        group by member_rows.concept_id
        having count(*) filter (where stock_rows.pct_chg is not null) > 0
           and count(*) filter (where previous_rows.close is not null) > 0
        order by member_rows.concept_id
        """,
        (trade_date, concept_ids, trade_date, trade_date, trade_date),
    )


def load_index_catalog_frame(index_codes: list[str]) -> pd.DataFrame:
    where_clauses = []
    params: list[object] = []
    if index_codes:
        where_clauses.append("index_code = any(%s)")
        params.append(index_codes)
    where_sql = f"where {' and '.join(where_clauses)}" if where_clauses else ""
    query = f"""
        select
            index_code,
            index_name,
            category,
            market,
            publisher,
            list_date::text as list_date,
            status
        from ref.index
        {where_sql}
        order by index_code
    """
    return query_dataframe(query, tuple(params))


def load_trade_calendar_frame(exchange: str, start_date: str, end_date: str, is_open: bool | None) -> pd.DataFrame:
    where_clauses = ["exchange = %s"]
    params: list[object] = [_normalize_exchange(exchange or "SSE")]
    if start_date:
        where_clauses.append("trade_date >= %s")
        params.append(start_date)
    if end_date:
        where_clauses.append("trade_date <= %s")
        params.append(end_date)
    if is_open is not None:
        where_clauses.append("is_open = %s")
        params.append(is_open)
    query = f"""
        select
            trade_date::text as trade_date,
            is_open
        from ref.trade_calendar
        where {' and '.join(where_clauses)}
        order by trade_date
    """
    return query_dataframe(query, tuple(params))


def load_concept_member_history_frame(concept_id: str) -> pd.DataFrame:
    query = f"""
        select
            m.concept_id,
            m.stock_code as code,
            coalesce(s.name, '') as name,
            m.valid_from::text as valid_from,
            m.valid_to::text as valid_to
        from ref.concept_stock_membership m
        left join ref.stock s on s.market = m.stock_market and s.code = m.stock_code
        where m.concept_id = %s
          and {_concept_catalog_market_condition('m.concept_id')}
          and {concept_membership_market_condition('m')}
        order by m.stock_code, m.valid_from
    """
    return query_dataframe(query, (concept_id,))

