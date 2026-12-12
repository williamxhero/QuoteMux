"""Read local stock financial facts without using providers or mutable caches."""

from __future__ import annotations

from datetime import date
from typing import Literal

import pandas as pd
from platform_models import (
    StockDailyBasicItem,
    StockDailyMarketValueItem,
    StockDailyValuationItem,
    StockMoneyFlowItem,
    StockPremarketItem,
)

from quotemux.infra.db.client import query_dataframe
from quotemux.stock_scope import scoped_stock_code, stock_market_condition

StockFinanceKind = Literal[
    "money_flow", "daily_basic", "daily_valuation", "daily_market_value", "premarket",
]
StockFinanceItem = (
    StockMoneyFlowItem | StockDailyBasicItem | StockDailyValuationItem | StockDailyMarketValueItem
    | StockPremarketItem
)

FORMAL_FINANCE_DAY = date(2026, 11, 19)
_MONEY_FIELDS = ("main_inflow", "main_outflow", "net_inflow", "active_buy_amount")
_BASIC_FIELDS = ("turnover_rate", "total_share", "float_share", "free_share")
_VALUATION_FIELDS = ("dv_ratio", "dv_ttm")
_MARKET_VALUE_FIELDS = ("total_mv", "float_mv")
_IDENTITY_COLUMNS = {"market", "code", "trade_date"}
_INDICATOR_TABLE = "stock_market_indicators_daily"
_PROJECTIONS: dict[StockFinanceKind, tuple[str, tuple[str, ...], type[StockFinanceItem]]] = {
    "money_flow": ("stock_money_flow_daily", _MONEY_FIELDS, StockMoneyFlowItem),
    "daily_basic": (_INDICATOR_TABLE, _BASIC_FIELDS, StockDailyBasicItem),
    "daily_valuation": (_INDICATOR_TABLE, _VALUATION_FIELDS, StockDailyValuationItem),
    "daily_market_value": (_INDICATOR_TABLE, _MARKET_VALUE_FIELDS, StockDailyMarketValueItem),
    "premarket": ("stock_price_band_daily", ("upper_limit", "lower_limit"), StockPremarketItem),
}

# The installed read certificate reads these relations as the API role. Query the
# catalog first so an older schema or limited grants cannot abort the fact query.
_PROOF_COLUMNS = {
    "stock_daily_financial_read_identity": {"trade_date", "read_identity_sha256"},
    "stock_daily_financial_review": {"trade_date", "fact_rehearsal_sha256", "quote_values_sha256"},
    "stock_daily_recovery_scope": {"trade_date", "fact_rehearsal_sha256"},
    "stock_daily_1d": _IDENTITY_COLUMNS | {
        "open", "high", "low", "close", "volume", "amount", "is_suspended", "is_st",
        "pre_close", "change", "pct_chg", "adj_factor",
    },
    "stock_money_flow_daily": _IDENTITY_COLUMNS | {"source", *_MONEY_FIELDS},
    _INDICATOR_TABLE: _IDENTITY_COLUMNS | {
        "source", *_BASIC_FIELDS, *_VALUATION_FIELDS, *_MARKET_VALUE_FIELDS,
    },
}

_AVAILABILITY_SQL = """
    select relation.relname::text as table_name,
           array(
               select attribute.attname::text
               from pg_catalog.pg_attribute attribute
               where attribute.attrelid = relation.oid
                 and attribute.attnum > 0 and not attribute.attisdropped
           ) as columns,
           case when %s then not exists (
               select from (values
                   ('stock_daily_financial_readable', 'pg_catalog.bool'::pg_catalog.regtype),
                   ('stock_daily_financial_read_identity_sha256',
                    'pg_catalog.text'::pg_catalog.regtype),
                   ('stock_daily_recovery_value_sha256', 'pg_catalog.text'::pg_catalog.regtype)
               ) required(function_name, return_type)
               where not exists (
                   select from pg_catalog.pg_proc p
                   join pg_catalog.pg_namespace n on n.oid = p.pronamespace
                   where n.nspname = 'audit' and p.proname = required.function_name
                     and p.pronargs = 1 and p.proargtypes[0] = 'pg_catalog.date'::pg_catalog.regtype
                     and p.prorettype = required.return_type
                     and p.prokind = 'f' and p.provolatile in ('s', 'i')
                     and pg_catalog.has_schema_privilege(n.oid, 'USAGE')
                     and pg_catalog.has_function_privilege(p.oid, 'EXECUTE')
               )
           ) else false end as proof_functions_available
    from pg_catalog.pg_class relation
    join pg_catalog.pg_namespace n on n.oid = relation.relnamespace
    where (n.nspname = 'fact' and relation.relname = %s
           or %s and relation.relname = any(%s)
                and n.nspname = case when relation.relname like 'stock_daily_financial_%%'
                                           or relation.relname = 'stock_daily_recovery_scope'
                                      then 'audit' else 'fact' end)
      and relation.relkind in ('r', 'p')
      and pg_catalog.has_schema_privilege(n.oid, 'USAGE')
      and pg_catalog.has_table_privilege(relation.oid, 'SELECT')
"""

_SCOPED_DATES_SQL = f"""
    f.trade_date between %s::date and %s::date
    and f.code ~ '^[0-9]{{6}}$'
    and {stock_market_condition('f')}
    and (cardinality(%s::text[]) = 0 or f.code = any(%s::text[]))
"""


def _premarket_query(columns: frozenset[str]) -> str:
    status = (
        "coalesce(f.price_band_status, 'price_limits')"
        if "price_band_status" in columns else "'price_limits'"
    )
    return f"""
        select f.code, to_char(f.trade_date, 'YYYY-MM-DD') as trade_date,
               f.upper_limit as limit_up, f.lower_limit as limit_down
        from fact.stock_price_band_daily f
        where {_SCOPED_DATES_SQL}
          and (({status} = 'price_limits'
                and 0 < f.lower_limit and f.lower_limit <= f.upper_limit
                and f.upper_limit < 'Infinity'::float8)
               or ({status} = 'no_price_limit' and f.upper_limit is null and f.lower_limit is null
                   and (to_jsonb(f) ->> 'source_evidence_sha256') ~ '^[0-9a-f]{{64}}$'))
        order by f.code, f.trade_date
    """


def _financial_query(
    table: str, fields: tuple[str, ...], columns: frozenset[str], readable: str
) -> str:
    projection = ",\n               ".join(
        f"case when abs(f.{field}) < 'Infinity'::float8 then f.{field} end as {field}"
        if field in columns else f"null::float8 as {field}"
        for field in fields
    )
    return f"""
        with scoped as materialized (
            select f.*
            from fact.{table} f
            where {_SCOPED_DATES_SQL}
              and (f.trade_date <> date '{FORMAL_FINANCE_DAY}'
                   or (f.market = 'SHSE' and left(f.code, 1) = '6' and left(f.code, 3) <> '689')
                   or (f.market = 'SZSE' and left(f.code, 1) in ('0', '3')))
        ), formal_finance_review as materialized (
            select {readable} as readable
            where exists (select from scoped where trade_date = date '{FORMAL_FINANCE_DAY}')
        )
        select f.code, to_char(f.trade_date, 'YYYY-MM-DD') as trade_date,
               {projection}
        from scoped f
        where f.trade_date <> date '{FORMAL_FINANCE_DAY}'
           or (select readable from formal_finance_review) is true
        order by f.code, f.trade_date
    """


def read_stock_finance(
    kind: StockFinanceKind, codes: list[str], start: str, end: str, *, view: str = "main"
) -> list[StockFinanceItem]:
    """Read the projection, withholding target-day finance without the live certificate."""
    first, last = date.fromisoformat(start), date.fromisoformat(end)
    if first > last:
        return []
    if kind == "money_flow" and view not in ("", "main"):
        return []
    requested = sorted({scoped_stock_code(code) for code in codes})
    table, fields, model = _PROJECTIONS[kind]
    may_read_formal_day = kind != "premarket" and first <= FORMAL_FINANCE_DAY <= last
    availability = query_dataframe(
        _AVAILABILITY_SQL, (may_read_formal_day, table, may_read_formal_day, list(_PROOF_COLUMNS)),
    )
    if availability.empty:
        return []
    columns_by_table = {
        row.table_name: frozenset(row.columns) for row in availability.itertuples(index=False)
    }
    columns = columns_by_table.get(table, frozenset())
    if not columns >= _IDENTITY_COLUMNS or not columns.intersection(fields):
        return []
    if kind == "premarket":
        if not set(fields) <= columns:
            return []
        statement = _premarket_query(columns)
    else:
        readable = "false"
        if (
            may_read_formal_day
            and bool(availability.iloc[0]["proof_functions_available"])
            and all(
                required <= columns_by_table.get(name, frozenset())
                for name, required in _PROOF_COLUMNS.items()
            )
        ):
            readable = f"audit.stock_daily_financial_readable(date '{FORMAL_FINANCE_DAY}')"
        statement = _financial_query(table, fields, columns, readable)
    frame = query_dataframe(statement, (first, last, requested, requested))
    records = frame.astype(object).where(pd.notna(frame), None).to_dict("records")
    if kind == "money_flow":
        return [StockMoneyFlowItem(**row, view="main") for row in records]
    return [model(**row) for row in records]
