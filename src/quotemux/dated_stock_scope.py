"""Dated ordinary-share identity for local financial facts and cache rows."""

from quotemux.stock_scope import stock_market_condition


_VENUE_ALIASES = {
    "SHSE": ("SHSE", "SH", "SSE", "XSHG"),
    "SZSE": ("SZSE", "SZ", "XSHE"),
    "BJSE": ("BJSE", "BSE", "BJ", "XBEI", "XBSE", "BEIJING", "北交所", "北京证券交易所"),
    "HKEX": ("HKEX", "HK", "HKSE", "SEHK", "XHKG", "香港", "港股", "港交所", "香港交易所"),
}
_ARCHIVED_OUTSIDE = {
    "SHSE": "(689|900)[0-9]{3}",
    "SZSE": "(200|201)[0-9]{3}",
    "BJSE": "(43|83|87|88|92)[0-9]{4}",
    "HKEX": "[0-9]{4,5}",
}
_MARKET_ALIASES_SQL = ", ".join(
    f"('{stored}', '{declared}')"
    for aliases in _VENUE_ALIASES.values()
    for stored in aliases
    for declared in aliases
)
_ARCHIVED_OUTSIDE_SQL = " or ".join(
    f"(record.market in ({', '.join(repr(alias) for alias in _VENUE_ALIASES[venue])}) "
    f"and record.code ~ '^{pattern}$')"
    for venue, pattern in _ARCHIVED_OUTSIDE.items()
)


def reviewed_stock_actions_sql(available: bool) -> str:
    """Validate any recovery receipts on candidate_stock_days before using their actions."""
    if not available:
        return """
            invalid_stock_review_actions as (select null::date as trade_date, null::text as code where false),
            reviewed_stock_actions as (
                select null::date as trade_date, null::text as market, null::text as code, null::text as action
                where false
            )
        """
    return f"""
        stock_review_arrays as materialized (
            select scope.trade_date, records.kind, records.entries
            from audit.stock_daily_recovery_scope scope
            join (select distinct trade_date from candidate_stock_days) days using (trade_date)
            cross join lateral (values ('active',scope.baseline_active), ('halted',scope.baseline_halted),
                                       ('priced',scope.expected_priced), ('action',scope.reviewed_changes),
                                       ('provisional',scope.provisional_keys)) records(kind,entries)
        ), stock_review_records as materialized (
            select entry.identity, roster.trade_date, roster.kind,
                   entry.identity->>'market' as market, entry.identity->>'code' as code
            from stock_review_arrays roster
            cross join lateral jsonb_array_elements(case when jsonb_typeof(roster.entries)='array'
                                                        then roster.entries else '[]'::jsonb end) entry(identity)
        ), stock_review_identities as materialized (
            select record.*,
                   ({stock_market_condition('record')}) is true as ordinary,
                   ({_ARCHIVED_OUTSIDE_SQL}) is true as archived_outside,
                   (jsonb_typeof(record.identity->'market')='string'
                    and jsonb_typeof(record.identity->'code')='string'
                    and not exists (
                        select from (values ('exchange'),('stock_market'),('ts_code')) fields(name)
                        where coalesce(record.identity->>fields.name,'') <> '' and (
                            jsonb_typeof(record.identity->fields.name) <> 'string'
                            or not (
                                (fields.name='ts_code' and upper(btrim(record.identity->>fields.name))=record.code)
                                or exists (
                                    select from (values {_MARKET_ALIASES_SQL}) aliases(stored,declared)
                                    where aliases.stored=record.market and (
                                        (fields.name<>'ts_code' and upper(btrim(record.identity->>fields.name))=aliases.declared)
                                        or (fields.name='ts_code'
                                            and upper(btrim(record.identity->>fields.name)) in (
                                                aliases.declared||'.'||record.code,record.code||'.'||aliases.declared
                                            ))
                                    )
                                )
                            )
                        )
                    )) is true as aliases_valid
            from stock_review_records record
        ), stock_review_keys as materialized (
            select trade_date,market,code,
                   count(*) filter (where kind='active') as active,
                   count(*) filter (where kind='halted') as halted,
                   count(*) filter (where kind='priced') as priced,
                   count(*) filter (where kind='provisional') as provisional,
                   count(*) filter (where kind='action') as actions,
                   max(identity->>'action') filter (where kind='action') as action,
                   max(identity->>'effective_date') filter (where kind='action') as effective_date
            from stock_review_identities
            where ordinary and aliases_valid
            group by trade_date,market,code
        ), invalid_stock_review_days as materialized (
            select trade_date from stock_review_arrays where jsonb_typeof(entries) is distinct from 'array'
            union
            select trade_date from stock_review_identities where not aliases_valid or not (ordinary or archived_outside)
            union
            select trade_date from stock_review_keys
            where greatest(active,halted,priced,provisional,actions)>1
               or halted>active
               or (actions=1 and (
                    case when effective_date ~ '^[0-9]{{4}}-[0-9]{{2}}-[0-9]{{2}}$'
                               and pg_catalog.pg_input_is_valid(effective_date,'date')
                         then effective_date::date <= trade_date else false end
                    and ((action='listed' and active=0) or (action='delisted' and active=1 and halted=0))
               ) is not true)
               or (provisional=1 and action is distinct from 'listed')
               or ((priced=1) <> ((active=1 or coalesce(action,'')='listed')
                                  and halted=0 and coalesce(action,'')<>'delisted'))
        ), reviewed_stock_actions as materialized (
            select key.trade_date,key.market,key.code,key.action
            from stock_review_keys key where key.actions=1 and not exists (
                select from invalid_stock_review_days conflict where conflict.trade_date=key.trade_date
            )
        ), invalid_stock_review_actions as materialized (
            select record.trade_date, record.code
            from stock_review_records record join invalid_stock_review_days using (trade_date)
            where record.kind='action'
            union
            select trade_date, null::text from stock_review_arrays
            where kind='action' and jsonb_typeof(entries) is distinct from 'array'
        )
    """


def dated_stock_day_condition(alias: str) -> str:
    """Require a unique market identity effective on the candidate trade day."""
    day = f"{alias}.trade_date"
    return f"""
        (
            select count(*)=1 and bool_and(calendar.is_open is true)
            from ref.trade_calendar calendar
            where calendar.exchange='SHSE' and calendar.trade_date={day}
        )
        and not exists (
            select from invalid_stock_review_actions conflict
            where conflict.trade_date={day} and (conflict.code={alias}.code or conflict.code is null)
        )
        and not exists (
            select from reviewed_stock_actions review
            where (review.trade_date,review.market,review.code)=({day},{alias}.market,{alias}.code)
              and review.action='delisted'
        )
        and (
            select count(*) filter (where identity.market={alias}.market)<=1
              and not coalesce(bool_or(
                  identity.market is distinct from {alias}.market
                  and (identity.listed_date is null or identity.listed_date<={day})
                  and (identity.delisted_date is null or identity.delisted_date>{day})
              ),false)
              and not coalesce(bool_or(identity.market={alias}.market and identity.delisted_date<={day}),false)
              and (coalesce(bool_or(identity.market={alias}.market
                                    and identity.identity_status='authoritative'
                                    and pg_catalog.isfinite(identity.listed_date) and identity.listed_date<={day}),false)
                   or exists (
                       select from reviewed_stock_actions review
                       where (review.trade_date,review.market,review.code)=({day},{alias}.market,{alias}.code)
                         and review.action='listed'
                   ))
            from ref.stock identity
            where identity.code={alias}.code
        )
    """
