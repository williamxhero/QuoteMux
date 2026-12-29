"""Shared stock quote scope. Keep imports light for the public reader."""

from __future__ import annotations

from collections.abc import Mapping
from datetime import date, datetime, time, timedelta
from math import isfinite
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from platform_models import StockQuoteItem


_SH = {"SH", "SHSE", "SSE", "XSHG"}
_SZ = {"SZ", "SZSE", "XSHE"}
# Shanghai 689xxx depositary receipts are outside the ordinary A-share universe.
_SH_A_SHARE_PREFIXES = ("600", "601", "603", "605", "688")
_SZ_A_SHARE_PREFIXES = ("000", "001", "002", "003", "300", "301", "302")
_MISSING_IDENTITY = {"", "NAN", "<NA>"}
STOCK_FINANCIAL_MARKET_SCOPE = "SHSE,SZSE"
BLOCK_TRADES_CAPABILITY = "markets.events.block_trades"
DRAGON_TIGER_CAPABILITY = "markets.participants.dragon_tiger"
DRAGON_TIGER_INSTITUTIONS_CAPABILITY = "markets.participants.dragon_tiger.institutions"
HOT_MONEY_DETAILS_CAPABILITY = "markets.participants.hot_money.details"
HOT_MONEY_SAMPLE_SCOPE = "requested_provider_sample_v1"
HOT_MONEY_SAMPLE_PROBE_LIMIT = 10_001
OPEN_AUCTIONS_CAPABILITY = "markets.trading.open_auctions"
OPEN_AUCTION_SAMPLE_SCOPE = "dragon_tiger_first200_observed_v1"
OPEN_AUCTION_SAMPLE_HANDLER = "get_market_open_auction_sample"
OPEN_AUCTION_SAMPLE_ROSTER_LIMIT = 200
SCOPED_MARKET_EVENT_KEYS = {
    BLOCK_TRADES_CAPABILITY: ("trade_date", "code", "buyer", "seller", "price", "volume", "amount"),
    DRAGON_TIGER_CAPABILITY: ("trade_date", "code", "reason"),
    DRAGON_TIGER_INSTITUTIONS_CAPABILITY: ("trade_date", "code", "institution_count"),
    HOT_MONEY_DETAILS_CAPABILITY: ("trade_date", "name", "code"),
    OPEN_AUCTIONS_CAPABILITY: ("code", "trade_date", "auction_time", "session"),
}
MARKET_EVENT_CACHE_SCOPE = f"market_scope={STOCK_FINANCIAL_MARKET_SCOPE}"
CONCEPT_VALUE_MARKET_SCOPE = "SHSE,SZSE/derived_core-a-share-daily-v2"
SINGLE_STOCK_HOLDINGS_CAPABILITIES = frozenset({
    "stocks.ownership.ccass_holdings",
    "stocks.ownership.ccass_holding_details",
    "stocks.ownership.hk_connect_holdings",
})
AH_COMPARISONS_CAPABILITY = "stocks.indicators.ah_comparisons"
AH_COMPARISONS_PAUSED = "A/H 股比较已暂停更新和查询"
STOCK_FINANCIAL_SCOPED_COVERAGE = frozenset({
    *SCOPED_MARKET_EVENT_KEYS,
    "stocks.catalog.archive",
    "stocks.indicators.risk_flags",
    "stocks.corporate_actions.dividends",
    "stocks.corporate_actions.rights_issues",
})


def scoped_stock_code(value: object, market: object = "") -> str:
    """Validate an ordinary A-share code and its original venue."""
    text = str(value).strip().upper()
    code, dot, exchange = text.partition(".")
    if dot and code in _SH | _SZ:
        code, exchange = exchange, code
    if len(code) != 6 or not code.isascii() or not code.isdigit() or code == "000000":
        raise ValueError(f"invalid stock code: {value}")
    if code.startswith(_SH_A_SHARE_PREFIXES):
        allowed = _SH
    elif code.startswith(_SZ_A_SHARE_PREFIXES):
        allowed = _SZ
    else:
        raise ValueError(f"invalid stock code: {value}")
    # Older frames can omit the exchange, including on individual rows.
    market_name = str(market).strip().upper() if market is not None else ""
    if (dot and exchange not in allowed) or (market_name not in _MISSING_IDENTITY and market_name not in allowed):
        raise ValueError(f"invalid stock code: {value} market={market}")
    return code


def stock_in_scope(value: object, market: object = "") -> bool:
    try:
        scoped_stock_code(value, market)
    except ValueError:
        return False
    return True


# Some catalog records use "market" for listing board, while "exchange"
# carries the venue. Do not mistake a listing board for an exchange tag.
_A_SHARE_LISTING_BOARDS = {"MAIN", "主板", "科创板", "创业板", "中小板", "STAR", "CHINEXT", "SME", "A股"}


def catalog_stock_code(item: object) -> str:
    """Return the canonical A-share code only after checking original identities."""
    try:
        code = scoped_stock_code(getattr(item, "code", ""), getattr(item, "exchange", ""))
    except ValueError:
        return ""
    for field in ("market", "listing_board"):
        label = str(getattr(item, field, "") or "").strip().upper()
        if label in {"STAR_MARKET", "STAR", "科创板", "2"}:
            if not code.startswith("688"):
                return ""
        elif label in {"CHI_NEXT", "CHINEXT", "创业板"}:
            if not code.startswith(("300", "301", "302")):
                return ""
        elif label in {"MAIN", "MAIN_BOARD", "主板", "1"}:
            if code.startswith(("688", "300", "301", "302")) or (label == "1" and not code.startswith("6")):
                return ""
        elif label in {"SME", "中小板"}:
            if not code.startswith("002"):
                return ""
        elif label != "A股" and not stock_in_scope(code, label):
            return ""
    return code


def scoped_stock_item_code(item: object) -> str:
    """Read a row's original identities before model or provider normalization."""
    def field(name: str) -> object:
        return item.get(name, "") if isinstance(item, Mapping) else getattr(item, name, "")

    raw_code = field("code")
    code = scoped_stock_code(raw_code, field("exchange"))
    scoped_stock_code(code, field("stock_market"))
    market = field("market")
    if str(market).strip().upper() not in _A_SHARE_LISTING_BOARDS:
        scoped_stock_code(code, market)
    ts_code = field("ts_code")
    if ts_code is not None and str(ts_code).strip().upper() not in _MISSING_IDENTITY:
        if scoped_stock_code(ts_code) != code:
            raise ValueError(f"conflicting stock identities: {raw_code}, {ts_code}")
    return code


def invalid_daily_volume(item: StockQuoteItem) -> bool:
    """A positive turnover on a trading day requires whole shares in bigint range."""
    if item.freq != "1d" or item.is_suspended or item.amount is None or not item.amount > 0:
        return False
    volume = item.volume
    return not (
        type(volume) in (int, float)
        and 0 < volume < 2**63
        and int(volume) == volume
    )


def stock_event_in_scope(item: object, requested_code: str = "") -> bool:
    try:
        code = scoped_stock_item_code(item)
    except ValueError:
        return False
    return not requested_code or code == requested_code


def open_auction_codes(value: object) -> tuple[str, ...]:
    """Validate an entire explicit request before erasing any exchange suffix."""
    if isinstance(value, str):
        members = value.split(",") if value.strip() else ()
    elif isinstance(value, (list, tuple)):
        members = value
    else:
        raise ValueError("开盘竞价股票代码列表无效")
    if not all(isinstance(code, str) and code.strip() for code in members):
        raise ValueError("开盘竞价股票代码列表含空项")
    return tuple(sorted({scoped_stock_code(code) for code in members}))


def open_auction_trade_date(value: object) -> str:
    if not isinstance(value, str):
        raise ValueError("开盘竞价需要有效交易日")
    text = value.strip()
    day = date.fromisoformat(text).isoformat()
    if text not in {day, day.replace("-", "")}:
        raise ValueError("开盘竞价需要有效交易日")
    return day


def open_auction_row_in_scope(payload: dict[str, object], day: str, code: str = "") -> bool:
    try:
        return (
            payload.get("session") == "open"
            and _open_auction_time_in_scope(payload.get("auction_time"), day)
            and open_auction_trade_date(payload.get("trade_date")) == day
            and stock_event_in_scope(payload, code)
            and all(value is None or (type(value) in {int, float} and isfinite(value))
                    for value in (payload.get("price"), payload.get("volume"), payload.get("amount")))
        )
    except (ValueError, OverflowError):
        return False


def _open_auction_time_in_scope(value: object, day: str) -> bool:
    if not isinstance(value, str):
        return False
    if not value:
        return True
    if " " in value or "T" in value:
        stamp = datetime.fromisoformat(value)
        return stamp.tzinfo is None and stamp.date().isoformat() == day
    return time.fromisoformat(value).tzinfo is None


def hot_money_sample_dates(trade_date: str, start_date: str, end_date: str) -> tuple[date, date]:
    end = date.fromisoformat(trade_date or end_date or start_date or date.today().isoformat())
    first_day = trade_date or start_date or end_date
    start = date.fromisoformat(first_day) if first_day else end - timedelta(days=30)
    if start > end:
        raise ValueError("游资明细查询需要有效日期区间")
    return start, end


def hot_money_sample_name(value: object) -> str:
    if not isinstance(value, str) or "\x00" in value:
        raise ValueError("游资明细名称必须是有效文本")
    return value


def hot_money_name_matches(candidate: object, requested_name: str) -> bool:
    return isinstance(candidate, str) and requested_name in candidate


def stock_market_condition(
    alias: str, *, allow_blank_market: bool = False, market_column: str = "market", code_column: str = "code"
) -> str:
    """Canonical cached A-share identities. Alias is a fixed SQL identifier."""
    sh = "in ('SHSE', '')" if allow_blank_market else "= 'SHSE'"
    sz = "in ('SZSE', '')" if allow_blank_market else "= 'SZSE'"
    market = f"{alias}.{market_column}"
    code = f"{alias}.{code_column}"
    sh_prefixes = "|".join(_SH_A_SHARE_PREFIXES)
    sz_prefixes = "|".join(_SZ_A_SHARE_PREFIXES)
    return f"""
        ({code} <> '000000' and (
            ({market} {sh} and {code} ~ '^({sh_prefixes})[0-9]{{3}}$')
            or ({market} {sz} and {code} ~ '^({sz_prefixes})[0-9]{{3}}$')
        ))
    """


def concept_membership_market_condition(alias: str) -> str:
    return stock_market_condition(alias, market_column="stock_market", code_column="stock_code")


def dated_bar_stock_condition(alias: str, day_sql: str) -> str:
    """Match a canonical A share with one authoritative identity active on the bar date."""
    return f"""
        {stock_market_condition(alias)}
        and not pg_catalog.row_security_active('ref.stock'::regclass)
        and (
            select count(*) = 1 and bool_and(
                identity.identity_status = 'authoritative'
                and pg_catalog.isfinite(identity.listed_date)
                and identity.listed_date <= ({day_sql})
                and (identity.delisted_date is null
                     or (pg_catalog.isfinite(identity.delisted_date) and identity.delisted_date > ({day_sql})))
            )
            from ref.stock identity
            where identity.market = {alias}.market and identity.code = {alias}.code
        )
        and not exists (
            select 1 from ref.stock competing
            where competing.code = {alias}.code and competing.market in ('SHSE', 'SZSE')
              and competing.market <> {alias}.market
              and (competing.listed_date is null or competing.listed_date <= ({day_sql}))
              and (competing.delisted_date is null or competing.delisted_date > ({day_sql}))
        )
    """


def dated_concept_stock_condition(alias: str, day: str, *, exclude_bse_competitors: bool = False) -> str:
    competitor_scope = ""
    if exclude_bse_competitors:
        competitor_scope = """
              and upper(btrim(competing.market)) not in
                  ('BJ', 'BSE', 'BJSE', 'XBEI', 'XBSE', 'BEIJING', '北交所', '北京证券交易所')
        """
    return f"""
        {stock_market_condition(alias)}
        and {alias}.identity_status = 'authoritative'
        and {alias}.listed_date <= {day}
        and ({alias}.delisted_date is null or {alias}.delisted_date >= {day})
        and not exists (
            select 1 from ref.stock competing
            where competing.code = {alias}.code and competing.market <> {alias}.market
              {competitor_scope}
              and (competing.listed_date is null or competing.listed_date <= {day})
              and (competing.delisted_date is null or competing.delisted_date >= {day})
        )
    """


def daily_trade_evidence(alias: str, *, suspended: bool = True) -> str:
    fields = ("open", "high", "low", "volume", "amount")
    evidence = [f"coalesce({alias}.{field}, 0) <> 0" for field in fields]
    if suspended:
        evidence.append(f"{alias}.is_suspended is true")
    return "(" + " or ".join(evidence) + ")"


def daily_observation(alias: str, columns: set[str]) -> str:
    # Match is_empty_stock_daily before calculating any missing previous close.
    evidence = daily_trade_evidence(alias, suspended="is_suspended" in columns)
    close = f"coalesce({alias}.close, 0) <> 0"
    if "pre_close" in columns:
        close += f" and ({alias}.close > 0 and {alias}.close = {alias}.pre_close) is not true"
    return f"({evidence} or ({close}))"


def valid_stock_minute(alias: str) -> str:
    """End-labeled exchange minutes only, including exact subsecond checks."""
    return f"""(
        extract(second from {alias}.bar_time) = 0
        and ({alias}.bar_time::time between time '09:31' and time '11:30'
             or {alias}.bar_time::time between time '13:01' and time '15:00')
        and {alias}.low > 0 and {alias}.high < 'Infinity'::float8
        and {alias}.open between {alias}.low and {alias}.high
        and {alias}.close between {alias}.low and {alias}.high
        and {alias}.volume >= 0 and {alias}.volume < 'Infinity'::float8
        and {alias}.amount >= 0 and {alias}.amount < 'Infinity'::float8
    )"""


def stock_daily_observed(alias: str) -> str:
    """Canonical fact.stock_daily_1d observation, including explicit suspensions."""
    return daily_observation(alias, {"is_suspended", "pre_close"})


def intraday_daily_eligible(alias: str) -> str:
    """Only observed, non-suspended stock days can require a minute repair."""
    return f"""(
        {stock_market_condition(alias)}
        and {stock_daily_observed(alias)}
        and not coalesce({alias}.is_suspended, false)
        and not exists (
            select 1 from fact.stock_suspension_history suspension
            where suspension.market = {alias}.market and suspension.code = {alias}.code
              and suspension.status = 'suspended'
              and {alias}.volume = 0 and {alias}.amount = 0
              and {alias}.trade_date between suspension.suspend_start_date and suspension.suspend_end_date
        )
    )"""


def previous_close_fallback(alias: str, value: str) -> str:
    # Never turn a close-only observation into a placeholder on its next read.
    return (f"case when {alias}.close > 0 and {alias}.close = {value} "
            f"and not {daily_trade_evidence(alias)} then null else {value} end")
