"""The verified Shanghai and Shenzhen market capital-flow observation contract."""

from __future__ import annotations

from collections.abc import Mapping
from datetime import date
from math import isfinite

from platform_models import MarketCapitalFlowItem
from quotemux.infra.db.client import query_dataframe
from quotemux.stock_scope import STOCK_FINANCIAL_MARKET_SCOPE


MARKET_CAPITAL_FLOW_CAPABILITY = "markets.indicators.main_capital_flow"
MARKET_CAPITAL_FLOW_HANDLER = "get_market_capital_flow"
MARKET_CAPITAL_FLOW_SCOPE = f"market_scope={STOCK_FINANCIAL_MARKET_SCOPE}|provider=akshare|measure=native_net_v1"
AKSHARE_MARKET_CAPITAL_FLOW_TARGET = "quotemux_packages.akshare.source:get_market_capital_flow"
AKSHARE_MARKET_CAPITAL_FLOW_ENDPOINT = "https://data.eastmoney.com/zjlx/dpzjlx.html"


class NativeMarketCapitalFlow(MarketCapitalFlowItem):
    source_package: str


def market_capital_flow_day(value: object) -> str:
    if not isinstance(value, str):
        raise ValueError("市场主力资金流需要有效交易日")
    text = value.strip()
    try:
        normalized = date.fromisoformat(text).isoformat()
    except ValueError as exc:
        raise ValueError("市场主力资金流需要有效交易日") from exc
    if text not in {normalized, normalized.replace("-", "")}:
        raise ValueError("市场主力资金流需要有效交易日")
    return normalized


def market_capital_flow_window(trade_date: str, start_date: str, end_date: str) -> tuple[str, str]:
    if trade_date:
        day = market_capital_flow_day(trade_date)
        return day, day
    if not start_date and not end_date:
        return "", ""
    start = market_capital_flow_day(start_date or end_date)
    end = market_capital_flow_day(end_date or start_date)
    if start > end:
        raise ValueError("市场主力资金流起始日不得晚于结束日")
    return start, end


def market_capital_flow_closed_days(start: str, end: str) -> set[str]:
    """Only jointly observed closures remove an obligation from the requested interval."""
    frame = query_dataframe(
        """
        select trade_date::text as trade_date
        from ref.trade_calendar
        where exchange in ('SHSE', 'SZSE') and trade_date between %s and %s
        group by trade_date
        having count(*) = 2 and count(distinct exchange) = 2 and bool_and(is_open is false)
        """,
        (start, end),
    )
    return set(frame["trade_date"]) if not frame.empty else set()


def market_capital_flow_observation(value: object, source_package: str = "") -> MarketCapitalFlowItem | None:
    raw = vars(value) if isinstance(value, MarketCapitalFlowItem) else value
    if not isinstance(raw, Mapping) or raw.get("market") != "all":
        return None
    if source_package and raw.get("source_package", source_package) != source_package:
        return None
    expected_scopes = {"", "ALL", "SHSZ", "SHSE,SZSE", "SSE,SZSE", "沪深", "沪深两市"}
    for field in ("market_scope", "exchange", "stock_market"):
        venue = raw.get(field)
        if venue is not None and (not isinstance(venue, str) or venue.strip().upper() not in expected_scopes):
            return None
    net = raw.get("net_inflow")
    try:
        if type(net) not in {int, float} or not isfinite(net):
            return None
        day = market_capital_flow_day(raw.get("trade_date"))
    except (ValueError, OverflowError):
        return None
    return MarketCapitalFlowItem(trade_date=day, market="all", net_inflow=net)
