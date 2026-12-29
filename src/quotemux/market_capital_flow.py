"""The verified Shanghai and Shenzhen market capital-flow observation contract."""

from __future__ import annotations

from collections.abc import Mapping
from datetime import date, datetime
from math import isfinite
from zoneinfo import ZoneInfo

from platform_models import MarketCapitalFlowItem
from quotemux.infra.db.client import query_dataframe
from quotemux.stock_scope import STOCK_FINANCIAL_MARKET_SCOPE


MARKET_CAPITAL_FLOW_CAPABILITY = "markets.indicators.main_capital_flow"
MARKET_CAPITAL_FLOW_NET_TAG = f"{MARKET_CAPITAL_FLOW_CAPABILITY}:shsz_native_net_cny_v1"
MARKET_CAPITAL_FLOW_GROSS_TAG = f"{MARKET_CAPITAL_FLOW_CAPABILITY}:shsz_same_source_gross_cny_v1"
MARKET_CAPITAL_FLOW_SCOPE = f"market_scope={STOCK_FINANCIAL_MARKET_SCOPE}|measure=native_net_cny_v2"


class NativeMarketCapitalFlow(MarketCapitalFlowItem):
    source_instance_id: str


def market_capital_flow_today() -> date:
    return datetime.now(ZoneInfo("Asia/Shanghai")).date()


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
    if not all(isinstance(value, str) for value in (trade_date, start_date, end_date)):
        raise ValueError("市场主力资金流日期须为字符串")
    if trade_date:
        day = market_capital_flow_day(trade_date)
        if any(value and market_capital_flow_day(value) != day for value in (start_date, end_date)):
            raise ValueError("市场主力资金流日期冲突")
        return day, day
    if not start_date and not end_date:
        return "", ""
    start = market_capital_flow_day(start_date or end_date)
    end = market_capital_flow_day(end_date or start_date)
    if start > end:
        raise ValueError("市场主力资金流起始日不得晚于结束日")
    return start, end


def market_capital_flow_identity(request: Mapping[str, object], today: date | None = None) -> dict[str, str]:
    if request.keys() - {"trade_date", "start_date", "end_date", "market_scope"}:
        raise ValueError("市场主力资金流含不支持的请求字段")
    if request.get("market_scope", STOCK_FINANCIAL_MARKET_SCOPE) != STOCK_FINANCIAL_MARKET_SCOPE:
        raise ValueError("市场主力资金流仅支持沪深范围")
    start, end = market_capital_flow_window(*(request.get(key, "") for key in ("trade_date", "start_date", "end_date")))
    if not start:
        start = end = (today or market_capital_flow_today()).isoformat()
    return {"start_date": start, "end_date": end, "market_scope": STOCK_FINANCIAL_MARKET_SCOPE}


def market_capital_flow_closed_days(start: str, end: str) -> set[str]:
    """Only jointly observed closures remove an obligation from the requested interval."""
    end = min(end, market_capital_flow_today().isoformat())
    if start > end:
        return set()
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
    return {day for day in frame["trade_date"] if start <= day <= end} if not frame.empty else set()


def market_capital_flow_observation(value: object) -> MarketCapitalFlowItem | None:
    raw = dict(value) if isinstance(value, MarketCapitalFlowItem) else value
    if not isinstance(raw, Mapping) or raw.get("market") != "all":
        return None
    if raw.keys() - MarketCapitalFlowItem.model_fields.keys() - {"market_scope", "exchange", "stock_market"}:
        return None
    for field in ("market_scope", "exchange", "stock_market"):
        if field in raw and raw[field] not in (STOCK_FINANCIAL_MARKET_SCOPE, "SHSZ", "SSE,SZSE", "沪深", "沪深两市"):
            return None
    try:
        for field in ("net_inflow", "main_inflow", "main_outflow"):
            amount = raw.get(field)
            if amount is None and field != "net_inflow":
                continue
            if type(amount) not in (int, float) or not isfinite(amount) or (field != "net_inflow" and amount < 0):
                return None
        day = market_capital_flow_day(raw.get("trade_date"))
        return MarketCapitalFlowItem(
            trade_date=day, market="all", net_inflow=raw["net_inflow"],
            main_inflow=raw.get("main_inflow"), main_outflow=raw.get("main_outflow"),
        )
    except (ValueError, OverflowError):
        return None


def market_capital_flow_rows(
    values: object, start: str, end: str, closed: set[str], *, include_gross: bool = True,
) -> dict[str, MarketCapitalFlowItem]:
    """Keep a conflicting day out of the result even if a third row repeats it."""
    if not isinstance(values, (list, tuple)):
        return {}
    days: dict[str, MarketCapitalFlowItem] = {}
    conflicts: set[str] = set()
    for raw in values:
        item = market_capital_flow_observation(raw)
        if item is None or not start <= item.trade_date <= end or item.trade_date in closed:
            continue
        if not include_gross:
            item = item.model_copy(update={"main_inflow": None, "main_outflow": None})
        if days.setdefault(item.trade_date, item) != item:
            conflicts.add(item.trade_date)
    return {day: item for day, item in days.items() if day not in conflicts}
