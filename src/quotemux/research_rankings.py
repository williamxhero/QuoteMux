from __future__ import annotations

from calendar import monthrange
from collections.abc import Mapping, Sequence
from datetime import date, datetime
from math import isfinite

from platform_models import RankingBrokerPickItem, RankingResearchReportItem
from quotemux.stock_scope import STOCK_FINANCIAL_MARKET_SCOPE, scoped_stock_item_code


RESEARCH_REPORTS_CAPABILITY = "rankings.research.reports"
BROKER_PICKS_CAPABILITY = "rankings.research.broker_monthly_picks"
RANKING_KEYS = {
    RESEARCH_REPORTS_CAPABILITY: ("trade_date", "code", "institution", "title"),
    BROKER_PICKS_CAPABILITY: ("trade_month", "code", "institution"),
}
RANKING_CAPABILITIES = frozenset(RANKING_KEYS)
RANKING_SAMPLE_SCOPE = f"market_scope={STOCK_FINANCIAL_MARKET_SCOPE}|research_ranking_sample=v2"
RANKING_CAPTURE_LIMIT = 10000
REPORT_LOOKBACK_DAYS = 365


def _report_day(value: object) -> date:
    if isinstance(value, str):
        text = value.strip()
        day = date.fromisoformat(text)
        iso = day.isoformat()
        if text in {iso, iso.replace("-", "")}:
            return day
    raise ValueError("研报排行需要有效日期")


def _broker_month(value: object) -> str:
    if isinstance(value, str):
        text = value.strip()
        compact = text.replace("-", "")
        if len(compact) == 6 and compact.isascii() and compact.isdecimal():
            day = date(int(compact[:4]), int(compact[4:]), 1)
            if text in {compact, day.isoformat()[:7]}:
                return compact
    raise ValueError("券商月度金股需要有效月份")


def ranking_request_identity(capability_id: str, request: Mapping[str, object], today: date | None = None) -> dict[str, object]:
    if capability_id not in RANKING_KEYS:
        raise ValueError("unknown ranking capability")
    selectors = {"trade_month"} if capability_id == BROKER_PICKS_CAPABILITY else {"trade_date", "start_date", "end_date"}
    if request.keys() - selectors - {"market_scope", "limit"}:
        raise ValueError("unsupported ranking request fields")
    if request.get("market_scope", STOCK_FINANCIAL_MARKET_SCOPE) != STOCK_FINANCIAL_MARKET_SCOPE:
        raise ValueError("invalid ranking market scope")
    limit = request.get("limit", RANKING_CAPTURE_LIMIT)
    if type(limit) is not int or limit < 1:
        raise ValueError("limit 必须大于 0")
    common = {"market_scope": STOCK_FINANCIAL_MARKET_SCOPE, "limit": limit}
    if capability_id == BROKER_PICKS_CAPABILITY:
        month = request.get("trade_month", "")
        if month == "":
            month = (today or date.today()).isoformat()[:7]
        return {**common, "trade_month": _broker_month(month)}
    point = request.get("trade_date", "")
    start = request.get("start_date", "")
    end = request.get("end_date", "")
    if point != "":
        first = last = _report_day(point)
        if any(value != "" and _report_day(value) != first for value in (start, end)):
            raise ValueError("conflicting report dates")
    elif start == end == "":
        first = last = today or date.today()
    else:
        first = _report_day(start if start != "" else end)
        last = _report_day(end if end != "" else start)
    if first > last:
        raise ValueError("研报排行起始日不得晚于结束日")
    return {**common, "start_date": first.isoformat(), "end_date": last.isoformat()}


def ranking_request_bounds(identity: Mapping[str, object]) -> tuple[datetime, datetime]:
    if "trade_month" in identity:
        start = datetime.strptime(str(identity["trade_month"]), "%Y%m")
        return start, start.replace(day=monthrange(start.year, start.month)[1])
    return datetime.fromisoformat(str(identity["start_date"])), datetime.fromisoformat(str(identity["end_date"]))


def ranking_item_key(capability_id: str, payload: Mapping[str, object]) -> tuple[object, ...]:
    return tuple(payload[field] for field in RANKING_KEYS[capability_id])


def ranking_sample_payloads(
    capability_id: str, identity: Mapping[str, object], items: Sequence[object],
) -> tuple[dict[str, object], ...]:
    if len(items) > int(identity["limit"]):
        return ()
    monthly = capability_id == BROKER_PICKS_CAPABILITY
    model = RankingBrokerPickItem if monthly else RankingResearchReportItem
    fields = model.model_fields.keys() | {"exchange", "stock_market", "market", "ts_code"}
    keys: dict[tuple[object, ...], dict[str, object]] = {}
    for item in items:
        raw = dict(item) if isinstance(item, model) else item
        if not isinstance(raw, Mapping) or raw.keys() - fields:
            return ()
        try:
            code = scoped_stock_item_code(raw)
            if monthly:
                month = _broker_month(raw.get("trade_month"))
                if month != identity["trade_month"]:
                    return ()
                payload = model.model_validate({**raw, "trade_month": month, "code": code}, strict=True).model_dump()
            else:
                day = _report_day(raw.get("trade_date")).isoformat()
                if not str(identity["start_date"]) <= day <= str(identity["end_date"]):
                    return ()
                validated = model.model_validate({**raw, "trade_date": day, "code": code}, strict=True)
                if validated.target_price is not None and not isfinite(validated.target_price):
                    return ()
                payload = validated.model_dump()
        except (ValueError, OverflowError):
            return ()
        key = ranking_item_key(capability_id, payload)
        if key in keys and keys[key] != payload:
            return ()
        keys[key] = payload
    if monthly:
        return tuple(sorted(keys.values(), key=lambda row: (row["trade_month"], row["rank"] or 0, row["code"], row["institution"])))
    return tuple(keys[key] for key in sorted(keys))
