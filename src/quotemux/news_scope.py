"""Stock bindings and exact query identity for the local unified news view."""

from __future__ import annotations

from collections.abc import Mapping
from datetime import date
from hashlib import sha256
import json

from quotemux.index_scope import is_bse_market
from quotemux.stock_scope import scoped_stock_code


NEWS_CAPABILITY = "markets.events.news"
NEWS_FACT_SOURCE = "fact.news_event_agent_view"
NEWS_NATIVE_SOURCE = "akshare"
NEWS_PROVIDER_SCOPE_TAG = f"{NEWS_CAPABILITY}:shsz_stock_binding_v1"
NEWS_CACHE_SCOPE = "news_stock_bindings_shsz_v1"
_HK_VENUES = {"HK", "HKEX", "SEHK", "XHKG", "港股", "香港交易所", "香港聯合交易所", "香港联合交易所"}
_VENUES = {
    "SHSE": {"SH", "SHSE", "SSE", "XSHG", "沪市", "上交所", "上海证券交易所"},
    "SZSE": {"SZ", "SZSE", "XSHE", "深市", "深交所", "深圳证券交易所"},
    "HK": _HK_VENUES,
}
_NEWS_DEFAULTS = {
    "trade_date": "",
    "announcement_date": "",
    "crawl_date": "",
    "stock_code": "",
    "event_type": "",
    "min_importance_score": None,
    "sort_by": "announcement_time",
    "limit": 200,
    "offset": 0,
    "include_sources": False,
    "include_content_text": False,
}


def _news_day(value: object) -> str:
    if value == "":
        return ""
    if isinstance(value, str):
        try:
            day = date.fromisoformat(value).isoformat()
        except ValueError:
            pass
        else:
            if value in {day, day.replace("-", "")}:
                return day
    raise ValueError("新闻日期必须是有效的 YYYY-MM-DD 或 YYYYMMDD 日期")


def news_stock_code(value: object, venue: str = "") -> str:
    """Keep a qualified Hong Kong code distinct from a mainland code."""
    if not isinstance(value, str):
        raise ValueError("新闻股票代码必须是单个字符串")
    text = value.strip().upper()
    left, dot, right = text.partition(".")
    qualified_hk = bool(dot) and (left in _HK_VENUES or right in _HK_VENUES)
    if qualified_hk or (not dot and venue == "HK"):
        code = right if dot and left in _HK_VENUES else left
        if venue not in {"", "HK"} or not 1 <= len(code) <= 5 or not code.isascii() or not code.isdigit():
            raise ValueError(f"无效港股代码: {value}")
        return f"{code.zfill(5)}.HK"
    return scoped_stock_code(text, venue)


def news_request_identity(request: Mapping[str, object]) -> dict[str, object]:
    unknown = request.keys() - _NEWS_DEFAULTS.keys()
    if unknown:
        raise ValueError(f"新闻请求包含不支持的字段: {', '.join(sorted(unknown))}")
    result = {**_NEWS_DEFAULTS, **request}
    for field in ("trade_date", "announcement_date", "crawl_date"):
        result[field] = _news_day(result[field])
    stock = result["stock_code"]
    result["stock_code"] = "" if stock == "" else news_stock_code(stock)
    if not isinstance(result["event_type"], str) or not isinstance(result["sort_by"], str):
        raise ValueError("新闻事件类型和排序字段必须是字符串")
    if result["sort_by"] != "crawl_time":
        result["sort_by"] = "announcement_time"
    score = result["min_importance_score"]
    if score is not None and type(score) is not int:
        raise ValueError("新闻重要度必须是整数")
    limit, offset = result["limit"], result["offset"]
    if type(limit) is not int or limit < 0 or type(offset) is not int or offset < 0:
        raise ValueError("新闻分页参数无效")
    if any(type(result[field]) is not bool for field in ("include_sources", "include_content_text")):
        raise ValueError("新闻展示开关必须是布尔值")
    return result


def news_page_digest(value: object) -> str:
    canonical = json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False)
    return sha256(canonical.encode("utf-8")).hexdigest()


def news_page_scope(identity: Mapping[str, object], source: str) -> str:
    return f"{NEWS_CACHE_SCOPE}|request={news_page_digest(dict(identity))}|source={source}"


def _values(raw: object) -> tuple[object, ...]:
    if isinstance(raw, (list, tuple)):
        return tuple(raw)
    return (raw,) if isinstance(raw, str) else ()


def news_stock_bindings(row: Mapping[str, object]) -> dict[str, list[str]] | None:
    """Project each code with the name at its original ordinal."""
    venue_labels = {value.strip().upper() for value in _values(row.get("_stock_venues")) if isinstance(value, str)}
    hints = {venue for venue, aliases in _VENUES.items() if venue_labels.intersection(aliases)}
    if any(is_bse_market(label) for label in venue_labels):
        hints.add("BJSE")
    # A fact's venue can corroborate its sole primary relationship. An explicitly
    # identified member of a mixed list and an independent mention carry their own identity.
    venue = ""
    if hints:
        venue = next(iter(hints)) if len(hints) == 1 else "conflicting venues"
    had_label = "BJSE" in hints
    result = {}
    for field in ("related", "mentioned"):
        code_key, name_key = f"{field}_stock_codes", f"{field}_stock_names"
        codes = _values(row.get(code_key))
        names = _values(row.get(name_key))
        kept_codes, kept_names = [], []
        members = [(position, code) for position, code in enumerate(codes) if code is not None and str(code).strip()]
        had_label |= bool(members)
        for position, code in members:
            hint = venue if field == "related" and (len(members) == 1 or "." not in str(code)) else ""
            try:
                canonical = news_stock_code(code, hint)
            except ValueError:
                continue
            name = names[position] if position < len(names) else None
            kept_codes.append(canonical)
            kept_names.append(name if isinstance(name, str) else "")
        result[code_key], result[name_key] = kept_codes, kept_names
    if had_label and not (result["related_stock_codes"] or result["mentioned_stock_codes"]):
        return None
    return result


def news_event_matches(row: Mapping[str, object], identity: Mapping[str, object]) -> bool:
    stock = identity["stock_code"]
    score = identity["min_importance_score"]
    return (
        bool(row.get("event_id"))
        and row.get("trade_date") == identity["trade_date"]
        and (not stock or stock in _values(row.get("related_stock_codes")))
        and (not identity["event_type"] or row.get("event_type") == identity["event_type"])
        and (score is None or (type(row.get("importance_score")) is int and row["importance_score"] >= score))
        and (not identity["announcement_date"] or str(row.get("announcement_time", ""))[:10] == identity["announcement_date"])
        and (not identity["crawl_date"] or str(row.get("crawl_time", ""))[:10] == identity["crawl_date"])
    )
