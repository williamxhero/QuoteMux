"""Scope checks for new index requests. Retained evidence keeps its original identity."""

from __future__ import annotations

import re
from collections.abc import Mapping

from quotemux.stock_scope import scoped_stock_code, scoped_stock_item_code, stock_in_scope


_HK_MARKETS = {"HK", "HKEX", "HKSE", "SEHK", "XHKG", "港交所", "香港交易所", "香港", "港股"}
_BSE_MARKETS = {"BJ", "BSE", "BJSE", "XBEI", "XBSE", "BEIJING", "北交所", "北京证券交易所"}
_BSE_SYMBOL = re.compile(r"(?:BJSE|BSE|BJ|XBEI|XBSE)[.:_-]?[0-9]{6}|[0-9]{6}[.:_-]?(?:BJSE|BSE|BJ|XBEI|XBSE)")
_BSE_INDEX = re.compile(r"(?<![0-9])899[0-9]{3}(?![0-9])")


def is_bse_market(value: object) -> bool:
    return str(value).strip().upper() in _BSE_MARKETS


def index_in_scope(code: object, market: object = "", publisher: object = "") -> bool:
    """Other 8-prefixed indexes (e.g. industry indexes) are still eligible."""
    text = str(code).strip().upper()
    return not (
        is_bse_market(market) or is_bse_market(publisher)
        or _BSE_INDEX.search(text) or _BSE_SYMBOL.fullmatch(text)
        or any(is_bse_market(part) for part in text.split("."))
    )


def require_index_scope(code: object, market: object = "", publisher: object = "") -> None:
    if not index_in_scope(code, market, publisher):
        raise ValueError("北交所指数已暂停采集")


def index_item_in_scope(item: object) -> bool:
    return index_in_scope(getattr(item, "index_code", ""), getattr(item, "market", ""), getattr(item, "publisher", ""))


_MEMBER_INDEX = re.compile(r"(?:(?:SHSE|SZSE)\.([0-9]{6})|([0-9]{6})(?:\.(?:SH|SZ|SHSE|SZSE|CSI|SI))?)")


def member_index_code(value: object) -> str:
    match = _MEMBER_INDEX.fullmatch(str(value).strip().upper())
    if not match:
        return ""
    code = match[1] or match[2]
    # Pure B-share indexes may be quoted, but must never trigger a constituent fetch.
    if code.startswith("899") or code in {"000003", "399003", "399108"}:
        return ""
    parts = str(value).strip().upper().split(".")
    if len(parts) == 2:
        venue = parts[0] if parts[0] in {"SHSE", "SZSE"} else parts[1]
        venue = {"SHSE": "SH", "SZSE": "SZ"}.get(venue, venue)
        # The numeric member cache has one canonical provider venue per index.
        expected = "CSI" if code == "000985" else "SZ" if code.startswith("399") else "SI" if code.startswith("8") else "SH"
        if venue != expected:
            return ""
    return code


def index_members_allowed(code: object, market: object = "", publisher: object = "") -> bool:
    """Reference quotes do not authorize constituent expansion outside domestic indexes."""
    text = str(code).strip().upper()
    return (
        index_in_scope(text, market, publisher)
        and not any(str(value).strip().upper() in _HK_MARKETS for value in (market, publisher))
        and bool(member_index_code(text))
    )


def require_member_index(code: object) -> None:
    if not index_members_allowed(code):
        raise ValueError("该指数仅可用作行情参考，不展开成分股")


def member_in_scope(code: object) -> bool:
    """Index constituents follow the stock universe, independently of index quotes."""
    return stock_in_scope(code)


def concept_member_in_scope(code: object) -> bool:
    """Drop proven non-A constituents, but fail closed on unknown or contradictory identities."""
    text = str(code).strip().upper()
    left, dot, right = text.partition(".")
    symbol, venue = (right, left) if dot and left.isalpha() else (left, right)
    if not dot or (symbol and venue):
        if re.fullmatch(r"[0-9]{4,5}", symbol) and venue in _HK_MARKETS:
            return False
        if re.fullmatch(r"(?:43|83|87|88|92)[0-9]{4}", symbol) and (not venue or is_bse_market(venue)):
            return False
        if re.fullmatch(r"(?:900|689)[0-9]{3}", symbol) and venue in {"", "SH", "SSE", "SHSE", "XSHG"}:
            return False
        if re.fullmatch(r"(?:200|201)[0-9]{3}", symbol) and venue in {"", "SZ", "SZSE", "XSHE"}:
            return False
    scoped_stock_code(code)
    return True


def audited_member_matches(index_code: str, code: str, raw: Mapping[str, object]) -> bool:
    """Check the venue-bearing source fields before accepting a normalized projection."""
    raw_index = str(raw.get("index_code", "")).strip().upper()
    if not index_members_allowed(raw_index):
        return False
    numeric = member_index_code(raw_index)
    try:
        if numeric != index_code or scoped_stock_code(raw.get("con_code")) != code:
            return False
        for field in ("stock_code", "stock_ts_code", "ts_code"):
            alias = str(raw.get(field) or "").strip().upper()
            # A THS board identifier belongs to the board, not the constituent.
            if field == "ts_code" and re.fullmatch(r"[0-9]{6}\.TI", alias):
                continue
            if alias and scoped_stock_code(alias) != code:
                return False
        for field in ("exchange", "stock_market", "market", "交易所", "所属交易所", "市场", "所属市场"):
            venue = str(raw.get(field) or "").strip()
            if venue in {"上交所", "上海证券交易所", "沪市"}:
                venue = "SHSE"
            elif venue in {"深交所", "深圳证券交易所", "深市"}:
                venue = "SZSE"
            key = "market" if field in {"market", "市场", "所属市场"} else "exchange"
            scoped_stock_item_code({"code": code, key: venue})
        return True
    except ValueError:
        return False
