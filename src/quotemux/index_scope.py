"""Scope checks for new index requests. Retained evidence keeps its original identity."""

from __future__ import annotations

import re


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


def member_in_scope(code: object) -> bool:
    """Exclude old and new BSE stock codes without restricting international constituents."""
    text = str(code).strip().upper()
    return index_in_scope(text) and not any(
        re.fullmatch(r"(?:[48][0-9]{5}|920[0-9]{3})", part) for part in text.split(".")
    )
