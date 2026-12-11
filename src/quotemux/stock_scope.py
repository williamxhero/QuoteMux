"""Shared stock quote scope. Keep imports light for the public reader."""

from __future__ import annotations


_SH = {"SH", "SHSE", "SSE"}
_SZ = {"SZ", "SZSE"}


def scoped_stock_code(value: object, market: object = "") -> str:
    """Validate the exchange before discarding a prefix or suffix."""
    text = str(value).strip().upper()
    code, dot, exchange = text.partition(".")
    if dot and code in _SH | _SZ:
        code, exchange = exchange, code
    if len(code) != 6 or not code.isascii() or not code.isdigit():
        raise ValueError(f"invalid stock code: {value}")
    if code.startswith(("4", "8", "9")) and not code.startswith("900"):
        raise ValueError(f"invalid stock code: {value}")
    allowed = _SH if code.startswith(("5", "6", "900")) else _SZ
    # Older frames can omit the exchange, including on individual rows.
    market_name = str(market).strip().upper() if market is not None else ""
    if (dot and exchange not in allowed) or (market_name not in ("", "NAN", "<NA>") and market_name not in allowed):
        raise ValueError(f"invalid stock code: {value} market={market}")
    return code


def stock_in_scope(value: object, market: object = "") -> bool:
    try:
        scoped_stock_code(value, market)
    except ValueError:
        return False
    return True


def stock_market_condition(alias: str, *, allow_blank_market: bool = False) -> str:
    """Canonical daily and minute identities. Alias is a fixed SQL identifier."""
    sh = "in ('SHSE', '')" if allow_blank_market else "= 'SHSE'"
    sz = "in ('SZSE', '')" if allow_blank_market else "= 'SZSE'"
    return f"""
        (
            ({alias}.market {sh} and (left({alias}.code, 1) in ('5', '6') or left({alias}.code, 3) = '900'))
            or ({alias}.market {sz} and left({alias}.code, 1) not in ('4', '5', '6', '8', '9'))
        )
    """
