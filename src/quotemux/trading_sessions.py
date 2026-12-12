"""Validate the supported stock codes and complete static session observations."""

from __future__ import annotations

from collections.abc import Mapping, Sequence

from platform_models import TradingSessionItem
from quotemux.infra.common import split_csv
from quotemux.stock_scope import STOCK_FINANCIAL_MARKET_SCOPE, scoped_stock_code, scoped_stock_item_code


TRADING_SESSIONS_CAPABILITY = "markets.trading.sessions"
TRADING_SESSIONS_PROOF = "shsz_trading_sessions_v1"
TRADING_SESSION_KEYS = ("code", "session_name", "start_time")
_TRADING_SESSION_FIELDS = ("session_name", "start_time", "end_time", "timezone")
_TRADING_SESSION_SLOTS = {
    ("pre_open", "09:15:00", "09:25:00", "Asia/Shanghai"),
    ("continuous", "09:30:00", "11:30:00", "Asia/Shanghai"),
    ("continuous", "13:00:00", "14:57:00", "Asia/Shanghai"),
    ("closing_call", "14:57:00", "15:00:00", "Asia/Shanghai"),
    ("after_hours", "15:00:00", "15:30:00", "Asia/Shanghai"),
}


def trading_session_codes(value: object) -> tuple[str, ...]:
    if isinstance(value, str):
        members = split_csv(value)
        if not members and value.strip():
            raise ValueError("交易时段股票代码列表无效")
    elif isinstance(value, (list, tuple)):
        members = value
    else:
        raise ValueError("交易时段股票代码列表无效")
    if not all(isinstance(member, str) and member.strip() for member in members):
        raise ValueError("交易时段股票代码列表含空项")
    return tuple(sorted({scoped_stock_code(member) for member in members}))


def trading_session_request_codes(identity: Mapping[str, object]) -> tuple[str, ...]:
    if identity.get("market_scope", STOCK_FINANCIAL_MARKET_SCOPE) != STOCK_FINANCIAL_MARKET_SCOPE:
        raise ValueError("交易时段仅支持沪深范围")
    codes = trading_session_codes(identity.get("codes", identity.get("code", "")))
    if "codes" in identity and "code" in identity and codes != trading_session_codes(identity["code"]):
        raise ValueError("交易时段股票代码参数冲突")
    return codes


def trading_session_payloads(
    rows: Sequence[object], codes: tuple[str, ...],
) -> list[dict[str, str]] | None:
    """Accept a source batch only when each requested code has its five slots."""
    expected = {code: set(_TRADING_SESSION_SLOTS) for code in codes}
    payloads = []
    for row in rows:
        raw = vars(row) if isinstance(row, TradingSessionItem) else row
        if not isinstance(raw, Mapping):
            return None
        try:
            code = scoped_stock_item_code(raw)
        except ValueError:
            return None
        slot = tuple(raw.get(field) for field in _TRADING_SESSION_FIELDS)
        if code not in expected or not all(isinstance(value, str) for value in slot) or slot not in expected[code]:
            return None
        expected[code].remove(slot)
        payloads.append({"code": code, **dict(zip(_TRADING_SESSION_FIELDS, slot))})
    if any(expected.values()):
        return None
    return sorted(payloads, key=lambda row: (row["code"], row["start_time"]))
