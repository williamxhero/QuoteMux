from __future__ import annotations

from collections.abc import Collection, Mapping, Sequence
from datetime import date, datetime, timedelta
from math import isfinite

from platform_models import ConnectActiveTop10Item, HKConnectTargetItem
from quotemux.source_packages.registry import SourcePackageRegistry
from quotemux.stock_scope import scoped_stock_code, scoped_stock_item_code


CONNECT_TOP10 = "markets.connect.active_top10"
CONNECT_TARGETS = "stocks.reference.hk_connect_targets"
CONNECT_HANDLERS = {CONNECT_TOP10: "get_connect_active_top10", CONNECT_TARGETS: "get_hk_connect_targets"}
CONNECT_MARKET_SCOPE = "SHSE,SZSE/A-share"
CONNECT_SAMPLE_SCOPE = f"market_scope={CONNECT_MARKET_SCOPE}|connect_sample=v2"
CONNECT_CAPTURE_LIMIT = 10000
CONNECT_TOP10_LOOKBACK_DAYS = 30
CONNECT_TARGET_LOOKBACK_DAYS = 9

_TOP10_GROUPS = {
    "northbound": ("northbound_sh", "northbound_sz"),
    "sh_connect": ("northbound_sh",),
    "sz_connect": ("northbound_sz",),
}
_TOP10_ALIASES = {"沪股通": "sh_connect", "深股通": "sz_connect", "north": "northbound",
                  "northbound_sh": "sh_connect", "northbound_sz": "sz_connect"}
_TOP10_VENUES = {"northbound_sh": "SH", "northbound_sz": "SZ"}
_STOCK_ALIASES = {"ts_code", "exchange", "stock_market"}


def _day(value: object) -> date:
    if isinstance(value, str):
        text = value.strip()
        day = date.fromisoformat(text)
        if text in {day.isoformat(), day.isoformat().replace("-", "")}:
            return day
    raise ValueError("互联互通需要有效日期")


def _selector(value: object, aliases: Mapping[str, str], choices: Collection[str]) -> str:
    if isinstance(value, str):
        raw = value.strip().lower() or "northbound"
        name = aliases.get(raw, raw)
        if name in choices:
            return name
    raise ValueError(f"互联互通查询范围无效: {value}")


def connect_request_identity(capability: str, request: Mapping[str, object], today: date | None = None) -> dict[str, object]:
    if request.get("market_scope", CONNECT_MARKET_SCOPE) != CONNECT_MARKET_SCOPE:
        raise ValueError("互联互通个股仅支持沪深 A 股北向范围")
    market_scope = {"market_scope": CONNECT_MARKET_SCOPE}
    if capability == CONNECT_TARGETS:
        direction = _selector(request.get("direction", ""), {"north": "northbound"}, {"northbound"})
        day, status = request.get("effective_date", ""), request.get("status", "")
        if not isinstance(status, str):
            raise ValueError("互联互通标的状态无效")
        key = _day(day) if day != "" else today or date.today()
        return {**market_scope, "direction": direction, "status": status.strip() or "active", "effective_date": key.isoformat()}
    selector = _selector(request.get("market_type", ""), _TOP10_ALIASES, _TOP10_GROUPS)
    limit = request.get("limit", CONNECT_CAPTURE_LIMIT)
    if type(limit) is not int or limit < 1:
        raise ValueError("limit 必须大于 0")
    day, start, end = request.get("trade_date", ""), request.get("start_date", ""), request.get("end_date", "")
    if day != "":
        first = last = _day(day)
    elif start == end == "":
        first = last = today or date.today()
    else:
        first, last = _day(start if start != "" else end), _day(end if end != "" else start)
    if first > last:
        raise ValueError("互联互通榜单起始日不得晚于结束日")
    return {**market_scope, "market_type": selector, "limit": limit, "start_date": first.isoformat(), "end_date": last.isoformat()}


def connect_request_bounds(identity: Mapping[str, object]) -> tuple[datetime, datetime]:
    if "effective_date" in identity:
        day = datetime.fromisoformat(str(identity["effective_date"]))
        return day, day
    return datetime.fromisoformat(str(identity["start_date"])), datetime.fromisoformat(str(identity["end_date"]))


def connect_source_tag(capability: str) -> str:
    return f"{capability}:shsz_hk_legs_v1"


def connect_source_handler(registry: SourcePackageRegistry, package: str, capability: str):
    if package != "tushare":
        return None
    manifest = registry.get_manifest(package)
    name = CONNECT_HANDLERS[capability]
    if (manifest.origin != "builtin" or connect_source_tag(capability) not in manifest.capability_tags
            or manifest.get_handler_name_for_capability(capability) != name
            or manifest.get_handler_target(name) != f"quotemux_packages.tushare.source:{name}"):
        return None
    return registry.get_handler(package, name)


def _finite_amounts(payload: Mapping[str, object]) -> bool:
    return all(value is None or (type(value) in {int, float} and isfinite(value))
               for value in (payload.get("buy_amount"), payload.get("sell_amount"), payload.get("net_amount")))


def connect_top10_payloads(identity: Mapping[str, object], items: Sequence[object]) -> tuple[dict[str, object], ...]:
    permitted_lanes = _TOP10_GROUPS.get(str(identity.get("market_type")))
    if identity.get("market_scope") != CONNECT_MARKET_SCOPE or not permitted_lanes or len(items) > int(identity["limit"]):
        return ()
    allowed = ConnectActiveTop10Item.model_fields.keys() | _STOCK_ALIASES
    payloads = {}
    for item in items:
        row = item.model_dump() if isinstance(item, ConnectActiveTop10Item) else item
        if not isinstance(row, Mapping) or row.keys() - allowed:
            return ()
        try:
            market = row.get("market", "")
            day = _day(row.get("trade_date"))
            if market not in permitted_lanes or not str(identity["start_date"]) <= day.isoformat() <= str(identity["end_date"]):
                return ()
            stock = {key: value for key, value in row.items() if key != "market"}
            code = scoped_stock_code(scoped_stock_item_code(stock), _TOP10_VENUES[market])
            if not _finite_amounts(row):
                return ()
            normalized = ConnectActiveTop10Item.model_validate({**row, "trade_date": day.isoformat().replace("-", ""), "code": code}, strict=True)
            if normalized.rank is not None and normalized.rank <= 0:
                return ()
        except (KeyError, TypeError, ValueError, OverflowError):
            return ()
        key = (normalized.trade_date, normalized.market, normalized.code)
        if key in payloads and normalized != payloads[key]:
            return ()
        payloads[key] = normalized
    ordered = sorted(payloads.values(), key=lambda item: (item.trade_date, item.market, item.rank is None, item.rank or 0, item.code))
    return tuple(item.model_dump() for item in ordered)


def observed_target_identity(identity: dict[str, object], items: Sequence[object], *, recent: bool) -> dict[str, object] | None:
    try:
        days = {_day(item.effective_date) for item in items if isinstance(item, HKConnectTargetItem)}
        if len(days) != 1:
            return None
        observed, = days
        latest = _day(identity["effective_date"])
        first = latest - timedelta(days=CONNECT_TARGET_LOOKBACK_DAYS) if recent else latest
        return {**identity, "effective_date": observed.isoformat()} if first <= observed <= latest else None
    except ValueError:
        return None


def connect_target_payloads(identity: Mapping[str, object], items: Sequence[object]) -> tuple[dict[str, object], ...]:
    if (identity.get("market_scope") != CONNECT_MARKET_SCOPE
            or identity.get("direction") != "northbound" or identity.get("status") != "active"):
        return ()
    allowed = HKConnectTargetItem.model_fields.keys() | _STOCK_ALIASES
    payloads = {}
    for item in items:
        row = item.model_dump() if isinstance(item, HKConnectTargetItem) else item
        if not isinstance(row, Mapping) or row.keys() - allowed:
            return ()
        try:
            direction = row.get("direction")
            day = _day(row.get("effective_date"))
            if direction != "northbound" or day.isoformat() != identity["effective_date"] or row.get("status") != identity["status"]:
                return ()
            code = scoped_stock_item_code(row)
            normalized = HKConnectTargetItem.model_validate({**row, "effective_date": day.isoformat().replace("-", ""), "code": code}, strict=True)
        except (KeyError, TypeError, ValueError):
            return ()
        key = (normalized.direction, normalized.code)
        if key in payloads and normalized != payloads[key]:
            return ()
        payloads[key] = normalized
    return tuple(payloads[key].model_dump() for key in sorted(payloads))
