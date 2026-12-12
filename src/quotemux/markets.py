from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import replace
from datetime import datetime, timedelta

from platform_models import AuctionItem, BlockTradeItem, ConnectActiveTop10Item, ConnectCapitalFlowItem, ConnectQuotaItem, DragonTigerInstitutionItem, DragonTigerItem, HotMoneyDetailItem, HotMoneyProfileItem, MarketCapitalFlowItem, TradingCalendarItem, TradingSessionItem
from quotemux.index_scope import is_bse_market
from quotemux.infra.common import format_date_value, parse_date_text
from quotemux.runtime_core.executor import ProviderStep, SourceInstanceExecutor, run_fallback_chain_with_report
from quotemux.common import ensure_limit
from quotemux.connect_scope import (
    CONNECT_HANDLERS, CONNECT_TOP10, CONNECT_TOP10_LOOKBACK_DAYS,
    connect_request_identity, connect_source_handler, connect_top10_payloads,
)
from quotemux.fact_ref_writes import get_fact_ref_writer
from quotemux.local_store import get_local_trading_calendar
from quotemux.market_capital_flow import (
    AKSHARE_MARKET_CAPITAL_FLOW_TARGET, MARKET_CAPITAL_FLOW_CAPABILITY, MARKET_CAPITAL_FLOW_HANDLER,
    NativeMarketCapitalFlow, market_capital_flow_observation, market_capital_flow_window,
)
from quotemux.query_engine import CapabilityQuerySpec, execute_capability_query
from quotemux.reports import ContractReport
from quotemux.requests.markets import NextTradingDaysRequest, PreviousTradingDaysRequest, TradingCalendarRequest, YearlyTradingCalendarRequest
from quotemux.source_packages.installed_derived_core import load_installed_derived_core_handler
from quotemux.source_packages.registry import get_default_source_package_registry
from quotemux.settings import QuoteMuxSettings
from quotemux.stock_scope import (
    BLOCK_TRADES_CAPABILITY, DRAGON_TIGER_CAPABILITY, DRAGON_TIGER_INSTITUTIONS_CAPABILITY,
    HOT_MONEY_DETAILS_CAPABILITY, HOT_MONEY_SAMPLE_PROBE_LIMIT, HOT_MONEY_SAMPLE_SCOPE,
    OPEN_AUCTIONS_CAPABILITY, OPEN_AUCTION_SAMPLE_HANDLER, OPEN_AUCTION_SAMPLE_SCOPE,
    SCOPED_MARKET_EVENT_KEYS, STOCK_FINANCIAL_MARKET_SCOPE,
    hot_money_name_matches, hot_money_sample_dates, hot_money_sample_name, open_auction_codes, open_auction_row_in_scope,
    open_auction_trade_date, scoped_stock_code, scoped_stock_item_code,
    stock_event_in_scope,
)
from quotemux.store import load_store_result, store_result
from quotemux.strict_read import is_strict_public_read, reject_in_strict_public_read
from quotemux.trading_sessions import (
    TRADING_SESSIONS_CAPABILITY, TRADING_SESSION_KEYS, trading_session_codes, trading_session_payloads,
)


def _source_package_call(package_id: str, handler_name: str, *args: object) -> object:
    handler = get_default_source_package_registry().get_handler(package_id, handler_name)
    return handler(*args)


def _today_text() -> str:
    return datetime.now().strftime("%Y-%m-%d")


def _payloads_with_as_of_date(items: list[object]) -> list[dict[str, object]]:
    return [{**item.model_dump(), "as_of_date": _today_text()} for item in items if hasattr(item, "model_dump")]


def _resolve_calendar_range(start_date: str, end_date: str) -> tuple[str, str]:
    actual_end = end_date or datetime.now().strftime("%Y-%m-%d")
    actual_start = start_date or (datetime.now() - timedelta(days=365)).strftime("%Y-%m-%d")
    return actual_start, actual_end


def _base_source_report(contract_name: str, base_source_name: str, base_hit: bool) -> ContractReport:
    from quotemux.config_runtime.runtime import get_config_runtime

    active_snapshot = get_config_runtime().get_active_snapshot()
    return ContractReport(
        contract_name=contract_name,
        profile_id=active_snapshot.profile_id,
        profile_version=active_snapshot.version,
        source_hit_counts={base_source_name: int(base_hit)},
        source_request_counts={base_source_name: 1},
    )


def _build_missing_calendar_ranges(start_date: str, end_date: str, existing_dates: set[str]) -> list[tuple[str, str]]:
    start_day = parse_date_text(start_date)
    end_day = parse_date_text(end_date)
    if start_day is None or end_day is None or start_day > end_day:
        return []
    items: list[tuple[str, str]] = []
    current_start = None
    current_day = start_day
    while current_day <= end_day:
        current_text = current_day.strftime("%Y-%m-%d")
        if current_text not in existing_dates:
            if current_start is None:
                current_start = current_day
        elif current_start is not None:
            items.append((current_start.strftime("%Y-%m-%d"), (current_day - timedelta(days=1)).strftime("%Y-%m-%d")))
            current_start = None
        current_day += timedelta(days=1)
    if current_start is not None:
        items.append((current_start.strftime("%Y-%m-%d"), end_day.strftime("%Y-%m-%d")))
    return items


def _build_connect_flow_requests(items: list[ConnectCapitalFlowItem], trade_date: str, start_date: str, end_date: str) -> list[tuple[object, ...]]:
    actual_trade_date = trade_date or (start_date if start_date != "" and start_date == end_date else "")
    if actual_trade_date == "":
        return [()] if items == [] else []
    complete = any(item.trade_date == actual_trade_date and item.market == "northbound" and item.net_amount is not None and item.buy_amount is not None and item.sell_amount is not None for item in items)
    return [] if complete else [()]


def _build_named_event_requests(items: list[object]) -> list[tuple[object, ...]]:
    if items == []:
        return [()]
    if any(getattr(item, "name", "") == "" for item in items):
        return [()]
    return []


def _block_trade_sort_key(item: BlockTradeItem) -> tuple:
    amounts = tuple((value is None, value or 0.0) for value in (item.price, item.volume, item.amount))
    return item.trade_date, item.code, item.buyer, item.seller, amounts


def _sum_optional_values(first: float | None, second: float | None) -> float | None:
    if first is None or second is None:
        return None
    return first + second


def _dedupe_connect_flow_items(items: list[ConnectCapitalFlowItem]) -> list[ConnectCapitalFlowItem]:
    keyed_items = {(format_date_value(item.trade_date), item.market): item.model_copy(update={"trade_date": format_date_value(item.trade_date)}) for item in items}
    return [keyed_items[key] for key in sorted(keyed_items)]


def _connect_flow_source_order(settings: QuoteMuxSettings) -> tuple[str, ...]:
    if settings.enabled_sources != ():
        return tuple(source_name for source_name in ("akshare", "tushare") if source_name in settings.enabled_sources)
    return ("akshare", "tushare")


def _scoped_calendar(items: list[TradingCalendarItem]) -> list[TradingCalendarItem]:
    return [item for item in items if not is_bse_market(item.exchange)]


def _require_calendar_scope(exchange: str) -> None:
    if is_bse_market(exchange):
        raise ValueError("北交所交易日历已暂停采集")


class QuoteMuxMarkets:
    def __init__(self, settings: QuoteMuxSettings) -> None:
        self._settings = settings

    def _store_list(
        self,
        capability_id: str,
        store_identity: dict[str, object],
        model_type: type[object],
        unique_fields: tuple[str, ...],
        sort_fields: tuple[str, ...],
        fetcher,
        payload_builder=None,
    ) -> list[object]:
        items, _ = execute_capability_query(
            CapabilityQuerySpec(
                capability_id=capability_id,
                store_identity=store_identity,
                model_type=model_type,
                key_fields=unique_fields,
                sort_fields=sort_fields,
                request_builder=lambda current_items: [()] if current_items == [] else [],
                provider_steps=(ProviderStep(name="provider", fetcher=lambda: list(fetcher())),),
                source_order=("provider",),
                payload_builder=payload_builder,
            )
        )
        return list(items)

    def _source_list(self, capability_id: str, handlers: dict[str, object], source_order: tuple[str, ...], key_fields: tuple[str, ...]) -> list[object]:
        items, _ = run_fallback_chain_with_report(
            capability_id,
            [],
            key_fields,
            lambda current_items: [()] if current_items == [] else [],
            SourceInstanceExecutor(self._settings).build_steps(capability_id, handlers, source_order),
            self._settings.get_contract_source_order(capability_id, source_order),
        )
        return items

    def get_main_capital_flow(self, trade_date: str, start_date: str, end_date: str) -> list[MarketCapitalFlowItem]:
        items, _ = self.get_main_capital_flow_with_report(trade_date, start_date, end_date, allow_unproved_native=True)
        return items

    def get_main_capital_flow_with_report(
        self, trade_date: str, start_date: str, end_date: str, *,
        refresh: bool = False, allow_unproved_native: bool = False,
    ) -> tuple[list[MarketCapitalFlowItem], ContractReport]:
        capability = MARKET_CAPITAL_FLOW_CAPABILITY
        start, end = market_capital_flow_window(trade_date, start_date, end_date)
        today = _today_text()
        identity = {"start_date": start or today, "end_date": end or today, "market_scope": STOCK_FINANCIAL_MARKET_SCOPE}
        cached, read = load_store_result(capability, identity, MarketCapitalFlowItem)
        online_native_default = not start and allow_unproved_native and not is_strict_public_read() and not cached
        if read.hit and (not refresh or not cached) and not online_native_default:
            return cached, ContractReport.empty(capability).with_store_stats(hit=True)

        reject_in_strict_public_read(f"provider_request:{capability}")
        if start and start > today:
            return [], ContractReport.empty(capability).with_store_stats(miss=True)
        handler = MARKET_CAPITAL_FLOW_HANDLER
        allowed = ("tushare", "akshare") if allow_unproved_native else ("akshare",)
        request_args = (start, "", "") if trade_date else ("", start, end)
        existing = {} if refresh else {item.trade_date: item for item in cached}
        closed = set(read.provenance.get("closed_days", ()))
        calendar_days = (datetime.fromisoformat(end) - datetime.fromisoformat(start)).days + 1 if start else 0

        def fetch(package_id: str) -> list[NativeMarketCapitalFlow]:
            manifest = get_default_source_package_registry().get_manifest(package_id)
            target = AKSHARE_MARKET_CAPITAL_FLOW_TARGET if package_id == "akshare" else f"quotemux_packages.tushare.source:{handler}"
            if manifest.origin != "builtin" or manifest.get_handler_target(handler) != target:
                return []
            per_day = {}
            for raw in _source_package_call(package_id, handler, *request_args):
                item = market_capital_flow_observation(raw, package_id)
                if item is None or item.trade_date in closed or item.trade_date > today:
                    continue
                if start and not start <= item.trade_date <= end:
                    continue
                day = item.trade_date
                first = per_day.get(day, item)
                per_day[day] = item if first == item else None
            return [
                NativeMarketCapitalFlow(**item.model_dump(), source_package=package_id)
                for item in per_day.values() if item is not None
            ]

        def missing(items: list[NativeMarketCapitalFlow]) -> list[tuple[object, ...]]:
            if not start:
                return [] if items else [()]
            seen = existing.keys() | {item.trade_date for item in items} | closed
            return [] if len(seen) >= calendar_days else [()]

        handlers = {handler: lambda instance: lambda: fetch(instance.package_id)}
        steps = tuple(
            step for step in SourceInstanceExecutor(self._settings).build_steps(capability, handlers, allowed)
            if step.name in allowed
        )
        observations, fallback = run_fallback_chain_with_report(
            capability, [], ("source_package", "trade_date"), missing, steps,
            self._settings.get_contract_source_order(capability, allowed),
        )
        report = ContractReport.from_fallback_report(capability, fallback)
        if not observations:
            return list(existing.values()), report.with_store_stats(miss=True)

        proved = [item for item in observations if item.source_package == "akshare" and item.trade_date not in existing]
        write_count = 0
        if proved:
            publication = identity if start else {
                **identity,
                "start_date": min(item.trade_date for item in proved),
                "end_date": max(item.trade_date for item in proved),
            }
            write = store_result(capability, publication, proved, report)
            if write.status == "write":
                write_count = write.coverage_count
        for item in observations:
            existing.setdefault(item.trade_date, MarketCapitalFlowItem(**item.model_dump()))
        if not allow_unproved_native and start:
            verified, after = load_store_result(capability, identity, MarketCapitalFlowItem)
            if after.hit:
                return verified, replace(report.with_store_stats(miss=True), store_write_count=write_count)
            report = replace(report, degraded=True)
        return [existing[day] for day in sorted(existing)], replace(report.with_store_stats(miss=True), store_write_count=write_count)

    def get_trading_calendar(self, request: TradingCalendarRequest) -> list[TradingCalendarItem]:
        items, _ = self.get_trading_calendar_with_report(request)
        return items

    def get_trading_calendar_with_report(self, request: TradingCalendarRequest) -> tuple[list[TradingCalendarItem], ContractReport]:
        _require_calendar_scope(request.exchange)
        actual_start, actual_end = _resolve_calendar_range(request.start_date, request.end_date)
        local_items = _scoped_calendar(get_local_trading_calendar(request.exchange, actual_start, actual_end, None))
        if request.data_version != "":
            expected_days = (datetime.fromisoformat(actual_end) - datetime.fromisoformat(actual_start)).days + 1
            if len(local_items) != expected_days:
                raise RuntimeError("交易日历本地事实不完整，拒绝读取冻结版本")
            if request.is_open is not None:
                local_items = [item for item in local_items if item.is_open == request.is_open]
            return sorted(local_items, key=lambda item: item.trade_date), _base_source_report("markets.calendar.trading", "ref.trade_calendar", True)
        store_identity = {
            "exchange": request.exchange,
            "start_date": actual_start,
            "end_date": actual_end,
            "is_open": None,
        }
        handlers = {
            "get_trading_calendar": lambda instance: lambda missing_start, missing_end: _scoped_calendar(_source_package_call(instance.package_id, "get_trading_calendar", request.exchange, missing_start, missing_end, None)),
        }
        merged_items, report = execute_capability_query(
            CapabilityQuerySpec(
                capability_id="markets.calendar.trading",
                store_identity=store_identity,
                model_type=TradingCalendarItem,
                filter_items=_scoped_calendar,
                key_fields=("exchange", "trade_date"),
                sort_fields=("trade_date",),
                request_builder=lambda items: [(actual_start, actual_end)] if items == [] else _build_missing_calendar_ranges(actual_start, actual_end, {item.trade_date for item in items}),
                provider_steps=lambda: SourceInstanceExecutor(self._settings).build_steps("markets.calendar.trading", handlers, ("tushare", "akshare")),
                source_order=self._settings.get_contract_source_order("markets.calendar.trading", ("tushare", "akshare")),
                base_items=local_items,
                base_source_name="ref.trade_calendar",
                fact_ref_writer=get_fact_ref_writer("markets.calendar.trading"),
            )
        )
        merged_items = _scoped_calendar(merged_items)
        if request.is_open is not None:
            merged_items = [item for item in merged_items if item.is_open == request.is_open]
        return sorted(merged_items, key=lambda item: item.trade_date), report

    def get_previous_trading_days(self, request: PreviousTradingDaysRequest) -> list[TradingCalendarItem]:
        _require_calendar_scope(request.exchange)
        items = _source_package_call("derived_core", "get_previous_trading_days", request.exchange, request.trade_date, request.n)
        return _scoped_calendar(items) if isinstance(items, list) else []

    def get_next_trading_days(self, request: NextTradingDaysRequest) -> list[TradingCalendarItem]:
        _require_calendar_scope(request.exchange)
        items = _source_package_call("derived_core", "get_next_trading_days", request.exchange, request.trade_date, request.n)
        return _scoped_calendar(items) if isinstance(items, list) else []

    def get_yearly_trading_calendar(self, request: YearlyTradingCalendarRequest) -> list[TradingCalendarItem]:
        _require_calendar_scope(request.exchange)
        items = _source_package_call("derived_core", "get_yearly_trading_calendar", request.exchange, request.start_year, request.end_year)
        return _scoped_calendar(items) if isinstance(items, list) else []

    def get_connect_capital_flow(self, trade_date: str, start_date: str, end_date: str) -> list[ConnectCapitalFlowItem]:
        store_identity = {"trade_date": trade_date, "start_date": start_date, "end_date": end_date}
        handlers = {
            "get_connect_capital_flow": lambda instance: lambda: _source_package_call(instance.package_id, "get_connect_capital_flow", trade_date, start_date, end_date),
        }
        package_order = _connect_flow_source_order(self._settings)
        source_order = self._settings.get_contract_source_order("markets.connect.capital_flow", package_order)
        items, _ = execute_capability_query(
            CapabilityQuerySpec(
                capability_id="markets.connect.capital_flow",
                store_identity=store_identity,
                model_type=ConnectCapitalFlowItem,
                key_fields=("market", "trade_date"),
                sort_fields=("trade_date", "market"),
                request_builder=lambda current_items: _build_connect_flow_requests(current_items, trade_date, start_date, end_date),
                provider_steps=lambda: SourceInstanceExecutor(self._settings).build_steps("markets.connect.capital_flow", handlers, package_order),
                source_order=source_order,
            )
        )
        return _dedupe_connect_flow_items(items)

    def get_connect_quotas(self, trade_date: str, start_date: str, end_date: str, market_type: str) -> list[ConnectQuotaItem]:
        store_identity = {"trade_date": trade_date, "start_date": start_date, "end_date": end_date, "market_type": market_type}
        handlers = {
            "get_connect_quotas": lambda instance: lambda: _source_package_call(instance.package_id, "get_connect_quotas", trade_date, start_date, end_date, market_type),
        }
        return self._store_list(
            "markets.connect.quotas",
            store_identity,
            ConnectQuotaItem,
            ("market", "trade_date"),
            ("trade_date", "market"),
            lambda: self._source_list("markets.connect.quotas", handlers, ("tushare",), ("market", "trade_date")),
        )

    def get_connect_active_top10(self, trade_date: str, start_date: str, end_date: str, market_type: str, limit: int) -> list[ConnectActiveTop10Item]:
        items, _ = self.get_connect_active_top10_with_report(trade_date, start_date, end_date, market_type, limit)
        return items

    def get_connect_active_top10_with_report(
        self, trade_date: str, start_date: str, end_date: str, market_type: str, limit: int, *, refresh: bool = False,
    ) -> tuple[list[ConnectActiveTop10Item], ContractReport]:
        request = {"trade_date": trade_date, "start_date": start_date, "end_date": end_date, "market_type": market_type, "limit": limit}
        identity = connect_request_identity(CONNECT_TOP10, request)
        if not refresh:
            items, read = load_store_result(CONNECT_TOP10, identity, ConnectActiveTop10Item)
            if read.hit:
                return items, ContractReport.empty(CONNECT_TOP10).with_store_stats(hit=True)
        reject_in_strict_public_read(f"connect_sample_missing:{CONNECT_TOP10}")
        if not any((trade_date, start_date, end_date)):
            last = datetime.fromisoformat(str(identity["end_date"]))
            identity = {**identity, "start_date": (last.date() - timedelta(days=CONNECT_TOP10_LOOKBACK_DAYS)).isoformat()}
            if not refresh:
                items, read = load_store_result(CONNECT_TOP10, identity, ConnectActiveTop10Item)
                if read.hit:
                    return items, ContractReport.empty(CONNECT_TOP10).with_store_stats(hit=True)

        def observe(package: str) -> list[ConnectActiveTop10Item]:
            handler = connect_source_handler(get_default_source_package_registry(), package, CONNECT_TOP10)
            if handler is None:
                return []
            raw = handler("", identity["start_date"], identity["end_date"], identity["market_type"], identity["limit"])
            if not isinstance(raw, (list, tuple)):
                return []
            return [ConnectActiveTop10Item(**item) for item in connect_top10_payloads(identity, raw)]

        handlers = {CONNECT_HANDLERS[CONNECT_TOP10]: lambda instance: lambda: observe(instance.package_id)}
        items, fallback = run_fallback_chain_with_report(
            CONNECT_TOP10, [], ("trade_date", "market", "code"), lambda current: [()] if not current else [],
            SourceInstanceExecutor(self._settings).build_steps(CONNECT_TOP10, handlers, ("tushare",)),
            self._settings.get_contract_source_order(CONNECT_TOP10, ("tushare",)),
        )
        report = ContractReport.from_fallback_report(CONNECT_TOP10, fallback, degraded=not items)
        stored = store_result(CONNECT_TOP10, identity, items, report) if items else None
        return items, report.with_store_stats(miss=True, write=stored is not None and stored.status == "write")

    def get_block_trades(self, trade_date: str, start_date: str, end_date: str, code: str, limit: int) -> list[BlockTradeItem]:
        items, _ = self.get_block_trades_with_report(trade_date, start_date, end_date, code, limit)
        return items[:limit]

    def get_block_trades_with_report(
        self, trade_date: str, start_date: str, end_date: str, code: str, limit: int, *, refresh: bool = False,
    ) -> tuple[list[BlockTradeItem], ContractReport]:
        return self._get_scoped_market_event(
            BLOCK_TRADES_CAPABILITY, "get_block_trades", BlockTradeItem, _block_trade_sort_key,
            ("tushare", "akshare"), trade_date, start_date, end_date, code, limit, refresh=refresh,
        )

    def _get_scoped_market_event[T: (BlockTradeItem, DragonTigerItem, DragonTigerInstitutionItem, HotMoneyDetailItem)](
        self, capability_id: str, handler_name: str, model_type: type[T], sort_key: Callable[[T], tuple],
        order: tuple[str, ...], trade_date: str, start_date: str, end_date: str, selection: str, limit: int,
        *, refresh: bool,
    ) -> tuple[list[T], ContractReport]:
        actual_limit = ensure_limit(limit)
        sampled = capability_id == HOT_MONEY_DETAILS_CAPABILITY
        requested_name = hot_money_sample_name(selection) if sampled else ""
        requested_code = scoped_stock_code(selection) if not sampled and selection.strip() else ""
        if sampled:
            label = "游资明细"
            start, end = hot_money_sample_dates(trade_date, start_date, end_date)
            fetch_limit = HOT_MONEY_SAMPLE_PROBE_LIMIT
            scope = {"name": requested_name, "sample_scope": HOT_MONEY_SAMPLE_SCOPE}
            provider_selection = requested_name
        else:
            label = "大宗交易" if capability_id == BLOCK_TRADES_CAPABILITY else "龙虎榜"
            end = parse_date_text(trade_date or end_date or start_date or _today_text())
            if end is None:
                raise ValueError(f"{label}查询需要有效日期区间")
            first_day = trade_date or start_date or end_date
            start = parse_date_text(first_day) if first_day else end - timedelta(days=30)
            if start is None or start > end:
                raise ValueError(f"{label}查询需要有效日期区间")
            fetch_limit = max(10_000, actual_limit) + 1
            scope = {"code": requested_code}
            provider_selection = requested_code
        store_identity = {
            "start_date": start.isoformat(), "end_date": end.isoformat(),
            "market_scope": STOCK_FINANCIAL_MARKET_SCOPE, **scope,
        }

        if not refresh:
            cached, read = load_store_result(
                capability_id, store_identity, model_type,
                payload_filter=lambda payload: stock_event_in_scope(payload, requested_code)
                and (not sampled or hot_money_name_matches(payload.get("name"), requested_name)),
            )
            if read.hit:
                return sorted(cached, key=sort_key), ContractReport.empty(capability_id).with_store_stats(hit=True)

        reject_in_strict_public_read(f"provider_request:{capability_id}")

        def fetch(package_id: str) -> list[T]:
            raw_items = _source_package_call(
                package_id, handler_name, "", start.isoformat(), end.isoformat(), provider_selection, fetch_limit,
            )
            if len(raw_items) >= fetch_limit:
                raise RuntimeError(f"{label}来源结果达到上限，无法证明范围完整")
            items = []
            for raw_item in raw_items:
                if not stock_event_in_scope(raw_item, requested_code):
                    continue
                item = model_type.model_validate(raw_item)
                if sampled and not hot_money_name_matches(item.name, requested_name):
                    continue
                day = parse_date_text(item.trade_date)
                if day is not None and start <= day <= end:
                    items.append(item.model_copy(update={"code": scoped_stock_item_code(raw_item), "trade_date": day.isoformat()}))
            return items

        handlers = {
            handler_name: lambda instance: lambda: fetch(instance.package_id),
        }
        request_builder = _build_named_event_requests if capability_id == BLOCK_TRADES_CAPABILITY else lambda items: [] if items else [()]
        items, fallback = run_fallback_chain_with_report(
            capability_id, [], SCOPED_MARKET_EVENT_KEYS[capability_id], request_builder,
            SourceInstanceExecutor(self._settings).build_steps(capability_id, handlers, order),
            self._settings.get_contract_source_order(capability_id, order),
        )
        items = sorted(items, key=sort_key)
        report = ContractReport.from_fallback_report(capability_id, fallback)
        if not items:
            return items, report.with_store_stats(miss=True)
        write = store_result(capability_id, store_identity, items, report, report.quarantine_count)
        return items, report.with_store_stats(miss=True, write=write.status == "write")

    def get_dragon_tiger(self, trade_date: str, start_date: str, end_date: str, code: str, limit: int) -> list[DragonTigerItem]:
        items, _ = self.get_dragon_tiger_with_report(trade_date, start_date, end_date, code, limit)
        return items[: ensure_limit(limit)]

    def get_dragon_tiger_with_report(
        self, trade_date: str, start_date: str, end_date: str, code: str, limit: int, *, refresh: bool = False,
    ) -> tuple[list[DragonTigerItem], ContractReport]:
        return self._get_scoped_market_event(
            DRAGON_TIGER_CAPABILITY, "get_dragon_tiger", DragonTigerItem,
            lambda item: (item.trade_date, item.code, item.reason),
            ("tushare", "akshare", "efinance"), trade_date, start_date, end_date, code, limit, refresh=refresh,
        )

    def get_dragon_tiger_institutions(self, trade_date: str, start_date: str, end_date: str, code: str, limit: int) -> list[DragonTigerInstitutionItem]:
        items, _ = self.get_dragon_tiger_institutions_with_report(trade_date, start_date, end_date, code, limit)
        return items[: ensure_limit(limit)]

    def get_dragon_tiger_institutions_with_report(
        self, trade_date: str, start_date: str, end_date: str, code: str, limit: int, *, refresh: bool = False,
    ) -> tuple[list[DragonTigerInstitutionItem], ContractReport]:
        return self._get_scoped_market_event(
            DRAGON_TIGER_INSTITUTIONS_CAPABILITY, "get_dragon_tiger_institutions", DragonTigerInstitutionItem,
            lambda item: (item.trade_date, item.code),
            ("tushare", "akshare"), trade_date, start_date, end_date, code, limit, refresh=refresh,
        )

    def get_hot_money(self, name: str, tag: str, limit: int, offset: int) -> list[HotMoneyProfileItem]:
        store_identity = {"name": name, "tag": tag, "limit": limit, "offset": offset}
        handlers = {
            "get_hot_money_profiles": lambda instance: lambda: _source_package_call(instance.package_id, "get_hot_money_profiles", name),
        }
        items = self._store_list(
            "markets.participants.hot_money",
            store_identity,
            HotMoneyProfileItem,
            ("name",),
            ("name",),
            lambda: self._source_list("markets.participants.hot_money", handlers, ("tushare",), ("name",)),
            _payloads_with_as_of_date,
        )
        if tag:
            items = [item for item in items if item.tag == tag]
        return items[offset: offset + ensure_limit(limit)]

    def get_hot_money_details(self, trade_date: str, start_date: str, end_date: str, name: str, limit: int, offset: int) -> list[HotMoneyDetailItem]:
        items, _ = self.get_hot_money_details_with_report(trade_date, start_date, end_date, name, limit, offset)
        return items[offset: offset + limit]

    def get_hot_money_details_with_report(
        self, trade_date: str, start_date: str, end_date: str, name: str, limit: int, offset: int, *, refresh: bool = False,
    ) -> tuple[list[HotMoneyDetailItem], ContractReport]:
        if offset < 0:
            raise ValueError("offset 不能为负数")
        return self._get_scoped_market_event(
            HOT_MONEY_DETAILS_CAPABILITY, "get_hot_money_details", HotMoneyDetailItem,
            lambda item: (item.trade_date, item.name, item.code),
            ("tushare",), trade_date, start_date, end_date, name, limit, refresh=refresh,
        )

    def get_open_auctions(self, codes: str, trade_date: str) -> list[AuctionItem]:
        items, _ = self.get_open_auctions_with_report(codes, trade_date, allow_unproved_native=True)
        return items

    def get_open_auctions_with_report(
        self, codes: str, trade_date: str, *, refresh: bool = False, allow_unproved_native: bool = False,
    ) -> tuple[list[AuctionItem], ContractReport]:
        requested = open_auction_codes(codes)
        day = open_auction_trade_date(trade_date or _today_text())
        capability = OPEN_AUCTIONS_CAPABILITY
        identity = {"trade_date": day, "market_scope": STOCK_FINANCIAL_MARKET_SCOPE}
        if requested:
            scope = {"codes": requested}
        else:
            scope = {"sample_scope": OPEN_AUCTION_SAMPLE_SCOPE}
        cached: list[AuctionItem] = []
        report = ContractReport.empty(capability)
        if not refresh:
            cached, read = load_store_result(capability, {**identity, **scope}, AuctionItem)
            if read.hit:
                return cached, report.with_store_stats(hit=True)

        reject_in_strict_public_read(f"provider_request:{capability}")
        if not requested:
            if allow_unproved_native:
                direct, direct_report = self._native_open_auctions((), day)
                if direct:
                    return direct, direct_report.with_store_stats(miss=True)
            return self._derive_open_auction_sample(day, {**identity, **scope})

        already_proved = {item.code for item in cached}
        missing = tuple(code for code in requested if code not in already_proved)
        fresh, report = self._native_open_auctions(missing, day)
        by_code: dict[str, list[AuctionItem]] = {}
        for item in fresh:
            by_code.setdefault(item.code, []).append(item)
        for code, items in by_code.items():
            written = store_result(capability, {**identity, "code": code}, items, report)
            if written.status == "write":
                already_proved.add(code)
        items = sorted([*cached, *fresh], key=lambda item: (item.code, item.auction_time))
        return items, report.with_store_stats(miss=True, write=already_proved == set(requested))

    def _native_open_auctions(
        self, requested: tuple[str, ...], day: str,
    ) -> tuple[list[AuctionItem], ContractReport]:
        capability = OPEN_AUCTIONS_CAPABILITY
        handler = "get_market_open_auctions"
        order = ("tushare", "akshare")

        def fetch(package_id: str, selection: tuple[str, ...]) -> list[AuctionItem]:
            result = []
            for raw in _source_package_call(package_id, handler, ",".join(selection), day):
                if isinstance(raw, AuctionItem):
                    payload = vars(raw)
                elif isinstance(raw, Mapping):
                    payload = dict(raw)
                else:
                    continue
                if not open_auction_row_in_scope(payload, day):
                    continue
                code = scoped_stock_item_code(payload)
                if not selection or code in selection:
                    result.append(AuctionItem(**{**payload, "code": code, "trade_date": day}))
            return result

        def missing(items: list[AuctionItem]) -> list[tuple[tuple[str, ...]]]:
            if not requested:
                return [] if items else [((),)]
            found = {item.code for item in items}
            remaining = tuple(code for code in requested if code not in found)
            return [(remaining,)] if remaining else []

        items, fallback = run_fallback_chain_with_report(
            capability, [], SCOPED_MARKET_EVENT_KEYS[capability], missing,
            SourceInstanceExecutor(self._settings).build_steps(
                capability, {handler: lambda instance: lambda selection: fetch(instance.package_id, selection)}, order,
            ),
            self._settings.get_contract_source_order(capability, order),
        )
        return sorted(items, key=lambda item: (item.code, item.auction_time)), ContractReport.from_fallback_report(capability, fallback)

    @staticmethod
    def _derive_open_auction_sample(day: str, identity: dict[str, object]) -> tuple[list[AuctionItem], ContractReport]:
        from quotemux.store.runtime import get_postgres_cache_store

        capability = OPEN_AUCTIONS_CAPABILITY
        inputs = get_postgres_cache_store().open_auction_sample_inputs(day)
        if inputs is None:
            return [], ContractReport.empty(capability).with_store_stats(miss=True)
        roster, observations, provenance = inputs
        derive = load_installed_derived_core_handler(capability, OPEN_AUCTION_SAMPLE_HANDLER)
        items = derive(day, roster, observations)
        report = ContractReport.empty(capability, "derived_core", bool(items))
        if not items:
            return [], report.with_store_stats(miss=True)
        write = store_result(capability, {**identity, "auction_sample_inputs": provenance}, items, report)
        return items, report.with_store_stats(miss=True, write=write.status == "write")

    def get_sessions(self, codes: str) -> list[TradingSessionItem]:
        items, _ = self.get_sessions_with_report(codes)
        return items

    def get_sessions_with_report(self, codes: str, *, refresh: bool = False) -> tuple[list[TradingSessionItem], ContractReport]:
        capability = TRADING_SESSIONS_CAPABILITY
        requested = trading_session_codes(codes)
        report = ContractReport.empty(capability)
        if not requested:
            reject_in_strict_public_read(f"provider_request:{capability}")
            return [], report.with_store_stats(miss=True)
        identity = {"codes": requested, "market_scope": STOCK_FINANCIAL_MARKET_SCOPE}
        cached: list[TradingSessionItem] = []
        if not refresh:
            cached, read = load_store_result(capability, identity, TradingSessionItem)
            if read.hit:
                return cached, report.with_store_stats(hit=True)
        reject_in_strict_public_read(f"provider_request:{capability}")

        found = {item.code for item in cached}
        missing = tuple(code for code in requested if code not in found)
        handler = "get_market_sessions"
        order = ("tushare",)

        def fetch(package_id: str) -> list[TradingSessionItem]:
            observations = _source_package_call(package_id, handler, ",".join(missing))
            payloads = trading_session_payloads(observations, missing)
            return [] if payloads is None else [TradingSessionItem(**row) for row in payloads]

        handlers = {
            handler: lambda instance: lambda: fetch(instance.package_id),
        }
        items, fallback = run_fallback_chain_with_report(
            capability, [], TRADING_SESSION_KEYS, lambda current: [] if current else [()],
            SourceInstanceExecutor(self._settings).build_steps(capability, handlers, order),
            self._settings.get_contract_source_order(capability, order),
        )
        report = ContractReport.from_fallback_report(capability, fallback)
        if not items:
            return cached, report.with_store_stats(miss=True)
        written = store_result(capability, {**identity, "codes": missing}, items, report)
        return (
            sorted([*cached, *items], key=lambda item: (item.code, item.start_time)),
            replace(report.with_store_stats(miss=True), store_write_count=written.coverage_count if written.status == "write" else 0),
        )
