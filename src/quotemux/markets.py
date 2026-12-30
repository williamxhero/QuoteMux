from __future__ import annotations

from contextvars import ContextVar
from dataclasses import replace
from datetime import datetime, timedelta

from platform_models import (
    AuctionItem,
    BlockTradeItem,
    ConnectActiveTop10Item,
    ConnectCapitalFlowItem,
    ConnectQuotaItem,
    DragonTigerInstitutionItem,
    DragonTigerItem,
    HotMoneyDetailItem,
    HotMoneyProfileItem,
    MarketCapitalFlowItem,
    TradingCalendarItem,
    TradingSessionItem,
)
from quotemux.capabilities.inventory import package_orders
from quotemux.common import ensure_limit
from quotemux.fact_ref_writes import get_fact_ref_writer
from quotemux.infra.common import format_date_value, parse_date_text
from quotemux.local_store import get_local_trading_calendar
from quotemux.market_capital_flow import (
    MARKET_CAPITAL_FLOW_CAPABILITY,
    MARKET_CAPITAL_FLOW_GROSS_TAG,
    MARKET_CAPITAL_FLOW_NET_TAG,
    NativeMarketCapitalFlow,
    market_capital_flow_closed_days,
    market_capital_flow_identity,
    market_capital_flow_rows,
    market_capital_flow_today,
)
from quotemux.query_engine import CapabilityQuerySpec, execute_capability_query
from quotemux.reports import ContractReport
from quotemux.requests.markets import (
    NextTradingDaysRequest,
    PreviousTradingDaysRequest,
    TradingCalendarRequest,
    YearlyTradingCalendarRequest,
)
from quotemux.runtime_core.executor import (
    ProviderStep,
    SourceInstanceExecutor,
    run_fallback_chain_with_report,
)
from quotemux.settings import QuoteMuxSettings
from quotemux.source_packages.binding import source_binding_digest
from quotemux.source_packages.registry import get_default_source_package_registry
from quotemux.stock_scope import STOCK_FINANCIAL_MARKET_SCOPE
from quotemux.store import load_store_result, store_result
from quotemux.strict_read import is_strict_public_read, reject_in_strict_public_read
from quotemux.trading_sessions import (
    TRADING_SESSION_KEYS,
    TRADING_SESSIONS_CAPABILITY,
    trading_session_codes,
    trading_session_payloads,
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


def _capital_flow_report(report: ContractReport, winners: set[str]) -> ContractReport:
    hits = dict.fromkeys(report.source_request_counts, 0)
    instances = []
    for source in report.source_instance_reports:
        adopted = source.source_instance_id in winners
        if adopted:
            hits[source.package_id] += 1
        instances.append(replace(source, adopted=adopted))
    return replace(report, source_hit_counts=hits, source_instance_reports=tuple(instances))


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


def _dedupe_connect_flow_items(items: list[ConnectCapitalFlowItem]) -> list[ConnectCapitalFlowItem]:
    keyed_items = {(format_date_value(item.trade_date), item.market): item.model_copy(update={"trade_date": format_date_value(item.trade_date)}) for item in items}
    return [keyed_items[key] for key in sorted(keyed_items)]


def _connect_active_top10_needs_refresh(items: list[ConnectActiveTop10Item]) -> bool:
    return items == [] or any(item.market.startswith("northbound") and item.net_amount is None for item in items)


_CONNECT_FLOW = "markets.connect.capital_flow"
_SOURCE_LIST_MODEL_TYPE: ContextVar[type[object] | None] = ContextVar(
    "quotemux_market_source_list_model_type", default=None,
)


def _declared_capability_steps(
    settings: QuoteMuxSettings,
    capability_id: str,
    args: tuple[object, ...] = (),
    *,
    append_request: bool = False,
    trailing_args: tuple[object, ...] = (),
    model_type: type[object] | None = None,
) -> tuple[ProviderStep[object], ...]:
    reject_in_strict_public_read(f"capability_missing:{capability_id}")
    registry = get_default_source_package_registry()
    manifests = tuple(registry.list_packages())
    declared, _ = package_orders(manifests).get(capability_id, ((), ()))
    handlers = {}
    has_handler = getattr(registry, "has_handler", None)
    for manifest in manifests:
        if manifest.package_id not in declared:
            continue
        handler = manifest.get_handler_name_for_capability(capability_id)
        if (capability_id == "markets.trading.open_auctions"
                and manifest.package_id == "derived_core"
                and handler == "get_market_open_auction_sample"):
            continue
        if has_handler is not None and not has_handler(manifest.package_id, handler):
            continue

        def build_fetcher(instance, name=handler):
            if append_request:
                def fetcher(*request):
                    return _source_package_call(
                        instance.package_id, name, *args, *request, *trailing_args,
                    )
            else:
                def fetcher():
                    return _source_package_call(instance.package_id, name, *args)
            if model_type is None:
                return fetcher

            def fetch_checked(*request):
                rows = fetcher(*request)
                if not isinstance(rows, list) or any(not isinstance(row, model_type) for row in rows):
                    raise ValueError("invalid source result model contract")
                return rows

            return fetch_checked

        handlers[manifest.package_id] = (handler, build_fetcher)
    return SourceInstanceExecutor(settings).build_steps(capability_id, handlers, declared)


def _connect_flow_steps(
    settings: QuoteMuxSettings, trade_date: str, start_date: str, end_date: str,
) -> tuple[ProviderStep[ConnectCapitalFlowItem], ...]:
    return _declared_capability_steps(
        settings, _CONNECT_FLOW, (trade_date, start_date, end_date),
    )


_CONNECT_ACTIVE_TOP10 = "markets.connect.active_top10"


def _connect_active_top10_steps(
    settings: QuoteMuxSettings, args: tuple[object, ...],
) -> tuple[ProviderStep[ConnectActiveTop10Item], ...]:
    return _declared_capability_steps(settings, _CONNECT_ACTIVE_TOP10, args)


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
        def fetch_typed() -> list[object]:
            token = _SOURCE_LIST_MODEL_TYPE.set(model_type)
            try:
                try:
                    items = list(fetcher())
                except TypeError as exc:
                    raise ValueError("invalid source result model contract") from exc
                if any(not isinstance(item, model_type) for item in items):
                    raise ValueError("invalid source result model contract")
                return items
            finally:
                _SOURCE_LIST_MODEL_TYPE.reset(token)

        items, _ = execute_capability_query(
            CapabilityQuerySpec(
                capability_id=capability_id,
                store_identity=store_identity,
                model_type=model_type,
                key_fields=unique_fields,
                sort_fields=sort_fields,
                request_builder=lambda current_items: [()] if current_items == [] else [],
                provider_steps=(ProviderStep(name="provider", fetcher=fetch_typed),),
                source_order=("provider",),
                payload_builder=payload_builder,
                source_binding=lambda: source_binding_digest(self._settings, capability_id),
            )
        )
        return list(items)

    def _source_list(
        self, capability_id: str, args: tuple[object, ...], key_fields: tuple[str, ...],
    ) -> list[object]:
        steps = _declared_capability_steps(
            self._settings, capability_id, args, model_type=_SOURCE_LIST_MODEL_TYPE.get(),
        )
        items, _ = run_fallback_chain_with_report(
            capability_id, [], key_fields,
            lambda current_items: [()] if current_items == [] else [],
            steps, tuple(step.step_id for step in steps),
        )
        return items

    def get_main_capital_flow(self, trade_date: str, start_date: str, end_date: str) -> list[MarketCapitalFlowItem]:
        """Return native Shanghai/Shenzhen net amounts in yuan.

        Optional gross amounts summarize the same source's observed rows.
        They do not certify full-market stock coverage.
        """
        return self.get_main_capital_flow_with_report(trade_date, start_date, end_date)[0]

    def get_main_capital_flow_with_report(
        self, trade_date: str, start_date: str, end_date: str, *, refresh: bool = False,
    ) -> tuple[list[MarketCapitalFlowItem], ContractReport]:
        capability = MARKET_CAPITAL_FLOW_CAPABILITY
        today = market_capital_flow_today().isoformat()
        request = {"trade_date": trade_date, "start_date": start_date, "end_date": end_date}
        identity = market_capital_flow_identity(request, datetime.fromisoformat(today).date())
        start, end = identity["start_date"], identity["end_date"]
        cached, read = load_store_result(capability, identity, MarketCapitalFlowItem)
        closed = {d for d in read.provenance.get("closed_days", ()) if start <= d <= min(end, today)}
        span = (datetime.fromisoformat(end) - datetime.fromisoformat(start)).days + 1
        existing = market_capital_flow_rows(cached, start, min(end, today), closed)
        empty = ContractReport.empty(capability)
        # A cold SDK query retains the native lookback even on a weekend.
        # Strict and explicit requests only inspect their requested dates.
        native_window = not any(request.values()) and not refresh and not existing and not is_strict_public_read()
        if (read.hit and not native_window and len(existing) + len(closed) == span
                and (not refresh or len(closed) == span)):
            return [existing[d] for d in sorted(existing)], empty.with_store_stats(hit=True)
        reject_in_strict_public_read(f"market_capital_flow_missing:{capability}")
        if start > today:
            return [], replace(empty, degraded=True).with_store_stats(miss=True)
        if refresh or not read.partial_hit:
            existing = {}
        args = ("", "", "") if native_window else (start, "", "") if trade_date else ("", start, min(end, today))
        registry = get_default_source_package_registry()

        def fetch(instance, handler: str) -> list[NativeMarketCapitalFlow]:
            current = get_default_source_package_registry()
            manifest = current.get_manifest(instance.package_id)
            if (MARKET_CAPITAL_FLOW_NET_TAG not in manifest.capability_tags
                    or manifest.get_handler_name_for_capability(capability) != handler
                    or handler not in manifest.list_handler_names()):
                raise ValueError("market capital flow declaration changed before dispatch")
            observations = current.get_handler(instance.package_id, handler)(*args)
            if not isinstance(observations, (list, tuple)):
                raise ValueError("invalid market capital flow response")
            days = market_capital_flow_rows(
                observations, "" if native_window else start, min(end, today), closed,
                include_gross=MARKET_CAPITAL_FLOW_GROSS_TAG in manifest.capability_tags,
            )
            if native_window and days:
                for day in market_capital_flow_closed_days(min(days), max(days)):
                    days.pop(day, None)
            return [
                NativeMarketCapitalFlow(**item.model_dump(), source_instance_id=instance.instance_id)
                for day, item in days.items() if day not in existing
            ]

        handlers = {}
        for manifest in registry.list_packages():
            if MARKET_CAPITAL_FLOW_NET_TAG in manifest.capability_tags and manifest.supports_capability(capability):
                name = manifest.get_handler_name_for_capability(capability)
                if name in manifest.list_handler_names():
                    handlers[name] = lambda instance, handler=name: lambda: fetch(instance, handler)
        declared, _ = package_orders(tuple(registry.list_packages())).get(capability, ((), ()))
        steps = SourceInstanceExecutor(self._settings).build_steps(capability, handlers, declared or self._settings.enabled_sources)
        steps = tuple(step for step in steps if MARKET_CAPITAL_FLOW_NET_TAG in registry.get_manifest(step.name).capability_tags)
        if not steps:
            return [existing[d] for d in sorted(existing)], replace(empty, degraded=True).with_store_stats(miss=True)

        def missing(items: list[NativeMarketCapitalFlow]) -> list[tuple[object, ...]]:
            if native_window:
                return [] if items else [()]
            seen = existing.keys() | closed | {item.trade_date for item in items}
            return [] if len(seen) == span else [()]

        # Keep provider rows separate through all merge strategies. An optional
        # gross amount from a second instance must never fill a native net row.
        observations, fallback = run_fallback_chain_with_report(
            capability, [], ("source_instance_id", "trade_date"), missing, steps,
            tuple(step.step_id for step in steps) if self._settings.enabled_sources else (),
            daily_observations=True,
        )
        report = ContractReport.from_fallback_report(capability, fallback)
        groups: dict[str, list[MarketCapitalFlowItem]] = {}
        for item in observations:
            if item.trade_date in existing:
                continue
            row = MarketCapitalFlowItem(**item.model_dump(exclude={"source_instance_id"}))
            existing[row.trade_date] = row
            groups.setdefault(item.source_instance_id, []).append(row)
        if native_window and existing:
            identity = {**identity, "start_date": min(existing), "end_date": max(existing)}
        writes = 0
        for owner, rows in groups.items():
            result = store_result(capability, identity, rows, _capital_flow_report(report, {owner}))
            if result.status == "write":
                writes += result.coverage_count
        complete = bool(groups) and writes == sum(map(len, groups.values()))
        if not native_window:
            complete = complete and len(existing) + len(closed) == span
        report = _capital_flow_report(report, set(groups)).with_store_stats(miss=True)
        return [existing[d] for d in sorted(existing)], replace(report, degraded=not complete, store_write_count=writes)

    def get_trading_calendar(self, request: TradingCalendarRequest) -> list[TradingCalendarItem]:
        items, _ = self.get_trading_calendar_with_report(request)
        return items

    def get_trading_calendar_with_report(self, request: TradingCalendarRequest) -> tuple[list[TradingCalendarItem], ContractReport]:
        actual_start, actual_end = _resolve_calendar_range(request.start_date, request.end_date)
        local_items = get_local_trading_calendar(request.exchange, actual_start, actual_end, None)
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
        merged_items, report = execute_capability_query(
            CapabilityQuerySpec(
                capability_id="markets.calendar.trading",
                store_identity=store_identity,
                model_type=TradingCalendarItem,
                key_fields=("exchange", "trade_date"),
                sort_fields=("trade_date",),
                request_builder=lambda items: [(actual_start, actual_end)] if items == [] else _build_missing_calendar_ranges(actual_start, actual_end, {item.trade_date for item in items}),
                provider_steps=lambda: _declared_capability_steps(
                    self._settings, "markets.calendar.trading", (request.exchange,),
                    append_request=True, trailing_args=(None,),
                ),
                source_order=self._settings.contract_source_orders.get("markets.calendar.trading") or None,
                base_items=local_items,
                base_source_name="ref.trade_calendar",
                fact_ref_writer=get_fact_ref_writer("markets.calendar.trading"),
            )
        )
        if request.is_open is not None:
            merged_items = [item for item in merged_items if item.is_open == request.is_open]
        return sorted(merged_items, key=lambda item: item.trade_date), report

    def get_previous_trading_days(self, request: PreviousTradingDaysRequest) -> list[TradingCalendarItem]:
        capability = "markets.calendar.trading.previous"
        steps = _declared_capability_steps(self._settings, capability, (request.exchange, request.trade_date, request.n))
        items, _ = run_fallback_chain_with_report(capability, [], ("exchange", "trade_date"), lambda rows: [()] if rows == [] else [], steps)
        return [item for item in items if isinstance(item, TradingCalendarItem)]

    def get_next_trading_days(self, request: NextTradingDaysRequest) -> list[TradingCalendarItem]:
        capability = "markets.calendar.trading.next"
        steps = _declared_capability_steps(self._settings, capability, (request.exchange, request.trade_date, request.n))
        items, _ = run_fallback_chain_with_report(capability, [], ("exchange", "trade_date"), lambda rows: [()] if rows == [] else [], steps)
        return [item for item in items if isinstance(item, TradingCalendarItem)]

    def get_yearly_trading_calendar(self, request: YearlyTradingCalendarRequest) -> list[TradingCalendarItem]:
        capability = "markets.calendar.trading.yearly"
        steps = _declared_capability_steps(self._settings, capability, (request.exchange, request.start_year, request.end_year))
        items, _ = run_fallback_chain_with_report(capability, [], ("exchange", "trade_date"), lambda rows: [()] if rows == [] else [], steps)
        return [item for item in items if isinstance(item, TradingCalendarItem)]

    def get_connect_capital_flow(self, trade_date: str, start_date: str, end_date: str) -> list[ConnectCapitalFlowItem]:
        store_identity = {"trade_date": trade_date, "start_date": start_date, "end_date": end_date}
        items, _ = execute_capability_query(
            CapabilityQuerySpec(
                capability_id=_CONNECT_FLOW,
                store_identity=store_identity,
                model_type=ConnectCapitalFlowItem,
                key_fields=("market", "trade_date"),
                sort_fields=("trade_date", "market"),
                request_builder=lambda current_items: _build_connect_flow_requests(current_items, trade_date, start_date, end_date),
                provider_steps=lambda: _connect_flow_steps(self._settings, trade_date, start_date, end_date),
                source_order=self._settings.contract_source_orders.get(_CONNECT_FLOW) or None,
                report_adopted_instances=True,
            )
        )
        return _dedupe_connect_flow_items(items)

    def get_connect_quotas(self, trade_date: str, start_date: str, end_date: str, market_type: str) -> list[ConnectQuotaItem]:
        store_identity = {"trade_date": trade_date, "start_date": start_date, "end_date": end_date, "market_type": market_type}
        return self._store_list(
            "markets.connect.quotas",
            store_identity,
            ConnectQuotaItem,
            ("market", "trade_date"),
            ("trade_date", "market"),
            lambda: self._source_list("markets.connect.quotas", (trade_date, start_date, end_date, market_type), ("market", "trade_date")),
        )

    def get_connect_active_top10(self, trade_date: str, start_date: str, end_date: str, market_type: str, limit: int) -> list[ConnectActiveTop10Item]:
        capability = _CONNECT_ACTIVE_TOP10
        store_identity = {"trade_date": trade_date, "start_date": start_date, "end_date": end_date, "market_type": market_type, "limit": limit}
        items, _ = execute_capability_query(
            CapabilityQuerySpec(
                capability_id=capability,
                store_identity=store_identity,
                model_type=ConnectActiveTop10Item,
                key_fields=("market", "trade_date", "code", "rank"),
                sort_fields=("trade_date", "market", "rank", "code"),
                request_builder=lambda current_items: [()] if _connect_active_top10_needs_refresh(current_items) else [],
                provider_steps=lambda: _connect_active_top10_steps(
                    self._settings,
                    (trade_date, start_date, end_date, market_type, ensure_limit(limit)),
                ),
                source_order=self._settings.contract_source_orders.get(capability) or None,
                report_adopted_instances=True,
            )
        )
        return list(items)[: ensure_limit(limit)]

    def get_block_trades(self, trade_date: str, start_date: str, end_date: str, code: str, limit: int) -> list[BlockTradeItem]:
        store_identity = {"trade_date": trade_date, "start_date": start_date, "end_date": end_date, "code": code, "limit": limit}
        items, _ = execute_capability_query(
            CapabilityQuerySpec(
                capability_id="markets.events.block_trades",
                store_identity=store_identity,
                model_type=BlockTradeItem,
                key_fields=("trade_date", "code", "buyer", "seller"),
                sort_fields=("trade_date", "code", "buyer", "seller"),
                request_builder=_build_named_event_requests,
                provider_steps=lambda: _declared_capability_steps(
                    self._settings, "markets.events.block_trades",
                    (trade_date, start_date, end_date, code, ensure_limit(limit)),
                ),
                source_order=self._settings.contract_source_orders.get("markets.events.block_trades") or None,
            )
        )
        return list(items)[: ensure_limit(limit)]

    def get_dragon_tiger(self, trade_date: str, start_date: str, end_date: str, code: str, limit: int) -> list[DragonTigerItem]:
        store_identity = {"trade_date": trade_date, "start_date": start_date, "end_date": end_date, "code": code, "limit": limit}
        items = self._store_list(
            "markets.participants.dragon_tiger",
            store_identity,
            DragonTigerItem,
            ("trade_date", "code", "reason"),
            ("trade_date", "code", "reason"),
            lambda: self._source_list("markets.participants.dragon_tiger", (trade_date, start_date, end_date, code, ensure_limit(limit)), ("trade_date", "code", "reason")),
        )
        return items[: ensure_limit(limit)]

    def get_dragon_tiger_institutions(self, trade_date: str, start_date: str, end_date: str, code: str, limit: int) -> list[DragonTigerInstitutionItem]:
        store_identity = {"trade_date": trade_date, "start_date": start_date, "end_date": end_date, "code": code, "limit": limit}
        items = self._store_list(
            "markets.participants.dragon_tiger.institutions",
            store_identity,
            DragonTigerInstitutionItem,
            ("trade_date", "code", "institution_count"),
            ("trade_date", "code"),
            lambda: self._source_list("markets.participants.dragon_tiger.institutions", (trade_date, start_date, end_date, code, ensure_limit(limit)), ("trade_date", "code", "institution_count")),
        )
        return items[: ensure_limit(limit)]

    def get_hot_money(self, name: str, tag: str, limit: int, offset: int) -> list[HotMoneyProfileItem]:
        store_identity = {"name": name, "tag": tag, "limit": limit, "offset": offset}
        items = self._store_list(
            "markets.participants.hot_money",
            store_identity,
            HotMoneyProfileItem,
            ("name",),
            ("name",),
            lambda: self._source_list("markets.participants.hot_money", (name,), ("name",)),
            _payloads_with_as_of_date,
        )
        if tag:
            items = [item for item in items if item.tag == tag]
        return items[offset: offset + ensure_limit(limit)]

    def get_hot_money_details(self, trade_date: str, start_date: str, end_date: str, name: str, limit: int, offset: int) -> list[HotMoneyDetailItem]:
        store_identity = {"trade_date": trade_date, "start_date": start_date, "end_date": end_date, "name": name, "limit": limit, "offset": offset}
        actual_limit = ensure_limit(limit)
        items = self._store_list(
            "markets.participants.hot_money.details",
            store_identity,
            HotMoneyDetailItem,
            ("trade_date", "name", "code"),
            ("trade_date", "name", "code"),
            lambda: self._source_list("markets.participants.hot_money.details", (trade_date, start_date, end_date, name, actual_limit), ("trade_date", "name", "code")),
        )
        return items[offset: offset + actual_limit]

    def get_open_auctions(self, codes: str, trade_date: str) -> list[AuctionItem]:
        store_identity = {"code": codes, "trade_date": trade_date}
        items = self._store_list(
            "markets.trading.open_auctions",
            store_identity,
            AuctionItem,
            ("code", "trade_date", "auction_time", "session"),
            ("trade_date", "code", "auction_time"),
            lambda: self._source_list("markets.trading.open_auctions", (codes, trade_date), ("code", "trade_date", "auction_time", "session")),
        )
        if items != [] or codes.strip() != "":
            return items
        candidate_codes = list(dict.fromkeys(item.code for item in self.get_dragon_tiger(trade_date, "", "", "", 200) if item.code != ""))
        fallback_items: list[AuctionItem] = []
        seen_keys: set[tuple[str, str, str, str]] = set()
        for candidate_code in candidate_codes:
            cached_items, _ = load_store_result("markets.trading.open_auctions", {"code": candidate_code, "trade_date": trade_date}, AuctionItem)
            for item in cached_items:
                key = (item.code, item.trade_date, item.auction_time, item.session)
                if key not in seen_keys:
                    seen_keys.add(key)
                    fallback_items.append(item)
        return fallback_items

    def get_sessions(self, codes: str) -> list[TradingSessionItem]:
        return self.get_sessions_with_report(codes)[0]

    def get_sessions_with_report(self, codes: str, *, refresh: bool = False) -> tuple[list[TradingSessionItem], ContractReport]:
        capability = TRADING_SESSIONS_CAPABILITY
        requested = trading_session_codes(codes)
        report = ContractReport.empty(capability)
        if not requested:
            reject_in_strict_public_read(f"session_sample_missing:{capability}")
            return [], replace(report, degraded=True).with_store_stats(miss=True)
        identity = {"codes": requested, "market_scope": STOCK_FINANCIAL_MARKET_SCOPE}
        cached: list[TradingSessionItem] = []
        if not refresh:
            rows, read = load_store_result(capability, identity, TradingSessionItem)
            if read.hit and (payloads := trading_session_payloads(rows, requested)):
                return [TradingSessionItem(**row) for row in payloads], report.with_store_stats(hit=True)
            if not read.hit and read.partial_hit and rows:
                partial = tuple(sorted({item.code for item in rows}))
                if set(partial) < set(requested) and (payloads := trading_session_payloads(rows, partial)):
                    cached = [TradingSessionItem(**row) for row in payloads]
        reject_in_strict_public_read(f"session_sample_missing:{capability}")

        found = {item.code for item in cached}
        missing = tuple(code for code in requested if code not in found)
        registry = get_default_source_package_registry()

        def fetch(package_id: str, handler: str) -> list[TradingSessionItem]:
            active_registry = get_default_source_package_registry()
            manifest = active_registry.get_manifest(package_id)
            if manifest.get_handler_name_for_capability(capability) != handler or handler not in manifest.list_handler_names():
                raise ValueError("session handler changed before dispatch")
            observations = active_registry.get_handler(package_id, handler)(",".join(missing))
            payloads = trading_session_payloads(observations, missing)
            if observations and not payloads:
                raise ValueError("invalid trading session sample")
            return [TradingSessionItem(**row) for row in payloads or ()]

        handlers = {}
        for manifest in registry.list_packages():
            if manifest.supports_capability(capability):
                name = manifest.get_handler_name_for_capability(capability)
                if name in manifest.list_handler_names():
                    handlers[name] = lambda instance, handler=name: lambda: fetch(instance.package_id, handler)
        declared, _ = package_orders(tuple(registry.list_packages())).get(capability, ((), ()))
        steps = SourceInstanceExecutor(self._settings).build_steps(capability, handlers, declared or self._settings.enabled_sources)
        if not steps:
            return cached, replace(report, degraded=True).with_store_stats(miss=True)
        items, fallback = run_fallback_chain_with_report(
            capability, [], TRADING_SESSION_KEYS, lambda current: [] if current else [()],
            steps, tuple(step.step_id for step in steps) if self._settings.enabled_sources else (),
        )
        report = ContractReport.from_fallback_report(capability, fallback, degraded=not items)
        if not items:
            return cached, report.with_store_stats(miss=True)
        report = replace(report, source_instance_reports=tuple(
            replace(instance, adopted=step.provider_hit)
            for instance, step in zip(report.source_instance_reports, fallback.steps, strict=True)
        ))
        written = store_result(capability, {**identity, "codes": missing}, items, report)
        return (
            sorted([*cached, *items], key=lambda item: (item.code, item.start_time)),
            replace(report.with_store_stats(miss=True), store_write_count=written.coverage_count if written.status == "write" else 0),
        )
