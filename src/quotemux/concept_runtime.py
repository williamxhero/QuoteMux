from __future__ import annotations

from collections import Counter
from time import perf_counter
from typing import Literal
from datetime import timedelta

from platform_models import BoardCatalogItem, BoardCategoryItem, BoardMemberHistoryItem, BoardMemberItem, BoardMoneyFlowItem, BoardQuoteItem, ConceptCatalogItem, ConceptCategoryItem, ConceptMemberHistoryItem, ConceptMemberItem, ConceptMoneyFlowItem, ConceptQuoteItem
from quotemux.capabilities.inventory import package_orders
from quotemux.infra.common import format_date_value, parse_date_text
from quotemux.infra.db.reference_reads import load_derivable_concept_ids_frame
from quotemux.common import MARKET_DAILY_SNAPSHOT_LIMIT, build_missing_expected_date_ranges, ensure_limit, has_enough_stock_quote_rows, trim_items_per_key
from quotemux.concepts import ConceptBoardAlias, QuoteMuxConcepts, is_concept_id
from quotemux.scoped_concept_reports import ScopedConceptReport, ScopedConceptReportUnavailable, load_scoped_concept_report
from quotemux.fact_ref_writes import write_scoped_concept_quotes
from quotemux.fact_ref_writes import get_fact_ref_writer
from quotemux.local_store import get_local_concept_daily_snapshot, get_local_concept_member_history, get_local_concept_members, get_local_concept_quotes
from quotemux.provider_timeout.runtime import run_provider_request
from quotemux.query_engine import CapabilityQuerySpec, execute_capability_query
from quotemux.runtime_core.executor import SourceInstanceExecutor
from quotemux.source_packages.registry import get_default_source_package_registry
from quotemux.strict_read import StrictReadViolation, is_strict_public_read, reject_in_strict_public_read
from quotemux.settings import QuoteMuxSettings
from quotemux.config_runtime.models import SourceInstanceConfig
from quotemux.reports import ContractReport, SourceInstanceReport
from quotemux.store import load_store_result, store_result


CONCEPT_CATALOG_SOURCE_ORDER = ("crawler_provider", "tushare", "akshare")
CONCEPT_MEMBERS_SOURCE_ORDER = ("crawler_provider", "derived_core", "tushare", "akshare")
CONCEPT_MEMBER_HISTORY_SOURCE_ORDER = ("tushare", "akshare")
CONCEPT_QUOTES_SOURCE_ORDER = ("crawler_provider", "derived_core", "tushare", "efinance", "akshare")
CONCEPT_MONEY_FLOW_SOURCE_ORDER = ("akshare", "tushare", "derived_core")
CONCEPT_MONEY_FLOW_SNAPSHOT_SOURCE_ORDER = ("akshare", "tushare", "derived_core")
CONCEPT_CATEGORIES_SOURCE_ORDER = ("tushare", "akshare")
CRAWLER_PROVIDER_CONCEPT_TYPES = {"ths", "em"}
DERIVED_CONCEPT_SNAPSHOT_BATCH_SIZE = 100


def _source_package_call(package_id: str, handler_name: str, *args: object) -> object:
    handler = get_default_source_package_registry().get_handler(package_id, handler_name)
    return handler(*args)


def _capability_instances(settings: QuoteMuxSettings, capability: str, fallback: tuple[str, ...]):
    contract_orders = getattr(settings, "contract_source_orders", {})
    if capability in contract_orders and contract_orders[capability] == ():
        return
    registry = get_default_source_package_registry()
    list_packages = getattr(registry, "list_packages", None)
    if list_packages is not None:
        manifests = tuple(list_packages())
        declared, _ = package_orders(manifests).get(capability, ((), ()))
        fallback = declared or fallback
    seen: set[str] = set()
    for instance in settings.get_contract_source_instances(capability, fallback):
        if not instance.enabled or not instance.instance_id or instance.instance_id in seen:
            continue
        seen.add(instance.instance_id)
        try:
            manifest = get_default_source_package_registry().get_manifest(instance.package_id)
            handler = manifest.get_handler_name_for_capability(capability)
        except KeyError:
            continue
        if handler:
            yield instance, handler


def _call_instance(settings: QuoteMuxSettings, capability: str, fallback: tuple[str, ...],
               planned: SourceInstanceConfig, handler_name: str, *args: object) -> object:
    registry = get_default_source_package_registry()
    handler = registry.get_handler(planned.package_id, handler_name)

    def binding() -> SourceInstanceConfig:
        current = next((item for item in settings.get_contract_source_instances(capability, fallback)
                        if item.enabled and item.instance_id == planned.instance_id
                        and item.package_id == planned.package_id), None)
        if current is None or current != planned:
            raise ScopedConceptReportUnavailable(f"{capability}: source binding changed")
        return current

    def fetch():
        # Timeout resolution and worker startup may cross a configuration reload.
        binding()
        return handler(*args)

    current = binding()
    return run_provider_request(
        capability, current.package_id, current.instance_id, handler_name, current,
        fetch, None,
    )


def _declared_source_order(capability: str, fallback: tuple[str, ...]) -> tuple[str, ...]:
    registry = get_default_source_package_registry()
    list_packages = getattr(registry, "list_packages", None)
    if list_packages is None:
        return fallback
    manifests = tuple(list_packages())
    declared, _ = package_orders(manifests).get(capability, ((), ()))
    return declared or fallback


class _FlowRun:
    """Keep provider attempts and the write receipt local to a single request."""

    def __init__(self, capability: str, capture: bool = False) -> None:
        self.capability = capability
        self.capture = capture
        self.written = 0
        self.attempts: dict[str, SourceInstanceReport] = {}
        self.hits: Counter[str] = Counter()

    def fetch(self, settings: QuoteMuxSettings, fallback: tuple[str, ...],
              instance: SourceInstanceConfig, handler: str, *args: object) -> object:
        start = perf_counter()
        failed = 0
        try:
            rows = _call_instance(settings, self.capability, fallback, instance, handler, *args)
            if isinstance(rows, list) and any(isinstance(row, BoardMoneyFlowItem) and _has_flow_amount(row) for row in rows):
                self.hits[instance.package_id] += 1
            return rows
        except (TimeoutError, ConnectionError):
            failed = 1
            raise
        finally:
            previous = self.attempts.get(instance.instance_id)
            count = 1 + (previous.request_count if previous else 0)
            errors = failed + (previous.error_count if previous else 0)
            elapsed = (perf_counter() - start) * 1000 + (previous.elapsed_ms if previous else 0)
            self.attempts[instance.instance_id] = SourceInstanceReport(
                instance.package_id, instance.instance_id, handler, count, count - errors, errors, round(elapsed, 3)
            )

    def persist(self, identity: dict[str, object], items: list[ConceptMoneyFlowItem]) -> None:
        if not items:
            return
        requests: Counter[str] = Counter()
        errors = 0
        for attempt in self.attempts.values():
            requests[attempt.package_id] += attempt.request_count
            errors += attempt.error_count
        report = ContractReport(
            contract_name=self.capability, source_request_counts=dict(requests),
            source_instance_reports=tuple(self.attempts.values()), source_hit_counts=dict(self.hits),
            source_error_count=errors, degraded=bool(errors),
        )
        receipt = store_result(self.capability, identity, items, report)
        if self.capture:
            if (receipt is None or receipt.status != "write" or receipt.row_count != len(items)
                    or receipt.coverage_count <= 0):
                raise ScopedConceptReportUnavailable(f"{self.capability}: incomplete cache write")
            self.written = receipt.coverage_count


def require_complete_concept_report(report: ScopedConceptReport) -> None:
    if report.missing_keys:
        sample = ", ".join(f"{day}/{concept_id}" for day, concept_id in report.missing_keys[:10])
        raise ScopedConceptReportUnavailable(
            f"沪深概念结果覆盖不完整: missing={len(report.missing_keys)} sample={sample}"
        )


def store_scoped_concept_quotes(items: list[ConceptQuoteItem]) -> int:
    if not items:
        return 0
    if not write_scoped_concept_quotes(items):
        raise ScopedConceptReportUnavailable("沪深概念日线观察未完整写入")
    return len(items)


def _concept_key(value: str) -> str:
    return value.strip().upper()


def _today_text() -> str:
    from datetime import datetime

    return datetime.now().strftime("%Y-%m-%d")


def _payloads_with_as_of_date(items: list[object]) -> list[dict[str, object]]:
    return [{**item.model_dump(), "as_of_date": _today_text()} for item in items if hasattr(item, "model_dump")]


def _concept_member_store_payloads(items: list[ConceptMemberItem], trade_date: str) -> list[dict[str, object]]:
    actual_date = format_date_value(trade_date) or _today_text()
    payloads = []
    for item in items:
        payload = item.model_dump()
        if payload.get("join_date", "") == "":
            payload["join_date"] = actual_date
        payloads.append(payload)
    return payloads


def _build_missing_date_ranges(start_date: str, end_date: str, existing_dates: set[str]) -> list[tuple[str, str]]:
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


def _build_missing_expected_date_ranges(expected_dates: list[str], existing_dates: set[str]) -> list[tuple[str, str]]:
    if expected_dates == []:
        return []
    items: list[tuple[str, str]] = []
    current_start = ""
    current_end = ""
    for expected_date in expected_dates:
        if expected_date in existing_dates:
            if current_start != "":
                items.append((current_start, current_end))
                current_start = ""
                current_end = ""
            continue
        if current_start == "":
            current_start = expected_date
        current_end = expected_date
    if current_start != "":
        items.append((current_start, current_end))
    return items


def _expected_trade_dates(start_date: str, end_date: str, settings: QuoteMuxSettings) -> list[str]:
    from quotemux.markets import QuoteMuxMarkets
    from quotemux.requests.markets import TradingCalendarRequest

    items = QuoteMuxMarkets(settings).get_trading_calendar(
        TradingCalendarRequest(exchange="SSE", start_date=start_date, end_date=end_date, is_open=True)
    )
    return [item.trade_date for item in items]


def _build_missing_quote_requests(concept_ids: list[str], items: list[ConceptQuoteItem], freq: str, trade_date: str, start_date: str, end_date: str, count: int | None, settings: QuoteMuxSettings) -> list[tuple[list[str], str, str]]:
    if trade_date == "" and start_date == "" and end_date == "" and count:
        if has_enough_stock_quote_rows(items, concept_ids, count, "concept_id"):
            return []
        missing_codes = [concept_id for concept_id in concept_ids if sum(1 for item in items if item.concept_id == concept_id) < count]
        return [(missing_codes, "", "")] if missing_codes else []
    actual_trade_date = format_date_value(trade_date)
    actual_start_date = actual_trade_date or format_date_value(start_date)
    actual_end_date = actual_trade_date or format_date_value(end_date)
    if actual_start_date == "" and actual_end_date == "":
        return [(concept_ids, "", "")] if items == [] else []
    if actual_start_date == "":
        actual_start_date = actual_end_date
    if actual_end_date == "":
        actual_end_date = actual_start_date
    expected_trade_dates = _expected_trade_dates(actual_start_date, actual_end_date, settings) if freq == "1d" else []
    grouped_ranges: dict[tuple[str, str], list[str]] = {}
    for concept_id in concept_ids:
        existing_dates = {item.trade_time for item in items if item.concept_id == concept_id and item.freq == freq and _has_complete_concept_quote_metrics(item)}
        missing_ranges = build_missing_expected_date_ranges(expected_trade_dates, existing_dates)
        if missing_ranges == [] and expected_trade_dates == []:
            missing_ranges = _build_missing_date_ranges(actual_start_date, actual_end_date, existing_dates)
        for missing_start, missing_end in missing_ranges:
            grouped_ranges.setdefault((missing_start, missing_end), []).append(concept_id)
    return [(range_codes, range_start, range_end) for (range_start, range_end), range_codes in grouped_ranges.items()]


def _has_complete_concept_quote_metrics(item: ConceptQuoteItem) -> bool:
    return item.close is not None and item.pre_close is not None and item.pct_chg is not None and item.amount is not None


def _has_complete_concept_daily_snapshot(items: list[ConceptQuoteItem]) -> bool:
    return items != [] and all(_has_complete_concept_quote_metrics(item) for item in items)


def _has_concept_snapshot_metrics(item: ConceptQuoteItem) -> bool:
    return item.pct_chg is not None and item.amount is not None


def _has_concept_snapshot_metrics_for_ids(items: list[ConceptQuoteItem], concept_ids: list[str]) -> bool:
    if concept_ids == []:
        return items != []
    complete_ids = {item.concept_id for item in items if _has_concept_snapshot_metrics(item)}
    return all(concept_id in complete_ids for concept_id in concept_ids)


def _has_complete_concept_daily_snapshot_for_ids(items: list[ConceptQuoteItem], concept_ids: list[str]) -> bool:
    if concept_ids == []:
        return items != []
    complete_ids = {item.concept_id for item in items if _has_complete_concept_quote_metrics(item)}
    return all(concept_id in complete_ids for concept_id in concept_ids)


def _has_concept_daily_snapshot_for_ids(items: list[ConceptQuoteItem], concept_ids: list[str]) -> bool:
    if concept_ids == []:
        return items != []
    complete_ids = {item.concept_id for item in items if _has_concept_snapshot_metrics(item)}
    return all(concept_id in complete_ids for concept_id in concept_ids)


def _merge_concept_snapshot_items(primary_items: list[ConceptQuoteItem], fallback_items: list[ConceptQuoteItem]) -> list[ConceptQuoteItem]:
    merged_by_code = {item.concept_id: item for item in primary_items if _has_concept_snapshot_metrics(item)}
    for item in fallback_items:
        if _has_concept_snapshot_metrics(item) and item.concept_id not in merged_by_code:
            merged_by_code[item.concept_id] = item
    return list(merged_by_code.values())


def _write_concept_daily_snapshot_items(items: list[ConceptQuoteItem], trade_date: str) -> None:
    fact_ref_writer = get_fact_ref_writer("concepts.quotes.daily")
    if fact_ref_writer is None:
        return
    fact_ref_writer([item for item in items if item.trade_time == trade_date and is_concept_id(item.concept_id)])


def _build_concept_member_requests(current_items: list[ConceptMemberItem]) -> list[tuple[object, ...]]:
    if current_items == []:
        return [()]
    if any(item.name == "" for item in current_items):
        return [()]
    return []


def _has_flow_amount(item: BoardMoneyFlowItem | ConceptMoneyFlowItem) -> bool:
    return any(value is not None for value in (item.inflow, item.outflow, item.net_inflow))


def _load_money_flow_snapshot_item(concept_id: str, trade_date: str, scope: str) -> list[ConceptMoneyFlowItem]:
    actual_trade_date = format_date_value(trade_date)
    if concept_id == "" or actual_trade_date == "":
        return []
    items, read_result = load_store_result(
        "concepts.indicators.money_flow.snapshot",
        {"concept_id": "", "trade_date": actual_trade_date, "scope": scope},
        ConceptMoneyFlowItem,
    )
    if not read_result.hit and not read_result.partial_hit:
        return []
    normalized_concept_id = concept_id.upper()
    return [item for item in items if item.concept_id.upper() == normalized_concept_id and item.trade_date == actual_trade_date and item.scope == scope and _has_flow_amount(item)]


def _load_money_flow_snapshot_range_items(concept_id: str, start_date: str, end_date: str, scope: str) -> list[ConceptMoneyFlowItem]:
    actual_start_date = format_date_value(start_date)
    actual_end_date = format_date_value(end_date)
    start_day = parse_date_text(actual_start_date)
    end_day = parse_date_text(actual_end_date)
    if concept_id == "" or start_day is None or end_day is None or start_day > end_day:
        return []
    items: list[ConceptMoneyFlowItem] = []
    current_day = start_day
    while current_day <= end_day:
        items.extend(_load_money_flow_snapshot_item(concept_id, current_day.strftime("%Y-%m-%d"), scope))
        current_day += timedelta(days=1)
    return sorted(items, key=lambda item: (item.concept_id, item.trade_date))


def _money_flow_date_values(trade_date: str, start_date: str, end_date: str) -> list[str]:
    actual_trade_date = format_date_value(trade_date)
    if actual_trade_date != "":
        return [actual_trade_date]
    actual_start_date = format_date_value(start_date)
    actual_end_date = format_date_value(end_date)
    if actual_start_date == "" and actual_end_date == "":
        return []
    if actual_start_date == "":
        actual_start_date = actual_end_date
    if actual_end_date == "":
        actual_end_date = actual_start_date
    start_day = parse_date_text(actual_start_date)
    end_day = parse_date_text(actual_end_date)
    if start_day is None or end_day is None or start_day > end_day:
        return []
    values: list[str] = []
    current_day = start_day
    while current_day <= end_day:
        values.append(current_day.strftime("%Y-%m-%d"))
        current_day += timedelta(days=1)
    return values


def _concept_scope_for_provider(scope: str, alias: ConceptBoardAlias) -> str:
    if scope == "concept":
        if alias.board_type == "em":
            return "concept"
        if alias.board_type == "ths":
            return "concept"
    return scope


def _in_date_window(value: str, first: str, last: str) -> bool:
    try:
        day = parse_date_text(value)
    except ValueError:
        return False
    return day is not None and (not first or day.isoformat() >= first) and (not last or day.isoformat() <= last)


def _rewrite_provider_quote_items(items: list[BoardQuoteItem], alias: ConceptBoardAlias) -> list[ConceptQuoteItem]:
    return [ConceptQuoteItem(concept_id=alias.concept_id, concept_name=alias.canonical_name, trade_time=item.trade_time, freq=item.freq, open=item.open, high=item.high, low=item.low, close=item.close, pre_close=item.pre_close, change=item.change, pct_chg=item.pct_chg, volume=item.volume, amount=item.amount) for item in items]


def _rewrite_provider_member_items(items: list[BoardMemberItem], alias: ConceptBoardAlias) -> list[ConceptMemberItem]:
    return [ConceptMemberItem(concept_id=alias.concept_id, code=item.code, name=item.name, weight=item.weight, join_date=item.join_date) for item in items]


def _crawler_provider_alias(alias: ConceptBoardAlias) -> ConceptBoardAlias | None:
    if alias.board_type not in CRAWLER_PROVIDER_CONCEPT_TYPES:
        return None
    return ConceptBoardAlias(
        concept_id=alias.concept_id,
        canonical_name=alias.canonical_name,
        provider="crawler_provider",
        board_type=alias.board_type,
        board_code=alias.board_code,
        board_name=alias.board_name,
    )


def _crawler_provider_aliases(aliases: tuple[ConceptBoardAlias, ...]) -> tuple[ConceptBoardAlias, ...]:
    items: list[ConceptBoardAlias] = []
    seen: set[tuple[str, str]] = set()
    for alias in aliases:
        crawler_alias = _crawler_provider_alias(alias)
        if crawler_alias is None:
            continue
        key = (crawler_alias.board_type, crawler_alias.board_code)
        if key in seen:
            continue
        seen.add(key)
        items.append(crawler_alias)
    return tuple(items)


def _rewrite_provider_member_history_items(items: list[BoardMemberHistoryItem], alias: ConceptBoardAlias) -> list[ConceptMemberHistoryItem]:
    return [ConceptMemberHistoryItem(concept_id=alias.concept_id, code=item.code, name=item.name, effective_date=item.effective_date, action=item.action) for item in items]


def _rewrite_provider_money_flow_items(items: list[BoardMoneyFlowItem], alias: ConceptBoardAlias, scope: str) -> list[ConceptMoneyFlowItem]:
    return [ConceptMoneyFlowItem(concept_id=alias.concept_id, trade_date=item.trade_date, scope=scope, inflow=item.inflow, outflow=item.outflow, net_inflow=item.net_inflow) for item in items]


def _dedupe_member_union(items: list[ConceptMemberItem]) -> list[ConceptMemberItem]:
    by_code: dict[str, ConceptMemberItem] = {}
    for item in items:
        code = item.code.zfill(6) if item.code != "" else ""
        if code == "" or code in by_code:
            continue
        by_code[code] = item.model_copy(update={"code": code})
    return sorted(by_code.values(), key=lambda item: item.code)


def _merge_time_series_items(items: list[ConceptQuoteItem]) -> list[ConceptQuoteItem]:
    by_key: dict[tuple[str, str], ConceptQuoteItem] = {}
    for item in items:
        key = (item.concept_id, item.trade_time, item.freq)
        if key not in by_key:
            by_key[key] = item
            continue
        current = by_key[key]
        current_score = sum(value is not None for value in (current.close, current.pre_close, current.pct_chg, current.volume, current.amount))
        item_score = sum(value is not None for value in (item.close, item.pre_close, item.pct_chg, item.volume, item.amount))
        if item_score > current_score:
            by_key[key] = item
    return sorted(by_key.values(), key=lambda item: (item.concept_id, item.trade_time, item.freq))


def _merge_money_flow_items(items: list[ConceptMoneyFlowItem]) -> list[ConceptMoneyFlowItem]:
    by_key: dict[tuple[str, str, str], ConceptMoneyFlowItem] = {}
    for item in items:
        key = (item.concept_id, item.trade_date, item.scope)
        if key not in by_key:
            by_key[key] = item
    return sorted(by_key.values(), key=lambda item: (item.concept_id, item.trade_date, item.scope))


class QuoteMuxConceptRuntime:
    def __init__(self, settings: QuoteMuxSettings) -> None:
        self._settings = settings
        self._concepts = QuoteMuxConcepts(settings)

    def _source_order(self, capability_id: str, fallback: tuple[str, ...]) -> tuple[str, ...]:
        source_ids = self._settings.get_contract_source_order(capability_id, fallback)
        if source_ids == ():
            source_ids = fallback
        instances = self._settings.get_contract_source_instances(capability_id, fallback)
        instance_packages = {instance.instance_id: instance.package_id for instance in instances}
        ordered_packages: list[str] = []
        for source_id in source_ids:
            package_id = instance_packages.get(source_id, source_id)
            if not self._settings.is_source_enabled(package_id):
                continue
            if package_id not in ordered_packages:
                ordered_packages.append(package_id)
        return tuple(ordered_packages)

    def _concept_aliases(self, concept_id: str, trade_date: str, capability_id: str, fallback: tuple[str, ...]) -> tuple[ConceptBoardAlias, ...]:
        normalized = _concept_key(concept_id)
        if not is_concept_id(normalized):
            return ()
        return self._concepts.list_concept_aliases(normalized, trade_date, self._source_order(capability_id, fallback))

    def _alias_results(self, aliases, capability, fallback, row_type, *args):
        """Try instances in policy order, retaining the first usable result per alias and package."""
        quotes = capability == "concepts.quotes.daily"
        resolved = set()
        crawler_hit = False
        for instance, handler in _capability_instances(self._settings, capability, fallback):
            package = instance.package_id
            if crawler_hit and package != "crawler_provider":
                continue
            if package == "crawler_provider":
                candidates = _crawler_provider_aliases(aliases)
            elif quotes and package == "derived_core":
                candidates = aliases
            else:
                candidates = (alias for alias in aliases if alias.provider == package)
            for alias in candidates:
                code = alias.board_code
                if package == "crawler_provider":
                    code = f"{alias.board_type}:{code}"
                key = (package, code)
                if key in resolved:
                    continue
                reject_in_strict_public_read(capability)
                try:
                    raw = _call_instance(self._settings, capability, fallback, instance, handler,
                                         [code] if quotes else code, *args)
                except StrictReadViolation:
                    raise
                except Exception:
                    continue
                if not isinstance(raw, list):
                    continue
                expected = {alias.board_code.upper(), code.upper()}
                rows = [row for row in raw if isinstance(row, row_type)
                        and row.board_code.strip().upper() in expected]
                if quotes:
                    freq, day, start, end = args[:4]
                    first = format_date_value(day or start)
                    last = format_date_value(day or end)
                    rows = [row for row in rows if row.freq == freq and row.trade_time
                            and any(value is not None for value in (
                                row.open, row.high, row.low, row.close, row.pre_close,
                                row.change, row.pct_chg, row.volume, row.amount))
                            and _in_date_window(row.trade_time[:10], first, last)]
                else:
                    rows = [row for row in rows if row.code.strip()]
                    if row_type is BoardMemberHistoryItem:
                        first, last = map(format_date_value, args)
                        rows = [row for row in rows if _in_date_window(row.effective_date, first, last)]
                if rows:
                    crawler_hit = crawler_hit or package == "crawler_provider"
                    resolved.add(key)
                    yield alias, rows

    def _get_derived_snapshot_items(self, concept_ids: list[str], trade_date: str) -> list[ConceptQuoteItem]:
        capability = "concepts.quotes.daily"
        plans = [(instance, handler) for instance, handler in
                 _capability_instances(self._settings, capability, CONCEPT_QUOTES_SOURCE_ORDER)
                 if instance.package_id == "derived_core"]
        if not plans:
            return []
        groups_by_id = {group.concept_id: group for group in self._concepts.list_alias_groups(trade_date)}
        requested_ids = [concept_id for concept_id in concept_ids if concept_id in groups_by_id]
        if requested_ids == []:
            return []
        raw_items: list[object] = []
        for index in range(0, len(requested_ids), DERIVED_CONCEPT_SNAPSHOT_BATCH_SIZE):
            batch_ids = requested_ids[index: index + DERIVED_CONCEPT_SNAPSHOT_BATCH_SIZE]
            for instance, handler in plans:
                reject_in_strict_public_read(capability)
                try:
                    batch_items = _call_instance(self._settings, capability, CONCEPT_QUOTES_SOURCE_ORDER,
                                                 instance, handler, batch_ids, "1d", trade_date, "", "", "", "", None)
                except StrictReadViolation:
                    raise
                except Exception:
                    continue
                if isinstance(batch_items, list):
                    valid = [item for item in batch_items if isinstance(item, BoardQuoteItem)
                             and item.board_code.upper() in batch_ids and item.trade_time == trade_date
                             and item.freq == "1d" and item.pct_chg is not None and item.amount is not None]
                    raw_items.extend(valid)
                    found = {item.board_code.upper() for item in valid}
                    batch_ids = [code for code in batch_ids if code not in found]
                    if not batch_ids:
                        break
        items: list[ConceptQuoteItem] = []
        for item in raw_items:
            if not isinstance(item, BoardQuoteItem):
                continue
            group = groups_by_id.get(item.board_code.upper())
            if group is None:
                continue
            items.append(
                ConceptQuoteItem(
                    concept_id=group.concept_id,
                    concept_name=group.canonical_name,
                    trade_time=item.trade_time,
                    freq=item.freq,
                    open=item.open,
                    high=item.high,
                    low=item.low,
                    close=item.close,
                    pre_close=item.pre_close,
                    change=item.change,
                    pct_chg=item.pct_chg,
                    volume=item.volume,
                    amount=item.amount,
                )
            )
        return _merge_time_series_items(items)

    def _build_money_flow_requests(self, items: list[ConceptMoneyFlowItem], trade_date: str, start_date: str, end_date: str) -> list[tuple[str, str]]:
        actual_trade_date = format_date_value(trade_date)
        if actual_trade_date:
            return [] if any(item.trade_date == actual_trade_date for item in items) else [(actual_trade_date, actual_trade_date)]
        actual_start_date = format_date_value(start_date)
        actual_end_date = format_date_value(end_date)
        if actual_start_date == "" and actual_end_date == "":
            return [("", "")] if items == [] else []
        if actual_start_date == "":
            actual_start_date = actual_end_date
        if actual_end_date == "":
            actual_end_date = actual_start_date
        expected_trade_dates: list[str] = []
        existing_dates = {item.trade_date for item in items}
        missing_ranges = _build_missing_expected_date_ranges(expected_trade_dates, existing_dates)
        if missing_ranges == [] and expected_trade_dates == []:
            return _build_missing_date_ranges(actual_start_date, actual_end_date, existing_dates)
        return missing_ranges

    def get_quotes(
        self,
        concept_ids: list[str],
        freq: str,
        trade_date: str,
        start_date: str,
        end_date: str,
        start_time: str,
        end_time: str,
        count: int | None,
        limit: int,
    ) -> list[ConceptQuoteItem]:
        normalized_codes = [_concept_key(item) for item in concept_ids if item.strip() != ""]
        if any(not is_concept_id(item) for item in normalized_codes):
            return []
        concept_ids = list(dict.fromkeys(normalized_codes))
        local_items = get_local_concept_quotes(concept_ids, freq, trade_date, start_date, end_date, count)
        missing_requests = _build_missing_quote_requests(concept_ids, local_items, freq, trade_date, start_date, end_date, count, self._settings)
        if missing_requests == []:
            items = local_items
            if count:
                items = trim_items_per_key(items, "concept_id", "trade_time", count)
            return sorted(items, key=lambda item: (item.concept_id, item.trade_time))[: ensure_limit(limit)]
        items: list[ConceptQuoteItem] = []
        for request_ids, first, last in missing_requests:
            for concept_id in request_ids:
                capability = "concepts.quotes.daily"
                aliases = self._concept_aliases(concept_id, trade_date or first or last, capability, CONCEPT_QUOTES_SOURCE_ORDER)
                for alias, rows in self._alias_results(
                    aliases, capability, CONCEPT_QUOTES_SOURCE_ORDER, BoardQuoteItem,
                    freq, trade_date, "" if trade_date else first, "" if trade_date else last, start_time, end_time, count,
                ):
                    items.extend(_rewrite_provider_quote_items(rows, alias))
        items = _merge_time_series_items([*local_items, *items])
        if count:
            items = trim_items_per_key(items, "concept_id", "trade_time", count)
        return sorted(items, key=lambda item: (item.concept_id, item.trade_time))[: ensure_limit(limit)]

    def get_catalog(self, category: str, market: str, status: str, limit: int, offset: int) -> list[ConceptCatalogItem]:
        if category not in {"", "concept"} or market not in {"", "a_share"} or status not in {"", "active"}:
            return []
        groups = self._concepts.list_alias_groups("")
        sorted_items = [
            ConceptCatalogItem(concept_id=group.concept_id, concept_name=group.canonical_name, category="concept", market="a_share", status="active", start_date=group.start_date, end_date=group.end_date)
            for group in groups
            if group.concept_id != ""
        ]
        return sorted_items[offset: offset + ensure_limit(limit)]

    def get_profile(self, concept_id: str) -> ConceptCatalogItem | None:
        concept_id = _concept_key(concept_id)
        if not is_concept_id(concept_id):
            return None
        group = self._concepts.get_alias_group(concept_id, "")
        if group.concept_id == "":
            return None
        return ConceptCatalogItem(concept_id=group.concept_id, concept_name=group.canonical_name, category="concept", market="a_share", status="active", start_date=group.start_date, end_date=group.end_date)

    def _get_members(self, concept_id: str, trade_date: str, refresh: bool) -> list[ConceptMemberItem]:
        local_items = get_local_concept_members(concept_id, trade_date)
        if not refresh and (is_strict_public_read() or (local_items and all(item.name for item in local_items))):
            return local_items
        aliases = self._concept_aliases(concept_id, trade_date, "concepts.members", CONCEPT_MEMBERS_SOURCE_ORDER)
        items: list[ConceptMemberItem] = []
        for alias, rows in self._alias_results(
            aliases, "concepts.members", CONCEPT_MEMBERS_SOURCE_ORDER, BoardMemberItem, trade_date,
        ):
            if alias.provider == "crawler_provider" and not items:
                local_items = []
            items.extend(_rewrite_provider_member_items(rows, alias))
        if items != []:
            return _dedupe_member_union(items if refresh else [*local_items, *items])
        return local_items

    def get_members(self, concept_id: str, trade_date: str) -> list[ConceptMemberItem]:
        return self._get_members(concept_id, trade_date, False)

    def refresh_members(self, concept_id: str, trade_date: str) -> list[ConceptMemberItem]:
        return self._get_members(concept_id, trade_date, True)

    def get_member_history(self, concept_id: str, start_date: str, end_date: str) -> list[ConceptMemberHistoryItem]:
        if is_strict_public_read():
            return get_local_concept_member_history(concept_id, start_date, end_date)
        aliases = self._concept_aliases(concept_id, start_date or end_date, "concepts.members.history", CONCEPT_MEMBER_HISTORY_SOURCE_ORDER)
        for alias, rows in self._alias_results(
            aliases, "concepts.members.history", CONCEPT_MEMBER_HISTORY_SOURCE_ORDER,
            BoardMemberHistoryItem, start_date, end_date,
        ):
            items = _rewrite_provider_member_history_items(rows, alias)
            if items:
                return sorted(items, key=lambda item: (item.effective_date, item.code, item.action))
        return get_local_concept_member_history(concept_id, start_date, end_date)

    def _scoped_concept_report(
        self, kind: Literal["quotes", "money_flow"], concepts: list[str],
        start_date: str, end_date: str, *, capability: str, for_repair: bool = False,
    ) -> ScopedConceptReport:
        fallback = CONCEPT_QUOTES_SOURCE_ORDER if kind == "quotes" else CONCEPT_MONEY_FLOW_SOURCE_ORDER
        if "derived_core" not in self._source_order(capability, fallback):
            raise ScopedConceptReportUnavailable("derived_core is disabled for the concept capability")
        return load_scoped_concept_report(kind, concepts, start_date, end_date, for_repair=for_repair)

    def scoped_daily_quote_report(
        self, concepts: list[str], start_date: str, end_date: str, *, for_repair: bool = False,
    ) -> tuple[ScopedConceptReport, list[ConceptQuoteItem]]:
        report = self._scoped_concept_report(
            "quotes", concepts, start_date, end_date, capability="concepts.quotes.daily", for_repair=for_repair,
        )
        missing = set(report.missing_keys)
        items = [
            ConceptQuoteItem(
                concept_id=item.board_code,
                concept_name=item.board_name,
                trade_time=item.trade_time,
                freq="1d",
                pct_chg=item.pct_chg,
                volume=item.volume,
                amount=item.amount,
            )
            for item in report.items
            if isinstance(item, BoardQuoteItem) and (item.trade_time, item.board_code) not in missing
        ]
        return report, items

    def capture_money_flow(self, capability: str, identity: dict[str, object]) -> tuple[list[ConceptMoneyFlowItem], int]:
        run = _FlowRun(capability, capture=True)
        if capability == "concepts.indicators.money_flow.snapshot":
            items = self.get_market_money_flow(**identity, _run=run)
        elif capability == "concepts.indicators.money_flow":
            items = self.get_money_flow(**identity, _run=run)
        else:
            raise ValueError(capability)
        return items, run.written

    def get_money_flow(self, concept_id: str, trade_date: str, start_date: str, end_date: str, scope: str, *, _run: _FlowRun | None = None) -> list[ConceptMoneyFlowItem]:
        concept_id = _concept_key(concept_id)
        if not is_concept_id(concept_id):
            return []
        snapshot_items = _load_money_flow_snapshot_item(concept_id, trade_date, scope)
        if snapshot_items != []:
            return sorted(snapshot_items, key=lambda item: (item.concept_id, item.trade_date))
        snapshot_range_items = [] if trade_date else _load_money_flow_snapshot_range_items(
            concept_id, start_date, end_date, scope
        )
        if snapshot_range_items and not self._build_money_flow_requests(snapshot_range_items, trade_date, start_date, end_date):
            return snapshot_range_items
        store_identity = {"concept_id": concept_id, "trade_date": trade_date, "start_date": start_date, "end_date": end_date, "scope": scope}
        store_items, store_read = load_store_result("concepts.indicators.money_flow", store_identity, ConceptMoneyFlowItem)
        usable = store_read.hit or getattr(store_read, "partial_hit", False)
        cached = _merge_money_flow_items(snapshot_range_items + ([item for item in store_items if _has_flow_amount(item)] if usable else []))
        missing = self._build_money_flow_requests(cached, trade_date, start_date, end_date)
        if not missing:
            return cached
        capability = "concepts.indicators.money_flow"
        fallback = CONCEPT_MONEY_FLOW_SOURCE_ORDER
        plans = tuple(_capability_instances(self._settings, capability, fallback))
        if not plans:
            raise ScopedConceptReportUnavailable(f"{capability}: no enabled capable instance")
        run = _run or _FlowRun(capability)
        provider_items: list[ConceptMoneyFlowItem] = []
        for first, last in missing:
            failed = False
            before = len(provider_items)
            aliases = self._concept_aliases(concept_id, trade_date or first, capability, fallback)
            expected_dates = set(_money_flow_date_values(trade_date, first, last))
            for instance, handler in plans:
                for alias in aliases:
                    if alias.provider != instance.package_id or alias.concept_id != concept_id:
                        continue
                    provider_scope = _concept_scope_for_provider(scope, alias)
                    try:
                        raw_items = run.fetch(
                            self._settings, fallback, instance, handler, alias.board_code,
                            trade_date, "" if trade_date else first, "" if trade_date else last, provider_scope,
                        )
                    except (TimeoutError, ConnectionError):
                        failed = True
                        continue
                    if not isinstance(raw_items, list) or any(
                        not isinstance(item, BoardMoneyFlowItem) or item.board_code != alias.board_code
                        or (expected_dates and item.trade_date not in expected_dates)
                        or (provider_scope == "concept" and item.scope not in {"concept", "board"})
                        for item in raw_items
                    ):
                        raise ScopedConceptReportUnavailable(f"{capability}: mismatched response")
                    provider_items.extend(_rewrite_provider_money_flow_items(
                        [item for item in raw_items if _has_flow_amount(item)], alias, scope
                    ))
            if failed and len(provider_items) == before:
                raise ScopedConceptReportUnavailable(f"{capability}: failed without usable fallback for {first}..{last}")
        merged_items = _merge_money_flow_items(provider_items)
        run.persist(store_identity, merged_items)
        return _merge_money_flow_items(cached + merged_items)

    def get_market_money_flow(self, trade_date: str, scope: str, limit: int, offset: int, *, _run: _FlowRun | None = None) -> list[ConceptMoneyFlowItem]:
        actual_trade_date = format_date_value(trade_date)
        if actual_trade_date == "":
            return []
        store_items, store_read = load_store_result(
            "concepts.indicators.money_flow.snapshot",
            {"trade_date": actual_trade_date, "scope": scope, "limit": limit, "offset": offset},
            ConceptMoneyFlowItem,
        )
        if store_read.hit:
            usable = [item for item in store_items if _has_flow_amount(item)]
            if usable:
                return sorted(usable, key=lambda item: item.concept_id)[offset: offset + ensure_limit(limit)]
        items: list[ConceptMoneyFlowItem] = []
        capability = "concepts.indicators.money_flow.snapshot"
        fallback = CONCEPT_MONEY_FLOW_SNAPSHOT_SOURCE_ORDER
        plans = tuple(_capability_instances(self._settings, capability, fallback))
        if not plans:
            raise ScopedConceptReportUnavailable(f"{capability}: no enabled capable instance")
        run = _run or _FlowRun(capability)
        failed = False
        for instance, handler in plans:
            provider = instance.package_id
            try:
                raw_items = run.fetch(
                    self._settings, fallback, instance, handler,
                    actual_trade_date, scope, MARKET_DAILY_SNAPSHOT_LIMIT, 0,
                )
            except (TimeoutError, ConnectionError):
                failed = True
                continue
            if not isinstance(raw_items, list):
                raise ScopedConceptReportUnavailable(f"{capability}: invalid response")
            for item in raw_items:
                if not isinstance(item, BoardMoneyFlowItem):
                    raise ScopedConceptReportUnavailable(f"{capability}: invalid row")
                # Some concept handlers return the board row before alias resolution.
                if (item.trade_date != actual_trade_date or not item.board_code.strip()
                        or (scope == "concept" and item.scope not in {"concept", "board"})):
                    raise ScopedConceptReportUnavailable(f"{capability}: mismatched response")
                if not _has_flow_amount(item):
                    continue
                resolved = self._concepts.resolve_alias(provider, "", item.board_code, actual_trade_date)
                if resolved.concept_id == "":
                    continue
                items.append(ConceptMoneyFlowItem(concept_id=resolved.concept_id, trade_date=item.trade_date, scope=scope, inflow=item.inflow, outflow=item.outflow, net_inflow=item.net_inflow))
        if failed and not items:
            raise ScopedConceptReportUnavailable(f"{capability}: failed without usable fallback")
        merged = _merge_money_flow_items(items)
        if run.capture:
            run.persist({"trade_date": actual_trade_date, "scope": scope,
                         "limit": MARKET_DAILY_SNAPSHOT_LIMIT, "offset": 0}, merged)
        return merged[offset: offset + ensure_limit(limit)]

    def get_market_daily_snapshot(self, trade_date: str, limit: int, offset: int) -> list[ConceptQuoteItem]:
        actual_trade_date = format_date_value(trade_date)
        if actual_trade_date == "":
            return []
        actual_limit = ensure_limit(limit)
        catalog_items = self.get_catalog("", "", "active", MARKET_DAILY_SNAPSHOT_LIMIT, 0)
        concept_ids = [item.concept_id for item in catalog_items]
        if concept_ids == []:
            return []
        local_items = [item for item in get_local_concept_daily_snapshot(actual_trade_date, MARKET_DAILY_SNAPSHOT_LIMIT, 0) if is_concept_id(item.concept_id)]
        if _has_concept_daily_snapshot_for_ids(local_items, concept_ids):
            return sorted([item for item in local_items if item.concept_id in concept_ids], key=lambda item: item.concept_id)[offset: offset + actual_limit]
        derived_items = self._get_derived_snapshot_items(concept_ids, actual_trade_date)
        merged_derived_items = _merge_concept_snapshot_items(local_items, derived_items)
        if merged_derived_items != []:
            _write_concept_daily_snapshot_items(merged_derived_items, actual_trade_date)
            return sorted([item for item in merged_derived_items if item.concept_id in concept_ids], key=lambda item: item.concept_id)[offset: offset + actual_limit]
        request_codes = concept_ids
        quote_items = self.get_quotes(request_codes, "1d", actual_trade_date, "", "", "", "", None, max(actual_limit, len(request_codes)))
        if _has_concept_daily_snapshot_for_ids(quote_items, concept_ids):
            _write_concept_daily_snapshot_items(quote_items, actual_trade_date)
            return sorted([item for item in quote_items if item.concept_id in concept_ids], key=lambda item: item.concept_id)[offset: offset + actual_limit]
        merged_items = _merge_concept_snapshot_items(local_items, quote_items)
        _write_concept_daily_snapshot_items(merged_items, actual_trade_date)
        if _has_concept_snapshot_metrics_for_ids(merged_items, concept_ids):
            return sorted([item for item in merged_items if item.concept_id in concept_ids], key=lambda item: item.concept_id)[offset: offset + actual_limit]
        return sorted([item for item in merged_items if item.concept_id in concept_ids], key=lambda item: item.concept_id)[offset: offset + actual_limit]

    def rebuild_daily_facts(self, start_date: str, end_date: str) -> dict[str, object]:
        actual_start = format_date_value(start_date)
        actual_end = format_date_value(end_date)
        if actual_start == "" or actual_end == "":
            raise ValueError("概念日线重建需要有效的 start_date 和 end_date")
        if actual_start > actual_end:
            raise ValueError("概念日线重建 start_date 不能晚于 end_date")
        writer = get_fact_ref_writer("concepts.quotes.daily")
        if writer is None:
            raise RuntimeError("concepts.quotes.daily fact writer 不可用")

        trade_dates = _expected_trade_dates(actual_start, actual_end, self._settings)
        date_results: list[dict[str, object]] = []
        written_row_count = 0
        for trade_date in trade_dates:
            candidate_ids = [
                group.concept_id
                for group in self._concepts.list_alias_groups(trade_date)
                if group.concept_id != ""
            ]
            expected_frame = load_derivable_concept_ids_frame(candidate_ids, trade_date)
            expected_ids = tuple(
                str(row["concept_id"])
                for row in expected_frame.to_dict("records")
                if str(row["concept_id"]) != ""
            )
            derived_items = self._get_derived_snapshot_items(list(expected_ids), trade_date)
            complete_by_id = {
                item.concept_id: item
                for item in derived_items
                if item.trade_time == trade_date and item.amount is not None and item.pct_chg is not None
            }
            missing_ids = tuple(sorted(set(expected_ids) - set(complete_by_id)))
            if missing_ids != ():
                sample = ",".join(missing_ids[:10])
                raise RuntimeError(
                    f"概念日线重建覆盖不完整: trade_date={trade_date} expected={len(expected_ids)} "
                    f"actual={len(complete_by_id)} missing={len(missing_ids)} sample={sample}"
                )
            write_items = [complete_by_id[concept_id] for concept_id in expected_ids]
            if write_items != [] and not writer(write_items):
                raise RuntimeError(f"概念日线重建写入失败: trade_date={trade_date}")
            written_row_count += len(write_items)
            date_results.append(
                {
                    "trade_date": trade_date,
                    "expected_count": len(expected_ids),
                    "written_count": len(write_items),
                }
            )
        return {
            "source_package": "derived_core",
            "start_date": actual_start,
            "end_date": actual_end,
            "trade_dates": trade_dates,
            "written_row_count": written_row_count,
            "date_results": date_results,
        }

    def get_categories(self, parent_code: str, level: int | None) -> list[ConceptCategoryItem]:
        store_identity = {"parent_code": parent_code, "level": level}
        handlers = {
            "get_concept_categories": lambda instance: lambda: _source_package_call(instance.package_id, "get_concept_categories", parent_code, level),
        }
        items, _ = execute_capability_query(
            CapabilityQuerySpec(
                capability_id="concepts.reference.categories",
                store_identity=store_identity,
                model_type=ConceptCategoryItem,
                key_fields=("category_code",),
                sort_fields=("category_code",),
                request_builder=lambda current_items: [()] if current_items == [] else [],
                provider_steps=lambda: SourceInstanceExecutor(self._settings).build_steps("concepts.reference.categories", handlers, _declared_source_order("concepts.reference.categories", CONCEPT_CATEGORIES_SOURCE_ORDER)),
                source_order=None,
                payload_builder=_payloads_with_as_of_date,
            )
        )
        return items
