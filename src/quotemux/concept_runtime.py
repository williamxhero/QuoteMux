from __future__ import annotations

from typing import Literal

from platform_models import BoardMemberHistoryItem, BoardMemberItem, BoardMoneyFlowItem, BoardQuoteItem, ConceptCatalogItem, ConceptCategoryItem, ConceptMemberHistoryItem, ConceptMemberItem, ConceptMoneyFlowItem, ConceptQuoteItem
from quotemux.infra.common import build_time_bounds, format_date_value
from quotemux.infra.db.reference_reads import concept_capture_market_allowed, load_concept_calendar_bounds, load_dated_concept_stock_codes, load_scoped_concept_alias_catalog_frame
from quotemux.infra.db.reference_reads import concept_member_source_scope_allowed
from quotemux.common import ensure_limit, trim_items_per_key
from quotemux.concepts import ConceptBoardAlias, QuoteMuxConcepts, _source_instance, is_concept_id
from quotemux.fact_ref_writes import write_scoped_concept_money_flow, write_scoped_concept_quotes
from quotemux.local_store import get_local_concept_member_history, get_local_concept_members
from quotemux.member_source_approval import ApprovedMemberSource, read_approved_member_observations
from quotemux.provider_timeout.runtime import run_provider_request
from quotemux.query_engine import CapabilityQuerySpec, execute_capability_query
from quotemux.runtime_core.executor import SourceInstanceExecutor
from quotemux.source_packages.registry import get_default_source_package_registry
from quotemux.scoped_concept_reports import ScopedConceptReport, ScopedConceptReportUnavailable, load_scoped_concept_report
from quotemux.settings import QuoteMuxSettings
from quotemux.stock_scope import CONCEPT_VALUE_MARKET_SCOPE, scoped_stock_item_code


CONCEPT_CATALOG_SOURCE_ORDER = ("crawler_provider", "tushare", "akshare")
CONCEPT_MEMBERS_SOURCE_ORDER = ("crawler_provider", "derived_core", "tushare", "akshare")
CONCEPT_MEMBER_HISTORY_SOURCE_ORDER = ("tushare", "akshare")
CONCEPT_QUOTES_SOURCE_ORDER = ("crawler_provider", "derived_core", "tushare", "efinance", "akshare")
CONCEPT_MONEY_FLOW_SOURCE_ORDER = ("akshare", "tushare", "derived_core")
CONCEPT_CATEGORIES_SOURCE_ORDER = ("tushare", "akshare")
CRAWLER_PROVIDER_CONCEPT_TYPES = {"ths", "em"}


def _source_package_call(package_id: str, handler_name: str, *args: object) -> object:
    handler = get_default_source_package_registry().get_handler(package_id, handler_name)
    return handler(*args)


def _timed_source_package_call(settings: QuoteMuxSettings, capability_id: str, package_id: str, handler_name: str, *args: object) -> object:
    handler = get_default_source_package_registry().get_handler(package_id, handler_name)
    source_instance = _source_instance(settings, capability_id, package_id)
    step_id = package_id if source_instance is None or source_instance.instance_id == "" else source_instance.instance_id
    return run_provider_request(
        capability_id,
        package_id,
        step_id,
        handler_name,
        source_instance,
        lambda: handler(*args),
        None,
    )


def _concept_key(value: str) -> str:
    return value.strip().upper()


def _today_text() -> str:
    from datetime import datetime

    return datetime.now().strftime("%Y-%m-%d")


def _payloads_with_as_of_date(items: list[object]) -> list[dict[str, object]]:
    return [{**item.model_dump(), "as_of_date": _today_text()} for item in items if hasattr(item, "model_dump")]


def _concept_quote_bounds(
    trade_date: str, start_date: str, end_date: str, count: int | None
) -> tuple[str, str]:
    supplied_day = format_date_value(trade_date)
    if trade_date:
        return supplied_day, supplied_day
    start, end = build_time_bounds("", start_date, end_date, "", "", count, False)
    if start is not None and end is not None:
        return start.date().isoformat(), end.date().isoformat()
    earliest, latest = load_concept_calendar_bounds()
    return start.date().isoformat() if start else earliest, end.date().isoformat() if end else latest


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


def store_scoped_concept_money_flow(items: list[ConceptMoneyFlowItem]) -> int:
    if not items:
        return 0
    if not write_scoped_concept_money_flow(items):
        raise ScopedConceptReportUnavailable("沪深概念资金流观察未完整写入")
    return len(items)


def _rewrite_provider_member_items(
    items: list[BoardMemberItem], alias: ConceptBoardAlias, dated_stock_codes: set[str] | None = None
) -> list[ConceptMemberItem]:
    scoped_items: list[ConceptMemberItem] = []
    for item in items:
        code = _provider_member_code(item, dated_stock_codes)
        if code:
            scoped_items.append(ConceptMemberItem(concept_id=alias.concept_id, code=code, name=item.name, weight=item.weight, join_date=item.join_date))
    return scoped_items


def _provider_member_code(
    item: BoardMemberItem | BoardMemberHistoryItem, dated_stock_codes: set[str] | None = None
) -> str:
    # Old provider DTOs may have stripped the original market. A bare normalized
    # code cannot disambiguate a mislabeled Beijing row from a Shanghai row.
    has_original_market = "." in item.code or any(
        getattr(item, field, None) for field in ("exchange", "stock_market", "ts_code")
    )
    if not has_original_market and (dated_stock_codes is None or item.code not in dated_stock_codes):
        return ""
    try:
        return scoped_stock_item_code(item)
    except ValueError:
        return ""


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
    scoped_items: list[ConceptMemberHistoryItem] = []
    for item in items:
        code = _provider_member_code(item)
        action = {"add": "in", "remove": "out", "in": "in", "out": "out"}.get(item.action)
        if code and action:
            scoped_items.append(ConceptMemberHistoryItem(concept_id=alias.concept_id, code=code, name=item.name, effective_date=item.effective_date, action=action))
    return scoped_items


def _dedupe_member_union(items: list[ConceptMemberItem]) -> list[ConceptMemberItem]:
    by_code: dict[str, ConceptMemberItem] = {}
    for item in items:
        code = item.code.zfill(6) if item.code != "" else ""
        if code == "" or code in by_code:
            continue
        by_code[code] = item.model_copy(update={"code": code})
    return sorted(by_code.values(), key=lambda item: item.code)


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
        if freq != "1d":
            return []
        concepts = list(dict.fromkeys(_concept_key(code) for code in concept_ids if code.strip()))
        if any(not is_concept_id(code) for code in concepts):
            return []
        start, end = _concept_quote_bounds(trade_date, start_date, end_date, count)
        if not start or not end or start > end:
            return []
        try:
            _, items = self.scoped_daily_quote_report(concepts, start, end)
        except ScopedConceptReportUnavailable:
            return []
        items = sorted(items, key=lambda item: (item.concept_id, item.trade_time))
        if count:
            items = trim_items_per_key(items, "concept_id", "trade_time", count)
        return items[:ensure_limit(limit)]

    def get_catalog(self, category: str, market: str, status: str, limit: int, offset: int) -> list[ConceptCatalogItem]:
        if category not in {"", "concept"} or market not in {"", "a_share"} or status not in {"", "active"}:
            return []
        return self._catalog_items(ensure_limit(limit), offset)

    def get_profile(self, concept_id: str) -> ConceptCatalogItem | None:
        concept_id = _concept_key(concept_id)
        if not is_concept_id(concept_id):
            return None
        items = self._catalog_items(1, 0, concept_id)
        return items[0] if items else None

    @staticmethod
    def _catalog_items(limit: int, offset: int, concept_id: str = "") -> list[ConceptCatalogItem]:
        frame = load_scoped_concept_alias_catalog_frame(limit, offset, concept_id)
        return [
            ConceptCatalogItem(
                concept_id=str(row["concept_id"]),
                concept_name=str(row["canonical_name"]),
                category="concept",
                market="a_share",
                status="active",
                start_date=str(row["start_date"]),
                end_date=str(row["end_date"]),
            )
            for row in frame.to_dict("records")
        ]

    def get_members(self, concept_id: str, trade_date: str) -> list[ConceptMemberItem]:
        return get_local_concept_members(_concept_key(concept_id), trade_date)

    def read_approved_members(self, bundle: ApprovedMemberSource) -> list[ConceptMemberItem]:
        if not concept_member_source_scope_allowed(bundle.concept_id):
            raise ValueError("批准的概念成分补数缺少沪深概念目录身份")
        aliases = self._concepts.list_concept_aliases(
            bundle.concept_id, bundle.trade_date, CONCEPT_MEMBERS_SOURCE_ORDER,
        )
        keys = [(alias.board_type, alias.board_code) for alias in _crawler_provider_aliases(aliases)]
        return read_approved_member_observations(bundle, keys)

    def refresh_members(
        self, concept_id: str, trade_date: str, *, verified_repair: bool = False,
    ) -> list[ConceptMemberItem]:
        concept_id = _concept_key(concept_id)
        trade_date = format_date_value(trade_date)
        if not is_concept_id(concept_id) or not trade_date:
            return []
        if not concept_capture_market_allowed(
            concept_id, trade_date, trade_date, scoped_observation_history=verified_repair,
        ):
            return []
        aliases = self._concept_aliases(concept_id, trade_date, "concepts.members", CONCEPT_MEMBERS_SOURCE_ORDER)
        sources: list[tuple[ConceptBoardAlias, list[BoardMemberItem]]] = []
        for alias in _crawler_provider_aliases(aliases):
            try:
                raw_items = _timed_source_package_call(self._settings, "concepts.members", "crawler_provider", "get_concept_members", f"{alias.board_type}:{alias.board_code}", trade_date)
            except Exception:
                continue
            if isinstance(raw_items, list):
                dated_items = [
                    item for item in raw_items
                    if isinstance(item, BoardMemberItem) and format_date_value(item.join_date) == trade_date
                ]
                sources.append((alias, dated_items))
        # This handler reads only the requested Parquet partition and publishes
        # its observation date as join_date. Other old DTOs have neither proof.
        bare_codes = sorted({
            item.code for _, rows in sources for item in rows
            if len(item.code) == 6 and item.code.isascii() and item.code.isdigit()
        })
        scoped_codes = load_dated_concept_stock_codes(bare_codes, trade_date)
        observations = [
            item
            for alias, rows in sources
            for item in _rewrite_provider_member_items(rows, alias, scoped_codes)
        ]
        # Verified repairs must see conflicting observations before choosing a row.
        return observations if verified_repair else _dedupe_member_union(observations)

    def get_member_history(self, concept_id: str, start_date: str, end_date: str) -> list[ConceptMemberHistoryItem]:
        return get_local_concept_member_history(_concept_key(concept_id), start_date, end_date)

    def refresh_member_history(self, concept_id: str, start_date: str, end_date: str) -> list[ConceptMemberHistoryItem]:
        concept_id = _concept_key(concept_id)
        start_date = format_date_value(start_date)
        end_date = format_date_value(end_date)
        if not is_concept_id(concept_id) or not start_date or not end_date or start_date > end_date or not concept_capture_market_allowed(concept_id, start_date, end_date):
            return []
        aliases = self._concept_aliases(concept_id, start_date or end_date, "concepts.members.history", CONCEPT_MEMBER_HISTORY_SOURCE_ORDER)
        for alias in aliases:
            if not get_default_source_package_registry().has_handler(alias.provider, "get_concept_member_history"):
                continue
            try:
                raw_items = _timed_source_package_call(self._settings, "concepts.members.history", alias.provider, "get_concept_member_history", alias.board_code, start_date, end_date)
            except Exception:
                continue
            if isinstance(raw_items, list):
                dated_items = [
                    item for item in raw_items
                    if isinstance(item, BoardMemberHistoryItem)
                    and start_date <= format_date_value(item.effective_date) <= end_date
                ]
                items = _rewrite_provider_member_history_items(dated_items, alias)
                if items != []:
                    return sorted(items, key=lambda item: (item.effective_date, item.code, item.action))
        return []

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

    def get_money_flow(self, concept_id: str, trade_date: str, start_date: str, end_date: str, scope: str) -> list[ConceptMoneyFlowItem]:
        normalized = _concept_key(concept_id)
        if not is_concept_id(normalized) or scope != "concept":
            return []
        day = format_date_value(trade_date)
        start, end = (day, day) if day else (format_date_value(start_date), format_date_value(end_date))
        if not start and not end:
            start = end = _concept_quote_bounds("", "", "", None)[1]
        return self._get_scoped_money_flow(
            [normalized], start or end, end or start, "concepts.indicators.money_flow"
        )

    def _get_scoped_money_flow(
        self, concepts: list[str], start_date: str, end_date: str, capability: str
    ) -> list[ConceptMoneyFlowItem]:
        if not start_date or not end_date or start_date > end_date:
            return []
        try:
            _, rows = self.scoped_money_flow_report(
                concepts, start_date, end_date, capability=capability
            )
        except ScopedConceptReportUnavailable:
            return []
        return rows

    def scoped_money_flow_report(
        self, concepts: list[str], start_date: str, end_date: str, *, capability: str
    ) -> tuple[ScopedConceptReport, list[ConceptMoneyFlowItem]]:
        report = self._scoped_concept_report(
            "money_flow", concepts, start_date, end_date, capability=capability
        )
        missing = set(report.missing_keys)
        rows = [
            ConceptMoneyFlowItem(
                concept_id=item.board_code,
                trade_date=item.trade_date,
                scope="concept",
                inflow=item.inflow,
                outflow=item.outflow,
                net_inflow=item.net_inflow,
            )
            for item in report.items
            if isinstance(item, BoardMoneyFlowItem) and (item.trade_date, item.board_code) not in missing
        ]
        return report, rows

    def get_market_money_flow(self, trade_date: str, scope: str, limit: int, offset: int) -> list[ConceptMoneyFlowItem]:
        day = format_date_value(trade_date)
        if not day or scope != "concept":
            return []
        rows = self._get_scoped_money_flow([], day, day, "concepts.indicators.money_flow.snapshot")
        return sorted(rows, key=lambda item: item.concept_id)[offset:offset + ensure_limit(limit)]

    def get_market_daily_snapshot(self, trade_date: str, limit: int, offset: int) -> list[ConceptQuoteItem]:
        day = format_date_value(trade_date)
        if not day:
            return []
        try:
            _, rows = self.scoped_daily_quote_report([], day, day)
        except ScopedConceptReportUnavailable:
            return []
        return sorted(rows, key=lambda item: item.concept_id)[offset:offset + ensure_limit(limit)]

    def rebuild_daily_facts(self, start_date: str, end_date: str) -> dict[str, object]:
        start, end = format_date_value(start_date), format_date_value(end_date)
        if not start or not end or start > end:
            raise ValueError("概念日线重建需要有效的 start_date 和 end_date")
        report, rows = self.scoped_daily_quote_report([], start, end)
        require_complete_concept_report(report)
        written = store_scoped_concept_quotes(rows)
        rows_by_day: dict[str, list[ConceptQuoteItem]] = {}
        for item in rows:
            rows_by_day.setdefault(item.trade_time, []).append(item)
        results = [
            {"trade_date": day, "expected_count": len(items), "written_count": len(items)}
            for day, items in rows_by_day.items()
        ]
        return {
            "source_package": "derived_core",
            "market_scope": CONCEPT_VALUE_MARKET_SCOPE,
            "start_date": start,
            "end_date": end,
            "trade_dates": tuple(rows_by_day),
            "written_row_count": written,
            "date_results": results,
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
                provider_steps=lambda: SourceInstanceExecutor(self._settings).build_steps("concepts.reference.categories", handlers, CONCEPT_CATEGORIES_SOURCE_ORDER),
                source_order=self._settings.get_contract_source_order("concepts.reference.categories", CONCEPT_CATEGORIES_SOURCE_ORDER),
                payload_builder=_payloads_with_as_of_date,
            )
        )
        return items
