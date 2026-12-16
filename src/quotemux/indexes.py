from __future__ import annotations

from datetime import date, timedelta

from platform_models import IndexCatalogItem, IndexMemberItem, IndexQuoteItem
from quotemux.index_scope import index_item_in_scope, member_in_scope, require_index_scope, require_member_index
from quotemux.infra.common import build_time_bounds, normalize_index_code, parse_date_text
from quotemux.runtime_core.executor import ProviderStep, SourceInstanceExecutor, run_fallback_chain_with_report
from quotemux.common import build_missing_expected_date_ranges, ensure_limit, has_enough_stock_quote_rows, merge_model_lists, sort_items, trim_items_per_key
from quotemux.fact_ref_writes import get_fact_ref_writer
from quotemux.local_store import get_local_index_catalog, get_local_index_profile, get_local_index_quotes, get_local_stock_catalog, get_local_trading_calendar
from quotemux.query_engine import CapabilityQuerySpec, execute_capability_query
from quotemux.reports import ContractReport
from quotemux.requests.indexes import IndexMembersRequest, IndexQuotesRequest
from quotemux.source_packages.registry import get_default_source_package_registry
from quotemux.settings import QuoteMuxSettings
from quotemux.store import load_store_result, store_result
from quotemux.store.postgres import get_postgres_cache_store


INDEX_QUOTE_SOURCE_ORDER = ("tushare", "efinance", "akshare", "mootdx", "opentdx", "csindex")


def _source_package_call(package_id: str, handler_name: str, *args: object) -> object:
    handler = get_default_source_package_registry().get_handler(package_id, handler_name)
    return handler(*args)


def _expected_trade_dates(start_date: str, end_date: str, settings: QuoteMuxSettings) -> list[str]:
    from quotemux.markets import QuoteMuxMarkets
    from quotemux.requests.markets import TradingCalendarRequest

    items = QuoteMuxMarkets(settings).get_trading_calendar(
        TradingCalendarRequest(exchange="SSE", start_date=start_date, end_date=end_date, is_open=True)
    )
    return [item.trade_date for item in items]


def _normalize_catalog_market(market: str) -> str:
    if not market:
        return ""
    text = market.strip().lower()
    if text == "a_share":
        return ""
    return text


def _scoped_indexes(items):
    return [item for item in items if index_item_in_scope(item)]


def _scoped_members(items: list[IndexMemberItem]) -> list[IndexMemberItem]:
    return [item for item in items if index_item_in_scope(item) and member_in_scope(item.code)]


def _filter_catalog_items(items: list[IndexCatalogItem], category: str, market: str, publisher: str, status: str) -> list[IndexCatalogItem]:
    actual_market = _normalize_catalog_market(market)
    result = _scoped_indexes(items)
    if category:
        result = [item for item in result if item.category == category]
    if actual_market:
        result = [item for item in result if item.market == actual_market]
    if publisher:
        result = [item for item in result if item.publisher == publisher]
    if status:
        result = [item for item in result if item.status == status]
    return result


def _fallback_quote_freq(freq: str) -> str:
    return freq


def _fallback_quote_count(freq: str, count: int | None) -> int | None:
    return count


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


def _build_missing_quote_requests(
    index_codes: list[str],
    items: list[IndexQuoteItem],
    freq: str,
    trade_date: str,
    start_date: str,
    end_date: str,
    count: int | None,
    settings: QuoteMuxSettings,
) -> list[tuple[list[str], str, str]]:
    if trade_date == "" and start_date == "" and end_date == "" and count:
        if has_enough_stock_quote_rows(items, index_codes, count, "index_code"):
            return []
        missing_codes = [index_code for index_code in index_codes if sum(1 for item in items if item.index_code == index_code) < count]
        return [(missing_codes, "", "")] if missing_codes else []
    if freq in {"1w", "1mo"}:
        return [] if items else [(index_codes, trade_date or start_date, trade_date or end_date)]
    if freq != "1d":
        return [] if items else [(index_codes, trade_date or start_date, trade_date or end_date)]
    request_start_dt, request_end_dt = build_time_bounds(trade_date, start_date, end_date, "", "", count, False)
    actual_start_date = request_start_dt.strftime("%Y-%m-%d") if request_start_dt is not None else ""
    actual_end_date = request_end_dt.strftime("%Y-%m-%d") if request_end_dt is not None else ""
    if actual_start_date == "" and actual_end_date == "":
        return [] if items else [(index_codes, "", "")]
    if actual_start_date == "":
        actual_start_date = actual_end_date
    if actual_end_date == "":
        actual_end_date = actual_start_date
    expected_trade_dates = _expected_trade_dates(actual_start_date, actual_end_date, settings)
    grouped_ranges: dict[tuple[str, str], list[str]] = {}
    for index_code in index_codes:
        existing_dates = {item.trade_time for item in items if item.index_code == index_code and item.freq == "1d" and _is_index_quote_row_usable(item)}
        missing_ranges = build_missing_expected_date_ranges(expected_trade_dates, existing_dates)
        if missing_ranges == [] and expected_trade_dates == []:
            missing_ranges = _build_missing_date_ranges(actual_start_date, actual_end_date, existing_dates)
        for missing_start, missing_end in missing_ranges:
            grouped_ranges.setdefault((missing_start, missing_end), []).append(index_code)
    return [(range_codes, range_start, range_end) for (range_start, range_end), range_codes in grouped_ranges.items()]


def _is_index_quote_row_usable(item: IndexQuoteItem) -> bool:
    if item.close is None:
        return False
    if item.freq != "1d":
        return True
    normalized_code = item.index_code.strip().upper()
    if normalized_code in {"000001", "SHSE.000001"} and item.close < 100.0:
        return False
    if item.pre_close is None:
        return False
    if item.pct_chg is None:
        return False
    if item.amount is None:
        return False
    if item.pre_close <= 0:
        return False
    if item.pct_chg < -50.0 or item.pct_chg > 50.0:
        return False
    return True


def _merge_index_members(items: list[IndexMemberItem]) -> list[IndexMemberItem]:
    merged: dict[tuple[str, str], IndexMemberItem] = {}
    for item in items:
        key = (item.index_code, item.code)
        current = merged.get(key)
        if current is None:
            merged[key] = item
            continue
        weight = current.weight
        if (weight is None or weight == 0.0) and item.weight not in {None, 0.0}:
            weight = item.weight
        trade_date = current.trade_date if current.trade_date else item.trade_date
        name = current.name if current.name else item.name
        merged[key] = IndexMemberItem(index_code=current.index_code, code=current.code, name=name, weight=weight, trade_date=trade_date)
    return sorted(merged.values(), key=lambda item: (item.code, item.trade_date))


def _fill_index_member_names(items: list[IndexMemberItem]) -> list[IndexMemberItem]:
    missing_codes = sorted({item.code for item in items if item.name == ""})
    if missing_codes == []:
        return items
    stock_names = {item.code: item.name for item in get_local_stock_catalog(missing_codes, "", "", "", True) if item.name != ""}
    if stock_names == {}:
        return items
    return [item.model_copy(update={"name": stock_names.get(item.code, item.name)}) if item.name == "" else item for item in items]


def _build_index_member_requests(index_code: str, trade_date: str, current_items: list[IndexMemberItem]) -> list[tuple[str, str]]:
    if current_items == []:
        return [(index_code, trade_date)]
    if any(item.name == "" for item in current_items):
        return [(index_code, trade_date)]
    return []


def _filter_usable_local_index_items(items: list[IndexQuoteItem], freq: str) -> list[IndexQuoteItem]:
    items = _scoped_indexes(items)
    if freq != "1d":
        return items
    return [item for item in items if _is_index_quote_row_usable(item)]


def index_daily_repair_gap(request: IndexQuotesRequest) -> str:
    """Verify the fixed repair scope against durable daily facts and calendar rows."""
    for code in request.index_codes:
        require_index_scope(code)
    start = request.trade_date or request.start_date
    end = request.trade_date or request.end_date
    calendar = get_local_trading_calendar("SSE", start, end, None)
    expected_days = (date.fromisoformat(end) - date.fromisoformat(start)).days + 1
    calendar_dates = {item.trade_date for item in calendar}
    if len(calendar_dates) != expected_days or any(day < start or day > end for day in calendar_dates):
        return f"指数日线补采交易日历缺失: expected_days={expected_days} actual_days={len(calendar_dates)}"
    open_dates = sorted(item.trade_date for item in calendar if item.is_open)
    if not open_dates:
        return "指数日线补采区间没有开市日"
    items = get_local_index_quotes(request.index_codes, "1d", request.trade_date, request.start_date, request.end_date, None)
    present = {(item.index_code, item.trade_time) for item in _filter_usable_local_index_items(items, "1d")}
    missing_count = 0
    samples = []
    for code in request.index_codes:
        for day in open_dates:
            if (code, day) not in present:
                missing_count += 1
                if len(samples) < 10:
                    samples.append(f"{code}:{day}")
    if missing_count:
        return f"指数日线补采事实覆盖不完整: missing={missing_count} sample={','.join(samples)}"
    return ""


def _build_quote_steps(request_freq: str, request_count: int | None, settings: QuoteMuxSettings) -> tuple[ProviderStep[IndexQuoteItem], ...]:
    handlers = {
        "get_index_quotes": lambda instance: lambda index_codes, missing_start, missing_end: _scoped_indexes(_source_package_call(instance.package_id, "get_index_quotes", index_codes, request_freq, "", missing_start, missing_end, request_count)),
    }
    return SourceInstanceExecutor(settings).build_steps("indexes.quotes.daily", handlers, INDEX_QUOTE_SOURCE_ORDER)


def _build_member_steps(settings: QuoteMuxSettings) -> tuple[ProviderStep[IndexMemberItem], ...]:
    def fetch(instance, index_code: str, trade_date: str) -> list[IndexMemberItem]:
        items = _scoped_members(_source_package_call(instance.package_id, "get_index_members", index_code, trade_date))
        if trade_date and any(item.trade_date != trade_date or item.index_code != index_code for item in items):
            raise ValueError("index member provider did not supply the exact requested historical date")
        return items

    handlers = {
        "get_index_members": lambda instance: lambda request_index_code, request_trade_date: fetch(instance, request_index_code, request_trade_date),
    }
    return SourceInstanceExecutor(settings).build_steps("indexes.members", handlers, ("tushare", "efinance", "mootdx", "akshare"))


class QuoteMuxIndexes:
    def __init__(self, settings: QuoteMuxSettings) -> None:
        self._settings = settings

    def get_catalog(self, category: str, market: str, publisher: str, status: str, limit: int, offset: int) -> list[IndexCatalogItem]:
        require_index_scope("", market, publisher)
        actual_limit = ensure_limit(limit)
        actual_market = _normalize_catalog_market(market)
        store_identity = {"category": category, "market": actual_market, "publisher": publisher, "status": status}
        handlers = {
            "get_index_catalog": lambda instance: lambda: _scoped_indexes(_source_package_call(instance.package_id, "get_index_catalog", "", category, actual_market, publisher, status)),
        }
        items, _ = execute_capability_query(
            CapabilityQuerySpec(
                capability_id="indexes.catalog",
                store_identity=store_identity,
                model_type=IndexCatalogItem,
                key_fields=("index_code",),
                sort_fields=("index_code",),
                request_builder=lambda current_items: [()] if current_items == [] else [],
                provider_steps=lambda: SourceInstanceExecutor(self._settings).build_steps("indexes.catalog", handlers, ("tushare",)),
                source_order=self._settings.get_contract_source_order("indexes.catalog", ("tushare",)),
                base_items=_scoped_indexes(get_local_index_catalog([])),
                filter_items=_scoped_indexes,
                base_source_name="ref.index",
                fact_ref_writer=get_fact_ref_writer("indexes.catalog"),
            )
        )
        filtered_items = _filter_catalog_items(items, category, actual_market, publisher, status)
        return sorted(filtered_items, key=lambda item: item.index_code)[offset: offset + actual_limit]

    def get_profile(self, index_code: str) -> IndexCatalogItem | None:
        require_index_scope(index_code)
        store_identity = {"index_code": index_code}
        local_items = _scoped_indexes(get_local_index_profile(index_code))
        canonical_code = normalize_index_code(index_code)
        if not local_items and canonical_code and canonical_code != index_code:
            local_items = _scoped_indexes(get_local_index_profile(canonical_code))
        handlers = {
            "get_index_catalog": lambda instance: lambda: _scoped_indexes(_source_package_call(instance.package_id, "get_index_catalog", index_code, "", "", "", "")),
        }
        items, _ = execute_capability_query(
            CapabilityQuerySpec(
                capability_id="indexes.profile",
                store_identity=store_identity,
                model_type=IndexCatalogItem,
                key_fields=("index_code",),
                sort_fields=("index_code",),
                request_builder=lambda current_items: [()] if current_items == [] else [],
                provider_steps=lambda: SourceInstanceExecutor(self._settings).build_steps("indexes.profile", handlers, ("tushare",)),
                source_order=self._settings.get_contract_source_order("indexes.profile", ("tushare",)),
                base_items=local_items,
                filter_items=_scoped_indexes,
                base_source_name="ref.index",
                fact_ref_writer=get_fact_ref_writer("indexes.profile"),
            )
        )
        return next(iter(_scoped_indexes(items)), None)

    def get_quotes(self, request: IndexQuotesRequest) -> list[IndexQuoteItem]:
        items, _ = self.get_quotes_with_report(request)
        return items

    def get_quotes_with_report(self, request: IndexQuotesRequest) -> tuple[list[IndexQuoteItem], ContractReport]:
        for code in request.index_codes:
            require_index_scope(code)
        if request.index_codes == []:
            return [], ContractReport.empty("indexes.quotes.daily")
        actual_limit = ensure_limit(request.limit)
        actual_freq = request.freq or "1d"
        request_freq = _fallback_quote_freq(actual_freq)
        request_count = _fallback_quote_count(actual_freq, request.count)
        store_enabled = actual_freq not in {"1w", "1mo"}
        store_identity = {
            "index_codes": list(request.index_codes),
            "freq": actual_freq,
            "trade_date": request.trade_date,
            "start_date": request.start_date,
            "end_date": request.end_date,
            "count": request.count,
        }
        local_items = _filter_usable_local_index_items(
            get_local_index_quotes(request.index_codes, request_freq, request.trade_date, request.start_date, request.end_date, request_count),
            request_freq,
        )
        merged_items, report = execute_capability_query(
            CapabilityQuerySpec(
                capability_id="indexes.quotes.daily",
                store_identity=store_identity,
                model_type=IndexQuoteItem,
                key_fields=("index_code", "trade_time", "freq"),
                sort_fields=("index_code", "trade_time"),
                request_builder=lambda items: _build_missing_quote_requests(request.index_codes, items, request_freq, request.trade_date, request.start_date, request.end_date, request_count, self._settings),
                provider_steps=lambda: _build_quote_steps(request_freq, request_count, self._settings),
                source_order=self._settings.get_contract_source_order("indexes.quotes.daily", INDEX_QUOTE_SOURCE_ORDER),
                base_items=local_items,
                filter_items=_scoped_indexes,
                base_source_name="fact.index_bar_1d",
                store_enabled=store_enabled,
                fact_ref_writer=get_fact_ref_writer("indexes.quotes.daily") if request_freq == "1d" else None,
            )
        )
        trimmed_items = trim_items_per_key(_scoped_indexes(merged_items), "index_code", "trade_time", request.count)
        sorted_items = sort_items(trimmed_items, ("index_code", "trade_time"))
        return sorted_items[:actual_limit], report

    def get_members(self, request: IndexMembersRequest) -> list[IndexMemberItem]:
        items, _ = self.get_members_with_report(request)
        return items

    def get_members_with_report(self, request: IndexMembersRequest) -> tuple[list[IndexMemberItem], ContractReport]:
        from quotemux.index_member_capture import cache_identity, capture_members

        require_member_index(request.index_code)
        cache = get_postgres_cache_store()
        cached = cache.read("indexes.members", cache_identity(request))
        if cached.hit:
            items = _scoped_members([IndexMemberItem(**payload) for payload in cached.items])
            if items or request.trade_date:
                return _fill_index_member_names(items), ContractReport(contract_name="indexes.members").with_store_stats(hit=True)
        if cached.partial_hit or (request.trade_date and cached.detail.get("reason") == "audited_namespace_required"):
            raise ValueError("audited historical index member cache is incomplete or requires migration")
        if request.trade_date:
            captured = capture_members(request, self._settings, cache)
            report = ContractReport(contract_name="indexes.members").with_store_stats(miss=True, write=captured.store_write_count > 0)
            return _fill_index_member_names(_scoped_members(list(captured.items))), report
        # Undated provider results describe current membership only.  They cannot
        # enter the versioned historical cache or acquire an invented trade_date.
        store_identity = {"index_code": request.index_code, "trade_date": request.trade_date}
        merged_items, report = execute_capability_query(
            CapabilityQuerySpec(
                capability_id="indexes.members",
                store_identity=store_identity,
                model_type=IndexMemberItem,
                filter_items=_scoped_members,
                key_fields=("index_code", "code"),
                sort_fields=("code", "trade_date"),
                request_builder=lambda current_items: _build_index_member_requests(request.index_code, request.trade_date, current_items),
                provider_steps=lambda: _build_member_steps(self._settings),
                source_order=self._settings.get_contract_source_order("indexes.members", ("tushare", "efinance", "mootdx", "akshare")),
                store_enabled=False,
            )
        )
        normalized_items = _merge_index_members(_scoped_members(merged_items))
        if normalized_items == []:
            return [], report
        named_items = _fill_index_member_names(normalized_items)
        return named_items, report
