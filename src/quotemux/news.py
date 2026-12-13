from __future__ import annotations

import pandas as pd

from platform_models import NewsEventItem, NewsEventQueryResult, NewsEventSourceItem
from quotemux.infra.common import format_date_value
from quotemux.infra.db.news_reads import load_news_event_frame, load_news_event_source_frame
from quotemux.news_scope import (
    NEWS_CAPABILITY, NEWS_FACT_SOURCE, NEWS_NATIVE_SOURCE, NEWS_PROVIDER_SCOPE_TAG,
    news_event_matches, news_request_identity, news_stock_bindings,
)
from quotemux.reports import ContractReport
from quotemux.runtime_core.executor import SourceInstanceExecutor, run_fallback_chain_with_report
from quotemux.source_packages.registry import get_default_source_package_registry
from quotemux.settings import QuoteMuxSettings
from quotemux.store import load_store_result, store_result
from quotemux.strict_read import is_strict_public_read


def _source_package_call(package_id: str, handler_name: str, *args: object) -> object:
    if package_id != NEWS_NATIVE_SOURCE:
        return []
    registry = get_default_source_package_registry()
    manifest = registry.get_manifest(package_id)
    if (
        manifest.origin != "builtin"
        or NEWS_PROVIDER_SCOPE_TAG not in manifest.capability_tags
        or manifest.get_handler_name_for_capability(NEWS_CAPABILITY) != handler_name
        or manifest.get_handler_target(handler_name) != "quotemux_packages.akshare.source:get_news_events"
    ):
        return []
    handler = registry.get_handler(package_id, handler_name)
    return handler(*args)


def _to_text_list(value: object) -> list[str]:
    if value is None:
        return []
    if isinstance(value, list):
        return [str(item) for item in value if str(item) != ""]
    if isinstance(value, tuple):
        return [str(item) for item in value if str(item) != ""]
    try:
        if pd.isna(value):
            return []
    except TypeError:
        pass
    text = str(value)
    return [text] if text != "" else []


def _read_news_events(
    trade_date: str,
    announcement_date: str,
    crawl_date: str,
    stock_code: str,
    event_type: str,
    min_importance_score: int | None,
    sort_by: str,
    limit: int,
    offset: int,
    include_content_text: bool,
) -> list[NewsEventItem]:
    frame = load_news_event_frame(
        trade_date,
        announcement_date,
        crawl_date,
        stock_code,
        event_type,
        min_importance_score,
        sort_by,
        limit,
        offset,
        include_content_text,
    )
    if frame.empty:
        return []
    items: list[NewsEventItem] = []
    for _, row in frame.iterrows():
        items.append(
            NewsEventItem(
                event_id=str(row["event_id"]),
                trade_date=format_date_value(row["trade_date"]),
                announcement_time=str(row["announcement_time"]),
                crawl_time=str(row["crawl_time"]),
                session_tag=str(row["session_tag"]),
                event_type=str(row["event_type"]),
                title=str(row["title"]),
                summary=str(row["summary"]),
                content_text=str(row["content_text"]) if include_content_text and "content_text" in row else "",
                importance_score=int(row["importance_score"]) if pd.notna(row["importance_score"]) else 0,
                sentiment=str(row["sentiment"]),
                source_name=str(row["source_name"]),
                primary_detail_url=str(row["primary_detail_url"]),
                related_stock_codes=row["related_stock_codes"],
                related_stock_names=row["related_stock_names"],
                related_concept_ids=_to_text_list(row["related_concept_ids"]),
                related_concept_names=_to_text_list(row["related_concept_names"]),
                topic_tags=_to_text_list(row["topic_tags"]),
                mentioned_stock_codes=row["mentioned_stock_codes"],
                mentioned_stock_names=row["mentioned_stock_names"],
                mentioned_concept_names=_to_text_list(row["mentioned_concept_names"]),
            )
        )
    return items


def _read_news_event_sources(event_ids: list[str]) -> dict[str, list[NewsEventSourceItem]]:
    frame = load_news_event_source_frame(event_ids)
    if frame.empty:
        return {}
    sources_by_event_id: dict[str, list[NewsEventSourceItem]] = {}
    for _, row in frame.iterrows():
        event_id = str(row["event_id"])
        sources_by_event_id.setdefault(event_id, []).append(
            NewsEventSourceItem(
                source_table=str(row["source_table"]),
                source_record_id=str(row["source_record_id"]),
                source_name=str(row["source_name"]),
                source_type=str(row["source_type"]),
                detail_url=str(row["detail_url"]),
                announcement_time=str(row["announcement_time"]),
                crawl_time=str(row["crawl_time"]),
            )
        )
    return sources_by_event_id


def _request(
    trade_date: str, announcement_date: str, crawl_date: str, stock_code: str, event_type: str,
    min_importance_score: int | None, sort_by: str, limit: int, offset: int,
    include_sources: bool, include_content_text: bool,
) -> dict[str, object]:
    return news_request_identity({
        "trade_date": trade_date, "announcement_date": announcement_date, "crawl_date": crawl_date,
        "stock_code": stock_code, "event_type": event_type, "min_importance_score": min_importance_score,
        "sort_by": sort_by, "limit": limit, "offset": offset,
        "include_sources": include_sources, "include_content_text": include_content_text,
    })


def _local_page(identity: dict[str, object]) -> list[NewsEventItem]:
    filters = {key: value for key, value in identity.items() if key != "include_sources"}
    items = _read_news_events(**filters)
    if identity["include_sources"] and items:
        sources = _read_news_event_sources([item.event_id for item in items])
        return [item.model_copy(update={"sources": sources.get(item.event_id, [])}) for item in items]
    return items


def _write_page(identity: dict[str, object], items: list[NewsEventItem], source: str) -> ContractReport:
    report = ContractReport.empty(NEWS_CAPABILITY, source, bool(items))
    if not items or is_strict_public_read():
        return report
    result = store_result(NEWS_CAPABILITY, {**identity, "news_page_source": source}, items, report)
    return report.with_store_stats(write=result.status == "write")


class QuoteMuxNews:
    def __init__(self, settings: QuoteMuxSettings) -> None:
        self._settings = settings

    def get_events(
        self,
        trade_date: str,
        announcement_date: str,
        crawl_date: str,
        stock_code: str,
        event_type: str,
        min_importance_score: int | None,
        sort_by: str,
        limit: int,
        offset: int,
        include_sources: bool,
        include_content_text: bool,
    ) -> NewsEventQueryResult:
        identity = _request(trade_date, announcement_date, crawl_date, stock_code, event_type, min_importance_score,
                            sort_by, limit, offset, include_sources, include_content_text)
        if not identity["trade_date"] or not limit:
            return NewsEventQueryResult()
        store_items, store_read = load_store_result(NEWS_CAPABILITY, identity, NewsEventItem)
        if store_read.hit and store_items:
            return NewsEventQueryResult(events=store_items)
        items = _local_page(identity)
        if items:
            if not is_strict_public_read():
                _write_page(identity, items, NEWS_FACT_SOURCE)
            return NewsEventQueryResult(events=items)
        if is_strict_public_read() or str(identity["stock_code"]).endswith(".HK"):
            return NewsEventQueryResult()
        if self._settings.enabled_sources and NEWS_NATIVE_SOURCE not in self._settings.enabled_sources:
            return NewsEventQueryResult()
        native_identity = {**identity, "news_page_source": NEWS_NATIVE_SOURCE}
        store_items, store_read = load_store_result(NEWS_CAPABILITY, native_identity, NewsEventItem)
        if store_read.hit and store_items:
            return NewsEventQueryResult(events=store_items)
        items = self._read_provider_events(**identity)
        _write_page(identity, items, NEWS_NATIVE_SOURCE)
        return NewsEventQueryResult(events=items)

    def _read_provider_events(
        self,
        trade_date: str,
        announcement_date: str,
        crawl_date: str,
        stock_code: str,
        event_type: str,
        min_importance_score: int | None,
        sort_by: str,
        limit: int,
        offset: int,
        include_sources: bool,
        include_content_text: bool,
    ) -> list[NewsEventItem]:
        handlers = {
            "get_news_events": lambda instance: lambda: _source_package_call(
                instance.package_id,
                "get_news_events",
                trade_date,
                announcement_date,
                crawl_date,
                stock_code,
                event_type,
                min_importance_score,
                sort_by,
                limit + offset,
                0,
                include_sources,
                include_content_text,
            ),
        }
        provider_settings = QuoteMuxSettings(
            enabled_sources=(NEWS_NATIVE_SOURCE,), contract_source_orders={NEWS_CAPABILITY: (NEWS_NATIVE_SOURCE,)},
        )
        items, _ = run_fallback_chain_with_report(
            NEWS_CAPABILITY,
            [],
            ("event_id",),
            lambda current_items: [()] if current_items == [] else [],
            SourceInstanceExecutor(provider_settings).build_steps(NEWS_CAPABILITY, handlers, (NEWS_NATIVE_SOURCE,)),
            (NEWS_NATIVE_SOURCE,),
        )
        eligible = []
        identity = _request(trade_date, announcement_date, crawl_date, stock_code, event_type, min_importance_score,
                            sort_by, limit, offset, include_sources, include_content_text)
        for item in items:
            bindings = news_stock_bindings(item.model_dump())
            if bindings is None:
                continue
            projected = item.model_copy(update={
                **bindings, "sources": item.sources if include_sources else [],
                "content_text": item.content_text if include_content_text else "",
            })
            if news_event_matches(projected.model_dump(), identity):
                eligible.append(projected)
        return eligible[offset:offset + limit]

    def update_events_capture(
        self,
        trade_date: str,
        announcement_date: str,
        crawl_date: str,
        stock_code: str,
        event_type: str,
        min_importance_score: int | None,
        sort_by: str,
        limit: int,
        offset: int,
        include_sources: bool,
        include_content_text: bool,
    ) -> tuple[list[NewsEventItem], ContractReport]:
        identity = _request(trade_date, announcement_date, crawl_date, stock_code, event_type, min_importance_score,
                            sort_by, limit, offset, include_sources, include_content_text)
        items = _local_page(identity) if identity["trade_date"] and limit else []
        return items, _write_page(identity, items, NEWS_FACT_SOURCE)
