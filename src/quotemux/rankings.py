from __future__ import annotations

from dataclasses import replace
from datetime import date, timedelta
from functools import partial

from platform_models import RankingBrokerPickItem, RankingResearchReportItem
from quotemux.capabilities.inventory import package_orders
from pydantic import BaseModel
from quotemux.reports import ContractReport
from quotemux.research_rankings import (
    BROKER_PICKS_CAPABILITY, RANKING_KEYS, REPORT_LOOKBACK_DAYS, RESEARCH_REPORTS_CAPABILITY,
    ranking_request_identity, ranking_sample_payloads,
)
from quotemux.runtime_core.executor import SourceInstanceExecutor, run_fallback_chain_with_report
from quotemux.source_packages.registry import get_default_source_package_registry
from quotemux.settings import QuoteMuxSettings
from quotemux.store import load_store_result, store_result
from quotemux.strict_read import is_strict_public_read, reject_in_strict_public_read


def _scoped_handler(manifest, capability_id: str) -> str:
    if f"{capability_id}:shsz_ordinary_a_v1" not in manifest.capability_tags:
        return ""
    try:
        name = manifest.get_handler_name_for_capability(capability_id)
    except KeyError:
        return ""
    return name if name in manifest.list_handler_names() else ""


def _fetch_sample[T: BaseModel](
    package_id: str, name: str, capability_id: str, identity: dict[str, object], model_type: type[T],
) -> list[T]:
    registry = get_default_source_package_registry()
    if _scoped_handler(registry.get_manifest(package_id), capability_id) != name:
        raise ValueError("ranking scope changed before dispatch")
    handler = registry.get_handler(package_id, name)
    if capability_id == BROKER_PICKS_CAPABILITY:
        items = handler(identity["trade_month"], identity["limit"])
    else:
        items = handler("", identity["start_date"], identity["end_date"], identity["limit"])
    if not isinstance(items, (list, tuple)):
        raise ValueError("invalid ranking response")
    payloads = ranking_sample_payloads(capability_id, identity, items)
    if items and not payloads:
        raise ValueError("invalid ranking sample")
    return [model_type(**row) for row in payloads]


class QuoteMuxRankings:
    def __init__(self, settings: QuoteMuxSettings) -> None:
        self._settings = settings

    def _get_sample_with_report[T: BaseModel](
        self, capability_id: str, request: dict[str, object], model_type: type[T], *, refresh: bool,
    ) -> tuple[list[T], ContractReport]:
        identity = ranking_request_identity(capability_id, request)
        windows = [identity]
        if (capability_id == RESEARCH_REPORTS_CAPABILITY and not is_strict_public_read()
                and all(request[field] == "" for field in ("trade_date", "start_date", "end_date"))):
            today = date.fromisoformat(str(identity["end_date"]))
            windows.append({**identity, "start_date": (today - timedelta(days=REPORT_LOOKBACK_DAYS)).isoformat()})
        if not refresh:
            for window in windows:
                cached, read = load_store_result(capability_id, window, model_type)
                if read.hit and cached:
                    payloads = ranking_sample_payloads(capability_id, window, cached)
                    if payloads and len(payloads) == len(cached):
                        return [model_type(**row) for row in payloads], ContractReport.empty(capability_id).with_store_stats(hit=True)
        identity = windows[-1]
        reject_in_strict_public_read(f"ranking_sample_missing:{capability_id}")
        registry = get_default_source_package_registry()
        handlers = {}
        for manifest in registry.list_packages():
            name = _scoped_handler(manifest, capability_id)
            if name:
                handlers[name] = lambda instance, handler=name: partial(
                    _fetch_sample, instance.package_id, handler, capability_id, identity, model_type,
                )
        declared, _ = package_orders(tuple(registry.list_packages())).get(capability_id, ((), ()))
        steps = SourceInstanceExecutor(self._settings).build_steps(
            capability_id, handlers, declared or self._settings.enabled_sources,
        )
        steps = tuple(
            step for step in steps
            if _scoped_handler(registry.get_manifest(step.name), capability_id) == step.handler
        )
        if not steps:
            return [], replace(ContractReport.empty(capability_id), degraded=True).with_store_stats(miss=True)
        items, fallback = run_fallback_chain_with_report(
            capability_id, [], RANKING_KEYS[capability_id], lambda rows: [] if rows else [()],
            steps, tuple(step.step_id for step in steps) if self._settings.enabled_sources else (),
        )
        report = ContractReport.from_fallback_report(capability_id, fallback, degraded=not items)
        # A successful empty page and an adopted page can come from different
        # instances of the same package. Record the actual winner explicitly.
        report = replace(report, source_instance_reports=tuple(
            replace(instance, adopted=step.provider_hit)
            for instance, step in zip(report.source_instance_reports, fallback.steps, strict=True)
        ))
        stored = store_result(capability_id, identity, items, report) if items else None
        return items, report.with_store_stats(miss=True, write=stored is not None and stored.status == "write")

    def get_research_reports(self, trade_date: str, start_date: str, end_date: str, limit: int) -> list[RankingResearchReportItem]:
        items, _ = self.get_research_reports_with_report(trade_date, start_date, end_date, limit)
        return items

    def get_research_reports_with_report(
        self, trade_date: str, start_date: str, end_date: str, limit: int, *, refresh: bool = False,
    ) -> tuple[list[RankingResearchReportItem], ContractReport]:
        request = {"trade_date": trade_date, "start_date": start_date, "end_date": end_date, "limit": limit}
        return self._get_sample_with_report(RESEARCH_REPORTS_CAPABILITY, request, RankingResearchReportItem, refresh=refresh)

    def get_broker_monthly_picks(self, trade_month: str, limit: int) -> list[RankingBrokerPickItem]:
        items, _ = self.get_broker_monthly_picks_with_report(trade_month, limit)
        return items

    def get_broker_monthly_picks_with_report(
        self, trade_month: str, limit: int, *, refresh: bool = False,
    ) -> tuple[list[RankingBrokerPickItem], ContractReport]:
        request = {"trade_month": trade_month, "limit": limit}
        return self._get_sample_with_report(BROKER_PICKS_CAPABILITY, request, RankingBrokerPickItem, refresh=refresh)
