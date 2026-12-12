from __future__ import annotations

from datetime import date, timedelta

from platform_models import RankingBrokerPickItem, RankingResearchReportItem
from pydantic import BaseModel
from quotemux.reports import ContractReport
from quotemux.research_rankings import (
    BROKER_PICKS_CAPABILITY, RANKING_HANDLERS, RANKING_KEYS, RANKING_PROVIDERS, REPORT_LOOKBACK_DAYS, RESEARCH_REPORTS_CAPABILITY,
    ranking_request_identity, ranking_sample_payloads,
)
from quotemux.runtime_core.executor import SourceInstanceExecutor, run_fallback_chain_with_report
from quotemux.source_packages.registry import get_default_source_package_registry
from quotemux.settings import QuoteMuxSettings
from quotemux.store import load_store_result, store_result
from quotemux.strict_read import is_strict_public_read, reject_in_strict_public_read


# Earlier package releases registered the same handlers but discarded the original exchange.
_RANKING_SCOPE_DECLARATIONS = {
    ("akshare", RESEARCH_REPORTS_CAPABILITY): "东方财富研报列表，仅返回分页内符合沪深身份和日期的样本",
    ("tushare", RESEARCH_REPORTS_CAPABILITY): "仅从原始沪深证券研报中取指定区间样本",
    ("tushare", BROKER_PICKS_CAPABILITY): "按原始沪深证券身份筛选券商月度金股后排序",
}


def _scoped_ranking_source(package_id: str, capability_id: str, identity: dict[str, object]) -> tuple[dict[str, object], ...]:
    declaration = _RANKING_SCOPE_DECLARATIONS.get((package_id, capability_id))
    if declaration is None:
        return ()
    registry = get_default_source_package_registry()
    manifest = registry.get_manifest(package_id)
    name = RANKING_HANDLERS[capability_id]
    if manifest.origin != "builtin" or not any(
        capability.capability_id == capability_id and capability.handler_name == name and capability.notes == declaration
        for capability in manifest.capabilities
    ):
        return ()
    if manifest.get_handler_target(name) != f"quotemux_packages.{package_id}.source:{name}":
        return ()
    handler = registry.get_handler(package_id, name)
    limit = identity["limit"]
    if capability_id == BROKER_PICKS_CAPABILITY:
        items = handler(identity["trade_month"], limit)
    else:
        items = handler("", identity["start_date"], identity["end_date"], limit)
    return ranking_sample_payloads(capability_id, identity, items) if isinstance(items, (list, tuple)) else ()


class QuoteMuxRankings:
    def __init__(self, settings: QuoteMuxSettings) -> None:
        self._settings = settings

    def _get_sample_with_report[T: BaseModel](
        self, capability_id: str, request: dict[str, object], model_type: type[T], *, refresh: bool,
    ) -> tuple[list[T], ContractReport]:
        identity = ranking_request_identity(capability_id, request)
        if not refresh:
            cached, read = load_store_result(capability_id, identity, model_type)
            if read.hit:
                return list(cached), ContractReport.empty(capability_id).with_store_stats(hit=True)
        if (capability_id == RESEARCH_REPORTS_CAPABILITY and not is_strict_public_read()
                and all(request[field] == "" for field in ("trade_date", "start_date", "end_date"))):
            today = date.fromisoformat(str(identity["end_date"]))
            identity = {**identity, "start_date": (today - timedelta(days=REPORT_LOOKBACK_DAYS)).isoformat()}
            if not refresh:
                cached, read = load_store_result(capability_id, identity, model_type)
                if read.hit:
                    return list(cached), ContractReport.empty(capability_id).with_store_stats(hit=True)
        reject_in_strict_public_read(f"ranking_sample_missing:{capability_id}")
        handler_name = RANKING_HANDLERS[capability_id]
        source_order = RANKING_PROVIDERS[capability_id]
        handlers = {
            handler_name: lambda instance: lambda: [
                model_type(**payload) for payload in _scoped_ranking_source(instance.package_id, capability_id, identity)
            ],
        }
        items, fallback = run_fallback_chain_with_report(
            capability_id,
            [],
            RANKING_KEYS[capability_id],
            lambda current_items: [()] if current_items == [] else [],
            SourceInstanceExecutor(self._settings).build_steps(capability_id, handlers, source_order),
            self._settings.get_contract_source_order(capability_id, source_order),
        )
        report = ContractReport.from_fallback_report(capability_id, fallback, degraded=not items)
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
