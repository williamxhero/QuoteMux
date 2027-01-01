from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
import inspect
import threading
import time
from typing import Callable, Generic, Mapping, Sequence, TypeVar

from pydantic import BaseModel

from quotemux.config_runtime.models import SourceInstanceConfig
from quotemux.config_runtime.runtime import get_config_runtime
from quotemux.provider_timeout.adaptive import resolve_capability_timeout
from quotemux.provider_timeout.metrics import record_capability_timeout_metric
from quotemux.provider_timeout.policy import CapabilityTimeoutMetric, TIMEOUT_STATUS_EMPTY, TIMEOUT_STATUS_ERROR, TIMEOUT_STATUS_SUCCESS, TIMEOUT_STATUS_TIMEOUT
from quotemux.provider_timeout.runtime import run_provider_request
from quotemux.runtime_core.audit import record_provider_event
from quotemux.contracts.policies import get_contract_policy_template
from quotemux.contracts.strategies import MERGE_STRATEGY_APPEND_DEDUPE, MERGE_STRATEGY_FIELD_CONSENSUS, MERGE_STRATEGY_FIRST_SUCCESS, MERGE_STRATEGY_FRESHEST_WINS, MERGE_STRATEGY_PRIORITY_FALLBACK, MERGE_STRATEGY_RAW_PASSTHROUGH, normalize_merge_strategy
from quotemux.settings import QuoteMuxSettings
from quotemux.source_packages.registry import get_default_source_package_registry
from quotemux.strict_read import StrictReadViolation


T = TypeVar("T", bound=BaseModel)


@dataclass(frozen=True)
class ProviderStep(Generic[T]):
    name: str
    fetcher: Callable[..., list[T]]
    source_instance_id: str = ""
    handler: str = ""
    requires_active_instance: bool = False
    planned_capability: str = ""

    @property
    def step_id(self) -> str:
        if self.source_instance_id != "":
            return self.source_instance_id
        return self.name


@dataclass(frozen=True)
class ProviderMergeStats:
    name: str
    package_id: str
    source_instance_id: str
    handler: str
    request_count: int
    fetched_row_count: int
    added_count: int
    filled_field_count: int
    conflict_count: int
    skipped_count: int
    error_count: int
    elapsed_ms: float

    @property
    def provider_hit(self) -> bool:
        return (self.added_count + self.filled_field_count) > 0


@dataclass(frozen=True)
class FallbackReport:
    contract_name: str
    profile_id: str
    profile_version: str
    steps: tuple[ProviderMergeStats, ...]

    def provider_hit_counts(self) -> dict[str, int]:
        counts: dict[str, int] = {}
        for step in self.steps:
            counts[step.package_id] = counts.get(step.package_id, 0) + int(step.provider_hit)
        return counts

    def provider_request_counts(self) -> dict[str, int]:
        counts: dict[str, int] = {}
        for step in self.steps:
            counts[step.package_id] = counts.get(step.package_id, 0) + step.request_count
        return counts

    def total_conflict_count(self) -> int:
        return sum(step.conflict_count for step in self.steps)

    def total_error_count(self) -> int:
        return sum(step.error_count for step in self.steps)

    def total_skipped_count(self) -> int:
        return sum(step.skipped_count for step in self.steps)


@dataclass(frozen=True)
class ProviderFetchResult(Generic[T]):
    step: ProviderStep[T]
    items: tuple[T, ...]
    request_count: int
    error_count: int
    elapsed_ms: float
    budget_skipped_request_count: int = 0

    @property
    def fetched_row_count(self) -> int:
        return len(self.items)


@dataclass(frozen=True)
class _ProviderCooldownState:
    consecutive_errors: int
    until: float


PROVIDER_COOLDOWN_ERROR_THRESHOLD = 3
PROVIDER_COOLDOWN_SECONDS = 300.0

_PROVIDER_COOLDOWN_LOCK = threading.Lock()
_PROVIDER_COOLDOWNS: dict[tuple[str, str], _ProviderCooldownState] = {}


@dataclass(frozen=True)
class CapabilityTimeoutBudget:
    timeout_seconds: float
    started_at: float

    def remaining_seconds(self) -> float:
        return self.timeout_seconds - (time.perf_counter() - self.started_at)

    def elapsed_ms(self) -> float:
        return (time.perf_counter() - self.started_at) * 1000


class SourceInstanceExecutor:
    def __init__(self, settings: QuoteMuxSettings) -> None:
        self._settings = settings

    def build_steps(
        self,
        contract_name: str,
        handlers: Mapping[str, object],
        fallback_order: tuple[str, ...],
    ) -> tuple[ProviderStep[T], ...]:
        instances = self._settings.get_contract_source_instances(contract_name, fallback_order)
        if not instances:
            return ()
        registry = get_default_source_package_registry()
        steps: list[ProviderStep[T]] = []
        for instance in instances:
            if instance.enabled is not True:
                continue
            try:
                manifest = registry.get_manifest(instance.package_id)
                handler_name = manifest.get_handler_name_for_capability(contract_name)
            except KeyError:
                continue
            fetcher_builder = handlers.get(handler_name)
            if not callable(fetcher_builder):
                fetcher_builder = None
                legacy_handler = handlers.get(instance.package_id)
                if isinstance(legacy_handler, tuple) and len(legacy_handler) == 2 and legacy_handler[0] == handler_name:
                    fetcher_builder = legacy_handler[1]
            if fetcher_builder is None:
                continue
            steps.append(
                ProviderStep(
                    name=instance.package_id,
                    fetcher=fetcher_builder(instance),
                    source_instance_id=instance.instance_id,
                    handler=handler_name,
                    planned_capability=contract_name,
                    requires_active_instance=not getattr(self._settings, "enabled_sources", ()),
                )
            )
        return tuple(steps)


def _merge_model_lists(
    high_priority: Sequence[T],
    low_priority: Sequence[T],
    key_fields: tuple[str, ...],
) -> tuple[list[T], int, int, int]:
    merged: list[T] = []
    index_map: dict[tuple[object, ...], int] = {}
    added_count = 0
    filled_field_count = 0
    conflict_count = 0
    for item in high_priority:
        key = tuple(getattr(item, field) for field in key_fields)
        index_map[key] = len(merged)
        merged.append(item.model_copy(deep=True))
    for item in low_priority:
        key = tuple(getattr(item, field) for field in key_fields)
        if key not in index_map:
            index_map[key] = len(merged)
            merged.append(item.model_copy(deep=True))
            added_count += 1
            continue
        current = merged[index_map[key]]
        payload = current.model_dump()
        for field_name, value in item.model_dump().items():
            if field_name in key_fields:
                continue
            if _is_empty_value(payload[field_name]) and not _is_empty_value(value):
                payload[field_name] = value
                filled_field_count += 1
                continue
            if not _is_empty_value(payload[field_name]) and not _is_empty_value(value) and payload[field_name] != value:
                conflict_count += 1
        merged[index_map[key]] = type(current)(**payload)
    return merged, added_count, filled_field_count, conflict_count


def _is_empty_value(value: object) -> bool:
    return value is None or value == ""


def _is_number(value: object) -> bool:
    return isinstance(value, (int, float)) and not isinstance(value, bool)


def _weighted_median(values: list[tuple[float, float]]) -> float:
    ordered = sorted(values, key=lambda item: item[0])
    total_weight = sum(weight for _, weight in ordered)
    if total_weight <= 0:
        return ordered[0][0]
    cursor = 0.0
    for value, weight in ordered:
        cursor += weight
        if cursor >= total_weight / 2.0:
            return value
    return ordered[-1][0]


def _result_score(result: ProviderFetchResult[T], order_index: int) -> float:
    if result.fetched_row_count == 0 or result.error_count >= result.request_count:
        return 0.0
    # Preserve the former default vote weight for every package.
    baseline_weight = 0.5 * 0.45
    latency_score = 1.0 / (1.0 + result.elapsed_ms / 1000.0)
    priority_score = 1.0 / (1.0 + order_index)
    error_score = 1.0 - (result.error_count / max(1, result.request_count))
    presence_score = min(1.0, result.fetched_row_count)
    return round(baseline_weight + priority_score * 0.2 + latency_score * 0.2 + error_score * 0.1 + presence_score * 0.05, 6)


def _select_best_result(results: Sequence[ProviderFetchResult[T]], strategy: str) -> ProviderFetchResult[T] | None:
    valid_results = [result for result in results if result.fetched_row_count > 0]
    if valid_results == []:
        return None
    if strategy == MERGE_STRATEGY_FIRST_SUCCESS:
        return valid_results[0]
    if strategy == MERGE_STRATEGY_FRESHEST_WINS:
        freshest_result = max(valid_results, key=_result_latest_marker)
        if _result_latest_marker(freshest_result) != "":
            return freshest_result
    scores = {result.step.step_id: _result_score(result, index) for index, result in enumerate(results)}
    return max(valid_results, key=lambda item: scores[item.step.step_id])


def _merge_consensus_items(results: Sequence[ProviderFetchResult[T]], key_fields: tuple[str, ...], strategy: str) -> tuple[list[T], int]:
    scored_results = [(result, _result_score(result, index)) for index, result in enumerate(results) if result.fetched_row_count > 0]
    if scored_results == []:
        return [], 0
    keyed_payloads: dict[tuple[object, ...], list[tuple[dict[str, object], float, type[T]]]] = {}
    for result, score in scored_results:
        for item in result.items:
            payload = item.model_dump()
            key = tuple(payload[field] for field in key_fields)
            keyed_payloads.setdefault(key, []).append((payload, score, type(item)))
    merged_items: list[T] = []
    conflict_count = 0
    for payloads in keyed_payloads.values():
        template_payload, _, model_type = max(payloads, key=lambda item: item[1])
        merged_payload = dict(template_payload)
        for field_name in template_payload:
            if field_name in key_fields:
                continue
            values = [(payload[field_name], score) for payload, score, _ in payloads if not _is_empty_value(payload[field_name])]
            unique_values = {repr(value) for value, _ in values}
            if len(unique_values) > 1:
                conflict_count += 1
            if values == []:
                continue
            if strategy == MERGE_STRATEGY_FIELD_CONSENSUS and all(_is_number(value) for value, _ in values):
                merged_payload[field_name] = _weighted_median([(float(value), score) for value, score in values])
                continue
            ranked_values: dict[str, tuple[object, float]] = {}
            for value, score in values:
                value_key = repr(value)
                current_value, current_score = ranked_values.get(value_key, (value, 0.0))
                ranked_values[value_key] = (current_value, current_score + score)
            merged_payload[field_name] = max(ranked_values.values(), key=lambda item: item[1])[0]
        merged_items.append(model_type(**merged_payload))
    return merged_items, conflict_count


def _fetch_step_requests(contract_name: str, step: ProviderStep[T], requests: list[tuple[object, ...]], snapshot, budget: CapabilityTimeoutBudget, *, source_instance: SourceInstanceConfig | None, remaining_sources: int = 0) -> ProviderFetchResult[T]:
    fetched_items: list[T] = []
    error_count = 0
    elapsed_ms = 0.0
    # Hold back a share of the original deadline for each later source.
    # Recompute on entry to each source so unused time rolls forward.
    reserve = 0.0
    if remaining_sources > 1:
        remaining = max(0.0, budget.remaining_seconds())
        reserve = remaining - remaining / remaining_sources
    attempted = 0
    for request in requests:
        remaining = budget.remaining_seconds() - reserve
        # Subtracting the reserve can leave a sub-nanosecond residue.
        if remaining_sources and remaining < 1e-9:
            break
        attempted += 1
        started_at = time.perf_counter()
        try:
            request_items = run_provider_request(
                contract_name,
                step.name,
                step.step_id,
                step.handler,
                source_instance,
                lambda request=request: step.fetcher(*request),
                remaining,
            )
            fetched_items.extend(request_items)
        except StrictReadViolation:
            raise
        except Exception as exc:
            elapsed_ms += (time.perf_counter() - started_at) * 1000
            error_count += 1
            record_provider_event(
                contract_name,
                step.name,
                "error",
                {
                    "request": list(request),
                    "request_diagnostic": True,
                    "error": str(exc),
                    "profile_id": snapshot.profile_id,
                    "profile_version": snapshot.version,
                    "package_id": step.name,
                    "source_instance_id": step.step_id,
                    "handler": step.handler,
                },
            )
            continue
        elapsed_ms += (time.perf_counter() - started_at) * 1000
    return ProviderFetchResult(
        step=step, items=tuple(fetched_items), request_count=attempted,
        error_count=error_count, elapsed_ms=round(elapsed_ms, 3),
        budget_skipped_request_count=len(requests) - attempted,
    )


def _run_consensus_race_internal(
    contract_name: str,
    base_items: Sequence[T],
    key_fields: tuple[str, ...],
    request_builder: Callable[[list[T]], list[tuple[object, ...]]],
    steps: Sequence[ProviderStep[T]],
    source_order: tuple[str, ...],
    merge_strategy: str,
    *,
    snapshot=None,
    daily_observations: bool = False,
) -> tuple[list[T], FallbackReport]:
    if snapshot is None:
        snapshot = get_config_runtime().get_active_snapshot()
    budget = _start_capability_budget(contract_name)
    ordered_steps = _bound_steps(contract_name, steps, source_order, snapshot)
    results: list[ProviderFetchResult[T]] = []
    merge_strategy = normalize_merge_strategy(merge_strategy)
    # With daily observations the trade date is the only freshness marker.
    # Equal dates tie in source order. Keep whole candidates for the caller
    # to attribute, and continue looking for dates missing from earlier responses.
    per_day = daily_observations and merge_strategy in {
        MERGE_STRATEGY_FRESHEST_WINS, MERGE_STRATEGY_RAW_PASSTHROUGH,
    }
    merged_probe_items = [item.model_copy(deep=True) for item in base_items]
    for index, (step, source_instance) in enumerate(ordered_steps):
        requests = request_builder(merged_probe_items)
        if requests == []:
            results.append(ProviderFetchResult(step=step, items=(), request_count=0, error_count=0, elapsed_ms=0.0))
            break
        share_deadline = (
            contract_name == "stocks.quotes.daily"
            and merge_strategy == MERGE_STRATEGY_APPEND_DEDUPE
            and len(requests) > 1
        )
        result = _fetch_step_requests(
            contract_name, step, requests, snapshot, budget,
            source_instance=source_instance,
            remaining_sources=len(ordered_steps) - index if share_deadline else 0,
        )
        results.append(result)
        if not per_day and merge_strategy in {MERGE_STRATEGY_FIRST_SUCCESS, MERGE_STRATEGY_RAW_PASSTHROUGH} and result.fetched_row_count > 0:
            break
        if per_day or merge_strategy == MERGE_STRATEGY_APPEND_DEDUPE:
            merged_probe_items, _, _, _ = _merge_model_lists(merged_probe_items, list(result.items), key_fields)
        if merge_strategy == MERGE_STRATEGY_FIELD_CONSENSUS:
            merged_probe_items, _, _, _ = _merge_model_lists(merged_probe_items, list(result.items), key_fields)
    if results == []:
        report = FallbackReport(contract_name=contract_name, profile_id=snapshot.profile_id, profile_version=snapshot.version, steps=())
        _record_capability_timeout_result(contract_name, budget, (), 0)
        return [item.model_copy(deep=True) for item in base_items], report
    merge_counts: list[tuple[int, int, int]] = []
    if not per_day and merge_strategy in {MERGE_STRATEGY_FIRST_SUCCESS, MERGE_STRATEGY_FRESHEST_WINS, MERGE_STRATEGY_RAW_PASSTHROUGH}:
        best_result = _select_best_result(results, merge_strategy)
        merged_items = [item.model_copy(deep=True) for item in base_items]
        conflict_count = 0
        added = filled = 0
        if best_result is not None:
            merged_items, added, filled, conflict_count = _merge_model_lists(merged_items, list(best_result.items), key_fields)

        merge_counts = [
            (added, filled, conflict_count) if result is best_result else (0, 0, 0)
            for result in results
        ]
    elif merge_strategy == MERGE_STRATEGY_FIELD_CONSENSUS:
        consensus_items, conflict_count = _merge_consensus_items(results, key_fields, merge_strategy)
        merged_items, _, _, base_conflict_count = _merge_model_lists([item.model_copy(deep=True) for item in base_items], consensus_items, key_fields)
        conflict_count += base_conflict_count
        adopted_step_ids = {result.step.step_id for result in results if result.fetched_row_count > 0}
    elif per_day or merge_strategy == MERGE_STRATEGY_APPEND_DEDUPE:
        merged_items = [item.model_copy(deep=True) for item in base_items]
        for result in results:
            merged_items, added, filled, conflicts = _merge_model_lists(merged_items, result.items, key_fields)
            merge_counts.append((added, filled, conflicts))
    else:
        return _run_fallback_chain_internal(contract_name, base_items, key_fields, request_builder, steps, source_order)
    reports: list[ProviderMergeStats] = []
    for index, result in enumerate(results):
        # Consensus values can combine several sources without a single row owner.
        if merge_counts:
            added, filled, conflicts = merge_counts[index]
        else:
            adopted = result.step.step_id in adopted_step_ids
            added, filled, conflicts = (result.fetched_row_count, 0, conflict_count) if adopted else (0, 0, 0)
        skipped = result.request_count == 0
        record_provider_event(
            contract_name,
            result.step.name,
            "skipped" if skipped else ("success" if result.error_count < result.request_count else "error"),
            {
                "reason": "source_budget_exhausted" if result.budget_skipped_request_count else ("request_builder_empty" if skipped else ""),
                "budget_skipped_request_count": result.budget_skipped_request_count,
                "request_count": result.request_count,
                "fetched_row_count": result.fetched_row_count,
                "provider_hit": (added + filled) > 0,
                "request_error_count": result.error_count,
                **({"added_count": added, "filled_field_count": filled, "conflict_count": conflicts} if merge_counts else {}),
                "merge_strategy": merge_strategy,
                "elapsed_ms": result.elapsed_ms,
                "profile_id": snapshot.profile_id,
                "profile_version": snapshot.version,
                "package_id": result.step.name,
                "source_instance_id": result.step.step_id,
                "handler": result.step.handler,
            },
        )
        reports.append(
            ProviderMergeStats(
                name=result.step.name,
                package_id=result.step.name,
                source_instance_id=result.step.step_id,
                handler=result.step.handler,
                request_count=result.request_count,
                fetched_row_count=result.fetched_row_count,
                added_count=added,
                filled_field_count=filled,
                conflict_count=conflicts,
                skipped_count=int(skipped),
                error_count=result.error_count,
                elapsed_ms=result.elapsed_ms,
            )
        )
    report = FallbackReport(contract_name=contract_name, profile_id=snapshot.profile_id, profile_version=snapshot.version, steps=tuple(reports))
    _record_capability_timeout_result(contract_name, budget, tuple(reports), len(merged_items))
    return merged_items, report


def _run_fallback_chain_internal(
    contract_name: str,
    base_items: Sequence[T],
    key_fields: tuple[str, ...],
    request_builder: Callable[[list[T]], list[tuple[object, ...]]],
    steps: Sequence[ProviderStep[T]],
    source_order: tuple[str, ...],
    *,
    daily_observations: bool = False,
) -> tuple[list[T], FallbackReport]:
    policy = get_contract_policy_template(contract_name)
    snapshot = get_config_runtime().get_active_snapshot()
    ordered_names = source_order or snapshot.get_contract_source_order(contract_name, ())
    merge_strategy = normalize_merge_strategy(snapshot.get_contract_merge_strategy(contract_name, policy.merge_strategy))
    if merge_strategy != MERGE_STRATEGY_PRIORITY_FALLBACK:
        return _run_consensus_race_internal(contract_name, base_items, key_fields, request_builder, steps, ordered_names, merge_strategy, snapshot=snapshot, daily_observations=daily_observations)
    budget = _start_capability_budget(contract_name)
    ordered_steps = _bound_steps(contract_name, steps, ordered_names, snapshot)
    merged_items = [item.model_copy(deep=True) for item in base_items]
    reports: list[ProviderMergeStats] = []
    for step, source_instance in ordered_steps:
        requests = request_builder(merged_items)
        if requests == []:
            record_provider_event(
                contract_name,
                step.name,
                "skipped",
                {
                    "reason": "request_builder_empty",
                    "profile_id": snapshot.profile_id,
                    "profile_version": snapshot.version,
                    "package_id": step.name,
                    "source_instance_id": step.step_id,
                    "handler": step.handler,
                },
            )
            reports.append(
                ProviderMergeStats(
                    name=step.name,
                    package_id=step.name,
                    source_instance_id=step.step_id,
                    handler=step.handler,
                    request_count=0,
                    fetched_row_count=0,
                    added_count=0,
                    filled_field_count=0,
                    conflict_count=0,
                    skipped_count=1,
                    error_count=0,
                    elapsed_ms=0.0,
                )
            )
            break
        fetched_row_count = 0
        added_count = 0
        filled_field_count = 0
        conflict_count = 0
        error_count = 0
        elapsed_ms = 0.0
        # Daily snapshots checkpoint one security per request. Merge their
        # results once per provider to avoid copying the whole roster per key.
        snapshot_batch: list[T] | None = [] if contract_name == "stocks.quotes.daily_snapshot" and len(requests) > 1 else None
        for request in requests:
            started_at = time.perf_counter()
            try:
                fetched_items = run_provider_request(
                    contract_name,
                    step.name,
                    step.step_id,
                    step.handler,
                    source_instance,
                    lambda request=request: step.fetcher(*request),
                    budget.remaining_seconds(),
                )
            except StrictReadViolation:
                raise
            except Exception as exc:
                elapsed_ms += (time.perf_counter() - started_at) * 1000
                error_count += 1
                record_provider_event(
                    contract_name,
                    step.name,
                    "error",
                    {
                        "request": list(request),
                        "request_diagnostic": True,
                        "error": str(exc),
                        "profile_id": snapshot.profile_id,
                        "profile_version": snapshot.version,
                        "package_id": step.name,
                        "source_instance_id": step.step_id,
                        "handler": step.handler,
                    },
                )
                continue
            elapsed_ms += (time.perf_counter() - started_at) * 1000
            fetched_row_count += len(fetched_items)
            if snapshot_batch is not None:
                # Keep each result independent of later mutations by a provider.
                snapshot_batch.extend(item.model_copy(deep=True) for item in fetched_items)
                continue
            merged_items, request_added_count, request_filled_count, request_conflict_count = _merge_model_lists(
                merged_items,
                fetched_items,
                key_fields,
            )
            added_count += request_added_count
            filled_field_count += request_filled_count
            conflict_count += request_conflict_count
        if snapshot_batch:
            merged_items, added_count, filled_field_count, conflict_count = _merge_model_lists(
                merged_items, snapshot_batch, key_fields,
            )
        record_provider_event(
            contract_name,
            step.name,
            "success" if error_count < len(requests) else "error",
            {
                "request_count": len(requests),
                "request_error_count": error_count,
                "fetched_row_count": fetched_row_count,
                "added_count": added_count,
                "filled_field_count": filled_field_count,
                "conflict_count": conflict_count,
                "provider_hit": (added_count + filled_field_count) > 0,
                "elapsed_ms": round(elapsed_ms, 3),
                "profile_id": snapshot.profile_id,
                "profile_version": snapshot.version,
                "package_id": step.name,
                "source_instance_id": step.step_id,
                "handler": step.handler,
            },
        )
        if conflict_count > 0:
            record_provider_event(
                contract_name,
                step.name,
                "conflict",
                {
                    "request_count": len(requests),
                    "conflict_count": conflict_count,
                    "profile_id": snapshot.profile_id,
                    "profile_version": snapshot.version,
                    "package_id": step.name,
                    "source_instance_id": step.step_id,
                    "handler": step.handler,
                },
            )
        reports.append(
            ProviderMergeStats(
                name=step.name,
                package_id=step.name,
                source_instance_id=step.step_id,
                handler=step.handler,
                request_count=len(requests),
                fetched_row_count=fetched_row_count,
                added_count=added_count,
                filled_field_count=filled_field_count,
                conflict_count=conflict_count,
                skipped_count=0,
                error_count=error_count,
                elapsed_ms=round(elapsed_ms, 3),
            )
        )
    report = FallbackReport(contract_name=contract_name, profile_id=snapshot.profile_id, profile_version=snapshot.version, steps=tuple(reports))
    _record_capability_timeout_result(contract_name, budget, tuple(reports), len(merged_items))
    return merged_items, report


def _start_capability_budget(contract_name: str) -> CapabilityTimeoutBudget:
    resolved = resolve_capability_timeout(contract_name)
    return CapabilityTimeoutBudget(timeout_seconds=resolved.timeout_seconds, started_at=time.perf_counter())


def _record_capability_timeout_result(contract_name: str, budget: CapabilityTimeoutBudget, reports: tuple[ProviderMergeStats, ...], row_count: int) -> None:
    elapsed_ms = round(budget.elapsed_ms(), 3)
    error_count = sum(item.error_count for item in reports)
    request_count = sum(item.request_count for item in reports)
    if elapsed_ms > budget.timeout_seconds * 1000:
        status = TIMEOUT_STATUS_TIMEOUT
    elif error_count >= request_count and request_count > 0:
        status = TIMEOUT_STATUS_ERROR
    elif row_count == 0:
        status = TIMEOUT_STATUS_EMPTY
    else:
        status = TIMEOUT_STATUS_SUCCESS
    record_capability_timeout_metric(
        CapabilityTimeoutMetric(
            capability_id=contract_name,
            status=status,
            elapsed_ms=elapsed_ms,
            effective_timeout_seconds=round(budget.timeout_seconds, 3),
            provider_request_count=request_count,
            row_count=row_count,
            error_count=error_count,
            created_at=datetime.now(),
        )
    )


def _bound_steps(
    contract_name: str,
    steps: Sequence[ProviderStep[T]],
    ordered_names: tuple[str, ...],
    snapshot,
) -> tuple[tuple[ProviderStep[T], SourceInstanceConfig | None], ...]:
    # Resolve once per execution against the same profile as the audit report.
    # An unbound legacy step's display name is never an instance identifier.
    selected = None
    bound = []
    for step in _order_steps(steps, ordered_names):
        matches = [item for item in snapshot.source_instances
                   if step.source_instance_id and item.instance_id == step.source_instance_id]
        if len(matches) > 1 or (matches and matches[0].enabled is not True):
            continue
        instance = matches[0] if matches and matches[0].package_id == step.name else None
        if step.requires_active_instance:
            if instance is None:
                continue
            if selected is None:
                selected = snapshot.get_contract_source_order(contract_name, ())
            if instance.instance_id not in selected:
                continue
        if step.planned_capability:
            if step.planned_capability != contract_name:
                continue
            try:
                manifest = get_default_source_package_registry().get_manifest(step.name)
                if manifest.get_handler_name_for_capability(contract_name) != step.handler:
                    continue
            except KeyError:
                continue
        bound.append((step, instance))
    return tuple(bound)


def _order_steps(steps: Sequence[ProviderStep[T]], ordered_names: tuple[str, ...]) -> tuple[ProviderStep[T], ...]:
    ordered: list[ProviderStep[T]] = []
    instance_ids = {step.source_instance_id for step in steps if step.source_instance_id}
    for source_id in ordered_names:
        if source_id in instance_ids:
            ordered.extend(step for step in steps if step.source_instance_id == source_id and step not in ordered)
            continue
        for step in steps:
            if step.name == source_id and step not in ordered:
                ordered.append(step)
    for step in steps:
        if step not in ordered:
            ordered.append(step)
    return tuple(ordered)


def _result_latest_marker(result: ProviderFetchResult[T]) -> str:
    marker = ""
    candidate_fields = ("trade_time", "trade_date", "report_period", "announce_date", "announcement_time", "crawl_time", "effective_date")
    for item in result.items:
        payload = item.model_dump()
        for field_name in candidate_fields:
            value = payload.get(field_name, "")
            if isinstance(value, str) and value > marker:
                marker = value
    return marker


def accepts_instance_context(fetcher: Callable[..., object]) -> bool:
    try:
        signature = inspect.signature(fetcher)
    except (TypeError, ValueError):
        return False
    return "source_instance" in signature.parameters


def run_fallback_chain(
    contract_name: str,
    base_items: Sequence[T],
    key_fields: tuple[str, ...],
    request_builder: Callable[[list[T]], list[tuple[object, ...]]],
    steps: Sequence[ProviderStep[T]],
    source_order: tuple[str, ...] = (),
) -> list[T]:
    merged_items, _ = _run_fallback_chain_internal(contract_name, base_items, key_fields, request_builder, steps, source_order)
    return merged_items


def run_fallback_chain_with_report(
    contract_name: str,
    base_items: Sequence[T],
    key_fields: tuple[str, ...],
    request_builder: Callable[[list[T]], list[tuple[object, ...]]],
    steps: Sequence[ProviderStep[T]],
    source_order: tuple[str, ...] = (),
    *,
    daily_observations: bool = False,
) -> tuple[list[T], FallbackReport]:
    return _run_fallback_chain_internal(contract_name, base_items, key_fields, request_builder, steps, source_order, daily_observations=daily_observations)

