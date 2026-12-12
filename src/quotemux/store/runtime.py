from __future__ import annotations

from collections import Counter
from _thread import LockType
from contextlib import contextmanager
from contextvars import ContextVar
from copy import deepcopy
from dataclasses import dataclass, field
from datetime import datetime
import hashlib
import json
from threading import Lock
from typing import Callable, Iterator, Sequence, TypeVar

from pydantic import BaseModel

from quotemux.config_runtime.runtime import get_config_runtime
from quotemux.reports import ContractReport
from quotemux.runtime_core.audit import record_provider_event
from quotemux.store.postgres import CACHE_HIT, CACHE_MISS, CACHE_PARTIAL_HIT, CACHE_SKIP, CACHE_STALE, CacheReadResult, CacheWriteResult, _serialize_value, build_time_key, get_postgres_cache_store
from quotemux.strict_read import is_strict_public_read, reject_in_strict_public_read


T = TypeVar("T", bound=BaseModel)


@dataclass
class _SnapshotWriteReceipt:
    payloads: tuple[dict[str, object], ...]
    source_report: dict[str, object]
    result: CacheWriteResult | None = None


@dataclass
class SnapshotStoreReceiptObservation:
    """Observe existing cache work without issuing reads or changing freshness."""

    capability_id: str
    request_identity: dict[str, object]
    active: bool = True
    read: CacheReadResult | None = None
    writes: list[_SnapshotWriteReceipt] = field(default_factory=list)
    _lock: LockType = field(default_factory=Lock, repr=False)

    def verify(self, items: Sequence[object]) -> tuple[dict[str, object], int]:
        with self._lock:
            if self.active:
                raise RuntimeError("snapshot store receipt observation must be closed before verification")
        evidence: dict[str, object]
        if self.writes:
            if any(write.result is None or write.result.status != "write" or write.result.coverage_count <= 0 or write.result.row_count != len(write.payloads) for write in self.writes):
                raise RuntimeError("snapshot store receipt contains an unsuccessful inner write")
            last_write = self.writes[-1]
            payloads = last_write.payloads
            write_count = sum(write.result.coverage_count for write in self.writes if write.result is not None)
            evidence = {"mode": "inner_write_receipt", "source_report": deepcopy(last_write.source_report)}
        elif self.read is not None and self.read.hit:
            payloads = self.read.items
            write_count = 0
            evidence = {
                "mode": "cache_receipt_reused",
                "scope_identity": self.read.scope_identity,
                "time_start": self.read.time_start.isoformat() if self.read.time_start is not None else None,
                "time_end": self.read.time_end.isoformat() if self.read.time_end is not None else None,
                "provenance": deepcopy(self.read.detail),
            }
        else:
            raise RuntimeError("snapshot store receipt is missing a complete fresh hit or successful inner write")
        public_payloads = _serialize_value(list(items))
        if not payloads or not public_payloads or not all(isinstance(payload, dict) for payload in public_payloads):
            raise RuntimeError("snapshot store receipt lacks nonempty payload evidence")
        try:
            for payload in payloads:
                build_time_key(payload, "as_of_date")
        except (TypeError, ValueError) as exc:
            raise RuntimeError("snapshot store receipt has missing or invalid as_of_date") from exc
        fields = set(public_payloads[0])
        if not fields or any(set(payload) != fields for payload in public_payloads):
            raise RuntimeError("snapshot store receipt has inconsistent public item fields")
        def marker(payload: object) -> str:
            return json.dumps(payload, sort_keys=True, ensure_ascii=False, separators=(",", ":"))
        available = Counter(marker({key: payload[key] for key in fields}) for payload in payloads if fields <= payload.keys())
        wanted = Counter(marker(payload) for payload in public_payloads)
        if any(count > available[key] for key, count in wanted.items()):
            raise RuntimeError("snapshot store receipt payload does not match returned public items")
        evidence.update({
            "as_of_dates": sorted({str(payload["as_of_date"]) for payload in payloads}),
            "payload_sha256": hashlib.sha256(marker(list(payloads)).encode("utf-8")).hexdigest(),
            "row_count": len(payloads),
            "returned_row_count": len(public_payloads),
            "store_write_count": write_count,
        })
        return evidence, write_count


_SNAPSHOT_STORE_OBSERVATION: ContextVar[SnapshotStoreReceiptObservation | None] = ContextVar("quotemux_snapshot_store_observation", default=None)


@contextmanager
def observe_snapshot_store_receipt(capability_id: str, request_identity: dict[str, object]) -> Iterator[SnapshotStoreReceiptObservation]:
    observation = SnapshotStoreReceiptObservation(capability_id, deepcopy(request_identity))
    token = _SNAPSHOT_STORE_OBSERVATION.set(observation)
    try:
        yield observation
    finally:
        with observation._lock:
            observation.active = False
        _SNAPSHOT_STORE_OBSERVATION.reset(token)


def _snapshot_observation_for(capability_id: str, request_identity: dict[str, object]) -> SnapshotStoreReceiptObservation | None:
    observation = _SNAPSHOT_STORE_OBSERVATION.get()
    if observation is not None:
        with observation._lock:
            if observation.active and observation.capability_id == capability_id and observation.request_identity == request_identity:
                return observation
    return None


@dataclass(frozen=True)
class CapabilityStoreReadResult:
    capability_id: str
    status: str
    items: tuple[dict[str, object], ...]
    watermark: str
    written_at: str
    provenance: dict[str, object]

    @property
    def hit(self) -> bool:
        return self.status == CACHE_HIT

    @property
    def partial_hit(self) -> bool:
        return self.status == CACHE_PARTIAL_HIT

    @property
    def miss(self) -> bool:
        return self.status in {CACHE_MISS, CACHE_STALE, CACHE_SKIP}


def _record_store_event(capability_id: str, status: str, detail: dict[str, object]) -> None:
    if is_strict_public_read():
        return
    snapshot = get_config_runtime().get_active_snapshot()
    record_provider_event(
        capability_id,
        "quotemux_store",
        status,
        {
            "profile_id": snapshot.profile_id,
            "profile_version": snapshot.version,
            "package_id": "quotemux_store",
            "source_instance_id": "quotemux-store",
            "handler": "store",
            **detail,
        },
    )


def _watermark(items: Sequence[dict[str, object]]) -> str:
    marker = ""
    for item in items:
        for field_name in ("trade_time", "trade_date", "report_period", "announce_date", "effective_date", "event_time", "as_of_date"):
            value = item.get(field_name, "")
            if isinstance(value, str) and value > marker:
                marker = value
    return marker


def _runtime_status(status: str) -> str:
    return {
        CACHE_HIT: "store_hit",
        CACHE_PARTIAL_HIT: "store_partial_hit",
        CACHE_MISS: "store_miss",
        CACHE_STALE: "store_stale",
        CACHE_SKIP: "store_skip",
    }.get(status, "store_miss")


def _to_store_read_result(capability_id: str, result: CacheReadResult) -> CapabilityStoreReadResult:
    payload_items = result.items
    return CapabilityStoreReadResult(
        capability_id=capability_id,
        status=result.status,
        items=payload_items,
        watermark=_watermark(payload_items),
        written_at=datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        provenance=result.detail,
    )


def load_store_result(
    capability_id: str, request_identity: dict[str, object], model_type: type[T],
    *, payload_filter: Callable[[dict[str, object]], bool] | None = None,
) -> tuple[list[T], CapabilityStoreReadResult]:
    result = get_postgres_cache_store().read(capability_id, request_identity)
    observation = _snapshot_observation_for(capability_id, request_identity)
    if observation is not None:
        receipt = deepcopy(result)
        with observation._lock:
            if observation.active:
                observation.read = receipt
    read_result = _to_store_read_result(capability_id, result)
    _record_store_event(
        capability_id,
        _runtime_status(result.status),
        {
            "request_identity": request_identity,
            "row_count": len(result.items),
            "scope_identity": result.scope_identity,
            "watermark": read_result.watermark,
        },
    )
    return [model_type(**item) for item in result.items if payload_filter is None or payload_filter(item)], read_result


def store_result(capability_id: str, request_identity: dict[str, object], items: Sequence[object], report: ContractReport, quarantine_count: int = 0) -> CacheWriteResult:
    reject_in_strict_public_read(f"cache_write:{capability_id}")
    observation = _snapshot_observation_for(capability_id, request_identity)
    receipt = None
    if observation is not None:
        payloads = _serialize_value(list(items))
        receipt = _SnapshotWriteReceipt(tuple(payloads), deepcopy(report.to_dict()))
        with observation._lock:
            if observation.active:
                observation.writes.append(receipt)
            else:
                receipt = None
    result = get_postgres_cache_store().write(capability_id, request_identity, items, report)
    if receipt is not None and observation is not None:
        with observation._lock:
            if observation.active:
                receipt.result = result
    _record_store_event(
        capability_id,
        "store_write" if result.status == "write" else "store_skip",
        {
            "request_identity": request_identity,
            "row_count": result.row_count,
            "coverage_count": result.coverage_count,
            "quarantine_count": quarantine_count,
        },
    )
    if quarantine_count > 0:
        _record_store_event(capability_id, "quarantine", {"request_identity": request_identity, "quarantine_count": quarantine_count})
    return result
