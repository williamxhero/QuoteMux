"""Bind existing audited member pages to one versioned, complete cache rowset."""
from __future__ import annotations

from dataclasses import dataclass, replace
from datetime import date, datetime, timedelta, timezone
from hashlib import sha256
import json
import math
from typing import Sequence

from pydantic import BaseModel, ConfigDict, TypeAdapter

from platform_models import IndexMemberItem
from platform_models.migration_contracts import IndexMemberAuditData, MigrationPage, MigrationRecord
from platform_models.provider_contracts import canonical_json_sha256
from quotemux.capabilities.inventory import package_orders
from quotemux.config_runtime.runtime import get_config_runtime
from quotemux.reports import ContractReport, SourceInstanceReport
from quotemux.requests.indexes import IndexMembersRequest
from quotemux.settings import QuoteMuxSettings
from quotemux.strict_read import reject_in_strict_public_read
from quotemux.runtime_core.executor import SourceInstanceExecutor, run_fallback_chain_with_report
from quotemux.source_packages.registry import get_default_source_package_registry


AUDIT_NAMESPACE = "indexes.members.audited.v2"
AUDIT_KEY_FIELDS = ("audit_namespace", "index_code", "audit_receipt_id", "code")
AUDIT_SCOPE_FIELDS = ("audit_namespace", "index_code")
MAX_PAGES = 200
MAX_RECORDS = 100_000
_PAGE = TypeAdapter(MigrationPage[IndexMemberAuditData])
_RECORD = TypeAdapter(MigrationRecord[IndexMemberAuditData])


class _CaptureEnvelope(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)
    request_key: str
    payload: dict[str, object]


def cache_identity(request: IndexMembersRequest) -> dict[str, object]:
    return {"audit_namespace": AUDIT_NAMESPACE, "index_code": request.index_code, "trade_date": request.trade_date}


def is_audited_policy(policy: object) -> bool:
    return (
        getattr(policy, "capability_id", None) == "indexes.members"
        and getattr(policy, "time_field", None) == "trade_date"
        and getattr(policy, "key_fields", None) == AUDIT_KEY_FIELDS
        and getattr(policy, "request_scope_fields", None) == AUDIT_SCOPE_FIELDS
        and getattr(policy, "coverage_mode", None) == "snapshot"
    )


@dataclass(frozen=True)
class CapturedMembers:
    items: tuple[IndexMemberItem, ...]
    store_write_count: int
    receipt: dict[str, object]


def _public_item(payload: dict[str, object]) -> dict[str, object]:
    return {key: payload[key] for key in ("index_code", "code", "name", "weight", "trade_date")}


def _payload_sha256(value: object) -> str:
    # Public compatibility DTOs contain finite float weights.  Raw provider
    # projections retain their stricter Decimal/string-only canonical contract.
    return sha256(json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False).encode("utf-8")).hexdigest()


def snapshot_receipt(payloads: Sequence[dict[str, object]]) -> dict[str, object]:
    """Validate retained row bytes without converting a legacy date into proof."""
    if not payloads:
        raise ValueError("audited index member snapshot requires nonempty rows")
    receipt = payloads[0].get("member_snapshot")
    if not isinstance(receipt, dict) or receipt.get("audit_namespace") != AUDIT_NAMESPACE:
        raise ValueError("audited index member snapshot receipt is missing")
    receipt_id = receipt.get("receipt_id")
    if canonical_json_sha256({key: value for key, value in receipt.items() if key != "receipt_id"}) != receipt_id:
        raise ValueError("audited index member receipt hash mismatch")
    identity = receipt.get("request_identity")
    if not isinstance(identity, dict):
        raise ValueError("audited index member request identity is missing")
    target = IndexMembersRequest(**identity)
    date.fromisoformat(target.trade_date)
    captured_at = datetime.fromisoformat(str(receipt.get("captured_at", "")))
    if captured_at.tzinfo is None or captured_at.utcoffset() != timedelta(0):
        raise ValueError("audited index member capture time requires UTC")
    records: list[dict[str, object]] = []
    page_records: dict[str, list[tuple[int, dict[str, object], str]]] = {}
    seen: set[str] = set()
    fetched: set[str] = set()
    for payload in payloads:
        if payload.get("audit_namespace") != AUDIT_NAMESPACE or payload.get("audit_receipt_id") != receipt_id or payload.get("member_snapshot") != receipt:
            raise ValueError("audited index member rowset is incoherent")
        envelope = payload.get("audited_record")
        if not isinstance(envelope, dict):
            raise ValueError("audited index member record is missing")
        record = _RECORD.validate_python(envelope.get("record"))
        data = record.data
        if (
            not isinstance(envelope.get("provider"), str)
            or envelope.get("provider") != receipt.get("provider")
            or envelope.get("provider_instance_id") != receipt.get("provider_instance_id")
            or envelope.get("source") != receipt.get("source")
            or envelope.get("source_version") != receipt.get("source_version")
            or envelope.get("data_version") != receipt.get("raw_data_version")
            or canonical_json_sha256(record.raw_projection) != record.raw_hash
            or data.index_code != target.index_code or data.as_of_date != target.trade_date
            or data.code in seen or not math.isfinite(float(data.weight))
        ):
            raise ValueError("audited index member identity/raw evidence mismatch")
        public = _public_item(payload)
        item = IndexMemberItem(**public)
        if item.index_code != data.index_code or item.code != data.code or item.trade_date != data.as_of_date or item.weight != float(data.weight):
            raise ValueError("audited index member projection mismatch")
        timestamp = str(envelope.get("fetched_at", ""))
        parsed = datetime.fromisoformat(timestamp.replace("Z", "+00:00"))
        if parsed.tzinfo is None or parsed.utcoffset() is None:
            raise ValueError("audited index member fetched_at requires timezone")
        fetched.add(timestamp)
        seen.add(data.code)
        page_cursor = envelope.get("cursor")
        ordinal = envelope.get("record_ordinal")
        if not isinstance(page_cursor, str) or type(ordinal) is not int or ordinal < 0:
            raise ValueError("audited index member record page identity is invalid")
        page_records.setdefault(page_cursor, []).append((ordinal, record.model_dump(mode="json"), timestamp))
        records.append({**public, "audited_record": envelope})
    checksum = _payload_sha256(sorted(records, key=lambda item: str(item["code"])))
    if receipt.get("row_count") != len(payloads) or receipt.get("rowset_sha256") != checksum or receipt.get("provider_fetched_at") != sorted(fetched):
        raise ValueError("audited index member rowset count/checksum mismatch")
    pages = receipt.get("pages")
    if not isinstance(pages, list) or not pages or len(pages) > MAX_PAGES or any(not isinstance(page, dict) for page in pages) or sum(page.get("row_count", -1) for page in pages) != len(payloads):
        raise ValueError("audited index member page accounting mismatch")
    if receipt.get("provider_fetched_at") != sorted({page.get("fetched_at") for page in pages}):
        raise ValueError("audited index member provider times do not match native pages")
    cursor = ""
    visited: set[str] = set()
    for number, page in enumerate(pages):
        if not isinstance(page, dict) or page.get("cursor") != cursor or cursor in visited or page.get("confirmed_empty") is not False:
            raise ValueError("audited index member page chain mismatch")
        visited.add(cursor)
        rows = sorted(page_records.pop(cursor, []), key=lambda item: item[0])
        if [ordinal for ordinal, _, _ in rows] != list(range(page.get("row_count", -1))):
            raise ValueError("audited index member page records are incomplete")
        if any(timestamp != page.get("fetched_at") for _, _, timestamp in rows):
            raise ValueError("audited index member record time does not match its native page")
        native_page = MigrationPage[IndexMemberAuditData](
            capability_id="indexes.members", data_version=receipt.get("raw_data_version"), provider=receipt.get("provider"), source=receipt.get("source"),
            source_version=receipt.get("source_version"), fetched_at=page.get("fetched_at"),
            confirmed_empty=False, next_cursor=page.get("next_cursor"), records=[record for _, record, _ in rows],
        )
        if canonical_json_sha256(native_page.model_dump(mode="json")) != page.get("page_sha256"):
            raise ValueError("audited index member native page hash mismatch")
        cursor = page.get("next_cursor")
        if not isinstance(cursor, str) or bool(cursor) != (number < len(pages) - 1):
            raise ValueError("audited index member page chain is incomplete")
    if page_records:
        raise ValueError("audited index member records reference unknown page")
    return receipt


def capture_members(request: IndexMembersRequest, settings: QuoteMuxSettings, store: object) -> CapturedMembers:
    reject_in_strict_public_read("capture:indexes.members")
    date.fromisoformat(request.trade_date)
    policy = store.get_policy("indexes.members")
    if not is_audited_policy(policy):
        raise RuntimeError("indexes.members audited cache policy migration is required")
    if not policy.enabled or not policy.write_enabled:
        raise RuntimeError("indexes.members audited capture cache is disabled")
    registry = get_default_source_package_registry()
    declared = package_orders(registry.list_packages()).get("indexes.members.audit_capture", ((), ()))[0]
    handlers = {}
    for manifest in registry.list_packages():
        if manifest.package_id not in declared:
            continue
        handler = manifest.get_handler_name_for_capability("indexes.members.audit_capture")
        if registry.has_handler(manifest.package_id, handler):
            def build(instance, handler=handler):
                def fetch(index_code, trade_date):
                    payload = registry.get_handler(instance.package_id, handler)(index_code, trade_date)
                    if not isinstance(payload, dict) or payload.get("provider") != instance.package_id or payload.get("provider_instance_id") != instance.instance_id:
                        raise ValueError("audit capture provider binding does not match dispatched instance")
                    return [_CaptureEnvelope(request_key=f"{index_code}|{trade_date}", payload=payload)]
                return fetch
            handlers[handler] = build
    steps = SourceInstanceExecutor(settings).build_steps("indexes.members.audit_capture", handlers, declared)
    active = get_config_runtime().get_active_snapshot().list_enabled_source_instances()
    bound_steps = []
    for step in steps:
        matches = [instance for instance in active if instance.instance_id == step.source_instance_id and instance.package_id == step.name and instance.enabled is True]
        if len(matches) == 1 and registry.get_manifest(step.name).get_handler_name_for_capability("indexes.members.audit_capture") == step.handler:
            bound_steps.append(replace(step, requires_active_instance=True))
    steps = tuple(bound_steps)
    if not steps:
        raise RuntimeError("indexes.members has no enabled declared historical audit handler")
    fetched, _ = run_fallback_chain_with_report(
        "indexes.members.audit_capture", (), ("request_key",), lambda current: [(request.index_code, request.trade_date)] if not current else [],
        steps, tuple(step.step_id for step in steps),
    )
    if len(fetched) != 1:
        raise RuntimeError("indexes.members historical audit handler returned no unique capture")
    capture = fetched[0].payload
    if capture.get("capability_id") != "indexes.members.audit_capture" or capture.get("index_code") != request.index_code or capture.get("trade_date") != request.trade_date:
        raise RuntimeError("indexes.members audit capture request identity mismatch")
    provider = capture.get("provider")
    provider_instance_id = capture.get("provider_instance_id")
    capture_data_version = capture.get("data_version")
    source = None
    source_version = capture.get("source_version")
    raw_data_version = ""
    raw_pages = capture.get("pages")
    if not isinstance(provider, str) or not isinstance(provider_instance_id, str) or not isinstance(capture_data_version, str) or not isinstance(source_version, str) or not isinstance(raw_pages, (list, tuple)) or not raw_pages:
        raise RuntimeError("indexes.members audit capture envelope is incomplete")
    unsigned = {key: value for key, value in capture.items() if key != "receipt_sha256"}
    if canonical_json_sha256(unsigned) != capture.get("receipt_sha256") or capture.get("page_count") != len(raw_pages):
        raise RuntimeError("indexes.members audit capture receipt mismatch")
    payloads: list[dict[str, object]] = []
    pages: list[dict[str, object]] = []
    cursors: set[str] = set()
    events: set[str] = set()
    codes: set[str] = set()
    cursor = ""
    for page_number, raw_page in enumerate(raw_pages):
        page = _PAGE.validate_python(raw_page)
        if cursor in cursors or len(pages) >= MAX_PAGES or page.provider != provider or page.source_version != source_version:
            raise RuntimeError("indexes.members audited pagination/source binding mismatch")
        if page_number == 0:
            source, raw_data_version = page.source, page.data_version
        if page.source != source or page.data_version != raw_data_version:
            raise RuntimeError("indexes.members audited page source/version changed")
        cursors.add(cursor)
        if page.confirmed_empty and (pages or page.records or page.next_cursor) or not page.records and not page.confirmed_empty:
            raise RuntimeError("indexes.members audited partial/contradictory empty page")
        if bool(page.next_cursor) != (page_number < len(raw_pages) - 1):
            raise RuntimeError("indexes.members audited page chain is incomplete")
        if page.capability_id != "indexes.members" or page.provider != provider or page.source != source or page.source_version != source_version or page.data_version != raw_data_version:
            raise RuntimeError("indexes.members audited native page contract mismatch")
        pages.append({"cursor": cursor, "next_cursor": page.next_cursor, "page_sha256": canonical_json_sha256(page.model_dump(mode="json")), "fetched_at": page.fetched_at, "row_count": len(page.records), "confirmed_empty": page.confirmed_empty})
        for ordinal, record in enumerate(page.records):
            data = record.data
            if data.as_of_date != request.trade_date or data.index_code != request.index_code or data.code in codes or record.source_event_id in events or not math.isfinite(float(data.weight)) or canonical_json_sha256(record.raw_projection) != record.raw_hash:
                raise RuntimeError("indexes.members audited date/identity/duplicate/raw hash mismatch")
            codes.add(data.code)
            events.add(record.source_event_id)
            payloads.append({"index_code": data.index_code, "code": data.code, "name": "", "weight": float(data.weight), "trade_date": data.as_of_date,
                "audited_record": {"provider": page.provider, "provider_instance_id": provider_instance_id, "source": page.source, "source_version": page.source_version, "data_version": page.data_version, "fetched_at": page.fetched_at, "cursor": cursor, "record_ordinal": ordinal, "record": record.model_dump(mode="json")}})
        cursor = page.next_cursor
    if cursor or capture.get("record_count") != len(payloads):
        raise RuntimeError("indexes.members audited page chain/count incomplete")
    if len(payloads) > MAX_RECORDS:
        raise RuntimeError("indexes.members audited record limit")
    receipt = {
        "audit_namespace": AUDIT_NAMESPACE,
        "request_identity": {"index_code": request.index_code, "trade_date": request.trade_date},
        "provider": provider,
        "provider_instance_id": provider_instance_id,
        "source": source,
        "source_version": source_version,
        "data_version": capture_data_version,
        "raw_data_version": raw_data_version,
        "captured_at": datetime.now(timezone.utc).isoformat(),
        "provider_fetched_at": sorted({page["fetched_at"] for page in pages}),
        "pages": pages, "row_count": len(payloads),
        "rowset_sha256": _payload_sha256(sorted(payloads, key=lambda item: str(item["code"]))),
    }
    receipt["receipt_id"] = canonical_json_sha256(receipt)
    if not payloads:
        return CapturedMembers((), 0, receipt)
    payloads = [{**payload, "audit_namespace": AUDIT_NAMESPACE, "audit_receipt_id": receipt["receipt_id"], "member_snapshot": receipt} for payload in payloads]
    snapshot_receipt(payloads)
    report = ContractReport(
        contract_name="indexes.members", source_hit_counts={provider: 1}, source_request_counts={provider: len(pages)},
        source_instance_reports=(SourceInstanceReport(provider, provider_instance_id, "audit_capture", len(pages), len(pages), 0, 0.0),),
    )
    result = store.write("indexes.members", cache_identity(request), payloads, report)
    if result.status != "write":
        raise RuntimeError("indexes.members audited snapshot was not durably published")
    return CapturedMembers(tuple(IndexMemberItem(**_public_item(payload)) for payload in payloads), 1, receipt)
