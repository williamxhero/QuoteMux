"""Bind existing audited member pages to one versioned, complete cache rowset."""
from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from hashlib import sha256
import json
import math
from typing import Sequence

from pydantic import TypeAdapter

from platform_models import IndexMemberItem
from platform_models.migration_contracts import IndexMemberAuditData, IndexMembersAuditRequest, MigrationPage, MigrationRecord
from platform_models.provider_contracts import canonical_json_sha256
from quotemux.config_runtime.runtime import get_config_runtime
from quotemux.migration_contracts import query as query_migration
from quotemux.migration_contracts.query import _validate_page
from quotemux.reports import ContractReport, SourceInstanceReport
from quotemux.index_scope import audited_member_matches, require_member_index
from quotemux.requests.indexes import IndexMemberIdentity, IndexMembersRequest
from quotemux.settings import QuoteMuxSettings
from quotemux.strict_read import reject_in_strict_public_read


AUDIT_NAMESPACE = "indexes.members.audited.a-share.v3"
DATA_VERSION = "quotemux.indexes.members.v2"
AUDIT_KEY_FIELDS = ("audit_namespace", "index_code", "audit_receipt_id", "code")
AUDIT_SCOPE_FIELDS = ("audit_namespace", "index_code")
MAX_PAGES = 200
MAX_RECORDS = 100_000
_PAGE = TypeAdapter(MigrationPage[IndexMemberAuditData])
_RECORD = TypeAdapter(MigrationRecord[IndexMemberAuditData])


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
    require_member_index(identity.get("index_code"))
    target = IndexMemberIdentity(**identity)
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
            envelope.get("provider") != "tushare"
            or envelope.get("provider_instance_id") != receipt.get("provider_instance_id")
            or envelope.get("source") != "tushare_index_weight"
            or envelope.get("source_version") != "tushare.index_weight.v1"
            or envelope.get("data_version") != DATA_VERSION
            or canonical_json_sha256(record.raw_projection) != record.raw_hash
            or data.index_code != target.index_code or data.as_of_date != target.trade_date
            or not audited_member_matches(data.index_code, data.code, record.raw_projection) or data.code in seen or not math.isfinite(float(data.weight))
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
            capability_id="indexes.members", data_version=DATA_VERSION, provider="tushare", source="tushare_index_weight",
            source_version="tushare.index_weight.v1", fetched_at=page.get("fetched_at"),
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
    require_member_index(request.index_code)
    reject_in_strict_public_read("capture:indexes.members")
    date.fromisoformat(request.trade_date)
    policy = store.get_policy("indexes.members")
    if not is_audited_policy(policy):
        raise RuntimeError("indexes.members audited cache policy migration is required")
    if not policy.enabled or not policy.write_enabled:
        raise RuntimeError("indexes.members audited capture cache is disabled")
    instances = tuple(instance for instance in settings.get_contract_source_instances("indexes.members", ("tushare",)) if instance.enabled and instance.package_id == "tushare")
    if len(instances) != 1:
        raise RuntimeError("indexes.members audited capture requires exactly one enabled Tushare instance")
    active = tuple(
        instance for instance in get_config_runtime().get_active_snapshot().list_enabled_source_instances()
        if instance.package_id == "tushare" and instance.instance_id == instances[0].instance_id and instance.enabled
    )
    if len(active) != 1:
        raise RuntimeError("indexes.members audited capture instance is not uniquely enabled in active runtime")
    native_request = IndexMembersAuditRequest(
        capability_id="indexes.members", provider="tushare", provider_instance_id=instances[0].instance_id,
        index_code=request.index_code, query_mode="history", as_of_date=request.trade_date,
        range_start=request.trade_date, range_end=request.trade_date, cursor="",
        data_version=DATA_VERSION, source_version="tushare.index_weight.v1",
    )
    payloads: list[dict[str, object]] = []
    pages: list[dict[str, object]] = []
    cursors: set[str] = set()
    events: set[str] = set()
    codes: set[str] = set()
    while True:
        if native_request.cursor in cursors or len(pages) >= MAX_PAGES:
            raise RuntimeError("indexes.members audited pagination cycle/limit")
        cursors.add(native_request.cursor)
        page = _PAGE.validate_python(query_migration(native_request))
        _validate_page(native_request, page)
        if page.confirmed_empty and (pages or page.records or page.next_cursor):
            raise RuntimeError("indexes.members audited partial/contradictory empty page")
        if not page.records and not page.confirmed_empty:
            raise RuntimeError("indexes.members audited page lacks records or empty confirmation")
        pages.append({"cursor": native_request.cursor, "next_cursor": page.next_cursor, "page_sha256": canonical_json_sha256(page.model_dump(mode="json")), "fetched_at": page.fetched_at, "row_count": len(page.records), "confirmed_empty": page.confirmed_empty})
        for ordinal, record in enumerate(page.records):
            data = record.data
            if data.as_of_date != request.trade_date or data.index_code != request.index_code or data.code in codes or record.source_event_id in events or not math.isfinite(float(data.weight)):
                raise RuntimeError("indexes.members audited date/identity/duplicate mismatch")
            # Dropping just one row would invalidate the native page digest.
            if not audited_member_matches(data.index_code, data.code, record.raw_projection):
                raise RuntimeError("indexes.members audited page contains an out-of-scope member")
            codes.add(data.code)
            events.add(record.source_event_id)
            payloads.append({
                "index_code": data.index_code, "code": data.code, "name": "", "weight": float(data.weight), "trade_date": data.as_of_date,
                "audited_record": {"provider": page.provider, "provider_instance_id": native_request.provider_instance_id, "source": page.source, "source_version": page.source_version, "data_version": page.data_version, "fetched_at": page.fetched_at, "cursor": native_request.cursor, "record_ordinal": ordinal, "record": record.model_dump(mode="json")},
            })
        if len(payloads) > MAX_RECORDS:
            raise RuntimeError("indexes.members audited record limit")
        if not page.next_cursor:
            break
        native_request = native_request.model_copy(update={"cursor": page.next_cursor})
    receipt = {
        "audit_namespace": AUDIT_NAMESPACE,
        "request_identity": {"index_code": request.index_code, "trade_date": request.trade_date},
        "provider_instance_id": native_request.provider_instance_id,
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
        contract_name="indexes.members", source_hit_counts={"tushare": 1}, source_request_counts={"tushare": len(pages)},
        source_instance_reports=(SourceInstanceReport("tushare", native_request.provider_instance_id, "query_migration", len(pages), len(pages), 0, 0.0),),
    )
    result = store.write("indexes.members", cache_identity(request), payloads, report)
    if result.status != "write":
        raise RuntimeError("indexes.members audited snapshot was not durably published")
    return CapturedMembers(tuple(IndexMemberItem(**_public_item(payload)) for payload in payloads), 1, receipt)
