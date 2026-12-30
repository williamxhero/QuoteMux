from __future__ import annotations

from dataclasses import replace
from decimal import Decimal
from types import SimpleNamespace

import pytest
from platform_models.migration_contracts import IndexMemberAuditData, MigrationPage, MigrationRecord
from platform_models.provider_contracts import canonical_json_sha256
from quotemux import index_member_capture as consumer
from quotemux.config_runtime.models import SourceInstanceConfig
from quotemux.requests.indexes import IndexMembersRequest
from quotemux.runtime_core.executor import ProviderStep
from quotemux.settings import QuoteMuxSettings


def _capture(index_code: str = "000001", trade_date: str = "2026-04-03") -> dict[str, object]:
    raw = {"security": "600000", "as_of": trade_date, "weight": "0.1"}
    page = MigrationPage[IndexMemberAuditData](
        capability_id="indexes.members",
        data_version="fixture.members.v1",
        provider="fixture",
        source="fixture.index_members",
        source_version="fixture.source.v1",
        fetched_at="2026-11-09T15:00:00Z",
        confirmed_empty=False,
        next_cursor="",
        records=[MigrationRecord[IndexMemberAuditData](
            source_event_id=f"{index_code}:{trade_date}:600000",
            raw_hash=canonical_json_sha256(raw),
            raw_projection=raw,
            data=IndexMemberAuditData(index_code=index_code, code="600000", as_of_date=trade_date, weight=Decimal("0.1"), weight_unit="percent"),
        )],
    )
    unsigned: dict[str, object] = {
        "capability_id": "indexes.members.audit_capture",
        "provider": "fixture",
        "provider_instance_id": "fixture-1",
        "index_code": index_code,
        "trade_date": trade_date,
        "data_version": "fixture.capture.v1",
        "source_version": "fixture.source.v1",
        "pages": [page.model_dump(mode="json")],
        "page_count": 1,
        "record_count": 1,
    }
    return {**unsigned, "receipt_sha256": canonical_json_sha256(unsigned)}


class _Registry:
    package_id = "fixture"

    def __init__(self) -> None:
        self.manifest = SimpleNamespace(package_id="fixture", get_handler_name_for_capability=lambda _cap: "capture_members")

    def list_packages(self):
        return (self.manifest,)

    def has_handler(self, _package: str, _handler: str) -> bool:
        return True

    def get_manifest(self, _package: str):
        return self.manifest

    def get_handler(self, _package: str, _handler: str):
        return lambda *_args: self.capture


class _Cache:
    def get_policy(self, _capability: str):
        return SimpleNamespace(enabled=True, write_enabled=True, capability_id="indexes.members", time_field="trade_date", key_fields=consumer.AUDIT_KEY_FIELDS, request_scope_fields=consumer.AUDIT_SCOPE_FIELDS, coverage_mode="snapshot")

    def write(self, _capability, _identity, payloads, _report):
        consumer.snapshot_receipt(payloads)
        return SimpleNamespace(status="write")


def _wire(monkeypatch, capture: dict[str, object], steps_present: bool = True, active_instance_id: str = "fixture-1", active_enabled: bool = True) -> None:
    registry = _Registry()
    registry.capture = capture
    monkeypatch.setattr(consumer, "get_default_source_package_registry", lambda: registry)
    monkeypatch.setattr(consumer, "package_orders", lambda _manifests: {"indexes.members.audit_capture": (("fixture",), ())})
    instance = SourceInstanceConfig(instance_id="fixture-1", package_id="fixture", display_name="Fixture", enabled=True, priority=1, timeout_seconds=None, config_values={}, secret_values={}, tags=())

    class Executor:
        def __init__(self, _settings):
            pass

        def build_steps(self, _capability, _handlers, _declared):
            if not steps_present:
                return ()
            return (ProviderStep(name="fixture", source_instance_id="fixture-1", handler="capture_members", fetcher=_handlers["capture_members"](instance)),)

    monkeypatch.setattr(consumer, "SourceInstanceExecutor", Executor)
    def run(_capability, _base, _keys, request_builder, steps, _order):
        requests = request_builder([])
        return steps[0].fetcher(*requests[0]), None
    monkeypatch.setattr(consumer, "run_fallback_chain_with_report", run)
    active_instance = replace(instance, instance_id=active_instance_id, enabled=active_enabled)
    monkeypatch.setattr(consumer, "get_config_runtime", lambda: SimpleNamespace(get_active_snapshot=lambda: SimpleNamespace(list_enabled_source_instances=lambda: (active_instance,))))


def test_consumer_accepts_declared_provider_neutral_capture(monkeypatch) -> None:
    capture = _capture()
    _wire(monkeypatch, capture)
    result = consumer.capture_members(IndexMembersRequest(index_code="000001", trade_date="2026-04-03"), QuoteMuxSettings(), _Cache())

    assert [item.code for item in result.items] == ["600000"]
    assert result.receipt["provider"] == "fixture"


@pytest.mark.parametrize("tamper", ["date", "index", "receipt", "duplicate_page", "wrong_instance", "incomplete_count", "page_date"])
def test_consumer_rejects_mismatched_capture_envelope(monkeypatch, tamper: str) -> None:
    capture = _capture()
    if tamper == "date":
        capture["trade_date"] = "2026-04-04"
    elif tamper == "index":
        capture["index_code"] = "000002"
    elif tamper == "receipt":
        capture["receipt_sha256"] = "0" * 64
    elif tamper == "wrong_instance":
        capture["provider_instance_id"] = "other-instance"
        unsigned = {key: value for key, value in capture.items() if key != "receipt_sha256"}
        capture["receipt_sha256"] = canonical_json_sha256(unsigned)
    elif tamper == "incomplete_count":
        capture["record_count"] = 0
        unsigned = {key: value for key, value in capture.items() if key != "receipt_sha256"}
        capture["receipt_sha256"] = canonical_json_sha256(unsigned)
    elif tamper == "page_date":
        page = capture["pages"][0]
        page["records"][0]["data"]["as_of_date"] = "2026-04-04"
        unsigned = {key: value for key, value in capture.items() if key != "receipt_sha256"}
        capture["receipt_sha256"] = canonical_json_sha256(unsigned)
    else:
        capture["pages"] = [*capture["pages"], *capture["pages"]]
        capture["page_count"] = 2
        unsigned = {key: value for key, value in capture.items() if key != "receipt_sha256"}
        capture["receipt_sha256"] = canonical_json_sha256(unsigned)
    _wire(monkeypatch, capture)

    with pytest.raises((RuntimeError, ValueError)):
        consumer.capture_members(IndexMembersRequest(index_code="000001", trade_date="2026-04-03"), QuoteMuxSettings(), _Cache())


def test_consumer_rejects_no_eligible_declared_handler(monkeypatch) -> None:
    _wire(monkeypatch, _capture(), steps_present=False)

    with pytest.raises(RuntimeError, match="no enabled declared historical audit handler"):
        consumer.capture_members(IndexMembersRequest(index_code="000001", trade_date="2026-04-03"), QuoteMuxSettings(), _Cache())


def test_consumer_rejects_rebound_or_disabled_active_instance(monkeypatch) -> None:
    _wire(monkeypatch, _capture(), active_instance_id="rebound-instance")

    with pytest.raises(RuntimeError, match="no enabled declared historical audit handler"):
        consumer.capture_members(IndexMembersRequest(index_code="000001", trade_date="2026-04-03"), QuoteMuxSettings(), _Cache())


def test_consumer_rejects_disabled_active_instance(monkeypatch) -> None:
    _wire(monkeypatch, _capture(), active_enabled=False)

    with pytest.raises(RuntimeError, match="no enabled declared historical audit handler"):
        consumer.capture_members(IndexMembersRequest(index_code="000001", trade_date="2026-04-03"), QuoteMuxSettings(), _Cache())
