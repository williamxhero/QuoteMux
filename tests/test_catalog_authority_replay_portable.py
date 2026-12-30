from __future__ import annotations

from dataclasses import dataclass, replace
import hashlib
import json
from pathlib import Path
from types import SimpleNamespace

import pytest

from quotemux import catalog_authority_replay
from quotemux.catalog_authority_replay import (
    CatalogAuthorityCaptureEnvelope,
    replay_catalog_authority_capture,
)
from quotemux.config_runtime.models import RuntimeSnapshot, SourceInstanceConfig


CAPTURE_ID = "stocks.catalog.authority.capture"
REPLAY_ID = "stocks.catalog.authority.replay"
PACKAGE_ID = "exchange_official"
PACKAGE_VERSION = "0.1.0"
CONTRACT_VERSION = "exchange-official-lifecycle-v1"
CAPTURE_SHA = "a" * 64


@dataclass(frozen=True)
class Capability:
    capability_id: str
    handler_name: str
    default_priority: int | None = 1


class FakeManifest:
    package_id = PACKAGE_ID
    version = PACKAGE_VERSION
    capabilities = (
        Capability(CAPTURE_ID, "capture_stock_catalog_authority"),
        Capability(REPLAY_ID, "replay_stock_catalog_authority"),
    )

    def list_handler_names(self) -> tuple[str, ...]:
        return tuple(item.handler_name for item in self.capabilities)

    def supports_capability(self, capability_id: str) -> bool:
        return any(item.capability_id == capability_id for item in self.capabilities)

    def get_handler_name_for_capability(self, capability_id: str) -> str:
        return next(item.handler_name for item in self.capabilities if item.capability_id == capability_id)


class FakeRegistry:
    def __init__(
        self,
        payload: dict[str, object],
        *,
        replay_available: bool = True,
        capture_available: bool = True,
        manifest_version: str = PACKAGE_VERSION,
        replay_payload: dict[str, object] | None = None,
    ) -> None:
        self.manifest = FakeManifest()
        self.manifest.version = manifest_version
        self.payload = payload
        self.replay_payload = replay_payload if replay_payload is not None else payload
        self.replay_available = replay_available
        self.capture_available = capture_available
        self.calls: list[tuple[object, ...]] = []

    def list_packages(self) -> tuple[FakeManifest, ...]:
        return (self.manifest,)

    def get_manifest(self, package_id: str) -> FakeManifest:
        if package_id != PACKAGE_ID:
            raise KeyError(package_id)
        return self.manifest

    def has_handler(self, package_id: str, handler_name: str) -> bool:
        if package_id != PACKAGE_ID:
            return False
        return (
            handler_name == "capture_stock_catalog_authority" and self.capture_available
        ) or (
            handler_name == "replay_stock_catalog_authority" and self.replay_available
        )

    def get_handler(self, package_id: str, handler_name: str):
        if not self.has_handler(package_id, handler_name):
            raise KeyError(handler_name)

        def replay(*args: object) -> SimpleNamespace:
            self.calls.append(args)
            return SimpleNamespace(to_payload=lambda: self.replay_payload)

        return replay


class FakeRuntime:
    def __init__(self, snapshot: RuntimeSnapshot) -> None:
        self.snapshot = snapshot

    def get_active_snapshot(self) -> RuntimeSnapshot:
        return self.snapshot


def _fixture(tmp_path: Path):
    scope = {"exchanges": ["SHSE", "SZSE"], "security_type": "A_SHARE", "lifecycle": ["L", "P", "D"]}
    partitions: list[dict[str, object]] = []
    manifest_partitions: list[dict[str, object]] = []
    raw_dir = tmp_path / "raw"
    raw_dir.mkdir()
    raw = b"synthetic retained response"
    digest = hashlib.sha256(raw).hexdigest()
    raw_path = raw_dir / "0001.raw"
    raw_path.write_bytes(raw)
    for exchange in ("SHSE", "SZSE"):
        for status in ("L", "P", "D"):
            partition_id = f"{exchange}:{status}"
            partitions.append({
                "partition_id": partition_id,
                "exchange": exchange,
                "list_status": status,
                "pages": [{"raw_sha256": digest}],
            })
            manifest_partitions.append({
                "partition_id": partition_id,
                "exchange": exchange,
                "list_status": status,
                "pages": [{"raw_file": "raw/0001.raw", "raw_sha256": digest}],
            })
    items = [{"market": "SH", "code": "600000", "name": "Synthetic", "list_status": "L"}]
    payload = {
        "provider": PACKAGE_ID,
        "contract_version": CONTRACT_VERSION,
        "capture_sha256": CAPTURE_SHA,
        "scope": scope,
        "partitions": partitions,
        "items": items,
    }
    (tmp_path / "manifest.json").write_text(json.dumps({
        "result": "complete_scoped_native_observation",
        "provider": PACKAGE_ID,
        "contract_version": CONTRACT_VERSION,
        "capture_sha256": CAPTURE_SHA,
        "scope": scope,
        "partitions": manifest_partitions,
    }), encoding="utf-8")
    source = SourceInstanceConfig("official-1", PACKAGE_ID, "Official", True, 1, None, {}, {}, ())
    snapshot = RuntimeSnapshot("profile-test", "v1", "", (source,), ())
    envelope = CatalogAuthorityCaptureEnvelope(
        "profile-test", "v1", source.instance_id, PACKAGE_ID, PACKAGE_VERSION,
        CAPTURE_ID, "capture_stock_catalog_authority", CONTRACT_VERSION,
        ("SHSE", "SZSE"), tmp_path, CAPTURE_SHA, SimpleNamespace(to_payload=lambda: payload),
    )
    registry = FakeRegistry(payload)
    return envelope, FakeRuntime(snapshot), registry


def test_consumer_replays_manifest_bound_synthetic_capture(tmp_path: Path) -> None:
    envelope, runtime, registry = _fixture(tmp_path)

    result = replay_catalog_authority_capture(envelope, config_runtime=runtime, registry=registry)

    assert result.item_count == 1
    assert result.partition_ids == ("SHSE:L", "SHSE:P", "SHSE:D", "SZSE:L", "SZSE:P", "SZSE:D")
    assert len(registry.calls) == 1
    assert registry.calls[0][2:] == (CAPTURE_SHA, PACKAGE_VERSION, CONTRACT_VERSION, ("SHSE", "SZSE"))


def test_consumer_rejects_disabled_or_rebound_instance(tmp_path: Path) -> None:
    envelope, runtime, registry = _fixture(tmp_path)
    runtime.snapshot = replace(runtime.snapshot, source_instances=(replace(runtime.snapshot.source_instances[0], enabled=False),))

    with pytest.raises(ValueError, match="disabled"):
        replay_catalog_authority_capture(envelope, config_runtime=runtime, registry=registry)

    runtime.snapshot = replace(runtime.snapshot, source_instances=(
        replace(runtime.snapshot.source_instances[0], package_id="other_package"),
    ))
    with pytest.raises(ValueError, match="rebound"):
        replay_catalog_authority_capture(envelope, config_runtime=runtime, registry=registry)


def test_consumer_rejects_profile_scope_hash_and_incomplete_partitions(tmp_path: Path) -> None:
    envelope, runtime, registry = _fixture(tmp_path)
    runtime.snapshot = replace(runtime.snapshot, version="v2")
    with pytest.raises(ValueError, match="stale"):
        replay_catalog_authority_capture(envelope, config_runtime=runtime, registry=registry)
    runtime.snapshot = replace(runtime.snapshot, version="v1")

    with pytest.raises(ValueError, match="exact SHSE/SZSE scope"):
        replay_catalog_authority_capture(replace(envelope, exchanges=("SHSE",)), config_runtime=runtime, registry=registry)
    with pytest.raises(ValueError, match="pinned SHA-256"):
        replay_catalog_authority_capture(replace(envelope, capture_sha256="0" * 64), config_runtime=runtime, registry=registry)

    native = envelope.native_capture.to_payload()
    native["partitions"] = native["partitions"][:-1]
    malformed = replace(envelope, native_capture=SimpleNamespace(to_payload=lambda: native))
    with pytest.raises(ValueError, match="incomplete"):
        replay_catalog_authority_capture(malformed, config_runtime=runtime, registry=registry)


def test_consumer_rechecks_binding_and_requires_replay_handler(tmp_path: Path) -> None:
    envelope, runtime, registry = _fixture(tmp_path)

    class ChangingRuntime:
        def __init__(self) -> None:
            self.calls = 0

        def get_active_snapshot(self) -> RuntimeSnapshot:
            self.calls += 1
            return runtime.snapshot if self.calls == 1 else replace(runtime.snapshot, version="v2")

    with pytest.raises(ValueError, match="changed before replay"):
        replay_catalog_authority_capture(envelope, config_runtime=ChangingRuntime(), registry=registry)

    missing = FakeRegistry(envelope.native_capture.to_payload(), replay_available=False)
    with pytest.raises(ValueError, match="handler binding"):
        replay_catalog_authority_capture(envelope, config_runtime=runtime, registry=missing)


def test_consumer_rejects_tampered_and_oversized_raw_evidence(tmp_path: Path) -> None:
    envelope, runtime, registry = _fixture(tmp_path)
    raw_path = tmp_path / "raw" / "0001.raw"
    original = raw_path.read_bytes()
    raw_path.write_bytes(original + b"tampered")
    with pytest.raises(ValueError, match="differs from its page receipt"):
        replay_catalog_authority_capture(envelope, config_runtime=runtime, registry=registry)

    raw_path.write_bytes(original)
    with raw_path.open("wb") as stream:
        stream.truncate(16 * 1024 * 1024 + 1)
    with pytest.raises(ValueError, match="per-page byte limit"):
        replay_catalog_authority_capture(envelope, config_runtime=runtime, registry=registry)


def test_consumer_rejects_cumulative_raw_evidence_budget(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    envelope, runtime, registry = _fixture(tmp_path)
    raw_size = (tmp_path / "raw" / "0001.raw").stat().st_size
    monkeypatch.setattr(catalog_authority_replay, "_MAX_TOTAL_RAW_BYTES", raw_size * 5)

    with pytest.raises(ValueError, match="cumulative byte limit"):
        replay_catalog_authority_capture(envelope, config_runtime=runtime, registry=registry)

    assert registry.calls == []


def test_consumer_rejects_package_version_or_capture_handler_mismatch(tmp_path: Path) -> None:
    envelope, runtime, _ = _fixture(tmp_path)

    stale = FakeRegistry(envelope.native_capture.to_payload(), manifest_version="9.9.9")
    with pytest.raises(ValueError, match="package version is stale"):
        replay_catalog_authority_capture(envelope, config_runtime=runtime, registry=stale)

    missing = FakeRegistry(envelope.native_capture.to_payload(), capture_available=False)
    with pytest.raises(ValueError, match="handler binding"):
        replay_catalog_authority_capture(envelope, config_runtime=runtime, registry=missing)
    assert missing.calls == []


def test_consumer_rejects_package_replay_output_mismatch(tmp_path: Path) -> None:
    envelope, runtime, _ = _fixture(tmp_path)
    replay_payload = dict(envelope.native_capture.to_payload())
    replay_payload["items"] = []
    registry = FakeRegistry(envelope.native_capture.to_payload(), replay_payload=replay_payload)

    with pytest.raises(ValueError, match="does not reproduce"):
        replay_catalog_authority_capture(envelope, config_runtime=runtime, registry=registry)


def test_successful_consumer_replay_does_not_modify_evidence(tmp_path: Path) -> None:
    envelope, runtime, registry = _fixture(tmp_path)
    before = tuple(sorted((
        path.relative_to(tmp_path).as_posix(), path.stat().st_size,
        hashlib.sha256(path.read_bytes()).hexdigest(),
    ) for path in tmp_path.rglob("*") if path.is_file()))

    replay_catalog_authority_capture(envelope, config_runtime=runtime, registry=registry)

    after = tuple(sorted((
        path.relative_to(tmp_path).as_posix(), path.stat().st_size,
        hashlib.sha256(path.read_bytes()).hexdigest(),
    ) for path in tmp_path.rglob("*") if path.is_file()))
    assert after == before
