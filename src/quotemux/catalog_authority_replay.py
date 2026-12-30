"""Capability-bound consumer for retained catalog authority evidence."""

from __future__ import annotations

from dataclasses import dataclass
import hashlib
import json
from pathlib import Path
from pathlib import PurePosixPath
import re
from typing import Any

from quotemux.config_runtime.runtime import QuoteMuxConfigRuntime, get_config_runtime
from quotemux.capabilities.inventory import package_orders
from quotemux.source_packages.registry import SourcePackageRegistry, get_default_source_package_registry
from quotemux.strict_read import reject_in_strict_public_read


CAPTURE_CAPABILITY_ID = "stocks.catalog.authority.capture"
REPLAY_CAPABILITY_ID = "stocks.catalog.authority.replay"
_SHA256 = re.compile(r"[a-f0-9]{64}")
_MAX_MANIFEST_BYTES = 128 * 1024 * 1024
_MAX_RAW_PAGE_BYTES = 16 * 1024 * 1024
_MAX_TOTAL_RAW_BYTES = 512 * 1024 * 1024


@dataclass(frozen=True)
class CatalogAuthorityCaptureEnvelope:
    profile_id: str
    profile_version: str
    instance_id: str
    package_id: str
    package_version: str
    capability_id: str
    handler_name: str
    contract_version: str
    exchanges: tuple[str, ...]
    evidence_root: Path
    capture_sha256: str
    native_capture: object


@dataclass(frozen=True)
class CatalogAuthorityReplayResult:
    envelope: CatalogAuthorityCaptureEnvelope
    replayed_capture: object
    item_count: int
    partition_ids: tuple[str, ...]


def _payload(capture: object) -> dict[str, Any]:
    to_payload = getattr(capture, "to_payload", None)
    if not callable(to_payload):
        raise ValueError("native capture must expose a typed to_payload contract")
    value = to_payload()
    if not isinstance(value, dict):
        raise ValueError("native capture payload must be an object")
    return value


def _validate_capture_evidence(envelope: CatalogAuthorityCaptureEnvelope) -> tuple[dict[str, Any], tuple[str, ...]]:
    if not isinstance(envelope.evidence_root, Path) or envelope.evidence_root.is_symlink():
        raise ValueError("capture evidence root is missing or redirected")
    root = envelope.evidence_root.resolve(strict=True)
    if not root.is_dir():
        raise ValueError("capture evidence root must be a directory")
    if _SHA256.fullmatch(envelope.capture_sha256) is None:
        raise ValueError("capture SHA-256 must be lowercase hexadecimal")

    captured = _payload(envelope.native_capture)
    if captured.get("provider") != envelope.package_id:
        raise ValueError("native capture provider differs from the selected package")
    if captured.get("contract_version") != envelope.contract_version:
        raise ValueError("native capture contract version differs from its binding")
    if captured.get("capture_sha256") != envelope.capture_sha256:
        raise ValueError("native capture does not match its pinned SHA-256")
    scope = captured.get("scope")
    if not isinstance(scope, dict) or tuple(scope.get("exchanges", ())) != envelope.exchanges:
        raise ValueError("native capture exchange scope differs from the request")
    if scope.get("security_type") != "A_SHARE" or scope.get("lifecycle") != ["L", "P", "D"]:
        raise ValueError("native capture must cover ordinary A-share lifecycle evidence")

    partitions = captured.get("partitions")
    if not isinstance(partitions, list) or not partitions:
        raise ValueError("native capture partition receipts are missing")
    seen: set[tuple[str, str]] = set()
    partition_ids: list[str] = []
    for partition in partitions:
        if not isinstance(partition, dict):
            raise ValueError("native capture partition receipt is malformed")
        exchange, status = partition.get("exchange"), partition.get("list_status")
        partition_id = partition.get("partition_id")
        if exchange not in envelope.exchanges or status not in {"L", "P", "D"} or not isinstance(partition_id, str):
            raise ValueError("native capture contains an invalid lifecycle partition")
        identity = (exchange, status)
        seen.add(identity)
        partition_ids.append(partition_id)
        pages = partition.get("pages")
        if not isinstance(pages, list) or not pages:
            raise ValueError("native capture partition has no page receipts")
        for page in pages:
            if not isinstance(page, dict) or not isinstance(page.get("raw_sha256"), str):
                raise ValueError("native page receipt is malformed")
    expected_order = tuple((exchange, status) for exchange in envelope.exchanges for status in ("L", "P", "D"))
    observed_order = tuple(dict.fromkeys((partition["exchange"], partition["list_status"]) for partition in partitions))
    if seen != set(expected_order) or observed_order != expected_order or len(set(partition_ids)) != len(partition_ids):
        raise ValueError("native capture lifecycle partitions are incomplete")

    manifest_path = root / "manifest.json"
    if manifest_path.is_symlink() or not manifest_path.is_file():
        raise ValueError("pinned capture manifest is missing or redirected")
    if manifest_path.stat().st_size > _MAX_MANIFEST_BYTES:
        raise ValueError("pinned capture manifest exceeds the replay byte limit")
    with manifest_path.open("rb") as stream:
        manifest_bytes = stream.read(_MAX_MANIFEST_BYTES + 1)
    if len(manifest_bytes) > _MAX_MANIFEST_BYTES:
        raise ValueError("pinned capture manifest exceeds the replay byte limit")
    manifest = json.loads(manifest_bytes)
    if (
        manifest.get("result") != "complete_scoped_native_observation"
        or manifest.get("provider") != envelope.package_id
        or manifest.get("contract_version") != envelope.contract_version
        or manifest.get("capture_sha256") != envelope.capture_sha256
        or manifest.get("scope", {}).get("exchanges") != list(envelope.exchanges)
        or len(manifest.get("partitions", ())) != len(partitions)
    ):
        raise ValueError("retained capture manifest identity or completeness differs")
    total_raw_bytes = 0
    for partition in manifest["partitions"]:
        for page in partition.get("pages", ()):
            relative = page.get("raw_file")
            if not isinstance(relative, str) or PurePosixPath(relative).parts[:1] != ("raw",) or len(PurePosixPath(relative).parts) != 2:
                raise ValueError("retained native receipt has no raw artifact reference")
            raw_path = root / relative
            if raw_path.is_symlink() or (root / "raw").is_symlink():
                raise ValueError("retained raw evidence is redirected")
            resolved = raw_path.resolve(strict=True)
            if not resolved.is_relative_to(root) or not resolved.is_file():
                raise ValueError("retained raw evidence escapes its evidence root")
            size = resolved.stat().st_size
            if size > _MAX_RAW_PAGE_BYTES:
                raise ValueError("retained raw evidence exceeds the per-page byte limit")
            hasher = hashlib.sha256()
            page_bytes = 0
            with resolved.open("rb") as stream:
                while True:
                    remaining_page = _MAX_RAW_PAGE_BYTES - page_bytes
                    remaining_total = _MAX_TOTAL_RAW_BYTES - total_raw_bytes - page_bytes
                    chunk = stream.read(min(1024 * 1024, remaining_page + 1, remaining_total + 1))
                    if not chunk:
                        break
                    if len(chunk) > remaining_page:
                        raise ValueError("retained raw evidence exceeds the per-page byte limit")
                    if len(chunk) > remaining_total:
                        raise ValueError("retained raw evidence exceeds the cumulative byte limit")
                    hasher.update(chunk)
                    page_bytes += len(chunk)
            total_raw_bytes += page_bytes
            digest = hasher.hexdigest()
            if digest != page.get("raw_sha256"):
                raise ValueError("retained raw evidence differs from its page receipt")
    return captured, tuple(partition_ids)


def replay_catalog_authority_capture(
    envelope: CatalogAuthorityCaptureEnvelope,
    *,
    config_runtime: QuoteMuxConfigRuntime | None = None,
    registry: SourcePackageRegistry | None = None,
) -> CatalogAuthorityReplayResult:
    """Verify one bound native capture and invoke its manifest-declared replay handler."""
    reject_in_strict_public_read("catalog_authority_replay")
    if not isinstance(envelope, CatalogAuthorityCaptureEnvelope):
        raise TypeError("CatalogAuthorityCaptureEnvelope is required")
    if envelope.capability_id != CAPTURE_CAPABILITY_ID or not envelope.instance_id:
        raise ValueError("capture capability or source instance binding is invalid")
    if envelope.exchanges != ("SHSE", "SZSE"):
        raise ValueError("catalog authority consumer requires the exact SHSE/SZSE scope")
    if not envelope.profile_id or not envelope.profile_version:
        raise ValueError("capture must be bound to an active profile version")

    runtime = config_runtime or get_config_runtime()
    package_registry = registry or get_default_source_package_registry()
    declared_packages, _ = package_orders(package_registry.list_packages()).get(CAPTURE_CAPABILITY_ID, ((), ()))
    if envelope.package_id not in declared_packages:
        raise ValueError("selected package is not declared for the capture capability")
    snapshot = runtime.get_active_snapshot()
    if snapshot.profile_id != envelope.profile_id or snapshot.version != envelope.profile_version:
        raise ValueError("capture profile binding is stale")
    enabled = [item for item in snapshot.list_enabled_source_instances() if item.instance_id == envelope.instance_id]
    if len(enabled) != 1 or enabled[0].package_id != envelope.package_id or enabled[0].enabled is not True:
        raise ValueError("capture source instance is disabled, missing, or rebound")

    manifest = package_registry.get_manifest(envelope.package_id)
    if manifest.version != envelope.package_version:
        raise ValueError("capture package version is stale")
    if not manifest.supports_capability(CAPTURE_CAPABILITY_ID) or not manifest.supports_capability(REPLAY_CAPABILITY_ID):
        raise ValueError("selected package does not declare both capture and replay capabilities")
    capture_handler_name = manifest.get_handler_name_for_capability(CAPTURE_CAPABILITY_ID)
    replay_handler_name = manifest.get_handler_name_for_capability(REPLAY_CAPABILITY_ID)
    if (
        capture_handler_name != envelope.handler_name
        or not package_registry.has_handler(envelope.package_id, capture_handler_name)
        or not package_registry.has_handler(envelope.package_id, replay_handler_name)
    ):
        raise ValueError("selected package handler binding is missing or changed")
    captured, partition_ids = _validate_capture_evidence(envelope)

    # Re-read immediately before executing the provider-owned replay handler.
    current = runtime.get_active_snapshot()
    if current.profile_id != envelope.profile_id or current.version != envelope.profile_version:
        raise ValueError("active profile changed before replay execution")
    current_instances = [item for item in current.list_enabled_source_instances() if item.instance_id == envelope.instance_id]
    current_manifest = package_registry.get_manifest(envelope.package_id)
    if (
        len(current_instances) != 1 or current_instances[0].package_id != envelope.package_id
        or current_manifest.version != envelope.package_version
        or current_manifest.get_handler_name_for_capability(CAPTURE_CAPABILITY_ID) != envelope.handler_name
        or current_manifest.get_handler_name_for_capability(REPLAY_CAPABILITY_ID) != replay_handler_name
    ):
        raise ValueError("capture binding changed before replay execution")

    replay_handler = package_registry.get_handler(envelope.package_id, replay_handler_name)
    replayed = replay_handler(
        envelope.evidence_root / "manifest.json", envelope.evidence_root,
        envelope.capture_sha256, envelope.package_version, envelope.contract_version,
        envelope.exchanges,
    )
    replay_payload = _payload(replayed)
    if (
        replay_payload.get("capture_sha256") != envelope.capture_sha256
        or replay_payload.get("provider") != envelope.package_id
        or replay_payload.get("contract_version") != envelope.contract_version
        or replay_payload.get("items") != captured.get("items")
        or replay_payload.get("partitions") != captured.get("partitions")
    ):
        raise ValueError("package replay does not reproduce the pinned native capture")
    return CatalogAuthorityReplayResult(envelope, replayed, len(replay_payload.get("items", ())), partition_ids)
