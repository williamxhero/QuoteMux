from __future__ import annotations

import hashlib
import json

from quotemux.capabilities.inventory import package_orders
from quotemux.config_runtime.runtime import get_config_runtime
from quotemux.runtime_core.executor import SourceInstanceExecutor
from quotemux.settings import QuoteMuxSettings
from quotemux.source_packages.registry import get_default_source_package_registry


def source_binding_digest(settings: QuoteMuxSettings, capability_id: str) -> str:
    """Bind cached rows to the active profile, source instances, and handlers."""
    registry = get_default_source_package_registry()
    manifests = tuple(registry.list_packages())
    declared, _ = package_orders(manifests).get(capability_id, ((), ()))
    fallback_order = declared or tuple(
        manifest.package_id for manifest in manifests
        if any(item.capability_id == capability_id for item in manifest.capabilities)
    )
    source_order = settings.get_contract_source_order(capability_id, fallback_order)
    handlers: dict[str, tuple[str, object]] = {}
    versions: dict[str, tuple[str, str]] = {}
    for manifest in manifests:
        capabilities = [item for item in manifest.capabilities if item.capability_id == capability_id]
        if len(capabilities) != 1:
            continue
        capability = capabilities[0]
        if (capability_id in {
                "stocks.corporate_actions.share_changes", "stocks.profile.company",
            } and manifest.package_id == "eastmoney_official" and not capability.mergeable):
            continue
        if (capability_id == "markets.trading.open_auctions"
                and manifest.package_id == "derived_core"
                and capability.handler_name == "get_market_open_auction_sample"):
            continue
        handler_name = capability.handler_name
        if not registry.has_handler(manifest.package_id, handler_name):
            continue

        def build_binding_step(_instance):
            return lambda: None

        handlers[manifest.package_id] = (handler_name, build_binding_step)
        versions[manifest.package_id] = (manifest.version, manifest.get_handler_target(handler_name))
    steps = SourceInstanceExecutor(settings).build_steps(capability_id, handlers, fallback_order)
    snapshot = get_config_runtime().get_active_snapshot()
    binding = (
        capability_id,
        snapshot.profile_id,
        snapshot.version,
        source_order,
        tuple((step.name, step.source_instance_id, step.handler, versions[step.name]) for step in steps),
    )
    return hashlib.sha256(json.dumps(binding, separators=(",", ":")).encode("utf-8")).hexdigest()
