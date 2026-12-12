from __future__ import annotations

from dataclasses import dataclass, field

from quotemux.capabilities import get_capability_config_root
from quotemux.config_runtime.models import SourceInstanceConfig
from quotemux.config_runtime.runtime import get_config_runtime


DEFAULT_ENABLED_SOURCES = (
    "tushare",
    "opentdx",
    "efinance",
    "mootdx",
    "akshare",
    "derived_core",
)


@dataclass(frozen=True)
class QuoteMuxSettings:
    enabled_sources: tuple[str, ...] = ()
    contract_source_orders: dict[str, tuple[str, ...]] = field(default_factory=dict)

    def is_source_enabled(self, source_name: str) -> bool:
        return source_name in self.list_enabled_sources()

    def is_published_source_enabled(self, contract_name: str, package_id: str) -> bool:
        """Check only the published source selection for a strict local path."""
        if self.enabled_sources and package_id not in self.enabled_sources:
            return False
        explicit_order = self.contract_source_orders.get(get_capability_config_root(contract_name))
        snapshot = get_config_runtime().read_published_contract_snapshot(contract_name)
        if snapshot is None:
            return package_id in DEFAULT_ENABLED_SOURCES and (
                explicit_order is None or package_id in explicit_order
            )
        return any(
            instance.package_id == package_id
            and (
                explicit_order is None
                or instance.instance_id in explicit_order
                or package_id in explicit_order
            )
            for instance in snapshot.get_contract_source_instances(contract_name, ())
        )

    def get_contract_source_order(self, contract_name: str, fallback: tuple[str, ...]) -> tuple[str, ...]:
        override = self.contract_source_orders.get(get_capability_config_root(contract_name))
        if override is not None:
            return override
        if self.enabled_sources != ():
            return fallback
        snapshot = get_config_runtime().get_active_snapshot()
        return snapshot.get_contract_source_order(contract_name, fallback)

    def get_contract_mode(self, contract_name: str, fallback: str) -> str:
        if self.enabled_sources != ():
            return fallback
        snapshot = get_config_runtime().get_active_snapshot()
        return snapshot.get_contract_mode(contract_name, fallback)

    def get_contract_merge_strategy(self, contract_name: str, fallback: str) -> str:
        if self.enabled_sources != ():
            return fallback
        snapshot = get_config_runtime().get_active_snapshot()
        return snapshot.get_contract_merge_strategy(contract_name, fallback)

    def get_contract_source_instances(self, contract_name: str, fallback: tuple[str, ...]) -> tuple[SourceInstanceConfig, ...]:
        if self.enabled_sources != ():
            return tuple(
                SourceInstanceConfig(
                    instance_id=f"{source_name}-default",
                    package_id=source_name,
                    display_name=source_name,
                    enabled=True,
                    priority=index + 1,
                    timeout_seconds=None,
                    config_values={},
                    secret_values={},
                    tags=(),
                )
                for index, source_name in enumerate(self.get_contract_source_order(contract_name, fallback))
                if source_name in self.enabled_sources
            )
        snapshot = get_config_runtime().get_active_snapshot()
        return snapshot.get_contract_source_instances(contract_name, fallback)

    def list_enabled_sources(self) -> tuple[str, ...]:
        if self.enabled_sources != ():
            return self.enabled_sources
        snapshot = get_config_runtime().get_active_snapshot()
        if not snapshot.source_instances:
            return DEFAULT_ENABLED_SOURCES
        return snapshot.list_enabled_package_ids()
