from __future__ import annotations

from dataclasses import dataclass

from quotemux.capabilities import get_capability_config_root, get_capability_definition, is_independently_configurable_capability_id, list_capability_definitions
from quotemux.capabilities.inventory import package_orders
from quotemux.config_runtime.models import ContractPolicyOverride
from quotemux.contracts.strategies import normalize_merge_strategy


FALLBACK_MODE_AUTO = "auto"
FALLBACK_MODE_DEGRADED = "degraded"
FALLBACK_MODE_A2_ONLY = "a2_only"


@dataclass(frozen=True)
class ContractPolicy:
    name: str
    mode: str
    stage_namespace: tuple[str, ...]
    merge_strategy: str

    @property
    def source_order(self) -> tuple[str, ...]:
        return get_capability_definition(self.name).default_source_order


def _build_policy(capability_id: str) -> ContractPolicy:
    definition = get_capability_definition(capability_id)
    return ContractPolicy(
        name=definition.capability_id,
        mode=definition.policy_mode,
        stage_namespace=tuple(definition.capability_id.split(".")),
        merge_strategy=definition.default_merge_strategy,
    )


CONTRACT_POLICIES = {
    definition.capability_id: _build_policy(definition.capability_id)
    for definition in list_capability_definitions()
}

AUTO_FALLBACK_CONTRACTS = {name for name, policy in CONTRACT_POLICIES.items() if policy.mode == FALLBACK_MODE_AUTO}
DEGRADED_FALLBACK_CONTRACTS = {name for name, policy in CONTRACT_POLICIES.items() if policy.mode == FALLBACK_MODE_DEGRADED}
A2_ONLY_CONTRACTS = {name for name, policy in CONTRACT_POLICIES.items() if policy.mode == FALLBACK_MODE_A2_ONLY}


def get_contract_policy(contract_name: str) -> ContractPolicy:
    normalized = get_capability_config_root(contract_name)
    policy = CONTRACT_POLICIES.get(normalized)
    if policy is None:
        raise KeyError(f"未知 capability: {contract_name}")
    return policy


def list_contract_policies() -> tuple[ContractPolicy, ...]:
    return tuple(policy for policy in CONTRACT_POLICIES.values() if is_independently_configurable_capability_id(policy.name))


def list_default_contract_policies(manifests=None) -> tuple[ContractPolicyOverride, ...]:
    orders = package_orders(manifests)
    return tuple(
        ContractPolicyOverride(
            contract_name=policy.name,
            mode=policy.mode,
            source_order=orders.get(policy.name, ((), ()))[1],
            merge_strategy=normalize_merge_strategy(policy.merge_strategy),
        )
        for policy in CONTRACT_POLICIES.values()
        if is_independently_configurable_capability_id(policy.name)
    )


def is_auto_fallback_contract(contract_name: str) -> bool:
    return get_contract_policy(contract_name).mode == FALLBACK_MODE_AUTO


def is_degraded_fallback_contract(contract_name: str) -> bool:
    return get_contract_policy(contract_name).mode == FALLBACK_MODE_DEGRADED


def is_a2_only_contract(contract_name: str) -> bool:
    return get_contract_policy(contract_name).mode == FALLBACK_MODE_A2_ONLY
