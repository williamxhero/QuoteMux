from __future__ import annotations

from dataclasses import dataclass, replace
from functools import cached_property

from quotemux.capabilities import get_capability_config_root, is_independently_configurable_capability_id
from quotemux.capabilities.inventory import CAPABILITY_TEMPLATES, DeclaredPackages, get_capability_template, package_orders
from quotemux.config_runtime.models import ContractPolicyOverride
from quotemux.contracts.strategies import normalize_merge_strategy


FALLBACK_MODE_AUTO = "auto"
FALLBACK_MODE_DEGRADED = "degraded"
FALLBACK_MODE_A2_ONLY = "a2_only"


@dataclass(frozen=True)
class ContractPolicy:
    name: str
    mode: str
    source_order: tuple[str, ...] = DeclaredPackages(1)
    stage_namespace: tuple[str, ...]
    merge_strategy: str

    @cached_property
    def _declared_packages(self):
        return package_orders().get(self.name, ((), ()))


def _build_policy(capability_id: str) -> ContractPolicy:
    definition = get_capability_template(capability_id)
    return ContractPolicy(
        name=definition.capability_id,
        mode=definition.policy_mode,
        source_order=(),
        stage_namespace=tuple(definition.capability_id.split(".")),
        merge_strategy=definition.default_merge_strategy,
    )


CONTRACT_POLICY_TEMPLATES = {
    definition.capability_id: _build_policy(definition.capability_id)
    for definition in CAPABILITY_TEMPLATES
}

AUTO_FALLBACK_CONTRACTS = {name for name, policy in CONTRACT_POLICY_TEMPLATES.items() if policy.mode == FALLBACK_MODE_AUTO}
DEGRADED_FALLBACK_CONTRACTS = {name for name, policy in CONTRACT_POLICY_TEMPLATES.items() if policy.mode == FALLBACK_MODE_DEGRADED}
A2_ONLY_CONTRACTS = {name for name, policy in CONTRACT_POLICY_TEMPLATES.items() if policy.mode == FALLBACK_MODE_A2_ONLY}


def get_contract_policy_template(contract_name: str) -> ContractPolicy:
    normalized = get_capability_config_root(contract_name)
    policy = CONTRACT_POLICY_TEMPLATES.get(normalized)
    if policy is None:
        raise KeyError(f"未知 capability: {contract_name}")
    return policy


def get_contract_policy(contract_name: str) -> ContractPolicy:
    policy = get_contract_policy_template(contract_name)
    return replace(policy, source_order=None)


def list_contract_policies() -> tuple[ContractPolicy, ...]:
    orders = package_orders()
    return tuple(
        replace(policy, source_order=orders.get(policy.name, ((), ()))[1])
        for policy in CONTRACT_POLICY_TEMPLATES.values()
        if is_independently_configurable_capability_id(policy.name)
    )


def list_default_contract_policies(manifests=None) -> tuple[ContractPolicyOverride, ...]:
    orders = package_orders(manifests)
    return tuple(
        ContractPolicyOverride(
            contract_name=policy.name,
            mode=policy.mode,
            source_order=orders.get(policy.name, ((), ()))[1],
            merge_strategy=normalize_merge_strategy(policy.merge_strategy),
        )
        for policy in CONTRACT_POLICY_TEMPLATES.values()
        if is_independently_configurable_capability_id(policy.name)
    )


def is_auto_fallback_contract(contract_name: str) -> bool:
    return get_contract_policy_template(contract_name).mode == FALLBACK_MODE_AUTO


def is_degraded_fallback_contract(contract_name: str) -> bool:
    return get_contract_policy_template(contract_name).mode == FALLBACK_MODE_DEGRADED


def is_a2_only_contract(contract_name: str) -> bool:
    return get_contract_policy_template(contract_name).mode == FALLBACK_MODE_A2_ONLY


def __getattr__(name: str):
    if name == "CONTRACT_POLICIES":
        orders = package_orders()
        return {
            key: replace(policy, source_order=orders.get(key, ((), ()))[1])
            for key, policy in CONTRACT_POLICY_TEMPLATES.items()
        }
    raise AttributeError(name)
