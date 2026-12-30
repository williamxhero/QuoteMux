from quotemux.capabilities.inventory import (
    RESULT_SHAPE_RAW_PASSTHROUGH,
    get_capability_template,
)
from quotemux.store.default_update_policy import get_capability_update_policy_default
from quotemux.contracts.policies import list_default_contract_policies
from quotemux.contracts.registry import get_contract_allowed_merge_strategies


CAPABILITY_ID = "indexes.members.audit_capture"


def test_index_member_audit_capture_is_internal_and_non_stored() -> None:
    capability = get_capability_template(CAPABILITY_ID)

    assert capability.capability_id == CAPABILITY_ID
    assert capability.api_paths == ()
    assert capability.result_shape == RESULT_SHAPE_RAW_PASSTHROUGH
    assert capability.store_enabled is False
    assert capability.allowed_packages == ()
    assert capability.default_source_order == ()


def test_index_member_audit_capture_update_policy_is_disabled() -> None:
    policy = get_capability_update_policy_default(CAPABILITY_ID)

    assert policy.capability_id == CAPABILITY_ID
    assert policy.capture_enabled is False


def test_index_member_audit_capture_default_merge_strategy_is_allowed() -> None:
    policy = next(
        item for item in list_default_contract_policies()
        if item.contract_name == CAPABILITY_ID
    )

    assert policy.merge_strategy in get_contract_allowed_merge_strategies(CAPABILITY_ID)
