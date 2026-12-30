from quotemux.capabilities.inventory import get_capability_template
from quotemux.store.default_update_policy import get_capability_update_policy_default


def test_catalog_authority_replay_is_internal_and_non_stored() -> None:
    capability = get_capability_template("stocks.catalog.authority.replay")

    assert capability.capability_id == "stocks.catalog.authority.replay"
    assert capability.api_paths == ()
    assert capability.store_enabled is False
    assert capability.allowed_packages == ()
    assert capability.default_source_order == ()


def test_catalog_authority_replay_update_policy_is_disabled() -> None:
    policy = get_capability_update_policy_default("stocks.catalog.authority.replay")

    assert policy.capability_id == "stocks.catalog.authority.replay"
    assert policy.capture_enabled is False
