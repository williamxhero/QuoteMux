from quotemux.capabilities.inventory import DERIVED_CAPABILITY_BASE_IDS, LEGACY_CAPABILITY_ALIASES, PUBLIC_API_CAPABILITY_BINDINGS, CapabilityDefinition, PublicApiCapabilityBinding, get_capability_config_root, get_capability_definition, get_public_api_binding, is_derived_capability_id, is_independently_configurable_capability_id, is_known_capability_id, list_capability_definitions, list_capability_ids, list_public_api_bindings, normalize_capability_id

__all__ = [
    'CAPABILITY_DEFINITIONS',
    'DERIVED_CAPABILITY_BASE_IDS',
    'LEGACY_CAPABILITY_ALIASES',
    'PUBLIC_API_CAPABILITY_BINDINGS',
    'CapabilityDefinition',
    'PublicApiCapabilityBinding',
    'get_capability_config_root',
    'get_capability_definition',
    'get_public_api_binding',
    'is_derived_capability_id',
    'is_independently_configurable_capability_id',
    'is_known_capability_id',
    'list_capability_definitions',
    'list_capability_ids',
    'list_public_api_bindings',
    'normalize_capability_id',
]


def __getattr__(name: str):
    if name == "CAPABILITY_DEFINITIONS":
        return list_capability_definitions()
    raise AttributeError(name)
