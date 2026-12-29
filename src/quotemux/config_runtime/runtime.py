from __future__ import annotations

from dataclasses import replace
from datetime import datetime
from functools import lru_cache
from pathlib import Path

from quotemux.config_runtime.models import ContractPolicyOverride, RuntimeProfile, RuntimeSnapshot, SourceInstanceConfig, build_runtime_snapshot, require_source_enabled
from quotemux.package_install import PackageInstallResult, install_all_packages
from quotemux.config_runtime.store import RuntimeConfigStore, RuntimeState, _runtime_root
from quotemux.config_runtime.validation import ConfigValidationError, ValidationIssue, validate_active_policy_source_instance, validate_instance, validate_profile
from quotemux.contracts.policies import list_default_contract_policies
from quotemux.source_packages.installer import install_source_package_directory
from quotemux.source_packages.registry import SourcePackageRegistry, build_source_package_registry, clear_loaded_source_package_modules, refresh_default_source_package_registry


class QuoteMuxConfigRuntime:
    def __init__(self, root: Path | None = None) -> None:
        actual_root = Path(root) if root is not None else _runtime_root()
        self._store = RuntimeConfigStore(actual_root)

    def ensure_initialized(self) -> None:
        self._store.ensure_initialized(
            lambda: build_source_package_registry(self._store.read_import_roots()).list_packages(),
            list_default_contract_policies,
        )

    def list_source_packages(self):
        self.ensure_initialized()
        return build_source_package_registry(self._store.read_import_roots()).list_packages()

    def refresh_source_packages(self):
        self.ensure_initialized()
        refresh_default_source_package_registry()
        return self.list_source_packages()

    def install_all_packages(self) -> PackageInstallResult:
        return install_all_packages()

    def list_package_health(self):
        self.ensure_initialized()
        return build_source_package_registry(self._store.read_import_roots()).list_package_health()

    def get_package_health(self, package_id: str):
        self.ensure_initialized()
        return build_source_package_registry(self._store.read_import_roots()).check_package_health(package_id)

    def list_import_roots(self) -> tuple[str, ...]:
        self.ensure_initialized()
        return self._store.read_import_roots()

    def add_import_root(self, path_text: str) -> tuple[str, ...]:
        self._store.read_instances()
        self._store.read_profiles()
        installed_root = install_source_package_directory(Path(path_text), self._store.package_install_root())
        current = list(self._store.read_import_roots())
        if installed_root not in current:
            current.insert(0, installed_root)
            self._store.write_import_roots(tuple(current))
        clear_loaded_source_package_modules()
        refresh_default_source_package_registry()
        self.ensure_initialized()
        return self._store.read_import_roots()

    def list_source_instances(self) -> tuple[SourceInstanceConfig, ...]:
        self.ensure_initialized()
        return self._store.read_instances()

    def save_source_instance(self, instance: SourceInstanceConfig) -> SourceInstanceConfig:
        require_source_enabled(instance.enabled)
        self.ensure_initialized()
        registry = build_source_package_registry(self._store.read_import_roots())
        validate_instance(instance, registry, self._store.read_instances())
        current = {item.instance_id: item for item in self._store.read_instances()}
        current[instance.instance_id] = instance
        instances = tuple(sorted(current.values(), key=lambda item: (item.priority, item.instance_id)))
        self._store.write_instances(instances)
        return instance

    def delete_source_instance(self, instance_id: str) -> None:
        self.ensure_initialized()
        instances = tuple(item for item in self._store.read_instances() if item.instance_id != instance_id)
        self._store.write_instances(instances)
        # Explicit deletion differs from temporary package unavailability.
        def without_instance(policies):
            return tuple(
                replace(policy, source_order=tuple(i for i in policy.source_order if i != instance_id))
                for policy in policies
            )
        self._store.write_draft_policies(without_instance(self._store.read_draft_policies()))
        profiles = self._store.read_profiles()
        if len(profiles) == 1 and profiles[0].profile_id == "profile-default":
            profile = profiles[0]
            self._store.write_profiles((replace(
                profile, source_instances=instances,
                contract_policy_overrides=without_instance(profile.contract_policy_overrides),
            ),))

    def update_source_instance_enabled(self, instance_id: str, enabled: bool) -> SourceInstanceConfig:
        require_source_enabled(enabled)
        self.ensure_initialized()
        current = {item.instance_id: item for item in self._store.read_instances()}
        instance = current.get(instance_id)
        if instance is None:
            raise KeyError(f"未知 source instance: {instance_id}")
        updated = replace(instance, enabled=enabled)
        current[instance_id] = updated
        self._store.write_instances(tuple(sorted(current.values(), key=lambda item: (item.priority, item.instance_id))))
        return updated

    def list_draft_policies(self) -> tuple[ContractPolicyOverride, ...]:
        self.ensure_initialized()
        return self._store.read_draft_policies()

    def save_draft_policy(self, policy: ContractPolicyOverride) -> ContractPolicyOverride:
        self.ensure_initialized()
        profile = RuntimeProfile(
            profile_id="draft",
            display_name="draft",
            version="draft",
            created_at="",
            published_at="",
            note="",
            source_instances=self._store.read_instances(),
            contract_policy_overrides=(policy,),
        )
        validate_profile(profile, build_source_package_registry(self._store.read_import_roots()))
        current = {item.contract_name: item for item in self._store.read_draft_policies()}
        current[policy.contract_name] = policy
        policies = tuple(sorted(current.values(), key=lambda item: item.contract_name))
        self._store.write_draft_policies(policies)
        return policy

    def list_profiles(self) -> tuple[RuntimeProfile, ...]:
        self.ensure_initialized()
        return self._store.read_profiles()

    def validate_draft_profile(self) -> dict[str, object]:
        self.ensure_initialized()
        profile = self._build_draft_profile()
        try:
            validate_profile(profile, build_source_package_registry(self._store.read_import_roots()))
        except ConfigValidationError as exc:
            return {
                "valid": False,
                "issues": [{"field": issue.field, "message": issue.message} for issue in exc.issues],
            }
        return {"valid": True, "issues": []}

    def diff_draft_profile(self) -> dict[str, object]:
        self.ensure_initialized()
        active_profile = self.get_active_profile()
        draft_profile = self._build_draft_profile()
        active_instances = {item.instance_id: item for item in active_profile.source_instances}
        draft_instances = {item.instance_id: item for item in draft_profile.source_instances}
        active_policies = {item.contract_name: item for item in active_profile.contract_policy_overrides}
        draft_policies = {item.contract_name: item for item in draft_profile.contract_policy_overrides}
        added_instances = tuple(instance_id for instance_id in draft_instances if instance_id not in active_instances)
        removed_instances = tuple(instance_id for instance_id in active_instances if instance_id not in draft_instances)
        changed_instances = tuple(instance_id for instance_id, instance in draft_instances.items() if instance_id in active_instances and instance != active_instances[instance_id])
        policy_changes = tuple(contract_name for contract_name, policy in draft_policies.items() if active_policies.get(contract_name) != policy)
        return {
            "from_profile_id": active_profile.profile_id,
            "added_instances": list(added_instances),
            "removed_instances": list(removed_instances),
            "changed_instances": list(changed_instances),
            "policy_changes": list(policy_changes),
        }

    def publish_profile(self, display_name: str, note: str) -> RuntimeProfile:
        self.ensure_initialized()
        profiles = list(self._store.read_profiles())
        state = self._store.read_state()
        timestamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        profile_id = f"profile-{datetime.now().strftime('%Y%m%d%H%M%S%f')}"
        next_version = f"v{len(profiles) + 1}"
        profile = RuntimeProfile(
            profile_id=profile_id,
            display_name=display_name or profile_id,
            version=next_version,
            created_at=timestamp,
            published_at=timestamp,
            note=note,
            source_instances=self._store.read_instances(),
            contract_policy_overrides=self._store.read_draft_policies(),
        )
        validate_profile(profile, build_source_package_registry(self._store.read_import_roots()))
        profiles.append(profile)
        self._store.write_profiles(tuple(profiles))
        previous_ids = list(state.previous_profile_ids)
        if state.active_profile_id != "":
            previous_ids.append(state.active_profile_id)
        self._store.write_state(RuntimeState(active_profile_id=profile.profile_id, previous_profile_ids=tuple(previous_ids[-20:])))
        return profile

    def publish_active_policy_override(self, policy: ContractPolicyOverride, display_name: str, note: str) -> RuntimeProfile:
        """Publish one validated policy change plus only the new source instances it requests.

        Draft source instances that the policy's ``source_order`` references but the active
        profile does not contain are validated (declared capability/handler, enabled, known
        package) and copied into the new profile version. Other draft instances and policies
        are left untouched, and existing active instances (including secrets) are preserved.
        """
        self.ensure_initialized()
        active = self.get_active_profile()
        policies = {item.contract_name: item for item in active.contract_policy_overrides}
        if policy.contract_name not in policies:
            raise KeyError(f"未知 active contract policy: {policy.contract_name}")
        registry = build_source_package_registry(self._store.read_import_roots())
        added_instances = self._requested_draft_instances(policy, active, registry)
        # Restore historical policy entries whose previously absent instances
        # are now explicitly added by this publish. This keeps a published
        # profile's unrelated policy values intact without accepting dangling
        # source identities in a new profile.
        stored_profiles = {item.profile_id: item for item in self._store.read_profiles()}
        stored_active = stored_profiles.get(active.profile_id)
        if stored_active is not None and added_instances:
            available_ids = {item.instance_id for item in (*active.source_instances, *added_instances)}
            for historical in stored_active.contract_policy_overrides:
                if set(historical.source_order).issubset(available_ids):
                    policies[historical.contract_name] = historical
        if policies[policy.contract_name] == policy and added_instances == ():
            return active
        policies[policy.contract_name] = policy
        profiles = list(self._store.read_profiles())
        state = self._store.read_state()
        timestamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        profile = replace(
            active,
            profile_id=f"profile-{datetime.now().strftime('%Y%m%d%H%M%S%f')}",
            display_name=display_name,
            version=f"v{len(profiles) + 1}",
            created_at=timestamp,
            published_at=timestamp,
            note=note,
            source_instances=(*active.source_instances, *added_instances),
            contract_policy_overrides=tuple(sorted(policies.values(), key=lambda item: item.contract_name)),
        )
        validate_profile(profile, registry)
        self._store.write_profiles(tuple((*profiles, profile)))
        previous_ids = (*state.previous_profile_ids, active.profile_id)
        self._store.write_state(RuntimeState(active_profile_id=profile.profile_id, previous_profile_ids=previous_ids[-20:]))
        self._store.append_profile_transition("publish_active_policy_override", active.profile_id, profile.profile_id)
        return profile

    def _requested_draft_instances(
        self,
        policy: ContractPolicyOverride,
        active: RuntimeProfile,
        registry: SourcePackageRegistry,
    ) -> tuple[SourceInstanceConfig, ...]:
        active_ids = {item.instance_id for item in active.source_instances}
        draft_by_id = {item.instance_id: item for item in self._store.read_instances()}
        requested_ids = tuple(
            dict.fromkeys(
                self._normalize_requested_source_id(source_id, draft_by_id)
                for source_id in policy.source_order
            )
        )
        unknown_ids = tuple(source_id for source_id in requested_ids if source_id not in active_ids and source_id not in draft_by_id)
        if unknown_ids != ():
            raise ConfigValidationError(tuple(ValidationIssue("source_order", f"未知 source instance: {source_id}") for source_id in unknown_ids))
        added: list[SourceInstanceConfig] = []
        for source_id in requested_ids:
            if source_id in active_ids:
                continue
            instance = draft_by_id[source_id]
            validate_instance(instance, registry, (*active.source_instances, *added))
            validate_active_policy_source_instance(instance, policy.contract_name, registry)
            added.append(instance)
        return tuple(added)

    @staticmethod
    def _normalize_requested_source_id(
        source_id: str,
        draft_by_id: dict[str, SourceInstanceConfig],
    ) -> str:
        if source_id in draft_by_id:
            return source_id
        for instance in draft_by_id.values():
            if instance.package_id == source_id:
                return instance.instance_id
        return source_id

    def rollback_profile(self, profile_id: str) -> RuntimeProfile:
        self.ensure_initialized()
        profiles = {item.profile_id: item for item in self._store.read_profiles()}
        profile = profiles.get(profile_id)
        if profile is None:
            raise KeyError(f"未知 runtime profile: {profile_id}")
        state = self._store.read_state()
        previous_ids = list(state.previous_profile_ids)
        if state.active_profile_id != "":
            previous_ids.append(state.active_profile_id)
        self._store.write_state(RuntimeState(active_profile_id=profile_id, previous_profile_ids=tuple(previous_ids[-20:])))
        self._store.append_profile_transition("rollback", state.active_profile_id, profile_id)
        return profile

    def get_active_profile(self) -> RuntimeProfile:
        self.ensure_initialized()
        profiles = {item.profile_id: item for item in self._store.read_profiles()}
        state = self._store.read_state()
        profile = profiles.get(state.active_profile_id)
        if profile is None:
            profile = next(iter(profiles.values()))
        return self._store.resolve_profile_for_runtime(profile, list_default_contract_policies(()))

    def get_active_snapshot(self) -> RuntimeSnapshot:
        return build_runtime_snapshot(self.get_active_profile())

    def list_profile_transitions(self) -> tuple[dict[str, str], ...]:
        self.ensure_initialized()
        return self._store.read_profile_transitions()

    def _build_draft_profile(self) -> RuntimeProfile:
        return RuntimeProfile(
            profile_id="draft",
            display_name="draft",
            version="draft",
            created_at="",
            published_at="",
            note="",
            source_instances=self._store.read_instances(),
            contract_policy_overrides=self._store.read_draft_policies(),
        )


@lru_cache(maxsize=1)
def get_config_runtime() -> QuoteMuxConfigRuntime:
    return QuoteMuxConfigRuntime()


def reset_config_runtime_cache() -> None:
    get_config_runtime.cache_clear()
