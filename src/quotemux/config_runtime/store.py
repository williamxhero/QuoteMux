from __future__ import annotations

import json
import os
from collections.abc import Callable
from dataclasses import dataclass, replace
from datetime import datetime
from pathlib import Path
from uuid import uuid4

from quotemux.capabilities import get_capability_config_root
from quotemux.config_runtime.models import ContractPolicyOverride, RuntimeProfile, SourceInstanceConfig, source_config_object
from quotemux.source_packages.manifest import SourcePackageManifest


LEGACY_PACKAGE_ALIASES: dict[str, str] = {}
_MISSING_PUBLISHED_FILE = object()
LEGACY_CONTRACT_ALIASES = {
    "updater.stock_bar_1m": "stocks.quotes.intraday",
    "updater.index_bar_1d": "indexes.quotes.daily",
    "updater.stock_daily_1d.ohlcva": "stocks.quotes.daily",
    "updater": "",
    "concepts.money_flow": "concepts.indicators.money_flow",
    "concepts.quotes": "concepts.quotes.daily",
    "concepts.reference": "concepts.reference.categories",
    "indexes.quotes": "indexes.quotes.daily",
    "markets.trading_calendar": "markets.calendar.trading",
    "reference.stock_basic": "stocks.profile.basic",
    "stocks.daily_snapshot": "stocks.quotes.daily_snapshot",
    "stocks.money_flow": "stocks.indicators.money_flow",
}


def _runtime_root() -> Path:
    root_text = os.getenv("QUOTEMUX_RUNTIME_ROOT", "")
    if root_text != "":
        return Path(root_text)
    return Path.home() / ".quotemux" / "runtime"


def read_import_roots() -> tuple[str, ...]:
    store = RuntimeConfigStore(_runtime_root())
    return store.read_import_roots()


@dataclass(frozen=True)
class RuntimeState:
    active_profile_id: str
    previous_profile_ids: tuple[str, ...]

    def to_dict(self) -> dict[str, object]:
        return {
            "active_profile_id": self.active_profile_id,
            "previous_profile_ids": list(self.previous_profile_ids),
        }

    @classmethod
    def from_dict(cls, payload: dict[str, object]) -> RuntimeState:
        return cls(
            active_profile_id=str(payload.get("active_profile_id", "")),
            previous_profile_ids=tuple(str(item) for item in payload.get("previous_profile_ids", [])),
        )


class RuntimeConfigStore:
    def __init__(self, root: Path) -> None:
        self._root = root
        self._instances_path = self._root / "instances.json"
        self._draft_policies_path = self._root / "draft_policies.json"
        self._profiles_path = self._root / "profiles.json"
        self._state_path = self._root / "state.json"
        self._imports_path = self._root / "imports.json"
        self._profile_transitions_path = self._root / "profile_transitions.json"

    def ensure_initialized(
        self,
        manifests: tuple[SourcePackageManifest, ...] | Callable[[], tuple[SourcePackageManifest, ...]],
        default_policies: tuple[ContractPolicyOverride, ...],
    ) -> None:
        # Decode both drafts and published instances before discovering packages
        # or writing any defaults. A bad profile must leave the draft untouched.
        instances = self.read_instances()
        profiles = self.read_profiles()
        if callable(manifests):
            manifests = manifests()
        self._root.mkdir(parents=True, exist_ok=True)
        if instances == ():
            instances = self._build_default_instances(manifests)
            self.write_instances(instances)
        else:
            reconciled_instances = self._reconcile_instances(instances, manifests)
            if reconciled_instances != instances:
                self.write_instances(reconciled_instances)
            instances = reconciled_instances
        default_policies = self._resolve_policy_source_orders(instances, default_policies)
        draft_policies = self.read_draft_policies()
        if draft_policies == ():
            self.write_draft_policies(default_policies)
        else:
            next_draft_policies = self._merge_missing_default_policies(self._resolve_policy_source_orders(instances, draft_policies), default_policies)
            if next_draft_policies != draft_policies:
                self.write_draft_policies(next_draft_policies)
        if profiles == ():
            default_profile = self._build_default_profile(instances, default_policies)
            self.write_profiles((default_profile,))
            self.write_state(RuntimeState(active_profile_id=default_profile.profile_id, previous_profile_ids=()))
        else:
            resolved_profiles = tuple(self._resolve_profile_source_order(profile, instances, default_policies) for profile in profiles)
            if resolved_profiles != profiles:
                self.write_profiles(resolved_profiles)
            profiles = resolved_profiles
            if self.read_state().active_profile_id == "":
                self.write_state(RuntimeState(active_profile_id=profiles[-1].profile_id, previous_profile_ids=()))

    @staticmethod
    def _read_source_records(path: Path) -> list[dict[str, object]]:
        # Only an absent file denotes a new configuration. Never replace
        # unreadable source records with automatically enabled defaults.
        try:
            text = path.read_text(encoding="utf-8")
        except FileNotFoundError:
            if path.is_symlink():
                raise
            return []
        payload = json.loads(text, object_pairs_hook=source_config_object)
        if not isinstance(payload, list) or not all(isinstance(item, dict) for item in payload):
            raise ValueError(f"invalid source configuration in {path.name}")
        return payload

    def read_instances(self) -> tuple[SourceInstanceConfig, ...]:
        return tuple(SourceInstanceConfig.from_dict(item) for item in self._read_source_records(self._instances_path))

    def write_instances(self, instances: tuple[SourceInstanceConfig, ...]) -> None:
        self._write_json(self._instances_path, [item.to_dict() for item in instances])

    def read_draft_policies(self) -> tuple[ContractPolicyOverride, ...]:
        payload = self._read_json(self._draft_policies_path, [])
        return tuple(ContractPolicyOverride.from_dict(item) for item in payload if isinstance(item, dict))

    def write_draft_policies(self, policies: tuple[ContractPolicyOverride, ...]) -> None:
        self._write_json(self._draft_policies_path, [item.to_dict() for item in policies])

    def read_profiles(self) -> tuple[RuntimeProfile, ...]:
        return tuple(RuntimeProfile.from_dict(item) for item in self._read_source_records(self._profiles_path))

    @staticmethod
    def _read_published_file(path: Path) -> object:
        def unique_object(pairs: list[tuple[str, object]]) -> dict[str, object]:
            result = {}
            for key, value in pairs:
                if key in result:
                    raise ValueError("duplicate published configuration key")
                result[key] = value
            return result

        try:
            text = path.read_text(encoding="utf-8")
        except FileNotFoundError:
            if path.is_symlink():
                raise
            return _MISSING_PUBLISHED_FILE
        return json.loads(text, object_pairs_hook=unique_object)

    def read_active_published_profile(self) -> RuntimeProfile | None:
        """Read a published profile as-is. Absence of both files is a cold runtime."""
        state = self._read_published_file(self._state_path)
        profiles = self._read_published_file(self._profiles_path)
        if state is _MISSING_PUBLISHED_FILE and profiles is _MISSING_PUBLISHED_FILE:
            return None
        if not isinstance(state, dict) or not isinstance(profiles, list):
            raise ValueError("published runtime state or profiles are invalid")
        active_id = state.get("active_profile_id")
        if not isinstance(active_id, str) or not active_id.strip():
            raise ValueError("published runtime state has no active profile")

        by_id = {}
        for profile in profiles:
            profile_id = profile.get("profile_id") if isinstance(profile, dict) else None
            if not isinstance(profile_id, str) or not profile_id.strip() or profile_id in by_id:
                raise ValueError("published profile IDs must be nonempty and unique")
            by_id[profile_id] = profile
        if active_id not in by_id:
            raise ValueError("published active profile does not exist")

        active = by_id[active_id]
        instances = active.get("source_instances")
        if not isinstance(instances, list) or any(
            not isinstance(instance, dict)
            or any(
                not isinstance(instance.get(field), str) or not instance[field].strip()
                for field in ("instance_id", "package_id")
            )
            for instance in instances
        ):
            raise ValueError("published source instances are invalid")
        overrides = active.get("contract_policy_overrides", [])
        if not isinstance(overrides, list) or any(
            not isinstance(policy, dict)
            or not isinstance(policy.get("contract_name"), str)
            or not policy["contract_name"].strip()
            or not isinstance(policy.get("source_order"), list)
            or any(not isinstance(item, str) or not item.strip() for item in policy["source_order"])
            for policy in overrides
        ):
            raise ValueError("published contract policies are invalid")
        profile = RuntimeProfile.from_dict(active)
        ids = {item.instance_id for item in profile.source_instances}
        if len(ids) != len(profile.source_instances):
            raise ValueError("published source instance IDs must be unique")
        return profile

    def write_profiles(self, profiles: tuple[RuntimeProfile, ...]) -> None:
        self._write_json(self._profiles_path, [item.to_dict() for item in profiles])

    def read_state(self) -> RuntimeState:
        payload = self._read_json(self._state_path, {})
        if not isinstance(payload, dict):
            return RuntimeState(active_profile_id="", previous_profile_ids=())
        return RuntimeState.from_dict(payload)

    def write_state(self, state: RuntimeState) -> None:
        self._write_json(self._state_path, state.to_dict())

    def read_import_roots(self) -> tuple[str, ...]:
        payload = self._read_json(self._imports_path, [])
        return tuple(str(item) for item in payload if str(item) != "")

    def write_import_roots(self, import_roots: tuple[str, ...]) -> None:
        self._write_json(self._imports_path, list(import_roots))

    def package_install_root(self) -> Path:
        return self._root / "source_packages"

    def read_profile_transitions(self) -> tuple[dict[str, str], ...]:
        payload = self._read_json(self._profile_transitions_path, [])
        return tuple(
            {str(key): str(value) for key, value in item.items()}
            for item in payload
            if isinstance(item, dict)
        )

    def append_profile_transition(self, action: str, from_profile_id: str, to_profile_id: str) -> None:
        transitions = list(self.read_profile_transitions())
        transitions.append(
            {
                "action": action,
                "from_profile_id": from_profile_id,
                "to_profile_id": to_profile_id,
                "created_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            }
        )
        self._write_json(self._profile_transitions_path, transitions[-200:])

    def _build_default_instances(self, manifests: tuple[SourcePackageManifest, ...]) -> tuple[SourceInstanceConfig, ...]:
        return tuple(self._build_default_instance(index, manifest) for index, manifest in enumerate(manifests))

    def _build_default_instance(self, index: int, manifest: SourcePackageManifest) -> SourceInstanceConfig:
        return SourceInstanceConfig(
            instance_id=f"{manifest.package_id}-default",
            package_id=manifest.package_id,
            display_name=f"{manifest.display_name} 默认实例",
            enabled=True,
            priority=index + 1,
            timeout_seconds=None,
            config_values={field.name: field.default_value for field in manifest.config_schema},
            secret_values={field_name: "" for field_name in manifest.secret_fields},
            tags=("builtin",) if manifest.origin == "builtin" else (),
        )

    def _reconcile_instances(
        self,
        instances: tuple[SourceInstanceConfig, ...],
        manifests: tuple[SourcePackageManifest, ...],
    ) -> tuple[SourceInstanceConfig, ...]:
        manifests_by_id = {manifest.package_id: manifest for manifest in manifests}
        resolved = [self._reconcile_instance(instance, manifests_by_id[instance.package_id]) for instance in instances if instance.package_id in manifests_by_id]
        existing_packages = {instance.package_id for instance in resolved}
        for index, manifest in enumerate(manifests):
            if manifest.package_id not in existing_packages:
                resolved.append(self._build_default_instance(index, manifest))
        return tuple(sorted(resolved, key=lambda item: (item.priority, item.instance_id)))

    def _reconcile_instance(self, instance: SourceInstanceConfig, manifest: SourcePackageManifest) -> SourceInstanceConfig:
        config_values = {field.name: instance.config_values.get(field.name, field.default_value) for field in manifest.config_schema}
        secret_values = {field_name: instance.secret_values.get(field_name, "") for field_name in manifest.secret_fields}
        if instance.secret_values.get("api_key", "") != "":
            secret_values["api_key"] = instance.secret_values.get("api_key", "")
        if instance.package_id == "tushare" and "api_key" in secret_values and secret_values["api_key"] == "":
            secret_values["api_key"] = instance.secret_values.get("token", "")
        return replace(instance, config_values=config_values, secret_values=secret_values)

    def _build_default_profile(
        self,
        instances: tuple[SourceInstanceConfig, ...],
        policies: tuple[ContractPolicyOverride, ...],
    ) -> RuntimeProfile:
        timestamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        return RuntimeProfile(
            profile_id="profile-default",
            display_name="默认 Profile",
            version="v1",
            created_at=timestamp,
            published_at=timestamp,
            note="系统初始化生成的默认 profile。",
            source_instances=instances,
            contract_policy_overrides=policies,
        )

    def _resolve_profile_source_order(
        self,
        profile: RuntimeProfile,
        instances: tuple[SourceInstanceConfig, ...],
        default_policies: tuple[ContractPolicyOverride, ...],
    ) -> RuntimeProfile:
        if profile.profile_id == "profile-default":
            return replace(profile, source_instances=instances, contract_policy_overrides=default_policies)
        policies = self._resolve_policy_source_orders(profile.source_instances, profile.contract_policy_overrides)
        policies = self._merge_missing_default_policies(policies, default_policies)
        return replace(profile, contract_policy_overrides=policies)

    def _resolve_policy_source_orders(
        self,
        instances: tuple[SourceInstanceConfig, ...],
        policies: tuple[ContractPolicyOverride, ...],
    ) -> tuple[ContractPolicyOverride, ...]:
        resolved: dict[str, ContractPolicyOverride] = {}
        for policy in policies:
            contract_name = LEGACY_CONTRACT_ALIASES.get(policy.contract_name, policy.contract_name)
            if contract_name == "":
                continue
            contract_name = get_capability_config_root(contract_name)
            updated = replace(
                policy,
                contract_name=contract_name,
                source_order=self._resolve_source_order(contract_name, instances, policy.source_order),
            )
            if contract_name in resolved and policy.contract_name != contract_name:
                continue
            resolved[contract_name] = updated
        return tuple(sorted(resolved.values(), key=lambda item: item.contract_name))

    def _merge_missing_default_policies(
        self,
        policies: tuple[ContractPolicyOverride, ...],
        default_policies: tuple[ContractPolicyOverride, ...],
    ) -> tuple[ContractPolicyOverride, ...]:
        policy_by_name = {policy.contract_name: policy for policy in policies}
        for default_policy in default_policies:
            if default_policy.contract_name not in policy_by_name:
                policy_by_name[default_policy.contract_name] = default_policy
        return tuple(sorted(policy_by_name.values(), key=lambda item: item.contract_name))

    def _resolve_source_order(
        self,
        contract_name: str,
        instances: tuple[SourceInstanceConfig, ...],
        source_order: tuple[str, ...],
    ) -> tuple[str, ...]:
        instance_ids = {item.instance_id for item in instances}
        ordered: list[str] = []
        for source_id in source_order:
            source_id = self._normalize_source_id(contract_name, source_id)
            if source_id in instance_ids and source_id not in ordered:
                ordered.append(source_id)
                continue
            for instance in instances:
                if instance.package_id == source_id and instance.instance_id not in ordered:
                    ordered.append(instance.instance_id)
        return tuple(ordered)

    def _normalize_source_id(self, contract_name: str, source_id: str) -> str:
        return LEGACY_PACKAGE_ALIASES.get(source_id, source_id)

    def _read_json(self, path: Path, default: object):
        if not path.exists():
            return default
        try:
            return json.loads(path.read_text(encoding="utf-8"))
        except Exception:
            return default

    def _write_json(self, path: Path, payload: object) -> None:
        path.parent.mkdir(parents=True, exist_ok=True)
        temp_path = path.with_name(f".{path.name}.{os.getpid()}.{uuid4().hex}.tmp")
        try:
            temp_path.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
            temp_path.replace(path)
        finally:
            if temp_path.exists():
                temp_path.unlink()
