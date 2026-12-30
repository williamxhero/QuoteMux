from __future__ import annotations

import json
import math
import re
from collections.abc import Callable, Sequence
from concurrent.futures import ThreadPoolExecutor, as_completed
from copy import deepcopy
from dataclasses import dataclass
from datetime import UTC, date, datetime
from difflib import SequenceMatcher
from hashlib import sha256

import psycopg
from psycopg.rows import dict_row

from platform_models import (
    BoardCatalogItem,
    BoardMemberItem,
    ConceptAliasGroupItem,
    ConceptAliasGroupMemberItem,
    ConceptAliasResolveItem,
)
from quotemux.capabilities.inventory import package_orders
from quotemux.infra.db.client import execute_sql, query_dataframe
from quotemux.infra.db.config import (
    DB_CONNECT_TIMEOUT,
    DB_HOST,
    DB_NAME,
    DB_PASSWORD,
    DB_PORT,
    DB_USER,
)
from quotemux.settings import QuoteMuxSettings
from quotemux.source_packages.instance_context import use_source_instance
from quotemux.source_packages.registry import get_default_source_package_registry
from quotemux.stock_scope import scoped_stock_code, stock_in_scope
from quotemux.strict_read import StrictReadViolation, reject_in_strict_public_read

CONCEPT_CATEGORY = "concept"
CONCEPT_ALIAS_DERIVE_CAPABILITY = "concepts.aliases.derive"
EXHAUSTIVE_SNAPSHOT_BOARD_LIMIT = 80
CATALOG_NAME_CANDIDATE_THRESHOLD = 0.62
CONCEPT_MEMBER_FETCH_WORKERS = 8
MEMBER_VERIFY_PAIR_LIMIT = 80
CONCEPT_ID_PATTERN = re.compile(r"C[1-9][0-9]*")
CONCEPT_TYPE_ORDER = ("ths", "dc", "tdx", "kpl", "em")
FINANCIAL_REPORT_CONCEPT_NAME_PATTERN = re.compile(r"20[0-9]{2}.*(?:年报|一季报|中报|二季报|三季报|四季报|一季度|二季度|三季度|四季度).*(?:预增|预减|扭亏|续亏|续盈|首亏|略增|略减)")

CONCEPT_ALIAS_SCHEMA_SQL = (
    "create schema if not exists derived",
    """
    create table if not exists derived.concept_alias_groups (
        concept_id text primary key,
        canonical_name text not null,
        start_date text not null,
        end_date text not null,
        updated_at timestamp without time zone not null default now()
    )
    """,
    """
    create table if not exists derived.concept_alias_members (
        concept_id text not null references derived.concept_alias_groups(concept_id) on update cascade on delete cascade,
        provider text not null,
        provider_concept_type text not null,
        provider_concept_code text not null,
        provider_concept_name text not null,
        start_date text not null,
        end_date text not null,
        updated_at timestamp without time zone not null default now(),
        primary key (concept_id, provider, provider_concept_type, provider_concept_code)
    )
    """,
    "alter table derived.concept_alias_members add column if not exists provider_concept_type text",
    "alter table derived.concept_alias_members add column if not exists provider_concept_code text",
    "alter table derived.concept_alias_members add column if not exists provider_concept_name text",
    """
    do $$
    begin
        if exists (
            select 1 from information_schema.columns
            where table_schema = 'derived' and table_name = 'concept_alias_members' and column_name = 'board_type'
        ) then
            execute 'update derived.concept_alias_members set provider_concept_type = board_type where provider_concept_type is null';
        end if;
        if exists (
            select 1 from information_schema.columns
            where table_schema = 'derived' and table_name = 'concept_alias_members' and column_name = 'board_code'
        ) then
            execute 'update derived.concept_alias_members set provider_concept_code = board_code where provider_concept_code is null';
        end if;
        if exists (
            select 1 from information_schema.columns
            where table_schema = 'derived' and table_name = 'concept_alias_members' and column_name = 'board_name'
        ) then
            execute 'update derived.concept_alias_members set provider_concept_name = board_name where provider_concept_name is null';
        end if;
    end $$;
    """,
    "update derived.concept_alias_members set provider_concept_type = '' where provider_concept_type is null",
    "update derived.concept_alias_members set provider_concept_code = '' where provider_concept_code is null",
    "update derived.concept_alias_members set provider_concept_name = '' where provider_concept_name is null",
    "alter table derived.concept_alias_members alter column provider_concept_type set not null",
    "alter table derived.concept_alias_members alter column provider_concept_code set not null",
    "alter table derived.concept_alias_members alter column provider_concept_name set not null",
    "create unique index if not exists ux_concept_alias_members_provider_concept on derived.concept_alias_members (provider, provider_concept_type, provider_concept_code)",
    """
    create table if not exists derived.concept_alias_candidates (
        left_provider text not null,
        left_board_type text not null,
        left_board_code text not null,
        right_provider text not null,
        right_board_type text not null,
        right_board_code text not null,
        confidence double precision not null,
        status text not null,
        updated_at timestamp without time zone not null default now(),
        primary key (left_provider, left_board_type, left_board_code, right_provider, right_board_type, right_board_code)
    )
    """,
    """
    create table if not exists derived.concept_alias_registry (
        registry_key text primary key,
        registry_value text not null,
        updated_at timestamp without time zone not null default now()
    )
    """,
    """
    create table if not exists derived.concept_alias_registry_signatures (
        signature text primary key,
        concept_id text not null,
        updated_at timestamp without time zone not null default now()
    )
    """,
)

_ALIAS_SCHEMA_READY = False


@dataclass(frozen=True)
class ConceptBoardCatalog:
    provider: str
    board_type: str
    board_code: str
    url_id: str
    board_name: str
    category: str
    start_date: str
    end_date: str


@dataclass(frozen=True)
class ConceptBoardSnapshot:
    provider: str
    board_type: str
    board_code: str
    url_id: str
    board_name: str
    category: str
    member_stock_codes: frozenset[str]
    trade_date: str
    start_date: str
    end_date: str


@dataclass(frozen=True)
class ConceptAliasCandidate:
    left_provider: str
    left_board_type: str
    left_board_code: str
    right_provider: str
    right_board_type: str
    right_board_code: str
    confidence: float
    status: str


@dataclass(frozen=True)
class ConceptAliasAsset:
    groups: tuple[ConceptAliasGroupItem, ...]
    candidates: tuple[ConceptAliasCandidate, ...]


@dataclass(frozen=True)
class ConceptBoardAlias:
    concept_id: str
    canonical_name: str
    provider: str
    board_type: str
    board_code: str
    board_name: str


@dataclass
class ConceptIdRegistry:
    next_id: int
    signature_to_id: dict[str, str]


@dataclass(frozen=True)
class ManualConceptAliasDecision:
    provider: str
    board_type: str
    board_code: str
    concept_id: str
    canonical_name: str
    decision: str


FetchCatalog = Callable[[str, str, str, int, int], list[BoardCatalogItem]]
FetchMembers = Callable[[str, str], list[BoardMemberItem]]


@dataclass(frozen=True)
class ConceptProviderSource:
    provider: str
    board_type: str
    fetch_catalog: FetchCatalog
    fetch_members: FetchMembers


class QuoteMuxConcepts:
    def __init__(self, settings: QuoteMuxSettings | None = None) -> None:
        self._settings = settings or QuoteMuxSettings()

    def resolve_alias(self, provider: str, provider_concept_type: str, provider_concept_code: str, trade_date: str) -> ConceptAliasResolveItem:
        provider_text = provider.strip()
        concept_type_text = provider_concept_type.strip()
        concept_code_text = provider_concept_code.strip()
        if provider_text == "" or concept_code_text == "":
            return ConceptAliasResolveItem(concept_id="", canonical_name="", confidence=None)
        for group in self.list_alias_groups(trade_date):
            for member in group.members:
                if member.provider == provider_text and member.provider_concept_code == concept_code_text and (concept_type_text == "" or member.provider_concept_type == concept_type_text):
                    return ConceptAliasResolveItem(concept_id=group.concept_id, canonical_name=group.canonical_name, confidence=1.0)
        return ConceptAliasResolveItem(concept_id="", canonical_name="", confidence=None)

    def get_alias_group(self, concept_id: str, trade_date: str) -> ConceptAliasGroupItem:
        concept_id_text = concept_id.strip()
        if concept_id_text == "":
            return ConceptAliasGroupItem(concept_id="", canonical_name="")
        for group in self.list_alias_groups(trade_date):
            if group.concept_id == concept_id_text:
                return group
        return ConceptAliasGroupItem(concept_id="", canonical_name="")

    def list_alias_groups(self, trade_date: str) -> list[ConceptAliasGroupItem]:
        return _read_alias_groups(trade_date)

    def list_concept_aliases(self, concept_id: str, trade_date: str, source_order: tuple[str, ...]) -> tuple[ConceptBoardAlias, ...]:
        group = self.get_alias_group(concept_id, trade_date)
        if group.concept_id == "":
            return ()
        return tuple(
            ConceptBoardAlias(
                concept_id=group.concept_id,
                canonical_name=group.canonical_name,
                provider=member.provider,
                board_type=member.provider_concept_type,
                board_code=member.provider_concept_code,
                board_name=member.provider_concept_name,
            )
            for member in _sort_alias_members(group.members, source_order)
        )

    def build_alias_asset(self, trade_date: str) -> ConceptAliasAsset:
        actual_trade_date = _actual_trade_date(trade_date)
        sources = self._build_provider_sources(actual_trade_date)
        snapshots = _collect_snapshots(sources, actual_trade_date)
        return _dispatch_concept_alias_deriver(
            self._settings, actual_trade_date, snapshots, (), ConceptIdRegistry(1, {})
        )

    def refresh_alias_asset(self, trade_date: str) -> ConceptAliasAsset:
        actual_trade_date = _actual_trade_date(trade_date)
        sources = self._build_provider_sources(actual_trade_date)
        registry = _read_concept_id_registry()
        previous = deepcopy(registry)
        snapshots = _collect_snapshots(sources, actual_trade_date, require_complete=True)
        asset = _dispatch_concept_alias_deriver(
            self._settings, actual_trade_date, snapshots, (), registry
        )
        if not asset.groups:
            raise RuntimeError("refusing to replace concept aliases with an empty asset")
        _write_alias_asset(asset, registry, previous)
        return asset

    def _build_provider_sources(self, trade_date: str) -> tuple[ConceptProviderSource, ...]:
        reject_in_strict_public_read("concept_alias_asset")
        registry = get_default_source_package_registry()
        orders = package_orders(tuple(registry.list_packages()))
        catalogs = _selected_instances(self._settings, "concepts.catalog", orders)
        members = _selected_instances(self._settings, "concepts.members", orders)
        sources = []
        for provider in dict.fromkeys(item.package_id for item in catalogs):
            if not any(item.package_id == provider for item in members):
                continue
            try:
                manifest = registry.get_manifest(provider)
                for cap in ("concepts.catalog", "concepts.members"):
                    name = manifest.get_handler_name_for_capability(cap)
                    if name not in manifest.list_handler_names():
                        raise KeyError(name)
                    registry.get_handler(provider, name)
            except KeyError:
                continue
            for board_type in manifest.concept_alias_types or ("default",):
                sources.append(_alias_source(self._settings, manifest, board_type, trade_date, orders, catalogs, members))
        return tuple(sources)


def build_concept_alias_asset(
    sources: Sequence[ConceptProviderSource],
    trade_date: str,
    manual_decisions: Sequence[ManualConceptAliasDecision],
    *,
    settings: QuoteMuxSettings | None = None,
    registry: ConceptIdRegistry | None = None,
) -> ConceptAliasAsset:
    actual_trade_date = _actual_trade_date(trade_date)
    snapshots = _collect_snapshots(sources, actual_trade_date)
    return _dispatch_concept_alias_deriver(
        settings or QuoteMuxSettings(), actual_trade_date, snapshots, manual_decisions,
        registry or ConceptIdRegistry(next_id=1, signature_to_id={}),
    )


def _dispatch_concept_alias_deriver(
    settings: QuoteMuxSettings,
    trade_date: str,
    snapshots: Sequence[ConceptBoardSnapshot],
    manual_decisions: Sequence[ManualConceptAliasDecision],
    registry_state: ConceptIdRegistry,
) -> ConceptAliasAsset:
    reject_in_strict_public_read(CONCEPT_ALIAS_DERIVE_CAPABILITY)
    package_registry = get_default_source_package_registry()
    orders = package_orders(tuple(package_registry.list_packages()))
    selected = _selected_instances(settings, CONCEPT_ALIAS_DERIVE_CAPABILITY, orders)
    if not selected:
        raise RuntimeError(
            f"no enabled Package handler is configured for {CONCEPT_ALIAS_DERIVE_CAPABILITY}"
        )

    payload_snapshots = [
        {
            "provider": item.provider,
            "board_type": item.board_type,
            "board_code": item.board_code,
            "url_id": item.url_id,
            "board_name": item.board_name,
            "category": item.category,
            "member_stock_codes": sorted(item.member_stock_codes),
            "trade_date": item.trade_date,
            "start_date": item.start_date,
            "end_date": item.end_date,
        }
        for item in sorted(snapshots, key=_snapshot_key)
    ]
    payload_decisions = [
        {
            "provider": item.provider,
            "board_type": item.board_type,
            "board_code": item.board_code,
            "concept_id": item.concept_id,
            "canonical_name": item.canonical_name,
            "decision": item.decision,
        }
        for item in sorted(
            manual_decisions,
            key=lambda item: (
                item.provider, item.board_type, item.board_code, item.concept_id,
                item.canonical_name, item.decision,
            ),
        )
    ]
    history_by_id: dict[str, list[set[str]]] = {}
    for signature, prior_id in registry_state.signature_to_id.items():
        history = history_by_id.setdefault(prior_id, [])
        keys = set(signature.splitlines())
        if any(keys.isdisjoint(old) for old in history):
            raise ValueError(f"legacy alias identity {prior_id} has disjoint signatures requiring reconciliation")
        history.append(keys)
    prior_registry = {
        "next_id": registry_state.next_id,
        "signature_to_id": dict(registry_state.signature_to_id),
    }
    expected_receipt = _concept_alias_input_receipt(
        trade_date, payload_snapshots, payload_decisions, prior_registry
    )
    last_error: Exception | None = None
    for planned in selected:
        current = next(
            (
                item for item in _selected_instances(
                    settings, CONCEPT_ALIAS_DERIVE_CAPABILITY, orders
                )
                if item.instance_id == planned.instance_id
                and item.package_id == planned.package_id
            ),
            None,
        )
        if current is None:
            continue
        try:
            active_registry = get_default_source_package_registry()
            manifest = active_registry.get_manifest(current.package_id)
            if manifest != package_registry.get_manifest(current.package_id):
                continue
            handler_name = manifest.get_handler_name_for_capability(
                CONCEPT_ALIAS_DERIVE_CAPABILITY
            )
            if (
                manifest.capability_support_level(CONCEPT_ALIAS_DERIVE_CAPABILITY) != "derived"
                or handler_name not in manifest.list_handler_names()
            ):
                continue
            handler = active_registry.get_handler(current.package_id, handler_name)
            with use_source_instance(current):
                raw = handler(
                    trade_date,
                    deepcopy(payload_snapshots),
                    deepcopy(payload_decisions),
                    {
                        "next_id": prior_registry["next_id"],
                        "signature_to_id": dict(prior_registry["signature_to_id"]),
                    },
                )
            asset, updated_registry = _validate_derived_alias_asset(
                raw, prior_registry, snapshots, expected_receipt, manual_decisions
            )
            registry_state.next_id = updated_registry.next_id
            registry_state.signature_to_id = updated_registry.signature_to_id
            return asset
        except StrictReadViolation:
            raise
        except Exception as exc:  # noqa: BLE001 - Package handlers may raise implementation-specific errors.
            last_error = exc
    if last_error is not None:
        raise RuntimeError(
            f"all configured handlers failed for {CONCEPT_ALIAS_DERIVE_CAPABILITY}"
        ) from last_error
    raise RuntimeError(
        f"no current enabled handler is available for {CONCEPT_ALIAS_DERIVE_CAPABILITY}"
    )


def _validate_derived_alias_asset(
    raw: object,
    previous_registry: dict[str, object],
    snapshots: Sequence[ConceptBoardSnapshot],
    expected_receipt: dict[str, object],
    decisions: Sequence[ManualConceptAliasDecision],
) -> tuple[ConceptAliasAsset, ConceptIdRegistry]:
    if not isinstance(raw, dict) or set(raw) != {
        "groups", "candidates", "registry_state", "input_receipt"
    }:
        raise ValueError("derived concept alias handler returned an invalid envelope")
    groups_raw = raw["groups"]
    candidates_raw = raw["candidates"]
    registry_raw = raw["registry_state"]
    receipt = raw["input_receipt"]
    if (
        not isinstance(receipt, dict)
        or set(receipt) != {"snapshot_count", "sha256"}
        or type(receipt.get("snapshot_count")) is not int
        or not isinstance(receipt.get("sha256"), str)
        or not re.fullmatch(r"[0-9a-f]{64}", receipt["sha256"])
        or receipt != expected_receipt
    ):
        raise ValueError("derived concept alias handler input receipt does not match")
    if not isinstance(groups_raw, (list, tuple)):
        raise TypeError("derived concept alias handler returned invalid groups")
    if not isinstance(candidates_raw, (list, tuple)):
        raise TypeError("derived concept alias handler returned invalid candidates")
    if not isinstance(registry_raw, dict) or set(registry_raw) != {"next_id", "signature_to_id"}:
        raise ValueError("derived concept alias handler returned an invalid registry")
    next_id = registry_raw["next_id"]
    signature_to_id = registry_raw["signature_to_id"]
    prior_next = previous_registry.get("next_id")
    prior_signatures = previous_registry.get("signature_to_id")
    if (
        isinstance(next_id, bool) or not isinstance(next_id, int) or next_id < 1
        or isinstance(prior_next, bool) or not isinstance(prior_next, int)
        or next_id < prior_next
        or not isinstance(signature_to_id, dict)
        or not isinstance(prior_signatures, dict)
    ):
        raise ValueError("derived concept alias registry state is invalid")
    if any(
        not isinstance(signature, str) or not signature
        or not isinstance(concept_id, str) or not is_concept_id(concept_id)
        for signature, concept_id in signature_to_id.items()
    ):
        raise ValueError("derived concept alias registry entries are malformed")
    if any(signature_to_id.get(key) != value for key, value in prior_signatures.items()):
        raise ValueError("derived concept alias handler rewrote existing registry identities")
    if next_id <= max((_concept_id_number(value) for value in signature_to_id.values()), default=0):
        raise ValueError("derived concept alias registry next_id does not advance past assigned IDs")
    allowed = {_snapshot_key(item): item for item in snapshots if item.member_stock_codes}
    manual = {(d.provider, d.board_type, d.board_code): d for d in decisions}
    if len(manual) != len(decisions) or not manual.keys() <= allowed.keys():
        raise ValueError("invalid manual decision identity")
    confirmed = {key for key, d in manual.items() if d.decision == "confirmed"}
    rejected = {key for key, d in manual.items() if d.decision == "rejected"}
    if len(confirmed) + len(rejected) != len(manual):
        raise ValueError("invalid manual decision status")
    assignments = {}
    signatures = set(prior_signatures)

    groups: list[ConceptAliasGroupItem] = []
    seen_ids: set[str] = set()
    seen_members: set[tuple[str, str, str]] = set()
    for group in groups_raw:
        if not isinstance(group, dict) or set(group) != {
            "concept_id", "canonical_name", "start_date", "end_date", "members"
        }:
            raise ValueError("derived concept alias group is malformed")
        concept_id = group["concept_id"]
        canonical_name = group["canonical_name"]
        members_raw = group["members"]
        if (
            not isinstance(concept_id, str) or not is_concept_id(concept_id)
            or concept_id in seen_ids
            or not isinstance(canonical_name, str) or not canonical_name.strip()
            or not isinstance(group["start_date"], str)
            or not isinstance(group["end_date"], str)
            or not isinstance(members_raw, (list, tuple)) or not members_raw
        ):
            raise ValueError("derived concept alias group identity or range is invalid")
        _validate_alias_date_range(group["start_date"], group["end_date"])
        members: list[ConceptAliasGroupMemberItem] = []
        for member in members_raw:
            fields = {
                "provider", "provider_concept_type", "provider_concept_code",
                "provider_concept_name", "start_date", "end_date",
            }
            if not isinstance(member, dict) or set(member) != fields:
                raise ValueError("derived concept alias member is malformed")
            if any(not isinstance(member[field], str) for field in fields):
                raise ValueError("derived concept alias member fields must be strings")
            _validate_alias_date_range(member["start_date"], member["end_date"])
            key = (
                member["provider"], member["provider_concept_type"],
                member["provider_concept_code"],
            )
            if (
                not all(key) or key not in allowed or key in seen_members
                or not member["provider_concept_name"].strip()
            ):
                raise ValueError("derived concept alias member identity is invalid or repeated")
            snapshot = allowed[key]
            if (
                member["provider_concept_name"] != snapshot.board_name.strip()
                or member["start_date"] != (snapshot.start_date or group["start_date"])
                or member["end_date"] != snapshot.end_date
            ):
                raise ValueError("derived member changed snapshot metadata")
            if key in confirmed and (
                concept_id != manual[key].concept_id or canonical_name != manual[key].canonical_name.strip()
            ):
                raise ValueError("derived group conflicts with manual confirmation")
            if key in rejected and len(members_raw) != 1:
                raise ValueError("derived group conflicts with manual rejection")
            assignments[key] = concept_id
            seen_members.add(key)
            members.append(ConceptAliasGroupMemberItem(
                provider=key[0], provider_concept_type=key[1], provider_concept_code=key[2],
                provider_concept_name=member["provider_concept_name"],
                start_date=member["start_date"], end_date=member["end_date"],
            ))
        ends = [member.end_date for member in members]
        if not group["start_date"] or group["end_date"] != (max(ends) if all(ends) else ""):
            raise ValueError("inconsistent derived group dates")
        seen_ids.add(concept_id)
        normalized_group = ConceptAliasGroupItem(
            concept_id=concept_id, canonical_name=canonical_name,
            start_date=group["start_date"], end_date=group["end_date"], members=members,
        )
        signature = "\n".join(sorted(
            f"{member.provider}|{member.provider_concept_type}|{member.provider_concept_code}"
            for member in normalized_group.members
        ))
        if signature_to_id.get(signature) != concept_id:
            raise ValueError("derived concept alias registry signature does not match its group")
        if signature not in prior_signatures:
            history = [set(old.splitlines()) for old, old_id in prior_signatures.items() if old_id == concept_id]
            current_keys = set(signature.splitlines())
            if history and (
                any(old.isdisjoint(current_keys) for old in history)
                or not any(old <= current_keys or current_keys <= old for old in history)
            ):
                raise ValueError("unrelated alias group reuses a historical identity")
        signatures.add(signature)
        groups.append(normalized_group)

    if seen_members != allowed.keys() or signatures != signature_to_id.keys():
        raise ValueError("derived alias output has incomplete coverage or unrelated signatures")
    manual_ids = {manual[key].concept_id for key in confirmed}
    if any(assignments[key] in manual_ids for key in seen_members - confirmed):
        raise ValueError("automatic member assigned to a manual group")

    if not seen_ids.issubset(set(signature_to_id.values())):
        raise ValueError("derived concept alias group IDs are not present in the returned registry")
    candidates: list[ConceptAliasCandidate] = []
    candidate_keys: list[tuple[str, str, str, str, str, str]] = []
    for candidate in candidates_raw:
        fields = {
            "left_provider", "left_board_type", "left_board_code", "right_provider",
            "right_board_type", "right_board_code", "confidence", "status",
        }
        if not isinstance(candidate, dict) or set(candidate) != fields:
            raise ValueError("derived concept alias candidate is malformed")
        string_fields = fields - {"confidence"}
        if any(not isinstance(candidate[field], str) for field in string_fields):
            raise ValueError("derived concept alias candidate fields must be strings")
        confidence = candidate["confidence"]
        if (
            isinstance(confidence, bool) or not isinstance(confidence, (int, float))
            or not math.isfinite(confidence) or not 0 <= confidence <= 1
            or candidate["status"] not in {"confirmed", "review", "ignored", "rejected"}
        ):
            raise ValueError("derived concept alias candidate score or status is invalid")
        key = tuple(candidate[field] for field in (
            "left_provider", "left_board_type", "left_board_code",
            "right_provider", "right_board_type", "right_board_code",
        ))
        left = (key[0], key[1], key[2])
        right = (key[3], key[4], key[5])
        if (
            not all(key) or left not in allowed or right not in allowed or left >= right
            or left in confirmed or right in confirmed
            or (candidate["status"] == "rejected") != (left in rejected or right in rejected)
            or (candidate["status"] == "confirmed" and assignments[left] != assignments[right])
        ):
            raise ValueError("derived concept alias candidate identity is empty")
        candidate_keys.append(key)
        candidates.append(ConceptAliasCandidate(*key, float(confidence), candidate["status"]))
    rejected_pairs = {
        tuple(sorted((key, other))) for key in rejected for other in seen_members - confirmed if key != other
    }
    if rejected_pairs != {(key[:3], key[3:]) for key in candidate_keys if key[:3] in rejected or key[3:] in rejected}:
        raise ValueError("missing manual rejection evidence")
    if candidate_keys != sorted(set(candidate_keys)):
        raise ValueError("derived concept alias candidates are repeated or nondeterministic")
    return (
        ConceptAliasAsset(groups=tuple(groups), candidates=tuple(candidates)),
        ConceptIdRegistry(next_id=next_id, signature_to_id=dict(signature_to_id)),
    )


def _validate_alias_date_range(start_date: str, end_date: str) -> None:
    normalized = []
    for value in (start_date, end_date):
        if value == "":
            normalized.append("")
            continue
        date_text = _normalize_date_text(value)
        try:
            if value != date_text or not date_text:
                raise ValueError("expected YYYYMMDD")
            date.fromisoformat(date_text)
        except ValueError as exc:
            raise ValueError("derived concept alias date is invalid") from exc
        normalized.append(date_text)
    if normalized[0] and normalized[1] and normalized[1] < normalized[0]:
        raise ValueError("derived concept alias date range is reversed")


def _concept_alias_input_receipt(
    trade_date: str,
    snapshots: Sequence[dict[str, object]],
    manual_decisions: Sequence[dict[str, object]],
    registry_state: dict[str, object],
) -> dict[str, object]:
    payload = {
        "trade_date": trade_date,
        "snapshots": sorted(
            (dict(row, member_stock_codes=sorted(row["member_stock_codes"], key=repr)) for row in snapshots),
            key=lambda row: tuple(repr(row[k]) for k in ("provider", "board_type", "board_code")),
        ),
        "manual_decisions": sorted(
            manual_decisions,
            key=lambda row: tuple(repr(row[k]) for k in ("provider", "board_type", "board_code", "concept_id", "decision")),
        ),
        "registry_state": registry_state,
    }
    canonical = json.dumps(
        payload, ensure_ascii=False, allow_nan=False, sort_keys=True, separators=(",", ":")
    ).encode("utf-8")
    return {"snapshot_count": len(snapshots), "sha256": sha256(canonical).hexdigest()}


def _collect_snapshots(sources: Sequence[ConceptProviderSource], trade_date: str, *, require_complete: bool = False) -> tuple[ConceptBoardSnapshot, ...]:
    catalogs = _collect_catalogs(sources, trade_date)
    if catalogs == ():
        return ()
    if len({_snapshot_key(item) for item in catalogs}) != len(catalogs):
        raise ValueError("duplicate concept catalog identity")
    if require_complete and {(item.provider, item.board_type) for item in catalogs} != {
        (source.provider, source.board_type) for source in sources
    }:
        raise RuntimeError("incomplete provider catalog")
    catalog_keys = _candidate_catalog_keys(catalogs)
    if require_complete:
        existing = query_dataframe(
            "select provider, provider_concept_type, provider_concept_code from derived.concept_alias_members",
            (),
        )
        # Legacy assets included unsampled catalog entries. Verify them even outside the top pairs.
        catalog_keys.update(
            (row["provider"], row["provider_concept_type"], row["provider_concept_code"])
            for row in existing.to_dict("records")
        )
    snapshots_by_key = {
        _snapshot_key(item): ConceptBoardSnapshot(
            provider=item.provider,
            board_type=item.board_type,
            board_code=item.board_code,
            url_id=item.url_id,
            board_name=item.board_name,
            category=item.category,
            member_stock_codes=frozenset(),
            trade_date=trade_date,
            start_date=item.start_date,
            end_date=item.end_date,
        )
        for item in catalogs
    }
    candidate_catalogs = [item for item in catalogs if _snapshot_key(item) in catalog_keys]
    sources_by_key = {(source.provider, source.board_type): source for source in sources}
    with ThreadPoolExecutor(max_workers=CONCEPT_MEMBER_FETCH_WORKERS) as executor:
        future_map = {
            executor.submit(_build_snapshot, sources_by_key[(catalog.provider, catalog.board_type)], catalog, trade_date): catalog
            for catalog in candidate_catalogs
            if (catalog.provider, catalog.board_type) in sources_by_key
        }
        for future in as_completed(future_map):
            snapshot = future.result()
            if require_complete and snapshot is None:
                raise RuntimeError("empty member response for a selected concept")
            if snapshot is not None:
                snapshots_by_key[_snapshot_key(snapshot)] = snapshot
    return tuple(sorted(snapshots_by_key.values(), key=lambda item: (item.provider, item.board_type, item.board_code)))


def _collect_catalogs(sources: Sequence[ConceptProviderSource], trade_date: str) -> tuple[ConceptBoardCatalog, ...]:
    catalogs: list[ConceptBoardCatalog] = []
    for source in sources:
        catalog_items = source.fetch_catalog(CONCEPT_CATEGORY, "", "active", 10000, 0)
        for catalog in catalog_items:
            if catalog.category != CONCEPT_CATEGORY:
                continue
            if catalog.board_code == "":
                continue
            if _is_financial_report_concept_name(catalog.board_name):
                continue
            catalogs.append(
                ConceptBoardCatalog(
                    provider=source.provider,
                    board_type=source.board_type,
                    board_code=catalog.board_code,
                    url_id=catalog.url_id,
                    board_name=catalog.board_name,
                    category=catalog.category,
                    start_date=_concept_start_date(catalog.start_date),
                    end_date=_normalize_date_text(catalog.end_date),
                )
            )
    return tuple(sorted(catalogs, key=lambda item: (item.provider, item.board_type, item.board_code)))


def _candidate_catalog_keys(catalogs: Sequence[ConceptBoardCatalog]) -> set[tuple[str, str, str]]:
    keys = {_snapshot_key(item) for item in catalogs}
    if len(keys) <= EXHAUSTIVE_SNAPSHOT_BOARD_LIMIT:
        return keys
    pairs: list[tuple[float, str, str, ConceptBoardCatalog, ConceptBoardCatalog]] = []
    candidate_keys: set[tuple[str, str, str]] = set()
    for left_index, left in enumerate(catalogs):
        for right_index in range(left_index + 1, len(catalogs)):
            right = catalogs[right_index]
            if _snapshot_key(left) == _snapshot_key(right):
                continue
            score = _name_similarity(left.board_name, right.board_name)
            if score < CATALOG_NAME_CANDIDATE_THRESHOLD:
                continue
            pairs.append((score, left.board_name, right.board_name, left, right))
    pairs = sorted(pairs, key=lambda item: (-item[0], item[1], item[2]))[:MEMBER_VERIFY_PAIR_LIMIT]
    for _, _, _, left, right in pairs:
        candidate_keys.add(_snapshot_key(left))
        candidate_keys.add(_snapshot_key(right))
    return candidate_keys


def _build_snapshot(source: ConceptProviderSource, catalog: ConceptBoardCatalog, trade_date: str) -> ConceptBoardSnapshot | None:
    try:
        members = source.fetch_members(catalog.board_code, trade_date)
    except StrictReadViolation:
        raise
    except Exception as exc:
        raise RuntimeError(
            f"failed to collect members for {source.provider}/{catalog.board_type}/{catalog.board_code}"
        ) from exc
    member_codes = frozenset(
        code for item in members if item.board_code in {catalog.board_code, f"{catalog.board_type}:{catalog.board_code}"}
        and (code := _member_code(item))
    )
    if member_codes == frozenset():
        return None
    return ConceptBoardSnapshot(
        provider=source.provider,
        board_type=catalog.board_type,
        board_code=catalog.board_code,
        url_id=catalog.url_id,
        board_name=catalog.board_name,
        category=catalog.category,
        member_stock_codes=member_codes,
        trade_date=trade_date,
        start_date=catalog.start_date,
        end_date=catalog.end_date,
    )


def _name_similarity(left: str, right: str) -> float:
    left_name = _normalize_board_name(left)
    right_name = _normalize_board_name(right)
    if left_name == "" or right_name == "":
        return 0.0
    if left_name == right_name:
        return 1.0
    if left_name in right_name or right_name in left_name:
        return 0.86
    return SequenceMatcher(None, left_name, right_name).ratio()


def _normalize_board_name(value: str) -> str:
    upper_value = value.upper()
    normalized = re.sub(r"[\s·・（）()\[\]【】\-_/]+", "", upper_value)
    for suffix in ("概念", "板块", "行业"):
        normalized = normalized.removesuffix(suffix)
    return normalized


def _member_code(item: BoardMemberItem) -> str:
    market = getattr(item, "market", "")
    return scoped_stock_code(item.code, market) if stock_in_scope(item.code, market) else ""


def _snapshot_key(item: ConceptBoardCatalog | ConceptBoardSnapshot) -> tuple[str, str, str]:
    return item.provider, item.board_type, item.board_code


def _concept_id_number(concept_id: str) -> int:
    if CONCEPT_ID_PATTERN.fullmatch(concept_id):
        return int(concept_id[1:])
    return 0


def is_concept_id(value: str) -> bool:
    return CONCEPT_ID_PATTERN.fullmatch(value.strip()) is not None


def _sort_alias_members(members: Sequence[ConceptAliasGroupMemberItem], source_order: tuple[str, ...]) -> list[ConceptAliasGroupMemberItem]:
    package_rank = {source_id.split("-", 1)[0]: index for index, source_id in enumerate(source_order)}
    type_rank = {concept_type: index for index, concept_type in enumerate(CONCEPT_TYPE_ORDER)}
    return sorted(
        members,
        key=lambda member: (
            package_rank.get(member.provider, len(package_rank)),
            type_rank.get(member.board_type, len(type_rank)),
            member.provider,
            member.board_type,
            member.board_code,
        ),
    )


def _read_concept_id_registry() -> ConceptIdRegistry:
    if not _ensure_alias_schema():
        raise RuntimeError("alias schema unavailable")
    signature_frame = query_dataframe(
        """
        select signature, concept_id
        from derived.concept_alias_registry_signatures
        order by concept_id asc
        """,
        (),
    )
    signature_to_id: dict[str, str] = {}
    if not signature_frame.empty:
        for row in signature_frame.to_dict("records"):
            signature = str(row.get("signature", ""))
            concept_id = str(row.get("concept_id", ""))
            if signature != "" and re.fullmatch(r"C[1-9][0-9]*", concept_id):
                signature_to_id[signature] = concept_id
    registry_frame = query_dataframe(
        """
        select registry_value
        from derived.concept_alias_registry
        where registry_key = %s
        """,
        ("next_id",),
    )
    next_id_value: object = 1
    if not registry_frame.empty:
        next_id_text = str(registry_frame.iloc[0].to_dict().get("registry_value", "1"))
        try:
            next_id_value = int(next_id_text)
        except ValueError:
            next_id_value = 1
    next_id = _next_registry_id(next_id_value, signature_to_id)
    return ConceptIdRegistry(next_id=next_id, signature_to_id=signature_to_id)


def _next_registry_id(value: object, signature_to_id: dict[str, str]) -> int:
    assigned_numbers = [_concept_id_number(item) for item in signature_to_id.values()]
    minimum_next = max(assigned_numbers, default=0) + 1
    if isinstance(value, int) and value >= minimum_next:
        return value
    return minimum_next


def _concept_start_date(value: str) -> str:
    return _normalize_date_text(value)


def _is_financial_report_concept_name(board_name: str) -> bool:
    return FINANCIAL_REPORT_CONCEPT_NAME_PATTERN.search(board_name.strip()) is not None


def _read_alias_groups(trade_date: str) -> list[ConceptAliasGroupItem]:
    if not _ensure_alias_schema():
        return []
    groups_frame = query_dataframe(
        """
        select concept_id, canonical_name, start_date, end_date
        from derived.concept_alias_groups
        order by cast(substring(concept_id from 2) as integer) asc
        """,
        (),
    )
    if groups_frame.empty:
        return []
    members_frame = query_dataframe(
        """
        select concept_id, provider, provider_concept_type, provider_concept_code, provider_concept_name, start_date, end_date
        from derived.concept_alias_members
        order by concept_id asc, provider asc, provider_concept_type asc, provider_concept_code asc
        """,
        (),
    )
    members_by_id: dict[str, list[ConceptAliasGroupMemberItem]] = {}
    if not members_frame.empty:
        for row in members_frame.to_dict("records"):
            concept_id = str(row.get("concept_id", ""))
            members_by_id.setdefault(concept_id, []).append(
                ConceptAliasGroupMemberItem(
                    provider=str(row.get("provider", "")),
                    # Older materialized views exposed the same identities as
                    # board_type/board_code. Preserve that read compatibility
                    # while preferring the normalized column names.
                    provider_concept_type=str(row.get("provider_concept_type") or row.get("board_type", "")),
                    provider_concept_code=str(row.get("provider_concept_code") or row.get("board_code", "")),
                    provider_concept_name=str(row.get("provider_concept_name", "")),
                    start_date=str(row.get("start_date", "")),
                    end_date=str(row.get("end_date", "")),
                )
            )
    groups = [
        ConceptAliasGroupItem(
            concept_id=str(row.get("concept_id", "")),
            canonical_name=str(row.get("canonical_name", "")),
            start_date=str(row.get("start_date", "")),
            end_date=str(row.get("end_date", "")),
            members=members_by_id.get(str(row.get("concept_id", "")), []),
        )
        for row in groups_frame.to_dict("records")
    ]
    return _filter_alias_groups(groups, trade_date)


def _filter_alias_groups(groups: Sequence[ConceptAliasGroupItem], trade_date: str) -> list[ConceptAliasGroupItem]:
    actual_trade_date = _normalize_date_text(trade_date)
    if actual_trade_date == "":
        return list(groups)
    filtered_groups: list[ConceptAliasGroupItem] = []
    for group in groups:
        members = [member for member in group.members if _member_active_on(member, actual_trade_date)]
        if members == []:
            continue
        filtered_groups.append(group.model_copy(update={"members": members}))
    return filtered_groups


def _member_active_on(member: ConceptAliasGroupMemberItem, trade_date: str) -> bool:
    start_date = _normalize_date_text(member.start_date)
    end_date = _normalize_date_text(member.end_date)
    if start_date != "" and trade_date < start_date:
        return False
    return not (end_date != "" and trade_date > end_date)


def _write_alias_asset(asset: ConceptAliasAsset, registry: ConceptIdRegistry, previous: ConceptIdRegistry) -> None:
    if not _ensure_alias_schema():
        raise RuntimeError("alias schema unavailable")
    group_rows = [(item.concept_id, item.canonical_name, item.start_date, item.end_date) for item in asset.groups]
    member_rows = [
        (group.concept_id, member.provider, member.provider_concept_type, member.provider_concept_code, member.provider_concept_name, member.start_date, member.end_date)
        for group in asset.groups
        for member in group.members
    ]
    candidate_rows = [
        (
            item.left_provider,
            item.left_board_type,
            item.left_board_code,
            item.right_provider,
            item.right_board_type,
            item.right_board_code,
            item.confidence,
            item.status,
        )
        for item in asset.candidates
    ]
    signature_rows = [(signature, concept_id) for signature, concept_id in sorted(registry.signature_to_id.items(), key=lambda item: _concept_id_number(item[1]))]
    _write_alias_tables(group_rows, member_rows, candidate_rows, registry.next_id, signature_rows, previous)


def _ensure_alias_schema() -> bool:
    global _ALIAS_SCHEMA_READY
    if _ALIAS_SCHEMA_READY:
        return True
    for statement in CONCEPT_ALIAS_SCHEMA_SQL:
        if not execute_sql(statement, ()):
            return False
    _ALIAS_SCHEMA_READY = True
    return True


def _write_alias_tables(
    group_rows: list[tuple[str, str, str, str]],
    member_rows: list[tuple[str, str, str, str, str, str, str]],
    candidate_rows: list[tuple[str, str, str, str, str, str, float, str]],
    next_id: int,
    signature_rows: list[tuple[str, str]],
    previous: ConceptIdRegistry,
) -> None:
    connection = psycopg.connect(
        host=DB_HOST,
        port=DB_PORT,
        dbname=DB_NAME,
        user=DB_USER,
        password=DB_PASSWORD,
        connect_timeout=DB_CONNECT_TIMEOUT,
        row_factory=dict_row,
    )
    try:
        with connection.cursor() as cursor:
            cursor.execute("lock table derived.concept_alias_members, derived.concept_alias_registry, "
                           "derived.concept_alias_registry_signatures in share row exclusive mode")
            cursor.execute("select signature, concept_id from derived.concept_alias_registry_signatures")
            existing = {row["signature"]: row["concept_id"] for row in cursor.fetchall()}
            cursor.execute("select registry_value from derived.concept_alias_registry where registry_key = 'next_id'")
            state = cursor.fetchone()
            if existing != previous.signature_to_id or _next_registry_id(
                int(state["registry_value"]) if state else 1, existing
            ) != previous.next_id:
                raise RuntimeError("concept registry changed during refresh")
            cursor.execute("select provider, provider_concept_type, provider_concept_code "
                           "from derived.concept_alias_members")
            incoming = {row[1:4] for row in member_rows}
            if any(
                (row["provider"], row["provider_concept_type"], row["provider_concept_code"]) not in incoming
                for row in cursor.fetchall()
            ):
                raise RuntimeError("incomplete refresh would remove existing aliases")
            cursor.execute("delete from derived.concept_alias_members")
            cursor.execute("delete from derived.concept_alias_groups")
            cursor.execute("delete from derived.concept_alias_candidates")
            cursor.execute("delete from derived.concept_alias_registry")
            cursor.execute("delete from derived.concept_alias_registry_signatures")
            cursor.executemany(
                """
                insert into derived.concept_alias_groups (concept_id, canonical_name, start_date, end_date)
                values (%s, %s, %s, %s)
                """,
                group_rows,
            )
            cursor.executemany(
                """
                insert into derived.concept_alias_members (concept_id, provider, provider_concept_type, provider_concept_code, provider_concept_name, start_date, end_date)
                values (%s, %s, %s, %s, %s, %s, %s)
                """,
                member_rows,
            )
            cursor.executemany(
                """
                insert into derived.concept_alias_candidates (
                    left_provider, left_board_type, left_board_code,
                    right_provider, right_board_type, right_board_code,
                    confidence, status
                )
                values (%s, %s, %s, %s, %s, %s, %s, %s)
                """,
                candidate_rows,
            )
            cursor.execute(
                """
                insert into derived.concept_alias_registry (registry_key, registry_value)
                values (%s, %s)
                """,
                ("next_id", str(next_id)),
            )
            cursor.executemany(
                """
                insert into derived.concept_alias_registry_signatures (signature, concept_id)
                values (%s, %s)
                """,
                signature_rows,
            )
            _sync_concept_reference_tables(cursor, group_rows)
        connection.commit()
    except Exception:
        connection.rollback()
        raise
    finally:
        connection.close()


def _sync_concept_reference_tables(cursor, group_rows: list[tuple[str, str, str, str]]) -> None:
    if group_rows == []:
        return
    _ensure_ref_concept_table(cursor)
    _load_current_concept_groups(cursor, group_rows)
    _build_stale_concept_id_map(cursor)
    if _relation_exists(cursor, "fact", "concept_daily_1d"):
        _migrate_concept_fact_rows(cursor)
        _delete_stale_concept_fact_rows(cursor)
    if _relation_exists(cursor, "ref", "concept_stock_membership"):
        _migrate_concept_membership_rows(cursor)
        _delete_stale_concept_membership_rows(cursor)
    _sync_ref_concept_rows(cursor)


def _ensure_ref_concept_table(cursor) -> None:
    cursor.execute("create schema if not exists ref")
    cursor.execute(
        """
        create table if not exists ref.concept (
            concept_id text primary key,
            concept_type text not null,
            name text not null,
            market text not null,
            status text not null,
            updated_at timestamp without time zone not null default now()
        )
        """
    )


def _load_current_concept_groups(cursor, group_rows: list[tuple[str, str, str, str]]) -> None:
    cursor.execute(
        """
        create temporary table current_concept_groups (
            concept_id text primary key,
            canonical_name text not null,
            start_date text not null,
            end_date text not null
        ) on commit drop
        """
    )
    cursor.executemany(
        """
        insert into current_concept_groups (concept_id, canonical_name, start_date, end_date)
        values (%s, %s, %s, %s)
        """,
        group_rows,
    )


def _build_stale_concept_id_map(cursor) -> None:
    cursor.execute(
        """
        create temporary table unique_current_concept_names as
        select min(concept_id) as concept_id, canonical_name
        from current_concept_groups
        group by canonical_name
        having count(*) = 1
        """
    )
    cursor.execute(
        """
        create temporary table stale_concept_id_map as
        select old_ref.concept_id as old_concept_id,
               current_names.concept_id as new_concept_id
        from ref.concept old_ref
        join unique_current_concept_names current_names on current_names.canonical_name = old_ref.name
        left join current_concept_groups current_groups on current_groups.concept_id = old_ref.concept_id
        where current_groups.concept_id is null
          and old_ref.concept_id <> current_names.concept_id
          and old_ref.concept_id ~ '^C[1-9][0-9]*$'
        """
    )
    cursor.execute("create index on stale_concept_id_map (old_concept_id)")


def _migrate_concept_fact_rows(cursor) -> None:
    columns = _table_columns(cursor, "fact", "concept_daily_1d")
    if "concept_id" not in columns or "trade_date" not in columns:
        return
    value_columns = [column for column in columns if column != "concept_id"]
    insert_columns = ["concept_id", *value_columns]
    insert_sql = ", ".join(_quote_ident(column) for column in insert_columns)
    select_sql = ", ".join(["id_map.new_concept_id", *[f"fact_rows.{_quote_ident(column)}" for column in value_columns]])
    cursor.execute(
        f"""
        insert into fact.concept_daily_1d ({insert_sql})
        select {select_sql}
        from fact.concept_daily_1d fact_rows
        join stale_concept_id_map id_map on id_map.old_concept_id = fact_rows.concept_id
        on conflict (concept_id, trade_date) do nothing
        """
    )
    cursor.execute(
        """
        delete from fact.concept_daily_1d fact_rows
        using stale_concept_id_map id_map
        where fact_rows.concept_id = id_map.old_concept_id
        """
    )


def _delete_stale_concept_fact_rows(cursor) -> None:
    cursor.execute(
        """
        delete from fact.concept_daily_1d fact_rows
        where not exists (
            select 1
            from current_concept_groups current_groups
            where current_groups.concept_id = fact_rows.concept_id
        )
        """
    )


def _migrate_concept_membership_rows(cursor) -> None:
    columns = _table_columns(cursor, "ref", "concept_stock_membership")
    required_columns = {"concept_id", "stock_market", "stock_code", "valid_from"}
    if not required_columns.issubset(set(columns)):
        return
    value_columns = [column for column in columns if column != "concept_id"]
    insert_columns = ["concept_id", *value_columns]
    insert_sql = ", ".join(_quote_ident(column) for column in insert_columns)
    select_values = []
    for column in value_columns:
        if column == "updated_at":
            select_values.append("now()")
        else:
            select_values.append(f"membership_rows.{_quote_ident(column)}")
    select_sql = ", ".join(["id_map.new_concept_id", *select_values])
    cursor.execute(
        f"""
        insert into ref.concept_stock_membership ({insert_sql})
        select {select_sql}
        from ref.concept_stock_membership membership_rows
        join stale_concept_id_map id_map on id_map.old_concept_id = membership_rows.concept_id
        on conflict (concept_id, stock_market, stock_code, valid_from) do nothing
        """
    )
    cursor.execute(
        """
        delete from ref.concept_stock_membership membership_rows
        using stale_concept_id_map id_map
        where membership_rows.concept_id = id_map.old_concept_id
        """
    )


def _delete_stale_concept_membership_rows(cursor) -> None:
    cursor.execute(
        """
        delete from ref.concept_stock_membership membership_rows
        where not exists (
            select 1
            from current_concept_groups current_groups
            where current_groups.concept_id = membership_rows.concept_id
        )
        """
    )


def _sync_ref_concept_rows(cursor) -> None:
    cursor.execute(
        """
        delete from ref.concept concept_ref
        where not exists (
            select 1
            from current_concept_groups current_groups
            where current_groups.concept_id = concept_ref.concept_id
        )
          and concept_ref.concept_id ~ '^C[1-9][0-9]*$'
        """
    )
    cursor.execute(
        """
        insert into ref.concept (concept_id, concept_type, name, market, status, updated_at)
        select concept_id, 'concept', canonical_name, 'CN', 'active', now()
        from current_concept_groups
        on conflict (concept_id) do update set
            concept_type = excluded.concept_type,
            name = excluded.name,
            market = excluded.market,
            status = excluded.status,
            updated_at = now()
        """
    )


def _relation_exists(cursor, schema_name: str, table_name: str) -> bool:
    cursor.execute(
        """
        select exists (
            select 1
            from information_schema.tables
            where table_schema = %s and table_name = %s
        )
        """,
        (schema_name, table_name),
    )
    row = cursor.fetchone()
    return bool(row["exists"])


def _table_columns(cursor, schema_name: str, table_name: str) -> list[str]:
    cursor.execute(
        """
        select column_name
        from information_schema.columns
        where table_schema = %s and table_name = %s
        order by ordinal_position
        """,
        (schema_name, table_name),
    )
    return [str(row["column_name"]) for row in cursor.fetchall()]


def _quote_ident(value: str) -> str:
    return '"' + value.replace('"', '""') + '"'


def _selected_instances(settings, capability, orders):
    declared, _ = orders.get(capability, ((), ()))
    instances = settings.get_contract_source_instances(capability, declared)
    return tuple(
        item for item in instances
        if item.enabled is True and item.package_id in declared
        and sum(other.instance_id == item.instance_id for other in instances) == 1
    )


def _alias_source(settings, manifest, board_type, trade_date, orders, catalogs, members):
    provider = manifest.package_id
    typed = bool(manifest.concept_alias_types)

    def dispatch(capability, planned, args, kwargs, accepts):
        reject_in_strict_public_read(capability)
        expected = manifest.get_handler_name_for_capability(capability)
        failed = False
        completed = False
        for original in planned:
            if original.package_id != provider:
                continue
            selected = _selected_instances(settings, capability, orders)
            current = next((item for item in selected if item.instance_id == original.instance_id
                            and item.package_id == provider), None)
            if current is None:
                continue
            registry = get_default_source_package_registry()
            try:
                active = registry.get_manifest(provider)
                if (active.concept_alias_types != manifest.concept_alias_types
                        or active.get_handler_name_for_capability(capability) != expected):
                    continue
                handler = registry.get_handler(provider, expected)
                with use_source_instance(current):
                    rows = [row for row in handler(*args, **kwargs) if accepts(row)]
                completed = True
            except StrictReadViolation:
                raise
            except Exception:  # noqa: BLE001 - try the next configured provider instance
                failed = True
                continue
            if rows:
                return rows
        if failed and not completed:
            raise RuntimeError(f"all configured {provider} instances failed for {capability}")
        return []

    def catalog(category, market, status, limit, offset):
        return dispatch(
            "concepts.catalog", catalogs, (category, board_type if typed else market, status, limit, offset),
            {"alias_trade_date": trade_date} if typed else {},
            lambda row: row.category == category and row.board_code.strip()
            and (not typed or row.market == board_type) and (not status or row.status in ("", status)),
        )

    def fetch_members(board_code, request_date):
        return dispatch(
            "concepts.members", members, (board_code, request_date),
            {"alias_board_type": board_type} if typed else {},
            lambda row: row.board_code == board_code and _member_code(row),
        )

    return ConceptProviderSource(provider, board_type, catalog, fetch_members)


def _actual_trade_date(trade_date: str) -> str:
    text = _normalize_date_text(trade_date)
    if text != "":
        return text
    return datetime.now(UTC).astimezone().strftime("%Y%m%d")


def _normalize_date_text(value: str) -> str:
    text = value.strip().replace("-", "")
    if text == "":
        return ""
    if re.fullmatch(r"[0-9]{8}", text):
        return text
    return ""
