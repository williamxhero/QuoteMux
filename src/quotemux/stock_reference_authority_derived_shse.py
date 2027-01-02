"""Neutral, cursor-owned support for the finite derived SHSE source contract.

Provider replay and authenticated calendar/parent admission belong to the host.
No API in this module opens a connection or ends the host's transaction.
"""
from __future__ import annotations

import json
import re
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime, time, timedelta
from hashlib import sha256
from typing import Any
from zoneinfo import ZoneInfo

from psycopg.types.json import Jsonb
from psycopg.pq import TransactionStatus

from quotemux.stock_reference_authority import StockAuthorityInputError

FORMAT_VERSION = "markethub-stock-authority-bundle-derived-shse-v1"
PROVIDER = "derived_stock_reference"
CONTRACT_VERSION = "derived-shse-accepted-history-v1"
IDENTITY_SOURCE = "derived_stock_reference_catalog"
SCOPE = {"exchanges": ["SHSE"], "security_type": "A_SHARE", "lifecycle": ["L", "P", "D"]}
_OWNED = ("code", "delisted_date", "list_status", "listed_date", "listing_board", "market", "name")
_NORMAL = ("market", "code", "name", "industry", "listing_board", "listed_date", "delisted_date", "area", "list_status")
_OPTIONAL = ("industry", "area", "listing_board", "board_type")
_REFERENCE = ("market", "code", "name", "industry", "listing_board", "listed_date", "delisted_date", "area", "identity_status", "identity_source", "authority_provider", "authority_input_id", "authority_verified_at", "board_type")
_HEX = re.compile(r"^[0-9a-f]{64}$")


def _need(condition: object, reason: str) -> None:
    if not condition:
        raise StockAuthorityInputError(reason)


def _json(value: object) -> str:
    try:
        return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False)
    except (ValueError, TypeError) as exc:
        raise StockAuthorityInputError("derived evidence requires finite canonical JSON") from exc


def _hash(value: object) -> str:
    return sha256(_json(value).encode("utf-8")).hexdigest()


def _date(value: object) -> date:
    try:
        parsed = date.fromisoformat(value) if type(value) is str else value if type(value) is date else None
    except ValueError:
        parsed = None
    _need(parsed is not None and (type(value) is date or parsed.isoformat() == value), "invalid canonical date")
    return parsed


def _time(value: object) -> datetime:
    try:
        parsed = datetime.fromisoformat(value) if type(value) is str else None
    except ValueError:
        parsed = None
    _need(parsed is not None and parsed.tzinfo is not None and parsed.utcoffset() is not None
          and parsed.astimezone(UTC).isoformat() == value, "invalid canonical UTC source clock")
    return parsed


def _digest(value: object) -> None:
    _need(type(value) is str and _HEX.fullmatch(value), "invalid SHA-256 digest")


def _shape(value: object, fields: set[str], label: str) -> dict:
    _need(type(value) is dict and set(value) == fields, f"incomplete/unknown {label} keys")
    return value


def _document_sources(value: object, *, compact: bool = False) -> None:
    _need(type(value) is dict and len(value) == 2
          and all(type(key) is str and key.strip() for key in value),
          "exactly two named document sources required")
    locator = set() if compact else {"path"}
    fields = {"bytes", "pdf_metadata", "pdf_page_count", "retrieval_evidence",
              "retrieval_started_at_utc", "retrieval_finished_at_utc",
              "saved_transport_receipt", "sha256", "source_url"}
    hashes = []
    for descriptor in value.values():
        document = _shape(descriptor, fields | locator, "document source")
        transport = _shape(document["saved_transport_receipt"], {"bytes", "sha256"} | locator,
                           "document saved transport receipt")
        for record in (document, transport):
            _digest(record["sha256"])
            _need(type(record["bytes"]) is int and record["bytes"] > 0,
                  "invalid document byte count")
            if not compact:
                _need(type(record["path"]) is str and record["path"].strip(),
                      "invalid documentary path")
        _need(type(document["pdf_page_count"]) is int and document["pdf_page_count"] > 0,
              "invalid document page count")
        metadata = document["pdf_metadata"]
        _need(type(metadata) is dict
              and all(type(k) is str and k.strip() and type(v) is str for k, v in metadata.items()),
              "invalid document descriptive PDF metadata")
        _need(all(type(document[k]) is str and document[k].strip()
                  for k in ("retrieval_evidence", "source_url")),
              "invalid document descriptive metadata")
        clocks = []
        for field in ("retrieval_started_at_utc", "retrieval_finished_at_utc"):
            try:
                parsed = datetime.fromisoformat(document[field]) if type(document[field]) is str else None
            except ValueError:
                parsed = None
            _need(parsed is not None and parsed.tzinfo is not None and parsed.utcoffset() is not None,
                  "invalid aware original document retrieval clock")
            clocks.append(parsed)
        _need(clocks[0] <= clocks[1], "reversed original document retrieval interval")
        hashes.append(document["sha256"])
    _need(len(set(hashes)) == 2, "duplicate document source hashes")


def _no_approval(value: object) -> None:
    if isinstance(value, dict):
        _need(not any(k in {"accepted", "approved", "root_review_approved", "bounded_root_review", "root_review_scope"}
                      for k in value), "operational approval cannot authenticate derived source")
        for child in value.values():
            _no_approval(child)
    elif isinstance(value, list):
        for child in value:
            _no_approval(child)


@dataclass(frozen=True)
class DerivedShseStockAuthorityItem:
    _payload_json: str

    def to_payload(self) -> dict[str, object]:
        return json.loads(self._payload_json)

    def __getattr__(self, field: str) -> Any:
        if field in _NORMAL or field in {"owned_fields", "item_sha256"}:
            value = self.to_payload()[field]
            return tuple(value) if field == "owned_fields" else value
        raise AttributeError(field)


@dataclass(frozen=True)
class DerivedShseStockAuthorityInput:
    input_id: str
    content_sha256: str
    bundle_sha256: str
    fresh_through: date
    membership_fresh_through: date
    source_refreshed_at_utc: datetime
    items: tuple[DerivedShseStockAuthorityItem, ...]
    _payload_json: str

    @property
    def provider(self) -> str:
        return PROVIDER

    def to_payload(self) -> dict[str, object]:
        return json.loads(self._payload_json)


def _reference(ref: object, *, item: dict, field: str, children: dict, selected: bool = True) -> dict:
    common = {"child_key", "content_sha256", "field", "fresh_through", "input_id", "item_key", "item_sha256", "source_provider", "source_refreshed_at_utc", "value"}
    _need(type(ref) is dict and ref.get("child_key") in {"accepted_parent", "official_membership"}, "unknown field reference child")
    historical = ref["child_key"] == "accepted_parent"
    _shape(ref, common | ({"native_row_index", "native_row_sha256"} if historical else {"raw_row_reference", "row_source_refreshed_at_utc"}), "field reference")
    child = children[ref["child_key"]]
    _need(ref["field"] == field and ref["item_key"] == {"market": item["market"], "code": item["code"]}, "field reference/key mismatch")
    _need(type(ref["value"]) is str and (not selected or ref["value"] == item[field]), "selected value/reference mismatch")
    for ref_key, child_key in (("content_sha256", "content_sha256"), ("input_id", "input_id"), ("source_provider", "provider"), ("source_refreshed_at_utc", "source_refreshed_at_utc"), ("fresh_through", "fresh_through")):
        _need(ref[ref_key] == child[child_key], "inconsistent child provenance/hash/time")
    _digest(ref["item_sha256"])
    if historical:
        _need(type(ref["native_row_index"]) is int and ref["native_row_index"] >= 0, "invalid historical row index")
        _digest(ref["native_row_sha256"])
    else:
        raw = _shape(ref["raw_row_reference"], {"page_no", "partition_id", "raw_sha256", "row_index"}, "raw row reference")
        _need(type(raw["page_no"]) is int and raw["page_no"] > 0 and type(raw["row_index"]) is int and raw["row_index"] >= 0 and type(raw["partition_id"]) is str, "invalid raw row selector")
        _digest(raw["raw_sha256"])
        _need(_time(child["source_started_at_utc"]) <= _time(ref["row_source_refreshed_at_utc"]) <= _time(child["source_refreshed_at_utc"]), "row observation outside original capture")
    return ref


def load_derived_shse_stock_authority_input(payload: object, *, required_membership_fresh_through: date | str) -> DerivedShseStockAuthorityInput:
    """Parse neutral facts already selected/replayed by the explicit source package."""
    _need(isinstance(payload, Mapping), "derived source must be an object")
    body = json.loads(_json(dict(payload)))
    _shape(body, {"format_version", "provider", "contract_version", "scope", "selection_policy", "source_anchor_policy", "evidence_locator_policy", "source_refreshed_at", "fresh_through", "membership_fresh_through", "children", "items", "directory_date_inequalities", "content_sha256", "input_id", "bundle_sha256"}, "derived source")
    _need((body["format_version"], body["provider"], body["contract_version"]) == (FORMAT_VERSION, PROVIDER, CONTRACT_VERSION), "unsupported derived tuple")
    _need(body["scope"] == SCOPE and body["selection_policy"] == "official_membership_retained_accepted_historical_catalog_dates" and body["source_anchor_policy"] == "oldest_selected_owned_identity_observation" and body["evidence_locator_policy"] == "descriptive_only_hash_bound_inputs_and_host_authenticated_parent", "unsupported derived scope/policies")
    _no_approval(body)
    floor, membership, source = _date(body["fresh_through"]), _date(body["membership_fresh_through"]), _time(body["source_refreshed_at"])
    _need(floor <= membership and membership >= _date(required_membership_fresh_through), "stale membership for actual required completed day")
    children = _shape(body["children"], {"accepted_parent", "official_membership", "issuer_event_bridge"}, "source children")
    parent = _shape(children["accepted_parent"], {"candidate_count", "content_sha256", "contract_version", "evidence_kind", "format_version", "fresh_through", "input_id", "provider", "source_file", "source_refreshed_at_utc"}, "historical child")
    official = _shape(children["official_membership"], {"content_sha256", "contract_version", "evidence_kind", "file_sha256", "format_version", "fresh_through", "input_id", "input_id_kind", "provider", "source_file", "source_refreshed_at_utc", "source_started_at_utc"}, "official child")
    bridge = _shape(children["issuer_event_bridge"], {"claim_ids", "content_sha256", "document_sources", "evidence_kind", "file_sha256", "input_id", "provider", "source_file", "source_observation_kind"}, "bridge child")
    for child in children.values():
        for field in ("input_id", "content_sha256"):
            _digest(child[field])
        _need(type(child["source_file"]) is str and type(child["evidence_kind"]) is str, "invalid documentary descriptor")
    _need(parent["provider"] == "tushare" and parent["format_version"] is None and parent["contract_version"] is None and type(parent["candidate_count"]) is int and parent["candidate_count"] > 0, "invalid historical child tuple/count")
    _need(_date(parent["fresh_through"]) == floor and _time(parent["source_refreshed_at_utc"]) == source, "historical floor/source anchor mismatch")
    _need((official["format_version"], official["provider"], official["contract_version"]) == ("exchange-official-stock-authority-capture-v1", "exchange_official", "exchange-official-lifecycle-v1") and _date(official["fresh_through"]) == membership, "invalid membership child contract/floor")
    _need(source <= _time(official["source_started_at_utc"]) <= _time(official["source_refreshed_at_utc"]), "invalid source observation ordering")
    _need(official["input_id"] == _hash({"format_version": "derived-shse-official-child-v1", "content_sha256": official["content_sha256"]}), "invalid official child identifier")
    for child in (official, bridge):
        _digest(child["file_sha256"])
    _need(type(bridge["claim_ids"]) is list and bool(bridge["claim_ids"]) and all(type(v) is str for v in bridge["claim_ids"]) and type(bridge["document_sources"]) is dict, "invalid bridge references")
    _document_sources(bridge["document_sources"])
    items = body["items"]
    _need(type(items) is list and bool(items), "empty derived contribution")
    keys, anchors = [], []
    for item in items:
        base = set(_NORMAL) | {"episode_resolution", "field_sources", "item_sha256", "original_observations", "owned_fields"}
        _need(type(item) is dict and set(item) in (base, base | {"event_bridge_reference"}), "incomplete/unknown derived item keys")
        _need(all(type(item[f]) is str for f in _NORMAL) and item["market"] == "SHSE" and re.fullmatch(r"[0-9]{6}", item["code"]) and item["name"].strip() and item["list_status"] in {"L", "P", "D"}, "invalid SHSE identity")
        _need(item["industry"] == item["area"] == "" and item["listing_board"] and item["owned_fields"] == list(_OWNED), "invalid neutral field ownership")
        listed = _date(item["listed_date"])
        _need((_date(item["delisted_date"]) >= listed) if item["list_status"] == "D" else item["delisted_date"] == "", "invalid lifecycle interval")
        _need(type(item["episode_resolution"]) is str and bool(item["episode_resolution"]), "missing episode policy result")
        observations = _shape(item["original_observations"], {"accepted_parent_delisted_date", "accepted_parent_listed_date", "official_DELIST_DATE_native", "official_LIST_DATE_native", "official_delisted_date_normalized", "official_listed_date_normalized"}, "original observations")
        _need(all(type(v) is str for v in observations.values()) and observations["accepted_parent_listed_date"] == item["listed_date"] and observations["accepted_parent_delisted_date"] == item["delisted_date"], "historical value/original observation mismatch")
        sources = _shape(item["field_sources"], set(_OWNED), "selected field sources")
        clocks = []
        for field, refs in sources.items():
            _need(type(refs) is list and bool(refs), "missing selected field references")
            for ref in refs:
                _reference(ref, item=item, field=field, children=children)
                clocks.append(_time(ref.get("row_source_refreshed_at_utc", ref["source_refreshed_at_utc"])))
        _need(min(clocks) == source, "overstated mixed-row source anchor")
        anchors.append(min(clocks))
        if "event_bridge_reference" in item:
            event = _shape(item["event_bridge_reference"], {"child_key", "claim_ids", "content_sha256", "file_sha256", "input_id"}, "event bridge reference")
            _need(event["child_key"] == "issuer_event_bridge" and all(event[f] == bridge[f] for f in ("claim_ids", "content_sha256", "file_sha256", "input_id")), "event reference/child mismatch")
        _need(item["item_sha256"] == _hash({k: v for k, v in item.items() if k != "item_sha256"}), "derived item hash mismatch")
        keys.append((item["market"], item["code"]))
    _need(keys == sorted(set(keys)) and min(anchors) == source, "duplicate/unordered identities or source anchor mismatch")
    _need(type(body["directory_date_inequalities"]) is list, "missing inequality ledger")
    by_key = {(item["market"], item["code"]): item for item in items}
    for entry in body["directory_date_inequalities"]:
        _shape(entry, {"code", "directory_minus_parent_calendar_days", "legal_event_contradiction_qualified", "market", "official_native_value", "official_normalized_value", "official_raw_field", "retained_accepted_catalog_value", "source_refs"}, "inequality ledger entry")
        key = entry["market"], entry["code"]
        _need(key in by_key and type(entry["directory_minus_parent_calendar_days"]) is int and entry["legal_event_contradiction_qualified"] is False and entry["official_raw_field"] == "DELIST_DATE" and type(entry["source_refs"]) is list and len(entry["source_refs"]) == 2, "invalid inequality ledger binding")
        _need((_date(entry["official_normalized_value"]) - _date(entry["retained_accepted_catalog_value"])).days == entry["directory_minus_parent_calendar_days"] != 0 and by_key[key]["delisted_date"] == entry["retained_accepted_catalog_value"], "inequality value mismatch")
        for ref in entry["source_refs"]:
            _reference(ref, item=by_key[key], field="delisted_date", children=children, selected=False)
        _need(entry["source_refs"][0]["value"] == entry["official_normalized_value"] and entry["source_refs"][1]["value"] == entry["retained_accepted_catalog_value"], "inequality source value mismatch")
    raw_body = {k: v for k, v in body.items() if k not in {"content_sha256", "input_id", "bundle_sha256"}}
    _need(body["content_sha256"] == _hash(raw_body) and body["input_id"] == _hash({"format_version": FORMAT_VERSION, "content_sha256": body["content_sha256"]}) and body["bundle_sha256"] == _hash({k: v for k, v in body.items() if k != "bundle_sha256"}), "derived source canonical hash mismatch")
    return DerivedShseStockAuthorityInput(body["input_id"], body["content_sha256"], body["bundle_sha256"], floor, membership, source, tuple(DerivedShseStockAuthorityItem(_json(i)) for i in items), _json(body))


prepare_derived_shse_stock_authority_input = load_derived_shse_stock_authority_input


def _stock(row: Mapping[str, object]) -> dict:
    result = {}
    for field in _REFERENCE:
        value = row.get(field)
        if isinstance(value, datetime):
            value = value.astimezone(UTC).isoformat()
        elif isinstance(value, date):
            value = value.isoformat()
        result[field] = value
    return result


@dataclass(frozen=True)
class DerivedShseStockReferencePlan:
    normalized_output_sha256: str
    _payload_json: str
    _counts_json: str

    def to_payload(self) -> dict:
        return json.loads(self._payload_json)

    @property
    def counts(self) -> dict[str, int]:
        return json.loads(self._counts_json)

    @property
    def rows(self) -> tuple[dict, ...]:
        return tuple(self.to_payload()["rows"])

    @property
    def field_actions(self) -> tuple[dict, ...]:
        return tuple(self.to_payload()["field_actions"])


def plan_derived_shse_stock_authority_input(authority_input: DerivedShseStockAuthorityInput,
        existing_rows: Sequence[Mapping[str, object]], *, field_sources: Mapping[tuple[str, str, str], Mapping[str, object]]) -> DerivedShseStockReferencePlan:
    """Plan only selected facts; preserve unowned values and absent provisional rows."""
    value = load_derived_shse_stock_authority_input(authority_input.to_payload(), required_membership_fresh_through=authority_input.membership_fresh_through)
    existing = [_stock(row) for row in existing_rows]
    _need(all(row["market"] == "SHSE" and row["identity_status"] in {"provisional", "authoritative"} for row in existing), "current row outside exact SHSE scope")
    before = {(row["market"], row["code"]): row for row in existing}
    _need(len(before) == len(existing), "duplicate current identities")
    incoming = {(i.market, i.code): i.to_payload() for i in value.items}
    missing = [key for key, row in before.items() if key not in incoming and row["identity_status"] == "authoritative"]
    _need(not missing, "missing authoritative SHSE identities")
    counts = {"candidate_count": len(incoming), "existing_count": len(before), "inserted_count": sum(k not in before for k in incoming), "promoted_count": sum(k in before and before[k]["identity_status"] == "provisional" for k in incoming), "renamed_count": sum(k in before and before[k]["identity_status"] == "authoritative" and before[k]["name"] != item["name"] for k, item in incoming.items()), "missing_count": 0, "provisional_count": sum(k not in incoming and row["identity_status"] == "provisional" for k, row in before.items()), "conflict_count": 0}
    output, actions = dict(before), []
    for key, item in incoming.items():
        old = before.get(key)
        prior_status = field_sources.get((*key, "list_status"), {}).get("value")
        prior_end = field_sources.get((*key, "delisted_date"), {}).get("value")
        termination = (old["delisted_date"] or prior_end) if old else prior_end
        if old and old["identity_status"] == "authoritative" and (termination or prior_status == "D"):
            _need(item["list_status"] == "D" and (not termination or item["delisted_date"] == termination), "known termination mutation or D resurrection")
        row = dict(old) if old else {f: None if f in {"listed_date", "delisted_date", "authority_provider", "authority_input_id", "authority_verified_at"} else "" for f in _REFERENCE}
        for field in ("market", "code", "name", "listed_date", "delisted_date", "listing_board"):
            row[field] = item[field] or None if field in {"listed_date", "delisted_date"} else item[field]
        row.update(identity_status="authoritative", identity_source=IDENTITY_SOURCE, authority_provider=PROVIDER, authority_input_id=value.input_id, authority_verified_at=value.source_refreshed_at_utc.isoformat(), board_type=item["listing_board"])
        for field in _OPTIONAL:
            source_field = "listing_board" if field == "board_type" else field
            prior = dict(field_sources.get((*key, field), {"kind": "unknown"}))
            if prior.get("kind") != "unknown":
                _need(prior.get("value") == (old[field] if old else None) and prior.get("field") == source_field, "current field lineage/value mismatch")
            after = prior if field in {"industry", "area"} else item["field_sources"][source_field][0]
            actions.append({"market": key[0], "code": key[1], "field": field, "before": old[field] if old else None, "after": row[field], "action": "preserved" if field in {"industry", "area"} else "updated_from_official_child", "before_source_reference": prior, "source_reference": after})
        output[key] = row
    payload = {"format_version": "derived-shse-effective-output-offline-v1", "scope": SCOPE, "proposed_input_id": value.input_id, "rows": [output[k] for k in sorted(output)], "field_actions": actions, "offline_candidate_only": True}
    return DerivedShseStockReferencePlan(_hash(payload), _json(payload), _json(counts))


def _cursor(cursor: Any, *, write: bool = False) -> None:
    connection = getattr(cursor, "connection", None)
    _need(connection is not None and connection.autocommit is False
          and connection.info.transaction_status == TransactionStatus.INTRANS,
          "derived authority requires host-owned active transaction with autocommit=False")
    from quotemux.stock_reference_authority_derived_shse_schema import assert_derived_shse_stock_reference_authority_schema
    assert_derived_shse_stock_reference_authority_schema(cursor)
    if write:
        cursor.execute("""select exists (select 1 from pg_locks where locktype='advisory'
            and pid=pg_backend_pid() and mode='ExclusiveLock' and granted and objsubid=1
            and classid=((hashtext('markethub:stock-fact-publication')::bigint >> 32) & 4294967295)::oid
            and objid=(hashtext('markethub:stock-fact-publication')::bigint & 4294967295)::oid) as held""")
        _need(cursor.fetchone()["held"] is True, "host publication lock required before admission reads/writes")


def _normalized(row: Mapping[str, object]) -> dict:
    return {field: (row[field].isoformat() if isinstance(row[field], date) else row[field] or "") for field in _NORMAL}


def _authenticate_historical_parent(cursor: Any, authority_input: DerivedShseStockAuthorityInput) -> dict:
    descriptor = authority_input.to_payload()["children"]["accepted_parent"]
    cursor.execute("""select input_id,provider,content_sha256,request_status,source_refreshed_at,
        fresh_through,candidate_count,format_version,scope,contract_version,details
        from audit.stock_authority_input where input_id=%s""", (descriptor["input_id"],))
    row = cursor.fetchone()
    _need(row is not None, "actual historical parent missing")
    _need(row["provider"] == "tushare" and row["request_status"] == "accepted"
          and all(row[key] is None for key in ("format_version", "scope", "contract_version", "details"))
          and row["content_sha256"] == descriptor["content_sha256"]
          and row["candidate_count"] == descriptor["candidate_count"]
          and row["source_refreshed_at"] == _time(descriptor["source_refreshed_at_utc"])
          and row["fresh_through"] == _date(descriptor["fresh_through"]), "actual historical parent metadata mismatch")
    cursor.execute("select " + ",".join(_NORMAL) + ",owned_fields,details from audit.stock_authority_input_item where input_id=%s order by code", (descriptor["input_id"],))
    records = cursor.fetchall()
    _need(all(r["owned_fields"] is None and r["details"] is None for r in records), "historical item version mismatch")
    normalized = [_normalized(r) for r in records]
    _need(len(normalized) == descriptor["candidate_count"] and _hash(normalized) == descriptor["content_sha256"], "actual historical normalized content/count mismatch")
    _need(_hash({"provider": "tushare", "content_sha256": descriptor["content_sha256"], "fresh_through": descriptor["fresh_through"], "source_refreshed_at_utc": descriptor["source_refreshed_at_utc"]}) == descriptor["input_id"], "actual historical input identity mismatch")
    actual = {(r["market"], r["code"]): r for r in normalized}
    for item in authority_input.items:
        payload = item.to_payload()
        historical = actual.get((item.market, item.code))
        _need(historical is not None and historical["list_status"] == item.list_status, "actual historical lifecycle/item missing")
        for references in payload["field_sources"].values():
            for ref in references:
                if ref["child_key"] == "accepted_parent":
                    _need(ref["item_sha256"] == _hash(historical) and historical[ref["field"]] == ref["value"], "actual historical item/value/hash mismatch")
    return actual


def _verify_frozen(cursor: Any, value: DerivedShseStockAuthorityInput, *, required: bool) -> bool:
    cursor.execute("""select provider,content_sha256,request_status,source_refreshed_at,fresh_through,
        candidate_count,format_version,scope,contract_version,details from audit.stock_authority_input where input_id=%s""", (value.input_id,))
    row = cursor.fetchone()
    if row is None:
        _need(not required, "derived input is not frozen")
        return False
    expected = {"provider": PROVIDER, "content_sha256": value.content_sha256, "request_status": "accepted", "source_refreshed_at": value.source_refreshed_at_utc, "fresh_through": value.fresh_through, "candidate_count": len(value.items), "format_version": FORMAT_VERSION, "scope": SCOPE, "contract_version": CONTRACT_VERSION, "details": value.to_payload()}
    _need(dict(row) == expected, "frozen derived metadata/identity collision")
    cursor.execute("select " + ",".join(_NORMAL) + ",owned_fields,details from audit.stock_authority_input_item where input_id=%s order by market,code", (value.input_id,))
    records = cursor.fetchall()
    _need(len(records) == len(value.items), "frozen derived item count mismatch")
    for record, item in zip(records, value.items, strict=True):
        _need(_normalized(record) == {k: item.to_payload()[k] for k in _NORMAL}
              and record["owned_fields"] == list(_OWNED) and record["details"] == item.to_payload(), "frozen derived item/ownership mismatch")
    parent_id = value.to_payload()["children"]["accepted_parent"]["input_id"]
    cursor.execute("select parent_input_id from audit.stock_authority_derived_parent where input_id=%s", (value.input_id,))
    _need(cursor.fetchone() == {"parent_input_id": parent_id}, "frozen actual historical parent FK mismatch")
    cursor.execute("select market,code,parent_input_id,parent_market,parent_code from audit.stock_authority_derived_item_parent where input_id=%s order by market,code", (value.input_id,))
    _need(cursor.fetchall() == [{"market": i.market, "code": i.code, "parent_input_id": parent_id, "parent_market": i.market, "parent_code": i.code} for i in value.items], "frozen actual historical item FK mismatch")
    return True


def _load_current(cursor: Any, value: DerivedShseStockAuthorityInput) -> tuple[list[dict], dict]:
    cursor.execute("select " + ",".join(_REFERENCE) + " from ref.stock where market='SHSE' order by market,code")
    rows = [_stock(row) for row in cursor.fetchall()]
    ids = sorted({row["authority_input_id"] for row in rows if row["authority_input_id"]})
    sources: dict = {}
    if not ids:
        return rows, sources
    cursor.execute("""select i.*, p.provider, p.format_version, p.contract_version, p.scope, p.request_status,
        p.source_refreshed_at as parent_source_refreshed_at
        from audit.stock_authority_input_item i join audit.stock_authority_input p using(input_id)
        where i.input_id=any(%s)""", (ids,))
    items = {(i["input_id"], i["market"], i["code"]): i for i in cursor.fetchall()}
    cursor.execute("""select input_id,details,audit_content_sha256,normalized_output_sha256
        from audit.stock_reference_reconciliation where input_id=any(%s) order by committed_at desc,run_key desc""", (ids,))
    histories: dict = {}
    for history in cursor.fetchall():
        details = history["details"]
        if isinstance(details, dict):
            _need(_hash(details) == history["audit_content_sha256"], "current immutable reconciliation hash mismatch")
            histories.setdefault(history["input_id"], []).append(details)
    new_items = {(i.market, i.code): i.to_payload() for i in value.items}
    parent_id = value.to_payload()["children"]["accepted_parent"]["input_id"]
    for stock in rows:
        if stock["identity_status"] != "authoritative":
            continue
        key = stock["market"], stock["code"]
        item = items.get((stock["authority_input_id"], *key))
        _need(item is not None and item["request_status"] == "accepted" and item["provider"] == stock["authority_provider"], "current authoritative binding missing/substituted")
        expected_source = {"tushare": "tushare_catalog", "exchange_official": "exchange_official_catalog", PROVIDER: IDENTITY_SOURCE}.get(item["provider"])
        _need(stock["identity_source"] == expected_source and ((item["provider"] == "tushare" and item["format_version"] is None) or (item["provider"] == "exchange_official" and item["format_version"] == "markethub-stock-authority-bundle-v2" and item["contract_version"] == "exchange-official-lifecycle-v1") or (item["provider"] == PROVIDER and item["format_version"] == FORMAT_VERSION and item["contract_version"] == CONTRACT_VERSION)), "unsupported current authoritative tuple")
        normalized = _normalized(item)
        _need(stock["name"] == normalized["name"] and stock["listed_date"] == (normalized["listed_date"] or None)
              and stock["delisted_date"] == (normalized["delisted_date"] or None)
              and stock["authority_verified_at"] == item["parent_source_refreshed_at"].astimezone(UTC).isoformat(),
              "current authoritative identity/value/clock binding drift")
        for field in ("list_status", "delisted_date"):
            sources[(*key, field)] = {"field": field, "value": normalized[field], "kind": "authority_item", "input_id": item["input_id"], "provider": item["provider"], "market": key[0], "code": key[1]}
        for field in _OPTIONAL:
            source_field = "listing_board" if field == "board_type" else field
            owned = item["format_version"] is None or source_field in (item["owned_fields"] or [])
            if owned and normalized[source_field] == stock[field]:
                if item["input_id"] == parent_id and key in new_items:
                    ref = dict(new_items[key]["field_sources"]["listed_date"][0])
                    ref.update(field=source_field, value=stock[field])
                elif item["provider"] == PROVIDER:
                    ref = item["details"]["field_sources"][source_field][0]
                else:
                    ref = {"kind": "authority_item", "input_id": item["input_id"], "provider": item["provider"], "market": key[0], "code": key[1], "field": source_field, "value": stock[field]}
                sources[(*key, field)] = ref
            else:
                for history in histories.get(item["input_id"], []):
                    found = next((a for a in history.get("field_actions", []) if a.get("market") == key[0] and a.get("code") == key[1] and a.get("field") == field and a.get("after") == stock[field]), None)
                    if found is not None:
                        _need(type(found.get("source_reference")) is dict, "current preserved lineage missing")
                        sources[(*key, field)] = found["source_reference"]
                        break
    return rows, sources


def freeze_derived_shse_stock_authority_input(cursor: Any, authority_input: DerivedShseStockAuthorityInput, *, required_membership_fresh_through: date | str) -> DerivedShseStockAuthorityInput:
    _cursor(cursor, write=True)
    value = load_derived_shse_stock_authority_input(authority_input.to_payload(), required_membership_fresh_through=required_membership_fresh_through)
    _authenticate_historical_parent(cursor, value)
    rows, sources = _load_current(cursor, value)
    plan_derived_shse_stock_authority_input(value, rows, field_sources=sources)
    if _verify_frozen(cursor, value, required=False):
        return value
    counts = {s: sum(i.list_status == s for i in value.items) for s in ("L", "P", "D")}
    cursor.execute("""insert into audit.stock_authority_input(input_id,provider,source_refreshed_at,fresh_through,content_sha256,request_status,shard_counts,candidate_count,format_version,scope,contract_version,details)
        values(%s,%s,%s,%s,%s,'accepted',%s,%s,%s,%s,%s,%s)""", (value.input_id,PROVIDER,value.source_refreshed_at_utc,value.fresh_through,value.content_sha256,Jsonb(counts),len(value.items),FORMAT_VERSION,Jsonb(SCOPE),CONTRACT_VERSION,Jsonb(value.to_payload())))
    parent_id = value.to_payload()["children"]["accepted_parent"]["input_id"]
    cursor.execute("insert into audit.stock_authority_derived_parent(input_id,parent_input_id) values(%s,%s)", (value.input_id,parent_id))
    cursor.executemany("""insert into audit.stock_authority_input_item(input_id,market,code,name,industry,listing_board,listed_date,delisted_date,area,list_status,owned_fields,details)
        values(%s,%s,%s,%s,%s,%s,nullif(%s,'')::date,nullif(%s,'')::date,%s,%s,%s,%s)""", [(value.input_id,i.market,i.code,i.name,i.industry,i.listing_board,i.listed_date,i.delisted_date,i.area,i.list_status,Jsonb(list(_OWNED)),Jsonb(i.to_payload())) for i in value.items])
    cursor.executemany("insert into audit.stock_authority_derived_item_parent(input_id,market,code,parent_input_id,parent_market,parent_code) values(%s,%s,%s,%s,%s,%s)", [(value.input_id,i.market,i.code,parent_id,i.market,i.code) for i in value.items])
    _verify_frozen(cursor, value, required=True)
    return value


@dataclass(frozen=True)
class DerivedShseStockReferenceResult:
    status: str
    input_id: str
    run_key: str
    normalized_output_sha256: str
    audit_content_sha256: str
    _payload_json: str

    def to_payload(self) -> dict:
        return json.loads(self._payload_json)


def _without_locators(value: object) -> object:
    if isinstance(value, dict):
        return {k: _without_locators(v) for k, v in value.items() if k not in {"source_file", "path"}}
    if isinstance(value, list):
        return [_without_locators(v) for v in value]
    return value


def validate_derived_shse_host_receipt(receipt: object, *, authority_input: DerivedShseStockAuthorityInput,
        plan: DerivedShseStockReferencePlan, run_key: str, required_membership_fresh_through: date | str) -> dict:
    """Validate receipt context/integrity only; this pure API grants no admission."""
    r = _shape(receipt, {"format_version", "run_key", "transaction_result", "tuple", "scope", "installed_release", "installed_contract", "calendar", "source_identity", "lineage", "output", "transaction"}, "host receipt")
    r = json.loads(_json(r))
    _need(r["format_version"] == "markethub-derived-shse-host-receipt-v1" and r["run_key"] == run_key and r["transaction_result"] == "committed" and r["tuple"] == {"format_version": FORMAT_VERSION, "provider": PROVIDER, "contract_version": CONTRACT_VERSION} and r["scope"] == SCOPE, "host receipt tuple/run-key/scope mismatch")
    release = _shape(r["installed_release"], {"host", "quotemux_core", "derived_source_package"}, "installed receipt releases")
    for component in release.values():
        _shape(component, {"release_id", "artifact_sha256"}, "installed release component")
        _need(type(component["release_id"]) is str and component["release_id"].strip(), "immutable installed release id required")
        _digest(component["artifact_sha256"])
    _need(r["installed_contract"] == {"derived_schema_version": "derived-shse-shared-schema-v1", "calendar_policy_version": "markethub-shse-completed-trading-day-v1"}, "unsupported installed receipt contract")
    cal = _shape(r["calendar"], {"evaluated_at_utc", "basis", "basis_sha256", "required_membership_fresh_through", "source_membership_fresh_through"}, "receipt calendar")
    basis = _shape(cal["basis"], {"format_version", "policy_version", "relation", "logical_exchange", "accepted_exchange_aliases", "timezone", "cutoff_local", "cutoff_rule", "cutoff_date", "required_membership_fresh_through", "rows"}, "calendar basis")
    fixed = {"format_version": "markethub-shse-calendar-basis-v1", "policy_version": "markethub-shse-completed-trading-day-v1", "relation": "ref.trade_calendar", "logical_exchange": "SHSE", "accepted_exchange_aliases": ["SSE", "SHSE"], "timezone": "Asia/Shanghai", "cutoff_local": "15:30:00", "cutoff_rule": "before_cutoff_excludes_local_date"}
    _need(all(basis[k] == v for k, v in fixed.items()) and _hash(basis) == cal["basis_sha256"], "calendar policy/basis hash mismatch")
    evaluated = _time(cal["evaluated_at_utc"])
    local = evaluated.astimezone(ZoneInfo("Asia/Shanghai"))
    cutoff = local.date() - timedelta(days=int(local.time().replace(tzinfo=None) < time(15, 30)))
    required = _date(required_membership_fresh_through)
    _need(basis["cutoff_date"] == cutoff.isoformat() and cal["required_membership_fresh_through"] == basis["required_membership_fresh_through"] == required.isoformat() and cal["source_membership_fresh_through"] == authority_input.membership_fresh_through.isoformat() and required <= authority_input.membership_fresh_through, "receipt current completed day mismatch")
    _need(type(basis["rows"]) is list and len(basis["rows"]) == (cutoff-required).days+1 and bool(basis["rows"]), "calendar basis must be contiguous to first open day")
    for index, row in enumerate(basis["rows"]):
        _shape(row, {"trade_date", "is_open", "aliases"}, "calendar basis row")
        _need(row["trade_date"] == (required+timedelta(days=index)).isoformat() and type(row["is_open"]) is bool and row["is_open"] is (index == 0) and type(row["aliases"]) is list and row["aliases"] in (["SSE"], ["SHSE"], ["SHSE", "SSE"]), "invalid calendar state/alias/gap")
    value = authority_input.to_payload()
    items_hash = _hash([{"market": i.market, "code": i.code, "item_sha256": i.item_sha256} for i in authority_input.items])
    expected_source = {"content_sha256": authority_input.content_sha256, "input_id": authority_input.input_id, "bundle_sha256": authority_input.bundle_sha256, "item_set_sha256": items_hash, "source_refreshed_at_as_recorded": value["source_refreshed_at"], "source_refreshed_at_utc": authority_input.source_refreshed_at_utc.isoformat(), "fresh_through": authority_input.fresh_through.isoformat(), "membership_fresh_through": authority_input.membership_fresh_through.isoformat()}
    _need(r["source_identity"] == expected_source, "receipt source identity mismatch")
    lineage = _shape(r["lineage"], {"historical_parent", "official_membership_child", "issuer_event_bridge_child", "controlled_artifact_set_sha256", "bounded_external_review_pin"}, "receipt lineage")
    bridge = _shape(lineage["issuer_event_bridge_child"], {"claim_ids", "content_sha256", "document_sources", "evidence_kind", "file_sha256", "input_id", "provider", "source_observation_kind"}, "receipt issuer event bridge")
    _document_sources(bridge["document_sources"], compact=True)
    historical = _without_locators(value["children"]["accepted_parent"])
    historical["source_refreshed_at_as_recorded"] = historical["source_refreshed_at_utc"]
    official = _without_locators(value["children"]["official_membership"])
    official.update(source_started_at_as_recorded=official["source_started_at_utc"], source_refreshed_at_as_recorded=official["source_refreshed_at_utc"])
    _need(lineage["historical_parent"] == historical and lineage["official_membership_child"] == official and lineage["issuer_event_bridge_child"] == _without_locators(value["children"]["issuer_event_bridge"]), "receipt original child/parent evidence mismatch")
    _digest(lineage["controlled_artifact_set_sha256"])
    _need(lineage["bounded_external_review_pin"] == {"sha256": "61d11bdd782f281e7ad3653fb0b97dc354e4e7a7979a854d2d75dc89a7f273cb", "scope": "offline_bounded_relation_review_not_admission_authority"}, "receipt bounded external review mismatch")
    expected_output = {"effective_rows_sha256": _hash(list(plan.rows)), "field_actions_sha256": _hash(list(plan.field_actions)), "normalized_output_sha256": plan.normalized_output_sha256, "candidate_count": len(authority_input.items), "effective_row_count": len(plan.rows), "field_action_count": len(plan.field_actions)}
    _need(r["output"] == expected_output and all(type(r["output"][k]) is int for k in ("candidate_count", "effective_row_count", "field_action_count")), "receipt complete output/actions hash mismatch")
    txn = _shape(r["transaction"], {"transaction_id", "transaction_started_at_utc", "validated_at_utc", "transaction_sha256"}, "receipt transaction")
    _need(type(txn["transaction_id"]) is str and txn["transaction_id"].isdigit() and _time(txn["transaction_started_at_utc"]) <= evaluated <= _time(txn["validated_at_utc"]), "receipt transaction time/id mismatch")
    evidence = json.loads(_json(r))
    del evidence["transaction"]["transaction_sha256"]
    _need(_hash(evidence) == txn["transaction_sha256"], "receipt transaction evidence hash mismatch")
    return r


def reconcile_derived_shse_stock_authority_input(cursor: Any, authority_input: DerivedShseStockAuthorityInput, *, required_membership_fresh_through: date | str, run_key: str = "", apply: bool = False, receipt_factory: Callable[[Any, DerivedShseStockReferencePlan, str], Mapping[str, object]] | None = None) -> DerivedShseStockReferenceResult:
    _need(type(apply) is bool and type(run_key) is str, "invalid derived reconcile controls")
    _cursor(cursor, write=apply)
    value = load_derived_shse_stock_authority_input(authority_input.to_payload(), required_membership_fresh_through=required_membership_fresh_through)
    actual_key = run_key.strip() or "derived-shse:" + value.input_id
    cursor.execute("select * from audit.stock_reference_reconciliation where run_key=%s", (actual_key,))
    prior = cursor.fetchone()
    if prior is not None and not apply:
        _cursor(cursor, write=True)
    _authenticate_historical_parent(cursor, value)
    rows, sources = _load_current(cursor, value)
    plan = plan_derived_shse_stock_authority_input(value, rows, field_sources=sources)
    if prior is not None:
        _verify_frozen(cursor, value, required=True)
        _need(prior["input_id"] == value.input_id and prior["input_sha256"] == value.content_sha256 and prior["provider"] == PROVIDER and prior["format_version"] == FORMAT_VERSION and prior["contract_version"] == CONTRACT_VERSION and prior["scope"] == SCOPE and _hash(prior["details"]) == prior["audit_content_sha256"], "derived run-key/immutable receipt conflict")
        details = prior["details"]
        _need(details["effective_output"]["rows"] == rows == plan.to_payload()["rows"] and _hash(details["effective_output"]) == prior["normalized_output_sha256"] and _hash(details["receipt"]) == details["receipt_sha256"], "replay current complete output differs from original receipt")
        original_plan = DerivedShseStockReferencePlan(prior["normalized_output_sha256"], _json(details["effective_output"]), _json(plan.counts))
        validate_derived_shse_host_receipt(details["receipt"],authority_input=value,plan=original_plan,run_key=actual_key,required_membership_fresh_through=details["receipt"]["calendar"]["required_membership_fresh_through"])
        payload = {"status": "idempotent", "accepted": True, "input_id": value.input_id, "run_key": actual_key, "normalized_output_sha256": prior["normalized_output_sha256"], "audit_content_sha256": prior["audit_content_sha256"], "receipt": details["receipt"], "receipt_sha256": details["receipt_sha256"], "effective_output": details["effective_output"], "current_revalidation_context": {"required_membership_fresh_through": _date(required_membership_fresh_through).isoformat(), "current_effective_rows_sha256": _hash(rows), "expected_effective_rows_sha256": _hash(details["effective_output"]["rows"]), "original_normalized_output_sha256": prior["normalized_output_sha256"]}}
        return DerivedShseStockReferenceResult("idempotent",value.input_id,actual_key,prior["normalized_output_sha256"],prior["audit_content_sha256"],_json(payload))
    payload = {"status": "preview", "accepted": True, "input_id": value.input_id, "run_key": actual_key, "normalized_output_sha256": plan.normalized_output_sha256, "audit_content_sha256": "", "effective_output": plan.to_payload(), "counts": plan.counts}
    if not apply:
        return DerivedShseStockReferenceResult("preview",value.input_id,actual_key,plan.normalized_output_sha256,"",_json(payload))
    _need(callable(receipt_factory), "apply requires trusted host receipt_factory after complete readback")
    freeze_derived_shse_stock_authority_input(cursor,value,required_membership_fresh_through=required_membership_fresh_through)
    incoming = {(i.market,i.code) for i in value.items}
    assignments = [f"{field}=excluded.{field}" for field in _REFERENCE if field not in {"market","code","industry","area"}]
    assignments.append("updated_at=now()")
    for row in plan.rows:
        if (row["market"],row["code"]) in incoming:
            cursor.execute("insert into ref.stock(" + ",".join(_REFERENCE) + ") values(" + ",".join(["%s"]*len(_REFERENCE)) + ") on conflict(market,code) do update set " + ",".join(assignments), tuple(row[f] for f in _REFERENCE))
    cursor.execute("select " + ",".join(_REFERENCE) + " from ref.stock where market='SHSE' order by market,code")
    _need([_stock(r) for r in cursor.fetchall()] == list(plan.rows), "complete derived output readback mismatch")
    cursor.execute("select clock_timestamp() as readback_completed_at_utc")
    readback_time = cursor.fetchone()["readback_completed_at_utc"]
    host_receipt = validate_derived_shse_host_receipt(receipt_factory(cursor,plan,actual_key),authority_input=value,plan=plan,run_key=actual_key,required_membership_fresh_through=required_membership_fresh_through)
    cursor.execute("select txid_current()::text as transaction_id, transaction_timestamp() as transaction_started_at_utc, clock_timestamp() as current_time")
    txn = cursor.fetchone()
    _need(host_receipt["transaction"]["transaction_id"] == txn["transaction_id"] and _time(host_receipt["transaction"]["transaction_started_at_utc"]) == txn["transaction_started_at_utc"] and readback_time <= _time(host_receipt["transaction"]["validated_at_utc"]) <= txn["current_time"], "host receipt must describe actual transaction after complete readback")
    receipt_hash = _hash(host_receipt)
    details = {"format_version": "derived-shse-reconciliation-v1", "scope": SCOPE, "input_id": value.input_id, "normalized_output_sha256": plan.normalized_output_sha256, "field_actions": list(plan.field_actions), "effective_output": plan.to_payload(), "receipt": host_receipt, "receipt_sha256": receipt_hash}
    audit_hash = _hash(details)
    counts = plan.counts
    count_fields = ("candidate_count","existing_count","provisional_count","inserted_count","promoted_count","renamed_count","missing_count","conflict_count")
    cursor.execute("insert into audit.stock_reference_reconciliation(run_key,input_id,provider,input_sha256,fresh_through," + ",".join(count_fields) + ",transaction_result,normalized_output_sha256,audit_content_sha256,format_version,scope,contract_version,details) values(" + ",".join(["%s"]*20) + ")", (actual_key,value.input_id,PROVIDER,value.content_sha256,value.fresh_through,*(counts[f] for f in count_fields),"committed",plan.normalized_output_sha256,audit_hash,FORMAT_VERSION,Jsonb(SCOPE),CONTRACT_VERSION,Jsonb(details)))
    cursor.execute("select details,audit_content_sha256,normalized_output_sha256 from audit.stock_reference_reconciliation where run_key=%s", (actual_key,))
    _need(cursor.fetchone() == {"details": details,"audit_content_sha256": audit_hash,"normalized_output_sha256": plan.normalized_output_sha256}, "complete immutable actions/receipt readback mismatch")
    payload.update(status="applied",audit_content_sha256=audit_hash,receipt=host_receipt,receipt_sha256=receipt_hash)
    return DerivedShseStockReferenceResult("applied",value.input_id,actual_key,plan.normalized_output_sha256,audit_hash,_json(payload))
