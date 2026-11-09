"""Scoped exchange identity authority, with immutable versioned evidence.

Native exchange semantics are replayed by the provider before this boundary. This
module validates neutral receipts and ownership, never fetches or maps raw rows.
V1 hashes and its global reconciliation remain in stock_reference_authority.
"""

from __future__ import annotations

import base64
import binascii
import json
import re
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from hashlib import sha256
from typing import Any

from psycopg.rows import dict_row
from psycopg.types.json import Jsonb

from quotemux.infra.db.client import _acquire_connection, _release_connection
from quotemux.infra.db.locks import acquire_stock_fact_publication_lock
from quotemux.stock_reference_authority import (
    MARKET_CLOSE,
    SHANGHAI_TIMEZONE,
    StockAuthorityInputError,
    StockReferenceMigrationError,
)
from quotemux.strict_read import reject_in_strict_public_read

FORMAT_VERSION = "markethub-stock-authority-bundle-v2"
PROVIDER = "exchange_official"
CONTRACT_VERSION = "exchange-official-lifecycle-v1"
CAPTURE_FORMAT = "exchange-official-stock-authority-capture-v1"
_IDENTITY = frozenset({"market", "code", "name", "listed_date", "delisted_date", "list_status"})
_OWNABLE = _IDENTITY | {"listing_board"}
_OPTIONAL = ("industry", "area", "listing_board", "board_type")
_HASH = re.compile(r"^[0-9a-f]{64}$")


def _json(value: object) -> str:
    try:
        return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False)
    except (TypeError, ValueError) as exc:
        raise StockAuthorityInputError("v2 evidence must be finite canonical JSON") from exc


def _hash(value: object) -> str:
    return sha256(_json(value).encode("utf-8")).hexdigest()


def _require(condition: bool, reason: str) -> None:
    if not condition:
        raise StockAuthorityInputError(reason)


def _date(value: object, field: str) -> date:
    if type(value) is date:
        return value
    try:
        parsed = date.fromisoformat(value) if isinstance(value, str) else None
    except ValueError:
        parsed = None
    _require(parsed is not None and parsed.isoformat() == value, f"invalid canonical {field}")
    return parsed


def _time(value: object, field: str) -> datetime:
    try:
        parsed = datetime.fromisoformat(value) if isinstance(value, str) else None
    except ValueError:
        parsed = None
    _require(parsed is not None and parsed.tzinfo is not None and parsed.utcoffset() is not None,
             f"invalid timezone-aware {field}")
    return parsed.astimezone(UTC)


def _integer(value: object, field: str, minimum: int = 0) -> int:
    _require(type(value) is int and value >= minimum, f"invalid {field}")
    return value


def _digest(value: object, field: str) -> str:
    _require(isinstance(value, str) and _HASH.fullmatch(value) is not None, f"invalid {field}")
    return value


@dataclass(frozen=True)
class ExchangeAuthorityScope:
    exchanges: tuple[str, ...]
    security_type: str = "A_SHARE"
    lifecycle: tuple[str, ...] = ("L", "P", "D")

    def to_payload(self) -> dict[str, object]:
        return {"exchanges": list(self.exchanges), "security_type": self.security_type,
                "lifecycle": list(self.lifecycle)}


def _scope(value: object) -> ExchangeAuthorityScope:
    _require(isinstance(value, dict) and set(value) == {"exchanges", "security_type", "lifecycle"},
             "v2 scope must declare exchanges/security_type/lifecycle")
    exchanges = value["exchanges"]
    _require(isinstance(exchanges, list) and bool(exchanges)
             and all(isinstance(exchange, str) and exchange in {"SHSE", "SZSE"} for exchange in exchanges),
             "v2 scope requires explicit nonempty SHSE/SZSE exchanges; global/BJSE unsupported")
    _require(exchanges == sorted(set(exchanges)), "v2 scope exchanges must be unique and sorted")
    result = ExchangeAuthorityScope(tuple(exchanges))
    _require(value == result.to_payload(), "v2 scope must cover A_SHARE L/P/D exactly")
    return result


@dataclass(frozen=True)
class ExchangeStockAuthorityItem:
    market: str
    code: str
    name: str
    list_status: str
    listed_date: str
    delisted_date: str
    industry: str
    area: str
    listing_board: str
    owned_fields: tuple[str, ...]
    _evidence_json: str

    def to_payload(self) -> dict[str, object]:
        return {field: getattr(self, field) for field in
                ("market", "code", "name", "list_status", "listed_date", "delisted_date", "industry", "area", "listing_board")} | {
                    "owned_fields": list(self.owned_fields), "evidence_refs": json.loads(self._evidence_json)}


@dataclass(frozen=True)
class ExchangeStockAuthorityInput:
    input_id: str
    content_sha256: str
    provider: str
    scope: ExchangeAuthorityScope
    fresh_through: date
    items: tuple[ExchangeStockAuthorityItem, ...]
    _capture_json: str

    @property
    def source_refreshed_at_utc(self) -> datetime:
        return _time(json.loads(self._capture_json)["capture_completed_at_utc"], "capture completion")

    def to_payload(self) -> dict[str, object]:
        capture = json.loads(self._capture_json)
        payload = {"format_version": FORMAT_VERSION, "provider": self.provider,
                   "contract_version": CONTRACT_VERSION, "scope": self.scope.to_payload(),
                   "fresh_through": self.fresh_through.isoformat(),
                   "capture_started_at_utc": capture["capture_started_at_utc"],
                   "capture_completed_at_utc": capture["capture_completed_at_utc"],
                   "capture": capture, "content_sha256": self.content_sha256, "input_id": self.input_id}
        return payload | {"bundle_sha256": _hash(payload)}


def _validate_receipts(capture: dict, scope: ExchangeAuthorityScope, start: datetime, end: datetime) -> dict:
    partitions = capture.get("partitions")
    _require(isinstance(partitions, list) and bool(partitions), "v2 capture has no partitions")
    limits = capture.get("limits")
    _require(isinstance(limits, dict) and limits.get("verify_first_page") is True,
             "v2 capture requires bounded first-page verification")
    max_pages = _integer(limits.get("max_pages_per_partition"), "max_pages_per_partition", 1)
    max_total = _integer(limits.get("max_total_pages"), "max_total_pages", 1)
    max_bytes = _integer(limits.get("max_response_bytes"), "max_response_bytes", 1)
    max_total_bytes = _integer(limits.get("max_total_response_bytes"), "max_total_response_bytes", 1)
    _require(max_pages <= 1000 and max_total <= 5000 and max_bytes <= 16 * 1024 * 1024
             and max_total_bytes <= 512 * 1024 * 1024, "v2 capture limits exceed contract bounds")
    duration = limits.get("total_timeout")
    _require(type(duration) in {int, float} and 0 < duration <= 3600
             and (end - start).total_seconds() <= duration, "v2 capture interval exceeds bounded attempt")
    by_id = {}
    selectors = set()
    receipt_count = receipt_bytes = 0
    for part in partitions:
        _require(isinstance(part, dict), "invalid partition receipt")
        pid, exchange, status = (part.get(key) for key in ("partition_id", "exchange", "list_status"))
        _require(isinstance(pid, str) and pid and pid not in by_id, "duplicate/invalid partition ID")
        _require(exchange in scope.exchanges and status in scope.lifecycle, "partition outside v2 scope")
        _require(isinstance(part.get("board"), str), "partition board selector missing")
        selector = exchange, status, part["board"]
        _require(selector not in selectors, "duplicate partition selector")
        selectors.add(selector)
        counts = [_integer(part.get(key), key) for key in ("row_count", "accepted_row_count", "rejected_row_count")]
        _require(counts[0] == counts[1] + counts[2], "partition row accounting mismatch")
        rejections = part.get("rejected_rows")
        _require(isinstance(rejections, list) and len(rejections) == counts[2]
                 and _hash(rejections) == part.get("rejected_rows_sha256"), "partition rejection ledger mismatch")
        _digest(part.get("normalized_sha256"), "partition normalized_sha256")
        pages = part.get("pages")
        _require(isinstance(pages, list) and len(pages) >= 2, "partition lacks pages/verification")
        observed, verified = [], []
        for page in pages:
            _require(isinstance(page, dict) and page.get("partition_id") == pid
                     and page.get("http_status") == 200 and type(page.get("http_status")) is int,
                     "invalid successful page receipt")
            page_start = _time(page.get("started_at_utc"), "page start")
            page_end = _time(page.get("completed_at_utc"), "page completion")
            _require(start <= page_start <= page_end <= end, "page receipt outside capture attempt")
            try:
                raw = base64.b64decode(page.get("raw_base64", ""), validate=True)
            except (ValueError, TypeError, binascii.Error) as exc:
                raise StockAuthorityInputError("invalid original raw page bytes") from exc
            _require(type(page.get("raw_bytes")) is int and len(raw) == page["raw_bytes"]
                     and sha256(raw).hexdigest() == page.get("raw_sha256") and len(raw) <= max_bytes,
                     "original raw page hash/length mismatch")
            _digest(page.get("schema_sha256"), "page schema_sha256")
            _digest(page.get("selected_page_sha256"), "selected_page_sha256")
            _require(isinstance(page.get("schema_fields"), list), "page schema evidence missing")
            pagination = page.get("pagination")
            _require(isinstance(pagination, dict), "page pagination missing")
            number, size, count, total = [_integer(pagination.get(key), key, int(key in {"page_no", "page_size"}))
                                         for key in ("page_no", "page_size", "page_count", "total")]
            _require(count == (total + size - 1) // size and count <= max_pages
                     and 1 <= number <= max(1, count), "page pagination incomplete/inconsistent")
            _require(total == counts[0], "page/partition total mismatch")
            if page.get("purpose") == "page":
                observed.append(page)
            elif page.get("purpose") == "verification":
                verified.append(page)
            else:
                raise StockAuthorityInputError("unknown page receipt purpose")
            receipt_count += 1
            receipt_bytes += len(raw)
        first = observed[0] if observed else None
        _require(first is not None and len(verified) == 1, "partition first-page verification incomplete")
        page_count = max(1, first["pagination"]["page_count"])
        _require([page["pagination"]["page_no"] for page in observed] == list(range(1, page_count + 1)),
                 "partition page sequence incomplete/duplicate")
        for page in pages:
            _require(all(page["pagination"][key] == first["pagination"][key] for key in ("page_size", "page_count", "total"))
                     and page["schema_sha256"] == first["schema_sha256"], "partition pagination/schema changed")
        _require(verified[0]["pagination"]["page_no"] == 1
                 and verified[0]["selected_page_sha256"] == first["selected_page_sha256"],
                 "partition first-page verification changed")
        by_id[pid] = part
    _require(receipt_count <= max_total and receipt_bytes <= max_total_bytes, "capture aggregate limits exceeded")
    for exchange in scope.exchanges:
        for status in scope.lifecycle:
            matching = [part for part in partitions if part["exchange"] == exchange and part["list_status"] == status]
            _require(bool(matching), f"missing complete partition: {exchange}/{status}")
            if status == "L":
                _require(sum(part["accepted_row_count"] for part in matching) > 0, f"empty listed partition: {exchange}")
    return by_id


def prepare_exchange_stock_authority_input(capture_payload: Mapping[str, object], *,
                                          fresh_through: date | str,
                                          required_fresh_through: date | str) -> ExchangeStockAuthorityInput:
    """Bind a provider-replayed native capture, preserving every original field."""
    _require(isinstance(capture_payload, Mapping), "v2 capture must be an object")
    capture = json.loads(_json(dict(capture_payload)))
    _require(capture.get("format_version") == CAPTURE_FORMAT and capture.get("provider") == PROVIDER
             and capture.get("contract_version") == CONTRACT_VERSION, "unsupported v2 capture version/provider/contract")
    scope = _scope(capture.get("scope"))
    actual_date, required = _date(fresh_through, "fresh_through"), _date(required_fresh_through, "required_fresh_through")
    _require(actual_date >= required, "v2 input is stale for required completed trading date")
    start = _time(capture.get("capture_started_at_utc"), "capture start")
    end = _time(capture.get("capture_completed_at_utc"), "capture completion")
    local_start = start.astimezone(SHANGHAI_TIMEZONE)
    cutoff = local_start.date() - timedelta(days=int(local_start.time().replace(tzinfo=None) < MARKET_CLOSE))
    _require(start <= end and actual_date <= cutoff,
             "v2 observation cannot support the claimed completed trading date")
    supplied_hash = capture.get("capture_sha256")
    _require(_hash({key: value for key, value in capture.items() if key != "capture_sha256"}) == supplied_hash,
             "native capture hash mismatch")
    partitions = _validate_receipts(capture, scope, start, end)
    rows = capture.get("items")
    _require(isinstance(rows, list) and bool(rows), "v2 capture has no normalized identities")
    items, identities, occupied = [], set(), set()
    for row in rows:
        _require(isinstance(row, dict), "invalid normalized authority item")
        _require(all(isinstance(row.get(field), str) for field in _OWNABLE | {"industry", "area"}), "normalized authority fields must be text")
        _require(row["market"] in scope.exchanges and re.fullmatch(r"[0-9]{6}", row["code"]) is not None,
                 "normalized identity outside v2 scope/invalid original code")
        _require(row["name"] != "" and row["name"] == row["name"].strip() and row["list_status"] in scope.lifecycle,
                 "invalid required name/lifecycle")
        _date(row["listed_date"], "listed_date")
        if row["list_status"] == "D":
            _require(_date(row["delisted_date"], "delisted_date") >= _date(row["listed_date"], "listed_date"),
                     "termination date precedes listing date")
        else:
            _require(row["delisted_date"] == "", "non-delisted identity has termination date")
        mask = row.get("owned_fields")
        _require(isinstance(mask, list) and all(isinstance(field, str) for field in mask)
                 and mask == sorted(set(mask)) and _IDENTITY <= set(mask) <= _OWNABLE,
                 "invalid/unsupported ownership mask")
        _require(row["industry"] == row["area"] == "", "v2 industry/area are unowned and must remain unknown in input")
        _require(("listing_board" in mask) == bool(row["listing_board"]), "listing_board requires direct owned evidence")
        refs = row.get("evidence_refs")
        _require(isinstance(refs, list) and bool(refs), "identity has no original row evidence")
        for ref in refs:
            _validate_row_reference(ref, partitions, row["market"], occupied)
            part = partitions[ref["partition_id"]]
            _require(part["list_status"] == row["list_status"] or (part["list_status"], row["list_status"]) == ("L", "P"),
                     "identity evidence lifecycle mismatch")
        statuses = [partitions[ref["partition_id"]]["list_status"] for ref in refs]
        _require(row["list_status"] in statuses and (len(statuses) == 1 or sorted(statuses) == ["L", "P"]),
                 "identity lacks unique direct lifecycle evidence")
        identity = row["market"], row["code"]
        _require(identity not in identities, "duplicate normalized identity")
        identities.add(identity)
        items.append(ExchangeStockAuthorityItem(**{field: row[field] for field in _OWNABLE | {"industry", "area"}},
                                               owned_fields=tuple(mask), _evidence_json=_json(refs)))
    for part in partitions.values():
        accepted = sum(ref[0] == part["partition_id"] for ref in occupied)
        _require(accepted == part["accepted_row_count"], "normalized/raw row accounting mismatch")
        for rejected in part["rejected_rows"]:
            _require(isinstance(rejected, dict), "invalid rejected row")
            _require(isinstance(rejected.get("evidence_ref"), dict)
                     and rejected["evidence_ref"].get("partition_id") == part["partition_id"],
                     "rejected row reference crosses partitions")
            _validate_row_reference(rejected.get("evidence_ref"), partitions, part["exchange"], occupied)
    accounting = capture.get("accounting")
    _require(isinstance(accounting, dict), "capture accounting missing")
    expected_counts = {"raw_row_count": sum(part["row_count"] for part in partitions.values()),
                       "rejected_row_count": sum(part["rejected_row_count"] for part in partitions.values()),
                       "item_count": len(items), "lifecycle_overlap_count": sum(len(json.loads(item._evidence_json)) - 1 for item in items)}
    _require(all(type(accounting.get(key)) is int and accounting[key] == value for key, value in expected_counts.items()),
             "capture accounting mismatch")
    _require(isinstance(accounting.get("lifecycle_overlaps"), list)
             and len(accounting["lifecycle_overlaps"]) == expected_counts["lifecycle_overlap_count"], "lifecycle overlap accounting mismatch")
    overlaps = [{"market": item.market, "code": item.code, "from": "L", "to": "P"}
                for item in items if len(json.loads(item._evidence_json)) == 2]
    _require(sorted(accounting["lifecycle_overlaps"], key=_json) == sorted(overlaps, key=_json),
             "lifecycle overlap evidence ledger mismatch")
    content = {"format_version": FORMAT_VERSION, "provider": PROVIDER, "contract_version": CONTRACT_VERSION,
               "scope": scope.to_payload(), "fresh_through": actual_date.isoformat(), "capture": capture}
    content_hash = _hash(content)
    input_id = _hash({"format_version": FORMAT_VERSION, "content_sha256": content_hash})
    return ExchangeStockAuthorityInput(input_id, content_hash, PROVIDER, scope, actual_date,
                                       tuple(sorted(items, key=lambda item: (item.market, item.code))), _json(capture))


def _validate_row_reference(ref: object, partitions: dict, market: str, occupied: set) -> None:
    _require(isinstance(ref, dict) and set(ref) == {"partition_id", "page_no", "row_index", "raw_sha256"}, "invalid original row reference")
    part = partitions.get(ref["partition_id"])
    _require(part is not None and part["exchange"] == market, "row reference outside identity exchange")
    number, index = _integer(ref["page_no"], "row page_no", 1), _integer(ref["row_index"], "row_index")
    pages = [page for page in part["pages"] if page["purpose"] == "page" and page["pagination"]["page_no"] == number]
    _require(len(pages) == 1, "row reference has no original page")
    page = pages[0]
    size, total = page["pagination"]["page_size"], page["pagination"]["total"]
    _require(index < min(size, total - (number - 1) * size) and ref["raw_sha256"] == page["raw_sha256"], "row reference/hash out of bounds")
    key = (ref["partition_id"], number, index)
    _require(key not in occupied, "duplicate original row reference")
    occupied.add(key)


def load_exchange_stock_authority_input(payload: Mapping[str, object], *,
                                       required_fresh_through: date | str) -> ExchangeStockAuthorityInput:
    """Load only an explicit v2 bundle and verify every redundant header/hash."""
    _require(isinstance(payload, Mapping), "v2 bundle must be an object")
    _require(payload.get("format_version") == FORMAT_VERSION, "unsupported v2 bundle format")
    prepared = prepare_exchange_stock_authority_input(payload.get("capture"),
                fresh_through=payload.get("fresh_through"), required_fresh_through=required_fresh_through)
    _require(dict(payload) == prepared.to_payload(), "v2 bundle integrity check failed")
    return prepared


def _validate_input(authority_input: ExchangeStockAuthorityInput) -> None:
    _require(isinstance(authority_input, ExchangeStockAuthorityInput), "scoped v2 input required")
    recomputed = load_exchange_stock_authority_input(authority_input.to_payload(),
                                                   required_fresh_through=authority_input.fresh_through)
    _require(recomputed == authority_input, "v2 authority input integrity check failed")


# Additive metadata has no defaults: installed immutable v1 audit values are never
# rewritten. NULL is the documented v1/tushare/global read interpretation.
EXCHANGE_STOCK_REFERENCE_AUTHORITY_SCHEMA_SQL = (
    *tuple(f"alter table audit.{table} add column if not exists {column} {kind}"
           for table in ("stock_authority_input", "stock_reference_reconciliation")
           for column, kind in (("format_version", "text"), ("scope", "jsonb"),
                                ("contract_version", "text"), ("details", "jsonb"))),
    "alter table audit.stock_authority_input_item add column if not exists owned_fields jsonb",
    "alter table audit.stock_authority_input_item add column if not exists details jsonb",
    """
    create or replace function audit.valid_exchange_authority_scope(value jsonb)
    returns boolean language sql immutable as $$
      select value is not null and value in (
        '{"exchanges":["SHSE"],"security_type":"A_SHARE","lifecycle":["L","P","D"]}'::jsonb,
        '{"exchanges":["SZSE"],"security_type":"A_SHARE","lifecycle":["L","P","D"]}'::jsonb,
        '{"exchanges":["SHSE","SZSE"],"security_type":"A_SHARE","lifecycle":["L","P","D"]}'::jsonb
      )
    $$
    """,
    "alter table audit.stock_authority_input drop constraint if exists stock_authority_input_provider_check",
    """
    alter table audit.stock_authority_input add constraint stock_authority_input_provider_check check (
      (provider = 'tushare' and format_version is null and scope is null
       and contract_version is null and details is null)
      or
      (provider = 'exchange_official' and format_version is not null
       and format_version = 'markethub-stock-authority-bundle-v2'
       and audit.valid_exchange_authority_scope(scope)
       and contract_version is not null and contract_version = 'exchange-official-lifecycle-v1'
       and details is not null and jsonb_typeof(details) = 'object'
       and details->>'format_version' = format_version
       and details->>'provider' = provider and details->'scope' = scope
       and details->>'contract_version' = contract_version
       and details->>'input_id' = input_id and details->>'content_sha256' = content_sha256
       and details->>'fresh_through' = fresh_through::text
       and details->'capture'->>'capture_completed_at_utc' is not null
       and details->'capture'->'scope' = scope
       and details->'capture'->>'provider' = provider
       and details->'capture'->>'contract_version' = contract_version
       and details->'capture'->>'format_version' = 'exchange-official-stock-authority-capture-v1'
       and details->'capture'->>'capture_sha256' ~ '^[0-9a-f]{64}$'
       and details->>'bundle_sha256' ~ '^[0-9a-f]{64}$'
       and jsonb_typeof(details->'capture'->'partitions') = 'array'
       and jsonb_array_length(details->'capture'->'partitions') > 0
       and jsonb_typeof(details->'capture'->'items') = 'array'
       and jsonb_array_length(details->'capture'->'items') = candidate_count
       and request_status = 'accepted' and candidate_count > 0
       and fresh_through is not null)
    )
    """,
    # SQL CHECK treats unknown as success. The explicit completeness guard below
    # rejects missing JSON keys even where comparisons would otherwise be NULL.
    """
    create or replace function audit.validate_exchange_authority_record()
    returns trigger language plpgsql as $$
    declare parent audit.stock_authority_input%rowtype; native jsonb; mask jsonb;
    begin
      if tg_table_name = 'stock_authority_input' then
        if new.format_version is not null then
          if not coalesce((
            new.provider = 'exchange_official'
            and new.format_version = 'markethub-stock-authority-bundle-v2'
            and new.contract_version = 'exchange-official-lifecycle-v1'
            and audit.valid_exchange_authority_scope(new.scope)
            and new.details->>'format_version' = new.format_version
            and new.details->>'provider' = new.provider
            and new.details->'scope' = new.scope
            and new.details->>'contract_version' = new.contract_version
            and new.details->>'input_id' = new.input_id
            and new.details->>'content_sha256' = new.content_sha256
            and new.details->>'fresh_through' = new.fresh_through::text
            and (new.details->'capture'->>'capture_completed_at_utc')::timestamptz = new.source_refreshed_at
            and new.details->'capture'->'scope' = new.scope
            and new.details->'capture'->>'provider' = new.provider
            and new.details->'capture'->>'contract_version' = new.contract_version
            and new.details->'capture'->>'format_version' = 'exchange-official-stock-authority-capture-v1'
            and new.details->'capture'->>'capture_sha256' ~ '^[0-9a-f]{64}$'
            and new.details->>'bundle_sha256' ~ '^[0-9a-f]{64}$'
            and jsonb_array_length(new.details->'capture'->'items') = new.candidate_count
            and jsonb_array_length(new.details->'capture'->'partitions') > 0
            and new.candidate_count > 0 and new.request_status = 'accepted'
          ), false) then
            raise exception 'incomplete v2 authority input contract';
          end if;
        end if;
        return new;
      end if;
      select * into parent from audit.stock_authority_input where input_id = new.input_id;
      if not found then raise exception 'authority parent does not exist'; end if;
      if tg_table_name = 'stock_authority_input_item' then
        if parent.format_version is null then
          if new.owned_fields is not null or new.details is not null then
            raise exception 'v1 item cannot carry v2 ownership';
          end if;
          return new;
        end if;
        mask := new.owned_fields;
        if not coalesce((
          parent.request_status = 'accepted'
          and parent.scope->'exchanges' ? new.market
          and jsonb_typeof(mask) = 'array'
          and mask in (
            '["code","delisted_date","list_status","listed_date","market","name"]'::jsonb,
            '["code","delisted_date","list_status","listed_date","listing_board","market","name"]'::jsonb)
          and new.industry = '' and new.area = ''
          and new.listed_date is not null
          and ((new.list_status = 'D' and new.delisted_date >= new.listed_date)
               or (new.list_status in ('L','P') and new.delisted_date is null))
          and ((mask ? 'listing_board' and new.listing_board <> '')
               or (not (mask ? 'listing_board') and new.listing_board = ''))
          and new.details->'owned_fields' = mask
          and new.details->>'market' = new.market and new.details->>'code' = new.code
          and new.details->>'name' = new.name and new.details->>'list_status' = new.list_status
          and new.details->>'industry' = new.industry and new.details->>'area' = new.area
          and new.details->>'listing_board' = new.listing_board
          and new.details->>'listed_date' = new.listed_date::text
          and new.details->>'delisted_date' = coalesce(new.delisted_date::text, '')
          and jsonb_array_length(new.details->'evidence_refs') > 0
          and exists (select 1 from jsonb_array_elements(parent.details->'capture'->'items') item
                      where item = new.details)
        ), false) then raise exception 'incomplete v2 authority item/ownership contract'; end if;
      elsif tg_table_name = 'stock_reference_reconciliation' then
        if parent.format_version is null then
          if new.provider <> 'tushare' or new.format_version is not null or new.scope is not null
             or new.contract_version is not null or new.details is not null then
            raise exception 'invalid v1 reconciliation contract';
          end if;
        elsif not coalesce((
          parent.request_status = 'accepted' and new.provider = parent.provider
          and new.format_version = parent.format_version and new.scope = parent.scope
          and new.contract_version = parent.contract_version and new.input_sha256 = parent.content_sha256
          and new.fresh_through = parent.fresh_through
          and new.details->>'format_version' = 'scoped-stock-reconciliation-v2'
          and new.details->'scope' = new.scope
          and new.details->>'input_id' = new.input_id
          and new.details->>'normalized_output_sha256' = new.normalized_output_sha256
          and jsonb_typeof(new.details->'field_actions') = 'array'
          and jsonb_typeof(new.details->'effective_output') = 'array'
          and new.missing_count = 0 and new.conflict_count = 0
        ), false) then raise exception 'incomplete v2 reconciliation contract'; end if;
      end if;
      return new;
    end $$
    """,
    *tuple(statement for table in ("stock_authority_input", "stock_authority_input_item", "stock_reference_reconciliation")
           for statement in (
               f"drop trigger if exists {table}_version_contract on audit.{table}",
               f"create trigger {table}_version_contract before insert on audit.{table} for each row execute function audit.validate_exchange_authority_record()")),
    "alter table audit.stock_reference_reconciliation drop constraint if exists stock_reference_reconciliation_provider_check",
    """
    alter table audit.stock_reference_reconciliation add constraint stock_reference_reconciliation_provider_check check (
      (provider = 'tushare' and format_version is null and scope is null and contract_version is null and details is null)
      or (provider = 'exchange_official' and format_version is not null
          and format_version = 'markethub-stock-authority-bundle-v2'
          and audit.valid_exchange_authority_scope(scope)
          and contract_version is not null and contract_version = 'exchange-official-lifecycle-v1'
          and details is not null)
    )
    """,
    "alter table ref.stock drop constraint if exists stock_identity_source_check",
    """
    alter table ref.stock add constraint stock_identity_source_check check (
      identity_source in ('legacy','stock_daily_1d','catalog_partial','tushare_catalog','exchange_official_catalog'))
    """,
    "alter table ref.stock drop constraint if exists stock_identity_status_check",
    """
    alter table ref.stock add constraint stock_identity_status_check check (
      (identity_status = 'provisional' and authority_provider is null
       and authority_input_id is null and authority_verified_at is null)
      or (identity_status = 'authoritative' and (
            (identity_source = 'tushare_catalog' and authority_provider = 'tushare')
            or (identity_source = 'exchange_official_catalog' and authority_provider = 'exchange_official'))
          and authority_provider is not null and authority_input_id is not null
          and authority_input_id ~ '^[0-9a-f]{64}$' and authority_verified_at is not null and btrim(name) <> '')
    )
    """,
    """
    create or replace function ref.validate_stock_authority_parent()
    returns trigger language plpgsql as $$
    declare parent audit.stock_authority_input%rowtype;
    begin
      if new.identity_status = 'authoritative' then
        select * into parent from audit.stock_authority_input where input_id = new.authority_input_id;
        if not found or parent.request_status <> 'accepted' or parent.provider is distinct from new.authority_provider then
          raise exception 'authoritative identity requires matching accepted parent';
        end if;
        if parent.format_version is null then
          if new.identity_source <> 'tushare_catalog' then raise exception 'invalid v1 identity source'; end if;
        elsif not coalesce((
          parent.format_version = 'markethub-stock-authority-bundle-v2'
          and parent.provider = 'exchange_official' and new.identity_source = 'exchange_official_catalog'
          and parent.scope->'exchanges' ? new.market
          and exists (select 1 from audit.stock_authority_input_item item
                      where item.input_id = parent.input_id and item.market = new.market and item.code = new.code
                        and item.name = new.name and item.listed_date is not distinct from new.listed_date
                        and item.delisted_date is not distinct from new.delisted_date)
        ), false) then raise exception 'invalid scoped v2 identity parent'; end if;
      end if;
      return new;
    end $$
    """,
    "drop trigger if exists stock_authority_parent_guard on ref.stock",
    """create trigger stock_authority_parent_guard before insert or update on ref.stock
       for each row execute function ref.validate_stock_authority_parent()""",
)


def apply_exchange_stock_reference_authority_migration(
    connection_factory: Callable[[], Any] = _acquire_connection,
) -> None:
    """Expand an installed v1 schema transactionally, keeping its IDs and guards."""
    reject_in_strict_public_read("stock_reference_authority_v2:migrate")
    connection = connection_factory()
    try:
        _require_transactional_connection(connection)
        with connection.cursor(row_factory=dict_row) as cursor:
            cursor.execute("""select to_regclass('ref.stock') as stock,
                to_regclass('audit.stock_authority_input') as input,
                to_regclass('audit.stock_authority_input_item') as items,
                to_regclass('audit.stock_reference_reconciliation') as reconciliation""")
            row = cursor.fetchone()
            if row is None or any(row[key] is None for key in ("stock", "input", "items", "reconciliation")):
                raise StockReferenceMigrationError("installed v1 authority schema required before v2 expand migration")
            acquire_stock_fact_publication_lock(cursor)
            for statement in EXCHANGE_STOCK_REFERENCE_AUTHORITY_SCHEMA_SQL:
                cursor.execute(statement)
        connection.commit()
    except Exception:
        connection.rollback()
        raise
    finally:
        if connection_factory is _acquire_connection:
            _release_connection(connection)


def _verify_frozen(cursor: Any, authority_input: ExchangeStockAuthorityInput, *, required: bool) -> bool:
    cursor.execute("""select provider, content_sha256, request_status, format_version, scope,
                       contract_version, details from audit.stock_authority_input where input_id = %s""",
                   (authority_input.input_id,))
    row = cursor.fetchone()
    if row is None:
        _require(not required, "v2 authority input is not frozen and accepted")
        return False
    expected = {"provider": PROVIDER, "content_sha256": authority_input.content_sha256,
                "request_status": "accepted", "format_version": FORMAT_VERSION,
                "scope": authority_input.scope.to_payload(), "contract_version": CONTRACT_VERSION,
                "details": authority_input.to_payload()}
    _require(dict(row) == expected, "frozen v2 input contract/identity collision")
    cursor.execute("""select details from audit.stock_authority_input_item
                       where input_id = %s order by market, code""", (authority_input.input_id,))
    items = [row["details"] for row in cursor.fetchall()]
    _require(items == [item.to_payload() for item in authority_input.items], "frozen v2 item/ownership integrity mismatch")
    return True


def freeze_exchange_stock_authority_input(
    authority_input: ExchangeStockAuthorityInput, *,
    connection_factory: Callable[[], Any] | None = None,
) -> ExchangeStockAuthorityInput:
    """Persist a complete v2 input in the shared immutable audit family.

    Schema expansion is deliberately a separate operator action. Invalid input
    fails before a connection is acquired and never creates rejected fake captures.
    """
    _validate_input(authority_input)
    reject_in_strict_public_read("stock_reference_authority_v2:freeze")
    connection = (connection_factory or _acquire_connection)()
    try:
        _require_transactional_connection(connection)
        with connection.cursor(row_factory=dict_row) as cursor:
            acquire_stock_fact_publication_lock(cursor)
            if _verify_frozen(cursor, authority_input, required=False):
                connection.rollback()
                return authority_input
            capture = json.loads(authority_input._capture_json)
            counts = {part["partition_id"]: part["accepted_row_count"] for part in capture["partitions"]}
            cursor.execute("""insert into audit.stock_authority_input
                (input_id, provider, source_refreshed_at, fresh_through, content_sha256,
                 request_status, shard_counts, candidate_count, format_version, scope, contract_version, details)
                values (%s,%s,%s,%s,%s,'accepted',%s,%s,%s,%s,%s,%s)""",
                (authority_input.input_id, PROVIDER, authority_input.source_refreshed_at_utc,
                 authority_input.fresh_through, authority_input.content_sha256, Jsonb(counts),
                 len(authority_input.items), FORMAT_VERSION, Jsonb(authority_input.scope.to_payload()),
                 CONTRACT_VERSION, Jsonb(authority_input.to_payload())))
            cursor.executemany("""insert into audit.stock_authority_input_item
                (input_id, market, code, name, industry, listing_board, listed_date,
                 delisted_date, area, list_status, owned_fields, details)
                values (%s,%s,%s,%s,%s,%s,nullif(%s,'')::date,nullif(%s,'')::date,%s,%s,%s,%s)""",
                [(authority_input.input_id, item.market, item.code, item.name, item.industry,
                  item.listing_board, item.listed_date, item.delisted_date, item.area, item.list_status,
                  Jsonb(list(item.owned_fields)), Jsonb(item.to_payload())) for item in authority_input.items])
        connection.commit()
        return authority_input
    except Exception:
        connection.rollback()
        raise
    finally:
        if connection_factory is None:
            _release_connection(connection)


_REFERENCE_FIELDS = ("market", "code", "name", "industry", "listing_board", "listed_date",
                     "delisted_date", "area", "identity_status", "identity_source",
                     "authority_provider", "authority_input_id", "authority_verified_at", "board_type")


def _reference(row: Mapping[str, object]) -> dict[str, object]:
    result = {}
    for field in _REFERENCE_FIELDS:
        value = row.get(field)
        if isinstance(value, datetime):
            value = value.astimezone(UTC).isoformat()
        elif isinstance(value, date):
            value = value.isoformat()
        result[field] = value
    return result


@dataclass(frozen=True)
class ExchangeStockReferenceReconciliationResult:
    status: str
    accepted: bool
    run_key: str
    input_id: str
    scope: ExchangeAuthorityScope
    candidate_count: int
    existing_count: int
    provisional_count: int
    inserted_count: int
    promoted_count: int
    renamed_count: int
    missing_count: int
    conflict_count: int
    normalized_output_sha256: str
    audit_content_sha256: str
    _details_json: str

    @property
    def field_actions(self) -> tuple[dict[str, object], ...]:
        return tuple(json.loads(self._details_json)["field_actions"])

    def to_payload(self) -> dict[str, object]:
        return {key: getattr(self, key) for key in (
            "status", "accepted", "run_key", "input_id", "candidate_count", "existing_count",
            "provisional_count", "inserted_count", "promoted_count", "renamed_count", "missing_count",
            "conflict_count", "normalized_output_sha256", "audit_content_sha256")} | {
                "scope": self.scope.to_payload(), "field_actions": list(self.field_actions)}


def _source_reference(input_id: str, provider: str, market: str, code: str,
                      field: str, value: object) -> dict[str, object]:
    return {"kind": "authority_item", "input_id": input_id, "provider": provider,
            "market": market, "code": code, "field": field, "value": value}


def _load_field_sources(cursor: Any, existing: list[dict]) -> dict[tuple[str, str, str], dict]:
    """Prove metadata ownership separately from the row's current identity owner."""
    input_ids = sorted({row["authority_input_id"] for row in existing if row["authority_input_id"]})
    if not input_ids:
        return {}
    # to_jsonb keeps dry-run usable on an installed v1 schema without adding DDL.
    cursor.execute("""select item.input_id, item.market, item.code, item.industry, item.area,
        item.listing_board, item.list_status, item.delisted_date,
        to_jsonb(item)->'owned_fields' as owned_fields,
        parent.provider, to_jsonb(parent)->>'format_version' as format_version
        from audit.stock_authority_input_item item
        join audit.stock_authority_input parent using (input_id)
        where item.input_id = any(%s) and parent.request_status = 'accepted'
          and ((parent.provider = 'tushare' and to_jsonb(parent)->>'format_version' is null)
            or (parent.provider = 'exchange_official'
                and to_jsonb(parent)->>'format_version' = 'markethub-stock-authority-bundle-v2'))""", (input_ids,))
    items = {(row["input_id"], row["market"], row["code"]): row for row in cursor.fetchall()}
    cursor.execute("""select input_id, to_jsonb(reconciliation)->'details' as details
        from audit.stock_reference_reconciliation reconciliation
        where input_id = any(%s) order by committed_at desc, run_key desc""", (input_ids,))
    histories: dict[str, list[dict]] = {}
    for row in cursor.fetchall():
        if isinstance(row.get("details"), dict):
            histories.setdefault(row["input_id"], []).append(row["details"])
    sources = {}
    for stock in existing:
        input_id, market, code = stock["authority_input_id"], stock["market"], stock["code"]
        item = items.get((input_id, market, code))
        if item is None or item["provider"] != stock["authority_provider"]:
            continue
        expected_source = "tushare_catalog" if item["provider"] == "tushare" else "exchange_official_catalog"
        if stock["identity_source"] != expected_source:
            continue
        # A prior accepted D is historical lifecycle evidence even when legacy
        # normalization had no termination date. It proves no optional field.
        if stock["identity_status"] == "authoritative":
            sources[(market, code, "list_status")] = _source_reference(
                input_id, item["provider"], market, code, "list_status", item["list_status"])
            termination = item["delisted_date"]
            if isinstance(termination, date):
                termination = termination.isoformat()
            sources[(market, code, "delisted_date")] = _source_reference(
                input_id, item["provider"], market, code, "delisted_date", termination)
        for field in _OPTIONAL:
            key = market, code, field
            source_field = "listing_board" if field == "board_type" else field
            legacy = item["format_version"] is None and item["provider"] == "tushare"
            owned = legacy or (item["format_version"] == FORMAT_VERSION and source_field in (item["owned_fields"] or []))
            if owned and item.get(source_field) == stock[field]:
                sources[key] = _source_reference(input_id, item["provider"], market, code, source_field, stock[field])
                continue
            if item["format_version"] != FORMAT_VERSION:
                continue
            for history in histories.get(input_id, []):
                found = next((entry for entry in history.get("field_actions", [])
                              if entry.get("market") == market and entry.get("code") == code
                              and entry.get("field") == field and entry.get("after") == stock[field]), None)
                if found is not None:
                    source = found.get("source_reference")
                    if isinstance(source, dict):
                        sources[key] = source
                    break
    return sources


def _plan(authority_input: ExchangeStockAuthorityInput, existing: list[dict], sources: dict) -> tuple[dict, list[dict], list[dict]]:
    before = {(row["market"], row["code"]): row for row in existing}
    incoming = {(item.market, item.code): item for item in authority_input.items}
    counts = {"candidate_count": len(incoming), "existing_count": len(existing),
              "inserted_count": sum(key not in before for key in incoming),
              "promoted_count": sum(key in before and before[key]["identity_status"] == "provisional" for key in incoming),
              "renamed_count": sum(key in before and before[key]["identity_status"] == "authoritative"
                                   and before[key]["name"] != item.name for key, item in incoming.items()),
              "missing_count": sum(key not in incoming and row["identity_status"] == "authoritative" for key, row in before.items()),
              "provisional_count": sum(key not in incoming and row["identity_status"] == "provisional" for key, row in before.items()),
              "conflict_count": 0}
    output = dict(before)
    actions = []
    verified_at = authority_input.source_refreshed_at_utc.isoformat()
    for key, item in incoming.items():
        old = before.get(key)
        # No resurrection contract exists in phase1. Direct current membership and
        # an owned-empty termination date cannot erase validated historical D.
        prior_status = sources.get((*key, "list_status"), {}).get("value")
        prior_termination = sources.get((*key, "delisted_date"), {}).get("value") if prior_status == "D" else None
        known_termination = (old["delisted_date"] or prior_termination) if old else None
        if old and old["identity_status"] == "authoritative" and (known_termination or prior_status == "D"):
            if item.list_status != "D" or (known_termination and known_termination != item.delisted_date):
                counts["conflict_count"] += 1
        effective = dict(old) if old else {field: (None if field in {"listed_date", "delisted_date", "authority_input_id", "authority_verified_at", "authority_provider"} else "")
                                         for field in _REFERENCE_FIELDS}
        for field in _IDENTITY - {"list_status"}:
            value = getattr(item, field)
            effective[field] = value or None if field in {"listed_date", "delisted_date"} else value
        effective.update(identity_status="authoritative", identity_source="exchange_official_catalog",
                         authority_provider=PROVIDER, authority_input_id=authority_input.input_id,
                         authority_verified_at=verified_at)
        for field in _OPTIONAL:
            prior_value = old[field] if old else None
            prior_source = sources.get((*key, field), {"kind": "unknown"})
            source_field = "listing_board" if field == "board_type" else field
            owned = source_field in item.owned_fields
            if owned:
                effective[field] = getattr(item, source_field)
                source = _source_reference(authority_input.input_id, PROVIDER, *key, source_field, effective[field])
            else:
                source = prior_source
            actions.append({"market": item.market, "code": item.code, "field": field,
                            "before": prior_value, "after": effective[field],
                            "action": "updated" if owned else "preserved",
                            "prior_authority_input_id": old["authority_input_id"] if old else None,
                            "before_source_reference": prior_source, "source_reference": source})
        output[key] = effective
    return counts, [output[key] for key in sorted(output)], actions


def _run_key(authority_input: ExchangeStockAuthorityInput, requested: str) -> str:
    _require(isinstance(requested, str), "v2 run_key must be text")
    prefix = f"v2:{PROVIDER}:{','.join(authority_input.scope.exchanges)}:"
    if requested.startswith(prefix):
        return requested
    return prefix + (requested.strip() or authority_input.input_id)


def _replay(row: dict, authority_input: ExchangeStockAuthorityInput, actual_key: str) -> ExchangeStockReferenceReconciliationResult:
    _require(row["input_id"] == authority_input.input_id and row["input_sha256"] == authority_input.content_sha256
             and row["format_version"] == FORMAT_VERSION and row["provider"] == PROVIDER
             and row["scope"] == authority_input.scope.to_payload() and row["contract_version"] == CONTRACT_VERSION,
             "v2 reconciliation run key/input/scope conflict")
    details = row["details"]
    _require(isinstance(details, dict) and _hash(details) == row["audit_content_sha256"], "v2 reconciliation audit integrity mismatch")
    counts = {field: row[field] for field in ("candidate_count", "existing_count", "provisional_count", "inserted_count",
                                              "promoted_count", "renamed_count", "missing_count", "conflict_count")}
    return ExchangeStockReferenceReconciliationResult("idempotent", True, actual_key, authority_input.input_id,
            authority_input.scope, **counts, normalized_output_sha256=row["normalized_output_sha256"],
            audit_content_sha256=row["audit_content_sha256"], _details_json=_json(details))


def reconcile_exchange_stock_authority_input(
    authority_input: ExchangeStockAuthorityInput, *, run_key: str = "",
    connection_factory: Callable[[], Any] | None = None, dry_run: bool = False,
) -> ExchangeStockReferenceReconciliationResult:
    """Preview or atomically apply an exact scoped input, preserving field lineage.

    Preview is a repeatable-read read-only transaction with zero DDL/writes, and
    accepts an unfrozen input. Apply requires separately migrated/frozen evidence.
    """
    _validate_input(authority_input)
    _require(type(dry_run) is bool, "dry_run must be boolean")
    if not dry_run:
        reject_in_strict_public_read("stock_reference_authority_v2:reconcile")
    actual_key = _run_key(authority_input, run_key)
    connection = (connection_factory or _acquire_connection)()
    try:
        _require_transactional_connection(connection)
        with connection.cursor(row_factory=dict_row) as cursor:
            if dry_run:
                cursor.execute("set transaction isolation level repeatable read read only")
            else:
                acquire_stock_fact_publication_lock(cursor)
                cursor.execute("select * from audit.stock_reference_reconciliation where run_key = %s", (actual_key,))
                prior = cursor.fetchone()
                if prior is not None:
                    _verify_frozen(cursor, authority_input, required=True)
                    result = _replay(prior, authority_input, actual_key)
                    connection.rollback()
                    return result
                _verify_frozen(cursor, authority_input, required=True)
            cursor.execute("select " + ", ".join(_REFERENCE_FIELDS) + " from ref.stock where market = any(%s) order by market, code"
                           + ("" if dry_run else " for update"), (list(authority_input.scope.exchanges),))
            existing = [_reference(row) for row in cursor.fetchall()]
            _require(all(row["market"] in authority_input.scope.exchanges for row in existing), "database returned out-of-scope rows")
            sources = _load_field_sources(cursor, existing)
            counts, output, actions = _plan(authority_input, existing, sources)
            output_hash = _hash({"format_version": "scoped-stock-effective-output-v2",
                                 "scope": authority_input.scope.to_payload(), "rows": output,
                                 "field_actions": actions})
            details = {"format_version": "scoped-stock-reconciliation-v2", "run_key": actual_key,
                       "provider": PROVIDER, "contract_version": CONTRACT_VERSION,
                       "input_id": authority_input.input_id, "input_sha256": authority_input.content_sha256,
                       "scope": authority_input.scope.to_payload(), "fresh_through": authority_input.fresh_through.isoformat(),
                       **counts, "normalized_output_sha256": output_hash, "field_actions": actions, "effective_output": output}
            audit_hash = _hash(details)
            accepted = counts["missing_count"] == counts["conflict_count"] == 0
            if not dry_run:
                _require(accepted, f"scoped authority unresolved evidence: missing={counts['missing_count']} conflicts={counts['conflict_count']}")
                _apply_scoped_rows(cursor, authority_input, output)
                cursor.execute("select " + ", ".join(_REFERENCE_FIELDS)
                               + " from ref.stock where market = any(%s) order by market, code",
                               (list(authority_input.scope.exchanges),))
                _require([_reference(row) for row in cursor.fetchall()] == output,
                         "scoped effective output differs from planned audited output")
                cursor.execute("""insert into audit.stock_reference_reconciliation
                    (run_key,input_id,provider,input_sha256,fresh_through,candidate_count,existing_count,
                     provisional_count,inserted_count,promoted_count,renamed_count,missing_count,conflict_count,
                     transaction_result,normalized_output_sha256,audit_content_sha256,format_version,scope,contract_version,details)
                    values (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,'committed',%s,%s,%s,%s,%s,%s)""",
                    (actual_key, authority_input.input_id, PROVIDER, authority_input.content_sha256,
                     authority_input.fresh_through, *(counts[key] for key in ("candidate_count", "existing_count",
                     "provisional_count", "inserted_count", "promoted_count", "renamed_count", "missing_count", "conflict_count")),
                     output_hash, audit_hash, FORMAT_VERSION, Jsonb(authority_input.scope.to_payload()), CONTRACT_VERSION, Jsonb(details)))
        if dry_run:
            connection.rollback()
        else:
            connection.commit()
        return ExchangeStockReferenceReconciliationResult("dry_run" if dry_run else "committed", accepted,
                actual_key, authority_input.input_id, authority_input.scope, **counts,
                normalized_output_sha256=output_hash, audit_content_sha256=audit_hash, _details_json=_json(details))
    except Exception:
        connection.rollback()
        raise
    finally:
        if connection_factory is None:
            _release_connection(connection)


def _apply_scoped_rows(cursor: Any, authority_input: ExchangeStockAuthorityInput, output: list[dict]) -> None:
    incoming = {(item.market, item.code): item for item in authority_input.items}
    for row in output:
        item = incoming.get((row["market"], row["code"]))
        if item is None:
            continue
        # The optional assignments are selected by the explicit ownership mask.
        # Preserved values are never assigned by an UPDATE, even if equal today.
        assignments = ["name = excluded.name", "listed_date = excluded.listed_date", "delisted_date = excluded.delisted_date",
                       "identity_status = excluded.identity_status", "identity_source = excluded.identity_source",
                       "authority_provider = excluded.authority_provider", "authority_input_id = excluded.authority_input_id",
                       "authority_verified_at = excluded.authority_verified_at", "updated_at = now()"]
        if "listing_board" in item.owned_fields:
            assignments.extend(("listing_board = excluded.listing_board", "board_type = excluded.board_type"))
        cursor.execute("insert into ref.stock (" + ",".join(_REFERENCE_FIELDS) + ") values ("
                       + ",".join(["%s"] * len(_REFERENCE_FIELDS)) + ") on conflict (market,code) do update set "
                       + ",".join(assignments), tuple(row[field] for field in _REFERENCE_FIELDS))


def _require_transactional_connection(connection: Any) -> None:
    _require(getattr(connection, "autocommit", False) is False,
             "v2 authority requires autocommit=False for atomic transactions")
