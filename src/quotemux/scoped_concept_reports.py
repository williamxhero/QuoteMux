"""Load the canonical derived concept report and verify its coverage contract."""

from __future__ import annotations

import base64
import json
import re
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import date
from hashlib import sha256
from importlib import import_module
from importlib.metadata import Distribution, distribution
from importlib.util import find_spec
from math import isfinite
from pathlib import Path
from typing import Literal

from platform_models import BoardMoneyFlowItem, BoardQuoteItem

from quotemux.source_packages.manifest import SourcePackageManifest
from quotemux.stock_scope import STOCK_FINANCIAL_MARKET_SCOPE

ConceptReportKind = Literal["quotes", "money_flow"]
ConceptDayKey = tuple[str, str]
ConceptReportItem = BoardQuoteItem | BoardMoneyFlowItem

_REPORT_FIELDS = {"market_scope", "items", "expected_keys", "missing_keys", "coverage"}
_COVERAGE_FIELDS = {
    "trade_date", "concept_id", "expected_members", "observed_members", "missing_members",
    "missing_fields",
}
_HANDLERS = {
    "quotes": ("concepts.quotes.daily", "get_shsz_concept_daily_report"),
    "money_flow": ("concepts.indicators.money_flow", "get_shsz_concept_money_flow_report"),
}
_QUOTE_FIELDS = ("amount", "pct_chg", "volume")
_FLOW_FIELDS = ("inflow", "outflow", "net_inflow")
_CONCEPT_ID = re.compile(r"C[0-9]+")
_REPORT_MODULE = "quotemux_packages.derived_core.concept_reports"
_MODULE_FILES = (
    ("quotemux_packages", "quotemux_packages/__init__.py"),
    ("quotemux_packages.derived_core", "quotemux_packages/derived_core/__init__.py"),
    (_REPORT_MODULE, "quotemux_packages/derived_core/concept_reports.py"),
)


class ScopedConceptReportUnavailable(RuntimeError):
    """The required local report is unavailable or could not be validated."""


@dataclass(frozen=True)
class ScopedConceptReport:
    items: tuple[ConceptReportItem, ...]
    expected_keys: tuple[ConceptDayKey, ...]
    missing_keys: tuple[ConceptDayKey, ...]


def _iso_date(value: object) -> str:
    if (
        not isinstance(value, str)
        or len(value) != 10
        or date.fromisoformat(value).isoformat() != value
    ):
        raise ValueError("expected an ISO trade date")
    return value


def _sequence(value: object) -> list[object] | tuple[object, ...]:
    if not isinstance(value, (list, tuple)):
        raise ValueError("expected a report sequence")
    return value


@dataclass(frozen=True)
class _ReportRequest:
    ids: frozenset[str]
    start_date: str
    end_date: str

    def key(self, raw_date: object, raw_id: object) -> ConceptDayKey:
        trade_date = _iso_date(raw_date)
        if not self.start_date <= trade_date <= self.end_date:
            raise ValueError("concept report date is outside the request")
        if not isinstance(raw_id, str) or _CONCEPT_ID.fullmatch(raw_id) is None:
            raise ValueError("concept report returned a noncanonical concept ID")
        if self.ids and raw_id not in self.ids:
            raise ValueError("concept report returned an unrequested concept ID")
        return trade_date, raw_id

    def keys(self, values: object) -> tuple[ConceptDayKey, ...]:
        keys = tuple(self.key(*_sequence(pair)) for pair in _sequence(values))
        if keys != tuple(sorted(set(keys))):
            raise ValueError("concept report keys must be ordered and unique")
        return keys


def _request(concept_ids: Sequence[str], start_date: str, end_date: str) -> _ReportRequest:
    if not isinstance(concept_ids, Sequence) or isinstance(concept_ids, (str, bytes)):
        raise ValueError("concept IDs must be a sequence")
    if any(not isinstance(value, str) for value in concept_ids):
        raise ValueError("concept IDs must be strings")
    ids = frozenset(value.strip().upper() for value in concept_ids)
    if any(_CONCEPT_ID.fullmatch(value) is None for value in ids):
        raise ValueError("concept requests require canonical IDs")
    start_date, end_date = _iso_date(start_date), _iso_date(end_date)
    if start_date > end_date:
        raise ValueError("concept report date range is reversed")
    return _ReportRequest(ids, start_date, end_date)


@dataclass(frozen=True)
class _Coverage:
    observed: int
    missing: int
    fields: frozenset[str]


def _coverage(
    raw_coverage: object, request: _ReportRequest, *, money_flow: bool
) -> dict[ConceptDayKey, _Coverage]:
    fields = {"calendar", *_FLOW_FIELDS} if money_flow else {"calendar", "close", *_QUOTE_FIELDS}
    coverage = {}
    for row in _sequence(raw_coverage):
        if not isinstance(row, Mapping) or set(row) != _COVERAGE_FIELDS:
            raise ValueError("concept report coverage fields are invalid")
        key = request.key(row["trade_date"], row["concept_id"])
        if key in coverage:
            raise ValueError("concept report repeats coverage for a day and concept")
        expected = row["expected_members"]
        observed = row["observed_members"]
        missing = row["missing_members"]
        if not all(type(count) is int for count in (expected, observed, missing)):
            raise ValueError("concept report coverage counts must be integers")
        if expected < 1 or not 0 <= observed <= expected or missing != expected - observed:
            raise ValueError("concept report coverage counts disagree")
        values = _sequence(row["missing_fields"])
        if (
            any(not isinstance(value, str) or value not in fields for value in values)
            or len(values) != len(set(values))
        ):
            raise ValueError("concept report contains invalid missing fields")
        if ("calendar" in values and missing == 0) or (missing != 0 and not values):
            raise ValueError("concept report missing members disagree with missing fields")
        coverage[key] = _Coverage(observed, missing, frozenset(values))
    return coverage


def _item_key_and_fields(
    item: object, request: _ReportRequest, *, money_flow: bool
) -> tuple[ConceptDayKey, frozenset[str]]:
    if money_flow and isinstance(item, BoardMoneyFlowItem) and item.scope == "concept":
        key = request.key(item.trade_date, item.board_code)
        fields = _FLOW_FIELDS
        if item.inflow is None and item.outflow is None and item.net_inflow is None:
            raise ValueError("concept money flow item has no values")
    elif not money_flow and isinstance(item, BoardQuoteItem) and item.freq == "1d":
        key = request.key(item.trade_time, item.board_code)
        fields = _QUOTE_FIELDS
        if any(
            getattr(item, field) is not None
            for field in ("open", "high", "low", "close", "pre_close", "change")
        ):
            raise ValueError("concept quote report returned unsupported price levels")
        if item.amount is None or item.amount <= 0 or (item.volume is not None and item.volume < 0):
            raise ValueError("concept quote liquidity is invalid")
    else:
        raise ValueError("concept report item has an unexpected model or scope")

    values = {field: getattr(item, field) for field in fields}
    if any(
        value is not None and (type(value) not in (int, float) or not isfinite(value))
        for value in values.values()
    ):
        raise ValueError("concept report item contains a non-finite or invalid value")
    return key, frozenset(field for field, value in values.items() if value is None)


def _validated_report(
    raw: object, request: _ReportRequest, *, money_flow: bool
) -> ScopedConceptReport:
    if not isinstance(raw, Mapping) or set(raw) != _REPORT_FIELDS:
        raise ValueError("concept report fields are invalid")
    if raw["market_scope"] != STOCK_FINANCIAL_MARKET_SCOPE:
        raise ValueError("concept report scope is not Shanghai and Shenzhen")
    expected = request.keys(raw["expected_keys"])
    missing = request.keys(raw["missing_keys"])
    coverage = _coverage(raw["coverage"], request, money_flow=money_flow)
    if set(expected) != coverage.keys() or set(missing) != {
        key for key, counts in coverage.items() if counts.missing or counts.fields
    }:
        raise ValueError("concept report coverage and expected or missing keys disagree")

    items = {}
    for item in _sequence(raw["items"]):
        key, empty_fields = _item_key_and_fields(item, request, money_flow=money_flow)
        if key in items or key not in coverage:
            raise ValueError("concept report has duplicate or unproven items")
        counts = coverage[key]
        if counts.observed == 0 or not empty_fields.issubset(counts.fields):
            raise ValueError("concept report item fields disagree with coverage")
        items[key] = item
    if set(expected).difference(missing, items):
        raise ValueError("concept report is missing an item marked complete")
    ordered_items = tuple(items[key] for key in expected if key in items)
    return ScopedConceptReport(ordered_items, expected, missing)


def _installed_wheel_file(package: Distribution, relative_path: str) -> tuple[Path, bytes]:
    files = package.files or ()
    record = next((entry for entry in files if entry.as_posix() == relative_path), None)
    if record is None or record.hash is None or record.hash.mode != "sha256":
        raise ValueError("local concept report file has no installed wheel digest")
    path = Path(package.locate_file(record)).resolve(strict=True)
    content = path.read_bytes()
    digest = base64.urlsafe_b64encode(sha256(content).digest()).rstrip(b"=").decode("ascii")
    if digest != record.hash.value:
        raise ValueError("local concept report file differs from the installed wheel record")
    return path, content


def _installed_report_handler(capability: str, handler_name: str) -> Callable[..., object]:
    # The two local reports run inside the caller's strict read boundary. No generic package
    # handler resolution or worker provisioning is permitted in this path.
    package = distribution("quotemux-packages")
    manifest_file = "quotemux_packages/derived_core/quotemux_package.json"
    _, manifest_bytes = _installed_wheel_file(package, manifest_file)
    manifest = SourcePackageManifest.from_dict(json.loads(manifest_bytes))
    if manifest.package_id != "derived_core" or manifest.origin != "builtin":
        raise ValueError("required built-in concept report package is missing")
    if manifest.capability_support_level(capability) != "derived":
        raise ValueError("required local derived capability is missing")
    if manifest.get_handler_target(handler_name) != f"{_REPORT_MODULE}:{handler_name}":
        raise ValueError("unexpected target for the scoped concept report")

    for module_name, relative_path in _MODULE_FILES:
        path, _ = _installed_wheel_file(package, relative_path)
        spec = find_spec(module_name)
        if spec is None or spec.origin is None or Path(spec.origin).resolve() != path:
            raise ValueError("local concept report module is shadowed or missing")
        module = import_module(module_name)

    handler = getattr(module, handler_name)
    if not callable(handler) or getattr(handler, "__module__", None) != _REPORT_MODULE:
        raise ValueError("required local concept report handler is missing")
    return handler


def load_scoped_concept_report(
    kind: ConceptReportKind, concept_ids: Sequence[str], start_date: str, end_date: str
) -> ScopedConceptReport:
    """Load one local concept report without falling back to board providers or cached totals."""
    try:
        capability, handler_name = _HANDLERS[kind]
        request = _request(concept_ids, start_date, end_date)
        handler = _installed_report_handler(capability, handler_name)
        raw = handler(sorted(request.ids), request.start_date, request.end_date)
        return _validated_report(raw, request, money_flow=kind == "money_flow")
    except Exception as exc:
        raise ScopedConceptReportUnavailable(
            f"local scoped concept {kind} report is unavailable: {exc}"
        ) from exc
