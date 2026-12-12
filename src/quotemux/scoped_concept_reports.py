"""Load the canonical derived concept report and verify its coverage contract."""

from __future__ import annotations

import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import date
from math import isfinite
from typing import Literal, cast

from platform_models import BoardMoneyFlowItem, BoardQuoteItem

from quotemux.source_packages.installed_derived_core import (
    CONCEPT_MONEY_FLOW_FINANCE_REVIEW_DAY,
    load_installed_derived_core_handler,
)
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


class ScopedConceptReportUnavailable(RuntimeError):
    """The required local report is unavailable or could not be validated."""


@dataclass(frozen=True)
class ScopedConceptReport:
    items: tuple[ConceptReportItem, ...]
    expected_keys: tuple[ConceptDayKey, ...]
    missing_keys: tuple[ConceptDayKey, ...]
    excluded_concept_ids: tuple[str, ...] = ()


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
    raw: object, request: _ReportRequest, *, money_flow: bool, for_repair: bool = False,
) -> ScopedConceptReport:
    fields = _REPORT_FIELDS | {"excluded_concept_ids"} if for_repair else _REPORT_FIELDS
    if not isinstance(raw, Mapping) or set(raw) != fields:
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
    excluded = tuple(_sequence(raw["excluded_concept_ids"])) if for_repair else ()
    observed_ids = {concept_id for _, concept_id in expected}
    if any(not isinstance(value, str) or value not in request.ids or value in observed_ids for value in excluded):
        raise ValueError("concept repair exclusions disagree with requested or reported concepts")
    if excluded != tuple(sorted(set(excluded))):
        raise ValueError("concept repair exclusions must be ordered and unique")
    ordered_items = tuple(items[key] for key in expected if key in items)
    return ScopedConceptReport(ordered_items, expected, missing, cast(tuple[str, ...], excluded))


def load_scoped_concept_report(
    kind: ConceptReportKind,
    concept_ids: Sequence[str],
    start_date: str,
    end_date: str,
    *,
    for_repair: bool = False,
) -> ScopedConceptReport:
    """Load one local concept report without falling back to board providers or cached totals."""
    try:
        capability, handler_name = _HANDLERS[kind]
        if for_repair:
            if kind != "quotes":
                raise ValueError("only the daily quote report supports exact concept repairs")
            handler_name = "get_shsz_concept_daily_repair_report"
        request = _request(concept_ids, start_date, end_date)
        require_finance_review = (
            kind == "money_flow"
            and request.start_date <= CONCEPT_MONEY_FLOW_FINANCE_REVIEW_DAY <= request.end_date
        )
        handler = load_installed_derived_core_handler(
            capability, handler_name, require_money_flow_finance_review=require_finance_review
        )
        raw = handler(sorted(request.ids), request.start_date, request.end_date)
        return _validated_report(raw, request, money_flow=kind == "money_flow", for_repair=for_repair)
    except Exception as exc:
        raise ScopedConceptReportUnavailable(
            f"local scoped concept {kind} report is unavailable: {exc}"
        ) from exc
