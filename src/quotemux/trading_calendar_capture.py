"""Capture separately approved SHSE and SZSE trading calendars without fallback."""

from __future__ import annotations

import hashlib
import json
import re
from collections import Counter
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import date, datetime, time, timedelta, timezone
from typing import Any

from psycopg.pq import PipelineStatus, TransactionStatus
from psycopg.rows import tuple_row
from psycopg.types.json import Jsonb

from quotemux.infra.db.client import _acquire_connection, _drop_connection, _release_connection
from quotemux.source_packages.registry import get_default_source_package_registry
from quotemux.strict_read import reject_in_strict_public_read

CALENDAR_AUTHORITY = "exchange_official"
CALENDAR_AUTHORITY_KEY = "calendar_authority"
MARKETS = ("SHSE", "SZSE")
_REPORT_FORMAT = "quotemux-exchange-calendar-report-v1"
_REPORT_KEYS = {
    "format",
    "exchange",
    "year",
    "approval_sha256",
    "annual_notice_sha256",
    "reviewed_through",
    "reviewed_at_utc",
    "rows",
}
_REQUEST_KEYS = {
    "exchange",
    "start_date",
    "end_date",
    "is_open",
    CALENDAR_AUTHORITY_KEY,
    "required",
}
_SHA256 = re.compile(r"[0-9a-f]{64}")
_SHANGHAI = timezone(timedelta(hours=8))

_RECEIPT_TABLE = """
    create table public.capability_capture_calendar_receipts (
        approval_sha256 text primary key check (approval_sha256 ~ '^[0-9a-f]{64}$'),
        exchange text not null check (exchange in ('SHSE', 'SZSE')),
        trade_year integer not null,
        annual_notice_sha256 text not null check (annual_notice_sha256 ~ '^[0-9a-f]{64}$'),
        report_sha256 text not null check (report_sha256 ~ '^[0-9a-f]{64}$'),
        reviewed_at_utc timestamptz not null,
        report jsonb not null
    )
"""

_UPSERT = """
    insert into ref.trade_calendar as stored (exchange, trade_date, is_open)
    select facts.exchange, facts.trade_date, facts.is_open
    from unnest(%s::text[], %s::date[], %s::boolean[]) as facts(exchange, trade_date, is_open)
    order by facts.exchange, facts.trade_date
    on conflict (exchange, trade_date) do update set is_open = excluded.is_open
    where stored.is_open is distinct from excluded.is_open
    returning exchange
"""

_READ_YEAR = """
    select exchange, trade_date, is_open from only ref.trade_calendar
    where exchange in ('SHSE', 'SZSE') and trade_date between %s and %s
    order by exchange, trade_date
"""


@dataclass(frozen=True)
class CalendarYearRequest:
    year: int
    required: bool
    identities: tuple[dict[str, object], dict[str, object]]


@dataclass(frozen=True)
class CalendarYearResult:
    receipts: tuple[dict[str, object], ...] = ()
    unavailable_markets: tuple[str, ...] = ()


def calendar_request_identity(market: str, year: int, *, required: bool) -> dict[str, object]:
    return {
        "exchange": market,
        "start_date": date(year, 1, 1).isoformat(),
        "end_date": date(year, 12, 31).isoformat(),
        "is_open": None,
        CALENDAR_AUTHORITY_KEY: CALENDAR_AUTHORITY,
        "required": required,
    }


def calendar_year_requests(
    identities: Sequence[dict[str, object]],
) -> tuple[CalendarYearRequest, ...]:
    """Reject mixed, incomplete or re-ordered plans before any database mutation."""
    if not identities or len(identities) % len(MARKETS):
        raise ValueError(
            "official calendar plan requires a Shanghai and Shenzhen pair for each year"
        )
    first_year = _day(identities[0].get("start_date")).year
    groups = []
    for index in range(0, len(identities), len(MARKETS)):
        year = first_year + index // len(MARKETS)
        required = index == 0
        pair = identities[index : index + len(MARKETS)]
        for market, identity in zip(MARKETS, pair, strict=True):
            expected = calendar_request_identity(market, year, required=required)
            if (
                set(identity) != _REQUEST_KEYS
                or type(identity["required"]) is not bool
                or identity != expected
            ):
                raise ValueError(
                    "official calendar plan has an invalid exchange, range, source or required year"
                )
        groups.append(CalendarYearRequest(year, required, (pair[0], pair[1])))
    return tuple(groups)


def _day(value: object) -> date:
    if not isinstance(value, str):
        raise ValueError("official calendar dates must be ISO calendar dates")
    parsed = date.fromisoformat(value)
    if parsed.isoformat() != value:
        raise ValueError("official calendar dates must be ISO calendar dates")
    return parsed


def _sha(value: object) -> bool:
    return isinstance(value, str) and _SHA256.fullmatch(value) is not None


def _validate_report(raw: object, market: str, year: int, *, required: bool) -> dict[str, Any]:
    if not isinstance(raw, dict) or set(raw) != _REPORT_KEYS:
        raise ValueError("invalid official calendar report members")
    if (
        raw["format"] != _REPORT_FORMAT
        or raw["exchange"] != market
        or type(raw["year"]) is not int
        or raw["year"] != year
    ):
        raise ValueError("official calendar report market or year differs from its request")
    if not _sha(raw["approval_sha256"]) or not _sha(raw["annual_notice_sha256"]):
        raise ValueError("official calendar report has an invalid evidence SHA-256")
    observed = raw["reviewed_at_utc"]
    if not isinstance(observed, str) or "T" not in observed:
        raise ValueError("official calendar review time must be an ISO UTC timestamp")
    reviewed_at = datetime.fromisoformat(observed)
    if reviewed_at.utcoffset() != timedelta(0):
        raise ValueError("official calendar review time must be an ISO UTC timestamp")
    through = raw["reviewed_through"]
    if through is None:
        if required:
            raise ValueError("current-year official calendar has no reviewed through date")
    else:
        reviewed_through = _day(through)
        cutoff = datetime.combine(reviewed_through, time(15, 30), _SHANGHAI)
        if reviewed_through.year != year or cutoff > reviewed_at:
            raise ValueError(
                "official calendar reviewed through date exceeds its year or observation time"
            )

    rows = raw["rows"]
    first, last = date(year, 1, 1), date(year, 12, 31)
    if not isinstance(rows, list) or len(rows) != (last - first).days + 1:
        raise ValueError("official calendar rows do not cover the complete requested year")
    for offset, row in enumerate(rows):
        day = first + timedelta(days=offset)
        if (
            not isinstance(row, dict)
            or set(row) != {"exchange", "trade_date", "is_open"}
            or row["exchange"] != market
            or row["trade_date"] != day.isoformat()
            or type(row["is_open"]) is not bool
        ):
            raise ValueError(
                "official calendar rows contain an incorrect exchange, date, or status"
            )
    return raw


def _approval_unavailable(exc: Exception) -> bool:
    # The isolated worker preserves the exception class name in its error text.
    return (
        isinstance(exc, ValueError) and type(exc).__name__ == "CalendarApprovalUnavailable"
    ) or (isinstance(exc, RuntimeError) and str(exc).startswith("CalendarApprovalUnavailable: "))


def _digest(report: dict[str, Any]) -> str:
    encoded = json.dumps(
        report,
        sort_keys=True,
        ensure_ascii=False,
        separators=(",", ":"),
        allow_nan=False,
    ).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def _write_year(
    reports: tuple[dict[str, Any], dict[str, Any]], connection_factory: Callable[[], Any]
) -> tuple[dict[str, object], ...]:
    reject_in_strict_public_read("sql_write:official_trading_calendar")
    connection = connection_factory()
    if (
        connection.info.transaction_status != TransactionStatus.IDLE
        or connection.info.pipeline_status != PipelineStatus.OFF
    ):
        # This transaction belongs to the factory's caller. Leave custom connections intact.
        if connection_factory is _acquire_connection:
            _drop_connection(connection)
        raise ValueError("official calendar capture requires an idle connection outside a pipeline")
    try:
        with connection.transaction(), connection.cursor(row_factory=tuple_row) as cursor:
            # Read the committed calendar after competing writers release the table lock.
            cursor.execute("set transaction isolation level read committed")
            cursor.execute(
                "select pg_advisory_xact_lock(hashtext('quotemux:official-trading-calendar'))"
            )
            cursor.execute(
                "select to_regclass('public.capability_capture_calendar_receipts'), "
                "clock_timestamp()"
            )
            table, now = cursor.fetchone()
            if table is None:
                cursor.execute(_RECEIPT_TABLE)
                cursor.execute("""
                    create function public.reject_calendar_receipt_mutation() returns trigger
                    language plpgsql set search_path = pg_catalog as $$
                    begin
                        raise exception 'official calendar capture receipts are append-only';
                    end;
                    $$
                """)
                cursor.execute("""
                    create trigger capture_calendar_receipt_immutable
                    before update or delete or truncate
                    on public.capability_capture_calendar_receipts
                    for each statement execute function public.reject_calendar_receipt_mutation()
                """)
            # Validate the stored approval binding before making either market mutable.
            receipts = []
            for report in reports:
                digest = _digest(report)
                observed = datetime.fromisoformat(report["reviewed_at_utc"])
                cursor.execute(
                    """
                    select reviewed_at_utc, report->'rows'
                    from only public.capability_capture_calendar_receipts
                    where exchange = %s and trade_year = %s
                    order by reviewed_at_utc desc
                    limit 1
                """,
                    (report["exchange"], report["year"]),
                )
                latest = cursor.fetchone()
                if observed > now or (latest is not None and observed < latest[0]):
                    raise ValueError("official calendar observation is in the future or superseded")
                if latest is not None and observed == latest[0] and report["rows"] != latest[1]:
                    raise ValueError("equally recent official calendar observations disagree")
                fields = (
                    report["approval_sha256"],
                    report["exchange"],
                    report["year"],
                    report["annual_notice_sha256"],
                    digest,
                    observed,
                    Jsonb(report),
                )
                cursor.execute(
                    """
                    insert into public.capability_capture_calendar_receipts (
                        approval_sha256, exchange, trade_year, annual_notice_sha256,
                        report_sha256, reviewed_at_utc, report
                    ) values (%s, %s, %s, %s, %s, %s, %s)
                    on conflict (approval_sha256) do nothing
                """,
                    fields,
                )
                cursor.execute(
                    """
                    select exchange, trade_year, annual_notice_sha256, report_sha256,
                           reviewed_at_utc, report
                    from only public.capability_capture_calendar_receipts
                    where approval_sha256 = %s
                """,
                    (report["approval_sha256"],),
                )
                if cursor.fetchone() != (*fields[1:-1], report):
                    raise ValueError(
                        "stored official calendar receipt differs for the same approval"
                    )
                receipts.append(
                    {
                        "exchange": report["exchange"],
                        "year": report["year"],
                        "approval_sha256": report["approval_sha256"],
                        "annual_notice_sha256": report["annual_notice_sha256"],
                        "report_sha256": digest,
                        "reviewed_through": report["reviewed_through"],
                        "reviewed_at_utc": report["reviewed_at_utc"],
                        "row_count": len(report["rows"]),
                    }
                )
            facts = [
                (row["exchange"], _day(row["trade_date"]), row["is_open"])
                for report in reports
                for row in report["rows"]
            ]
            bounds = (facts[0][1], facts[-1][1])
            # Keep other calendar writers out between the comparison and the final readback.
            cursor.execute("lock table only ref.trade_calendar in share row exclusive mode")
            stored_facts = set(cursor.execute(_READ_YEAR, bounds).fetchall())
            changed_facts = [row for row in facts if row not in stored_facts]
            changed_rows: Counter[str] = Counter()
            if changed_facts:
                exchanges, days, values = map(list, zip(*changed_facts, strict=True))
                cursor.execute(_UPSERT, (exchanges, days, values))
                changed_rows.update(market for (market,) in cursor.fetchall())
            for receipt in receipts:
                receipt["changed_rows"] = changed_rows[receipt["exchange"]]
            if cursor.execute(_READ_YEAR, bounds).fetchall() != facts:
                raise ValueError("stored rows differ from the official calendar report")
        return tuple(receipts)
    finally:
        if connection_factory is _acquire_connection:
            _release_connection(connection)
        else:
            connection.close()


def capture_official_calendar_year(
    request: CalendarYearRequest,
    *,
    connection_factory: Callable[[], Any] = _acquire_connection,
) -> CalendarYearResult:
    handler = get_default_source_package_registry().get_handler(
        CALENDAR_AUTHORITY,
        "get_official_trading_calendar",
    )
    reports = []
    unavailable = []
    for market, identity in zip(MARKETS, request.identities, strict=True):
        try:
            raw = handler(market, identity["start_date"], identity["end_date"])
        except Exception as exc:
            if request.required or not _approval_unavailable(exc):
                raise
            unavailable.append(market)
            continue
        reports.append(_validate_report(raw, market, request.year, required=request.required))
    if unavailable:
        return CalendarYearResult(unavailable_markets=tuple(unavailable))

    first, second = reports
    if (
        first["approval_sha256"] == second["approval_sha256"]
        or first["annual_notice_sha256"] == second["annual_notice_sha256"]
    ):
        raise ValueError(
            "Shanghai and Shenzhen require distinct official calendar approvals and notices"
        )
    return CalendarYearResult(receipts=_write_year((first, second), connection_factory))
