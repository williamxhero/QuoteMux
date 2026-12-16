from __future__ import annotations

from dataclasses import dataclass, replace
from datetime import datetime, timedelta
import hashlib
import json
import math
import os
from typing import Callable, Protocol
from zoneinfo import ZoneInfo

from quotemux.infra.common import stock_market_name
from quotemux.infra.db import client as db_client
from quotemux.source_packages.registry import get_default_source_package_registry
from quotemux.stock_scope import (
    dated_bar_stock_condition,
    scoped_stock_code,
    scoped_stock_item_code,
)
from quotemux.strict_read import reject_in_strict_public_read


SHANGHAI = ZoneInfo("Asia/Shanghai")
_FACT_TABLES = {"1m": "stock_bar_1m", "30m": "stock_bar_30m"}
_SELECTED_OBSERVATION_MATCH = """
    observation.observation_version = selected.observation_version
    and (observation.market, observation.code, observation.freq, observation.interval_start, observation.provider)
      = (selected.market, selected.code, selected.freq, selected.interval_start, selected.provider)
"""
_SELECTED_OBSERVATION_JOIN = f"join live.stock_bar_observation observation on {_SELECTED_OBSERVATION_MATCH}"


def _dated_bar(alias: str) -> str:
    return dated_bar_stock_condition(alias, f"({alias}.interval_start at time zone 'Asia/Shanghai')::date")


_DATED_SELECTION = _dated_bar("selected")


class LiveBarPersistenceError(RuntimeError):
    """The current Bar was not committed, so it must never be returned."""


@dataclass(frozen=True)
class CurrentBarRequest:
    codes: tuple[str, ...]
    effective_now: datetime
    freq: str = "1m"


@dataclass(frozen=True)
class CurrentBarNodeAttempt:
    code: str
    server: str
    outcome: str
    detail: str = ""
    provider: str = "mootdx"


@dataclass(frozen=True)
class NativeCurrentStockBar:
    code: str
    interval_start: datetime
    native_trade_time: str
    open: float
    high: float
    low: float
    close: float
    volume: int
    amount: float
    unit_conversion: str
    provider: str = "mootdx"
    freq: str = "1m"


@dataclass(frozen=True)
class ProviderCurrentBarsResult:
    bars: tuple[NativeCurrentStockBar, ...]
    attempts: tuple[CurrentBarNodeAttempt, ...]
    diagnostics: tuple[dict[str, object], ...] = ()


@dataclass(frozen=True)
class CurrentBarStagingResult:
    observation_version: str
    selected_at: datetime


@dataclass(frozen=True)
class CurrentBarFinalizationCandidate:
    market: str
    code: str
    interval_start: datetime
    freq: str = "1m"


@dataclass(frozen=True)
class FinalizedCorrectionCandidate:
    market: str
    code: str
    interval_start: datetime
    freq: str
    provider: str


@dataclass(frozen=True)
class CurrentStockBarItem:
    code: str
    market: str
    interval_start: datetime
    interval_end: datetime
    open: float
    high: float
    low: float
    close: float
    volume: int
    amount: float
    observed_at: datetime
    provider: str
    observation_version: str
    source_semantics: str = "native"
    is_final: bool = False
    selection_reason: str = "provider_priority"
    freq: str = "1m"

    def to_dict(self) -> dict[str, object]:
        return {
            "code": self.code,
            "market": self.market,
            "trade_time": self.interval_start.isoformat(),
            "freq": self.freq,
            "open": self.open,
            "high": self.high,
            "low": self.low,
            "close": self.close,
            "volume": self.volume,
            "amount": self.amount,
            "adjust": "none",
            "is_suspended": False,
            "is_st": False,
            "interval_start": self.interval_start.isoformat(),
            "interval_end": self.interval_end.isoformat(),
            "is_final": self.is_final,
            "observed_at": self.observed_at.isoformat(),
            "last_trade_at": self.interval_start.isoformat(),
            "provider": self.provider,
            "source_semantics": self.source_semantics,
            "observation_version": self.observation_version,
            # This result is returned directly after its staging transaction;
            # cache-age calculation is deliberately a later gateway concern.
            "freshness_ms": 0,
            "degraded": False,
            "market_status": "trading",
        }


@dataclass(frozen=True)
class LiveIngestResult:
    items: tuple[CurrentStockBarItem, ...]
    attempts: tuple[CurrentBarNodeAttempt, ...]
    errors: tuple[dict[str, str], ...]
    diagnostics: tuple[dict[str, object], ...] = ()

    def to_dict(self) -> dict[str, object]:
        return {
            "items": [item.to_dict() for item in self.items],
            "attempts": [attempt.__dict__ for attempt in self.attempts],
            "errors": list(self.errors),
            "diagnostics": list(self.diagnostics),
        }


class CurrentBarProvider(Protocol):
    def fetch(self, codes: tuple[str, ...], effective_now: datetime, freq: str = "1m") -> ProviderCurrentBarsResult: ...


class CurrentBarStore(Protocol):
    def stage(
        self,
        bar: NativeCurrentStockBar,
        observed_at: datetime,
        attempts: tuple[CurrentBarNodeAttempt, ...],
    ) -> CurrentBarStagingResult: ...

    def record_attempts(self, attempts: tuple[CurrentBarNodeAttempt, ...], observed_at: datetime, interval_start: datetime) -> None: ...


class CurrentBarFinalizationStore(Protocol):
    def list_due(self, now: datetime, grace_seconds: int) -> tuple[CurrentBarFinalizationCandidate, ...]: ...

    def finalize(
        self,
        candidate: CurrentBarFinalizationCandidate,
        bar: NativeCurrentStockBar,
        observed_at: datetime,
        attempts: tuple[CurrentBarNodeAttempt, ...],
    ) -> bool: ...


def _as_shanghai(value: datetime) -> datetime:
    localized = value.replace(tzinfo=SHANGHAI) if value.tzinfo is None else value.astimezone(SHANGHAI)
    return localized.replace(microsecond=0)


def _requested_codes(codes: tuple[str, ...]) -> tuple[str, ...]:
    return tuple(dict.fromkeys(scoped_stock_code(code) for code in codes))


def _target_interval(effective_now: datetime, freq: str) -> datetime:
    if freq not in _FACT_TABLES:
        raise ValueError(f"current Bar frequency is unsupported: {freq}")
    minute = _as_shanghai(effective_now).replace(second=0)
    return minute.replace(minute=minute.minute // 30 * 30) if freq == "30m" else minute


def _item_code(item: object) -> str:
    raw_code = getattr(item, "code", None)
    if not isinstance(raw_code, str):
        return ""
    try:
        code = scoped_stock_item_code(item)
        return scoped_stock_code(code, getattr(item, "market", ""))
    except ValueError:
        return ""


def _bar_matches(bar: NativeCurrentStockBar, code: str, interval: datetime, freq: str) -> bool:
    start = getattr(bar, "interval_start", None)
    return (
        _item_code(bar) == code == getattr(bar, "code", None) and getattr(bar, "freq", None) == freq
        and isinstance(start, datetime) and start.microsecond == 0 and _as_shanghai(start) == interval
    )


def _candidate_in_scope(candidate: CurrentBarFinalizationCandidate | FinalizedCorrectionCandidate) -> bool:
    if candidate.market not in {"SHSE", "SZSE"} or candidate.freq not in _FACT_TABLES:
        return False
    try:
        return candidate.code == scoped_stock_code(candidate.code, candidate.market)
    except ValueError:
        return False


def _scoped_attempts(
    attempts: tuple[CurrentBarNodeAttempt, ...], codes: tuple[str, ...] | None = None,
) -> tuple[CurrentBarNodeAttempt, ...]:
    return tuple(
        attempt for attempt in attempts
        if (code := _item_code(attempt)) and attempt.code == code and (codes is None or code in codes)
    )


def _scoped_diagnostics(
    diagnostics: tuple[dict[str, object], ...], codes: tuple[str, ...],
) -> tuple[dict[str, object], ...]:
    allowed = []
    for item in diagnostics:
        try:
            code = scoped_stock_item_code(item)
            scoped_stock_code(code, item.get("market"))
        except ValueError:
            continue
        if item.get("code") == code and code in codes:
            allowed.append(item)
    return tuple(allowed)


def _unique_bars(bars: list[NativeCurrentStockBar]) -> tuple[NativeCurrentStockBar, ...]:
    by_code: dict[str, NativeCurrentStockBar] = {}
    duplicates: set[str] = set()
    for bar in bars:
        if bar.code in by_code:
            duplicates.add(bar.code)
        by_code[bar.code] = bar
    return tuple(bar for code, bar in by_code.items() if code not in duplicates)


def _fetch_scoped(
    provider: CurrentBarProvider, codes: tuple[str, ...], effective_now: datetime, freq: str,
) -> ProviderCurrentBarsResult:
    interval = _target_interval(effective_now, freq)
    if not codes:
        return ProviderCurrentBarsResult((), ())
    result = provider.fetch(codes, effective_now) if freq == "1m" else provider.fetch(codes, effective_now, freq)
    return ProviderCurrentBarsResult(
        _unique_bars([
            bar for bar in result.bars
            if (code := getattr(bar, "code", None)) in codes and _bar_matches(bar, code, interval, freq)
        ]),
        _scoped_attempts(result.attempts, codes),
        _scoped_diagnostics(result.diagnostics, codes),
    )


def _positive_env_float(name: str, default: float) -> float:
    try:
        value = float(os.getenv(name, str(default)))
    except ValueError:
        return default
    return value if value > 0 else default


def _parse_timestamp(value: str) -> datetime | None:
    try:
        return _as_shanghai(datetime.fromisoformat(value.replace("Z", "+00:00")))
    except (TypeError, ValueError):
        return None


class PackageCurrentBarProvider:
    """Adapter from the provider-owned native current-Bar type to QuoteMux."""

    def __init__(self, package_id: str) -> None:
        self._package_id = package_id

    def fetch(self, codes: tuple[str, ...], effective_now: datetime, freq: str = "1m") -> ProviderCurrentBarsResult:
        codes = _requested_codes(codes)
        interval = _target_interval(effective_now, freq)
        if not codes:
            return ProviderCurrentBarsResult((), ())
        handler = get_default_source_package_registry().get_handler(self._package_id, "get_current_stock_bars")
        raw_result = handler(list(codes), _as_shanghai(effective_now).isoformat(), freq) if freq != "1m" else handler(list(codes), _as_shanghai(effective_now).isoformat())
        requested = set(codes)
        bars: list[NativeCurrentStockBar] = []
        for raw in raw_result.bars:
            code = _item_code(raw)
            start = getattr(raw, "interval_start", None)
            if code not in requested or getattr(raw, "freq", freq) != freq or not isinstance(start, datetime):
                continue
            if start.microsecond or _as_shanghai(start) != interval:
                continue
            try:
                bars.append(NativeCurrentStockBar(
                    code=code, interval_start=interval, native_trade_time=str(raw.native_trade_time),
                    open=float(raw.open), high=float(raw.high), low=float(raw.low), close=float(raw.close),
                    volume=int(raw.volume), amount=float(raw.amount), unit_conversion=str(raw.unit_conversion),
                    provider=self._package_id, freq=freq,
                ))
            except (AttributeError, TypeError, ValueError, OverflowError):
                continue
        attempts = tuple(
            CurrentBarNodeAttempt(code=code, server=str(raw.server), outcome=str(raw.outcome), detail=str(getattr(raw, "detail", "")), provider=self._package_id)
            for raw in raw_result.attempts if (code := _item_code(raw)) in requested
        )
        return ProviderCurrentBarsResult(bars=_unique_bars(bars), attempts=attempts)


class MootdxCurrentBarProvider(PackageCurrentBarProvider):
    def __init__(self) -> None:
        super().__init__("mootdx")


class OpenTdxCurrentBarProvider(PackageCurrentBarProvider):
    def __init__(self) -> None:
        super().__init__("opentdx")


class EFinancePriceValidator:
    def __init__(self, warning_ratio: float | None = None, severe_ratio: float | None = None, max_age_seconds: float | None = None) -> None:
        self._warning_ratio = warning_ratio if warning_ratio is not None else _positive_env_float("MHK_LIVE_EFINANCE_WARNING_RATIO", 0.01)
        self._severe_ratio = severe_ratio if severe_ratio is not None else _positive_env_float("MHK_LIVE_EFINANCE_SEVERE_RATIO", 0.05)
        self._max_age_seconds = max_age_seconds if max_age_seconds is not None else _positive_env_float("MHK_LIVE_EFINANCE_MAX_AGE_SECONDS", 300)
        if self._warning_ratio > self._severe_ratio:
            raise ValueError("eFinance warning ratio cannot exceed severe ratio")

    def validate(self, bars: tuple[NativeCurrentStockBar, ...], effective_now: datetime) -> tuple[dict[str, object], ...]:
        bars = tuple(bar for bar in bars if _item_code(bar) == bar.code)
        if not bars:
            return ()
        try:
            handler = get_default_source_package_registry().get_handler("efinance", "get_current_stock_price_snapshots")
            snapshots = handler([bar.code for bar in bars], _as_shanghai(effective_now).isoformat())
        except Exception as exc:
            return tuple({"code": bar.code, "validator": "efinance", "status": "unavailable", "detail": str(exc)} for bar in bars)
        requested = {bar.code for bar in bars}
        snapshot_by_code = {}
        duplicates = set()
        for item in snapshots:
            code = _item_code(item)
            if code in requested:
                if code in snapshot_by_code:
                    duplicates.add(code)
                snapshot_by_code[code] = item
        diagnostics: list[dict[str, object]] = []
        for bar in bars:
            snapshot = snapshot_by_code.get(bar.code)
            if snapshot is None or bar.code in duplicates:
                diagnostics.append({"code": bar.code, "validator": "efinance", "status": "unavailable"})
                continue
            source_time = str(getattr(snapshot, "source_time", ""))
            snapshot_time = _parse_timestamp(source_time)
            if snapshot_time is None:
                diagnostics.append({"code": bar.code, "validator": "efinance", "status": "unavailable", "detail": "missing_or_invalid_snapshot_time"})
                continue
            age_seconds = (_as_shanghai(effective_now) - snapshot_time).total_seconds()
            if age_seconds > self._max_age_seconds:
                diagnostics.append({"code": bar.code, "validator": "efinance", "status": "stale", "source_time": snapshot_time.isoformat(), "age_seconds": age_seconds})
                continue
            try:
                price = float(snapshot.price)
            except (TypeError, ValueError):
                diagnostics.append({"code": bar.code, "validator": "efinance", "status": "unavailable", "detail": "invalid_snapshot_price"})
                continue
            if not math.isfinite(price) or price <= 0:
                diagnostics.append({"code": bar.code, "validator": "efinance", "status": "unavailable", "detail": "invalid_snapshot_price"})
                continue
            ratio = abs(bar.close - price) / max(abs(price), 1e-12)
            status = "severe" if ratio >= self._severe_ratio else "warning" if ratio >= self._warning_ratio else "ok"
            diagnostics.append({"code": bar.code, "validator": "efinance", "status": status, "price": price, "difference_ratio": ratio, "source_time": snapshot_time.isoformat(), "age_seconds": age_seconds})
        return tuple(diagnostics)


class WholeBarFallbackProvider:
    def __init__(self, primary: CurrentBarProvider | None = None, fallback: CurrentBarProvider | None = None, validator: EFinancePriceValidator | None = None) -> None:
        self._primary = primary or MootdxCurrentBarProvider()
        self._fallback = fallback or OpenTdxCurrentBarProvider()
        self._validator = validator or EFinancePriceValidator()

    def fetch(self, codes: tuple[str, ...], effective_now: datetime, freq: str = "1m") -> ProviderCurrentBarsResult:
        codes = _requested_codes(codes)
        primary = _fetch_scoped(self._primary, codes, effective_now, freq)
        diagnostics = _scoped_diagnostics(self._validator.validate(primary.bars, effective_now), codes)
        severe = {str(item["code"]) for item in diagnostics if item.get("status") == "severe"}
        hit_codes = {bar.code for bar in primary.bars}
        missing = tuple(code for code in codes if code not in hit_codes or code in severe)
        if not missing:
            return ProviderCurrentBarsResult(primary.bars, primary.attempts, diagnostics)
        if freq != "1m":
            return ProviderCurrentBarsResult(primary.bars, primary.attempts, diagnostics)
        fallback = _fetch_scoped(self._fallback, missing, effective_now, freq)
        selected_primary = tuple(bar for bar in primary.bars if bar.code not in severe)
        return ProviderCurrentBarsResult(bars=selected_primary + fallback.bars, attempts=primary.attempts + fallback.attempts, diagnostics=diagnostics)


class PostgresCurrentBarStore:
    """Durably store mutable provider observations and the selected whole Bar."""

    def _run_transaction(self, operation: Callable[[object], CurrentBarStagingResult | None]) -> CurrentBarStagingResult | None:
        reject_in_strict_public_read("live_bar_store")
        if not db_client.is_db_available():
            raise LiveBarPersistenceError("live Bar database is unavailable")
        connection = db_client._acquire_connection()
        try:
            with connection.transaction():
                with connection.cursor() as cursor:
                    result = operation(cursor)
            return result
        except Exception as exc:
            try:
                connection.rollback()
            except Exception:
                pass
            raise LiveBarPersistenceError(f"live Bar staging transaction failed: {exc}") from exc
        finally:
            db_client._release_connection(connection)

    @staticmethod
    def _write_attempts(cursor: object, attempts: tuple[CurrentBarNodeAttempt, ...], observed_at: datetime, interval_start: datetime, freq: str = "1m", *, code: str | None = None) -> None:
        # The transaction has already checked the dated identity when writing a specific Bar.
        condition = "true" if code is not None else _dated_bar("requested")
        for attempt in _scoped_attempts(attempts, (code,) if code is not None else None):
            cursor.execute(
                f"""
                insert into live.stock_bar_provider_attempt
                  (provider, market, code, freq, interval_start, observed_at, server, outcome, detail)
                select requested.*
                from (values (%s::text, %s::text, %s::text, %s::text, %s::timestamptz, %s::timestamptz, %s::text, %s::text, %s::text))
                     requested(provider, market, code, freq, interval_start, observed_at, server, outcome, detail)
                where {condition}
                """,
                (attempt.provider, stock_market_name(attempt.code), attempt.code, freq, interval_start, observed_at, attempt.server, attempt.outcome, attempt.detail),
            )

    def record_attempts(self, attempts: tuple[CurrentBarNodeAttempt, ...], observed_at: datetime, interval_start: datetime) -> None:
        attempts = _scoped_attempts(attempts)
        if not attempts:
            return
        self._run_transaction(lambda cursor: self._write_attempts(cursor, attempts, observed_at, interval_start))

    def cleanup_retention(self, now: datetime) -> dict[str, int]:
        """Idempotently retain selected staging revisions for five completed SSE trading days."""

        def _cleanup(cursor: object) -> dict[str, int]:
            cursor.execute(
                f"""
                with cutoff as (
                  select trade_date as cutoff_date
                  from ref.trade_calendar
                  where exchange in ('SSE', 'SHSE') and is_open=true and trade_date <= (%s::timestamptz at time zone 'Asia/Shanghai')::date
                  order by trade_date desc offset 4 limit 1
                ), deleted_attempts as (
                  delete from live.stock_bar_provider_attempt attempts using cutoff
                  where (attempts.interval_start at time zone 'Asia/Shanghai')::date < cutoff.cutoff_date
                    and {_dated_bar("attempts")}
                  returning 1
                ), deleted_selected as (
                  delete from live.stock_bar_selected selected using cutoff
                  where selected.state in ('finalized', 'failed')
                    and (selected.interval_start at time zone 'Asia/Shanghai')::date < cutoff.cutoff_date
                    and {_DATED_SELECTION}
                    and exists (
                      select 1 from live.stock_bar_observation observation
                      where {_SELECTED_OBSERVATION_MATCH}
                    )
                  returning 1
                ), deleted_observations as (
                  delete from live.stock_bar_observation observations using cutoff
                  where observations.finalized_at is not null
                    and (observations.interval_start at time zone 'Asia/Shanghai')::date < cutoff.cutoff_date
                    and {_dated_bar("observations")}
                    and not exists (select 1 from live.stock_bar_selected selected where selected.observation_version=observations.observation_version)
                  returning 1
                )
                select (select count(*) from deleted_attempts)::int as deleted_attempts,
                       (select count(*) from deleted_observations)::int as deleted_observations,
                       (select count(*) from deleted_selected)::int as deleted_selected
                """,
                (_as_shanghai(now),),
            )
            row = cursor.fetchone() or {}
            return {key: int(row.get(key, 0)) for key in ("deleted_attempts", "deleted_observations", "deleted_selected")}

        result = self._run_transaction(_cleanup)  # type: ignore[arg-type]
        if not isinstance(result, dict):
            raise LiveBarPersistenceError("live Bar retention cleanup returned no result")
        return result

    def stage(
        self,
        bar: NativeCurrentStockBar,
        observed_at: datetime,
        attempts: tuple[CurrentBarNodeAttempt, ...],
    ) -> CurrentBarStagingResult:
        code = _item_code(bar)
        if not code or code != bar.code or bar.freq not in _FACT_TABLES:
            raise LiveBarPersistenceError("current Bar has an invalid ordinary A-share identity or frequency")
        market = stock_market_name(code)
        canonical = {
            "provider": bar.provider, "market": market, "code": code,
            "freq": bar.freq, "interval_start": bar.interval_start.isoformat(), "native_trade_time": bar.native_trade_time,
            "open": bar.open, "high": bar.high, "low": bar.low, "close": bar.close,
            "volume": bar.volume, "amount": bar.amount, "unit_conversion": bar.unit_conversion,
        }
        observation_hash = hashlib.sha256(json.dumps(canonical, sort_keys=True, separators=(",", ":")).encode("utf-8")).hexdigest()

        def _stage(cursor: object) -> CurrentBarStagingResult:
            cursor.execute(
                f"""
                select 1 from (values (%s::text,%s::text,%s::timestamptz)) requested(market,code,interval_start)
                where {_dated_bar("requested")}
                """,
                (market, code, bar.interval_start),
            )
            if cursor.fetchone() is None:
                raise LiveBarPersistenceError("current Bar lacks an authoritative identity on the trade date")
            self._write_attempts(cursor, attempts, observed_at, bar.interval_start, bar.freq, code=code)
            cursor.execute(
                """
                insert into live.stock_bar_observation
                  (provider, market, code, freq, interval_start, observed_at, native_trade_time,
                   open, high, low, close, volume, amount, unit_conversion, observation_hash)
                values (%s, %s, %s, %s, %s, %s, %s::timestamp,
                        %s, %s, %s, %s, %s, %s, %s, %s)
                on conflict (provider, market, code, freq, interval_start, observation_hash) do update set
                  observed_at = excluded.observed_at
                returning observation_version
                """,
                (bar.provider, market, code, bar.freq, bar.interval_start, observed_at, bar.native_trade_time,
                 bar.open, bar.high, bar.low, bar.close, bar.volume, bar.amount, bar.unit_conversion, observation_hash),
            )
            row = cursor.fetchone()
            cursor.execute(
                f"""
                insert into live.stock_bar_selected as selected
                  (market, code, freq, interval_start, provider, observation_version, selection_reason, selected_at)
                values (%s, %s, %s, %s, %s, %s, %s, %s)
                on conflict (market, code, freq, interval_start) do update set
                  provider = excluded.provider,
                  observation_version = excluded.observation_version,
                  selection_reason = excluded.selection_reason,
                  selected_at = excluded.selected_at
                where exists (
                  select 1 from live.stock_bar_observation observation
                  where {_SELECTED_OBSERVATION_MATCH}
                )
                returning selected_at
                """,
                (market, code, bar.freq, bar.interval_start, bar.provider, row["observation_version"], f"provider_priority:{bar.provider}", observed_at),
            )
            selected = cursor.fetchone()
            if selected is None:
                raise LiveBarPersistenceError("existing live Bar selection has a conflicting observation identity")
            return CurrentBarStagingResult(observation_version=str(row["observation_version"]), selected_at=_as_shanghai(selected["selected_at"]))

        result = self._run_transaction(_stage)
        if not isinstance(result, CurrentBarStagingResult):
            raise LiveBarPersistenceError("live Bar staging returned no selection")
        return result

    def list_due(self, now: datetime, grace_seconds: int) -> tuple[CurrentBarFinalizationCandidate, ...]:
        reject_in_strict_public_read("live_bar_finalization_list")
        if not db_client.is_db_available():
            raise LiveBarPersistenceError("live Bar database is unavailable")
        connection = db_client._acquire_connection()
        try:
            with connection.cursor() as cursor:
                cursor.execute(
                    f"""
                    select selected.market,btrim(selected.code) as code,selected.freq,selected.interval_start
                    from live.stock_bar_selected selected
                    {_SELECTED_OBSERVATION_JOIN}
                    where selected.state='staged' and {_DATED_SELECTION}
                      and selected.freq in ('1m', '30m')
                      and selected.interval_start + (case selected.freq when '30m' then interval '30 minutes' else interval '1 minute' end)
                          + (%s * interval '1 second') <= %s
                    order by selected.interval_start,selected.code
                    for update of selected skip locked
                    """,
                    (grace_seconds, now),
                )
                rows = cursor.fetchall()
            connection.rollback()
        except Exception as exc:
            try:
                connection.rollback()
            except Exception:
                pass
            raise LiveBarPersistenceError(f"live Bar finalization scan failed: {exc}") from exc
        finally:
            db_client._release_connection(connection)
        return tuple(
            CurrentBarFinalizationCandidate(
                market=str(row["market"]), code=str(row["code"]).strip(), interval_start=_as_shanghai(row["interval_start"]), freq=str(row["freq"]),
            )
            for row in rows
        )

    def list_correction_candidates(self, now: datetime, window_seconds: int = 300) -> tuple[FinalizedCorrectionCandidate, ...]:
        """Select only same-provider finalized Bars that are still within the correction window."""
        reject_in_strict_public_read("live_bar_correction_list")
        if window_seconds <= 0:
            return ()
        frame = db_client.query_dataframe(
            f"""
            select selected.market,btrim(selected.code) as code,selected.freq,selected.interval_start,selected.provider
            from live.stock_bar_selected selected
            {_SELECTED_OBSERVATION_JOIN}
            where selected.state='finalized' and selected.selected_at >= %s - (%s * interval '1 second')
              and {_DATED_SELECTION} and selected.freq in ('1m', '30m')
            order by selected.interval_start,selected.code
            """,
            (_as_shanghai(now), window_seconds),
        )
        return tuple(FinalizedCorrectionCandidate(str(row["market"]), str(row["code"]).strip(), _as_shanghai(row["interval_start"]), str(row["freq"]), str(row["provider"])) for _, row in frame.iterrows())

    def correct(self, candidate: FinalizedCorrectionCandidate, bar: NativeCurrentStockBar, observed_at: datetime, attempts: tuple[CurrentBarNodeAttempt, ...]) -> bool:
        if not _candidate_in_scope(candidate) or not _bar_matches(bar, candidate.code, _as_shanghai(candidate.interval_start), candidate.freq) or bar.provider != candidate.provider:
            return False
        canonical = {"provider": bar.provider, "market": candidate.market, "code": candidate.code, "freq": candidate.freq, "interval_start": candidate.interval_start.isoformat(), "native_trade_time": bar.native_trade_time, "open": bar.open, "high": bar.high, "low": bar.low, "close": bar.close, "volume": bar.volume, "amount": bar.amount, "unit_conversion": bar.unit_conversion}
        observation_hash = hashlib.sha256(json.dumps(canonical, sort_keys=True, separators=(",", ":")).encode("utf-8")).hexdigest()
        fact_table = _FACT_TABLES[candidate.freq]

        def _correct(cursor: object) -> bool:
            cursor.execute(
                f"""
                select selected.provider, observation.observation_hash
                from live.stock_bar_selected selected
                {_SELECTED_OBSERVATION_JOIN}
                where selected.market=%s and selected.code=%s and selected.freq=%s
                  and selected.interval_start=%s and selected.state='finalized'
                  and {_DATED_SELECTION}
                for update of selected
                """,
                (candidate.market, candidate.code, candidate.freq, candidate.interval_start),
            )
            current = cursor.fetchone()
            if current is None or str(current["provider"]) != candidate.provider or str(current["observation_hash"]) == observation_hash:
                return False
            self._write_attempts(cursor, attempts, observed_at, candidate.interval_start, candidate.freq, code=candidate.code)
            cursor.execute("insert into live.stock_bar_observation (provider,market,code,freq,interval_start,observed_at,native_trade_time,open,high,low,close,volume,amount,unit_conversion,observation_hash,finalized_at) values (%s,%s,%s,%s,%s,%s,%s::timestamp,%s,%s,%s,%s,%s,%s,%s,%s,%s) returning observation_version", (bar.provider,candidate.market,candidate.code,candidate.freq,candidate.interval_start,observed_at,bar.native_trade_time,bar.open,bar.high,bar.low,bar.close,bar.volume,bar.amount,bar.unit_conversion,observation_hash,observed_at))
            revision = cursor.fetchone()
            journal_state = db_client.discover_migration_range_journals(cursor, fact_table)
            if journal_state.has_active_journal:
                db_client.enable_explicit_range_journaling(cursor)
            cursor.execute(f"insert into fact.{fact_table} (market,code,bar_time,open,high,low,close,volume,amount) values (%s,%s,%s::timestamptz at time zone 'Asia/Shanghai',%s,%s,%s,%s,%s,%s) on conflict (market,code,bar_time) do update set open=excluded.open,high=excluded.high,low=excluded.low,close=excluded.close,volume=excluded.volume,amount=excluded.amount,loaded_at=now()", (candidate.market,candidate.code,candidate.interval_start,bar.open,bar.high,bar.low,bar.close,bar.volume,bar.amount))
            db_client.append_migration_range_journals(cursor, journal_state, [candidate.interval_start.astimezone(SHANGHAI).replace(tzinfo=None)])
            if candidate.freq == "1m":
                cursor.execute(
                    "insert into audit.stock_bar_1m_write_event(source_semantics,min_bar_time,max_bar_time,row_count) values ('quotemux.live_bar_corrector.provider_refetch',%s::timestamptz at time zone 'Asia/Shanghai',%s::timestamptz at time zone 'Asia/Shanghai',1)",
                    (candidate.interval_start, candidate.interval_start),
                )
            cursor.execute("update live.stock_bar_selected set observation_version=%s,selection_reason=%s,selected_at=%s,updated_at=now() where market=%s and code=%s and freq=%s and interval_start=%s", (revision["observation_version"], f"provider_correction:{bar.provider}", observed_at,candidate.market,candidate.code,candidate.freq,candidate.interval_start))
            return True
        return bool(self._run_transaction(_correct))

    def finalize(
        self,
        candidate: CurrentBarFinalizationCandidate,
        bar: NativeCurrentStockBar,
        observed_at: datetime,
        attempts: tuple[CurrentBarNodeAttempt, ...],
    ) -> bool:
        if not _candidate_in_scope(candidate) or not _bar_matches(bar, candidate.code, _as_shanghai(candidate.interval_start), candidate.freq):
            return False
        canonical = {
            "provider": bar.provider, "market": candidate.market, "code": candidate.code, "freq": candidate.freq,
            "interval_start": candidate.interval_start.isoformat(), "native_trade_time": bar.native_trade_time,
            "open": bar.open, "high": bar.high, "low": bar.low, "close": bar.close,
            "volume": bar.volume, "amount": bar.amount, "unit_conversion": bar.unit_conversion,
        }
        observation_hash = hashlib.sha256(json.dumps(canonical, sort_keys=True, separators=(",", ":")).encode("utf-8")).hexdigest()

        def _finalize(cursor: object) -> bool:
            cursor.execute(
                f"""
                select selected.state
                from live.stock_bar_selected selected
                {_SELECTED_OBSERVATION_JOIN}
                where selected.market=%s and selected.code=%s and selected.freq=%s and selected.interval_start=%s
                  and {_DATED_SELECTION}
                for update of selected
                """,
                (candidate.market, candidate.code, candidate.freq, candidate.interval_start),
            )
            selected = cursor.fetchone()
            if selected is None or str(selected["state"]) != "staged":
                return False
            self._write_attempts(cursor, attempts, observed_at, candidate.interval_start, candidate.freq, code=candidate.code)
            cursor.execute(
                """
                insert into live.stock_bar_observation
                  (provider, market, code, freq, interval_start, observed_at, native_trade_time,
                   open, high, low, close, volume, amount, unit_conversion, observation_hash)
                values (%s, %s, %s, %s, %s, %s, %s::timestamp,
                        %s, %s, %s, %s, %s, %s, %s, %s)
                on conflict (provider, market, code, freq, interval_start, observation_hash) do update set
                  observed_at = excluded.observed_at
                returning observation_version
                """,
                (bar.provider, candidate.market, candidate.code, candidate.freq, candidate.interval_start, observed_at, bar.native_trade_time,
                 bar.open, bar.high, bar.low, bar.close, bar.volume, bar.amount, bar.unit_conversion, observation_hash),
            )
            observation = cursor.fetchone()
            fact_table = _FACT_TABLES[candidate.freq]
            journal_state = db_client.discover_migration_range_journals(cursor, fact_table)
            if journal_state.has_active_journal:
                db_client.enable_explicit_range_journaling(cursor)
            cursor.execute(
                f"""
                insert into fact.{fact_table} (market, code, bar_time, open, high, low, close, volume, amount)
                values (%s, %s, %s::timestamptz at time zone 'Asia/Shanghai', %s, %s, %s, %s, %s, %s)
                on conflict (market, code, bar_time) do update set
                  open=excluded.open, high=excluded.high, low=excluded.low, close=excluded.close,
                  volume=excluded.volume, amount=excluded.amount, loaded_at=now()
                """,
                (candidate.market, candidate.code, candidate.interval_start, bar.open, bar.high, bar.low, bar.close, bar.volume, bar.amount),
            )
            db_client.append_migration_range_journals(
                cursor,
                journal_state,
                [candidate.interval_start.astimezone(SHANGHAI).replace(tzinfo=None)],
            )
            if candidate.freq == "1m":
                cursor.execute(
                """
                with refreshed as (
                  select market,code,bar_time::date as trade_date,count(*)::bigint as row_count,
                         min(bar_time) as first_bar_time,max(bar_time) as last_bar_time
                  from fact.stock_bar_1m
                  where market=%s and code=%s
                    and bar_time >= (%s::timestamptz at time zone 'Asia/Shanghai')::date
                    and bar_time < ((%s::timestamptz at time zone 'Asia/Shanghai')::date + interval '1 day')
                  group by market,code,bar_time::date
                )
                insert into readmodel.stock_bar_1m_daily_coverage
                  (market,code,trade_date,row_count,first_bar_time,last_bar_time,updated_at)
                select market,code,trade_date,row_count,first_bar_time,last_bar_time,now() from refreshed
                on conflict (market,code,trade_date) do update set
                  row_count=excluded.row_count,first_bar_time=excluded.first_bar_time,
                  last_bar_time=excluded.last_bar_time,updated_at=excluded.updated_at
                """,
                (candidate.market, candidate.code, candidate.interval_start, candidate.interval_start),
                )
                cursor.execute(
                """
                insert into audit.stock_bar_1m_write_event(source_semantics,min_bar_time,max_bar_time,row_count)
                values ('quotemux.live_bar_finalizer.provider_refetch',
                        %s::timestamptz at time zone 'Asia/Shanghai',
                        %s::timestamptz at time zone 'Asia/Shanghai', 1)
                """,
                (candidate.interval_start, candidate.interval_start),
                )
            cursor.execute(
                """
                update live.stock_bar_selected
                set provider=%s,observation_version=%s,selection_reason=%s,
                    state='finalized',selected_at=%s,updated_at=now()
                where market=%s and code=%s and freq=%s and interval_start=%s
                """,
                (bar.provider, observation["observation_version"], f"provider_refetch:{bar.provider}", observed_at, candidate.market, candidate.code, candidate.freq, candidate.interval_start),
            )
            cursor.execute(
                "update live.stock_bar_observation set finalized_at=%s where observation_version=%s",
                (observed_at, observation["observation_version"]),
            )
            return True

        return bool(self._run_transaction(_finalize))


class LiveBarIngestor:
    def __init__(self, provider: CurrentBarProvider, store: CurrentBarStore, clock: Callable[[], datetime] | None = None) -> None:
        self._provider = provider
        self._store = store
        self._clock = clock or (lambda: datetime.now(tz=SHANGHAI))

    def ingest(self, request: CurrentBarRequest) -> LiveIngestResult:
        reject_in_strict_public_read("live_bar_ingest")
        effective_now = _as_shanghai(request.effective_now)
        target_interval = _target_interval(effective_now, request.freq)
        codes = _requested_codes(request.codes)
        provider_result = _fetch_scoped(self._provider, codes, effective_now, request.freq)
        observed_at = _as_shanghai(self._clock())
        bars_by_code = {bar.code: bar for bar in provider_result.bars}
        errors: list[dict[str, str]] = []
        items: list[CurrentStockBarItem] = []
        attempts_by_code: dict[str, tuple[CurrentBarNodeAttempt, ...]] = {
            code: tuple(attempt for attempt in provider_result.attempts if attempt.code == code) for code in codes
        }
        for code in codes:
            bar = bars_by_code.get(code)
            attempts = attempts_by_code[code]
            if bar is None:
                self._store.record_attempts(attempts, observed_at, target_interval)
                errors.append({"code": code, "message": f"no exact current {request.freq} Bar from configured whole-Bar providers"})
                continue
            staged = self._store.stage(bar, observed_at, attempts)
            items.append(
                CurrentStockBarItem(
                    code=code, market=stock_market_name(code), interval_start=target_interval,
                    interval_end=target_interval + timedelta(minutes=30 if request.freq == "30m" else 1), open=bar.open, high=bar.high, low=bar.low,
                    close=bar.close, volume=bar.volume, amount=bar.amount, observed_at=observed_at,
                    provider=bar.provider, observation_version=staged.observation_version, freq=request.freq,
                )
            )
        return LiveIngestResult(items=tuple(items), attempts=provider_result.attempts, errors=tuple(errors), diagnostics=provider_result.diagnostics)


def _eligible_ingest_codes(codes: tuple[str, ...], interval: datetime) -> tuple[str, ...]:
    frame = db_client.query_dataframe(
        f"""
        select array(
            select requested.code
            from unnest(%s::text[], %s::text[]) with ordinality requested(market, code, position)
            cross join (select %s::date as trade_date) day
            where {dated_bar_stock_condition("requested", "day.trade_date")}
            order by requested.position
        ) as codes
        """,
        ([stock_market_name(code) for code in codes], list(codes), interval.date()),
    )
    if frame.empty:
        raise LiveBarPersistenceError("live Bar trade-date identity query failed")
    return tuple(frame.iloc[0]["codes"])


def ingest_current_stock_bars(request: CurrentBarRequest) -> LiveIngestResult:
    reject_in_strict_public_read("live_bar_ingest")
    codes = _requested_codes(request.codes)
    interval = _target_interval(request.effective_now, request.freq)
    if not codes:
        return LiveIngestResult((), (), ())
    eligible = _eligible_ingest_codes(codes, interval)
    rejected = tuple(
        {"code": code, "message": "current Bar lacks an authoritative identity on the trade date"}
        for code in codes if code not in eligible
    )
    if not eligible:
        return LiveIngestResult((), (), rejected)
    provider = WholeBarFallbackProvider()
    store = PostgresCurrentBarStore()
    # Request-driven finalization keeps the first release progressing even
    # before the periodic recovery loop is deployed; finalization failures are
    # reflected in its durable staging state and never expose a partial Bar.
    CurrentBarFinalizer(provider, store).finalize_due(request.effective_now)
    result = LiveBarIngestor(provider=provider, store=store).ingest(replace(request, codes=eligible))
    return replace(result, errors=rejected + result.errors)


class CurrentBarFinalizer:
    def __init__(self, provider: CurrentBarProvider, store: CurrentBarFinalizationStore, grace_seconds: int = 7) -> None:
        if grace_seconds < 5 or grace_seconds > 10:
            raise ValueError("current Bar finalization grace must be between 5 and 10 seconds")
        self._provider = provider
        self._store = store
        self._grace_seconds = grace_seconds

    def finalize_due(self, now: datetime | None = None) -> dict[str, int]:
        observed_at = _as_shanghai(now or datetime.now(tz=SHANGHAI))
        candidates = tuple(
            candidate for candidate in self._store.list_due(observed_at, self._grace_seconds)
            if _candidate_in_scope(candidate)
        )
        finalized = deferred = failed = 0
        for candidate in candidates:
            try:
                refetched = _fetch_scoped(self._provider, (candidate.code,), candidate.interval_start, candidate.freq)
                if not refetched.bars:
                    deferred += 1
                    continue
                if self._store.finalize(candidate, refetched.bars[0], observed_at, refetched.attempts):
                    finalized += 1
                else:
                    deferred += 1
            except Exception:
                failed += 1
        return {"candidates": len(candidates), "finalized": finalized, "deferred": deferred, "failed": failed}


class CurrentBarCorrector:
    def __init__(self, store: PostgresCurrentBarStore, window_seconds: int = 300) -> None:
        self._store = store
        self._window_seconds = window_seconds

    def correct_due(self, now: datetime) -> dict[str, int]:
        candidates = tuple(
            candidate for candidate in self._store.list_correction_candidates(now, self._window_seconds)
            if _candidate_in_scope(candidate)
        )
        corrected = unchanged = failed = 0
        for candidate in candidates:
            try:
                provider = PackageCurrentBarProvider(candidate.provider)
                result = _fetch_scoped(provider, (candidate.code,), candidate.interval_start, candidate.freq)
                if not result.bars or result.bars[0].provider != candidate.provider or not self._store.correct(candidate, result.bars[0], now, result.attempts):
                    unchanged += 1
                else:
                    corrected += 1
            except Exception:
                failed += 1
        return {"candidates": len(candidates), "corrected": corrected, "unchanged": unchanged, "failed": failed}


def finalize_due_current_stock_bars(now: datetime | None = None, grace_seconds: int = 7) -> dict[str, int]:
    return CurrentBarFinalizer(WholeBarFallbackProvider(), PostgresCurrentBarStore(), grace_seconds).finalize_due(now)


def recover_due_current_stock_bars(now: datetime | None = None, grace_seconds: int = 7) -> dict[str, dict[str, int]]:
    """Startup/scheduled recovery for overdue staging; active intervals are never eligible for finalization."""
    observed_at = _as_shanghai(now or datetime.now(tz=SHANGHAI))
    store = PostgresCurrentBarStore()
    finalizer = CurrentBarFinalizer(WholeBarFallbackProvider(), store, grace_seconds)
    return {
        "finalizer": finalizer.finalize_due(observed_at),
        "corrections": CurrentBarCorrector(store).correct_due(observed_at),
        "retention": store.cleanup_retention(observed_at),
    }
