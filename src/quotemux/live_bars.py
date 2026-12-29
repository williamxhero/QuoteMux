from __future__ import annotations

import hashlib
import json
import math
import os
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Callable, Protocol
from zoneinfo import ZoneInfo

from quotemux.config_runtime.runtime import get_config_runtime
from quotemux.infra.common import stock_market_name
from quotemux.infra.db import client as db_client
from quotemux.source_packages.instance_context import use_source_instance
from quotemux.source_packages.registry import get_default_source_package_registry
from quotemux.stock_scope import scoped_stock_code, stock_in_scope, valid_stock_minute
from quotemux.strict_read import StrictReadViolation, reject_in_strict_public_read

SHANGHAI = ZoneInfo("Asia/Shanghai")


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


def _live_codes(codes: tuple[str, ...]) -> tuple[str, ...]:
    return tuple(dict.fromkeys(scoped_stock_code(code) for code in codes if stock_in_scope(code)))


def _valid_bar(bar: NativeCurrentStockBar) -> bool:
    return (
        0 < bar.low <= bar.open <= bar.high and bar.low <= bar.close <= bar.high
        and math.isfinite(bar.high) and bar.volume >= 0 and 0 <= bar.amount < math.inf
    )


def _configured_sources(capability: str, package_id: str = ""):
    """Pin planned identities, then check live selection again before each dispatch."""
    reject_in_strict_public_read(capability)
    runtime = get_config_runtime()
    planned = runtime.get_active_snapshot().get_contract_source_instances(capability, ())
    for source in planned:
        if package_id and source.package_id != package_id:
            continue
        snapshot = runtime.get_active_snapshot()
        matches = [i for i in snapshot.source_instances if i.instance_id == source.instance_id]
        if len(matches) != 1:
            continue
        instance = matches[0]
        if (instance.enabled is not True or instance.package_id != source.package_id
                or instance.instance_id not in snapshot.get_contract_source_order(capability, ())):
            continue
        registry = get_default_source_package_registry()
        try:
            manifest = registry.get_manifest(instance.package_id)
            name = manifest.get_handler_name_for_capability(capability)
            handler = registry.get_handler(instance.package_id, name)
        except KeyError:
            continue
        yield instance, handler


def _bar_capability(freq: str) -> str:
    if freq not in {"1m", "30m"}:
        raise ValueError(f"current Bar frequency is unsupported: {freq}")
    return f"stocks.quotes.current.{freq}"


class PackageCurrentBarProvider:
    """Adapt a configured source, optionally restricted to the original package."""

    def __init__(self, package_id: str) -> None:
        self._package_id = package_id

    def fetch(self, codes: tuple[str, ...], effective_now: datetime, freq: str = "1m") -> ProviderCurrentBarsResult:
        codes = _live_codes(codes)
        if not codes or not self._package_id:
            return ProviderCurrentBarsResult((), ())
        for instance, handler in _configured_sources(_bar_capability(freq), self._package_id):
            with use_source_instance(instance):
                return self._fetch(handler, codes, effective_now, freq)
        return ProviderCurrentBarsResult((), ())

    def _fetch(self, handler, codes, effective_now, freq):
        now = _as_shanghai(effective_now)
        interval = now.replace(second=0, microsecond=0)
        if freq == "30m":
            interval = interval.replace(minute=interval.minute // 30 * 30)
        args = (list(codes), now.isoformat())
        raw_result = handler(*args, freq) if freq != "1m" else handler(*args)
        bars = tuple(
            NativeCurrentStockBar(
                code=scoped_stock_code(raw.code),
                interval_start=_as_shanghai(raw.interval_start),
                native_trade_time=str(raw.native_trade_time),
                open=float(raw.open), high=float(raw.high), low=float(raw.low), close=float(raw.close),
                volume=int(raw.volume), amount=float(raw.amount), unit_conversion=str(raw.unit_conversion), provider=self._package_id, freq=freq,
            )
            for raw in raw_result.bars
            if stock_in_scope(raw.code, getattr(raw, "market", ""))
            and scoped_stock_code(raw.code) in codes
            and not raw.interval_start.microsecond
            and _as_shanghai(raw.interval_start) == interval
            and getattr(raw, "freq", freq) == freq
        )
        attempts = tuple(
            CurrentBarNodeAttempt(code=scoped_stock_code(raw.code), server=str(raw.server), outcome=str(raw.outcome), detail=str(raw.detail), provider=self._package_id)
            for raw in raw_result.attempts
            if stock_in_scope(raw.code) and scoped_stock_code(raw.code) in codes
        )
        return ProviderCurrentBarsResult(bars=tuple(bar for bar in bars if _valid_bar(bar)), attempts=attempts)


class CurrentPriceValidator:
    def __init__(self, warning_ratio: float | None = None, severe_ratio: float | None = None, max_age_seconds: float | None = None) -> None:
        self._warning_ratio = warning_ratio if warning_ratio is not None else _positive_env_float("MHK_LIVE_EFINANCE_WARNING_RATIO", 0.01)
        self._severe_ratio = severe_ratio if severe_ratio is not None else _positive_env_float("MHK_LIVE_EFINANCE_SEVERE_RATIO", 0.05)
        self._max_age_seconds = max_age_seconds if max_age_seconds is not None else _positive_env_float("MHK_LIVE_EFINANCE_MAX_AGE_SECONDS", 300)
        if self._warning_ratio > self._severe_ratio:
            raise ValueError("price warning ratio cannot exceed severe ratio")

    def validate(self, bars: tuple[NativeCurrentStockBar, ...], effective_now: datetime) -> tuple[dict[str, object], ...]:
        if not bars:
            return ()
        codes = list(_live_codes(tuple(bar.code for bar in bars)))
        if not codes:
            return ()
        provider = ""
        for instance, handler in _configured_sources("stocks.quotes.current.price"):
            provider = instance.package_id
            try:
                with use_source_instance(instance):
                    snapshots = handler(codes, _as_shanghai(effective_now).isoformat())
                    snapshot_by_code = {
                        scoped_stock_code(item.code): item for item in snapshots
                        if stock_in_scope(item.code, getattr(item, "market", ""))
                    }
                if any(code in snapshot_by_code for code in codes):
                    break
            except StrictReadViolation:
                raise
            except Exception:
                continue
        else:
            return tuple({"code": code, "validator": provider, "status": "unavailable"} for code in codes)
        diagnostics: list[dict[str, object]] = []
        for bar in bars:
            snapshot = snapshot_by_code.get(bar.code)
            if snapshot is None:
                diagnostics.append({"code": bar.code, "validator": provider, "status": "unavailable"})
                continue
            source_time = str(getattr(snapshot, "source_time", ""))
            snapshot_time = _parse_timestamp(source_time)
            if snapshot_time is None:
                diagnostics.append({"code": bar.code, "validator": provider, "status": "unavailable", "detail": "missing_or_invalid_snapshot_time"})
                continue
            age_seconds = (_as_shanghai(effective_now) - snapshot_time).total_seconds()
            if age_seconds > self._max_age_seconds:
                diagnostics.append({"code": bar.code, "validator": provider, "status": "stale", "source_time": snapshot_time.isoformat(), "age_seconds": age_seconds})
                continue
            try:
                price = float(snapshot.price)
            except (TypeError, ValueError):
                diagnostics.append({"code": bar.code, "validator": provider, "status": "unavailable", "detail": "invalid_snapshot_price"})
                continue
            if not math.isfinite(price) or price <= 0:
                diagnostics.append({"code": bar.code, "validator": provider, "status": "unavailable", "detail": "invalid_snapshot_price"})
                continue
            ratio = abs(bar.close - price) / max(abs(price), 1e-12)
            status = "severe" if ratio >= self._severe_ratio else "warning" if ratio >= self._warning_ratio else "ok"
            diagnostics.append({"code": bar.code, "validator": provider, "status": status, "price": price, "difference_ratio": ratio, "source_time": snapshot_time.isoformat(), "age_seconds": age_seconds})
        return tuple(diagnostics)


# Existing consumers may still import the original validator name.
EFinancePriceValidator = CurrentPriceValidator


class WholeBarFallbackProvider:
    def __init__(self, primary: CurrentBarProvider | None = None, fallback: CurrentBarProvider | None = None, validator: CurrentPriceValidator | None = None) -> None:
        self._primary = primary
        self._fallback = fallback
        self._validator = validator or CurrentPriceValidator()

    def _providers(self, freq):
        if self._primary is not None:
            yield self._primary.fetch, ""
            if self._fallback is not None and freq == "1m":
                yield self._fallback.fetch, ""
            return
        for instance, handler in _configured_sources(_bar_capability(freq)):
            adapter = PackageCurrentBarProvider(instance.package_id)
            def fetch(codes, now, frequency="1m", *, source=instance, fn=handler, provider=adapter):
                with use_source_instance(source):
                    return provider._fetch(fn, codes, now, frequency)
            yield fetch, instance.package_id

    def fetch(self, codes: tuple[str, ...], effective_now: datetime, freq: str = "1m") -> ProviderCurrentBarsResult:
        reject_in_strict_public_read("live_bar_fetch")
        missing = _live_codes(codes)
        if not missing:
            return ProviderCurrentBarsResult((), ())
        selected = {}
        attempts = []
        diagnostics = ()
        for index, (fetch, package) in enumerate(self._providers(freq)):
            if not missing:
                break
            try:
                result = fetch(missing, effective_now, freq) if freq != "1m" else fetch(missing, effective_now)
            except StrictReadViolation:
                raise
            except Exception as exc:
                attempts.extend(CurrentBarNodeAttempt(code, "", "error", type(exc).__name__, package) for code in missing)
                continue
            attempts.extend(result.attempts)
            severe = set()
            if index == 0:
                diagnostics = self._validator.validate(result.bars, effective_now)
                if freq == "1m":
                    severe = {item["code"] for item in diagnostics if item.get("status") == "severe"}
            for bar in result.bars:
                if bar.code in missing and bar.code not in severe:
                    selected.setdefault(bar.code, bar)
            missing = tuple(code for code in missing if code not in selected)
            if not missing:
                break
        return ProviderCurrentBarsResult(tuple(selected.values()), tuple(attempts), diagnostics)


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
    def _write_attempts(cursor: object, attempts: tuple[CurrentBarNodeAttempt, ...], observed_at: datetime, interval_start: datetime, freq: str = "1m") -> None:
        for attempt in attempts:
            cursor.execute(
                """
                insert into live.stock_bar_provider_attempt
                  (provider, market, code, freq, interval_start, observed_at, server, outcome, detail)
                values (%s, %s, %s, %s, %s, %s, %s, %s, %s)
                """,
                (attempt.provider, stock_market_name(attempt.code), attempt.code, freq, interval_start, observed_at, attempt.server, attempt.outcome, attempt.detail),
            )

    def record_attempts(self, attempts: tuple[CurrentBarNodeAttempt, ...], observed_at: datetime, interval_start: datetime) -> None:
        if attempts == ():
            return
        self._run_transaction(lambda cursor: self._write_attempts(cursor, attempts, observed_at, interval_start))

    def cleanup_retention(self, now: datetime) -> dict[str, int]:
        """Idempotently retain selected staging revisions for five completed SSE trading days."""

        def _cleanup(cursor: object) -> dict[str, int]:
            cursor.execute(
                """
                with cutoff as (
                  select trade_date as cutoff_date
                  from ref.trade_calendar
                  where exchange in ('SSE', 'SHSE') and is_open=true and trade_date <= (%s::timestamptz at time zone 'Asia/Shanghai')::date
                  order by trade_date desc offset 4 limit 1
                ), deleted_attempts as (
                  delete from live.stock_bar_provider_attempt attempts using cutoff
                  where attempts.interval_start::date < cutoff.cutoff_date
                  returning 1
                ), deleted_selected as (
                  delete from live.stock_bar_selected selected using cutoff
                  where selected.state in ('finalized', 'failed') and selected.interval_start::date < cutoff.cutoff_date
                  returning 1
                ), deleted_observations as (
                  delete from live.stock_bar_observation observations using cutoff
                  where observations.finalized_at is not null and observations.interval_start::date < cutoff.cutoff_date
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
        canonical = {
            "provider": bar.provider, "market": stock_market_name(bar.code), "code": bar.code,
            "freq": bar.freq, "interval_start": bar.interval_start.isoformat(), "native_trade_time": bar.native_trade_time,
            "open": bar.open, "high": bar.high, "low": bar.low, "close": bar.close,
            "volume": bar.volume, "amount": bar.amount, "unit_conversion": bar.unit_conversion,
        }
        observation_hash = hashlib.sha256(json.dumps(canonical, sort_keys=True, separators=(",", ":")).encode("utf-8")).hexdigest()

        def _stage(cursor: object) -> CurrentBarStagingResult:
            self._write_attempts(cursor, attempts, observed_at, bar.interval_start, bar.freq)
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
                (bar.provider, stock_market_name(bar.code), bar.code, bar.freq, bar.interval_start, observed_at, bar.native_trade_time,
                 bar.open, bar.high, bar.low, bar.close, bar.volume, bar.amount, bar.unit_conversion, observation_hash),
            )
            row = cursor.fetchone()
            cursor.execute(
                """
                insert into live.stock_bar_selected
                  (market, code, freq, interval_start, provider, observation_version, selection_reason, selected_at)
                values (%s, %s, %s, %s, %s, %s, %s, %s)
                on conflict (market, code, freq, interval_start) do update set
                  provider = excluded.provider,
                  observation_version = excluded.observation_version,
                  selection_reason = excluded.selection_reason,
                  selected_at = excluded.selected_at
                returning selected_at
                """,
                (stock_market_name(bar.code), bar.code, bar.freq, bar.interval_start, bar.provider, row["observation_version"], f"provider_priority:{bar.provider}", observed_at),
            )
            selected = cursor.fetchone()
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
                    """
                    select market,btrim(code) as code,freq,interval_start
                    from live.stock_bar_selected
                    where state='staged'
                      and interval_start + (case freq when '30m' then interval '30 minutes' else interval '1 minute' end)
                          + (%s * interval '1 second') <= %s
                    order by interval_start,code
                    for update skip locked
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
        if window_seconds <= 0:
            return ()
        frame = db_client.query_dataframe(
            """
            select market,btrim(code) as code,freq,interval_start,provider
            from live.stock_bar_selected
            where state='finalized' and selected_at >= %s - (%s * interval '1 second')
            order by interval_start,code
            """,
            (_as_shanghai(now), window_seconds),
        )
        return tuple(FinalizedCorrectionCandidate(str(row["market"]), str(row["code"]).strip(), _as_shanghai(row["interval_start"]), str(row["freq"]), str(row["provider"])) for _, row in frame.iterrows())

    def correct(self, candidate: FinalizedCorrectionCandidate, bar: NativeCurrentStockBar, observed_at: datetime, attempts: tuple[CurrentBarNodeAttempt, ...]) -> bool:
        if bar.provider != candidate.provider or bar.freq != candidate.freq or _as_shanghai(bar.interval_start) != candidate.interval_start:
            return False
        canonical = {"provider": bar.provider, "market": candidate.market, "code": candidate.code, "freq": candidate.freq, "interval_start": candidate.interval_start.isoformat(), "native_trade_time": bar.native_trade_time, "open": bar.open, "high": bar.high, "low": bar.low, "close": bar.close, "volume": bar.volume, "amount": bar.amount, "unit_conversion": bar.unit_conversion}
        observation_hash = hashlib.sha256(json.dumps(canonical, sort_keys=True, separators=(",", ":")).encode("utf-8")).hexdigest()
        fact_table = {"1m": "stock_bar_1m", "30m": "stock_bar_30m"}.get(candidate.freq)
        if fact_table is None:
            return False
        def _correct(cursor: object) -> bool:
            cursor.execute("select selected.provider,observations.observation_hash from live.stock_bar_selected selected join live.stock_bar_observation observations on observations.observation_version=selected.observation_version where selected.market=%s and selected.code=%s and selected.freq=%s and selected.interval_start=%s and selected.state='finalized' for update", (candidate.market, candidate.code, candidate.freq, candidate.interval_start))
            current = cursor.fetchone()
            if current is None or str(current["provider"]) != candidate.provider or str(current["observation_hash"]) == observation_hash:
                return False
            self._write_attempts(cursor, attempts, observed_at, candidate.interval_start, candidate.freq)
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
        if candidate.freq not in {"1m", "30m"} or bar.freq != candidate.freq or _as_shanghai(bar.interval_start) != _as_shanghai(candidate.interval_start):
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
                """
                select state from live.stock_bar_selected
                where market=%s and code=%s and freq=%s and interval_start=%s
                for update
                """,
                (candidate.market, candidate.code, candidate.freq, candidate.interval_start),
            )
            selected = cursor.fetchone()
            if selected is None or str(selected["state"]) != "staged":
                return False
            self._write_attempts(cursor, attempts, observed_at, candidate.interval_start, candidate.freq)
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
            fact_table = {"1m": "stock_bar_1m", "30m": "stock_bar_30m"}[candidate.freq]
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
                f"""
                with cleared as (
                  delete from readmodel.stock_bar_1m_daily_coverage
                  where market=%s and code=%s and trade_date=(%s::timestamptz at time zone 'Asia/Shanghai')::date
                ), refreshed as (
                  select market,code,bar_time::date as trade_date,count(*)::bigint as row_count,
                         min(bar_time) as first_bar_time,max(bar_time) as last_bar_time
                  from fact.stock_bar_1m bars
                  where market=%s and code=%s
                    and {valid_stock_minute("bars")}
                    and bar_time >= (%s::timestamptz at time zone 'Asia/Shanghai')::date
                    and bar_time < ((%s::timestamptz at time zone 'Asia/Shanghai')::date + interval '1 day')
                  group by market,code,bar_time::date
                  having count(distinct bar_time) = 240
                )
                insert into readmodel.stock_bar_1m_daily_coverage
                  (market,code,trade_date,row_count,first_bar_time,last_bar_time,updated_at)
                select market,code,trade_date,row_count,first_bar_time,last_bar_time,now() from refreshed
                on conflict (market,code,trade_date) do update set
                  row_count=excluded.row_count,first_bar_time=excluded.first_bar_time,
                  last_bar_time=excluded.last_bar_time,updated_at=excluded.updated_at
                """,
                (candidate.market, candidate.code, candidate.interval_start,
                 candidate.market, candidate.code, candidate.interval_start, candidate.interval_start),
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
        if request.freq not in {"1m", "30m"}:
            raise ValueError(f"current Bar frequency is unsupported: {request.freq}")
        current_minute = effective_now.replace(second=0, microsecond=0)
        target_interval = current_minute.replace(minute=(current_minute.minute // 30) * 30) if request.freq == "30m" else current_minute
        codes = _live_codes(request.codes)
        provider_result = self._provider.fetch(codes, effective_now, request.freq) if request.freq != "1m" else self._provider.fetch(codes, effective_now)
        observed_at = _as_shanghai(self._clock())
        bars_by_code = {bar.code: bar for bar in provider_result.bars if bar.freq == request.freq and _as_shanghai(bar.interval_start) == target_interval}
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


def ingest_current_stock_bars(request: CurrentBarRequest) -> LiveIngestResult:
    provider = WholeBarFallbackProvider()
    store = PostgresCurrentBarStore()
    # Request-driven finalization keeps the first release progressing even
    # before the periodic recovery loop is deployed; finalization failures are
    # reflected in its durable staging state and never expose a partial Bar.
    CurrentBarFinalizer(provider, store).finalize_due(request.effective_now)
    return LiveBarIngestor(provider=provider, store=store).ingest(request)


class CurrentBarFinalizer:
    def __init__(self, provider: CurrentBarProvider, store: CurrentBarFinalizationStore, grace_seconds: int = 7) -> None:
        if grace_seconds < 5 or grace_seconds > 10:
            raise ValueError("current Bar finalization grace must be between 5 and 10 seconds")
        self._provider = provider
        self._store = store
        self._grace_seconds = grace_seconds

    def finalize_due(self, now: datetime | None = None) -> dict[str, int]:
        observed_at = _as_shanghai(now or datetime.now(tz=SHANGHAI))
        candidates = self._store.list_due(observed_at, self._grace_seconds)
        finalized = deferred = failed = 0
        for candidate in candidates:
            try:
                refetched = self._provider.fetch((candidate.code,), candidate.interval_start, candidate.freq) if candidate.freq != "1m" else self._provider.fetch((candidate.code,), candidate.interval_start)
                bar = next((item for item in refetched.bars if item.code == candidate.code and _as_shanghai(item.interval_start) == candidate.interval_start), None)
                if bar is None:
                    deferred += 1
                    continue
                if self._store.finalize(candidate, bar, observed_at, refetched.attempts):
                    finalized += 1
                else:
                    deferred += 1
            except StrictReadViolation:
                raise
            except Exception:
                failed += 1
        return {"candidates": len(candidates), "finalized": finalized, "deferred": deferred, "failed": failed}


class CurrentBarCorrector:
    def __init__(self, store: PostgresCurrentBarStore, window_seconds: int = 300) -> None:
        self._store = store
        self._window_seconds = window_seconds

    def correct_due(self, now: datetime) -> dict[str, int]:
        candidates = self._store.list_correction_candidates(now, self._window_seconds)
        corrected = unchanged = failed = 0
        for candidate in candidates:
            try:
                provider = PackageCurrentBarProvider(candidate.provider)
                result = provider.fetch((candidate.code,), candidate.interval_start, candidate.freq) if candidate.freq != "1m" else provider.fetch((candidate.code,), candidate.interval_start)
                bar = next((item for item in result.bars if item.code == candidate.code and item.provider == candidate.provider and item.freq == candidate.freq and _as_shanghai(item.interval_start) == candidate.interval_start), None)
                if bar is None or not self._store.correct(candidate, bar, now, result.attempts): unchanged += 1
                else: corrected += 1
            except StrictReadViolation:
                raise
            except Exception: failed += 1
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
