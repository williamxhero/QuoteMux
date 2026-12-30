from __future__ import annotations

import hashlib
import json

import pandas as pd

from quotemux import stocks
from quotemux.store import capture
from platform_models import StockQuoteItem


def _quote(code: str, *, close: float | None = 10.0, amount: float | None = 100.0) -> StockQuoteItem:
    return StockQuoteItem(
        code=code,
        trade_time="2026-12-23",
        freq="1d",
        open=10.0,
        high=10.0,
        low=10.0,
        close=close,
        pre_close=9.0,
        pct_chg=1.0,
        volume=10.0,
        amount=amount,
    )


def test_snapshot_coverage_error_reports_bounded_deterministic_key_groups(monkeypatch):
    codes = [f"{value:06d}" for value in range(1, 56)]
    active = pd.DataFrame([{"code": code} for code in codes])
    monkeypatch.setattr(stocks, "load_stock_active_codes_frame", lambda trade_date: active)
    items = [_quote(code) for code in codes if code not in {"000001", "000002", "000003", "000004"}]
    items.extend([_quote("000003", close=None), _quote("000004"), _quote("000004"), _quote("900001")])

    try:
        stocks._assert_daily_snapshot_coverage("2026-12-23", items, 55, 0)
    except stocks.StockDailySnapshotCoverageError as exc:
        diagnostic = exc.capture_diagnostics
    else:
        raise AssertionError("incomplete snapshot should fail")

    groups = diagnostic["groups"]
    assert groups["missing"]["codes"] == ["000001", "000002", "000004"]
    assert groups["invalid"]["codes"] == ["000003"]
    assert groups["duplicate"]["codes"] == ["000004"]
    assert groups["unknown_or_scope_conflict"]["codes"] == ["900001"]
    assert groups["missing"]["count"] == 3
    assert len(diagnostic["difference_sha256"]) == 64

    second = stocks._daily_snapshot_coverage_diagnostics(
        "2026-12-23", codes, items, {code for code in codes if code not in {"000001", "000002", "000003", "000004"}}
    )
    assert second["difference_sha256"] == diagnostic["difference_sha256"]


def test_snapshot_diagnostics_truncate_codes_but_keep_full_count(monkeypatch):
    codes = [f"{value:06d}" for value in range(1, 121)]
    active = pd.DataFrame([{"code": code} for code in codes])
    monkeypatch.setattr(stocks, "load_stock_active_codes_frame", lambda trade_date: active)
    items = [_quote(code) for code in codes if code not in {f"{value:06d}" for value in range(1, 61)}]

    try:
        stocks._assert_daily_snapshot_coverage("2026-12-23", items, 120, 0)
    except stocks.StockDailySnapshotCoverageError as exc:
        missing = exc.capture_diagnostics["groups"]["missing"]
        digest = exc.capture_diagnostics["difference_sha256"]
    else:
        raise AssertionError("incomplete snapshot should fail")

    assert missing["count"] == 60
    assert len(missing["codes"]) == 50
    assert missing["codes"][0] == "000001"
    assert missing["codes"][-1] == "000050"
    assert missing["truncated"] is True
    second = stocks._daily_snapshot_coverage_diagnostics(
        "2026-12-23", codes, items, {f"{value:06d}" for value in range(61, 121)}, codes
    )
    assert second["difference_sha256"] == digest


def test_unknown_key_detail_is_bounded_and_keeps_full_key_digest():
    long_code = "9" * 100_000
    diagnostic = stocks._daily_snapshot_coverage_diagnostics(
        "2026-12-23", ["000001"], [_quote(long_code)], set()
    )
    group = diagnostic["groups"]["unknown_or_scope_conflict"]
    assert group["count"] == 1
    assert group["codes"] == [long_code[: stocks.DAILY_SNAPSHOT_DIAGNOSTIC_CODE_LENGTH_LIMIT]]
    assert len(group["codes"][0]) == stocks.DAILY_SNAPSHOT_DIAGNOSTIC_CODE_LENGTH_LIMIT
    assert group["code_sha256"] == [hashlib.sha256(long_code.encode()).hexdigest()]
    assert len(json.dumps(diagnostic)) < 5_000


def test_snapshot_coverage_checks_requested_offset_page(monkeypatch):
    codes = [f"{value:06d}" for value in range(1, 6)]
    active = pd.DataFrame([{"code": code} for code in codes])
    monkeypatch.setattr(stocks, "load_stock_active_codes_frame", lambda trade_date: active)
    items = [_quote(code) for code in codes if code != "000003"]

    try:
        stocks._assert_daily_snapshot_coverage("2026-12-23", items, 2, 2)
    except stocks.StockDailySnapshotCoverageError as exc:
        assert exc.capture_diagnostics["groups"]["missing"]["codes"] == ["000003"]
        assert exc.capture_diagnostics["groups"]["out_of_page"]["codes"] == ["000001", "000002", "000005"]
        assert exc.capture_diagnostics["groups"]["unknown_or_scope_conflict"]["count"] == 0
    else:
        raise AssertionError("requested page contains a missing key")


def test_snapshot_coverage_detects_equal_row_count_with_wrong_key(monkeypatch):
    codes = ["000001", "000002", "000003"]
    active = pd.DataFrame([{"code": code} for code in codes])
    monkeypatch.setattr(stocks, "load_stock_active_codes_frame", lambda trade_date: active)
    items = [_quote("000001"), _quote("000002"), _quote("900001")]

    try:
        stocks._assert_daily_snapshot_coverage("2026-12-23", items, 3, 0)
    except stocks.StockDailySnapshotCoverageError as exc:
        diagnostic = exc.capture_diagnostics
    else:
        raise AssertionError("equal row count with a substituted key should fail")

    assert len(items) == diagnostic["expected_count"] == 3
    assert diagnostic["actual_count"] == 2
    assert diagnostic["groups"]["missing"]["codes"] == ["000003"]
    assert diagnostic["groups"]["unknown_or_scope_conflict"]["codes"] == ["900001"]


def test_snapshot_coverage_rejects_duplicate_complete_rows(monkeypatch):
    codes = ["000001", "000002", "000003"]
    active = pd.DataFrame([{"code": code} for code in codes])
    monkeypatch.setattr(stocks, "load_stock_active_codes_frame", lambda trade_date: active)
    items = [_quote(code) for code in codes] + [_quote("000003")]

    try:
        stocks._assert_daily_snapshot_coverage("2026-12-23", items, 3, 0)
    except stocks.StockDailySnapshotCoverageError as exc:
        diagnostic = exc.capture_diagnostics
    else:
        raise AssertionError("duplicate snapshot key should fail")

    assert diagnostic["expected_count"] == 3
    assert diagnostic["actual_count"] == 2
    assert diagnostic["groups"]["missing"]["codes"] == ["000003"]
    assert diagnostic["groups"]["duplicate"]["codes"] == ["000003"]


def test_snapshot_coverage_rejects_duplicate_complete_rows_even_when_all_codes_are_present(monkeypatch):
    codes = ["000001", "000002"]
    active = pd.DataFrame([{"code": code} for code in codes])
    monkeypatch.setattr(stocks, "load_stock_active_codes_frame", lambda trade_date: active)
    items = [_quote(code) for code in codes] + [_quote("000001")]

    try:
        stocks._assert_daily_snapshot_coverage("2026-12-23", items, 2, 0)
    except stocks.StockDailySnapshotCoverageError as exc:
        diagnostic = exc.capture_diagnostics
    else:
        raise AssertionError("duplicate complete rows must fail coverage")

    assert diagnostic["actual_count"] == 1
    assert diagnostic["groups"]["duplicate"]["codes"] == ["000001"]


def test_snapshot_request_refetches_the_code_with_duplicate_rows(monkeypatch):
    codes = ["000001", "000002"]
    active = pd.DataFrame([{"code": code} for code in codes])
    monkeypatch.setattr(stocks, "load_stock_active_codes_frame", lambda trade_date: active)
    items = [_quote(code) for code in codes] + [_quote("000001")]

    assert stocks._build_snapshot_requests("2026-12-23", items, 2, 0) == [(["000001"], "2026-12-23")]


def test_capture_failed_batch_preserves_snapshot_diagnostics():
    job = capture.QuoteMuxCaptureJob.__new__(capture.QuoteMuxCaptureJob)
    diagnostic = {"schema": "stock-daily-snapshot-key-diagnostics-v1", "groups": {"missing": {"count": 1}}}
    error = stocks.StockDailySnapshotCoverageError("incomplete", diagnostic)
    job._run_capture_batch = lambda request: (_ for _ in ()).throw(error)
    policy = capture.CapturePolicy(
        capability_id="stocks.quotes.daily_snapshot",
        enabled=True,
        cadence="daily",
        run_time=__import__("datetime").time(0),
        timezone="UTC",
        weekday=None,
        month=None,
        month_day=None,
        scope_profile="stocks",
        window_count=1,
        batch_size=1,
        notes="",
    )

    result = job._execute_requests(policy, (capture.CaptureRequest(policy.capability_id, {"trade_date": "2026-12-23"}),))

    assert result.failed_batches[0]["diagnostics"] == diagnostic


def test_capture_ignores_diagnostics_from_another_capability():
    job = capture.QuoteMuxCaptureJob.__new__(capture.QuoteMuxCaptureJob)
    error = RuntimeError("ordinary failure")
    error.capture_diagnostics_version = 1
    error.capture_diagnostics = {"unbounded": "x" * 100_000}
    job._run_capture_batch = lambda request: (_ for _ in ()).throw(error)
    request = capture.CaptureRequest("stocks.quotes.intraday", {})
    policy = capture.CapturePolicy(
        capability_id=request.capability_id,
        enabled=True,
        cadence="daily",
        run_time=__import__("datetime").time(0),
        timezone="UTC",
        weekday=None,
        month=None,
        month_day=None,
        scope_profile="stocks",
        window_count=1,
        batch_size=1,
        notes="",
    )

    result = job._execute_requests(policy, (request,))

    assert result.failed_batches[0] == {"request_identity": {}, "error": "ordinary failure"}

def test_duplicate_cache_cannot_override_clean_local_fact(monkeypatch):
    from types import SimpleNamespace
    from quotemux import query_engine as engine

    day = "2026-12-23"
    good = _quote("600000")
    stale = _quote("600000", amount=999)
    monkeypatch.setattr(stocks, "get_local_stock_daily_snapshot_full", lambda _: [good])
    monkeypatch.setattr(stocks, "load_stock_active_codes_frame", lambda _: pd.DataFrame([{"code": good.code}]))
    monkeypatch.setattr(engine, "load_store_result", lambda *_: ([stale, stale], SimpleNamespace(hit=True, status="hit")))
    monkeypatch.setattr(engine, "store_result", lambda *args: SimpleNamespace(status="write"))
    monkeypatch.setattr(
        stocks.QuoteMuxSettings,
        "get_contract_source_order",
        lambda self, capability_id, fallback: (),
    )
    monkeypatch.setattr(
        engine,
        "get_config_runtime",
        lambda: SimpleNamespace(
            get_active_snapshot=lambda: SimpleNamespace(profile_id="test", version="1")
        ),
    )
    written = []
    monkeypatch.setattr(stocks, "get_fact_ref_writer", lambda _: lambda rows: written.extend(rows) or True)
    result = stocks.QuoteMuxStocks(stocks.QuoteMuxSettings()).get_daily_snapshot(stocks.StockDailySnapshotRequest(trade_date=day))
    assert result == [good]
    assert written == []


def test_provider_snapshot_discards_only_ambiguous_keys_before_merge(monkeypatch):
    from types import SimpleNamespace
    day = "2026-12-23"
    good = _quote("600000")
    duplicate = _quote("000001")
    placeholder = _quote("000002").model_copy(update={"pre_close": 10, "amount": 0, "volume": 0})
    monkeypatch.setattr(stocks, "_source_package_call", lambda *_: [duplicate, good, duplicate, placeholder])
    monkeypatch.setattr(stocks.SourceInstanceExecutor, "build_steps", lambda self, contract, handlers, order: handlers)
    handlers = stocks._build_daily_snapshot_steps(stocks.QuoteMuxSettings())
    for factory in handlers.values():
        assert factory(SimpleNamespace(package_id="offline"))(["000001", "600000"], day) == [good]
