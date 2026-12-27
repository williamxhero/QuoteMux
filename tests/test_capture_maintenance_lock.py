from __future__ import annotations

import os
from collections.abc import Iterator

import psycopg
import pytest

from quotemux.capabilities import get_capability_config_root
from quotemux.store import capture


class _FakeConnection:
    def __init__(self, persisted: list[str], busy: str = "") -> None:
        self.persisted = persisted
        self.busy = busy
        self.autocommit = False
        self.closed = False
        self.lock_requests: list[str] = []

    def execute(self, query: str, params: tuple[str, ...] = ()) -> _FakeResult:
        if query == "select capability_id from capability_capture_policy":
            return _FakeResult([{"capability_id": value} for value in self.persisted])
        assert query == capture._CAPTURE_LOCK_SQL
        capability_id = params[0]
        self.lock_requests.append(capability_id)
        return _FakeResult([{"locked": capability_id != self.busy}])

    def close(self) -> None:
        self.closed = True


class _FakeResult:
    def __init__(self, rows: list[dict[str, object]]) -> None:
        self.rows = rows

    def fetchall(self) -> list[dict[str, object]]:
        return self.rows

    def fetchone(self) -> dict[str, object] | None:
        return self.rows[0] if self.rows else None


def _expected_capabilities(connection: _FakeConnection) -> set[str]:
    expected = set(connection.persisted)
    expected.update(spec.capability_id for spec in capture.DEFAULT_CAPTURE_POLICY_SPECS)
    expected.update(
        get_capability_config_root(capability) for capability in tuple(expected)
    )
    return expected


def test_maintenance_lock_reserves_persisted_default_and_alias_roots(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    alias = "stocks.quotes"
    root = get_capability_config_root(alias)
    connection = _FakeConnection([alias, "custom.capture"])
    monkeypatch.setattr(capture, "_connect_capture_lock_database", lambda: connection)

    with capture.reserve_capture_locks_for_maintenance():
        assert connection.autocommit is True
        assert set(connection.lock_requests) == _expected_capabilities(connection)
        assert root in connection.lock_requests
        assert "custom.capture" in connection.lock_requests
        assert not connection.closed

    assert connection.closed


def test_maintenance_lock_rejects_busy_capture_and_releases_session(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    busy = capture.DEFAULT_CAPTURE_POLICY_SPECS[0].capability_id
    connection = _FakeConnection([], busy=busy)
    monkeypatch.setattr(capture, "_connect_capture_lock_database", lambda: connection)

    with (
        pytest.raises(capture.CaptureMaintenanceBusy, match=busy),
        capture.reserve_capture_locks_for_maintenance(),
    ):
        pytest.fail("maintenance must not start while a capture lock is held")

    assert connection.closed


def test_maintenance_lock_closes_session_when_caller_raises(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    connection = _FakeConnection([])
    monkeypatch.setattr(capture, "_connect_capture_lock_database", lambda: connection)

    with (
        pytest.raises(RuntimeError, match="deployment failed"),
        capture.reserve_capture_locks_for_maintenance(),
    ):
        raise RuntimeError("deployment failed")

    assert connection.closed


def test_maintenance_lock_wraps_database_connection_failure(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def fail() -> Iterator[None]:
        raise psycopg.OperationalError("database unavailable")

    monkeypatch.setattr(capture, "_connect_capture_lock_database", fail)

    with (
        pytest.raises(capture.CaptureMaintenanceBusy, match="database is unavailable"),
        capture.reserve_capture_locks_for_maintenance(),
    ):
        pass


@pytest.mark.skipif(
    os.getenv("QUOTEMUX_CAPTURE_MAINTENANCE_PG_TEST") != "1",
    reason="requires an explicitly selected isolated PostgreSQL test database",
)
def test_maintenance_and_capture_locks_are_mutually_exclusive_in_postgres() -> None:
    capabilities = {spec.capability_id for spec in capture.DEFAULT_CAPTURE_POLICY_SPECS}
    alias = "stocks.quotes"
    root = get_capability_config_root(alias)
    capabilities.update({alias, root, "custom.capture"})
    try:
        with capture._connect_capture_lock_database() as connection:
            connection.execute("drop table if exists capability_capture_policy")
            connection.execute(
                "create table capability_capture_policy (capability_id text primary key)"
            )
            for capability_id in sorted(capabilities):
                connection.execute(
                    "insert into capability_capture_policy (capability_id) values (%s)",
                    (capability_id,),
                )

        with capture.reserve_capture_locks_for_maintenance():
            for capability_id in capabilities:
                lock = capture.PostgresAdvisoryLock(capability_id)
                assert (
                    not lock.acquire()
                ), f"capture dispatch acquired maintenance lock for {capability_id}"

        capture_lock = capture.PostgresAdvisoryLock(root)
        assert capture_lock.acquire()
        try:
            with (
                pytest.raises(capture.CaptureMaintenanceBusy),
                capture.reserve_capture_locks_for_maintenance(),
            ):
                pytest.fail("maintenance acquired a lock held by capture dispatch")
        finally:
            capture_lock.release()
    finally:
        with capture._connect_capture_lock_database() as connection:
            connection.execute("drop table if exists capability_capture_policy")
