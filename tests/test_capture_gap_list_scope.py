from __future__ import annotations

import pandas as pd

from quotemux.store import capture_gaps


def test_broad_gap_list_scopes_only_intraday_rows(monkeypatch):
    queries = []
    monkeypatch.setattr(
        capture_gaps,
        "query_dataframe",
        lambda sql, params: queries.append((sql, params)) or pd.DataFrame(),
    )

    repository = capture_gaps.CaptureGapRepository()
    repository._schema_ready = True
    repository.list()

    assert len(queries) == 1
    query, params = queries[0]
    assert "capability_id <> %s" in query
    assert "market_data_capture_gaps.market = 'SHSE'" in query
    assert "market_data_capture_gaps.market = 'SZSE'" in query
    assert params[0] == capture_gaps.INTRADAY_CAPABILITY_ID
