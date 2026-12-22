from quotemux.capabilities.inventory import get_capability_definition
from quotemux.stocks import DAILY_QUOTE_SOURCE_ORDER


def test_daily_fallback_order_includes_installed_local_providers() -> None:
    assert DAILY_QUOTE_SOURCE_ORDER[-2:] == ("a_stock_data", "free_stockdb")
    assert "free_stockdb" in DAILY_QUOTE_SOURCE_ORDER


def test_daily_snapshot_allows_free_stockdb_and_daily_capability_remains_known() -> None:
    snapshot = get_capability_definition("stocks.quotes.daily_snapshot")
    daily = get_capability_definition("stocks.quotes.daily")
    assert "free_stockdb" in snapshot.allowed_packages
    assert daily.capability_id == "stocks.quotes.daily"
