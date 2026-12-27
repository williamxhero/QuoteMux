from __future__ import annotations

from datetime import date, datetime
from math import isfinite

import pandas as pd

from platform_models import ConceptCatalogItem, ConceptMemberHistoryItem, ConceptMemberItem, ConceptQuoteItem, EtfCatalogItem, EtfDailyQuoteItem, HLSignalItem, IndexCatalogItem, IndexQuoteItem, NameHistoryItem, StockBasicInfo, TradingCalendarItem
from quotemux.infra.common import build_time_bounds, format_date_value, format_datetime_value, normalize_index_code
from quotemux.infra.db.market_reads import load_concept_daily_frame, load_concept_daily_snapshot_frame, load_etf_daily_frame, load_index_daily_frame, load_latest_complete_concept_daily_snapshot_frame, load_latest_complete_concept_daily_snapshot_ids, load_stock_intraday_frame
from quotemux.infra.db.reference_reads import load_concept_catalog_frame, load_concept_member_history_frame, load_concept_members_frame, load_etf_catalog_frame, load_index_catalog_frame, load_stock_catalog_frame, load_stock_hl_frame, load_stock_name_history_frame, load_trade_calendar_frame
from quotemux.stock_scope import scoped_stock_code


def _scoped_code_or_empty(value: object) -> str:
    text = str(value or "").strip()
    return "" if text == "" else scoped_stock_code(text)


def _frame_to_stock_quote_items(frame: pd.DataFrame, freq: str):
    from platform_models import StockQuoteItem

    if frame.empty:
        return []
    work = frame.copy()
    work["trade_time"] = pd.to_datetime(work["trade_time"], errors="coerce")
    work = work.dropna(subset=["trade_time"])
    items: list[StockQuoteItem] = []
    for code, code_frame in work.groupby("code", sort=False):
        result_frame = code_frame.drop(columns=["code"]).sort_values("trade_time")
        for row in result_frame.to_dict("records"):
            items.append(
                StockQuoteItem(
                    code=str(code).zfill(6),
                    trade_time=format_datetime_value(row["trade_time"], freq),
                    freq=freq,
                    open=float(row["open"]) if pd.notna(row["open"]) else None,
                    high=float(row["high"]) if pd.notna(row["high"]) else None,
                    low=float(row["low"]) if pd.notna(row["low"]) else None,
                    close=float(row["close"]) if pd.notna(row["close"]) else None,
                    pre_close=float(row["pre_close"]) if "pre_close" in row and pd.notna(row["pre_close"]) else None,
                    change=float(row["change"]) if "change" in row and pd.notna(row["change"]) else None,
                    pct_chg=float(row["pct_chg"]) if "pct_chg" in row and pd.notna(row["pct_chg"]) else None,
                    volume=float(row["volume"]) if pd.notna(row["volume"]) else None,
                    amount=float(row["amount"]) if pd.notna(row["amount"]) else None,
                    adjust="none",
                )
            )
    return items


def get_local_stock_intraday_quotes(codes: list[str], freq: str, trade_date: str, start_date: str, end_date: str, start_time: str, end_time: str, count: int | None) -> list[object]:
    if freq not in {"1m", "5m", "30m"}:
        return []
    request_start_dt, request_end_dt = build_time_bounds(trade_date, start_date, end_date, start_time, end_time, count, True)
    normalized_codes = [_scoped_code_or_empty(code) for code in codes]
    normalized_codes = [code for code in dict.fromkeys(normalized_codes) if code]
    raw_frame = load_stock_intraday_frame(normalized_codes, request_start_dt, request_end_dt, freq)
    items = _frame_to_stock_quote_items(raw_frame, freq)
    if count:
        grouped: dict[str, list[object]] = {}
        for item in items:
            grouped.setdefault(str(item.code), []).append(item)
        trimmed: list[object] = []
        for code_items in grouped.values():
            trimmed.extend(sorted(code_items, key=lambda item: item.trade_time)[-count:])
        return trimmed
    return items


def get_local_etf_catalog(ts_codes: list[str], name: str, include_delisted: bool) -> list[EtfCatalogItem]:
    frame = load_etf_catalog_frame(ts_codes, name, include_delisted)
    if frame.empty:
        return []
    return [
        EtfCatalogItem(
            ts_code=str(row["ts_code"]),
            code=str(row["code"]),
            market=str(row["market"]),
            name=str(row["name"]),
            fund_type=str(row["fund_type"]),
            management=str(row["management"]),
            custodian=str(row["custodian"]),
            list_date=format_date_value(row["list_date"]),
            delist_date=format_date_value(row["delist_date"]),
        )
        for _, row in frame.iterrows()
    ]


def get_local_etf_daily_quotes(ts_codes: list[str], trade_date: str, start_date: str, end_date: str) -> list[EtfDailyQuoteItem]:
    request_start_dt, request_end_dt = build_time_bounds(trade_date, start_date, end_date, "", "", None, False)
    start_text = request_start_dt.strftime("%Y-%m-%d") if request_start_dt is not None else ""
    end_text = request_end_dt.strftime("%Y-%m-%d") if request_end_dt is not None else ""
    frame = load_etf_daily_frame(ts_codes, start_text, end_text)
    if frame.empty:
        return []
    return [
        EtfDailyQuoteItem(
            ts_code=str(row["ts_code"]),
            trade_date=format_date_value(row["trade_date"]),
            open=float(row["open"]) if pd.notna(row["open"]) else None,
            high=float(row["high"]) if pd.notna(row["high"]) else None,
            low=float(row["low"]) if pd.notna(row["low"]) else None,
            close=float(row["close"]) if pd.notna(row["close"]) else None,
            pre_close=float(row["pre_close"]) if pd.notna(row["pre_close"]) else None,
            change=float(row["change"]) if pd.notna(row["change"]) else None,
            pct_chg=float(row["pct_chg"]) if pd.notna(row["pct_chg"]) else None,
            volume=float(row["volume"]) if pd.notna(row["volume"]) else None,
            amount=float(row["amount"]) if pd.notna(row["amount"]) else None,
        )
        for _, row in frame.iterrows()
    ]


def get_local_stock_hl_signal(code: str, trade_date: str, start_date: str, end_date: str) -> list[HLSignalItem]:
    actual_code = _scoped_code_or_empty(code)
    if actual_code == "":
        return []
    frame = load_stock_hl_frame(actual_code, format_date_value(trade_date), format_date_value(start_date), format_date_value(end_date))
    if frame.empty:
        return []
    items: list[HLSignalItem] = []
    for row in frame.to_dict("records"):
        if row.get("is_suspended") is not False:
            continue
        try:
            if not all(isfinite(row[k]) and row[k] > 0 for k in ("volume", "amount")):
                continue
            day = format_date_value(row["trade_date"])
            high_time, low_time = str(row["h_time"]), str(row["l_time"])
            high, low = (datetime.fromisoformat(t) for t in (high_time, low_time))
            if high.date().isoformat() != day or low.date().isoformat() != day:
                continue
            if min(len(high_time), len(low_time)) < 19 or high.tzinfo != low.tzinfo:
                continue
        except (KeyError, ValueError, TypeError, OverflowError):
            continue
        if high < low:
            first_extreme = "high"
            signal = "high_first"
        elif low < high:
            first_extreme = "low"
            signal = "low_first"
        else:
            first_extreme = ""
            signal = "same_time"
        items.append(
            HLSignalItem(
                code=actual_code,
                trade_date=day,
                first_extreme=first_extreme,
                high_time=high_time,
                low_time=low_time,
                signal=signal,
            )
        )
    return items


def get_local_index_quotes(index_codes: list[str], freq: str, trade_date: str, start_date: str, end_date: str, count: int | None) -> list[IndexQuoteItem]:
    if freq != "1d":
        return []
    request_start_dt, request_end_dt = build_time_bounds(trade_date, start_date, end_date, "", "", count, False)
    start_text = request_start_dt.strftime("%Y-%m-%d") if request_start_dt is not None else ""
    end_text = request_end_dt.strftime("%Y-%m-%d") if request_end_dt is not None else ""
    normalized_codes = [normalize_index_code(code) for code in index_codes]
    normalized_codes = [code for code in dict.fromkeys(normalized_codes) if code]
    frame = load_index_daily_frame(normalized_codes, start_text, end_text)
    if frame.empty:
        return []
    work = frame.copy()
    work["trade_time"] = pd.to_datetime(work["trade_time"], errors="coerce")
    work = work.dropna(subset=["trade_time"])
    items: list[IndexQuoteItem] = []
    for index_code, group in work.groupby("index_code", sort=False):
        group_frame = group.drop(columns=["index_code"]).sort_values("trade_time")
        if "volume" not in group_frame:
            group_frame["volume"] = pd.NA
        result_frame = group_frame.copy()
        for _, row in result_frame.iterrows():
            items.append(
                IndexQuoteItem(
                    index_code=str(index_code),
                    trade_time=format_datetime_value(row["trade_time"], freq),
                    freq=freq,
                    open=float(row["open"]) if pd.notna(row["open"]) else None,
                    high=float(row["high"]) if pd.notna(row["high"]) else None,
                    low=float(row["low"]) if pd.notna(row["low"]) else None,
                    close=float(row["close"]) if pd.notna(row["close"]) else None,
                    pre_close=float(row["pre_close"]) if "pre_close" in row and pd.notna(row["pre_close"]) else None,
                    change=float(row["change"]) if "change" in row and pd.notna(row["change"]) else None,
                    pct_chg=float(row["pct_chg"]) if "pct_chg" in row and pd.notna(row["pct_chg"]) else None,
                    volume=float(row["volume"]) if "volume" in row and pd.notna(row["volume"]) else None,
                    amount=float(row["amount"]) if pd.notna(row["amount"]) else None,
                )
            )
    return items


def _frame_to_concept_quote_items(frame: pd.DataFrame) -> list[ConceptQuoteItem]:
    if frame.empty:
        return []
    work = frame.copy()
    work["trade_time"] = pd.to_datetime(work["trade_time"], errors="coerce")
    work = work.dropna(subset=["trade_time"])
    items: list[ConceptQuoteItem] = []
    for _, row in work.iterrows():
        items.append(
            ConceptQuoteItem(
                concept_id=str(row["concept_id"]),
                concept_name=str(row["concept_name"]) if "concept_name" in row and pd.notna(row["concept_name"]) else "",
                trade_time=format_datetime_value(row["trade_time"], "1d"),
                freq="1d",
                open=float(row["open"]) if pd.notna(row["open"]) else None,
                high=float(row["high"]) if pd.notna(row["high"]) else None,
                low=float(row["low"]) if pd.notna(row["low"]) else None,
                close=float(row["close"]) if pd.notna(row["close"]) else None,
                pre_close=float(row["pre_close"]) if "pre_close" in row and pd.notna(row["pre_close"]) else None,
                change=float(row["change"]) if "change" in row and pd.notna(row["change"]) else None,
                pct_chg=float(row["pct_chg"]) if "pct_chg" in row and pd.notna(row["pct_chg"]) else None,
                volume=float(row["volume"]) if "volume" in row and pd.notna(row["volume"]) else None,
                amount=float(row["amount"]) if "amount" in row and pd.notna(row["amount"]) else None,
            )
        )
    return items


def get_local_concept_quotes(concept_ids: list[str], freq: str, trade_date: str, start_date: str, end_date: str, count: int | None) -> list[ConceptQuoteItem]:
    if freq != "1d":
        return []
    request_start_dt, request_end_dt = build_time_bounds(trade_date, start_date, end_date, "", "", count, False)
    start_text = request_start_dt.strftime("%Y-%m-%d") if request_start_dt is not None else ""
    end_text = request_end_dt.strftime("%Y-%m-%d") if request_end_dt is not None else ""
    frame = load_concept_daily_frame(concept_ids, start_text, end_text)
    return _frame_to_concept_quote_items(frame)


def get_local_concept_daily_snapshot(trade_date: str, limit: int, offset: int) -> list[ConceptQuoteItem]:
    actual_trade_date = format_date_value(trade_date)
    if actual_trade_date == "":
        return []
    frame = load_concept_daily_snapshot_frame(actual_trade_date, limit, offset)
    return _frame_to_concept_quote_items(frame)


def get_latest_complete_concept_daily_snapshot_ids(trade_date: str, limit: int, offset: int) -> list[str]:
    return load_latest_complete_concept_daily_snapshot_ids(format_date_value(trade_date), limit, offset)


def get_latest_complete_concept_daily_snapshot(trade_date: str, limit: int, offset: int) -> list[ConceptQuoteItem]:
    frame = load_latest_complete_concept_daily_snapshot_frame(format_date_value(trade_date), limit, offset)
    return _frame_to_concept_quote_items(frame)


def get_local_trading_calendar(exchange: str, start_date: str, end_date: str, is_open: bool | None) -> list[TradingCalendarItem]:
    frame = load_trade_calendar_frame(exchange, start_date, end_date, is_open)
    if frame.empty:
        return []
    return [TradingCalendarItem(exchange=exchange or "SSE", trade_date=format_date_value(row["trade_date"]), is_open=bool(row["is_open"])) for _, row in frame.iterrows()]


def get_local_stock_catalog(codes: list[str], name: str, exchange: str, list_status: str, include_delisted: bool) -> list[StockBasicInfo]:
    listed_filter = "" if include_delisted else "listed"
    frame = load_stock_catalog_frame(codes, name, _normalize_ref_market(exchange), listed_filter or _normalize_list_status(list_status))
    if frame.empty:
        return []
    items: list[StockBasicInfo] = []
    for _, row in frame.iterrows():
        delist_date = format_date_value(row["delisted_date"])
        list_status_text = "D" if delist_date else "L"
        items.append(
            StockBasicInfo(
                code=str(row["code"]).zfill(6),
                name=str(row["name"]),
                exchange=str(row["market"]),
                market=str(row["listing_board"]),
                list_status=list_status_text,
                list_date=format_date_value(row["listed_date"]),
                delist_date=delist_date,
                industry=str(row["industry"]),
                listing_board=str(row["listing_board"]),
                area="",
            )
        )
    return items


def get_local_stock_name_history(code: str, start_date: str, end_date: str) -> list[NameHistoryItem]:
    actual_code = _scoped_code_or_empty(code)
    if actual_code == "":
        return []
    frame = load_stock_name_history_frame(actual_code, format_date_value(start_date), format_date_value(end_date))
    if frame.empty:
        return []
    return [NameHistoryItem(code=str(row["code"]).zfill(6), name=str(row["name"]), start_date=format_date_value(row["valid_from"]), end_date=format_date_value(row["valid_to"]), ann_date="") for _, row in frame.iterrows()]


def _normalize_ref_market(value: str) -> str:
    text = value.upper()
    if text in {"SSE", "SH", "SHSE"}:
        return "SHSE"
    if text in {"SZSE", "SZ"}:
        return "SZSE"
    if text in {"BSE", "BJ", "BJSE"}:
        return "BJSE"
    return value


def _normalize_list_status(value: str) -> str:
    text = value.upper()
    if text in {"L", "LISTED", "ACTIVE"}:
        return "listed"
    if text in {"D", "DELISTED", "INACTIVE"}:
        return "delisted"
    return value


def get_local_concept_catalog(status: str) -> list[ConceptCatalogItem]:
    frame = load_concept_catalog_frame(status)
    if frame.empty:
        return []
    return [ConceptCatalogItem(concept_id=str(row["concept_id"]), concept_name=str(row["name"]), category=str(row["concept_type"]), status="inactive" if format_date_value(row["delisted_date"]) else "active") for _, row in frame.iterrows()]


def get_local_concept_profile(concept_id: str) -> list[ConceptCatalogItem]:
    return [item for item in get_local_concept_catalog("") if item.concept_id == concept_id]


def get_local_concept_members(concept_id: str, trade_date: str) -> list[ConceptMemberItem]:
    actual_trade_date = format_date_value(trade_date) or date.today().strftime("%Y-%m-%d")
    frame = load_concept_members_frame(concept_id, actual_trade_date)
    if frame.empty:
        return []
    return [ConceptMemberItem(concept_id=str(row["concept_id"]), code=str(row["code"]).zfill(6), name=str(row["name"]), join_date=format_date_value(row["join_date"])) for _, row in frame.iterrows()]


def get_local_concept_member_history(concept_id: str, start_date: str, end_date: str) -> list[ConceptMemberHistoryItem]:
    actual_start_date = format_date_value(start_date)
    actual_end_date = format_date_value(end_date)
    frame = load_concept_member_history_frame(concept_id)
    if frame.empty:
        return []
    items: list[ConceptMemberHistoryItem] = []
    for _, row in frame.iterrows():
        valid_from = format_date_value(row["valid_from"])
        valid_to = format_date_value(row["valid_to"])
        if actual_end_date != "" and valid_from != "" and valid_from > actual_end_date:
            continue
        if actual_start_date != "" and valid_to != "" and valid_to < actual_start_date:
            continue
        items.append(ConceptMemberHistoryItem(concept_id=str(row["concept_id"]), code=str(row["code"]).zfill(6), name=str(row["name"]), effective_date=valid_from, action="in"))
        if valid_to != "":
            items.append(ConceptMemberHistoryItem(concept_id=str(row["concept_id"]), code=str(row["code"]).zfill(6), name=str(row["name"]), effective_date=valid_to, action="out"))
    return sorted(items, key=lambda item: (item.effective_date, item.code, item.action))


def get_local_index_catalog(index_codes: list[str]) -> list[IndexCatalogItem]:
    frame = load_index_catalog_frame(index_codes)
    if frame.empty:
        return []
    return [IndexCatalogItem(index_code=str(row["index_code"]), index_name=str(row["index_name"]), category=str(row["category"]), market=str(row["market"]), publisher=str(row["publisher"]), list_date=format_date_value(row["list_date"]), status=str(row["status"])) for _, row in frame.iterrows()]


def get_local_index_profile(index_code: str) -> list[IndexCatalogItem]:
    return get_local_index_catalog([index_code])
