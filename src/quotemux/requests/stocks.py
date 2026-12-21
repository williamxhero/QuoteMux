from __future__ import annotations

from typing import Literal

from pydantic import BaseModel, Field, field_validator

from quotemux.stock_scope import scoped_stock_code


class StockQuotesRequest(BaseModel):
    codes: list[str] = Field(default_factory=list)
    freq: str = "1d"
    trade_date: str = ""
    start_date: str = ""
    end_date: str = ""
    start_time: str = ""
    end_time: str = ""
    count: int | None = None
    adjust: str = "none"
    limit: int | None = None
    skip_suspended: bool = True
    skip_st: bool = False
    fill_missing: bool = False
    meta_detail: Literal["summary", "full"] = "summary"
    data_version: str = ""

    @field_validator("codes", mode="before")
    @classmethod
    def _normalize_codes(cls, value: object) -> list[str]:
        if value is None:
            return []
        items = value if isinstance(value, list) else [value]
        normalized: list[str] = []
        for item in items:
            text = str(item).strip()
            if not text:
                continue
            normalized.append(scoped_stock_code(text))
        return list(dict.fromkeys(normalized))


class StockDailySnapshotRequest(BaseModel):
    trade_date: str
    limit: int = 200
    offset: int = 0
    skip_suspended: bool = True
    skip_st: bool = False


class StockDailyLocalWindowRequest(BaseModel):
    start_date: str
    end_date: str
    limit: int = 50000
    offset: int = 0
    skip_suspended: bool = True
    skip_st: bool = False

