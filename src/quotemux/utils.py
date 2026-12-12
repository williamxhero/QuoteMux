from __future__ import annotations

from quotemux.infra.common import *
from quotemux.infra.common import normalize_index_code as _normalize_index_code
from quotemux.stock_scope import scoped_stock_code as _scoped_stock_code
from quotemux.index_scope import require_index_scope as _require_index_scope


def normalize_index_code(code: str) -> str:
    # API callers normalize before constructing an IndexQuotesRequest.
    _require_index_scope(code)
    return _normalize_index_code(code)



def normalize_stock_code(code: str) -> str:
    # Public consumers may normalize before constructing the stock request.
    return _scoped_stock_code(code) if code.strip() else ""
