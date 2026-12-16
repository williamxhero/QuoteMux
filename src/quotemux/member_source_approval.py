"""Verify a locally staged concept-member source bundle against an independent pin."""

from __future__ import annotations

import json
import os
import re
import stat
from dataclasses import asdict, dataclass
from hashlib import sha256
from importlib import import_module
from importlib.metadata import distribution
from pathlib import Path
from typing import Sequence, cast

from platform_models import BoardMemberItem, ConceptMemberItem
from quotemux.index_scope import concept_member_in_scope
from quotemux.infra.common import stock_market_name
from quotemux.infra.db.reference_reads import load_dated_concept_stock_codes
from quotemux.source_packages.installed_derived_core import _installed_wheel_file, _verify_installed_module
from quotemux.source_packages.manifest import SourcePackageManifest
from quotemux.stock_scope import scoped_stock_code


MEMBER_SOURCE_MANIFEST_FORMAT = "crawler_concept_members_v1"
MEMBER_SOURCE_MANIFEST_FORMAT_V2 = "crawler_concept_members_v2"
_PACKAGE_MODULE = "quotemux_packages.crawler_provider"
_PACKAGE_WHEEL_PATH = "quotemux_packages/crawler_provider"
_READER_NAME = "read_approved_concept_member_partition"
_PAIR_READER_NAME = "read_approved_ths_member_pair"


def is_member_source_sha256(value: object) -> bool:
    return isinstance(value, str) and re.fullmatch(r"[0-9a-f]{64}", value) is not None


@dataclass(frozen=True)
class _Partition:
    board_type: str
    board_code: str
    sha256: str
    row_count: int

    @property
    def alias(self) -> tuple[str, str]:
        return self.board_type, self.board_code


@dataclass(frozen=True)
class _ThsPair(_Partition):
    url_id: str
    catalog_sha256: str
    catalog_row_count: int


@dataclass(frozen=True)
class ApprovedMemberSource:
    root: Path
    manifest_sha256: str
    concept_id: str
    trade_date: str
    partitions: tuple[_Partition, ...]
    expected_members: tuple[tuple[str, str], ...]
    manifest_format: str = MEMBER_SOURCE_MANIFEST_FORMAT

    @property
    def aliases(self) -> tuple[tuple[str, str], ...]:
        aliases = [part.alias for part in self.partitions]
        aliases.extend(("ths", part.url_id) for part in self.partitions if isinstance(part, _ThsPair))
        return tuple(sorted(aliases))

    def receipt(self) -> dict[str, object]:
        return {
            "format": self.manifest_format,
            "manifest_sha256": self.manifest_sha256,
            "partitions": [asdict(part) for part in self.partitions],
        }


def _unique_json_fields(pairs: list[tuple[str, object]]) -> dict[str, object]:
    result = dict(pairs)
    if len(result) != len(pairs):
        raise ValueError("概念成分原始清单含重复字段")
    return result


def _partition(value: object, allow_pair: bool) -> _Partition:
    fields = {"board_type", "board_code", "sha256", "row_count"}
    pair_fields = fields | {"url_id", "catalog_sha256", "catalog_row_count"}
    if not isinstance(value, dict) or (set(value) != fields and not (allow_pair and set(value) == pair_fields)):
        raise ValueError("概念成分分片清单字段有误")
    board_type, board_code = value["board_type"], value["board_code"]
    digest, count = value["sha256"], value["row_count"]
    if (
        board_type not in ("em", "ths")
        or not isinstance(board_code, str)
        or re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_-]*", board_code) is None
        or not is_member_source_sha256(digest)
        or type(count) is not int or count < 0
    ):
        raise ValueError("概念成分分片的别名、SHA-256 或行数无效")
    if "url_id" in value:
        url_id, catalog_digest, catalog_count = value["url_id"], value["catalog_sha256"], value["catalog_row_count"]
        if (
            board_type != "ths" or count == 0
            or re.fullmatch(r"[0-9]{6}", board_code) is None
            or not isinstance(url_id, str) or re.fullmatch(r"[0-9]{6}", url_id) is None or url_id == board_code
            or not is_member_source_sha256(catalog_digest)
            or type(catalog_count) is not int or catalog_count <= 0
        ):
            raise ValueError("同花顺双编号分片的编号、目录摘要或行数无效")
        return _ThsPair(board_type, board_code, digest, count, url_id, catalog_digest, catalog_count)
    return _Partition(board_type, board_code, digest, count)


def _member_key(value: object) -> tuple[str, str]:
    if not isinstance(value, list) or len(value) != 2:
        raise ValueError("沪深成分键必须含市场和证券代码")
    market, code = value
    if (
        market not in ("SHSE", "SZSE") or not isinstance(code, str)
        or scoped_stock_code(code, market) != code or stock_market_name(code) != market
    ):
        raise ValueError("原始清单含无效或范围外的成分键")
    return market, code


def _read_local_manifest(root: Path) -> bytes:
    path = root / "manifest.json"
    flags = os.O_RDONLY | getattr(os, "O_BINARY", 0) | getattr(os, "O_NONBLOCK", 0)
    if os.open in os.supports_dir_fd and hasattr(os, "O_NOFOLLOW") and hasattr(os, "O_DIRECTORY"):
        root_fd = os.open(root, flags | os.O_NOFOLLOW | os.O_DIRECTORY)
        try:
            descriptor = os.open(path.name, flags | os.O_NOFOLLOW, dir_fd=root_fd)
        finally:
            os.close(root_fd)
    else:
        if path.resolve(strict=True) != path:
            raise ValueError("概念成分原始清单必须是包内普通文件")
        descriptor = os.open(path, flags)
    with os.fdopen(descriptor, "rb") as manifest:
        opened = os.fstat(manifest.fileno())
        if not stat.S_ISREG(opened.st_mode) or not os.path.samestat(opened, path.lstat()):
            raise ValueError("概念成分原始清单必须是包内普通文件")
        return manifest.read()


def load_approved_member_source(
    directory: str | Path,
    manifest_sha256: str,
    concept_id: str,
    trade_date: str,
    manifest_format: str = MEMBER_SOURCE_MANIFEST_FORMAT,
) -> ApprovedMemberSource:
    """Read manifest.json from the bundle and check its exact independently pinned bytes."""
    if not is_member_source_sha256(manifest_sha256):
        raise ValueError("概念成分原始清单必须提供标准 SHA-256")
    try:
        root = Path(directory).resolve(strict=True)
        content = _read_local_manifest(root)
    except OSError as exc:
        raise ValueError("概念成分本地数据包缺少可读清单") from exc
    if sha256(content).hexdigest() != manifest_sha256:
        raise ValueError("概念成分清单内容与独立审核摘要不符")
    value = json.loads(content.decode("utf-8"), object_pairs_hook=_unique_json_fields)
    if (
        not isinstance(value, dict)
        or set(value) != {"format", "concept_id", "trade_date", "partitions", "expected_members"}
        or manifest_format not in (MEMBER_SOURCE_MANIFEST_FORMAT, MEMBER_SOURCE_MANIFEST_FORMAT_V2)
        or value["format"] != manifest_format
        or value["concept_id"] != concept_id or value["trade_date"] != trade_date
    ):
        raise ValueError("概念成分清单版本或观察范围不符")
    parts, members = value["partitions"], value["expected_members"]
    if not isinstance(parts, list) or not parts or not isinstance(members, list) or not members:
        raise ValueError("概念成分清单缺少原始分片或待核验沪深成分")
    allow_pair = manifest_format == MEMBER_SOURCE_MANIFEST_FORMAT_V2
    partitions = tuple(sorted((_partition(part, allow_pair) for part in parts), key=lambda part: part.alias))
    if allow_pair:
        # All pairs in this bundle must share one exact-day catalog.
        if any(part.board_type == "ths" and not isinstance(part, _ThsPair) for part in partitions):
            raise ValueError("双编号清单的每个同花顺分片都必须固定当日双编号目录")
        pins = {(part.catalog_sha256, part.catalog_row_count) for part in partitions if isinstance(part, _ThsPair)}
        if len(pins) != 1:
            raise ValueError("双编号清单必须包含使用同一份当日目录的同花顺双编号分片")
    expected_members = tuple(sorted(_member_key(member) for member in members))
    bundle = ApprovedMemberSource(root, manifest_sha256, concept_id, trade_date, partitions, expected_members, manifest_format)
    aliases = bundle.aliases
    if len(set(aliases)) != len(aliases) or len(set(expected_members)) != len(members):
        raise ValueError("概念成分清单含重复分片或成分键")
    return bundle


def _installed_partition_reader(reader_name: str = _READER_NAME):
    package = distribution("quotemux-packages")
    _, manifest_content = _installed_wheel_file(package, f"{_PACKAGE_WHEEL_PATH}/quotemux_package.json")
    manifest = SourcePackageManifest.from_dict(json.loads(manifest_content))
    module_name = f"{_PACKAGE_MODULE}.approved_members"
    if (
        manifest.package_id != "crawler_provider" or manifest.origin != "builtin"
        or manifest.capability_support_level("concepts.members") != "native"
        or manifest.get_handler_target(reader_name) != f"{module_name}:{reader_name}"
    ):
        raise ValueError("已安装的成分来源包缺少审核分片读取入口")
    for name, path in (
        ("quotemux_packages", "quotemux_packages/__init__.py"),
        ("quotemux_packages._stock_scope", "quotemux_packages/_stock_scope.py"),
        (_PACKAGE_MODULE, f"{_PACKAGE_WHEEL_PATH}/__init__.py"),
        (module_name, f"{_PACKAGE_WHEEL_PATH}/approved_members.py"),
    ):
        _verify_installed_module(package, name, path)
        module = import_module(name)
    reader = getattr(module, reader_name, None)
    if not callable(reader) or reader.__module__ != module_name:
        raise ValueError("已安装的成分原件读取入口无效")
    return reader


def read_approved_member_observations(
    bundle: ApprovedMemberSource, current_aliases: Sequence[tuple[str, str]],
) -> list[ConceptMemberItem]:
    if set(current_aliases) != set(bundle.aliases):
        raise ValueError("成分原始清单与目标日有效来源别名清单不符")
    reader = _installed_partition_reader()
    pair_reader = None
    rows: list[BoardMemberItem] = []
    for part in bundle.partitions:
        if isinstance(part, _ThsPair):
            if pair_reader is None:
                pair_reader = _installed_partition_reader(_PAIR_READER_NAME)
            selected = pair_reader(
                bundle.root, part.board_code, part.url_id, bundle.trade_date,
                part.catalog_sha256, part.catalog_row_count, part.sha256, part.row_count,
            )
        else:
            selected = reader(bundle.root, part.board_type, part.board_code, bundle.trade_date, part.sha256, part.row_count)
        if (
            not isinstance(selected, list) or len(selected) != part.row_count
            or any(
                not isinstance(item, BoardMemberItem)
                or item.board_code != part.board_code or item.join_date != bundle.trade_date or item.weight is not None
                for item in selected
            )
        ):
            raise ValueError("成分原始分片回读与确切来源、日期或行数不符")
        rows.extend(cast(list[BoardMemberItem], selected))

    # The independent manifest pins the venue. Recheck its dated authority in the approved markets.
    source_codes = {item.code for item in rows if concept_member_in_scope(item.code)}
    bare = sorted(code for code in source_codes if "." not in code)
    dated = load_dated_concept_stock_codes(bare, bundle.trade_date, exclude_bse_competitors=True)
    if not set(bare).issubset(dated):
        raise ValueError("成分原件含无法核实当日沪深身份的裸代码")
    codes = {scoped_stock_code(code) for code in source_codes}
    keys = tuple(sorted((stock_market_name(code), code) for code in codes))
    if keys != bundle.expected_members:
        raise ValueError("成分原件的实际沪深键与独立审核清单不符")
    return [
        ConceptMemberItem(concept_id=bundle.concept_id, code=code, name="", join_date=bundle.trade_date)
        for _, code in keys
    ]
