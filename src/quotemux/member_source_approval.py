"""Verify a locally staged concept-member source bundle against an independent pin."""

from __future__ import annotations

import json
import os
import re
import stat
from dataclasses import dataclass
from hashlib import sha256
from importlib import import_module
from importlib.metadata import distribution
from pathlib import Path
from typing import Sequence, cast

from platform_models import BoardMemberItem, ConceptMemberItem
from quotemux.index_scope import member_in_scope
from quotemux.infra.common import stock_market_name
from quotemux.infra.db.reference_reads import load_dated_concept_stock_codes
from quotemux.source_packages.installed_derived_core import _installed_wheel_file, _verify_installed_module
from quotemux.source_packages.manifest import SourcePackageManifest
from quotemux.stock_scope import scoped_stock_code


MEMBER_SOURCE_MANIFEST_FORMAT = "crawler_concept_members_v1"
_PACKAGE_MODULE = "quotemux_packages.crawler_provider"
_PACKAGE_WHEEL_PATH = "quotemux_packages/crawler_provider"
_READER_NAME = "read_approved_concept_member_partition"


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
class ApprovedMemberSource:
    root: Path
    manifest_sha256: str
    concept_id: str
    trade_date: str
    partitions: tuple[_Partition, ...]
    expected_members: tuple[tuple[str, str], ...]

    @property
    def aliases(self) -> tuple[tuple[str, str], ...]:
        return tuple(partition.alias for partition in self.partitions)

    def receipt(self) -> dict[str, object]:
        return {
            "format": MEMBER_SOURCE_MANIFEST_FORMAT,
            "manifest_sha256": self.manifest_sha256,
            "partitions": [
                {
                    "board_type": partition.board_type,
                    "board_code": partition.board_code,
                    "sha256": partition.sha256,
                    "row_count": partition.row_count,
                }
                for partition in self.partitions
            ],
        }


def _unique_json_fields(pairs: list[tuple[str, object]]) -> dict[str, object]:
    result = dict(pairs)
    if len(result) != len(pairs):
        raise ValueError("概念成分原始清单含重复字段")
    return result


def _partition(value: object) -> _Partition:
    if not isinstance(value, dict) or set(value) != {"board_type", "board_code", "sha256", "row_count"}:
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
        or value["format"] != MEMBER_SOURCE_MANIFEST_FORMAT
        or value["concept_id"] != concept_id or value["trade_date"] != trade_date
    ):
        raise ValueError("概念成分清单版本或观察范围不符")
    parts, members = value["partitions"], value["expected_members"]
    if not isinstance(parts, list) or not parts or not isinstance(members, list) or not members:
        raise ValueError("概念成分清单缺少原始分片或待核验沪深成分")
    partitions = tuple(sorted((_partition(part) for part in parts), key=lambda part: part.alias))
    expected_members = tuple(sorted(_member_key(member) for member in members))
    if len({part.alias for part in partitions}) != len(partitions) or len(set(expected_members)) != len(members):
        raise ValueError("概念成分清单含重复分片或成分键")
    return ApprovedMemberSource(root, manifest_sha256, concept_id, trade_date, partitions, expected_members)


def _installed_partition_reader():
    package = distribution("quotemux-packages")
    _, manifest_content = _installed_wheel_file(package, f"{_PACKAGE_WHEEL_PATH}/quotemux_package.json")
    manifest = SourcePackageManifest.from_dict(json.loads(manifest_content))
    module_name = f"{_PACKAGE_MODULE}.approved_members"
    if (
        manifest.package_id != "crawler_provider" or manifest.origin != "builtin"
        or manifest.capability_support_level("concepts.members") != "native"
        or manifest.get_handler_target(_READER_NAME) != f"{module_name}:{_READER_NAME}"
    ):
        raise ValueError("已安装的成分来源包缺少审核分片读取入口")
    for name, path in (
        ("quotemux_packages", "quotemux_packages/__init__.py"),
        (_PACKAGE_MODULE, f"{_PACKAGE_WHEEL_PATH}/__init__.py"),
        (module_name, f"{_PACKAGE_WHEEL_PATH}/approved_members.py"),
    ):
        _verify_installed_module(package, name, path)
        module = import_module(name)
    reader = getattr(module, _READER_NAME, None)
    if not callable(reader) or reader.__module__ != module_name:
        raise ValueError("已安装的成分原件读取入口无效")
    return reader


def read_approved_member_observations(
    bundle: ApprovedMemberSource, current_aliases: Sequence[tuple[str, str]],
) -> list[ConceptMemberItem]:
    if set(current_aliases) != set(bundle.aliases):
        raise ValueError("成分原始清单与目标日有效来源别名清单不符")
    reader = _installed_partition_reader()
    rows: list[BoardMemberItem] = []
    for part in bundle.partitions:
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
    source_codes = {item.code for item in rows if member_in_scope(item.code)}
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
