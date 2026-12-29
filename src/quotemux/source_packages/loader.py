from __future__ import annotations

import json
import sys
from importlib.machinery import PathFinder
from pathlib import Path

from quotemux.source_packages.manifest import SourcePackageManifest


MANIFEST_FILE_NAME = "quotemux_package.json"
BUILTIN_PACKAGE_MODULE = "quotemux_packages"


def _manifest_object(pairs: list[tuple[str, object]]) -> dict[str, object]:
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError(f"duplicate manifest key: {key}")
        result[key] = value
    return result


def _resource_package_root(package_files) -> str:
    package_path = Path(str(package_files))
    if package_path.is_dir():
        return str(package_path)
    return ""


# Keep handler import paths out of subsequent builtin discovery, including
# after removal of a configured root in a long-running process.
_activated_import_paths: set[str] = set()


def activate_handler_import_path(path: str) -> None:
    if path not in sys.path:
        _activated_import_paths.add(path)
        sys.path.append(path)


def load_builtin_manifests() -> tuple[SourcePackageManifest, ...]:
    search_path = [path for path in sys.path if path not in _activated_import_paths]
    # Query fresh specs instead of a loaded module's mutable __path__.
    # Editable installs may be served by a separate PEP 660 finder.
    for finder in sys.meta_path:
        find_spec = getattr(finder, "find_spec", None)
        if find_spec is None:
            continue
        spec = find_spec(BUILTIN_PACKAGE_MODULE, search_path if finder is PathFinder else None)
        if spec is not None:
            break
    else:
        return ()
    # Namespace packages can span several directories. As with Python imports,
    # keep the first matching package and never run either initializer here.
    roots = [Path(path) for path in spec.submodule_search_locations or ()]
    directories = [root for root in roots if root.is_dir()]
    if not directories:
        # Non-filesystem packages (e.g. zipimport) expose traversable resources.
        reader_factory = getattr(spec.loader, "get_resource_reader", None)
        reader = reader_factory(BUILTIN_PACKAGE_MODULE) if reader_factory else None
        if reader is None:
            return ()
        directories = [reader.files()]
    by_name = {}
    for root in directories:
        for directory in root.iterdir():
            if directory.is_dir() and directory.joinpath(MANIFEST_FILE_NAME).is_file():
                by_name.setdefault(directory.name, directory)
    manifests = []
    for _, directory in sorted(by_name.items()):
        payload = json.loads(directory.joinpath(MANIFEST_FILE_NAME).read_text(encoding="utf-8"), object_pairs_hook=_manifest_object)
        manifests.append(SourcePackageManifest.from_dict(payload, package_root=_resource_package_root(directory)))
    return tuple(manifests)


def _iter_manifest_candidates(import_root: Path) -> list[Path]:
    if not import_root.exists():
        return []
    candidates = []
    direct_file = import_root / MANIFEST_FILE_NAME
    if direct_file.is_file():
        candidates.append(direct_file)
    candidates.extend(path for path in import_root.glob(f"*/{MANIFEST_FILE_NAME}") if path.is_file())
    candidates.extend(path for path in import_root.glob(f"*/*/{MANIFEST_FILE_NAME}") if path.is_file())
    return sorted(set(candidates))


def load_external_manifests(import_roots: tuple[str, ...]) -> tuple[SourcePackageManifest, ...]:
    manifests: list[SourcePackageManifest] = []
    for root_text in import_roots:
        root_path = Path(root_text)
        for manifest_path in _iter_manifest_candidates(root_path):
            payload = json.loads(manifest_path.read_text(encoding="utf-8"), object_pairs_hook=_manifest_object)
            manifests.append(SourcePackageManifest.from_dict(payload, package_root=str(manifest_path.parent)))
    return tuple(manifests)
