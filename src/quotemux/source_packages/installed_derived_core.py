"""Resolve the fixed local handlers permitted in the strict host read path."""

from __future__ import annotations

import base64
import json
from collections.abc import Callable
from hashlib import sha256
from importlib import import_module
from importlib.metadata import Distribution, distribution
from importlib.util import find_spec
from pathlib import Path

from quotemux.source_packages.manifest import SourcePackageManifest

_STRATEGY_CAPABILITY = "stocks.factors.strategy_window"
_HOST_MODULES = {
    ("concepts.quotes.daily", "get_shsz_concept_daily_report"): "concept_reports",
    ("concepts.indicators.money_flow", "get_shsz_concept_money_flow_report"): "concept_reports",
    (_STRATEGY_CAPABILITY, "get_strategy_factor_window"): "source",
}
_DERIVED_PACKAGE = "quotemux_packages.derived_core"
_DERIVED_PATH = "quotemux_packages/derived_core"


def _installed_wheel_file(package: Distribution, relative_path: str) -> tuple[Path, bytes]:
    files = package.files or ()
    record = next((entry for entry in files if entry.as_posix() == relative_path), None)
    if record is None or record.hash is None or record.hash.mode != "sha256":
        raise ValueError("local derived handler file has no installed wheel digest")
    path = Path(package.locate_file(record)).resolve(strict=True)
    content = path.read_bytes()
    digest = base64.urlsafe_b64encode(sha256(content).digest()).rstrip(b"=").decode("ascii")
    if digest != record.hash.value:
        raise ValueError("local derived handler file differs from the installed wheel record")
    return path, content


def load_installed_derived_core_handler(
    capability: str, handler_name: str
) -> Callable[..., object]:
    # Only these local handlers run in the caller's strict context. Do not go
    # through the package registry, worker provisioning or provider fallback.
    leaf = _HOST_MODULES[(capability, handler_name)]
    handler_module = f"{_DERIVED_PACKAGE}.{leaf}"
    package = distribution("quotemux-packages")
    _, manifest_bytes = _installed_wheel_file(package, f"{_DERIVED_PATH}/quotemux_package.json")
    manifest = SourcePackageManifest.from_dict(json.loads(manifest_bytes))
    if manifest.package_id != "derived_core" or manifest.origin != "builtin":
        raise ValueError("required built-in derived package is missing")
    if manifest.capability_support_level(capability) != "derived":
        raise ValueError("required local derived capability is missing")
    if (
        manifest.get_handler_target(handler_name) != f"{handler_module}:{handler_name}"
        or (
            capability == _STRATEGY_CAPABILITY
            and manifest.get_handler_name_for_capability(capability) != handler_name
        )
    ):
        raise ValueError("unexpected target for the local derived handler")

    for module_name, relative_path in (
        ("quotemux_packages", "quotemux_packages/__init__.py"),
        (_DERIVED_PACKAGE, f"{_DERIVED_PATH}/__init__.py"),
        (handler_module, f"{_DERIVED_PATH}/{leaf}.py"),
    ):
        path, _ = _installed_wheel_file(package, relative_path)
        spec = find_spec(module_name)
        if spec is None or spec.origin is None or Path(spec.origin).resolve() != path:
            raise ValueError("local derived handler module is shadowed or missing")
        module = import_module(module_name)

    if capability == _STRATEGY_CAPABILITY:
        revision = getattr(module, "STRATEGY_WINDOW_FINANCE_REVIEW_REVISION", None)
        if type(revision) is not int or revision != 1:
            raise ValueError("local strategy handler does not implement finance review revision 1")

    handler = getattr(module, handler_name)
    if not callable(handler) or getattr(handler, "__module__", None) != handler_module:
        raise ValueError("required local derived handler is missing")
    return handler
