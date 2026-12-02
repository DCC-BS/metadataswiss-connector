"""Instance hooks: per-record adjustments in the operator's own Python code.

The instance profile covers differences that can be *described*: other
property names, other formats, fixed values. A catalog that differs in
structure - a value that has to be combined from two properties, or a
rule like "datasets of this collection are restricted" - needs code. A
hook is that code, without a fork: a function the operator names in the
profile (``dataspot.hooks``) and mounts into the container.

A hook runs *after* the built-in transform, on the finished I14Y model, so
it only deals with what differs::

    def adjust_dataset(model, ctx):
        if ctx.property("zugriffsstufe") == "intern":
            return None                    # do not publish this record
        model.version = ctx.property("release", format="text") or model.version
        return model

Contract (``HOOK_API_VERSION``):

- Called as ``hook(model, ctx)`` with the I14Y input model of the record
  (``DcatDatasetInputModel``, ``DataServiceInputModel`` or
  ``CodeListConceptInput``) and a :class:`HookContext`.
- Returns the model to publish - the same object changed in place, or a
  new one of the same class (e.g. ``model.model_copy(update=...)``) - or
  ``None`` to leave the record out. A record left out is treated like one
  that opted out: if it was published before, it is removed from I14Y.
- The result is validated again. A hook that raises, or returns something
  invalid, makes only that record invalid; it is reported with stage
  ``hook`` in the invalid-records report and e-mail.
- Must be deterministic. The payload hash decides whether a record is
  re-published, so a hook that adds e.g. the current time re-publishes
  every record on every run.

The I14Y models are generated from the I14Y OpenAPI specification. When
they change, the release notes say so and ``HOOK_API_VERSION`` is raised.
"""

from __future__ import annotations

import functools
import importlib
import importlib.util
import logging
import sys
from dataclasses import dataclass
from pathlib import Path
from types import MappingProxyType
from typing import Any, Callable, Mapping

from pydantic import BaseModel, ValidationError

from metadataswiss_connector.dcat.lookups import Lookups
from metadataswiss_connector.dcat.transforms import RecordRejected
from metadataswiss_connector.sources.dataspot import fields
from metadataswiss_connector.sources.dataspot.profile import (
    DataspotProfile,
    ProfileError,
    get_profile,
)

logger = logging.getLogger(__name__)

HOOK_API_VERSION = 1

# Hook kinds, as named in ``dataspot.hooks``.
KINDS = ("dataset", "data_service", "concept")

Hook = Callable[[BaseModel, "HookContext"], BaseModel | None]


@dataclass(frozen=True)
class HookContext:
    """What a hook may read besides the model. Read-only.

    ``record`` is the flattened raw row (dlt column names), ``children``
    its list-valued fields and ``lookups`` the cross-reference tables the
    transform used. Prefer :meth:`property` and :meth:`read` over raw
    column names: they follow dlt's naming and the profile.
    """

    kind: str
    record: Mapping[str, Any]
    children: Mapping[str, list]
    lookups: Lookups
    profile: DataspotProfile

    def property(self, name: str, *, format: str = "text", many: bool = False) -> Any:
        """Value of the custom property ``name``, converted with ``format``.

        ``many=True`` returns a list (empty if missing); otherwise the
        first value or ``None``. Values that do not fit the format are
        dropped with a warning, as in the built-in transform.
        """
        if format not in fields.FORMATS:
            raise ValueError(
                f"unknown format {format!r}; use one of: " + ", ".join(fields.FORMATS)
            )
        column = fields.property_column(name)
        raw = list(self.children.get(column) or [])
        if not raw and self.record.get(column) is not None:
            raw = [self.record[column]]
        values = []
        for value in raw:
            try:
                converted = fields.convert(format, value)
            except fields.FormatError as exc:
                logger.warning("Hook: ignoring value of property %r: %s", name, exc)
                continue
            if converted is not None:
                values.append(converted)
        if many:
            return values
        return values[0] if values else None

    def read(self, target: str) -> Any:
        """Value of a field-mapping target (``fields.TARGETS``) for this
        record, exactly as the built-in transform reads it."""
        resource = self.kind if self.kind in fields.TARGETS else None
        if resource is None or target not in fields.TARGETS[resource]:
            known = ", ".join(fields.TARGETS.get(self.kind, {})) or "none"
            raise KeyError(f"no field-mapping target {target!r} for {self.kind}; known: {known}")
        return fields.read(dict(self.record), dict(self.children), resource, target)


# --------------------------------------------------------------------------
# Loading
# --------------------------------------------------------------------------
@functools.lru_cache(maxsize=None)
def _load(spec: str, paths: tuple[str, ...]) -> Hook:
    """Import ``module:function`` or ``file.py:function``.

    A relative file path is looked up in ``paths`` first, then relative
    to the working directory. ``paths`` are also put on ``sys.path`` so a
    hook module can import its own helpers.
    """
    module_part, _, func_name = spec.rpartition(":")
    for entry in reversed(paths):
        if entry not in sys.path:
            sys.path.insert(0, entry)
    if module_part.endswith(".py"):
        candidates = [Path(module_part)]
        if not candidates[0].is_absolute():
            candidates = [Path(p) / module_part for p in paths] + candidates
        path = next((c for c in candidates if c.is_file()), None)
        if path is None:
            raise FileNotFoundError(
                "file not found; looked in: " + ", ".join(str(c) for c in candidates)
            )
        module_name = f"_connector_hook_{path.stem}_{abs(hash(str(path.resolve())))}"
        module_spec = importlib.util.spec_from_file_location(module_name, path)
        if module_spec is None or module_spec.loader is None:
            raise ImportError(f"cannot load {path}")
        module = importlib.util.module_from_spec(module_spec)
        sys.modules[module_name] = module
        module_spec.loader.exec_module(module)
    else:
        module = importlib.import_module(module_part)
    hook = getattr(module, func_name, None)
    if hook is None:
        raise AttributeError(f"{module_part} has no function {func_name!r}")
    if not callable(hook):
        raise TypeError(f"{spec} is not callable")
    return hook


def get_hook(kind: str) -> Hook | None:
    """The hook configured for ``kind``, or ``None``.

    Raises :class:`ProfileError` if the configured hook cannot be loaded.
    """
    settings = get_profile().hooks
    spec = getattr(settings, kind)
    if not spec:
        return None
    try:
        return _load(spec, settings.paths)
    except Exception as exc:
        raise ProfileError(
            f"Hook dataspot.hooks.{kind} = {spec!r} cannot be loaded: "
            f"{type(exc).__name__}: {exc}"
        ) from exc


def check_configured() -> None:
    """Load every configured hook now, so a broken one stops the code
    location from loading instead of failing record by record later."""
    for kind in KINDS:
        get_hook(kind)


# --------------------------------------------------------------------------
# Applying
# --------------------------------------------------------------------------
def _rejected(message: str) -> RecordRejected:
    return RecordRejected(
        "hook",
        [{"field": "(hook)", "message": message, "type": "hook_error", "value": "-"}],
    )


def apply(kind: str, model: BaseModel, ctx: HookContext) -> BaseModel | None:
    """Run the hook for ``kind`` on ``model``; see the module docstring."""
    hook = get_hook(kind)
    if hook is None:
        return model
    model_class = type(model)
    try:
        adjusted = hook(model, ctx)
    except Exception as exc:
        logger.exception(
            "Hook for %s failed on record id=%r", kind, ctx.record.get("id")
        )
        raise _rejected(f"{type(exc).__name__}: {exc}") from exc
    if adjusted is None:
        return None
    if not isinstance(adjusted, model_class):
        raise _rejected(
            f"returned {type(adjusted).__name__}; expected {model_class.__name__} or None"
        )
    # Changes made in place are not validated by pydantic; validate the
    # whole result again so a hook cannot publish an invalid record.
    try:
        # warnings=False: a broken field would otherwise emit a serializer
        # warning on top of the validation error that reports it.
        return model_class.model_validate(adjusted.model_dump(warnings=False))
    except ValidationError as exc:
        raise RecordRejected.from_validation_error("hook", exc) from exc


def with_hook(kind: str, transform_fn: Callable) -> Callable:
    """Wrap a transform so the instance hook for ``kind`` runs on its result.

    Without a configured hook the transform's result passes through
    unchanged, so the payload - and its hash - is exactly the built-in one.
    """

    @functools.wraps(transform_fn)
    def transform_with_hook(record, children, *, lookups, publisher):
        result = transform_fn(record, children, lookups=lookups, publisher=publisher)
        if get_hook(kind) is None:
            return result
        model, extras = result if isinstance(result, tuple) else (result, None)
        ctx = HookContext(
            kind=kind,
            record=MappingProxyType(record),
            children=MappingProxyType(children),
            lookups=lookups,
            profile=get_profile(),
        )
        adjusted = apply(kind, model, ctx)
        if adjusted is None:
            return None
        return (adjusted, extras) if extras is not None else adjusted

    return transform_with_hook
