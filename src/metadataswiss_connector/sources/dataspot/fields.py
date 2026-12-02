"""Where the transform reads custom-property values from: the field mapping.

Dataspot instances differ in how they name and format the custom
properties that feed I14Y fields (``publication_date`` as epoch
milliseconds in Basel-Stadt, maybe ``veroeffentlicht_am`` as an ISO date
elsewhere). The transform therefore never names a custom property itself.
It asks for a *target* - an I14Y field it needs a value for - and this
module looks up in the instance profile (``dataspot.fields``) which
property feeds that target and in which format the value is stored.

Three things live here:

- :data:`TARGETS`: every target per resource, with the I14Y field it
  feeds, the formats it accepts, whether it takes one value or a list, and
  the built-in (Basel-Stadt) source.
- :data:`FORMATS`: the converters a profile may choose from. Operators pick
  one; they never write conversion code.
- :func:`read`: the value of a target for one record, according to the
  profile.

Only the *source* side is configurable. How a value becomes an I14Y field
(codes, multi-language text, validation) stays in ``transform.py`` and is
the same for every instance.

This module must not import the profile at module level: ``profile.py``
imports it to validate the ``fields`` section.
"""

from __future__ import annotations

import logging
import re
from dataclasses import dataclass
from datetime import date, datetime, timezone
from typing import Any, Callable

from dlt.common.normalizers.naming.snake_case import NamingConvention

logger = logging.getLogger(__name__)

_naming = NamingConvention()


def property_column(name: str) -> str:
    """Raw-table column that holds the Dataspot custom property ``name``.

    dlt flattens ``customProperties.<name>`` to ``custom_properties__<name>``
    and snake-cases the name on the way (``stateCalendarId`` ->
    ``state_calendar_id``). A list-valued property becomes a child table
    that the transform receives under the same key in ``children``.
    """
    return f"custom_properties__{_naming.normalize_identifier(name)}"


# --------------------------------------------------------------------------
# Formats
# --------------------------------------------------------------------------
class FormatError(ValueError):
    """A value cannot be read in the format the profile declares."""


def _text(value: Any) -> str:
    return value if isinstance(value, str) else str(value)


def _url(value: Any) -> str:
    return _text(value).strip()


def _url_last_segment(value: Any) -> str:
    # ``http://publications.europa.eu/.../access-right/PUBLIC`` -> ``PUBLIC``
    return _text(value).strip().rstrip("/").rsplit("/", 1)[-1]


_NUMBER = re.compile(r"-?\d+(\.\d+)?")


def _epoch_ms(value: int | float) -> datetime:
    # Identical to ``dcat.builders.epoch_ms_to_datetime`` so that switching
    # the transform to this module leaves every payload hash unchanged.
    return datetime.fromtimestamp(value / 1000, tz=timezone.utc)


def _date(value: Any) -> datetime:
    """Epoch milliseconds, ISO-8601 text, ``datetime`` or ``date``.

    dlt loads an epoch number as ``BIGINT`` and may load ISO text either as
    text or, depending on its type detection, already as a timestamp, so
    every shape is accepted. Naive values are taken as UTC.
    """
    if isinstance(value, bool):
        raise FormatError(f"{value!r} is not a date")
    if isinstance(value, (int, float)):
        return _epoch_ms(value)
    if isinstance(value, datetime):
        return value if value.tzinfo else value.replace(tzinfo=timezone.utc)
    if isinstance(value, date):
        return datetime(value.year, value.month, value.day, tzinfo=timezone.utc)
    text = _text(value).strip()
    if _NUMBER.fullmatch(text):
        return _epoch_ms(float(text) if "." in text else int(text))
    try:
        parsed = datetime.fromisoformat(text.replace("Z", "+00:00"))
    except ValueError:
        raise FormatError(
            f"{value!r} is neither epoch milliseconds nor an ISO-8601 date"
        ) from None
    return parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)


_TRUE = {"true", "yes", "ja", "oui", "si", "sì", "1", "y", "j"}
_FALSE = {"false", "no", "nein", "non", "0", "n"}


def _boolean(value: Any) -> bool:
    if isinstance(value, bool):
        return value
    text = _text(value).strip().lower()
    if text in _TRUE:
        return True
    if text in _FALSE:
        return False
    raise FormatError(
        f"{value!r} is not a yes/no value (expected one of: "
        + ", ".join(sorted(_TRUE | _FALSE))
        + ")"
    )


def _mandatory(value: Any) -> bool:
    # Dataspot's own MANDATORY / OPTIONAL enumeration.
    return _text(value).strip().upper() == "MANDATORY"


FORMATS: dict[str, Callable[[Any], Any]] = {
    "text": _text,
    "code": _text,
    "url": _url,
    "url_last_segment": _url_last_segment,
    "date": _date,
    "boolean": _boolean,
    "mandatory": _mandatory,
}

# One line per format for the docs and error messages.
FORMAT_DESCRIPTIONS: dict[str, str] = {
    "text": "the value as text",
    "code": "a code, taken as is (e.g. looked up in a `vocab` table)",
    "url": "a URL; surrounding whitespace is removed",
    "url_last_segment": "the last path segment of a URL (`.../access-right/PUBLIC` -> `PUBLIC`)",
    "date": "epoch milliseconds, an ISO-8601 date or a timestamp",
    "boolean": "yes/no, true/false, ja/nein, oui/non, 1/0",
    "mandatory": "Dataspot's `MANDATORY` / `OPTIONAL`",
}


def convert(fmt: str, value: Any) -> Any:
    """Convert one raw value; ``None`` for a missing or empty value.

    Raises :class:`FormatError` if the value does not fit the format.
    """
    if value is None or (isinstance(value, str) and not value.strip()):
        return None
    return FORMATS[fmt](value)


# --------------------------------------------------------------------------
# Targets
# --------------------------------------------------------------------------
@dataclass(frozen=True)
class Target:
    """One I14Y field (or part of one) the transform reads a value for.

    ``formats``: accepted formats; the first is used when the profile
    names a property without a format. ``many``: the target takes a list
    (a single value is wrapped). ``required``: I14Y rejects the record
    without it, so it cannot be switched off. The ``default_*`` values are
    the built-in source - the conventions of the Basel-Stadt catalog.
    """

    i14y_field: str
    formats: tuple[str, ...]
    description: str
    many: bool = False
    required: bool = False
    default_property: str | None = None
    default_value: str | None = None
    default_format: str | None = None


_DATE = ("date",)
_TEXT = ("text",)
_URL = ("url",)
_CODE = ("code",)
_ACCESS = ("code", "url_last_segment")

TARGETS: dict[str, dict[str, Target]] = {
    "dataset": {
        "issued": Target(
            "issued", _DATE, "Publication date", default_property="publication_date",
        ),
        "modified": Target(
            "modified", _DATE, "Date of the last update", default_property="last_update",
        ),
        "access_rights": Target(
            "accessRights", _ACCESS, "I14Y access-rights code (PUBLIC, RESTRICTED, ...)",
            required=True, default_value="PUBLIC",
        ),
        "personal_data": Target(
            "confidentialityPerson", _CODE,
            "Personal-data classification, translated by `vocab.personal_data`",
            many=True, default_property="personal_data",
        ),
        "topics": Target(
            "themes", _CODE, "Topic codes, translated by `vocab.topic_to_theme`",
            many=True, default_property="topics",
        ),
        "geo_category": Target(
            "themes", _CODE, "Geo category, translated by `vocab.geo_category_to_theme`",
            default_property="geo_category",
        ),
        "retention_period": Target(
            "retentionPeriodComplement", _TEXT, "Retention period in years",
            default_property="retention_period",
        ),
        "retention_justification": Target(
            "retentionPeriodComplement", _TEXT, "Justification of the retention period",
            default_property="retention_justification",
        ),
        "landing_page": Target(
            "landingPages", _URL, "Landing page(s)",
            many=True, default_property="i14y_dataset_landing_page",
        ),
        "version": Target(
            "version", _TEXT, "Version", default_property="i14y_dataset_version",
        ),
        "version_notes": Target(
            "versionNotes", _TEXT, "Version notes",
            default_property="i14y_dataset_version_notes",
        ),
    },
    "data_service": {
        "issued": Target(
            "issued", _DATE, "Publication date", default_property="publication_date",
        ),
        "modified": Target(
            "modified", _DATE, "Date of the last update", default_property="last_update",
        ),
        "access_rights": Target(
            "accessRights", _ACCESS, "I14Y access-rights code (PUBLIC, RESTRICTED, ...)",
            required=True, default_property="i14y_api_access_rights",
            default_format="url_last_segment",
        ),
        "landing_page": Target(
            "landingPages", _URL, "Landing page(s)",
            many=True, default_property="i14y_api_landing_page",
        ),
        "endpoint_url": Target(
            "endpointUrls", _URL, "Endpoint URL(s)",
            many=True, default_property="i14y_api_endpoint_url",
        ),
        "endpoint_description": Target(
            "endpointDescriptions", _URL, "URL(s) of the endpoint description",
            many=True, default_property="i14y_api_endpoint_description",
        ),
    },
    "structure": {
        "required": Target(
            "sh:minCount", ("mandatory", "boolean"),
            "Whether a structure component is mandatory. Read from the "
            "composition; only used when the attribute itself does not say.",
            default_property="required",
        ),
    },
}


# --------------------------------------------------------------------------
# Reading
# --------------------------------------------------------------------------
def _spec(resource: str, target: str):
    # Imported here: profile.py imports this module.
    from metadataswiss_connector.sources.dataspot.profile import get_profile

    return getattr(getattr(get_profile().fields, resource), target)


def effective_format(resource: str, target: str, fmt: str | None) -> str:
    """The format in force: the profile's, else the target's first format."""
    return fmt or TARGETS[resource][target].formats[0]


def source_property(resource: str, target: str) -> str | None:
    """Custom property feeding ``target`` per the profile; ``None`` if it
    is a fixed value or switched off."""
    spec = _spec(resource, target)
    return spec.property or None


def resolve(resource: str, target: str, raw_values: list) -> Any:
    """Apply the profile to raw values already read from a record.

    A fixed ``value`` in the profile wins over the record. Values that do
    not fit the format are dropped with a warning instead of failing the
    run: one malformed date should not stop every other record.
    """
    spec = _spec(resource, target)
    meta = TARGETS[resource][target]
    fmt = effective_format(resource, target, spec.format)
    if spec.value is not None:
        raw_values = [spec.value]
    elif not spec.property:
        raw_values = []
    values = []
    for raw in raw_values:
        try:
            value = convert(fmt, raw)
        except FormatError as exc:
            logger.warning(
                "Ignoring %s.%s value from property %r: %s",
                resource, target, spec.property, exc,
            )
            continue
        if value is not None:
            values.append(value)
    if meta.many:
        return values
    return values[0] if values else None


def read(record: dict, children: dict[str, list], resource: str, target: str) -> Any:
    """Value of ``target`` for one record, per the instance profile.

    Reads the property's column and its child table (dlt puts list-valued
    properties in a child table, so either shape may occur), converts each
    value with the configured format and returns one value or - for a
    ``many`` target - a list. Missing or empty values yield ``None`` / ``[]``.
    """
    prop = source_property(resource, target)
    raw: list = []
    if prop:
        column = property_column(prop)
        raw = list(children.get(column) or [])
        if not raw and record.get(column) is not None:
            raw = [record[column]]
    return resolve(resource, target, raw)
