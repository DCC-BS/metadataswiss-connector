"""Instance profile: the modelling conventions of one Dataspot deployment.

Every organisation models its Dataspot catalog a little differently —
scheme names, stereotypes, the custom property that opts a record in to
publication, the language of the content. The profile gathers those
conventions in one TOML file per deployment so a second organisation can
run the connector without forking it.

The profile is optional: every value defaults to the conventions of the
Basel-Stadt catalog the connector was built for. Point the
``CONNECTOR_PROFILE`` environment variable at a TOML file to override
them (see ``profiles/example.toml``).

Secrets never belong in the profile; connection credentials stay in the
environment (``SOURCES__DATASPOT__*``).

The profile is read through :func:`get_profile`, which loads it on first
use and caches it for the life of the process. Reading at call time (not
at import) keeps the package importable without any configuration.
"""

from __future__ import annotations

import os
import re
import string
import tomllib
from functools import lru_cache
from pathlib import Path
from typing import ClassVar, Literal

from pydantic import (
    BaseModel,
    ConfigDict,
    ValidationError,
    ValidationInfo,
    field_validator,
    model_validator,
)

from metadataswiss_connector.config import profile_path
from metadataswiss_connector.sources.dataspot import fields

# Profile schema versions this code understands. Bump when a change to the
# schema is not backwards compatible, so an outdated profile fails loudly
# instead of being half-applied.
SUPPORTED_PROFILE_VERSIONS = (1,)

Language = Literal["de", "fr", "it", "en", "rm"]


class ProfileError(ValueError):
    """The instance profile is missing, malformed or incomplete."""


class _Section(BaseModel):
    # ``forbid`` turns a misspelt key into an error instead of a silently
    # ignored setting; ``frozen`` keeps the cached profile immutable.
    model_config = ConfigDict(extra="forbid", frozen=True)


class Schemes(_Section):
    """Names of the Dataspot schemes (models) the connector reads from."""

    # Scheme holding the data products (datasets and APIs).
    data_products: str = "Datenprodukte"
    # Scheme holding the enumerations published as I14Y code lists.
    code_lists: str = "Referenzdaten"


class Stereotypes(_Section):
    """Stereotypes that decide how a Dataspot asset is treated."""

    # Data products published to I14Y as Datasets.
    dataset: tuple[str, ...] = ("OGD", "GEO")
    # Data products published to I14Y as DataServices (a different
    # endpoint with a different input model).
    data_service: tuple[str, ...] = ("API",)
    # Collections that represent an organisational unit and can therefore
    # be resolved to a contact point.
    organizational_unit: str = "organizationalUnit"

    @field_validator("dataset", "data_service")
    @classmethod
    def _not_empty(cls, value: tuple[str, ...]) -> tuple[str, ...]:
        if not value:
            raise ValueError("must list at least one stereotype")
        return value

    @model_validator(mode="after")
    def _disjoint(self) -> "Stereotypes":
        overlap = sorted(set(self.dataset) & set(self.data_service))
        if overlap:
            raise ValueError(
                "dataset and data_service must not share a stereotype: "
                + ", ".join(overlap)
            )
        return self


class OptIn(_Section):
    """Custom property that opts a record in to I14Y publication.

    Only records whose ``property`` equals ``value`` (compared
    case-insensitively, surrounding whitespace ignored) are published; a
    missing property keeps the record off I14Y.
    """

    property: str = "publish_on_i14y"
    value: str = "yes"


class Derivation(_Section):
    """How an API's link to the datasets it serves is recognised."""

    # Qualifier on a Dataspot ``Derivation`` that marks "this API produces
    # that dataset". An API's ``derivedFrom`` link returns derivations of
    # several kinds; only these map to I14Y ``servesDatasets``.
    produces_qualifier: str = "SPEZ2"


class DataOwner(_Section):
    """Which attribution names the data owner of a collection."""

    # Role UUID of the "data owner" attribution. Tenant-specific, so there
    # is no default; falls back to the ``DATA_OWNER_ROLE_UUID`` env var.
    role_uuid: str | None = None


class Responsible(_Section):
    """Fixed contacts published on every dataset, dataservice and concept.

    Dataspot exposes no stable per-record field for these, so they are
    deployment-wide. Fall back to the ``RESPONSIBLE_PERSON_EMAIL`` /
    ``RESPONSIBLE_DEPUTY_EMAIL`` env vars.
    """

    person_email: str | None = None
    deputy_email: str | None = None


# Connection values (from the ``SOURCES__DATASPOT__*`` environment) that the
# auth templates below may reference as ``{name}``.
AUTH_PLACEHOLDERS = ("tenant_id", "exposed_client_id", "client_id")


def template_fields(template: str) -> list[str]:
    """Names of the ``{placeholders}`` used in a ``str.format`` template."""
    return [name for _, name, _, _ in string.Formatter().parse(template) if name]


class Auth(_Section):
    """How the connector authenticates against the Dataspot REST API.

    Always an OAuth2 *client credentials* flow; what differs between
    deployments is the identity provider. ``token_url`` and ``scope`` are
    templates that may reference ``{tenant_id}``, ``{exposed_client_id}``
    and ``{client_id}`` from the ``SOURCES__DATASPOT__*`` connection
    settings. The defaults are those of Microsoft Entra ID (Azure AD).

    The client id and secret themselves are secrets and stay in the
    environment.
    """

    # OAuth2 token endpoint of the identity provider.
    token_url: str = "https://login.microsoftonline.com/{tenant_id}/oauth2/v2.0/token"
    # Scope requested with the token. Empty string: request no scope
    # (e.g. Keycloak, where the client's default scopes apply).
    scope: str = "api://{exposed_client_id}/.default"
    # Name of the extra header carrying the Dataspot access key
    # (``SOURCES__DATASPOT__DATASPOT_ACCESS_KEY``). Empty string: the
    # instance needs no access key and no header is sent.
    access_key_header: str = "dataspot-access-key"

    @field_validator("token_url")
    @classmethod
    def _is_url(cls, value: str) -> str:
        if not value.startswith(("https://", "http://")):
            raise ValueError("must be an http(s) URL")
        return value

    @field_validator("token_url", "scope")
    @classmethod
    def _known_placeholders(cls, value: str) -> str:
        try:
            unknown = sorted(set(template_fields(value)) - set(AUTH_PLACEHOLDERS))
        except ValueError as exc:
            raise ValueError(f"is not a valid template: {exc}") from None
        if unknown:
            raise ValueError(
                "unknown placeholder(s) "
                + ", ".join(f"{{{name}}}" for name in unknown)
                + "; allowed: "
                + ", ".join(f"{{{name}}}" for name in AUTH_PLACEHOLDERS)
            )
        return value


class StaatskalenderContact(_Section):
    """Settings of the ``staatskalender`` contact provider.

    The Staatskalender is a public directory of agencies (OneGov Cloud
    API). Its base URL comes from the ``STAATSKALENDER_BASE_URL``
    environment variable.
    """

    # Custom property on an organisational-unit collection holding the
    # directory id of the agency it represents.
    id_property: str = "stateCalendarId"
    # Custom property on a data product that overrides the contact point
    # with a specific directory agency, bypassing the collection ancestry.
    override_property: str = "i14y_kontaktstelle_sk_id"


class DataspotContact(_Section):
    """Settings of the ``dataspot`` contact provider.

    Contact data is read straight from custom properties of the
    organisational-unit collection — no external directory involved. The
    contact name is always the collection's label.
    """

    # Custom property holding the e-mail address. Required for this
    # provider: a collection without an e-mail yields no contact point.
    email_property: str | None = None
    phone_property: str | None = None
    address_property: str | None = None


class Contact(_Section):
    """Where the contact point of a dataset comes from.

    In every case the contact point is that of the nearest ancestor
    collection with the ``organizational_unit`` stereotype; the provider
    decides how that collection is turned into contact data:

    - ``staatskalender``: look the collection up in the Staatskalender
      directory by the id stored on it.
    - ``dataspot``: read e-mail / phone / address from custom properties
      of the collection itself.
    - ``none``: publish no contact points.
    """

    provider: Literal["staatskalender", "dataspot", "none"] = "staatskalender"
    staatskalender: StaatskalenderContact = StaatskalenderContact()
    dataspot: DataspotContact = DataspotContact()

    @model_validator(mode="after")
    def _dataspot_needs_email(self) -> "Contact":
        if self.provider == "dataspot" and not self.dataspot.email_property:
            raise ValueError(
                'provider "dataspot" requires contact.dataspot.email_property'
            )
        return self


class Text(_Section):
    """Fixed wording the connector writes into published text fields."""

    retention_period_label: str = "Aufbewahrungsfrist (Jahre)"
    retention_justification_label: str = "Begründung"


class PersonalDataRule(_Section):
    """One ``personal_data`` value and the I14Y code it maps to."""

    value: str
    code: str


class Vocab(_Section):
    """Overrides for the built-in vocabulary tables.

    ``None`` keeps the built-in table (``mappings.py`` /
    ``constants.py``). A table given here *replaces* the built-in one
    entirely — tables are never merged, so the effective mapping is
    always readable in one place.
    """

    # Dataspot topic code → I14Y dataset-theme code.
    topic_to_theme: dict[str, str] | None = None
    # Dataspot geoCategory → I14Y dataset-theme code.
    geo_category_to_theme: dict[str, str] | None = None
    # Ordered most-protective first; the first value present wins.
    personal_data: tuple[PersonalDataRule, ...] | None = None
    # Datatype label → XSD datatype, for datatypes without a ``baseType``.
    datatype_label_to_xsd: dict[str, str] | None = None

    @field_validator("datatype_label_to_xsd")
    @classmethod
    def _lowercase_labels(cls, value: dict[str, str] | None) -> dict[str, str] | None:
        # Labels are matched case-insensitively (see structure._xsd_datatype).
        if value is None:
            return None
        return {label.strip().lower(): xsd for label, xsd in value.items()}


class FieldSpec(_Section):
    """Source of one field-mapping target (see ``fields.TARGETS``).

    Either a custom ``property`` (optionally with a ``format``) or a fixed
    ``value`` used for every record. ``property = ""`` switches the target
    off: the I14Y field stays empty.
    """

    property: str | None = None
    value: str | int | float | bool | None = None
    # ``None``: the first format the target accepts.
    format: str | None = None

    @model_validator(mode="after")
    def _one_source(self) -> "FieldSpec":
        if (self.property is None) == (self.value is None):
            raise ValueError(
                'set exactly one of "property" (read from the record) or '
                '"value" (fixed for every record); property = "" switches '
                "the field off"
            )
        return self


def _default_spec(resource: str, target: str) -> FieldSpec:
    meta = fields.TARGETS[resource][target]
    if meta.default_value is not None:
        return FieldSpec(value=meta.default_value, format=meta.default_format)
    return FieldSpec(property=meta.default_property, format=meta.default_format)


class _FieldSection(_Section):
    """One resource's targets. Subclasses set ``resource`` and declare one
    ``FieldSpec`` per entry of ``fields.TARGETS[resource]``."""

    resource: ClassVar[str]

    @field_validator("*", mode="after")
    @classmethod
    def _fits_target(cls, spec: FieldSpec, info: ValidationInfo) -> FieldSpec:
        target = fields.TARGETS[cls.resource][info.field_name]
        fmt = fields.effective_format(cls.resource, info.field_name, spec.format)
        if fmt not in target.formats:
            known = "" if fmt in fields.FORMATS else " (unknown format)"
            raise ValueError(
                f'format "{fmt}"{known} is not allowed here; use one of: '
                + ", ".join(target.formats)
            )
        if target.required and spec.value is None and not spec.property:
            raise ValueError(
                f"cannot be switched off: I14Y requires {target.i14y_field}"
            )
        if spec.value is not None:
            try:
                converted = fields.convert(fmt, spec.value)
            except fields.FormatError as exc:
                raise ValueError(f"value is not a valid {fmt}: {exc}") from None
            if converted is None:
                raise ValueError("value must not be empty")
        return spec


class DatasetFields(_FieldSection):
    """Sources of the I14Y dataset fields (``fields.TARGETS["dataset"]``)."""

    resource: ClassVar[str] = "dataset"

    issued: FieldSpec = _default_spec("dataset", "issued")
    modified: FieldSpec = _default_spec("dataset", "modified")
    access_rights: FieldSpec = _default_spec("dataset", "access_rights")
    personal_data: FieldSpec = _default_spec("dataset", "personal_data")
    topics: FieldSpec = _default_spec("dataset", "topics")
    geo_category: FieldSpec = _default_spec("dataset", "geo_category")
    retention_period: FieldSpec = _default_spec("dataset", "retention_period")
    retention_justification: FieldSpec = _default_spec("dataset", "retention_justification")
    landing_page: FieldSpec = _default_spec("dataset", "landing_page")
    version: FieldSpec = _default_spec("dataset", "version")
    version_notes: FieldSpec = _default_spec("dataset", "version_notes")


class DataServiceFields(_FieldSection):
    """Sources of the I14Y data-service fields."""

    resource: ClassVar[str] = "data_service"

    issued: FieldSpec = _default_spec("data_service", "issued")
    modified: FieldSpec = _default_spec("data_service", "modified")
    access_rights: FieldSpec = _default_spec("data_service", "access_rights")
    landing_page: FieldSpec = _default_spec("data_service", "landing_page")
    endpoint_url: FieldSpec = _default_spec("data_service", "endpoint_url")
    endpoint_description: FieldSpec = _default_spec("data_service", "endpoint_description")


class StructureFields(_FieldSection):
    """Sources of the dataset-structure (SHACL) fields."""

    resource: ClassVar[str] = "structure"

    required: FieldSpec = _default_spec("structure", "required")


class Fields(_Section):
    """Which custom property feeds which I14Y field, and in which format.

    Every target defaults to the Basel-Stadt convention; a profile lists
    only what differs. See ``fields.TARGETS`` for the targets and
    ``fields.FORMATS`` for the formats.
    """

    dataset: DatasetFields = DatasetFields()
    data_service: DataServiceFields = DataServiceFields()
    structure: StructureFields = StructureFields()


_HOOK_SPEC = re.compile(r"^.+:[A-Za-z_][A-Za-z0-9_]*$")  # split at the last ":" (C:/...)


class Hooks(_Section):
    """Operator code that adjusts records after the built-in transform.

    Each hook is ``"module:function"`` (an importable module) or
    ``"file.py:function"``; see ``hooks.py`` for the contract. Unset: no
    hook, the built-in result is published as is.
    """

    # Directories put on ``sys.path`` and searched for relative ``.py``
    # files, e.g. a directory mounted into the container.
    paths: tuple[str, ...] = ()
    dataset: str | None = None
    data_service: str | None = None
    concept: str | None = None

    @field_validator("dataset", "data_service", "concept")
    @classmethod
    def _is_spec(cls, value: str | None) -> str | None:
        if value is not None and not _HOOK_SPEC.match(value):
            raise ValueError(
                'must be "module:function" or "file.py:function", e.g. '
                '"canton_hooks:adjust_dataset"'
            )
        return value


class DataspotProfile(_Section):
    """Modelling conventions of one Dataspot instance."""

    # Language the catalog content is written in. Used as the key of every
    # multi-language field and as the dataset's ``languages`` code.
    language: Language = "de"
    # Value of ``publicState`` that marks an entity as visible to the
    # public. Everything else is treated as internal and never synced.
    public_state: str = "PUBLIC"
    schemes: Schemes = Schemes()
    stereotypes: Stereotypes = Stereotypes()
    opt_in: OptIn = OptIn()
    derivation: Derivation = Derivation()
    auth: Auth = Auth()
    contact: Contact = Contact()
    data_owner: DataOwner = DataOwner()
    responsible: Responsible = Responsible()
    text: Text = Text()
    vocab: Vocab = Vocab()
    fields: Fields = Fields()
    hooks: Hooks = Hooks()


class _ProfileFile(_Section):
    """Top-level layout of the profile TOML file."""

    profile_version: int = 1
    dataspot: DataspotProfile = DataspotProfile()


# (profile key, section attribute, field attribute, env var) for the values
# that have no built-in default and may come from the environment instead.
_ENV_FALLBACKS = (
    ("dataspot.data_owner.role_uuid", "data_owner", "role_uuid", "DATA_OWNER_ROLE_UUID"),
    (
        "dataspot.responsible.person_email",
        "responsible",
        "person_email",
        "RESPONSIBLE_PERSON_EMAIL",
    ),
    (
        "dataspot.responsible.deputy_email",
        "responsible",
        "deputy_email",
        "RESPONSIBLE_DEPUTY_EMAIL",
    ),
)


def _format_validation_error(exc: ValidationError) -> str:
    return "\n".join(
        f"  {'.'.join(str(part) for part in error['loc']) or '(profile)'}: {error['msg']}"
        for error in exc.errors()
    )


def _apply_env_fallbacks(profile: DataspotProfile, origin: str) -> DataspotProfile:
    """Fill the default-less values from the environment; fail if still unset.

    Precedence: profile file, then environment variable. The profile wins
    so that a deployment's conventions are readable in one file.
    """
    updates: dict[str, dict[str, str]] = {}
    missing: list[str] = []
    for key, section, field, env_var in _ENV_FALLBACKS:
        if getattr(getattr(profile, section), field):
            continue
        value = os.environ.get(env_var)
        if value:
            updates.setdefault(section, {})[field] = value
        else:
            missing.append(f"  {key} (or environment variable {env_var})")
    if missing:
        raise ProfileError(
            f"Instance profile ({origin}) is incomplete. Set:\n" + "\n".join(missing)
        )
    return profile.model_copy(
        update={
            section: getattr(profile, section).model_copy(update=fields)
            for section, fields in updates.items()
        }
    )


def load_profile(path: Path | None = None) -> DataspotProfile:
    """Load and validate the instance profile.

    ``path=None`` yields the built-in defaults. Raises :class:`ProfileError`
    with an actionable message if the file is missing, is not valid TOML,
    contains unknown keys or wrong types, declares an unsupported
    ``profile_version``, or leaves a required value unset.
    """
    if path is None:
        return _apply_env_fallbacks(DataspotProfile(), "built-in defaults")

    try:
        with open(path, "rb") as handle:
            raw = tomllib.load(handle)
    except FileNotFoundError:
        raise ProfileError(
            f"Instance profile not found: {path} (set via CONNECTOR_PROFILE)"
        ) from None
    except tomllib.TOMLDecodeError as exc:
        raise ProfileError(f"Instance profile {path} is not valid TOML: {exc}") from None
    except OSError as exc:
        # E.g. the path is a directory - which is what a Docker bind mount
        # creates when the host file it should mount does not exist.
        raise ProfileError(f"Instance profile {path} cannot be read: {exc}") from None

    try:
        parsed = _ProfileFile.model_validate(raw)
    except ValidationError as exc:
        raise ProfileError(
            f"Instance profile {path} is invalid:\n{_format_validation_error(exc)}"
        ) from None

    if parsed.profile_version not in SUPPORTED_PROFILE_VERSIONS:
        supported = ", ".join(str(v) for v in SUPPORTED_PROFILE_VERSIONS)
        raise ProfileError(
            f"Instance profile {path} declares profile_version "
            f"{parsed.profile_version}; this connector supports: {supported}"
        )
    return _apply_env_fallbacks(parsed.dataspot, str(path))


@lru_cache(maxsize=1)
def get_profile() -> DataspotProfile:
    """The instance profile of this process (loaded once, then cached).

    Reads the path from ``CONNECTOR_PROFILE``; unset means built-in
    defaults. Call ``get_profile.cache_clear()`` after changing the
    environment (tests do).
    """
    return load_profile(profile_path())
