"""Constants that hold for every Dataspot instance.

Values that differ between deployments (scheme names, stereotypes, the
opt-in property, contacts, ...) live in the instance profile instead - see
``profile.py``.
"""

from metadataswiss_connector.dcat.i14y_models import CodeListEntryValueType

# Staatskalender (public directory API) retry behaviour.
# Fallback wait when the staatskalender 429 response carries no
# x-ratelimit-reset header. The API resets quotas on a 6-minute window.
STAATSKALENDER_DEFAULT_WAIT_SECONDS = 360.0
# Hard cap for any computed wait so a malformed reset header can't
# stall the pipeline indefinitely.
STAATSKALENDER_MAX_WAIT_SECONDS = 900.0
STAATSKALENDER_MAX_RETRIES = 5

# Sentinel epoch-ms values Dataspot uses for "no bound" on validity:
# 1900-01-01 and 3000-01-01 UTC. Skip these when mapping to I14Y so we
# don't emit nonsense validFrom/validTo dates on code-list entries.
DATASPOT_VALID_FROM_SENTINEL = -2208988800000  # 1900-01-01 UTC
DATASPOT_VALID_TO_SENTINEL = 32503593600000    # 3000-01-01 UTC

# Version string used for every code-list concept.
CONCEPT_VERSION = "1.0.0"

# Default code-list value-type / max-length used when Dataspot doesn't
# expose them via custom properties on the enumeration. I14Y requires
# both fields on a CodeListConceptInput.
DEFAULT_CODE_LIST_VALUE_TYPE = CodeListEntryValueType.string
DEFAULT_CODE_LIST_VALUE_MAX_LENGTH = 255

# Dataspot ``baseType`` → XML Schema datatype IRI. Unknown / missing
# base types fall back to ``xsd:string`` (handled in the SHACL builder).
DATASPOT_BASETYPE_TO_XSD = {
    "STRING": "xsd:string",
    "TEXT": "xsd:string",
    "INTEGER": "xsd:integer",
    "DECIMAL": "xsd:decimal",
    "FLOAT": "xsd:double",
    "DOUBLE": "xsd:double",
    "BOOLEAN": "xsd:boolean",
    "DATE": "xsd:date",
    "DATETIME": "xsd:dateTime",
    "TIME": "xsd:time",
}
DATASPOT_BASETYPE_DEFAULT_XSD = "xsd:string"

# Fallback mapping for datatypes whose payload has no ``baseType`` (some
# legacy datatypes carry only a label). Matched case-insensitively after
# baseType lookup. Built-in default; a deployment can replace it via
# ``vocab.datatype_label_to_xsd`` in its instance profile. Geometry types stay ``xsd:string`` rather than
# ``geo:wktLiteral`` to keep the output prefix list minimal; switch if
# downstream needs GeoSPARQL semantics.
DATASPOT_DATATYPE_LABEL_TO_XSD = {
    "text": "xsd:string",
    "formatierter text": "xsd:string",
    "url": "xsd:anyURI",
    "datum": "xsd:date",
    "ganzzahl": "xsd:integer",
    "dezimalzahl": "xsd:decimal",
    "boolescher wert": "xsd:boolean",
    "geometrie (fläche)": "xsd:string",
    "geometrie (linie)": "xsd:string",
    "geometrie (punkt)": "xsd:string",
    "geo_point_2d": "xsd:string",
}

# Dataspot ``_type`` values returned by the resolver for an attribute's
# ``hasRange``. ``DataDomain`` = primitive datatype, ``ReferenceObject`` =
# code list (enumeration). Anything else falls back to primitive
# handling.
DATATYPE_KIND_DATATYPE = "DataDomain"
DATATYPE_KIND_ENUMERATION = "ReferenceObject"
