"""Adapter: Dataspot structure rows → I14Y SHACL Turtle.

Translates rows from the ``dataset_structure_components`` raw table into
the source-neutral ``StructureComponent`` shape consumed by
``dcat.shacl.build_shacl_turtle``. Keep the *what* (Dataspot field
mapping, XSD resolution, minCount/maxCount semantics) here; the *how*
(Turtle rendering) lives in ``dcat/shacl.py``.
"""

from __future__ import annotations

from metadataswiss_connector.config import dataspot_base_url, i14y_concept_iri_base
from metadataswiss_connector.dcat.shacl import StructureComponent, build_shacl_turtle
from metadataswiss_connector.sources.dataspot.constants import (
    DATASPOT_BASETYPE_DEFAULT_XSD,
    DATASPOT_BASETYPE_TO_XSD,
    DATASPOT_DATATYPE_LABEL_TO_XSD,
    DATATYPE_KIND_ENUMERATION,
)
from metadataswiss_connector.sources.dataspot import fields
from metadataswiss_connector.sources.dataspot.profile import get_profile


def build_dataset_shacl_turtle(
    *, dataset_id: str, dataset_label: str | None, components: list[dict]
) -> str | None:
    """Return a SHACL Turtle document for one Dataspot dataset, or ``None``.

    ``components`` are raw rows from ``dataset_structure_components``;
    rows without ``attribute_id`` are skipped. The result is uploaded to
    I14Y's ``POST /datasets/{id}/structures/imports`` endpoint.
    """
    rows = [c for c in components if c.get("attribute_id")]
    if not rows:
        return None
    rows.sort(key=lambda c: (c.get("order") or 0, c.get("composition_id") or ""))

    # Resolved once per document rather than per row: both are environment
    # reads, and every IRI of one document must share the same base.
    base_url = dataspot_base_url()
    concept_iri_base = i14y_concept_iri_base()
    return build_shacl_turtle(
        subject_iri=f"{base_url}/datasets/{dataset_id}",
        subject_label=dataset_label,
        components=[
            _to_structure_component(
                r, base_url=base_url, concept_iri_base=concept_iri_base
            )
            for r in rows
        ],
    )


def is_direct_enumeration(row: dict) -> bool:
    """Whether the composition links a code list directly, without an attribute.

    The extract then stores the enumeration as both attribute and
    datatype, so the two ids coincide.
    """
    return (
        row.get("datatype_kind") == DATATYPE_KIND_ENUMERATION
        and row.get("attribute_id") is not None
        and row.get("attribute_id") == row.get("datatype_id")
    )


def _path_iri(row: dict, base_url: str) -> str:
    # No attribute exists for a directly linked code list, and the same
    # list may be used for several fields of one dataset, so the
    # composition is the only thing that identifies the field.
    if is_direct_enumeration(row):
        return f"{base_url}/compositions/{row['composition_id']}"
    return f"{base_url}/attributes/{row['attribute_id']}"


def _to_structure_component(
    row: dict, *, base_url: str, concept_iri_base: str
) -> StructureComponent:
    """Map one Dataspot row to a neutral ``StructureComponent``."""
    component: StructureComponent = {
        "path_iri": _path_iri(row, base_url),
        "name": row.get("composition_label") or row.get("attribute_label"),
        "description": (
            row.get("composition_description") or row.get("attribute_description")
        ),
        "xsd_datatype": _xsd_datatype(row),
    }

    # Code-list-typed attributes carry a conformsTo pointing at the I14Y
    # concept IRI. The Dataspot enumeration UUID is published in
    # ``identifiers`` on the corresponding I14Y concept, so the same id
    # appended to the I14Y concept IRI base resolves directly to the
    # concept page (no extra lookup needed).
    if row.get("datatype_kind") == DATATYPE_KIND_ENUMERATION and row.get("datatype_id"):
        component["conforms_to_iri"] = (
            f"{concept_iri_base}/{row['datatype_id']}"
        )

    order = row.get("order")
    if isinstance(order, int):
        component["order"] = order

    component["min_count"] = 1 if _is_mandatory(row) else 0

    if (row.get("attribute_cardinality") or "").upper() == "ONE":
        component["max_count"] = 1

    if row.get("attribute_min_inclusive") is not None:
        component["min_inclusive"] = row["attribute_min_inclusive"]
    if row.get("attribute_max_inclusive") is not None:
        component["max_inclusive"] = row["attribute_max_inclusive"]

    return component


def _is_mandatory(row: dict) -> bool:
    """Whether a structure component is mandatory.

    The attribute's own ``required`` (Dataspot's ``MANDATORY`` /
    ``OPTIONAL``) is authoritative. Only when it is unset does the
    composition's custom property decide, read with the format of
    ``fields.structure.required`` in the instance profile (or its fixed
    value).
    """
    attribute_required = row.get("attribute_required")
    if attribute_required:
        return attribute_required.upper() == "MANDATORY"
    return fields.resolve(
        "structure", "required", [row.get("composition_required")]
    ) is True


def _xsd_datatype(row: dict) -> str:
    """Resolve a Dataspot row's XSD datatype IRI.

    Precedence: explicit baseType → datatype label fallback → string.
    The label table is the built-in one unless the instance profile
    replaces it (``vocab.datatype_label_to_xsd``).
    Enumeration-typed attributes also land here; we still emit
    ``xsd:string`` for them so consumers without code-list awareness get
    a usable type, while ``dcterms:conformsTo`` carries the semantics.
    """
    base_type = (row.get("datatype_base_type") or "").upper()
    if base_type in DATASPOT_BASETYPE_TO_XSD:
        return DATASPOT_BASETYPE_TO_XSD[base_type]
    label_to_xsd = get_profile().vocab.datatype_label_to_xsd
    if label_to_xsd is None:
        label_to_xsd = DATASPOT_DATATYPE_LABEL_TO_XSD
    label = (row.get("datatype_label") or "").strip().lower()
    if label in label_to_xsd:
        return label_to_xsd[label]
    return DATASPOT_BASETYPE_DEFAULT_XSD
