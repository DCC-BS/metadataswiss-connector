"""SHACL structure for compositions that link a code list directly.

Normally a Dataspot composition points at an attribute whose datatype may
be a code list. A composition can also point straight at the code list;
the extract then stores the enumeration as both attribute and datatype
(same id). Such a field must still appear in the structure and link to
the I14Y concept.
"""

from metadataswiss_connector.sources.dataspot.constants import (
    DATATYPE_KIND_DATATYPE,
    DATATYPE_KIND_ENUMERATION,
)
from metadataswiss_connector.sources.dataspot.structure import (
    build_dataset_shacl_turtle,
    is_direct_enumeration,
)


# Pinned by the autouse ``_test_environment`` fixture (see conftest.py).
I14Y_CONCEPT_IRI_BASE = "https://iri.example.org/concept"
DATASPOT_BASE_URL = "https://dataspot.example.org"


def _direct_row(composition_id="comp-1", enumeration_id="enum-1", order=1):
    return {
        "dataset_id": "ds-1",
        "composition_id": composition_id,
        "composition_label": "Abfallkategorie",
        "order": order,
        "attribute_id": enumeration_id,
        "attribute_label": "Abfallkategorie",
        "datatype_id": enumeration_id,
        "datatype_kind": DATATYPE_KIND_ENUMERATION,
    }


def _attribute_row(kind=DATATYPE_KIND_ENUMERATION):
    return {
        "dataset_id": "ds-1",
        "composition_id": "comp-9",
        "composition_label": "Geschlecht",
        "order": 9,
        "attribute_id": "attr-geschlecht",
        "datatype_id": "enum-9",
        "datatype_kind": kind,
    }


def _build(*rows):
    return build_dataset_shacl_turtle(
        dataset_id="ds-1", dataset_label="Beispiel", components=list(rows)
    )


def test_detects_only_directly_linked_code_lists():
    assert is_direct_enumeration(_direct_row()) is True
    assert is_direct_enumeration(_attribute_row()) is False
    assert is_direct_enumeration(_attribute_row(kind=DATATYPE_KIND_DATATYPE)) is False


def test_direct_code_list_becomes_a_field_linked_to_the_concept():
    ttl = _build(_direct_row())

    assert 'sh:name "Abfallkategorie"' in ttl
    assert f"dcterms:conformsTo <{I14Y_CONCEPT_IRI_BASE}/enum-1>" in ttl
    # No attribute exists, so the field is identified by its composition.
    assert "/compositions/comp-1>" in ttl
    assert "/attributes/" not in ttl


def test_same_code_list_used_twice_gets_distinct_paths():
    ttl = _build(_direct_row("comp-1", order=1), _direct_row("comp-2", order=2))

    assert "/compositions/comp-1>" in ttl
    assert "/compositions/comp-2>" in ttl


def test_attribute_typed_field_keeps_its_attribute_path():
    ttl = _build(_attribute_row())

    assert "/attributes/attr-geschlecht>" in ttl
    assert f"dcterms:conformsTo <{I14Y_CONCEPT_IRI_BASE}/enum-9>" in ttl


def test_iris_are_anchored_at_the_dataspot_base_url():
    ttl = _build(_attribute_row())

    assert f"<{DATASPOT_BASE_URL}/datasets/ds-1> a sh:NodeShape" in ttl
    assert f"sh:path <{DATASPOT_BASE_URL}/attributes/attr-geschlecht>" in ttl


def _labelled_row(label):
    return {
        "dataset_id": "ds-1",
        "composition_id": "comp-5",
        "composition_label": "Anzahl",
        "order": 5,
        "attribute_id": "attr-anzahl",
        "datatype_id": "dt-1",
        "datatype_kind": DATATYPE_KIND_DATATYPE,
        "datatype_label": label,
    }


def test_datatype_label_resolved_by_built_in_table():
    assert "sh:datatype xsd:integer" in _build(_labelled_row("Ganzzahl"))


def test_datatype_label_table_replaced_by_profile(other_profile):
    # The profile table is matched case-insensitively ...
    assert "sh:datatype xsd:integer" in _build(_labelled_row("NOMBRE ENTIER"))
    # ... and replaces the built-in one, so a Basel label falls back to string.
    assert "sh:datatype xsd:string" in _build(_labelled_row("Ganzzahl"))
