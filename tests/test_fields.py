"""Field mapping: formats, reading values, profile validation (``fields.py``).

The transform reads every custom property through ``fields.read``. These
tests pin the built-in (Basel-Stadt) behaviour, which must not change a
single payload hash, and show that another instance can name and format
its properties differently through ``dataspot.fields`` in the profile.
"""

import logging
from datetime import date, datetime, timezone
from pathlib import Path

import pytest

from metadataswiss_connector.dcat import builders as dcat
from metadataswiss_connector.dcat.lookups import Lookups
from metadataswiss_connector.sources.dataspot import fields, structure, transform
from metadataswiss_connector.sources.dataspot.profile import (
    DataServiceFields,
    DatasetFields,
    DataspotProfile,
    ProfileError,
    StructureFields,
    load_profile,
)

FIELDS_PROFILE = Path(__file__).parent / "fixtures" / "profile_fields.toml"
PUBLISHER = "test-publisher"
UTC = timezone.utc


# --- Formats -------------------------------------------------------------


class TestDate:
    def test_epoch_ms_matches_builtin_conversion(self):
        # Hash neutrality: Basel dates are epoch ms (BIGINT); the result
        # must be exactly what the transform produced before.
        for value in (0, 1700000000000, 1700000000123.0):
            assert fields.convert("date", value) == dcat.epoch_ms_to_datetime(value)

    @pytest.mark.parametrize(
        "value, expected",
        [
            ("1700000000000", datetime.fromtimestamp(1700000000, tz=UTC)),
            ("2024-03-01", datetime(2024, 3, 1, tzinfo=UTC)),
            ("2024-03-01T10:15:00Z", datetime(2024, 3, 1, 10, 15, tzinfo=UTC)),
            ("2024-03-01T10:15:00", datetime(2024, 3, 1, 10, 15, tzinfo=UTC)),
            (datetime(2024, 3, 1, 10, 15), datetime(2024, 3, 1, 10, 15, tzinfo=UTC)),
            (date(2024, 3, 1), datetime(2024, 3, 1, tzinfo=UTC)),
        ],
    )
    def test_accepts_every_shape_dlt_may_load(self, value, expected):
        assert fields.convert("date", value) == expected

    def test_keeps_explicit_offset(self):
        result = fields.convert("date", "2024-03-01T10:15:00+01:00")
        assert result.utcoffset().total_seconds() == 3600

    @pytest.mark.parametrize("value", ["gestern", "01.03.2024", True])
    def test_rejects_other_text(self, value):
        with pytest.raises(fields.FormatError):
            fields.convert("date", value)


class TestOtherFormats:
    @pytest.mark.parametrize("value", [None, "", "   "])
    def test_empty_is_none_in_every_format(self, value):
        for fmt in fields.FORMATS:
            assert fields.convert(fmt, value) is None

    @pytest.mark.parametrize(
        "value, expected",
        [
            ("http://publications.europa.eu/resource/authority/access-right/PUBLIC", "PUBLIC"),
            ("https://example.org/RESTRICTED/", "RESTRICTED"),
            ("PUBLIC", "PUBLIC"),
        ],
    )
    def test_url_last_segment(self, value, expected):
        assert fields.convert("url_last_segment", value) == expected

    @pytest.mark.parametrize(
        "value, expected",
        [(True, True), ("ja", True), ("Yes", True), ("1", True), ("oui", True),
         (False, False), ("nein", False), ("NO", False), ("0", False)],
    )
    def test_boolean(self, value, expected):
        assert fields.convert("boolean", value) is expected

    def test_boolean_rejects_unknown_words(self):
        with pytest.raises(fields.FormatError):
            fields.convert("boolean", "vielleicht")

    @pytest.mark.parametrize(
        "value, expected", [("MANDATORY", True), ("mandatory", True), ("OPTIONAL", False)]
    )
    def test_mandatory(self, value, expected):
        assert fields.convert("mandatory", value) is expected

    def test_text_keeps_numbers_readable(self):
        assert fields.convert("text", 10) == "10"

    def test_url_strips_whitespace(self):
        assert fields.convert("url", " https://example.org ") == "https://example.org"


# --- Target table ----------------------------------------------------------


class TestTargets:
    @pytest.mark.parametrize(
        "section, resource",
        [(DatasetFields, "dataset"), (DataServiceFields, "data_service"),
         (StructureFields, "structure")],
    )
    def test_profile_section_declares_every_target(self, section, resource):
        assert section.resource == resource
        assert set(section.model_fields) == set(fields.TARGETS[resource])

    def test_formats_are_known_and_documented(self):
        assert set(fields.FORMAT_DESCRIPTIONS) == set(fields.FORMATS)
        for targets in fields.TARGETS.values():
            for target in targets.values():
                assert set(target.formats) <= set(fields.FORMATS)
                if target.default_format:
                    assert target.default_format in target.formats
                assert (target.default_property is None) != (target.default_value is None)

    def test_builtin_defaults_pass_validation(self):
        # Defaults are not validated by pydantic; prove they would pass.
        defaults = DataspotProfile().fields
        assert type(defaults).model_validate(defaults.model_dump()) == defaults


# --- Reading ------------------------------------------------------------------


class TestRead:
    def test_scalar_column(self):
        record = {"custom_properties__publication_date": 1700000000000}
        assert fields.read(record, {}, "dataset", "issued") == dcat.epoch_ms_to_datetime(
            1700000000000
        )

    def test_list_property_from_child_table(self):
        children = {"custom_properties__topics": ["001", "002"]}
        assert fields.read({}, children, "dataset", "topics") == ["001", "002"]

    def test_list_target_wraps_a_single_value(self):
        record = {"custom_properties__i14y_api_endpoint_url": "https://api.example.org"}
        assert fields.read(record, {}, "data_service", "endpoint_url") == [
            "https://api.example.org"
        ]

    def test_child_table_wins_over_column(self):
        record = {"custom_properties__i14y_api_endpoint_url": "https://old.example.org"}
        children = {"custom_properties__i14y_api_endpoint_url": ["https://a", "https://b"]}
        assert fields.read(record, children, "data_service", "endpoint_url") == [
            "https://a", "https://b",
        ]

    def test_missing_property(self):
        assert fields.read({}, {}, "dataset", "issued") is None
        assert fields.read({}, {}, "dataset", "topics") == []

    def test_fixed_value_ignores_the_record(self):
        assert fields.read({}, {}, "dataset", "access_rights") == "PUBLIC"

    def test_malformed_value_is_dropped_with_a_warning(self, caplog):
        record = {"custom_properties__publication_date": "gestern"}
        with caplog.at_level(logging.WARNING, logger=fields.__name__):
            assert fields.read(record, {}, "dataset", "issued") is None
        assert "dataset.issued" in caplog.text and "gestern" in caplog.text

    def test_property_names_are_snake_cased_like_dlt(self, use_profile):
        use_profile(FIELDS_PROFILE)
        record = {"custom_properties__veroeffentlicht_am": "2024-03-01"}
        assert fields.read(record, {}, "dataset", "issued") == datetime(
            2024, 3, 1, tzinfo=UTC
        )


# --- Profile validation ---------------------------------------------------------


def _load(tmp_path, body: str):
    path = tmp_path / "profile.toml"
    path.write_text(body, encoding="utf-8")
    return load_profile(path)


class TestProfileValidation:
    @pytest.mark.parametrize(
        "body, message",
        [
            (
                '[dataspot.fields.dataset]\nisued = { property = "x" }',
                "dataspot.fields.dataset.isued",
            ),
            (
                '[dataspot.fields.dataset]\nissued = { property = "x", format = "url" }',
                'format "url" is not allowed here; use one of: date',
            ),
            (
                '[dataspot.fields.dataset]\nissued = { property = "x", format = "datum" }',
                "(unknown format)",
            ),
            (
                '[dataspot.fields.data_service]\naccess_rights = { property = "" }',
                "cannot be switched off: I14Y requires accessRights",
            ),
            (
                '[dataspot.fields.dataset]\nissued = { value = "gestern" }',
                "value is not a valid date",
            ),
            (
                '[dataspot.fields.dataset]\nversion = { property = "v", value = "1" }',
                'set exactly one of "property"',
            ),
            (
                "[dataspot.fields.dataset]\nversion = {}",
                'set exactly one of "property"',
            ),
            (
                '[dataspot.fields.dataset]\nversion = { value = "" }',
                "value must not be empty",
            ),
        ],
    )
    def test_mistakes_are_reported_with_their_path(self, tmp_path, body, message):
        with pytest.raises(ProfileError) as excinfo:
            _load(tmp_path, body)
        assert message in str(excinfo.value)

    def test_unset_targets_keep_the_builtin_source(self, tmp_path):
        profile = _load(tmp_path, '[dataspot.fields.dataset]\nversion = { value = "2" }')
        assert profile.fields.dataset.version.value == "2"
        assert profile.fields.dataset.issued.property == "publication_date"
        assert profile.fields.data_service.access_rights.format == "url_last_segment"

    def test_fields_profile_loads(self):
        profile = load_profile(FIELDS_PROFILE)
        assert profile.fields.dataset.geo_category.property == ""


# --- Transform under another instance's field mapping ---------------------------


class TestTransformWithOtherFields:
    """Records shaped like another canton's catalog (profile_fields.toml)."""

    def _dataset(self, **properties):
        record = {
            "id": "ds-1",
            "label": "Bevölkerung",
            "description": "Beschreibung",
            "custom_properties__veroeffentlicht_am": "2024-03-01",
            "custom_properties__aktualisiert_am": "2024-06-30T08:00:00Z",
            "custom_properties__zugriff": (
                "http://publications.europa.eu/resource/authority/access-right/RESTRICTED"
            ),
            "custom_properties__webseite": "https://example.org/bevoelkerung",
            # Basel's names must be ignored under this profile.
            "custom_properties__publication_date": 1,
            "custom_properties__geo_category": "society",
            "custom_properties__i14y_dataset_version": "9.9",
            **properties,
        }
        children = {
            "custom_properties__themen": ["001"],
            "custom_properties__personendaten": ["none"],
        }
        return transform.transform_to_dataset(
            record, children, lookups=Lookups(), publisher=PUBLISHER
        )

    def test_dataset_reads_the_configured_properties(self, use_profile):
        use_profile(FIELDS_PROFILE)
        ds = self._dataset()
        assert ds.issued == datetime(2024, 3, 1, tzinfo=UTC)
        assert ds.modified == datetime(2024, 6, 30, 8, tzinfo=UTC)
        assert ds.access_rights.code == "RESTRICTED"
        assert [str(p.uri) for p in ds.landing_pages] == ["https://example.org/bevoelkerung"]
        assert ds.confidentiality_person.code == "no_person"

    def test_switched_off_and_fixed_targets(self, use_profile):
        use_profile(FIELDS_PROFILE)
        ds = self._dataset()
        # geo_category is off: only the topic contributes a theme.
        assert [t.code for t in ds.themes] == ["117"]
        assert ds.version == "1.0"

    def test_dataservice_reads_the_configured_properties(self, use_profile):
        use_profile(FIELDS_PROFILE)
        record = {
            "id": "api-1",
            "label": "API",
            "description": "Beschreibung",
            "custom_properties__zugriff": "PUBLIC",
            "custom_properties__endpunkte": "https://api.example.org/v1",
        }
        svc = transform.transform_to_dataservice(
            record, {}, lookups=Lookups(), publisher=PUBLISHER
        )
        assert svc.access_rights.code == "PUBLIC"
        assert [str(e.uri) for e in svc.endpoint_urls] == ["https://api.example.org/v1"]

    def test_dataservice_without_access_rights_is_invalid(self):
        # The required field may not silently become an empty code.
        from pydantic import ValidationError

        with pytest.raises(ValidationError, match="access_rights|accessRights"):
            transform.transform_to_dataservice(
                {"id": "api-1", "label": "API", "description": "Beschreibung"},
                {},
                lookups=Lookups(),
                publisher=PUBLISHER,
            )


class TestStructureRequired:
    def test_attribute_required_is_authoritative(self, use_profile):
        use_profile(FIELDS_PROFILE)
        row = {"attribute_required": "OPTIONAL", "composition_required": "ja"}
        assert structure._is_mandatory(row) is False

    def test_builtin_reads_dataspot_mandatory(self):
        assert structure._is_mandatory({"composition_required": "MANDATORY"}) is True
        assert structure._is_mandatory({"composition_required": "OPTIONAL"}) is False
        assert structure._is_mandatory({}) is False

    def test_boolean_format_from_profile(self, use_profile):
        use_profile(FIELDS_PROFILE)
        assert structure._is_mandatory({"composition_required": "ja"}) is True
        assert structure._is_mandatory({"composition_required": "nein"}) is False
        assert fields.source_property("structure", "required") == "pflicht"


def test_commented_example_in_profile_template_is_valid(tmp_path):
    """The ``fields`` example in profiles/example.toml loads when uncommented."""
    import re

    template = Path(__file__).parent.parent / "profiles" / "example.toml"
    text = template.read_text(encoding="utf-8")
    block = text[text.index("# [dataspot.fields.dataset]"):]
    lines = [
        line[2:]
        for line in block.splitlines()
        if re.match(r"# (\[dataspot\.fields\.|[a-z_]+ = \{)", line)
    ]
    assert len(lines) > 15
    path = tmp_path / "profile.toml"
    path.write_text("\n".join(lines), encoding="utf-8")
    profile = load_profile(path)
    assert profile.fields.dataset.issued.property == "publicationDate"
    assert profile.fields.dataset.geo_category.property == ""
