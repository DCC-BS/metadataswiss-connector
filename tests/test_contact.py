"""Contact points under the three contact providers of the instance profile.

``staatskalender`` looks organisational units up in an external directory,
``dataspot`` reads contact data from custom properties of the collection,
``none`` publishes no contact points. All providers feed the same lookup
tables, so the transform is provider-agnostic.

No network: the Staatskalender lookup (``fetch_agency``) is stubbed.
"""

import pytest

from metadataswiss_connector.dcat.lookups import Lookups
from metadataswiss_connector.sources.dataspot import transform
from metadataswiss_connector.sources.dataspot.enrichment import DataspotEnrichment
from metadataswiss_connector.sources.dataspot.source import dataspot_source

PUBLISHER = "Test"


def _build_source():
    return dataspot_source(
        base_url="https://dataspot.example",
        database_name="db",
        exposed_client_id="client",
        tenant_id="tenant",
        client_id="ci",
        client_secret="cs",
        dataspot_access_key="key",
    )


def _rows(source, name: str, items: list[dict]) -> list[dict]:
    """Rows yielded when ``name``'s transformer generator runs over ``items``."""
    return list(source.resources[name]._pipe.gen(items))


@pytest.fixture
def profile_with(use_profile, tmp_path):
    """Activate a profile made of the given TOML text."""

    def _activate(text: str):
        path = tmp_path / "profile.toml"
        path.write_text(text, encoding="utf-8")
        return use_profile(path)

    return _activate


@pytest.fixture
def fake_directory(monkeypatch):
    """Stub the Staatskalender lookup; records the ids that were asked for."""
    asked: list[int] = []

    def _fetch_agency(self, state_calendar_id: int):
        asked.append(state_calendar_id)
        return {
            "href": f"https://directory.example/agencies/{state_calendar_id}",
            "data": [
                {"name": "title", "value": f"Agency {state_calendar_id}"},
                {"name": "email", "value": f"agency{state_calendar_id}@example.org"},
            ],
        }

    monkeypatch.setattr(DataspotEnrichment, "fetch_agency", _fetch_agency)
    return asked


ORG_UNIT = "organizationalUnit"


class TestStaatskalenderProvider:
    """The default provider — unchanged behaviour, now with configurable names."""

    def test_default_id_property(self, fake_directory):
        collections = [
            {"id": "c1", "stereotype": ORG_UNIT, "customProperties": {"stateCalendarId": 12}},
            # No directory id -> cannot be resolved.
            {"id": "c2", "stereotype": ORG_UNIT, "customProperties": {}},
            # Not an organisational unit -> ignored even with an id.
            {"id": "c3", "stereotype": "other", "customProperties": {"stateCalendarId": 13}},
        ]
        rows = _rows(_build_source(), "collection_agencies", collections)
        assert rows == [
            {
                "collection_id": "c1",
                "state_calendar_id": 12,
                "agency_href": "https://directory.example/agencies/12",
                "title": "Agency 12",
                "email": "agency12@example.org",
            }
        ]
        assert fake_directory == [12]

    def test_custom_id_property(self, fake_directory, profile_with):
        profile_with('[dataspot.contact.staatskalender]\nid_property = "directoryId"\n')
        collections = [
            {"id": "c1", "stereotype": ORG_UNIT, "customProperties": {"directoryId": 7}},
            # The Basel-Stadt property name means nothing under this profile.
            {"id": "c2", "stereotype": ORG_UNIT, "customProperties": {"stateCalendarId": 8}},
        ]
        rows = _rows(_build_source(), "collection_agencies", collections)
        assert [r["collection_id"] for r in rows] == ["c1"]
        assert fake_directory == [7]

    def test_default_override_property(self, fake_directory):
        products = [
            {"id": "d1", "customProperties": {"i14y_kontaktstelle_sk_id": 5}},
            {"id": "d2", "customProperties": {"i14y_kontaktstelle_sk_id": 5}},
            {"id": "d3", "customProperties": {}},
        ]
        rows = _rows(_build_source(), "kontaktstelle_agencies", products)
        # One row per distinct id, however many datasets reference it.
        assert [r["state_calendar_id"] for r in rows] == [5]

    def test_custom_override_property(self, fake_directory, profile_with):
        profile_with(
            '[dataspot.contact.staatskalender]\noverride_property = "contactOverride"\n'
        )
        products = [
            {"id": "d1", "customProperties": {"contactOverride": 9}},
            {"id": "d2", "customProperties": {"i14y_kontaktstelle_sk_id": 5}},
        ]
        rows = _rows(_build_source(), "kontaktstelle_agencies", products)
        assert [r["state_calendar_id"] for r in rows] == [9]

    def test_missing_base_url_fails_when_the_source_is_built(self, monkeypatch):
        monkeypatch.delenv("STAATSKALENDER_BASE_URL")
        with pytest.raises(RuntimeError) as excinfo:
            _build_source()
        message = str(excinfo.value)
        assert "STAATSKALENDER_BASE_URL" in message
        assert "contact.provider" in message


DATASPOT_PROVIDER = """
[dataspot.contact]
provider = "dataspot"

[dataspot.contact.dataspot]
email_property = "contactEmail"
phone_property = "contactPhone"
address_property = "contactAddress"
"""


class TestDataspotProvider:
    """Contact data straight from custom properties of the collection."""

    def test_rows_from_custom_properties(self, profile_with, fake_directory):
        profile_with(DATASPOT_PROVIDER)
        collections = [
            {
                "id": "c1",
                "stereotype": ORG_UNIT,
                "customProperties": {
                    "contactEmail": "office@example.org",
                    "contactPhone": "+41 00 000 00 00",
                    "contactAddress": "Musterweg 1\n9999 Musterort",
                },
            },
            # No e-mail -> no contact point (a vCard needs one).
            {"id": "c2", "stereotype": ORG_UNIT, "customProperties": {"contactPhone": "1"}},
            {"id": "c3", "stereotype": "other", "customProperties": {"contactEmail": "x@example.org"}},
        ]
        rows = _rows(_build_source(), "collection_agencies", collections)
        assert rows == [
            {
                "collection_id": "c1",
                "email": "office@example.org",
                "phone": "+41 00 000 00 00",
                "location_address": "Musterweg 1\n9999 Musterort",
            }
        ]
        # The external directory is never consulted.
        assert fake_directory == []

    def test_optional_properties_can_be_left_out(self, profile_with):
        profile_with(
            '[dataspot.contact]\nprovider = "dataspot"\n'
            '[dataspot.contact.dataspot]\nemail_property = "mail"\n'
        )
        collections = [
            {"id": "c1", "stereotype": ORG_UNIT, "customProperties": {"mail": "a@example.org"}}
        ]
        rows = _rows(_build_source(), "collection_agencies", collections)
        assert rows == [{"collection_id": "c1", "email": "a@example.org"}]

    def test_no_override_lookups(self, profile_with, fake_directory):
        profile_with(DATASPOT_PROVIDER)
        products = [{"id": "d1", "customProperties": {"i14y_kontaktstelle_sk_id": 5}}]
        assert _rows(_build_source(), "kontaktstelle_agencies", products) == []
        assert fake_directory == []

    def test_staatskalender_not_required(self, profile_with, monkeypatch):
        profile_with(DATASPOT_PROVIDER)
        monkeypatch.delenv("STAATSKALENDER_BASE_URL")
        _build_source()  # must not raise

    def test_email_property_is_required(self, profile_with):
        from metadataswiss_connector.sources.dataspot.profile import ProfileError

        with pytest.raises(ProfileError, match="email_property"):
            profile_with('[dataspot.contact]\nprovider = "dataspot"\n')

    def test_rows_become_contact_points(self, profile_with):
        # The row shape matches what the transform reads for any provider.
        profile_with(DATASPOT_PROVIDER)
        lookups = Lookups({
            "dataset_collection_path": [
                {"dataset_id": "ds-1", "collection_id": "c1", "depth": 0}
            ],
            "collections": [{"id": "c1", "label": "Data Office"}],
            "collection_agencies": [
                {
                    "collection_id": "c1",
                    "email": "office@example.org",
                    "phone": "+41 00 000 00 00",
                    "location_address": "Musterweg 1\n9999 Musterort",
                }
            ],
        })
        ds = transform.transform_to_dataset(
            {"id": "ds-1", "label": "Datensatz", "description": "x"},
            {},
            lookups=lookups,
            publisher=PUBLISHER,
        )
        (contact_point,) = ds.contact_points
        assert contact_point.fn.de == "Data Office"
        assert contact_point.has_email == "office@example.org"
        assert contact_point.has_telephone == "+41 00 000 00 00"
        assert contact_point.has_address.de == "Musterweg 1\n9999 Musterort"


class TestNoProvider:
    NONE = '[dataspot.contact]\nprovider = "none"\n'

    def test_no_rows_at_all(self, profile_with, fake_directory):
        profile_with(self.NONE)
        collections = [
            {"id": "c1", "stereotype": ORG_UNIT, "customProperties": {"stateCalendarId": 12}}
        ]
        products = [{"id": "d1", "customProperties": {"i14y_kontaktstelle_sk_id": 5}}]
        source = _build_source()
        assert _rows(source, "collection_agencies", collections) == []
        assert _rows(source, "kontaktstelle_agencies", products) == []
        assert fake_directory == []

    def test_staatskalender_not_required(self, profile_with, monkeypatch):
        profile_with(self.NONE)
        monkeypatch.delenv("STAATSKALENDER_BASE_URL")
        _build_source()  # must not raise

    def test_dataset_without_contact_points(self, profile_with):
        profile_with(self.NONE)
        ds = transform.transform_to_dataset(
            {"id": "ds-1", "label": "Datensatz", "description": "x"},
            {},
            lookups=Lookups(),
            publisher=PUBLISHER,
        )
        assert ds.contact_points is None


class TestOverrideInTransform:
    """The per-dataset override is read from the profile's property name."""

    AGENCIES = {
        "kontaktstelle_agencies": [
            {"state_calendar_id": 9, "title": "Override Agency", "email": "o@example.org"}
        ]
    }

    def _contact_points(self, record: dict):
        ds = transform.transform_to_dataset(
            {"id": "ds-1", "label": "Datensatz", "description": "x", **record},
            {},
            lookups=Lookups(self.AGENCIES),
            publisher=PUBLISHER,
        )
        return ds.contact_points

    def test_default_property(self):
        (cp,) = self._contact_points({"custom_properties__i14y_kontaktstelle_sk_id": 9})
        assert cp.fn.de == "Override Agency"

    def test_custom_property_uses_the_dlt_column_name(self, profile_with):
        # dlt snake-cases ``contactOverride`` to ``contact_override``.
        profile_with(
            '[dataspot.contact.staatskalender]\noverride_property = "contactOverride"\n'
        )
        (cp,) = self._contact_points({"custom_properties__contact_override": 9})
        assert cp.has_email == "o@example.org"
        # The Basel-Stadt column is no longer an override.
        assert self._contact_points({"custom_properties__i14y_kontaktstelle_sk_id": 9}) is None

    def test_ignored_by_other_providers(self, profile_with):
        profile_with(DATASPOT_PROVIDER)
        assert self._contact_points({"custom_properties__i14y_kontaktstelle_sk_id": 9}) is None


class TestCustomPropertyColumn:
    @pytest.mark.parametrize(
        "name,column",
        [
            ("i14y_kontaktstelle_sk_id", "custom_properties__i14y_kontaktstelle_sk_id"),
            ("stateCalendarId", "custom_properties__state_calendar_id"),
            ("contactOverride", "custom_properties__contact_override"),
        ],
    )
    def test_follows_dlt_naming(self, name, column):
        assert transform._custom_property_column(name) == column
