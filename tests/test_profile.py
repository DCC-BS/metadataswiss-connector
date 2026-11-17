"""Loading and validation of the instance profile (profile.py)."""

from pathlib import Path

import pytest

from metadataswiss_connector.sources.dataspot.profile import (
    DataspotProfile,
    ProfileError,
    get_profile,
    load_profile,
)

REPO_ROOT = Path(__file__).resolve().parent.parent
PROFILES_DIR = REPO_ROOT / "profiles"


def _write(tmp_path: Path, text: str) -> Path:
    path = tmp_path / "profile.toml"
    path.write_text(text, encoding="utf-8")
    return path


class TestDefaults:
    def test_no_file_yields_basel_conventions(self):
        profile = load_profile(None)
        assert profile.language == "de"
        assert profile.public_state == "PUBLIC"
        assert profile.schemes.data_products == "Datenprodukte"
        assert profile.schemes.code_lists == "Referenzdaten"
        assert profile.stereotypes.dataset == ("OGD", "GEO")
        assert profile.stereotypes.data_service == ("API",)
        assert profile.stereotypes.organizational_unit == "organizationalUnit"
        assert profile.opt_in.property == "publish_on_i14y"
        assert profile.opt_in.value == "yes"
        assert profile.derivation.produces_qualifier == "SPEZ2"

    def test_no_file_yields_entra_and_staatskalender(self):
        profile = load_profile(None)
        assert profile.auth.token_url == (
            "https://login.microsoftonline.com/{tenant_id}/oauth2/v2.0/token"
        )
        assert profile.auth.scope == "api://{exposed_client_id}/.default"
        assert profile.auth.access_key_header == "dataspot-access-key"
        assert profile.contact.provider == "staatskalender"
        assert profile.contact.staatskalender.id_property == "stateCalendarId"
        assert profile.contact.staatskalender.override_property == (
            "i14y_kontaktstelle_sk_id"
        )

    def test_vocab_overrides_default_to_built_in_tables(self):
        vocab = load_profile(None).vocab
        assert vocab.topic_to_theme is None
        assert vocab.geo_category_to_theme is None
        assert vocab.personal_data is None
        assert vocab.datatype_label_to_xsd is None

    def test_empty_file_equals_defaults(self, tmp_path):
        assert load_profile(_write(tmp_path, "")) == load_profile(None)


class TestEnvFallback:
    def test_default_less_values_come_from_env(self):
        profile = load_profile(None)
        assert profile.data_owner.role_uuid == "00000000-0000-0000-0000-0000000000d0"
        assert profile.responsible.person_email == "person@example.org"
        assert profile.responsible.deputy_email == "deputy@example.org"

    def test_profile_wins_over_env(self, tmp_path):
        path = _write(
            tmp_path,
            '[dataspot.responsible]\nperson_email = "from-profile@example.org"\n',
        )
        profile = load_profile(path)
        assert profile.responsible.person_email == "from-profile@example.org"
        # Not in the file -> still the env value.
        assert profile.responsible.deputy_email == "deputy@example.org"

    def test_missing_everywhere_names_both_sources(self, monkeypatch):
        monkeypatch.delenv("DATA_OWNER_ROLE_UUID")
        monkeypatch.delenv("RESPONSIBLE_DEPUTY_EMAIL")
        with pytest.raises(ProfileError) as excinfo:
            load_profile(None)
        message = str(excinfo.value)
        assert "dataspot.data_owner.role_uuid" in message
        assert "DATA_OWNER_ROLE_UUID" in message
        assert "dataspot.responsible.deputy_email" in message
        # The one that *is* set must not be reported.
        assert "person_email" not in message


class TestFile:
    def test_other_profile_overrides_everything(self, other_profile):
        assert other_profile.language == "fr"
        assert other_profile.public_state == "PUBLISHED"
        assert other_profile.schemes.data_products == "Produits de données"
        assert other_profile.stereotypes.dataset == ("OpenData", "Geodonnees")
        assert other_profile.opt_in.property == "i14y_publier"
        assert other_profile.derivation.produces_qualifier == "PRODUIT"
        assert other_profile.auth.token_url.startswith("https://idp.example.org/")
        assert other_profile.auth.scope == ""
        assert other_profile.contact.provider == "dataspot"
        assert other_profile.contact.dataspot.email_property == "contactEmail"
        assert other_profile.data_owner.role_uuid.startswith("11111111")
        assert other_profile.vocab.topic_to_theme == {"T-POP": "117", "T-ENV": "113"}
        assert [(r.value, r.code) for r in other_profile.vocab.personal_data] == [
            ("sensible", "protect_person"),
            ("aucune", "no_person"),
        ]

    def test_datatype_labels_are_lowercased(self, other_profile):
        # Matched case-insensitively, so keys are normalised at load time.
        assert other_profile.vocab.datatype_label_to_xsd == {
            "nombre entier": "xsd:integer"
        }

    def test_profile_is_immutable(self):
        with pytest.raises(Exception):
            load_profile(None).language = "fr"


class TestErrors:
    def test_missing_file(self, tmp_path):
        with pytest.raises(ProfileError, match="not found"):
            load_profile(tmp_path / "nope.toml")

    def test_path_is_a_directory(self, tmp_path):
        # What a Docker bind mount of a non-existent host file produces.
        with pytest.raises(ProfileError, match="cannot be read"):
            load_profile(tmp_path)

    def test_invalid_toml(self, tmp_path):
        with pytest.raises(ProfileError, match="not valid TOML"):
            load_profile(_write(tmp_path, "[dataspot\nlanguage ="))

    def test_unknown_key_is_rejected(self, tmp_path):
        # A typo must not be silently ignored.
        path = _write(tmp_path, '[dataspot.schemes]\ndata_product = "X"\n')
        with pytest.raises(ProfileError) as excinfo:
            load_profile(path)
        assert "dataspot.schemes.data_product" in str(excinfo.value)

    def test_wrong_type(self, tmp_path):
        path = _write(tmp_path, '[dataspot.stereotypes]\ndataset = "OGD"\n')
        with pytest.raises(ProfileError, match="dataspot.stereotypes.dataset"):
            load_profile(path)

    def test_unsupported_language(self, tmp_path):
        with pytest.raises(ProfileError, match="dataspot.language"):
            load_profile(_write(tmp_path, '[dataspot]\nlanguage = "es"\n'))

    def test_empty_stereotype_list(self, tmp_path):
        path = _write(tmp_path, "[dataspot.stereotypes]\ndataset = []\n")
        with pytest.raises(ProfileError, match="at least one stereotype"):
            load_profile(path)

    def test_overlapping_stereotypes(self, tmp_path):
        path = _write(
            tmp_path,
            '[dataspot.stereotypes]\ndataset = ["A", "B"]\ndata_service = ["B"]\n',
        )
        with pytest.raises(ProfileError, match="must not share a stereotype"):
            load_profile(path)

    def test_unknown_contact_provider(self, tmp_path):
        path = _write(tmp_path, '[dataspot.contact]\nprovider = "ldap"\n')
        with pytest.raises(ProfileError, match="dataspot.contact.provider"):
            load_profile(path)

    def test_unsupported_profile_version(self, tmp_path):
        with pytest.raises(ProfileError, match="profile_version 99"):
            load_profile(_write(tmp_path, "profile_version = 99\n"))


class TestGetProfile:
    def test_unset_env_uses_defaults(self):
        assert get_profile() == load_profile(None)

    def test_reads_connector_profile_env(self, other_profile):
        assert get_profile() is other_profile
        assert get_profile().language == "fr"

    def test_cached_until_cleared(self, use_profile, tmp_path):
        first = use_profile(_write(tmp_path, '[dataspot]\nlanguage = "it"\n'))
        assert get_profile() is first
        _write(tmp_path, '[dataspot]\nlanguage = "en"\n')
        # Still the cached instance: the file is read once per process.
        assert get_profile().language == "it"
        get_profile.cache_clear()
        assert get_profile().language == "en"


class TestShippedProfiles:
    """The profiles in ``profiles/`` must load and stay true to the code."""

    @pytest.mark.parametrize(
        "path", sorted(PROFILES_DIR.glob("*.toml")), ids=lambda p: p.name
    )
    def test_loads(self, path):
        assert isinstance(load_profile(path), DataspotProfile)

    def test_profiles_are_shipped(self):
        names = {p.name for p in PROFILES_DIR.glob("*.toml")}
        assert {"basel-stadt.toml", "example.toml"} <= names

    def test_basel_stadt_spells_out_the_defaults(self):
        # The reference profile documents the built-in defaults. If the two
        # drift apart, behaviour would depend on whether a profile is set.
        assert load_profile(PROFILES_DIR / "basel-stadt.toml") == load_profile(None)
