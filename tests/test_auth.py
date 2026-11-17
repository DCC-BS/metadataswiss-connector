"""Authentication against the Dataspot API (auth.py + profile ``auth`` section).

Nothing here talks to an identity provider: the auth object is only built
and inspected, and the one test that sends it through ``__call__`` stubs
the token fetch of the dlt base class.
"""

import pytest
import requests
from dlt.sources.helpers.rest_client.auth import OAuth2ClientCredentials

from metadataswiss_connector.sources.dataspot.auth import build_auth
from metadataswiss_connector.sources.dataspot.profile import (
    Auth,
    ProfileError,
    load_profile,
)
from metadataswiss_connector.sources.dataspot.source import dataspot_source

KEYCLOAK = Auth(
    token_url="https://idp.example.org/realms/canton/protocol/openid-connect/token",
    scope="",
    access_key_header="",
)


def _entra(**overrides):
    kwargs = {
        "client_id": "ci",
        "client_secret": "cs",
        "tenant_id": "tenant-1",
        "exposed_client_id": "exposed-1",
        "dataspot_access_key": "key-1",
    }
    kwargs.update(overrides)
    return build_auth(Auth(), **kwargs)


class TestEntraDefaults:
    """Without an ``auth`` section the Entra ID (Azure AD) flow is unchanged."""

    def test_token_url_and_scope(self):
        auth = _entra()
        assert auth.access_token_url == (
            "https://login.microsoftonline.com/tenant-1/oauth2/v2.0/token"
        )
        assert auth.access_token_request_data == {"scope": "api://exposed-1/.default"}

    def test_token_request_body(self):
        data = _entra().build_access_token_request()["data"]
        assert data == {
            "client_id": "ci",
            "client_secret": "cs",
            "grant_type": "client_credentials",
            "scope": "api://exposed-1/.default",
        }

    def test_access_key_header(self):
        auth = _entra()
        assert auth.access_key_header == "dataspot-access-key"
        assert auth.dataspot_access_key == "key-1"

    def test_missing_tenant_names_the_setting(self):
        with pytest.raises(ValueError) as excinfo:
            _entra(tenant_id=None)
        message = str(excinfo.value)
        assert "auth.token_url" in message
        assert "{tenant_id}" in message
        assert "SOURCES__DATASPOT__TENANT_ID" in message

    def test_missing_exposed_client_id_names_the_setting(self):
        with pytest.raises(ValueError, match="SOURCES__DATASPOT__EXPOSED_CLIENT_ID"):
            _entra(exposed_client_id=None)

    def test_missing_access_key_explains_both_ways_out(self):
        with pytest.raises(ValueError) as excinfo:
            _entra(dataspot_access_key=None)
        message = str(excinfo.value)
        assert "SOURCES__DATASPOT__DATASPOT_ACCESS_KEY" in message
        assert 'access_key_header = ""' in message


class TestOtherIdentityProvider:
    """A provider that needs neither tenant, scope nor access key."""

    def test_only_client_credentials_needed(self):
        auth = build_auth(KEYCLOAK, client_id="ci", client_secret="cs")
        assert auth.access_token_url == KEYCLOAK.token_url
        assert auth.access_key_header is None

    def test_no_scope_is_sent(self):
        auth = build_auth(KEYCLOAK, client_id="ci", client_secret="cs")
        assert auth.access_token_request_data == {}
        assert "scope" not in auth.build_access_token_request()["data"]

    def test_client_id_placeholder(self):
        settings = Auth(
            token_url="https://idp.example.org/token",
            scope="{client_id}/.default",
            access_key_header="",
        )
        auth = build_auth(settings, client_id="ci", client_secret="cs")
        assert auth.access_token_request_data == {"scope": "ci/.default"}

    def test_custom_header_name(self):
        settings = Auth(
            token_url="https://idp.example.org/token",
            scope="",
            access_key_header="x-gateway-key",
        )
        auth = build_auth(
            settings, client_id="ci", client_secret="cs", dataspot_access_key="k"
        )
        assert auth.access_key_header == "x-gateway-key"


class TestRequestHeader:
    @pytest.fixture(autouse=True)
    def _no_token_fetch(self, monkeypatch):
        # The base class would fetch a token over the network; only the
        # header handling added by DataspotAuth is under test.
        monkeypatch.setattr(
            OAuth2ClientCredentials, "__call__", lambda self, request: request
        )

    @staticmethod
    def _request():
        return requests.Request("GET", "https://dataspot.example.org/rest").prepare()

    def test_access_key_header_is_set(self):
        request = _entra()(self._request())
        assert request.headers["dataspot-access-key"] == "key-1"

    def test_no_header_without_header_name(self):
        auth = build_auth(KEYCLOAK, client_id="ci", client_secret="cs")
        request = auth(self._request())
        assert "dataspot-access-key" not in request.headers

    def test_custom_header_name(self):
        settings = Auth(
            token_url="https://idp.example.org/token",
            scope="",
            access_key_header="x-gateway-key",
        )
        auth = build_auth(
            settings, client_id="ci", client_secret="cs", dataspot_access_key="k"
        )
        request = auth(self._request())
        assert request.headers["x-gateway-key"] == "k"
        assert "dataspot-access-key" not in request.headers


class TestProfileValidation:
    @staticmethod
    def _load(tmp_path, body: str):
        path = tmp_path / "profile.toml"
        path.write_text(f"[dataspot.auth]\n{body}\n", encoding="utf-8")
        return load_profile(path)

    def test_unknown_placeholder_rejected(self, tmp_path):
        with pytest.raises(ProfileError) as excinfo:
            self._load(tmp_path, 'token_url = "https://idp.example.org/{realm}/token"')
        message = str(excinfo.value)
        assert "dataspot.auth.token_url" in message
        assert "{realm}" in message
        assert "{tenant_id}" in message  # lists what is allowed

    def test_token_url_must_be_a_url(self, tmp_path):
        with pytest.raises(ProfileError, match="http"):
            self._load(tmp_path, 'token_url = "idp.example.org/token"')

    def test_malformed_template_rejected(self, tmp_path):
        with pytest.raises(ProfileError, match="dataspot.auth.scope"):
            self._load(tmp_path, 'scope = "api://{exposed_client_id/.default"')

    def test_empty_scope_and_header_allowed(self, tmp_path):
        profile = self._load(tmp_path, 'scope = ""\naccess_key_header = ""')
        assert profile.auth.scope == ""
        assert profile.auth.access_key_header == ""


class TestSourceConstruction:
    """The dlt source no longer insists on the Entra-specific settings."""

    def test_builds_without_tenant_and_access_key(self, other_profile):
        # profile_other.toml uses a provider without tenant / scope / key.
        source = dataspot_source(
            base_url="https://dataspot.example",
            database_name="db",
            client_id="ci",
            client_secret="cs",
            tenant_id=None,
            exposed_client_id=None,
            dataspot_access_key=None,
        )
        assert "data_products" in source.resources

    def test_default_profile_still_requires_them(self):
        with pytest.raises(ValueError, match="SOURCES__DATASPOT__TENANT_ID"):
            dataspot_source(
                base_url="https://dataspot.example",
                database_name="db",
                client_id="ci",
                client_secret="cs",
                tenant_id=None,
                exposed_client_id="e",
                dataspot_access_key="k",
            )
