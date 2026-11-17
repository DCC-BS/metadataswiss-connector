from typing import Optional

from requests import PreparedRequest

from dlt.common.configuration.specs.base_configuration import configspec
from dlt.common.typing import TSecretStrValue
from dlt.sources.helpers.rest_client.auth import OAuth2ClientCredentials

from metadataswiss_connector.sources.dataspot.profile import Auth, template_fields

# Where each template placeholder comes from, for error messages.
_PLACEHOLDER_ENV = {
    "tenant_id": "SOURCES__DATASPOT__TENANT_ID",
    "exposed_client_id": "SOURCES__DATASPOT__EXPOSED_CLIENT_ID",
    "client_id": "SOURCES__DATASPOT__CLIENT_ID",
}


@configspec
class DataspotAuth(OAuth2ClientCredentials):
    """Dataspot API authentication.

    OAuth2 client credentials (M2M) against the instance's identity
    provider, optionally combined with a custom header carrying the
    Dataspot access key.
    """

    # Both optional: an instance may need no access key at all. Declared
    # ``Optional`` so dlt does not treat an unset value as a missing
    # required config field when it resolves the auth object.
    dataspot_access_key: Optional[TSecretStrValue] = None
    access_key_header: Optional[str] = None

    def __call__(self, request: PreparedRequest) -> PreparedRequest:
        request = super().__call__(request)
        if self.access_key_header and self.dataspot_access_key:
            request.headers[self.access_key_header] = self.dataspot_access_key
        return request


def _render(template: str, setting: str, values: dict[str, str | None]) -> str:
    """Fill an auth template, failing clearly if a referenced value is unset."""
    missing = [name for name in template_fields(template) if not values.get(name)]
    if missing:
        raise ValueError(
            f"Instance profile auth.{setting} references "
            + ", ".join(f"{{{name}}}" for name in missing)
            + ", but "
            + ", ".join(_PLACEHOLDER_ENV[name] for name in missing)
            + " is not set."
        )
    return template.format(**values)


def build_auth(
    settings: Auth,
    *,
    client_id: str,
    client_secret: str,
    tenant_id: str | None = None,
    exposed_client_id: str | None = None,
    dataspot_access_key: str | None = None,
) -> DataspotAuth:
    """Build the request auth from the profile's ``auth`` section.

    ``tenant_id`` and ``exposed_client_id`` are only needed if the token
    URL / scope templates reference them (the Entra ID defaults do); the
    access key only if ``access_key_header`` is set.
    """
    values = {
        "tenant_id": tenant_id,
        "exposed_client_id": exposed_client_id,
        "client_id": client_id,
    }
    token_url = _render(settings.token_url, "token_url", values)
    scope = _render(settings.scope, "scope", values)
    if settings.access_key_header and not dataspot_access_key:
        raise ValueError(
            f"Instance profile auth.access_key_header is "
            f"{settings.access_key_header!r}, but "
            "SOURCES__DATASPOT__DATASPOT_ACCESS_KEY is not set. Set the key, or "
            'set auth.access_key_header = "" if the instance needs none.'
        )
    return DataspotAuth(
        access_token_url=token_url,
        client_id=client_id,
        client_secret=client_secret,
        # Always a dict: dlt unpacks it into the token request.
        access_token_request_data={"scope": scope} if scope else {},
        dataspot_access_key=dataspot_access_key,
        access_key_header=settings.access_key_header or None,
    )
