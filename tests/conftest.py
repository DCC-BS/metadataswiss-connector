"""Shared test fixtures.

``load_fixture`` loads recorded Dataspot example records from
``tests/fixtures/*.json``. These files are the test cases stored in the
repository — deliberately versioned so that it stays traceable which
inputs the transformation is tested against.

``_test_environment`` (autouse) pins the deployment-specific configuration
to fixed test values, so the suite runs without a local ``.env`` and never
depends on what a developer happens to have configured.
"""

import json
import os
from pathlib import Path

import pytest

from metadataswiss_connector.dcat.lookups import Lookups
from metadataswiss_connector.sources.dataspot.profile import (
    DataspotProfile,
    get_profile,
)

FIXTURE_DIR = Path(__file__).parent / "fixtures"

# Fixed stand-ins for the values a deployment supplies via the environment.
TEST_ENV = {
    "I14Y_IRI_BASE": "https://iri.example.org/concept",
    "SOURCES__DATASPOT__BASE_URL": "https://dataspot.example.org",
    "STAATSKALENDER_BASE_URL": "https://staatskalender.example.org/api",
    "DATA_OWNER_ROLE_UUID": "00000000-0000-0000-0000-0000000000d0",
    "RESPONSIBLE_PERSON_EMAIL": "person@example.org",
    "RESPONSIBLE_DEPUTY_EMAIL": "deputy@example.org",
}

OTHER_PROFILE = FIXTURE_DIR / "profile_other.toml"

# Importing ``metadataswiss_connector.dagster_defs`` builds the Dagster
# definitions, which constructs the dlt source and therefore resolves its
# connection settings — at *collection* time, before any fixture runs. Give
# them dummy defaults so collection works without a ``.env``; nothing is
# ever sent anywhere (the source is only constructed, never run). Values
# from a real environment / ``.env`` are left alone here.
_COLLECTION_ENV = {
    **TEST_ENV,
    "SOURCES__DATASPOT__DATABASE_NAME": "test-db",
    "SOURCES__DATASPOT__EXPOSED_CLIENT_ID": "test-exposed-client",
    "SOURCES__DATASPOT__TENANT_ID": "test-tenant",
    "SOURCES__DATASPOT__CLIENT_ID": "test-client",
    "SOURCES__DATASPOT__CLIENT_SECRET": "test-secret",
    "SOURCES__DATASPOT__DATASPOT_ACCESS_KEY": "test-access-key",
}
for _name, _value in _COLLECTION_ENV.items():
    os.environ.setdefault(_name, _value)


@pytest.fixture(autouse=True)
def _test_environment(monkeypatch):
    """Built-in default profile + fixed env values for every test.

    The profile is cached per process, so the cache is cleared around each
    test — otherwise a test that switches profile would leak into the next.
    """
    for name, value in TEST_ENV.items():
        monkeypatch.setenv(name, value)
    monkeypatch.delenv("CONNECTOR_PROFILE", raising=False)
    get_profile.cache_clear()
    yield
    get_profile.cache_clear()


@pytest.fixture
def use_profile(monkeypatch):
    """Switch the process-wide instance profile to the given TOML file."""

    def _use(path: Path) -> DataspotProfile:
        monkeypatch.setenv("CONNECTOR_PROFILE", str(path))
        get_profile.cache_clear()
        return get_profile()

    return _use


@pytest.fixture
def other_profile(use_profile) -> DataspotProfile:
    """Activate ``profile_other.toml`` — every convention differs from the defaults."""
    return use_profile(OTHER_PROFILE)


@pytest.fixture
def load_fixture():
    def _load(name: str) -> dict:
        with open(FIXTURE_DIR / name, encoding="utf-8") as f:
            fx = json.load(f)
        # Transforms receive lookups as the per-run Lookups view, not as
        # the raw dict the fixture stores.
        if "lookups" in fx:
            fx["lookups"] = Lookups(fx["lookups"])
        return fx

    return _load
