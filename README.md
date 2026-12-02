# metadataswiss-connector

Connector for extracting metadata from data catalogs, transforming it into the [DCAT-AP-CH](https://www.i14y.admin.ch/) format and publishing it to the federal [Interoperability Platform I14Y](https://www.i14y.admin.ch/).

## Architecture

The pipeline follows an ELT pattern with three steps, each based on [dlt](https://dlthub.com/):

1. **Extract + Load** (`extract`): Raw data is extracted from the source catalog via dlt and loaded into a local DuckDB.
2. **Transform** (`transform`): The raw data is transformed into the I14Y-compatible DCAT format and written to a separate dataset.
3. **Publish** (`publish`): The transformed records are synchronized against the I14Y Partner API (create/update/delete), using a per-source state file to track the remote IDs.

```
Source catalog → [extract] → [transform] → [publish] → I14Y API
```

The steps are orchestrated via [Dagster](https://dagster.io/) (see the [Running the pipeline](#running-the-pipeline) section below), but the underlying logic is framework-free: `pipeline.py`, `registry.py`, `config.py`, `sources/` and `dcat/` have no Dagster dependency, so additional orchestrators (Airflow or similar) can drive the same `extract`/`transform`/`publish` helpers without issue.

### Plugin architecture

Catalog sources are registered as framework-free `CatalogSource` descriptors. Dagster iterates over the list in `sources/__init__.py` and materializes the desired assets per source.

### Project structure

```
src/metadataswiss_connector/
├── registry.py                    # CatalogSource, ResourceSpec, TransformFn
├── config.py                      # I14YConfig
├── resources.py                   # dlt pipeline helpers + I14Y client factory
├── sync.py                        # I14Y create/update/delete reconciliation
│                                  #   (sync/purge with kind dispatch)
├── sources/
│   ├── __init__.py                # SOURCES — list of all registered sources
│   └── dataspot/
│       ├── __init__.py            # dataspot_catalog_source (CatalogSource)
│       ├── auth.py                # OAuth2 client credentials + Dataspot access key
│       ├── source.py              # REST API source definition (dlt)
│       ├── transform.py           # Field mapping Dataspot → DCAT / Concept
│       ├── mappings.py            # Controlled vocabularies (themes, frequency, …)
│       ├── enrichment.py          # Staatskalender lookup, data-owner resolver
│       ├── structure.py           # Dataspot structure rows → StructureComponent adapter
│       ├── profile.py             # Instance profile (per-deployment conventions)
│       └── constants.py           # Constants that hold for every Dataspot instance
├── pipeline.py                   # Framework-free extract/transform/publish helpers
├── dagster_defs/                 # Dagster entrypoint (assets + jobs per source)
│   ├── __init__.py               #   exports `defs: Definitions`
│   ├── assets.py                 #   asset factory per CatalogSource
│   ├── schedules.py              #   full_sync_schedule (one job per source)
│   ├── email_alerts.py           #   run-failure + invalid-records sensors (email)
│   ├── invalid_records_report.py #   invalid-records alert email rendering
│   └── purge_jobs.py             #   purge-job factory per CatalogSource
└── dcat/
    ├── builders.py                # I14Y DCAT model builder
    ├── transforms.py              # Raw→DCAT transform pipeline step
    ├── duckdb_io.py               # DuckDB read-path for transformed records
    ├── dlt_schema.py              # dlt-schema introspection + re-nesting over DuckDB
    ├── lookups.py                 # Cross-reference lookup tables for a transform run
    ├── shacl.py                   # Source-neutral SHACL/Turtle builder (dataset structure)
    └── i14y_models.py             # Generated Pydantic models from the I14Y OpenAPI spec

packages/i14y-client/              # Standalone Partner API client (separate package)
profiles/                          # Instance profiles (basel-stadt.toml, example.toml)
scripts/
├── gen_mapping_docs.py            # Generates docs/mappings.md
└── snapshot_hashes.py             # Payload-hash snapshot to check transform changes
```

### Connecting a new source

1. **Create a package** under `sources/<name>/` with:
   - `source.py` — dlt source factory (zero-arg callable returning a `DltSource`)
   - `transform.py` — one function per resource with the signature
     `transform_fn(record: dict, children: dict[str, list], *, lookups: Lookups, publisher: str) -> BaseModel | tuple[BaseModel, dict]`,
     which maps a raw record onto the appropriate I14Y input model
     (`DcatDatasetInputModel` for datasets, `CodeListConceptInput` for concepts).
     Return optional sidecar payloads (e.g. code-list entries, SHACL structures) as
     the second tuple element — sync invokes them after create/update as a
     follow-up via `apply_extras`.
   - `__init__.py` — instantiate and export `CatalogSource(name=..., dlt_source_factory=..., resources={<resource>: ResourceSpec(transform_fn, kind="dataset"|"concept")}, transform_version=...)`
2. **Register** it in `sources/__init__.py`: append the `CatalogSource` to `SOURCES`.

When the transform logic of an existing source changes, `transform_version` should be incremented. Records with a differing persisted version are re-published on the next sync, even without a new `modified` date from the source.

## Supported sources

- **Dataspot** — extraction of data products via REST API (e.g. [Datenkatalog Basel-Stadt](https://datenkatalog.bs.ch)). Other Dataspot instances are connected through an [instance profile](#instance-profile-connecting-another-dataspot-instance), without changing code.

## Requirements

- Python >=3.13 <3.14
- [uv](https://docs.astral.sh/uv/)

## Setup

```bash
uv sync
```

### Configuration

All configuration runs through `.env` (see `.env.example` as a template).
`.env` is loaded automatically when the package is imported.

**I14Y Partner API** (publishing target). `I14Y_PUBLISHER_IDENTIFIER` is the
organisation under which records are published; `I14Y_USER_AGENT` is sent on
every request:

```bash
I14Y_BASE_URL=https://api-a.i14y.admin.ch/api/partner/v1
I14Y_TOKEN_URL=https://identity.i14y.a.c.bfs.admin.ch/realms/bfs-sis-a/protocol/openid-connect/token
I14Y_IRI_BASE=https://iri.i14y.a.c.bfs.admin.ch/concept
I14Y_PUBLISHER_IDENTIFIER=CH_KT_BS
I14Y_USER_AGENT=metadataswiss-connector/0.1.0 (Statistisches Amt Basel-Stadt; contact: statistik@bs.ch)
# Secrets — never commit:
I14Y_CLIENT_ID=
I14Y_CLIENT_SECRET=
```

**Dataspot source connection.** dlt resolves these values via the
`SOURCES__DATASPOT__*` env naming (double underscore per TOML level):

```bash
SOURCES__DATASPOT__BASE_URL=https://datenkatalog.bs.ch
SOURCES__DATASPOT__DATABASE_NAME=prod
# Secrets — never commit:
SOURCES__DATASPOT__TENANT_ID=
SOURCES__DATASPOT__CLIENT_ID=
SOURCES__DATASPOT__CLIENT_SECRET=
SOURCES__DATASPOT__DATASPOT_ACCESS_KEY=
SOURCES__DATASPOT__EXPOSED_CLIENT_ID=
```

**Dataspot enrichment** (deployment-specific; required unless noted optional):

```bash
# Role UUID of the "data owner" attribution in Dataspot (tenant-specific)
DATA_OWNER_ROLE_UUID=02222f05-5690-4cb8-8d90-c27ca57e98e9
# Staatskalender API — enriches organisational units with contact data
STAATSKALENDER_BASE_URL=https://staatskalender.bs.ch/api
# Optional — authenticates Staatskalender calls (avoids anonymous rate-limit timeouts)
HTTPS_ACCESS_KEY_STAATSKALENDER=
# Fixed contacts for responsiblePerson / responsibleDeputy on every code-list concept, dataset and dataservice
RESPONSIBLE_PERSON_EMAIL=email@example.com
RESPONSIBLE_DEPUTY_EMAIL=email@example.com
```

`DATA_OWNER_ROLE_UUID` and the two `RESPONSIBLE_*_EMAIL` values can be set in
the instance profile instead (see below); a value in the profile takes
precedence over the environment variable.

### Instance profile (connecting another Dataspot instance)

Every organisation models its Dataspot catalog a little differently. The
conventions the connector relies on are therefore not hard-coded but read from
an **instance profile**, one TOML file per deployment:

| Section | What it controls | Default (Basel-Stadt) |
| --- | --- | --- |
| `dataspot.language` | Language of the catalog content (`de`, `fr`, `it`, `en`, `rm`) | `de` |
| `dataspot.public_state` | `publicState` value that marks an entity as public | `PUBLIC` |
| `dataspot.schemes` | Scheme names for data products and code lists | `Datenprodukte`, `Referenzdaten` |
| `dataspot.stereotypes` | Stereotypes published as Dataset / DataService; stereotype of organisational units | `OGD`, `GEO` / `API`; `organizationalUnit` |
| `dataspot.opt_in` | Custom property and value that opt a record in to publication | `publish_on_i14y` = `yes` |
| `dataspot.derivation` | Derivation qualifier meaning "this API produces that dataset" | `SPEZ2` |
| `dataspot.auth` | Identity provider: token URL, scope, name of the access-key header | Microsoft Entra ID (Azure AD), `dataspot-access-key` |
| `dataspot.contact` | Where contact points come from: `staatskalender`, `dataspot` or `none` | `staatskalender` |
| `dataspot.data_owner` | Role UUID of the data-owner attribution | from `DATA_OWNER_ROLE_UUID` |
| `dataspot.responsible` | Fixed responsible person / deputy | from `RESPONSIBLE_*_EMAIL` |
| `dataspot.text` | Wording of the retention note | German labels |
| `dataspot.vocab.*` | Replacement vocabulary tables (themes, geo categories, personal data, datatype labels) | built-in tables, see [mappings](docs/mappings.md) |
| `dataspot.fields.*` | Which custom property feeds which I14Y field (dates, access rights, themes, landing pages, endpoints, ...), in which format, or a fixed value | Basel-Stadt property names, see [mappings](docs/mappings.md#configurable-sources) |

The profile is **optional**: without one, the built-in defaults apply, which
are the Basel-Stadt conventions. [`profiles/basel-stadt.toml`](profiles/basel-stadt.toml)
spells those defaults out as a reference.

To connect another Dataspot instance:

1. Copy [`profiles/example.toml`](profiles/example.toml) and adjust it to how
   the catalog is modelled. Leave out what matches the default.
2. Point `CONNECTOR_PROFILE` at the file (local run), or `HOST_PROFILE` (Docker
   Compose, which mounts it read-only into the container).
3. Set the connection and I14Y credentials in `.env` as described above.

The profile is validated on start-up. Unknown keys, wrong types, a missing
file or a missing required value stop the code location from loading with a
message naming the offending key — a typo cannot silently fall back to a
default. Secrets do not belong in the profile.

A vocabulary table given in the profile **replaces** the built-in table
entirely; tables are not merged.

> **Changing a profile re-publishes records.** Sync detects changes by hashing
> each transformed payload. Changing e.g. `language` alters every payload, so
> every record is updated on I14Y on the next run. Preview the effect first
> with `scripts/snapshot_hashes.py` (see [Tests](#tests)).

**Authentication.** The connector always uses an OAuth2 *client credentials*
flow; `dataspot.auth` selects the identity provider. `token_url` and `scope`
are templates that may reference `{tenant_id}`, `{exposed_client_id}` and
`{client_id}` from the `SOURCES__DATASPOT__*` settings. Only the settings a
template references are required, so a provider without tenant or scope needs
just `SOURCES__DATASPOT__CLIENT_ID` and `..._CLIENT_SECRET`. Set
`access_key_header = ""` if the instance needs no Dataspot access key. Other
grant types (e.g. password grant, static tokens) are not supported.

**Contact points.** A dataset's contact point is that of its nearest ancestor
collection with the `organizational_unit` stereotype. `dataspot.contact.provider`
decides how that collection becomes contact data:

| Provider | Source of the contact data | Needs |
| --- | --- | --- |
| `staatskalender` (default) | Agency looked up in a Staatskalender directory by the id in `contact.staatskalender.id_property`; a data product can override it via `override_property` | `STAATSKALENDER_BASE_URL` |
| `dataspot` | Custom properties of the collection itself (`contact.dataspot.email_property`, `phone_property`, `address_property`); the name is the collection's label | — |
| `none` | No contact points are published | — |

The `collection_agencies` raw table is merged, not replaced. When switching the
provider on an existing deployment, start from a fresh DuckDB so rows from the
previous provider do not linger.

**Custom properties.** The transform never names a custom property itself.
It asks for a *target* (an I14Y field such as `dataset.issued`), and
`dataspot.fields` in the profile says which property feeds it and in which
format the value is stored (`date` reads epoch milliseconds as well as ISO
dates, `url_last_segment` takes the code from the end of a URL, ...). A target
can also get a fixed value (`{ value = "PUBLIC" }`) or be switched off
(`{ property = "" }`). The targets, their built-in sources and the formats are
listed in [docs/mappings.md](docs/mappings.md#configurable-sources); the
profile is checked against them on start-up.

**Hooks.** For differences a setting cannot describe, `dataspot.hooks` names
operator code (`"module:function"` or `"file.py:function"`) that runs after
the built-in transform on each finished I14Y model and returns it changed,
unchanged or `None` (leave the record out). The result is validated again; a
failing hook makes only that record invalid (stage `hook`). Contract and an
example: [`src/metadataswiss_connector/sources/dataspot/hooks.py`](src/metadataswiss_connector/sources/dataspot/hooks.py),
[`deploy/operator/hooks/example.py`](deploy/operator/hooks/example.py).

## Running the pipeline

The pipeline is orchestrated via Dagster. Assets are generated per registered source and resource (`<source>_raw → <source>_<resource>_transformed → <source>_<resource>_published`), so that individual steps can be re-materialized in a targeted manner and the lineage is visible in the UI.

```bash
# Start the Dagster UI (default: http://localhost:3000)
uv run dg dev
```

> `dg dev` is the current Dagster dev CLI; the legacy `uv run dagster dev` still works but now prints a deprecation notice.

The `metadataswiss_connector.dagster_defs` module is loaded automatically via `[tool.dagster].module_name` and `[tool.dg.project].code_location_target_module` in `pyproject.toml`, so both `dg dev` and `dagster dev` discover it. A `full_sync_schedule` (daily 03:00, timezone `Europe/Zurich`, configurable via `CONNECTOR_SYNC_CRON` / `CONNECTOR_SYNC_TIMEZONE`) is registered but starts **stopped** — it must be deliberately enabled in the Dagster UI under *Automation*.

## Deployment (Docker Compose)

> **Running the connector for another Dataspot instance?** Use the published
> image (`ghcr.io/dcc-bs/metadataswiss-connector`) and the compose template in
> [`deploy/operator/`](deploy/operator/); no fork or build needed. The guide is
> [docs/operations.md](docs/operations.md). The setup below builds the image
> from this repository.

For production operation a Compose setup with four services is included: `postgres` (Dagster storage), `connector_code` (gRPC code server — **all runs execute here**, which is why the persistent data volume is attached to this container), `webserver` (UI on port 3000) and `daemon` (schedules, run queue, sensors).

```bash
# 1. Populate .env with the PRODUCTION credentials (see .env.example)
cp .env.example .env && $EDITOR .env

# 2. Build and start
docker compose up -d --build

# 3. Open the UI
open http://localhost:3000
```

Persistence:
- **Dagster metadata** resides in the named volume `postgres_data`.
- **Connector state** (DuckDB warehouse + I14Y state files) resides via a **bind mount** on the host — the container thus uses the same files as a local `dagster dev`. The host paths are configurable via `.env`:
  - `HOST_STATE_DIR` (`.env.example`: `./.data/state`) → `/mnt/state` in the container (`CONNECTOR_DATA_DIR`)
  - `HOST_DUCKDB_DIR` (`.env.example`: `./.data`) + `DUCKDB_FILENAME` (default `metadata.duckdb`) → `/mnt/duckdb/<file>` in the container (`DUCKDB_PATH`)

  Set both explicitly. If they are unset, compose falls back to `./data` (state) and `.` (repo root, DuckDB), which differ from the local defaults. These fallbacks are kept only so existing deployments keep their mounts.

The app secrets come from `.env`; Postgres credentials can be overridden via `DAGSTER_PG_*`.

> **Switching environments (acceptance → prod):** The state files map source IDs to I14Y UUIDs of a *specific* environment. When switching, point `HOST_STATE_DIR` (and possibly `HOST_DUCKDB_DIR`) at an **empty, prod-owned** directory — never reuse the acceptance state files, otherwise the sync will try to update/delete UUIDs that do not exist in prod.

After the first start: enable the sensors (`email_on_run_failure`, `email_on_invalid_records`) and, if applicable, the `full_sync_schedule` in the UI. For the first prod run it is recommended to manually materialize the `*_published` asset rather than arming the schedule directly.

#### Email alerts on run failures

A `run_failure_sensor` (`email_on_run_failure` in `dagster_defs/email_alerts.py`) sends an email to the recipients configured in `EMAIL_TO` on every failed Dagster run. The body contains the run ID, job name and error text; the full event log is attached as `run_<id>.log`.

SMTP configuration via `.env` (see `.env.example`):

```
SMTP_HOST=smtp.example.ch
SMTP_PORT=587
SMTP_USER=alerts@example.ch
SMTP_PASSWORD=...
SMTP_SECURITY=starttls  # starttls (port 587) | ssl (port 465) | none (port 25, no TLS)
SMTP_FROM=alerts@example.ch
EMAIL_TO=ops@example.ch,team@example.ch
```

If `SMTP_HOST`, `SMTP_FROM` or `EMAIL_TO` are missing, the sensor is silently skipped — the sensor must be enabled in the Dagster UI under *Sensors* for it to fire.

### Purge

Remove all active records of a source from I14Y (soft-delete in the state file). For each registered source there is a Dagster job `<source>_purge` (e.g. `dataspot_purge`), started via the Dagster UI under *Jobs*. The default config is a dry run; for an actual deletion in the Launchpad:

```yaml
ops:
  dataspot_purge_op:
    config:
      dry_run: false
      confirm: DELETE
```

Without `confirm: DELETE` when `dry_run: false`, the run fails intentionally. Results (`deleted`, `failed`, `per_resource`) appear as op metadata in the run log.

### Reconcile state

When the same source was published from somewhere else (another machine, another state file), the local state files no longer describe what is on I14Y. I14Y does not enforce unique identifiers, so a sync with a stale state creates duplicates. For each registered source there is a Dagster job `<source>_reconcile_state` (e.g. `dataspot_reconcile_state`) that rebuilds the state files from the I14Y API. Materialize the `*_transformed` assets first so the job knows which records the connector owns.

The job lists all records of the publisher and matches them by identifier:

- **adopted / relinked** — the record is on I14Y but the state had no entry or a different UUID; the state now points at it and the next sync re-publishes it.
- **missing on I14Y** — the state had an entry but the record is gone; the entry is soft-deleted so the next sync re-creates it.
- **duplicates** — several I14Y records share an identifier; the oldest is kept, the others are reported.
- **unmanaged** — records of the publisher with identifiers the connector does not know; never touched.

The default config is a dry run that only reads. To write the state files (a `.bak-<timestamp>` copy is kept) and optionally delete the duplicates on I14Y:

```yaml
ops:
  dataspot_reconcile_state_op:
    config:
      dry_run: false
      delete_duplicates: true   # optional; requires confirm
      confirm: DELETE
```

### Results

The results reside in the local DuckDB warehouse (default `.data/metadata.duckdb`, configurable via `DUCKDB_PATH`):
- Dataset `<source>_raw` — raw data from the respective source (one table per dlt resource)
- Dataset `i14y_dcat` — transformed data in DCAT format (all sources, one table per resource)

Remote state is persisted per (source, resource) in `.data/state/<source>_<resource>_ids.json` (default, configurable via `CONNECTOR_DATA_DIR`; mapping source ID → I14Y UUID, including `modified` timestamp and `transform_version`).

## Regenerating the I14Y models

The Pydantic models in `src/metadataswiss_connector/dcat/i14y_models.py` are generated automatically from the I14Y OpenAPI specification (`docs/i14y_rest_api.json`). When updating the spec:

```bash
uv run datamodel-codegen \
  --input docs/i14y_rest_api.json \
  --input-file-type openapi \
  --output src/metadataswiss_connector/dcat/i14y_models.py \
  --output-model-type pydantic_v2.BaseModel \
  --snake-case-field \
  --use-field-description \
  --field-constraints \
  --target-python-version 3.13 \
  --use-standard-collections \
  --use-union-operator \
  --allow-population-by-field-name
```

The file is generated — do not edit it by hand. Contract violations in `builders.py` or `transform_to_dataset` are reported after regeneration by the type checker or at runtime by Pydantic.

## Releasing the Docker image

Other organisations run the image published at
`ghcr.io/dcc-bs/metadataswiss-connector` (see [docs/operations.md](docs/operations.md)).
The `image` workflow (`.github/workflows/image.yml`) builds it on every pull
request and publishes it when a version tag is pushed:

```bash
git tag v0.2.0
git push origin v0.2.0
```

This publishes the tags `0.2.0`, `0.2` and `latest`. A manual run of the
workflow publishes `sha-<commit>` instead, for testing a branch. After the very
first publish, make the package public once in the organisation's package
settings; it is created private.

Write release notes for every tag. Operators pin an exact version and rely on
them to know whether an upgrade re-publishes their records, so say explicitly
when a release changes how records are mapped.

## Tests

The unit tests cover the pure transformation layer (Dataspot record → I14Y model): `dcat/builders.py`, `sources/dataspot/mappings.py` and `sources/dataspot/transform.py`. These functions are testable without network/IO, so Dataspot does **not** need to be mocked — the inputs come from versioned JSON fixtures under `tests/fixtures/`.

```bash
uv run pytest
```

The extraction layer (`source.py`/`auth.py`, dlt REST API against Dataspot) is deliberately not covered: mocking the entire API tests dlt more than our code and is more maintenance-intensive. New domain logic in the transformation should be accompanied by a fixture-based test case.

The suite needs no `.env`: `tests/conftest.py` pins the deployment-specific values to fixed test values and runs every test against the built-in default profile. Tests that take the `other_profile` fixture run against `tests/fixtures/profile_other.toml`, in which every convention differs from the defaults — use it to prove that new code reads the instance profile instead of hard-coding a Basel-Stadt value.

### Checking that a change does not re-publish records

Sync re-publishes a record whenever the hash of its transformed payload changes, so a refactoring that is meant to be behaviour-neutral must leave every hash untouched. `scripts/snapshot_hashes.py` re-runs the local transform against the raw tables already in DuckDB (no extract, no publish) and records one hash per record:

```bash
# work on a copy so the real warehouse stays untouched
cp .data/metadata.duckdb /tmp/snap.duckdb
export DUCKDB_PATH=/tmp/snap.duckdb

uv run python scripts/snapshot_hashes.py --transform -o before.json   # on the old code
uv run python scripts/snapshot_hashes.py --transform --compare before.json   # on the new code
```

The second call exits with status 1 and lists the affected record ids if any payload differs.

## License

See [LICENSE](LICENSE).
