# Operating the connector for your Dataspot instance

This guide is for organisations that want to publish the catalog of their own
Dataspot instance to [I14Y](https://www.i14y.admin.ch/) with this connector.
You run the published Docker image; there is no need to fork or build the
repository.

The connector was built for the data catalog of Basel-Stadt. Everything that
differs between Dataspot instances is set in two files of your deployment:

| File | Contains |
| --- | --- |
| `.env` | Credentials and endpoints: Dataspot, I14Y, optional mail server |
| `profile.toml` | How your catalog is modelled: scheme names, stereotypes, opt-in property, language, identity provider, contact source |

## 1. What you need

**A Docker host** with Docker Compose v2. The connector keeps its data in two
directories on that host (a DuckDB file and the I14Y state files) and needs
outbound HTTPS to your Dataspot instance, your identity provider and I14Y.

**Access to the Dataspot REST API** through an OAuth2 *client credentials*
flow: a client id and secret registered with the identity provider that
protects your Dataspot instance. The client must be allowed to read the
schemes the connector extracts. Other sign-in methods (user and password,
static tokens) are not supported.

**Access to the I14Y Partner API**: a client id and secret plus the
publisher identifier of your organisation. Start on the I14Y acceptance
environment.

## 2. Prepare your Dataspot catalog

The connector reads a fixed set of things from Dataspot. Check each one and
note how your instance names it; the names go into `profile.toml` in step 3.

| What | Default name | Profile setting |
| --- | --- | --- |
| Scheme with the data products (datasets and APIs) | `Datenprodukte` | `schemes.data_products` |
| Scheme with the code lists to publish | `Referenzdaten` | `schemes.code_lists` |
| Stereotypes of data products published as I14Y datasets | `OGD`, `GEO` | `stereotypes.dataset` |
| Stereotypes of data products published as I14Y data services | `API` | `stereotypes.data_service` |
| Stereotype of collections that are organisational units | `organizationalUnit` | `stereotypes.organizational_unit` |
| `publicState` value of public entities | `PUBLIC` | `public_state` |
| Role that marks the data owner in an attribution | — (a UUID) | `data_owner.role_uuid` |
| Derivation qualifier "this API produces that dataset" | `SPEZ2` | `derivation.produces_qualifier` |

**Opt-in.** Nothing is published unless you ask for it: a data product or code
list is only sent to I14Y if its custom property `publish_on_i14y` is `yes`
(profile: `opt_in.property` / `opt_in.value`). Records without the property
stay off I14Y, and a record whose value changes away from `yes` is removed
from I14Y on the next run.

**Custom properties of data products.** Several I14Y fields are filled from
custom properties. By default the connector expects the Basel-Stadt names and
formats below; map your own in the `fields` section of the profile (step 3).

| Built-in property | Becomes on I14Y | Profile setting |
| --- | --- | --- |
| `publication_date`, `last_update` (epoch milliseconds) | `issued`, `modified` | `fields.dataset.issued`, `.modified` (same for `fields.data_service`) |
| — (always `PUBLIC`) | Dataset `accessRights` | `fields.dataset.access_rights` |
| `topics` | Dataset themes (BFS theme codes `001`–`024`) | `fields.dataset.topics` |
| `geo_category` | Dataset theme (eCH-166 category) | `fields.dataset.geo_category` |
| `personal_data` | `confidentialityPerson` | `fields.dataset.personal_data` |
| `retention_period`, `retention_justification` | `retentionPeriodComplement` | `fields.dataset.retention_period`, `.retention_justification` |
| `i14y_dataset_landing_page`, `i14y_dataset_version`, `i14y_dataset_version_notes` | Landing page, version, version notes | `fields.dataset.landing_page`, `.version`, `.version_notes` |
| `i14y_api_access_rights` (a URL ending in the code) | Data service `accessRights` | `fields.data_service.access_rights` |
| `i14y_api_landing_page`, `i14y_api_endpoint_url`, `i14y_api_endpoint_description` | Landing page and endpoints of a data service | `fields.data_service.landing_page`, `.endpoint_url`, `.endpoint_description` |

For each one, note the name of the property in your catalog and how the value
is stored (a date as epoch milliseconds or as text, access rights as a code
or as a URL, ...). A field you do not have can be switched off or given a
fixed value. All of them except the access rights are optional on the record;
a missing property leaves the I14Y field empty. The full list of settings and
formats is under *Configurable sources* on the [Mappings](mappings.md) page.
If your codes for themes or personal data differ, replace the tables in the
profile (`vocab.*`).

**Contact points.** I14Y shows a contact point per dataset. It is taken from
the dataset's nearest ancestor collection with the organisational-unit
stereotype. Choose where that collection's contact data comes from
(`contact.provider`):

- `dataspot`: e-mail, phone and address stored as custom properties on the
  collection itself. Simplest if you have no separate directory.
- `staatskalender`: an agency in a Staatskalender directory (OneGov Cloud
  API), referenced by an id stored on the collection. This is what
  Basel-Stadt uses.
- `none`: no contact points.

## 3. Set up the deployment directory

Create an empty directory on the Docker host and put three files in it:

1. **`docker-compose.yml`** from
   [`deploy/operator/docker-compose.yml`](https://github.com/DCC-BS/metadataswiss-connector/blob/main/deploy/operator/docker-compose.yml).
2. **`.env`** from
   [`deploy/operator/.env.example`](https://github.com/DCC-BS/metadataswiss-connector/blob/main/deploy/operator/.env.example),
   filled in. Set `CONNECTOR_VERSION` to an exact release version.
3. **`profile.toml`** from
   [`profiles/example.toml`](https://github.com/DCC-BS/metadataswiss-connector/blob/main/profiles/example.toml).
   Every setting is optional and defaults to the Basel-Stadt convention, so
   keep only what you change. The file explains each setting.

```text
my-connector/
├── docker-compose.yml
├── .env
└── profile.toml
```

Two directories, `state/` and `duckdb/`, are created next to them on the
first start.

**Identity provider.** The default is Microsoft Entra ID (Azure AD), which
needs `SOURCES__DATASPOT__TENANT_ID`, `..._EXPOSED_CLIENT_ID` and a Dataspot
access key. For another provider, set `[dataspot.auth]` in the profile, for
example:

```toml
[dataspot.auth]
token_url = "https://idp.example.org/realms/my-realm/protocol/openid-connect/token"
scope = ""                # request no scope
access_key_header = ""    # the instance needs no Dataspot access key
```

Then only `SOURCES__DATASPOT__CLIENT_ID` and `..._CLIENT_SECRET` are needed.

**Custom properties.** Map the properties you noted in step 2, for example:

```toml
[dataspot.fields.dataset]
issued = { property = "veroeffentlichtAm", format = "date" }   # ISO date as text
access_rights = { property = "zugriff", format = "code" }       # already PUBLIC/RESTRICTED/...
geo_category = { property = "" }                                # not used here
version = { value = "1.0" }                                     # same for every record
```

A property name that does not exist in your catalog is not an error - the
field simply stays empty. Check the transformed records after the first run
(section 4).

**Hooks (only if needed).** Some differences cannot be described with
settings: a value that has to be combined from two properties, or a rule
such as "datasets below this collection are restricted". For those, write a
hook - a Python function that receives each finished I14Y record and returns
it changed, unchanged, or `None` to leave it out:

1. Copy [`deploy/operator/hooks/example.py`](https://github.com/DCC-BS/metadataswiss-connector/blob/main/deploy/operator/hooks/example.py)
   into a `hooks/` directory next to `docker-compose.yml` and adapt it.
2. Uncomment the `./hooks` volume in `docker-compose.yml`.
3. Name the function in the profile:

   ```toml
   [dataspot.hooks]
   paths = ["/opt/connector/hooks"]
   dataset = "example:adjust_dataset"     # also: data_service, concept
   ```

A hook that cannot be loaded stops the code location from loading, with the
reason in `docker compose logs connector_code`. A hook that fails on a record
makes only that record invalid; it shows up with stage `hook` in the
transform metadata and the invalid-records e-mail. Records a hook leaves out
are counted as `skipped_records` and, if they were published before, removed
from I14Y - like a record that opted out. Keep hooks deterministic: a value
that changes on every run (such as the current time) re-publishes the record
on every run.

A hook is code that runs with the connector's credentials. Review it like
any other code you deploy.

## 4. First start

```bash
docker compose up -d
```

Open the Dagster UI at <http://localhost:3000> on the Docker host. The
connector's code location must load without error. If it does not, or the UI
does not come up at all, the code server's log says why:

```bash
docker compose logs connector_code
```

A mistake in the profile or a missing setting is reported by name, for
example:

```text
Instance profile /opt/connector/profile.toml is invalid:
  dataspot.schemes.data_product: Extra inputs are not permitted
```

Then work through the pipeline step by step, checking each result before the
next step. Nothing reaches I14Y before step 3.

1. **Extract.** Materialise the `dataspot_*_extract` assets. Check the row
   counts of the `*_raw` tables (materialisation metadata) against what you
   expect from your catalog. Zero rows usually means a wrong scheme name,
   stereotype or opt-in property.
2. **Transform.** Materialise the `*_transformed` assets. Their metadata shows
   valid and invalid records; invalid ones name the field that failed I14Y
   validation. Fix those in Dataspot and repeat steps 1 and 2.
3. **Publish.** Materialise the `*_published` assets. This creates the records
   on I14Y. Check them there.

Once the result is right, switch on the `full_sync_schedule` (daily, stopped by
default) and the e-mail sensors under *Automation* in the Dagster UI.

## 5. Operating

**Back up `state/`.** The state files map each Dataspot id to the id of the
record on I14Y. Without them the connector cannot tell that a record already
exists and publishes it a second time. If they are lost anyway, materialise
the `*_transformed` assets and then run the `dataspot_reconcile_state` job,
which rebuilds the state files from I14Y (dry run by default).

**One state directory per I14Y environment.** When moving from acceptance to
production, start with an empty `state/` directory and switch all four
`I14Y_*` URLs. Never reuse acceptance state against production.

**Profile changes re-publish records.** I14Y records are updated whenever
their content changes. A profile change that affects every record, such as
`language`, updates every record on the next run. Run the steps of section 4
by hand after such a change instead of waiting for the schedule.

**Switching the contact provider.** Contact data from the previous provider
stays in the warehouse. Run `docker compose down`, delete `duckdb/` (never
`state/`), start again with `docker compose up -d` and run the pipeline.

**Upgrading.** Read the release notes, set the new `CONNECTOR_VERSION` in
`.env`, then:

```bash
docker compose pull
docker compose up -d
```

Run the first sync after an upgrade by hand and look at the `updated` count of
the `*_published` assets. Unless the release notes announce a change to how
records are mapped, most records should be `unchanged`; if nearly all are
`updated`, stop and check before switching the schedule back on.

**Removing everything from I14Y.** The `dataspot_purge` job deletes all
records the connector published (dry run by default).

## 6. Security

- `.env` holds secrets. Keep it readable only by the account running Docker,
  and out of version control.
- The Dagster UI has no login and can start publish and delete jobs. The
  compose file binds it to `127.0.0.1` on purpose. To reach it from elsewhere,
  put a reverse proxy with authentication in front of it.
- The image contains no credentials; everything is supplied at runtime.
- Hooks (`./hooks`) run inside the connector with access to its credentials.
  Only mount code you have reviewed, and keep the directory writable only by
  the account running Docker.
