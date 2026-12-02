<!--
GENERATED FILE - DO NOT EDIT BY HAND.
Regenerate with: uv run python scripts/gen_mapping_docs.py
Sources of truth:
  src/metadataswiss_connector/sources/dataspot/transform.py
  src/metadataswiss_connector/sources/dataspot/fields.py
  src/metadataswiss_connector/sources/dataspot/mappings.py
-->

# Dataspot to I14Y mappings

How Dataspot records are mapped into the I14Y DCAT format: the field-level
mapping per record type, the custom-property sources a deployment can
configure, then the controlled-vocabulary code tables. Run
`uv run python scripts/gen_mapping_docs.py` to refresh.

## Field mappings

How each I14Y model field is populated from a Dataspot source record. **I14Y field** is the model constructor keyword. **Dataspot source** lists the source fields read from the record; `(child)` marks a 1:n child table, `(param)` a pipeline parameter, `(profile)` a value from the instance profile of the deployment, and a quoted/bare value is a constant or computed expression. A custom property marked `(profile fields.<resource>.<target>)` is the built-in source of that target; a deployment can name another property or a fixed value (see *Configurable sources* below), and `<format> format` names how the value is read. **Transform** lists the helper functions applied (the `dcat.` module prefix is dropped; `mappings.*` is kept as it points at the vocabulary tables below). A `-` in *Transform* with a `-` source means the field is computed by the listed helper - see that helper's docstring for specifics.

### Dataset - Dataspot data product to I14Y dataset

Map a flattened Dataspot dataset row to a DcatDatasetInputModel.

_Built by `transform_to_dataset()` -> `DcatDatasetInputModel`._

| I14Y field | Dataspot source | Transform |
| --- | --- | --- |
| `data_owner` | `id` | _resolve_data_owner |
| `title` | `label` | multi_language |
| `description` | `description` | multi_language, html_to_plain_text |
| `identifiers` | `id` | - |
| `publisher` | `publisher` (param) | - |
| `responsible_person` | `responsible.person_email` (profile) | - |
| `responsible_deputy` | `responsible.deputy_email` (profile) | - |
| `access_rights` | `"PUBLIC"` (profile `fields.dataset.access_rights`) | code format |
| `confidentiality_person` | `personal_data` (profile `fields.dataset.personal_data`) | mappings.confidentiality_person, code format |
| `issued` | `publication_date` (profile `fields.dataset.issued`) | date format |
| `modified` | `last_update` (profile `fields.dataset.modified`) | date format |
| `frequency` | `accrual_periodicity` | frequency |
| `keywords` | `tags` (child) | keywords |
| `themes` | `topics` (profile `fields.dataset.topics`), `geo_category` (profile `fields.dataset.geo_category`) | mappings.themes, code format |
| `spatial` | `spatial` | - |
| `temporal_coverage` | `temporal_start`, `temporal_end` | temporal_coverage |
| `contact_points` | `id` | _organizational_unit_contact_points, _contact_points_from_kontaktstelle_override |
| `languages` | `language` (profile) | - |
| `retention_period_complement` | `retention_period` (profile `fields.dataset.retention_period`), `retention_justification` (profile `fields.dataset.retention_justification`) | mappings.retention_period_complement, text format |
| `landing_pages` | `i14y_dataset_landing_page` (profile `fields.dataset.landing_page`) | url format |
| `version` | `i14y_dataset_version` (profile `fields.dataset.version`) | text format |
| `version_notes` | `i14y_dataset_version_notes` (profile `fields.dataset.version_notes`) | multi_language, text format |
| `distributions` | `distributions` (child) | _map_distribution |

> When the dataset has structure components, a SHACL/Turtle structure is emitted as a sidecar payload (`extras['structure']`, built by `build_dataset_shacl_turtle`).

### Data service - Dataspot API to I14Y dataservice

Map a flattened Dataspot API record to a DataServiceInputModel.

_Built by `transform_to_dataservice()` -> `DataServiceInputModel`._

| I14Y field | Dataspot source | Transform |
| --- | --- | --- |
| `title` | `label` | multi_language |
| `description` | `description` | multi_language, html_to_plain_text |
| `identifiers` | `id` | - |
| `publisher` | `publisher` (param) | - |
| `responsible_person` | `responsible.person_email` (profile) | - |
| `responsible_deputy` | `responsible.deputy_email` (profile) | - |
| `serves_datasets` | `id` | _resolve_serves_datasets |
| `access_rights` | `i14y_api_access_rights` (profile `fields.data_service.access_rights`) | url_last_segment format |
| `issued` | `publication_date` (profile `fields.data_service.issued`) | date format |
| `modified` | `last_update` (profile `fields.data_service.modified`) | date format |
| `keywords` | `tags` (child) | keywords |
| `contact_points` | `id` | _organizational_unit_contact_points |
| `landing_pages` | `i14y_api_landing_page` (profile `fields.data_service.landing_page`) | url format |
| `endpoint_urls` | `i14y_api_endpoint_url` (profile `fields.data_service.endpoint_url`) | url format |
| `endpoint_descriptions` | `i14y_api_endpoint_description` (profile `fields.data_service.endpoint_description`) | url format |

### Concept - Dataspot enumeration to I14Y code list

Map a Dataspot enumeration row to a CodeListConceptInput.

_Built by `transform_to_concept()` -> `CodeListConceptInput`._

| I14Y field | Dataspot source | Transform |
| --- | --- | --- |
| `identifiers` | `id` | - |
| `name` | `label` | multi_language |
| `description` | `label`, `description` | multi_language, html_to_plain_text |
| `publisher` | `publisher` (param) | - |
| `responsible_person` | `responsible.person_email` (profile) | - |
| `responsible_deputy` | `responsible.deputy_email` (profile) | - |
| `valid_from` | `date_created`, `DATASPOT_VALID_FROM_SENTINEL` | epoch_ms_to_datetime |
| `version` | `CONCEPT_VERSION` | - |
| `code_list_entry_value_type` | `code_list_entries` (child) | _value_type_from_entries |
| `code_list_entry_value_max_length` | `code_list_entries` (child) | _max_code_length |
| `code_list_entry_default_sort_property` | `CodeListEntrySortProperty.code` | - |

> Code-list entries are emitted as a sidecar payload (`extras['entries']`, built by `_build_entries`): each entry maps `code`, `name` (long/short text), `description`, validity bounds and `parentCode`.

### Distribution - Dataspot distribution row to I14Y distribution

Map a Dataspot distribution row to a DcatDistributionInputModel.

_Built by `_map_distribution()` -> `DcatDistributionInputModel`._

| I14Y field | Dataspot source | Transform |
| --- | --- | --- |
| `title` | `label` | multi_language |
| `description` | `description`, `label` | multi_language, html_to_plain_text |
| `access_url` | `access_url` | - |
| `identifier` | `id` | - |
| `issued` | `date_created` | epoch_ms_to_datetime |
| `format` | `format` | file_format |

## Configurable sources

Where the custom-property fields above come from. Each target can be pointed at another custom property, read in another format, given a fixed value, or switched off, in the `fields` section of the instance profile (see `profiles/example.toml`). **Built-in source** is the Basel-Stadt convention used when the profile says nothing. *List* targets accept a single value or a list; *required* targets cannot be switched off because I14Y rejects the record without them.

### Datasets (`fields.dataset`)

| Target | I14Y field | Built-in source | Formats | Notes |
| --- | --- | --- | --- | --- |
| `issued` | `issued` | property `publication_date` | **`date`** | Publication date |
| `modified` | `modified` | property `last_update` | **`date`** | Date of the last update |
| `access_rights` | `accessRights` | value `"PUBLIC"` | **`code`**, `url_last_segment` | I14Y access-rights code (PUBLIC, RESTRICTED, ...); required |
| `personal_data` | `confidentialityPerson` | property `personal_data` | **`code`** | Personal-data classification, translated by `vocab.personal_data`; list |
| `topics` | `themes` | property `topics` | **`code`** | Topic codes, translated by `vocab.topic_to_theme`; list |
| `geo_category` | `themes` | property `geo_category` | **`code`** | Geo category, translated by `vocab.geo_category_to_theme` |
| `retention_period` | `retentionPeriodComplement` | property `retention_period` | **`text`** | Retention period in years |
| `retention_justification` | `retentionPeriodComplement` | property `retention_justification` | **`text`** | Justification of the retention period |
| `landing_page` | `landingPages` | property `i14y_dataset_landing_page` | **`url`** | Landing page(s); list |
| `version` | `version` | property `i14y_dataset_version` | **`text`** | Version |
| `version_notes` | `versionNotes` | property `i14y_dataset_version_notes` | **`text`** | Version notes |

### Data services (`fields.data_service`)

| Target | I14Y field | Built-in source | Formats | Notes |
| --- | --- | --- | --- | --- |
| `issued` | `issued` | property `publication_date` | **`date`** | Publication date |
| `modified` | `modified` | property `last_update` | **`date`** | Date of the last update |
| `access_rights` | `accessRights` | property `i14y_api_access_rights` | `code`, **`url_last_segment`** | I14Y access-rights code (PUBLIC, RESTRICTED, ...); required |
| `landing_page` | `landingPages` | property `i14y_api_landing_page` | **`url`** | Landing page(s); list |
| `endpoint_url` | `endpointUrls` | property `i14y_api_endpoint_url` | **`url`** | Endpoint URL(s); list |
| `endpoint_description` | `endpointDescriptions` | property `i14y_api_endpoint_description` | **`url`** | URL(s) of the endpoint description; list |

### Dataset structure (`fields.structure`)

| Target | I14Y field | Built-in source | Formats | Notes |
| --- | --- | --- | --- | --- |
| `required` | `sh:minCount` | property `required` | **`mandatory`**, `boolean` | Whether a structure component is mandatory. Read from the composition; only used when the attribute itself does not say. |

### Formats

The built-in format of each target is shown in bold above. A profile that names a property without a format gets the first format listed for the target.

| Format | Reads |
| --- | --- |
| `text` | the value as text |
| `code` | a code, taken as is (e.g. looked up in a `vocab` table) |
| `url` | a URL; surrounding whitespace is removed |
| `url_last_segment` | the last path segment of a URL (`.../access-right/PUBLIC` -> `PUBLIC`) |
| `date` | epoch milliseconds, an ISO-8601 date or a timestamp |
| `boolean` | yes/no, true/false, ja/nein, oui/non, 1/0 |
| `mandatory` | Dataspot's `MANDATORY` / `OPTIONAL` |

## Vocabulary mappings

Controlled-vocabulary code tables applied by the transforms above. Labels are taken verbatim from the trailing comments in `mappings.py`. These are the built-in defaults; a deployment can replace a whole table via the `vocab` section of its instance profile.

### Dataspot topic (BFS) to I14Y dataset theme

Dataspot topic code (BFS) → I14Y dataset-theme code. Comments show "<dataspot label> → <i14y label>" so the mapping is readable without consulting the vocabularies. I14Y theme codes 101–126 come from https://input-backend.i14y.a.c.bfs.admin.ch/api/Vocabulary/Concept_DATASET_THEME

_Source: `_TOPIC_TO_THEME`._

| Dataspot code | Dataspot label | I14Y code | I14Y label |
| --- | --- | --- | --- |
| `001` | Bevölkerung | `117` | Einwohner |
| `002` | Gesetzgebung | `123` | Rechtssammlung |
| `003` | Geographie | `122` | Geoinformationen |
| `004` | Gesundheit | `114` | Gesundheit |
| `005` | Kultur, Medien, Informationsgesellschaft, Sport | `108` | Kultur |
| `006` | Bildung, Wissenschaft | `103` | Bildung |
| `007` | Raum und Umwelt | `113` | Umwelt |
| `008` | Mobilität und Verkehr | `116` | Mobilität |
| `009` | Arbeit, Erwerb | `101` | Arbeit |
| `010` | Volkswirtschaft | `115` | Wirtschaft |
| `011` | Verwaltung | `119` | Behörden |
| `012` | Kriminalität, Strafrecht | `105` | Gerichtsbarkeit |
| `013` | Bau- und Wohnungswesen | `102` | Bauen |
| `014` | Energie | `124` | Energie |
| `015` | Soziale Sicherheit | `126` | Soziale Sicherheit |
| `016` | Finanzen | `112` | Steuern |
| `017` | Handel | `115` | Wirtschaft |
| `018` | Industrie, Dienstleistungen | `118` | Unternehmen |
| `019` | Land- und Forstwirtschaft | `109` | Landwirtschaft |
| `020` | Öffentliche Ordnung und Sicherheit | `111` | Sicherheit |
| `021` | Politik | `107` | Politische Aktivitäten |
| `022` | Preise | `115` | Wirtschaft |
| `023` | Statistische Grundlagen | `125` | Öffentliche Statistik |
| `024` | Tourismus | `115` | Wirtschaft |

### Dataspot geoCategory (eCH-166) to I14Y dataset theme

Dataspot geoCategory (eCH-166) → I14Y dataset-theme code.

_Source: `_GEOCATEGORY_TO_THEME`._

| Dataspot code | Dataspot label | I14Y code | I14Y label |
| --- | --- | --- | --- |
| `imageryBaseMapsEarthCover` | Basiskarten, Bodenbedeckung, Bilddaten | `122` | Geoinformationen |
| `location` | Ortsangaben, Referenzsysteme | `122` | Geoinformationen |
| `elevation` | Höhen | `122` | Geoinformationen |
| `boundaries` | Politische und administrative Grenzen | `122` | Geoinformationen |
| `planningCadastre` | Raumplanung, Grundstückskataster | `102` | Bauen |
| `geoscientificInformation` | Geologie, Boden, naturbedingte Risiken | `113` | Umwelt |
| `biota` | Wald, Flora, Fauna | `121` | Tiere |
| `inlandWaters` | Gewässer | `113` | Umwelt |
| `climatologyMeteorologyAtmosphere` | Atmosphäre, Luft, Klima | `113` | Umwelt |
| `environment` | Umwelt-, Naturschutz | `113` | Umwelt |
| `society` | Bevölkerung, Gesellschaft, Kultur | `106` | Gesellschaft |
| `health` | Gesundheit | `114` | Gesundheit |
| `structure` | Gebäude, Anlagen | `120` | Gebäude und Grundstücke |
| `transportation` | Verkehr | `116` | Mobilität |
| `utilitiesCommunication` | Ver-, Entsorgung, Kommunikation | `110` | Infrastruktur |
| `intelligenceMilitary` | Militär, Sicherheit | `111` | Sicherheit |
| `farming` | Landwirtschaft | `109` | Landwirtschaft |
| `economy` | Wirtschaftliche Aktivitäten | `115` | Wirtschaft |

### Dataspot personal_data to I14Y confidentialityPerson

Dataspot personal_data value → I14Y confidentialityPerson code. Ordered most-protective first; when a dataset carries multiple values the strongest classification wins.

_Source: `_PERSONAL_DATA_PRIORITY`._

| Priority | Dataspot value | I14Y code |
| --- | --- | --- |
| 1 | `particularly_protected` | `protect_person` |
| 2 | `natural_person` | `person` |
| 3 | `legal_person` | `person` |
| 4 | `none` | `no_person` |
