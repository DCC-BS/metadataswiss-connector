"""Dagster jobs to re-align a source's state files with I14Y.

The state files map source ids to I14Y UUIDs. When the same source was
published from somewhere else (another machine, another state file) they
no longer describe what is on I14Y, and the next sync creates duplicates
or tries to update records that are gone. ``<source>_reconcile_state``
rebuilds the mapping from the I14Y API.

A job rather than an asset for the same reason as purge: it is a manual
repair step and must never run from a schedule or backfill. The default
config is a dry run that only reads. Deleting duplicate I14Y records is a
separate opt-in and needs ``confirm: DELETE``.
"""

from dagster import (
    Config,
    Failure,
    JobDefinition,
    OpExecutionContext,
    job,
    op,
)

from metadataswiss_connector.dagster_defs.assets import DUCKDB_WRITER_POOL
from metadataswiss_connector.dagster_defs.purge_jobs import CONFIRM_TOKEN
from metadataswiss_connector.pipeline import reconcile_resource
from metadataswiss_connector.registry import CatalogSource

_SAMPLE = 20


class ReconcileConfig(Config):
    dry_run: bool = True
    delete_duplicates: bool = False
    confirm: str = ""


def build_reconcile_job(source: CatalogSource) -> JobDefinition:
    """Build a one-op job that reconciles every resource's state with I14Y."""

    op_name = f"{source.name}_reconcile_state_op"
    job_name = f"{source.name}_reconcile_state"

    # Reads the transformed records from DuckDB, so it shares the single-slot
    # pool with the assets (see DUCKDB_WRITER_POOL).
    @op(name=op_name, pool=DUCKDB_WRITER_POOL)
    def _reconcile_op(context: OpExecutionContext, config: ReconcileConfig) -> None:
        deleting = config.delete_duplicates and not config.dry_run
        if deleting and config.confirm != CONFIRM_TOKEN:
            raise Failure(
                description=(
                    f"Refusing to delete duplicates of {source.name!r}: set "
                    f"config.confirm to {CONFIRM_TOKEN!r} or leave "
                    "delete_duplicates off."
                ),
            )

        prefix = "DRY RUN " if config.dry_run else ""
        per_resource: dict[str, str] = {}
        details: dict[str, dict] = {}
        failed = 0
        for resource_name in source.resources:
            result = reconcile_resource(
                source,
                resource_name,
                dry_run=config.dry_run,
                delete_duplicates=config.delete_duplicates,
                log=context.log,
            )
            failed += len(result.failed)
            per_resource[resource_name] = result.summary()
            details[resource_name] = {
                "adopted": result.adopted[:_SAMPLE],
                "relinked": result.relinked[:_SAMPLE],
                "missing_remote": result.missing_remote[:_SAMPLE],
                "duplicates": dict(list(result.duplicates.items())[:_SAMPLE]),
                "unmanaged": result.unmanaged[:_SAMPLE],
                "failed": [str(f) for f in result.failed[:_SAMPLE]],
            }
            context.log.info(
                "%s%s.%s: %s", prefix, source.name, resource_name, result.summary(),
            )

        context.add_output_metadata(
            {
                "dry_run": config.dry_run,
                "delete_duplicates": config.delete_duplicates,
                "failed": failed,
                "per_resource": per_resource,
                "sample": details,
            },
        )

    @job(
        name=job_name,
        description=(
            f"Rebuild the {source.name!r} state files from what is published "
            "on I14Y (dry run by default)."
        ),
    )
    def _reconcile_job() -> None:
        _reconcile_op()

    return _reconcile_job
