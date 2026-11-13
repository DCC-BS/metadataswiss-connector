"""Reconciliation of a sync state file against what is published on I14Y.

``reconcile_records`` only needs ``list_all`` / ``get`` /
``decommission_and_delete`` from the resource client, so a small in-memory
fake stands in for I14Y — no network involved.
"""

import json
from datetime import datetime, timezone

import pytest

from i14y_client.client import RecordRef
from metadataswiss_connector.sync import SyncState, reconcile_records


def test_record_ref_reads_api_json_leniently():
    ref = RecordRef.from_api(
        {
            "id": "r1",
            "identifier": "legacy",
            "identifiers": ["s1"],
            "system": {"createdAt": "2026-03-04T05:06:07.123Z"},
            "somethingTheSpecDoesNotKnow": True,
        }
    )
    assert ref.id == "r1"
    assert ref.identifiers == ("s1", "legacy")
    assert ref.created_at == datetime(2026, 3, 4, 5, 6, 7, 123000, tzinfo=timezone.utc)

PUBLISHER = "CH_KT_BS"


def _remote(i14y_id: str, identifier: str, day: int = 1) -> RecordRef:
    return RecordRef(
        id=i14y_id,
        identifiers=(identifier,),
        created_at=datetime(2026, 1, day, tzinfo=timezone.utc),
    )


class FakeResource:
    def __init__(self, records, *, hidden=()):
        # ``hidden`` records exist (GET works) but are not in the listing.
        self._listed = list(records)
        self._ids = {r.id for r in [*records, *hidden]}
        self.deleted: list[str] = []
        self.list_calls: list[str | None] = []

    def list_refs(self, *, publisher_identifier=None):
        self.list_calls.append(publisher_identifier)
        return list(self._listed)

    def exists(self, id_):
        return str(id_) in self._ids

    def decommission_and_delete(self, id_):
        self.deleted.append(str(id_))


@pytest.fixture
def state_path(tmp_path):
    return tmp_path / "dataspot_things_ids.json"


def _write_state(path, entries: dict) -> None:
    path.write_text(json.dumps(entries))


def _entry(i14y_id, *, deleted=False):
    entry = {
        "id": i14y_id,
        "payload_hash": "abc",
        "created_at": "2026-01-01T00:00:00+00:00",
        "updated_at": "2026-01-01T00:00:00+00:00",
    }
    if deleted:
        entry["deleted_at"] = "2026-02-01T00:00:00+00:00"
    return entry


def _run(resource, state_path, source_ids, **kwargs):
    kwargs.setdefault("dry_run", False)
    return reconcile_records(
        resource,
        state_path=state_path,
        publisher_identifier=PUBLISHER,
        source_ids=set(source_ids),
        **kwargs,
    )


def test_lists_only_the_given_publisher(state_path):
    resource = FakeResource([])
    _run(resource, state_path, {"s1"})
    assert resource.list_calls == [PUBLISHER]


def test_adopts_record_published_from_another_state_file(state_path):
    resource = FakeResource([_remote("r1", "s1")])

    result = _run(resource, state_path, {"s1"})

    assert result.adopted == ["s1"]
    state = SyncState(state_path)
    assert state.get_i14y_id("s1") == "r1"
    # Unknown remote content: no hash, so the next sync re-publishes it.
    assert state.get_payload_hash("s1") is None


def test_revives_soft_deleted_entry_still_on_i14y(state_path):
    _write_state(state_path, {"s1": _entry("old", deleted=True)})
    resource = FakeResource([_remote("r1", "s1")])

    result = _run(resource, state_path, set())

    assert result.adopted == ["s1"]
    assert SyncState(state_path).get_i14y_id("s1") == "r1"


def test_matching_entry_is_confirmed_and_keeps_its_hash(state_path):
    _write_state(state_path, {"s1": _entry("r1")})
    resource = FakeResource([_remote("r1", "s1")])

    result = _run(resource, state_path, {"s1"})

    assert result.confirmed == ["s1"]
    assert result.state_changes == 0
    assert SyncState(state_path).get_payload_hash("s1") == "abc"
    assert not list(state_path.parent.glob("*.bak-*"))


def test_entry_gone_on_i14y_is_soft_deleted(state_path):
    _write_state(state_path, {"s1": _entry("gone")})
    resource = FakeResource([])

    result = _run(resource, state_path, {"s1"})

    assert result.missing_remote == ["s1"]
    assert SyncState(state_path).contains("s1") is False


def test_entry_absent_from_listing_but_reachable_is_kept(state_path):
    _write_state(state_path, {"s1": _entry("r1")})
    resource = FakeResource([], hidden=[_remote("r1", "s1")])

    result = _run(resource, state_path, {"s1"})

    assert result.confirmed == ["s1"]
    assert result.missing_remote == []
    assert SyncState(state_path).get_i14y_id("s1") == "r1"


def test_duplicates_keep_the_oldest_and_are_only_reported(state_path):
    # State points at the newer copy; the older one is the original.
    _write_state(state_path, {"s1": _entry("new")})
    resource = FakeResource([_remote("new", "s1", day=9), _remote("orig", "s1", day=2)])

    result = _run(resource, state_path, {"s1"})

    assert result.relinked == ["s1"]
    assert result.duplicates == {"s1": ["new"]}
    assert resource.deleted == []
    assert SyncState(state_path).get_i14y_id("s1") == "orig"


def test_delete_duplicates_removes_only_the_surplus(state_path):
    _write_state(state_path, {"s1": _entry("new")})
    resource = FakeResource([_remote("new", "s1", day=9), _remote("orig", "s1", day=2)])

    result = _run(resource, state_path, {"s1"}, delete_duplicates=True)

    assert resource.deleted == ["new"]
    assert result.duplicates_deleted == ["new"]


def test_foreign_records_of_the_publisher_are_left_alone(state_path):
    resource = FakeResource([_remote("r1", "s1"), _remote("x1", "someone-else")])

    result = _run(resource, state_path, {"s1"}, delete_duplicates=True)

    assert result.unmanaged == ["x1"]
    assert resource.deleted == []
    assert SyncState(state_path).known_source_ids() == {"s1"}


def test_dry_run_writes_and_deletes_nothing(state_path):
    _write_state(state_path, {"s1": _entry("new"), "s2": _entry("gone")})
    before = state_path.read_text()
    resource = FakeResource([_remote("new", "s1", day=9), _remote("orig", "s1", day=2)])

    result = _run(resource, state_path, {"s1"}, dry_run=True, delete_duplicates=True)

    assert result.relinked == ["s1"]
    assert result.missing_remote == ["s2"]
    assert state_path.read_text() == before
    assert resource.deleted == []


def test_state_is_backed_up_before_it_is_rewritten(state_path):
    _write_state(state_path, {"s1": _entry("gone")})
    before = state_path.read_text()

    _run(FakeResource([]), state_path, {"s1"})

    backups = list(state_path.parent.glob("*.bak-*"))
    assert len(backups) == 1
    assert backups[0].read_text() == before
