"""Instance hooks (``hooks.py``): operator code run after the transform."""

from pathlib import Path

import pytest

from metadataswiss_connector.dcat.lookups import Lookups
from metadataswiss_connector.dcat.transforms import RecordRejected
from metadataswiss_connector.sources import dataspot as dataspot_package
from metadataswiss_connector.sources.dataspot import hooks, transform
from metadataswiss_connector.sources.dataspot.profile import ProfileError, load_profile

HOOK_DIR = Path(__file__).parent / "fixtures" / "hooks"
PUBLISHER = "test-publisher"


@pytest.fixture
def hook_profile(tmp_path, use_profile):
    """Activate a profile whose hooks section is ``body``."""

    def _use(body: str):
        path = tmp_path / "profile.toml"
        path.write_text(
            "[dataspot.hooks]\n"
            f"paths = [{str(HOOK_DIR)!r}]\n" + body,
            encoding="utf-8",
        )
        hooks._load.cache_clear()
        return use_profile(path)

    yield _use
    hooks._load.cache_clear()


def _dataset_transform():
    return hooks.with_hook("dataset", transform.transform_to_dataset)


def _run_dataset(load_fixture, name="dataset_full.json"):
    fx = load_fixture(name)
    return _dataset_transform()(
        fx["record"], fx["children"], lookups=fx["lookups"], publisher=PUBLISHER
    )


def _model(result):
    return result[0] if isinstance(result, tuple) else result


class TestWithoutHook:
    def test_result_passes_through_untouched(self, load_fixture):
        fx = load_fixture("dataset_full.json")
        plain = transform.transform_to_dataset(
            fx["record"], fx["children"], lookups=fx["lookups"], publisher=PUBLISHER
        )
        wrapped = _run_dataset(load_fixture)
        assert _model(wrapped).model_dump() == _model(plain).model_dump()

    def test_registry_uses_the_wrapped_transforms(self):
        specs = dataspot_package.dataspot_catalog_source.resources
        assert specs["data_products"].transform.__wrapped__ is transform.transform_to_dataset
        assert (
            specs["data_services"].transform.__wrapped__
            is transform.transform_to_dataservice
        )
        assert specs["code_lists"].transform.__wrapped__ is transform.transform_to_concept


class TestHookChangesRecords:
    def test_change_in_place(self, load_fixture, hook_profile):
        hook_profile('dataset = "canton_hooks:set_version"')
        assert _model(_run_dataset(load_fixture)).version == "from-hook"

    def test_return_a_copy(self, load_fixture, hook_profile):
        hook_profile('dataset = "canton_hooks:copy_with_title"')
        title = _model(_run_dataset(load_fixture)).title.de
        assert title.startswith("[dataset] ")

    def test_extras_are_kept(self, load_fixture, hook_profile):
        hook_profile('dataset = "canton_hooks:set_version"')
        fx = load_fixture("dataset_with_structure.json")
        plain = transform.transform_to_dataset(
            fx["record"], fx["children"], lookups=fx["lookups"], publisher=PUBLISHER
        )
        assert isinstance(plain, tuple)
        wrapped = _run_dataset(load_fixture, "dataset_with_structure.json")
        assert isinstance(wrapped, tuple)
        assert wrapped[1] == plain[1]

    def test_property_reads_custom_properties(self, load_fixture, hook_profile):
        hook_profile('dataset = "canton_hooks:set_version"')
        fx = load_fixture("dataset_full.json")
        record = {**fx["record"], "custom_properties__release_nummer": "2024.1"}
        result = _dataset_transform()(
            record, fx["children"], lookups=fx["lookups"], publisher=PUBLISHER
        )
        assert _model(result).version == "2024.1"

    def test_read_uses_the_field_mapping(self, load_fixture, hook_profile):
        hook_profile('dataset = "canton_hooks:read_target"')
        fx = load_fixture("dataset_full.json")
        expected = transform.transform_to_dataset(
            fx["record"], fx["children"], lookups=fx["lookups"], publisher=PUBLISHER
        )
        issued = _model(expected).issued
        assert _model(_run_dataset(load_fixture)).version == (
            issued.date().isoformat() if issued else "none"
        )

    def test_none_leaves_the_record_out(self, load_fixture, hook_profile):
        hook_profile('dataset = "canton_hooks:drop_internal"')
        fx = load_fixture("dataset_full.json")
        record = {**fx["record"], "custom_properties__stufe": "intern"}
        result = _dataset_transform()(
            record, fx["children"], lookups=fx["lookups"], publisher=PUBLISHER
        )
        assert result is None
        assert _run_dataset(load_fixture) is not None

    def test_hook_by_file_path(self, load_fixture, hook_profile):
        hook_profile('dataset = "file_hook.py:mark"')
        assert _model(_run_dataset(load_fixture)).version == "from-file"

    def test_other_kinds(self, load_fixture, hook_profile):
        hook_profile(
            'data_service = "canton_hooks:copy_with_title"\n'
            'concept = "canton_hooks:drop_internal"\n'
        )
        fx = load_fixture("dataservice_full.json")
        svc = hooks.with_hook("data_service", transform.transform_to_dataservice)(
            fx["record"], fx["children"], lookups=fx["lookups"], publisher=PUBLISHER
        )
        assert svc.title.de.startswith("[data_service] ")
        fx = load_fixture("concept_codelist.json")
        concept = hooks.with_hook("concept", transform.transform_to_concept)(
            fx["record"], fx["children"], lookups=Lookups(), publisher=PUBLISHER
        )
        assert isinstance(concept, tuple)


class TestHookFailures:
    @pytest.mark.parametrize(
        "spec, message",
        [
            ("canton_hooks:explode", "RuntimeError: kaputt"),
            ("canton_hooks:wrong_type", "returned dict; expected DcatDatasetInputModel"),
        ],
    )
    def test_failure_rejects_only_the_record(self, load_fixture, hook_profile, spec, message):
        hook_profile(f'dataset = "{spec}"')
        with pytest.raises(RecordRejected) as excinfo:
            _run_dataset(load_fixture)
        assert excinfo.value.stage == "hook"
        assert message in excinfo.value.field_errors[0]["message"]

    def test_invalid_result_is_validated_again(self, load_fixture, hook_profile):
        hook_profile('dataset = "canton_hooks:break_model"')
        with pytest.raises(RecordRejected) as excinfo:
            _run_dataset(load_fixture)
        assert excinfo.value.stage == "hook"
        assert excinfo.value.field_errors[0]["field"].startswith("title")


class TestLoading:
    @pytest.mark.parametrize(
        "spec, message",
        [
            ("no_such_module:fn", "ModuleNotFoundError"),
            ("canton_hooks:missing", "has no function 'missing'"),
            ("canton_hooks:not_callable", "is not callable"),
            ("missing_file.py:fn", "file not found"),
        ],
    )
    def test_broken_hook_is_a_profile_error(self, hook_profile, spec, message):
        hook_profile(f'dataset = "{spec}"')
        with pytest.raises(ProfileError) as excinfo:
            hooks.check_configured()
        assert "dataspot.hooks.dataset" in str(excinfo.value)
        assert message in str(excinfo.value)

    def test_spec_syntax_is_checked_when_the_profile_loads(self, tmp_path):
        path = tmp_path / "profile.toml"
        path.write_text('[dataspot.hooks]\ndataset = "canton_hooks"\n', encoding="utf-8")
        with pytest.raises(ProfileError, match="dataspot.hooks.dataset"):
            load_profile(path)

    def test_no_hooks_by_default(self):
        hooks.check_configured()
        assert all(hooks.get_hook(kind) is None for kind in hooks.KINDS)


def test_example_hook_for_operators_loads(hook_profile, load_fixture):
    """deploy/operator/hooks/example.py is valid and keeps records it does not touch."""
    example_dir = Path(__file__).parent.parent / "deploy" / "operator" / "hooks"
    hook_profile(
        f'dataset = "{(example_dir / "example.py").as_posix()}:adjust_dataset"\n'
    )
    hooks.check_configured()
    assert _run_dataset(load_fixture) is not None
