"""The other specs are what `scripts/write_opt_in_specs.py` writes from the default spec.

`MOVER_with_billing` is a copy of `event_configs.yaml` with the changes the billing tables need, followed by
their blocks, which its file keeps. `MOVER_EMR_only` is a copy without the flowsheet measurements. The
end-to-end runs are in `test_with_billing.py`, `e2e_synthetic_test.py`, `test_measurements.py` and
`test_download.py`.
"""

import doctest
import importlib.util
import sys
from importlib.metadata import entry_points
from pathlib import Path

import yaml
from MEDS_extract.config import MessyConfig

from MOVER_MEDS import flowsheets as fs
from MOVER_MEDS.last_event import STAGE_NAME as LAST_EVENT_STAGE
from MOVER_MEDS.pre_MEDS import BILLING_TABLES
from MOVER_MEDS.pre_MEDS import STAGE_NAME as SIDE_TABLES_STAGE

ROOT = Path(__file__).parents[1]
PACKAGE_DIR = ROOT / "src" / "MOVER_MEDS"


def _writer():
    fp = ROOT / "scripts" / "write_opt_in_specs.py"
    spec = importlib.util.spec_from_file_location("write_opt_in_specs", fp)
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module  # its dataclasses look their module up there
    spec.loader.exec_module(module)
    return module


def _raw(name: str) -> dict:
    return yaml.safe_load((PACKAGE_DIR / name).read_text())


def test_the_writer_examples():
    result = doctest.testmod(_writer())
    assert result.attempted > 0 and result.failed == 0


def test_every_written_spec_is_up_to_date():
    """Run `uv run python scripts/write_opt_in_specs.py` after changing event_configs.yaml."""
    for fp, rendered in _writer().render_all().items():
        assert fp.is_file(), fp.name
        assert fp.read_text() == rendered, fp.name


def test_exactly_these_specs_are_registered():
    registered = {e.name: e.value for e in entry_points(group="MEDS_extract.pipelines")}
    expected = {"MOVER": "MOVER_MEDS:event_configs.yaml"}
    expected |= {spec.name: f"MOVER_MEDS:{spec.file}" for spec in _writer().SPECS}
    assert registered == expected
    for name, value in expected.items():
        assert MessyConfig.load(name).dataset_name == name
        assert _raw(value.split(":")[1])["etl"]["dataset_name"] == name
    assert sorted(fp.name for fp in PACKAGE_DIR.glob("event_configs*.yaml")) == sorted(
        v.split(":")[1] for v in expected.values()
    )


def test_the_emr_only_spec_is_the_default_spec_without_the_flowsheets():
    default, emr_only = _raw("event_configs.yaml"), _raw("event_configs_EMR_only.yaml")
    assert default.pop("flowsheets")
    assert default["etl"].pop("pre_stages") == [SIDE_TABLES_STAGE, fs.STAGE_NAME]
    assert emr_only["etl"].pop("pre_stages") == [SIDE_TABLES_STAGE]
    assert default["etl"].pop("dataset_name") == "MOVER"
    assert emr_only["etl"].pop("dataset_name") == "MOVER_EMR_only"
    (emr, flowsheets) = default["sources"]["dataset"][0].pop("urls")
    assert flowsheets["url"].endswith(f"/{fs.ARCHIVE_NAME}")
    assert emr_only["sources"]["dataset"][0].pop("urls") == [emr]
    assert emr_only == default
    assert set(MessyConfig.load("MOVER").table_prefixes) == set(
        MessyConfig.load("MOVER_EMR_only").table_prefixes
    ) | {"flowsheets"}


def test_the_billing_spec_is_the_default_spec_with_the_billing_tables():
    default, billing = _raw("event_configs.yaml"), _raw("event_configs_with_billing.yaml")
    assert set(billing) == set(default) | set(BILLING_TABLES)
    assert {t: billing[t] for t in default if t != "etl"} == {t: b for t, b in default.items() if t != "etl"}
    assert billing["etl"] == {
        **default["etl"],
        "dataset_name": "MOVER_with_billing",
        "pre_stages": [{SIDE_TABLES_STAGE: {"with_billing": True}}, fs.STAGE_NAME],
        "post_stages": [LAST_EVENT_STAGE, *default["etl"]["post_stages"]],
    }
