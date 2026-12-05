"""The opt-in specs are what `scripts/write_opt_in_specs.py` writes from the default spec.

`MOVER_with_billing`, `MOVER_with_flowsheets` and `MOVER_full` are copies of `event_configs.yaml` with the
changes of their opt-in parts, followed by the parts' blocks. Each part's blocks are kept in its own spec
file; `MOVER_full` has both parts and is written entirely by the script. The end-to-end runs are in
`test_with_billing.py`, `test_with_flowsheets.py` and `test_download.py`.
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


def test_every_opt_in_spec_is_up_to_date():
    """Run `uv run python scripts/write_opt_in_specs.py` after changing event_configs.yaml or a part."""
    for fp, rendered in _writer().render_all().items():
        assert fp.is_file(), fp.name
        assert fp.read_text() == rendered, fp.name


def test_every_opt_in_spec_is_registered_under_its_name():
    registered = {e.name: e.value for e in entry_points(group="MEDS_extract.pipelines")}
    for spec in _writer().SPECS:
        assert registered[spec.name] == f"MOVER_MEDS:{spec.file}"
        assert MessyConfig.load(spec.name).dataset_name == spec.name
        assert _raw(spec.file)["etl"]["dataset_name"] == spec.name


def test_the_full_spec_is_the_default_spec_with_both_parts():
    default = _raw("event_configs.yaml")
    billing = _raw("event_configs_with_billing.yaml")
    flowsheets = _raw("event_configs_with_flowsheets.yaml")
    full = _raw("event_configs_full.yaml")
    added = set(BILLING_TABLES) | {"flowsheets"}
    assert set(full) == set(default) | added
    # The blocks of both parts, as their own spec files keep them; every other table as the default spec's.
    assert {t: full[t] for t in BILLING_TABLES} == {t: billing[t] for t in BILLING_TABLES}
    assert full["flowsheets"] == flowsheets["flowsheets"]
    assert {t: full[t] for t in default if t not in ("etl", "sources")} == {
        t: body for t, body in default.items() if t not in ("etl", "sources")
    }
    # The download of the flowsheet spec, and the stages of both parts.
    assert full["sources"] == flowsheets["sources"]
    assert full["etl"].pop("pre_stages") == [{SIDE_TABLES_STAGE: {"with_billing": True}}, fs.STAGE_NAME]
    assert full["etl"].pop("dataset_name") == "MOVER_full"
    assert full["etl"].pop("post_stages") == [LAST_EVENT_STAGE, *default["etl"]["post_stages"]]
    assert full["etl"] == {
        k: v for k, v in default["etl"].items() if k not in ("pre_stages", "post_stages", "dataset_name")
    }
    assert (
        set(MessyConfig.load("MOVER_full").table_prefixes)
        == set(MessyConfig.load("MOVER").table_prefixes) | added
    )


def test_the_flowsheet_archive_is_pinned_where_the_flowsheets_are():
    writer = _writer()
    for spec in writer.SPECS:
        urls = _raw(spec.file)["sources"]["dataset"][0]["urls"]
        archives = {u["url"].rsplit("/", 1)[1]: u for u in urls}
        if "flowsheets" in spec.parts:
            assert set(archives) == {"EPIC_EMR.tar.gz", fs.ARCHIVE_NAME}, spec.name
            assert archives[fs.ARCHIVE_NAME] == {
                "url": archives[fs.ARCHIVE_NAME]["url"],
                "sha256": writer.FLOWSHEETS_SHA256,
            }
        else:
            assert set(archives) == {"EPIC_EMR.tar.gz"}, spec.name
