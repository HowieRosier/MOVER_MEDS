"""Offline checks of the packaged MESSY spec.

``MessyConfig.load`` resolves the registered ``MEDS_extract.pipelines`` entry point to the packaged spec
and compiles every event block. This proves the entry point is wired, the YAML ships as package data and
the spec parses.
"""

import re
from pathlib import Path

import yaml
from conftest import RAW_VERSION
from MEDS_extract.config import MessyConfig

from MOVER_MEDS import flowsheets as fs
from MOVER_MEDS.pre_MEDS import (
    COMPARED_AS_RECORDED,
    NAME_TABLES,
    OTHER_TABLES,
    STAGE_NAME,
    STAY_TABLE,
    SURGERY_TABLE,
    SURGERY_TABLES,
)

#: Raw table -> its patient column, as the pre-stage reads them.
MRN_COLUMNS = {STAY_TABLE: "MRN", **OTHER_TABLES}

SPEC = "MOVER"
CONFIG_FP = Path(__file__).parents[1] / "src" / "MOVER_MEDS" / "event_configs.yaml"
NOT_TABLES = {"etl", "sources", "_defaults"}
#: Described by suMEDS (the ICD-9-CM title), not by the spec: a description here would replace the title.
DESCRIBED_BY_SUMEDS = {"patient_visit/diagnosis_icd9"}


def _raw() -> dict:
    return yaml.safe_load(CONFIG_FP.read_text())


def test_registered_spec_loads():
    config = MessyConfig.load(SPEC)
    assert config.dataset_name == SPEC
    assert _raw()["sources"]["dataset_version"] == RAW_VERSION
    # The raw tables of the release the spec turns into events: the cohort table and exactly the ones
    # whose rows outside the cohort the pre-stage counts, and the flowsheet table the flowsheet pre-stage
    # writes.
    assert set(config.table_prefixes) == set(MRN_COLUMNS) | {fs.TABLE}


def test_the_download_source(monkeypatch):
    """One source: the EPIC EMR archive from MOVER's server, its EMR folder unpacked, and the flowsheet
    archive, kept packed, with Basic credentials."""
    from MEDS_extract.download import sources_from_spec
    from omegaconf import OmegaConf

    monkeypatch.delenv("MOVER_DOWNLOAD_URL", raising=False)
    monkeypatch.setenv("MOVER_AUTH", "dXNlcjpwYXNz")
    spec = OmegaConf.to_container(OmegaConf.create({"sources": _raw()["sources"]}), resolve=True)
    (source,) = sources_from_spec(spec)
    with source:
        (archive, flowsheets) = source.files
        assert archive.source_path == "https://mover-download.ics.uci.edu/EPIC_EMR.tar.gz"
        assert flowsheets.source_path == f"https://mover-download.ics.uci.edu/{fs.ARCHIVE_NAME}"
        assert (flowsheets.rel_path, flowsheets.unarchive) == (fs.ARCHIVE_NAME, None)
        assert flowsheets.sha256 == "0fb69399f81ce7e45ef244485fee3f596e1151c3a40541676543700db16d1e68"
        assert (archive.unarchive, archive.archive_subdir, archive.cleanup_archive) == (
            "tar.gz",
            "EPIC_EMR/EMR",
            True,
        )
        assert archive.sha256 == "1d86816cfc923da42041fcea94dbd364745849d6ea10663a08719aa9b344bf83"
        assert source._client.headers["Authorization"] == "Basic dXNlcjpwYXNz"


def test_the_pre_stage_and_its_side_tables_are_wired():
    raw = _raw()
    assert raw["etl"]["pre_stages"] == [STAGE_NAME, fs.STAGE_NAME]
    joined = {
        target
        for table, blocks in raw.items()
        if table not in NOT_TABLES
        for target in blocks.get("_table", {}).get("joins", {})
    }
    # Every side table the pre-stage writes is joined, and nothing else is.
    assert joined == {"subjects", SURGERY_TABLE, *NAME_TABLES}
    # Every table joins `subjects` on the patient column the pre-stage reads for it.
    for table, column in MRN_COLUMNS.items():
        join = raw[table]["_table"]["joins"]["subjects"]
        assert (join.get("left_on", join.get("key")), join.get("right_on", join.get("key"))) == (
            column,
            "MRN",
        )
    # The tables that join `surgeries` do so on the ids as they spell them, which is how the pre-stage keys
    # it, and take the surgery's LOG_ID from it, repaired, wherever they emit an `operation_id`.
    for table, column in SURGERY_TABLES.items():
        join = raw[table]["_table"]["joins"][SURGERY_TABLE]
        assert (join.get("left_on", join.get("key")), join.get("right_on", join.get("key"))) == (
            ["LOG_ID", column],
            ["LOG_ID", "MRN"],
        )
        ids = {block.get("operation_id") for name, block in raw[table].items() if not name.startswith("_")}
        assert ids <= {"$repaired_LOG_ID", None}
    assert not [
        table
        for table, blocks in raw.items()
        if table not in NOT_TABLES and table not in SURGERY_TABLES
        for name, block in blocks.items()
        if not name.startswith("_") and block.get("operation_id")
    ]


def _strings(node) -> list[str]:
    if isinstance(node, str):
        return [node]
    if isinstance(node, dict):
        return [s for value in node.values() for s in _strings(value)]
    if isinstance(node, list):
        return [s for value in node for s in _strings(value)]
    return []


def test_the_pre_stage_checks_every_raw_column_the_spec_compares_with_a_fixed_text():
    """A raw column compared with a fixed text must be free of blanks around its values: the pre-stage
    checks exactly those columns (`COMPARED_AS_RECORDED`). Helper columns (`$_name`) are already stripped."""
    compared = re.compile(r"""\$`?([A-Za-z][\w ]*?)`?(?:::str)?(?: \?\? "[^"]*"\))? *[!=]= *["']""")
    # The flowsheet table is the flowsheet pre-stage's output, whose values that stage has stripped.
    found = {
        table: columns
        for table, blocks in _raw().items()
        if table not in NOT_TABLES | {fs.TABLE}
        and (columns := {c for s in _strings(blocks) for c in compared.findall(s)})
    }
    assert found == {table: {column} for table, column in COMPARED_AS_RECORDED.items()}
    # The pattern sees a comparison in each spelling the spec could use.
    probe = """$A == "x" or ($B ?? "") != 'y' or $`C d`::str == "z" or $_helper == "x" or $E >= $F"""
    assert compared.findall(probe) == ["A", "B", "C d"]


def test_every_event_describes_its_codes():
    """Every event block carries a `_self` description, so every code family is described."""
    events = {
        f"{table}/{name}": block
        for table, blocks in _raw().items()
        if table not in NOT_TABLES
        for name, block in blocks.items()
        if not name.startswith("_")
    }
    undescribed = {
        name
        for name, block in events.items()
        if not block.get("_metadata", {}).get("_self", {}).get("description")
    }
    assert undescribed == DESCRIBED_BY_SUMEDS


def test_every_time_the_spec_parses_is_missing_after_the_release_date():
    """A time after the release date is treated as missing in every time column (README, "Times after the
    release date"): each column is parsed into a helper `_x`, which nothing reads but `$_x if $_x <= <the end
    of the release date>`, with the date the pre-stage counts against; and these are exactly the columns whose
    late values the pre-stage counts (`TIME_COLUMNS`), with the same layouts."""
    from MOVER_MEDS.pre_MEDS import RELEASE_END, TIME_COLUMNS

    literal = f"{RELEASE_END:%Y-%m-%d %H:%M:%S}"
    parse = re.compile(r"""^\$`?([^`$:]+?)`?::"(%[^"]+)"$""")
    parsed: dict[str, dict[str, str]] = {}
    for table, blocks in _raw().items():
        if table in NOT_TABLES:
            continue
        cols = blocks.get("_table", {}).get("cols", {})
        for name, block in blocks.items():
            if name != "_table":
                assert not any('::"%' in s for s in _strings(block)), f"{table}/{name} parses a raw time"
        for name, expr in cols.items():
            hit = parse.match(expr)
            if not hit:
                assert '::"%' not in expr, f"{table}.{name} parses a raw time inside a larger expression"
                continue
            column, layout = hit.groups()
            parsed.setdefault(table, {})[column] = layout
            used = re.compile(rf"\${re.escape(name)}\b")
            readers = [s for s in _strings(blocks) if used.search(s)]
            guard = f"${name} if ${name} <= {literal}"
            assert name.startswith("_") and readers == [guard], f"{table}.{name} is read by {readers}"
    stay_times = {c: TIME_COLUMNS[STAY_TABLE][c] for c in ("HOSP_ADMSN_TIME", "HOSP_DISCH_TIME")}
    assert parsed == {
        **TIME_COLUMNS,
        "patient_visit": stay_times,  # the stay of the row's surgery, joined from patient_information
        "patient_post_op_complications": stay_times,
    }


def test_no_event_time_is_a_bare_date_column():
    """A raw date without a time of day must not become an event time as it is (it would sit at 00:00).

    The raw columns that hold dates are the three order dates of `patient_medications` (always),
    `SURGERY_DATE` of `patient_information` (always) and the LDA instants (when recorded at exactly 00:00);
    the spec moves all of them to 23:59:59 of their day.
    """
    raw = _raw()
    meds = raw["patient_medications"]
    assert (
        meds["medication_start"]["time"] == "$order_start_t"
        and meds["medication_end"]["time"] == "$order_end_t"
    )
    assert meds["_table"]["cols"]["order_start_t"].startswith("set_time(") and meds["_table"]["cols"][
        "order_start_t"
    ].endswith(", 23:59:59)")
    assert meds["_table"]["cols"]["order_end_t"].startswith("set_time($_end_d, 23:59:59) if ")
    lda = raw["patient_lda"]
    assert lda["placement"]["time"] == "$placement_t" and lda["removal"]["time"] == "$removal_t"
    cols = lda["_table"]["cols"]
    assert "$_p_end" in cols["placement_t"] and "$_r_end" in cols["removal_t"]
    assert cols["_p_end"] == "set_time($p_t, 23:59:59)" and cols["_r_end"] == "set_time($r_t, 23:59:59)"
    info = raw["patient_information"]
    readers = {name for name, block in info.items() if "surgery_date_t" in str(block)}
    # Only through `surgery_t` and `anesthesia_t`, where it is the last fallback: at 23:59:59, or the
    # discharge if earlier.
    assert readers == {"_table"}
    cols = info["_table"]["cols"]
    assert [s for s in _strings(cols) if "$surgery_date_t" in s] == [cols["_surgery_date_end"]]
    assert cols["_surgery_date_end"] == "set_time($surgery_date_t, 23:59:59)"
    assert cols["_capped_at_discharge"] == "($stay_disch_t < $_surgery_date_end) ?? false"
    assert cols["_surgery_date_t"] == "$stay_disch_t if $_capped_at_discharge else $_surgery_date_end"
    assert cols["surgery_t"].endswith("?? $_surgery_date_t")
    assert cols["anesthesia_t"].endswith("?? $_surgery_date_t")
    assert sorted(s for s in _strings(cols) if "$_surgery_date_t" in s) == sorted(
        [cols["surgery_t"], cols["anesthesia_t"]]
    )
