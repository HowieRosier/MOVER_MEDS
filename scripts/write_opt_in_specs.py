"""Write the opt-in specs of MOVER-MEDS from the default spec, `event_configs.yaml`.

MEDS-Extract 0.9 reads one MESSY file per spec and has no include, inheritance or spec-level switch, so an
opt-in spec is a copy of the default spec with a few changes, followed by the blocks of the tables it adds.
This script writes every such copy, so that none is maintained by hand. Each opt-in part (`PARTS`) adds
blocks and changes the copy:

- `billing`: `patient_coding` and `patient_history`, at each subject's last event. The pre-stage runs with
  `with_billing: true`, and the post-stage `mover_time_at_last_event` runs first after the canonical stages:
  it moves the events of the two tables, extracted without a time, to their subject's last event.
- `flowsheets`: the EPIC flowsheet measurements. The pre-stage `mover_flowsheets` runs after
  `mover_side_tables`, and the download source also fetches `Epic_flowsheets_cleaned.tar.gz`.

A spec (`SPECS`) is the default spec plus one or more parts: `MOVER_with_billing`, `MOVER_with_flowsheets`
and `MOVER_full` (both). A part's blocks are kept in its own spec file, below the line `Part.marker`; the
script copies them from there into every spec with that part, and keeps them as they are in their own file.
Run it after every change of `event_configs.yaml` or of the blocks of a part (`tests/test_opt_in_specs.py`
fails while a spec is out of date):

    uv run python scripts/write_opt_in_specs.py
"""

from __future__ import annotations

import sys
from dataclasses import dataclass
from pathlib import Path

PACKAGE_DIR = Path(__file__).resolve().parents[1] / "src" / "MOVER_MEDS"
BASE_SPEC = PACKAGE_DIR / "event_configs.yaml"

#: The download URL of the default spec's archive and the lines that end its entry in `sources:`.
_EMR_SOURCE_END = "          archive_subdir: EPIC_EMR/EMR\n          cleanup_archive: true\n"

#: The SHA-256 of the tested `Epic_flowsheets_cleaned.tar.gz` (MOVER publishes its MD5).
FLOWSHEETS_SHA256 = "0fb69399f81ce7e45ef244485fee3f596e1151c3a40541676543700db16d1e68"
FLOWSHEETS_MD5 = "c4f86c9618d07636ba69f1c27f25025a"

_LAST_EVENT_STAGE = """\
    # 0. `mover_time_at_last_event` (opt-in part `billing`) moves the untimed events of patient_coding
    #    and patient_history to their subject's last event (MOVER_MEDS.last_event).
    - mover_time_at_last_event
"""

_FLOWSHEETS_SOURCE = f"""\
        # The flowsheet measurements, `Epic_flowsheets_cleaned.tar.gz` (10.7 GB), from the same server.
        # The SHA-256 is that of the tested archive (MOVER publishes its MD5, {FLOWSHEETS_MD5}).
        # It stays packed: the `mover_flowsheets` pre-stage streams it where the download puts it, at the
        # top of the download folder, which is the ETL's input. A later run that finds it there with this
        # SHA-256 downloads nothing (but hashes it again).
        - url: ${{oc.env:MOVER_DOWNLOAD_URL,https://mover-download.ics.uci.edu}}/Epic_flowsheets_cleaned.tar.gz
          sha256: {FLOWSHEETS_SHA256}
"""


@dataclass(frozen=True)
class Part:
    """An opt-in part: blocks of tables the default spec leaves out, and the changes they need."""

    name: str
    #: The spec file that keeps the part's blocks, below `marker`.
    home: str
    #: What the part adds, for the header of a spec: a phrase that follows "the default spec, `MOVER`, plus".
    adds: str
    #: The header's paragraph on the part.
    about: str

    @property
    def marker(self) -> str:
        return f"# ==== Opt-in part `{self.name}`: its blocks, kept in {self.home} ====\n"


PARTS = {
    "billing": Part(
        name="billing",
        home="event_configs_with_billing.yaml",
        adds=(
            "two tables of the EPIC EMR release that it leaves out, `patient_coding` (billing codes) and "
            "`patient_history` (the diagnoses in the patient's record)"
        ),
        about=(
            "Neither table has a time or names a stay: a code describes the patient's whole record. Its "
            "events are extracted without a time, and the post-stage `mover_time_at_last_event` then moves "
            "them to the subject's last event of any other kind in the built cohort, so that no event of the "
            "subject lies after them, never leaving them static. A prediction made before then never sees "
            "them, and one made then sees all of them: they are meant for phenotypes, cohorts and labels, "
            'not for features at earlier times (README, "Billing codes and diagnosis history (opt-in)").'
        ),
    ),
    "flowsheets": Part(
        name="flowsheets",
        home="event_configs_with_flowsheets.yaml",
        adds=(
            "MOVER's EPIC flowsheet measurements (vital signs, anaesthesia-machine data, intake and output, "
            "...)"
        ),
        about=(
            "The measurements come in their own archive, `Epic_flowsheets_cleaned.tar.gz`, which the "
            "download source fetches too, and which the pre-stage `mover_flowsheets` streams into compact "
            "parquet shards. Without the download, it finds the archive next to the EMR folder (or in one of "
            'the three folders above it), or wherever `MOVER_FLOWSHEETS` says (README, "Flowsheet '
            'measurements (opt-in)").'
        ),
    ),
}


@dataclass(frozen=True)
class OptInSpec:
    """An opt-in spec: the default spec plus `parts`, in the file `file`."""

    name: str
    file: str
    parts: tuple[str, ...]


SPECS = (
    OptInSpec("MOVER_with_billing", "event_configs_with_billing.yaml", ("billing",)),
    OptInSpec("MOVER_with_flowsheets", "event_configs_with_flowsheets.yaml", ("flowsheets",)),
    OptInSpec("MOVER_full", "event_configs_full.yaml", ("billing", "flowsheets")),
)


def _replace_once(text: str, old: str, new: str) -> str:
    if text.count(old) != 1:
        raise ValueError(f"{BASE_SPEC.name} must contain {old!r} exactly once, found {text.count(old)}")
    return text.replace(old, new)


def _wrap(text: str, width: int = 108) -> list[str]:
    """`text` as comment lines of at most `width` characters after the `# `."""
    lines, line = [], ""
    for word in text.split():
        if line and len(line) + 1 + len(word) > width:
            lines.append(line)
            line = word
        else:
            line = f"{line} {word}" if line else word
    return [*lines, line] if line else lines


def copy_of_base(base: str, name: str, parts: tuple[str, ...]) -> str:
    """The default spec `base` with the changes of `parts`, under the dataset name `name`.

    Examples:
        >>> base = (
        ...     "sources:\\n  dataset:\\n    - urls:\\n        - url: x/EPIC_EMR.tar.gz\\n"
        ...     + _EMR_SOURCE_END +
        ...     "etl:\\n  dataset_name: MOVER\\n  pre_stages:\\n    - mover_side_tables\\n"
        ...     "  post_stages:\\n    - sumeds_enrich\\nlabs: {}\\n"
        ... )
        >>> print(copy_of_base(base, "MOVER_with_billing", ("billing",)), end="")
        sources:
          dataset:
            - urls:
                - url: x/EPIC_EMR.tar.gz
                  archive_subdir: EPIC_EMR/EMR
                  cleanup_archive: true
        etl:
          dataset_name: MOVER_with_billing
          pre_stages:
            - mover_side_tables:
                with_billing: true
          post_stages:
            # 0. `mover_time_at_last_event` (opt-in part `billing`) moves the untimed events of patient_coding
            #    and patient_history to their subject's last event (MOVER_MEDS.last_event).
            - mover_time_at_last_event
            - sumeds_enrich
        labs: {}
        >>> print(copy_of_base(base, "MOVER_with_flowsheets", ("flowsheets",)).split("etl:")[1], end="")
        <BLANKLINE>
          dataset_name: MOVER_with_flowsheets
          pre_stages:
            - mover_side_tables
            - mover_flowsheets
          post_stages:
            - sumeds_enrich
        labs: {}
        >>> "/Epic_flowsheets_cleaned.tar.gz" in copy_of_base(base, "MOVER_full", ("billing", "flowsheets"))
        True
    """
    copy = _replace_once(base, "\n  dataset_name: MOVER\n", f"\n  dataset_name: {name}\n")
    side_tables = (
        "    - mover_side_tables:\n        with_billing: true\n"
        if "billing" in parts
        else ("    - mover_side_tables\n")
    )
    flowsheets = "    - mover_flowsheets\n" if "flowsheets" in parts else ""
    copy = _replace_once(
        copy, "\n  pre_stages:\n    - mover_side_tables\n", f"\n  pre_stages:\n{side_tables}{flowsheets}"
    )
    if "billing" in parts:
        copy = _replace_once(copy, "\n  post_stages:\n", f"\n  post_stages:\n{_LAST_EVENT_STAGE}")
    if "flowsheets" in parts:
        copy = _replace_once(copy, _EMR_SOURCE_END, _EMR_SOURCE_END + _FLOWSHEETS_SOURCE)
    return copy


def header(spec: OptInSpec) -> str:
    """The comment that opens the spec file of `spec`."""
    parts = [PARTS[p] for p in spec.parts]
    lines = _wrap(
        f"The opt-in MESSY spec `{spec.name}`: the default spec, `MOVER`, plus "
        + ", and ".join(p.adds for p in parts)
        + '. Run it as the default one, under its own name: with the download (README, "Usage"),'
    )
    lines += [
        "",
        f"    meds-extract-run spec={spec.name} output_dir=$MEDS_OUTPUT_DIR",
        "",
        "or over the archives as you downloaded them, with EPIC_EMR.tar.gz unpacked:",
        "",
        f"    meds-extract-run spec={spec.name} do_download=false input_dir=$RAW/EPIC_EMR/EMR \\",
        "        output_dir=$MEDS_OUTPUT_DIR",
        "",
    ]
    for part in parts:
        lines += [*_wrap(part.about), ""]
    owned = [p for p in parts if p.home == spec.file]
    lines += _wrap(
        "Do not edit this file above the first line that starts with `# ==== Opt-in part`. That part is a "
        "copy of event_configs.yaml, written by scripts/write_opt_in_specs.py with the changes the opt-in "
        f"parts need: `etl.dataset_name` is `{spec.name}`"
        + (
            ", the pre-stage runs with `with_billing: true`, `etl.post_stages` starts with "
            "`mover_time_at_last_event`"
            if "billing" in spec.parts
            else ""
        )
        + (
            ", `etl.pre_stages` adds `mover_flowsheets`, and the download source also fetches "
            "Epic_flowsheets_cleaned.tar.gz"
            if "flowsheets" in spec.parts
            else ""
        )
        + ". Edit event_configs.yaml and run the script; tests/test_opt_in_specs.py checks every opt-in spec."
    )
    if owned:
        lines += _wrap(
            f"The blocks below the line `{owned[0].marker.strip()}` are kept here: edit them here, and run "
            "the script to copy them into the other specs that have them."
        )
    else:
        lines += _wrap(
            "The blocks of each part are copied from the spec file named in its line: edit them there, not "
            "here."
        )
    return "".join(f"# {line}".rstrip() + "\n" for line in lines) + "#\n"


def own_blocks(text: str, part: Part) -> str:
    """The blocks of `part` in `text`, the file that keeps them: everything after its marker line."""
    if text.count(part.marker) != 1:
        raise ValueError(f"{part.home} must contain the line {part.marker.strip()!r} exactly once")
    return text.split(part.marker, 1)[1]


def render(spec: OptInSpec, base: str, homes: dict[str, str]) -> str:
    """The spec file of `spec`: its header, the copy of `base`, and the blocks of its parts.

    Args:
        spec: The opt-in spec to write.
        base: The default spec, as text.
        homes: The text of each part's home file, by part name.

    Examples:
        >>> base = "etl:\\n  dataset_name: MOVER\\n  pre_stages:\\n    - mover_side_tables\\nlabs: {}\\n"
        >>> home = f"# old copy\\n{PARTS['flowsheets'].marker}\\nflowsheets: {{}}\\n"
        >>> base = base.replace("etl:", "sources:\\n" + _EMR_SOURCE_END + "etl:")
        >>> print(render(SPECS[1], base, {"flowsheets": home}).split("#\\n\\n", 1)[1], end="")
        ... # doctest: +ELLIPSIS
        sources:
                  archive_subdir: EPIC_EMR/EMR
                  cleanup_archive: true
        ...
                - url: ${oc.env:MOVER_DOWNLOAD_URL,https://mover-download.ics.uci.edu}/Epic_flowsheets_cleaned.tar.gz
                  sha256: 0fb69399f81ce7e45ef244485fee3f596e1151c3a40541676543700db16d1e68
        etl:
          dataset_name: MOVER_with_flowsheets
          pre_stages:
            - mover_side_tables
            - mover_flowsheets
        labs: {}
        <BLANKLINE>
        # ==== Opt-in part `flowsheets`: its blocks, kept in event_configs_with_flowsheets.yaml ====
        <BLANKLINE>
        flowsheets: {}
    """
    blocks = "".join(f"\n{PARTS[p].marker}{own_blocks(homes[p], PARTS[p]).rstrip()}\n" for p in spec.parts)
    return f"{header(spec)}\n{copy_of_base(base, spec.name, spec.parts)}{blocks}"


def render_all(package_dir: Path = PACKAGE_DIR) -> dict[Path, str]:
    """Every opt-in spec file, by path, as this script writes it from the files in `package_dir`."""
    base = (package_dir / BASE_SPEC.name).read_text()
    homes = {name: (package_dir / part.home).read_text() for name, part in PARTS.items()}
    return {package_dir / spec.file: render(spec, base, homes) for spec in SPECS}


def main() -> int:
    for fp, rendered in render_all().items():
        if fp.is_file() and fp.read_text() == rendered:
            print(f"{fp} is up to date")
        else:
            fp.write_text(rendered)
            print(f"Wrote {fp}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
