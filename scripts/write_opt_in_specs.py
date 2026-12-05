"""Write the other specs of MOVER-MEDS from the default spec, `event_configs.yaml`.

MEDS-Extract 0.9 reads one MESSY file per spec and has no include, inheritance or spec-level switch, so each
other spec is a copy of the default spec, `MOVER` (the EMR tables and the flowsheet measurements), with a
few changes. This script writes every such copy, so that none is maintained by hand (`SPECS`):

- `MOVER_with_billing` adds `patient_coding` and `patient_history`. Its own blocks are kept in its file,
  below the line `BILLING_MARKER`; the script keeps them as they are. The pre-stage runs with
  `with_billing: true`, and the post-stage `mover_time_at_last_event` runs first after the canonical
  stages: it moves the events of the two tables, extracted without a time, to their subject's last event.
- `MOVER_EMR_only` leaves the flowsheet measurements out: the block after `FLOWSHEETS_MARKER`, the
  pre-stage `mover_flowsheets` and the flowsheet archive of the download source. It converts what the
  default spec converted up to version 0.4, for users without the 10.7 GB archive and for fast tests.

Run it after every change of `event_configs.yaml` or of the billing blocks (`tests/test_opt_in_specs.py`
fails while a spec is out of date):

    uv run python scripts/write_opt_in_specs.py
"""

from __future__ import annotations

import re
import sys
from dataclasses import dataclass
from pathlib import Path

PACKAGE_DIR = Path(__file__).resolve().parents[1] / "src" / "MOVER_MEDS"
BASE_SPEC = PACKAGE_DIR / "event_configs.yaml"

#: The line of the default spec after which its flowsheet blocks follow, to its end.
FLOWSHEETS_MARKER = (
    "# ==== Flowsheet measurements: `MOVER_EMR_only` is this spec without the lines below ====\n"
)
#: The line of `event_configs_with_billing.yaml` after which its own blocks follow, to its end.
BILLING_MARKER = "# ==== MOVER_with_billing: its own blocks, kept in this file ====\n"

#: The flowsheet archive's entry in the download source, with the comment lines just above it.
_FLOWSHEETS_SOURCE = re.compile(
    r"(?:        #[^\n]*\n)*"
    r"        - url: [^\n]*/Epic_flowsheets_cleaned\.tar\.gz\n"
    r"          sha256: [0-9a-f]{64}\n"
)

_LAST_EVENT_STAGE = """\
    # 0. `mover_time_at_last_event` (MOVER_with_billing) moves the untimed events of patient_coding
    #    and patient_history to their subject's last event (MOVER_MEDS.last_event).
    - mover_time_at_last_event
"""


@dataclass(frozen=True)
class OtherSpec:
    """A spec written from the default spec."""

    name: str
    file: str
    #: The header's paragraphs on what the spec is.
    about: tuple[str, ...]
    #: Whether it adds the billing tables (its own blocks), or leaves the flowsheet measurements out.
    billing: bool = False
    emr_only: bool = False


SPECS = (
    OtherSpec(
        "MOVER_with_billing",
        "event_configs_with_billing.yaml",
        about=(
            "The opt-in MESSY spec `MOVER_with_billing`: the default spec, `MOVER`, plus two tables of "
            "the EPIC EMR release that it leaves out, `patient_coding` (billing codes) and "
            "`patient_history` (the diagnoses in the patient's record).",
            "Neither table has a time or names a stay: a code describes the patient's whole record. Its "
            "events are extracted without a time, and the post-stage `mover_time_at_last_event` then moves "
            "them to the subject's last event of any other kind in the built cohort, flowsheet measurements "
            "included, so that no event of the subject lies after them, never leaving them static. A "
            "prediction made before then never sees them, and one made then sees all of them: they are meant "
            'for phenotypes, cohorts and labels, not for features at earlier times (README, "Billing codes '
            'and diagnosis history (opt-in)").',
        ),
        billing=True,
    ),
    OtherSpec(
        "MOVER_EMR_only",
        "event_configs_EMR_only.yaml",
        about=(
            "The MESSY spec `MOVER_EMR_only`: the default spec, `MOVER`, without the flowsheet measurements, "
            "so only the EMR tables of EPIC_EMR.tar.gz (what `MOVER` converted up to version 0.4). It needs "
            "no Epic_flowsheets_cleaned.tar.gz and builds in minutes: for users without that archive and for "
            "fast tests. The comments copied from the default spec still mention the flowsheets; nothing "
            "below converts them.",
        ),
        emr_only=True,
    ),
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


def copy_of_base(base: str, spec: OtherSpec) -> str:
    """The default spec `base` with the changes of `spec`.

    Examples:
        >>> base = (
        ...     "sources:\\n  dataset:\\n    - urls:\\n        - url: x/EPIC_EMR.tar.gz\\n"
        ...     "        # the flowsheets\\n        - url: x/Epic_flowsheets_cleaned.tar.gz\\n"
        ...     f"          sha256: {'0' * 64}\\n"
        ...     "etl:\\n  dataset_name: MOVER\\n  pre_stages:\\n    - mover_side_tables\\n"
        ...     "    - mover_flowsheets\\n  post_stages:\\n    - sumeds_enrich\\nlabs: {}\\n"
        ...     f"\\n{FLOWSHEETS_MARKER}\\nflowsheets: {{}}\\n"
        ... )
        >>> print(copy_of_base(base, SPECS[1]), end="")
        sources:
          dataset:
            - urls:
                - url: x/EPIC_EMR.tar.gz
        etl:
          dataset_name: MOVER_EMR_only
          pre_stages:
            - mover_side_tables
          post_stages:
            - sumeds_enrich
        labs: {}
        >>> print(copy_of_base(base, SPECS[0]).split("etl:\\n")[1], end="")
          dataset_name: MOVER_with_billing
          pre_stages:
            - mover_side_tables:
                with_billing: true
            - mover_flowsheets
          post_stages:
            # 0. `mover_time_at_last_event` (MOVER_with_billing) moves the untimed events of patient_coding
            #    and patient_history to their subject's last event (MOVER_MEDS.last_event).
            - mover_time_at_last_event
            - sumeds_enrich
        labs: {}
        <BLANKLINE>
        # ==== Flowsheet measurements: `MOVER_EMR_only` is this spec without the lines below ====
        <BLANKLINE>
        flowsheets: {}
    """
    copy = _replace_once(base, "\n  dataset_name: MOVER\n", f"\n  dataset_name: {spec.name}\n")
    if spec.billing:
        copy = _replace_once(
            copy,
            "\n  pre_stages:\n    - mover_side_tables\n",
            "\n  pre_stages:\n    - mover_side_tables:\n        with_billing: true\n",
        )
        copy = _replace_once(copy, "\n  post_stages:\n", f"\n  post_stages:\n{_LAST_EVENT_STAGE}")
    if spec.emr_only:
        copy = _replace_once(
            copy, "\n    - mover_side_tables\n    - mover_flowsheets\n", "\n    - mover_side_tables\n"
        )
        if len(_FLOWSHEETS_SOURCE.findall(copy)) != 1:
            raise ValueError(f"{BASE_SPEC.name} must download Epic_flowsheets_cleaned.tar.gz exactly once")
        copy = _FLOWSHEETS_SOURCE.sub("", copy)
        if copy.count(FLOWSHEETS_MARKER) != 1:
            raise ValueError(f"{BASE_SPEC.name} must contain the line {FLOWSHEETS_MARKER.strip()!r} once")
        copy = copy.split(FLOWSHEETS_MARKER, 1)[0].rstrip("\n") + "\n"
    return copy


def header(spec: OtherSpec) -> str:
    """The comment that opens the spec file of `spec`."""
    lines: list[str] = []
    for paragraph in spec.about:
        lines += [*_wrap(paragraph), ""]
    lines += [
        'Run it as the default one, under its own name: with the download (README, "Usage"),',
        "",
        f"    meds-extract-run spec={spec.name} output_dir=$MEDS_OUTPUT_DIR",
        "",
        "or over the archives as you downloaded them, with EPIC_EMR.tar.gz unpacked:",
        "",
        f"    meds-extract-run spec={spec.name} do_download=false input_dir=$RAW/EPIC_EMR/EMR \\",
        "        output_dir=$MEDS_OUTPUT_DIR",
        "",
    ]
    if spec.billing:
        changes = (
            "the pre-stage runs with `with_billing: true`, and `etl.post_stages` starts with "
            "`mover_time_at_last_event`"
        )
        where = f" above the line `{BILLING_MARKER.strip()}`. That part"
    else:
        changes = (
            "the flowsheet block, the pre-stage `mover_flowsheets` and the flowsheet archive of the download "
            "source are left out"
        )
        where = ". It"
    lines += _wrap(
        f"Do not edit this file{where} is a copy of event_configs.yaml, written by "
        "scripts/write_opt_in_specs.py with these changes: "
        f"`etl.dataset_name` is `{spec.name}`, and {changes}. "
        "Edit event_configs.yaml and run the script; tests/test_opt_in_specs.py checks the copy."
        + (" The blocks below the line are this spec's own: edit them here." if spec.billing else "")
    )
    return "".join(f"# {line}".rstrip() + "\n" for line in lines) + "#\n"


def own_blocks(text: str) -> str:
    """The own blocks of `MOVER_with_billing` in its file `text`: everything after `BILLING_MARKER`."""
    if text.count(BILLING_MARKER) != 1:
        raise ValueError(f"{SPECS[0].file} must contain the line {BILLING_MARKER.strip()!r} exactly once")
    return text.split(BILLING_MARKER, 1)[1]


def render(spec: OtherSpec, base: str, current: str | None) -> str:
    """The spec file of `spec`: its header, the copy of `base`, and its own blocks from `current`.

    Examples:
        >>> base = "etl:\\n  dataset_name: MOVER\\n  pre_stages:\\n    - mover_side_tables\\n"
        >>> base += "  post_stages:\\n"
        >>> current = f"# old copy\\n{BILLING_MARKER}\\npatient_coding: {{}}\\n"
        >>> print(render(SPECS[0], base, current).split("#\\n\\n", 1)[1], end="")
        ... # doctest: +ELLIPSIS
        etl:
          dataset_name: MOVER_with_billing
        ...
            - mover_time_at_last_event
        <BLANKLINE>
        # ==== MOVER_with_billing: its own blocks, kept in this file ====
        <BLANKLINE>
        patient_coding: {}
    """
    rendered = f"{header(spec)}\n{copy_of_base(base, spec)}"
    if spec.billing:
        rendered += f"\n{BILLING_MARKER}{own_blocks(current or '').rstrip()}\n"
    return rendered


def render_all(package_dir: Path = PACKAGE_DIR) -> dict[Path, str]:
    """Every spec file this script writes, by path, as it writes it from the files in `package_dir`."""
    base = (package_dir / BASE_SPEC.name).read_text()
    out = {}
    for spec in SPECS:
        fp = package_dir / spec.file
        out[fp] = render(spec, base, fp.read_text() if fp.is_file() else None)
    return out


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
