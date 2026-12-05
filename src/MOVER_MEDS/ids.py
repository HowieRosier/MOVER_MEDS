"""Repair the patient and surgery ids that a spreadsheet rewrote in scientific notation.

Every `MRN` and `LOG_ID` of MOVER's EPIC release is a 16-character lowercase hex string. Some of them look
like numbers: all digits (`1234567890123456`), or digits, an `e` and digits (`123456789012e123`). Some
tables went through a spreadsheet, which read those as numbers and wrote them back in scientific notation
with 3 or 6 significant digits (`1.23E+15`, `1.23457E+15`), both forms across the tables and within one.
The rewritten value has lost digits, but it is still exactly the spreadsheet's spelling of an intact id
found elsewhere in the release, `f"{float(v):.{k}E}"` with `k` decimals, and that id is the one meant:

- An id in scientific notation (`SCIENTIFIC`) is repaired to the intact id (`INTACT`) of the same kind
  that looks like a number (`NUMBER_LIKE`), is a finite number and is spelled that way, when exactly one
  intact id is (`repaired_by_value`).
- When several are, the other id of the row decides (`LOG_ID` for an `MRN`, `MRN` for a `LOG_ID`): the
  candidate that occurs with it on a row where both ids are intact (`repaired_through_the_other_id`).
- Otherwise the spelling stays as it is (`ambiguous`, `without_a_match`): it is still a key, only one that
  the intact spelling does not share.

A patient id must stand for one patient wherever it is written, because the tables find their subject
through the `MRN` alone: an `MRN` spelling whose rows point to two patients stops the run. A surgery is
found through its `LOG_ID` and its patient, so a `LOG_ID` spelling is repaired per patient, and two
surgeries of two patients that a spreadsheet spells alike are told apart (`standing_for_several_ids`).

This repairs the patients and surgeries the spreadsheet split; MOVER's crosswalk `EPIC_MRN_PAT_ID.csv` is
damaged the same way and does not help.
"""

from __future__ import annotations

import math
import re
from collections import defaultdict
from collections.abc import Iterable

import polars as pl

#: An id as the release writes it where no spreadsheet touched it.
INTACT = re.compile(r"^[0-9a-f]{16}$")
#: An id a spreadsheet rewrote: one digit, optionally a point and decimals, `E+` and the exponent.
SCIENTIFIC = re.compile(r"^[0-9](?:\.([0-9]+))?E\+[0-9]+$")
#: An intact id a spreadsheet takes for a number.
NUMBER_LIKE = re.compile(r"^[0-9]+(?:e[0-9]+)?$")
#: The two kinds of id, the column names under which `resolve_ids` takes them.
KINDS = ("LOG_ID", "MRN")


def spreadsheet_spelling(value: str, decimals: int) -> str | None:
    """How a spreadsheet writes the id `value` in scientific notation with `decimals` decimals.

    Args:
        value: An id.
        decimals: The number of decimals of the spelling (2 for 3 significant digits, 5 for 6).

    Returns:
        The spelling, or None if `value` is no finite number.

    Examples:
        >>> spreadsheet_spelling("1234567890123456", 2), spreadsheet_spelling("1234567890123456", 5)
        ('1.23E+15', '1.23457E+15')
        >>> spreadsheet_spelling("123456789012e123", 2)
        '1.23E+134'
        >>> spreadsheet_spelling("1234e12345678901", 2) is None  # 1234 times 10 to a huge power: no number
        True
        >>> spreadsheet_spelling("12ab34cd56ef7890", 2) is None
        True
    """
    try:
        number = float(value)
    except ValueError:
        return None
    return f"{number:.{decimals}E}" if math.isfinite(number) else None


def match_by_value(spellings: Iterable[str], intact: Iterable[str]) -> dict[str, set[str]]:
    """The intact ids each spelling in scientific notation can stand for.

    Args:
        spellings: Ids as written; those not in scientific notation are skipped.
        intact: The intact ids of the same kind.

    Returns:
        Every spelling in scientific notation, with the intact ids that look like numbers and that a
        spreadsheet spells that way (possibly none).

    Examples:
        >>> intact = ["1234567890123456", "1234999999999999", "123456789012e123", "0123456789abcdef"]
        >>> found = match_by_value(["1.23E+15", "1.23457E+15", "1.23E+134", "9.99E+15", "mrn1"], intact)
        >>> {spelling: sorted(ids) for spelling, ids in found.items()}  # doctest: +NORMALIZE_WHITESPACE
        {'1.23E+15': ['1234567890123456', '1234999999999999'], '1.23457E+15': ['1234567890123456'],
         '1.23E+134': ['123456789012e123'], '9.99E+15': []}
    """
    wanted = {s: len(m.group(1) or "") for s in spellings if (m := SCIENTIFIC.match(s))}
    by_spelling: dict[str, set[str]] = defaultdict(set)
    numbers = [v for v in intact if INTACT.match(v) and NUMBER_LIKE.match(v)]
    for decimals in set(wanted.values()):
        for v in numbers:
            if (spelling := spreadsheet_spelling(v, decimals)) is not None:
                by_spelling[spelling].add(v)
    return {s: by_spelling.get(s, set()) for s in wanted}


def _decide(candidates: set[str], linked: set[str]) -> str | None:
    """The one candidate that the other id of a row links to, if there is exactly one."""
    hits = candidates & linked
    return next(iter(hits)) if len(hits) == 1 else None


def resolve_ids(pairs: pl.DataFrame) -> tuple[pl.DataFrame, dict[str, dict[str, int]]]:
    """Repair the ids of every row: the intact id each id in scientific notation stands for.

    Args:
        pairs: The ids of the rows of the release, as written: a frame with the text columns `LOG_ID` and
            `MRN`, in any order and with repeats and nulls.

    Returns:
        A frame of `LOG_ID`, `MRN`, `repaired_LOG_ID` and `repaired_MRN`, one row per distinct pair of
        `pairs` (nulls included), sorted; an id that is not repaired is repeated as it is. And per kind of
        id, counts of distinct spellings: those in scientific notation (`in_scientific_notation`), of them
        repaired by value or through the other id of their rows, left as written on some row because
        several intact ids match (`ambiguous`) or none does (`without_a_match`), and repaired to more than
        one id (`standing_for_several_ids`, `LOG_ID`s only).

    Raises:
        ValueError: If an `MRN` spelling matches several intact ids and its rows point to more than one of
            them. The message gives counts only.

    Examples:
        Two patients whose ids a spreadsheet spells `1.23E+15` with 3 significant digits, a surgery whose id
        it spells two ways, and two surgeries of two patients that it spells alike (`5.56E+15`):

        >>> mrn_a, mrn_b, log = "1234567890123456", "1234999999999999", "123456789012e123"
        >>> log_a, log_b = "5555555555555555", "5555599999999999"
        >>> pairs = pl.DataFrame({
        ...     "LOG_ID": [log, log_a, log_b, "1.23E+134", "1.23457E+134", "5.56E+15", "5.56E+15", None],
        ...     "MRN": [mrn_a, mrn_a, mrn_b, "1.23E+15", "1.23457E+15", "1.23457E+15", mrn_b, "1.23E+15"],
        ... })
        >>> repairs, counts = resolve_ids(pairs)
        >>> names = {log: "log", log_a: "log_a", log_b: "log_b"}
        >>> [(spelled, names[surgery]) for spelled, _, surgery, _ in repairs.rows() if spelled != surgery]
        [('1.23457E+134', 'log'), ('1.23E+134', 'log'), ('5.56E+15', 'log_a'), ('5.56E+15', 'log_b')]
        >>> sorted({(spelled, patient) for _, spelled, _, patient in repairs.rows() if spelled != patient})
        [('1.23457E+15', '1234567890123456'), ('1.23E+15', '1234567890123456')]
        >>> counts["MRN"]  # doctest: +NORMALIZE_WHITESPACE
        {'in_scientific_notation': 2, 'repaired_by_value': 1, 'repaired_through_the_other_id': 1,
         'ambiguous': 0, 'without_a_match': 0, 'standing_for_several_ids': 0}
        >>> counts["LOG_ID"]["standing_for_several_ids"]
        1

        `1.23E+15` matches both patients; the surgery repaired from `1.23E+134` belongs to `mrn_a` alone,
        which decides it. `5.56E+15` is the surgery of `mrn_a` on one row and of `mrn_b` on the other. Had a
        row of `1.23E+15` named a surgery of `mrn_b`, its rows would point to both patients:

        >>> conflicting = pl.DataFrame({"LOG_ID": [log_b], "MRN": ["1.23E+15"]})
        >>> resolve_ids(pairs.vstack(conflicting))  # doctest: +ELLIPSIS
        Traceback (most recent call last):
            ...
        ValueError: 1 MRN spellings in scientific notation match several intact ids, and their rows ...
    """
    pairs = pairs.select(KINDS).unique().sort(KINDS, nulls_last=True)
    rows = pairs.rows()
    values = {k: set(pairs[k].drop_nulls()) for k in KINDS}
    intact = {k: {v for v in values[k] if INTACT.match(v)} for k in KINDS}
    candidates = {k: match_by_value(sorted(values[k]), intact[k]) for k in KINDS}
    by_value = {k: {s: next(iter(c)) for s, c in candidates[k].items() if len(c) == 1} for k in KINDS}

    # The ids of each kind that share a row with an intact id of the other kind, both intact.
    mrns_of: dict[str, set[str]] = defaultdict(set)
    log_ids_of: dict[str, set[str]] = defaultdict(set)
    for log_id, mrn in rows:
        if log_id in intact["LOG_ID"] and mrn in intact["MRN"]:
            mrns_of[log_id].add(mrn)
            log_ids_of[mrn].add(log_id)

    # An MRN stands for one patient everywhere: its ambiguous spellings are decided by the surgeries of
    # their rows whose id does not depend on the patient (intact, or repaired by value).
    mrns = dict(by_value["MRN"])
    votes: dict[str, set[str]] = defaultdict(set)
    for log_id, mrn in rows:
        if mrn in candidates["MRN"] and mrn not in mrns and log_id is not None:
            surgery = by_value["LOG_ID"].get(log_id, log_id)
            if (decided := _decide(candidates["MRN"][mrn], mrns_of.get(surgery, set()))) is not None:
                votes[mrn].add(decided)
    conflicts = sum(1 for v in votes.values() if len(v) > 1)
    if conflicts:
        raise ValueError(
            f"{conflicts} MRN spellings in scientific notation match several intact ids, and their rows "
            "point to more than one of them (through the LOG_ID of the row). A patient id must stand for one "
            "patient wherever it is written; this is not the release this ETL was written for."
        )
    mrns |= {s: v.pop() for s, v in votes.items()}

    # A LOG_ID is repaired per row: by value, or else by the (repaired) patient of the row.
    repaired = []
    log_ids_by_spelling: dict[str, set[str | None]] = defaultdict(set)
    for log_id, mrn in rows:
        patient = mrns.get(mrn, mrn)
        surgery = by_value["LOG_ID"].get(log_id)
        if surgery is None and log_id in candidates["LOG_ID"]:
            surgery = _decide(candidates["LOG_ID"][log_id], log_ids_of.get(patient, set()))
        if log_id in candidates["LOG_ID"]:
            log_ids_by_spelling[log_id].add(surgery)
        repaired.append((surgery or log_id, patient))

    ambiguous = {k: {s for s, c in candidates[k].items() if len(c) > 1} for k in KINDS}
    left = {
        "MRN": ambiguous["MRN"] - set(mrns),
        "LOG_ID": {s for s in ambiguous["LOG_ID"] if None in log_ids_by_spelling[s]},
    }
    counts = {
        k: {
            "in_scientific_notation": len(candidates[k]),
            "repaired_by_value": len(by_value[k]),
            "repaired_through_the_other_id": len(ambiguous[k] - left[k]),
            "ambiguous": len(left[k]),
            "without_a_match": sum(1 for c in candidates[k].values() if not c),
            "standing_for_several_ids": (
                sum(1 for v in log_ids_by_spelling.values() if len(v - {None}) > 1) if k == "LOG_ID" else 0
            ),
        }
        for k in KINDS
    }
    repairs = pairs.with_columns(
        pl.Series("repaired_LOG_ID", [r[0] for r in repaired], dtype=pl.String),
        pl.Series("repaired_MRN", [r[1] for r in repaired], dtype=pl.String),
    )
    return repairs, counts
