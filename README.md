# MOVER MEDS Extraction ETL

<!-- Placeholders until available: the PyPI badge resolves once MOVER-MEDS is published, and the GitHub
badges and links once the repository exists. -->

[![PyPI - Version](https://img.shields.io/pypi/v/MOVER-MEDS)](https://pypi.org/project/MOVER-MEDS/)
[![tests](https://github.com/HowieRosier/MOVER_MEDS/actions/workflows/tests.yaml/badge.svg)](https://github.com/HowieRosier/MOVER_MEDS/actions/workflows/tests.yaml)
[![synthetic-etl](https://github.com/HowieRosier/MOVER_MEDS/actions/workflows/synthetic-etl.yaml/badge.svg)](https://github.com/HowieRosier/MOVER_MEDS/actions/workflows/synthetic-etl.yaml)
[![code-quality](https://github.com/HowieRosier/MOVER_MEDS/actions/workflows/code-quality-main.yaml/badge.svg)](https://github.com/HowieRosier/MOVER_MEDS/actions/workflows/code-quality-main.yaml)
![python](https://img.shields.io/badge/-Python_3.11--3.13-blue?logo=python&logoColor=white)
![Static Badge](https://img.shields.io/badge/MEDS-0.4.1-blue)
[![license](https://img.shields.io/badge/License-MIT-green.svg?labelColor=gray)](https://github.com/HowieRosier/MOVER_MEDS#license)

This pipeline extracts the EPIC dataset of [MOVER](https://mover.ics.uci.edu/), the Medical Informatics
Operating Room Vitals and Events Repository of the University of California, Irvine (UCI) Medical Center,
into the [MEDS format](https://medical-event-data-standard.github.io/). MOVER holds the records of adult
patients who had surgery at the UCI Medical Center. Its EPIC dataset, the part recorded in the EPIC EHR
system, which the center used from 2017 to 2022, holds 39,685 patients and 64,354 surgeries
([Samad et al. 2023](https://doi.org/10.1093/jamiaopen/ooad084)). The ETL converts its EMR tables and its
flowsheet measurements (see [Flowsheet measurements](#flowsheet-measurements)); MOVER's other EHR dataset
(SIS) and the waveforms are not converted (see [What is not included](#what-is-not-included)). The package was built from the
[ETL_MEDS_Template](https://github.com/Medical-Event-Data-Standard/ETL_MEDS_Template) and uses the
config-only layout of [MEDS-Extract](https://github.com/mmcdermott/MEDS_extract) with two pre-stages,
and [suMEDS](https://github.com/rvandewater/suMEDS) enriches its code metadata.

## Usage

MOVER's download server needs the credentials MOVER sends once its data use agreement is signed (see
[Dataset access](#dataset-access)). With them, one command downloads the release (two archives, about 11.8
GB) and converts it:

```bash
pip install MOVER-MEDS
read -rp 'MOVER username: ' MOVER_USER
read -rsp 'MOVER password: ' MOVER_PASS
echo
export MOVER_AUTH=$(printf '%s:%s' "$MOVER_USER" "$MOVER_PASS" | base64 | tr -d '\n')
unset MOVER_PASS
meds-extract-run spec=MOVER output_dir=$MEDS_OUTPUT_DIR
```

`MOVER_AUTH` holds `username:password` in base64, the value of HTTP Basic authentication: MEDS-Extract's
`http` download source takes a login only as a Python tuple, which a spec cannot write, so the spec sends
the `Authorization` header itself. The credentials are not written to the output or its logs.

If you already have the archives (or downloaded them with your own tools), unpack `EPIC_EMR.tar.gz`, leave
`Epic_flowsheets_cleaned.tar.gz` packed next to its `EPIC_EMR` folder, and point the ETL at the `EPIC_EMR/EMR`
folder instead; no credentials are needed then:

```bash
cd /path/to/mover && tar -xzf EPIC_EMR.tar.gz # writes EPIC_EMR/EMR/
ls /path/to/mover                             # EPIC_EMR/  EPIC_EMR.tar.gz  Epic_flowsheets_cleaned.tar.gz
meds-extract-run spec=MOVER do_download=false input_dir=/path/to/mover/EPIC_EMR/EMR output_dir=$MEDS_OUTPUT_DIR
```

Without the flowsheet archive, the run stops with an error that names where it looked. To convert the EMR
tables alone (what version 0.4 converted; minutes instead of about half an hour, no 10.7 GB archive), run
`spec=MOVER_EMR_only` with the same options.

When you run this, the program will:

1. Unless `do_download=false`: download `EPIC_EMR.tar.gz` (about 1.1 GB) and `Epic_flowsheets_cleaned.tar.gz`
    (about 10.7 GB) from `https://mover-download.ics.uci.edu/` into
    `$MEDS_OUTPUT_DIR/.meds_extract_run/raw_input` (or `download_dest_dir=`), unpack the `EPIC_EMR/EMR` folder
    of the first there and delete it, and keep the second packed. The spec pins the SHA-256 of both archives
    (`1d86816c…44bf83` and `0fb69399…6d1e68`, the archives whose MD5s are given under
    [Dataset access](#dataset-access)), so another release fails the download instead of being converted
    unnoticed, and a later run that finds the unpacked tables and the verified flowsheet archive downloads
    nothing. `MOVER_DOWNLOAD_URL` replaces the server's address, for a mirror.
2. Run the spec's first pre-stage, `mover_side_tables` (this package's
    [`pre_MEDS.py`](src/MOVER_MEDS/pre_MEDS.py)). It checks the facts about the release that the spec relies
    on, and stops the run with an error if one does not hold (see
    [How this ETL is defined](#how-this-etl-is-defined)). Then it writes four small side tables the spec
    joins into `$MEDS_OUTPUT_DIR/mover_side_tables`: `subjects` (an integer `subject_id` for every patient of
    `patient_information`, under each spelling of its `MRN`, with the inputs of `MEDS_BIRTH`; see
    [Data notes](#data-notes) on the spellings), `surgeries` (the repaired `LOG_ID` and the hospital stay of
    every surgery), `lab_names` and `medication_names` (one name per lab code and per medication id). Its
    second pre-stage, `mover_flowsheets` ([`flowsheets.py`](src/MOVER_MEDS/flowsheets.py)), streams the
    flowsheet archive into compact parquet shards, one row per distinct measurement (see
    [Flowsheet measurements](#flowsheet-measurements)). The raw folder is never modified.
3. Build the MEDS cohort from the seven EMR tables the spec reads and the flowsheet shards, and write it to
    `$MEDS_OUTPUT_DIR` (`data/`
    and `metadata/`). All transformations and joins are declared in
    [`src/MOVER_MEDS/event_configs.yaml`](src/MOVER_MEDS/event_configs.yaml).
4. Link unit siblings (suMEDS's `sumeds_link_unit_siblings` stage), write every `unit` in UCUM
    (`sumeds_normalize_units`), then enrich `metadata/codes.parquet` in place with suMEDS (installed with
    this package), as the spec's last stage, `sumeds_enrich`: official titles and parents for the ICD-9-CM
    diagnoses, and names for the LOINC codes of the labs. If it cannot (no internet, say), the ETL still
    succeeds, unenriched, and `suMEDS-enrich $MEDS_OUTPUT_DIR` finishes it later (see
    [Enriching code metadata with suMEDS](#enriching-code-metadata-with-sumeds)).

For the plain ETL without the suMEDS enrichment, add `skip_stages=[sumeds_enrich]`.

Two other specs take the same options. Run one instead of `spec=MOVER`, into an output directory of its own:

| Spec                 | What it builds                                                                                                                           | Read first                                                                                  |
| -------------------- | ---------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------- |
| `MOVER_with_billing` | `MOVER` plus the billing codes and the diagnosis history (`patient_coding` and `patient_history`), at each subject's last event (opt-in) | [Billing codes and diagnosis history (opt-in)](#billing-codes-and-diagnosis-history-opt-in) |
| `MOVER_EMR_only`     | `MOVER` without the flowsheet measurements: the EMR tables only, with no need for `Epic_flowsheets_cleaned.tar.gz`                       | [Flowsheet measurements](#flowsheet-measurements)                                           |

To parallelize the stages, pass a runner file:

```bash
printf 'parallelize:\n  n_workers: 8\n  launcher: joblib\n' >runner.yaml
meds-extract-run spec=MOVER do_download=false input_dir=/path/to/EPIC_EMR/EMR output_dir=$MEDS_OUTPUT_DIR \
	stage_runner_fp=runner.yaml
```

Without a runner file, on a laptop with 10 cores and 24 GB of memory (polars limited to 8 threads), the
default spec built the full release in about 13 minutes from flowsheet shards already built (`cache_dir`, see
[Flowsheet measurements](#flowsheet-measurements)), enrichment included, with at most 7.2 GB of memory in any
one process; streaming the flowsheet archive the first time adds 9 to 11 minutes and about 9.5 GB at its
peak, so plan for about half an hour and 10 GB. `MOVER_EMR_only` builds the EMR tables alone in a few
minutes. The output's `data/` takes about 770 MB.

Run `meds-extract-run --help` and `suMEDS-enrich --help` for every option.

Intermediate stage outputs are deleted after a successful run, by default: the spec sets MEDS-Extract's
`etl.cleanup_intermediates: true`, so a finished `$MEDS_OUTPUT_DIR` holds only `data/`, `metadata/`,
`.logs/` and `.meds_extract_run/`. The pre-stage's side tables go with them, so a finished output holds no
MRN. A failed run keeps them, so the same command resumes where it stopped, and the same command on a
finished output still does nothing. To keep them (to look at a stage's output, or to link `subject_id`
back to the MRN through `mover_side_tables/subjects.parquet`; `$MEDS_OUTPUT_DIR/.logs/pipeline.log` keeps
the stage logs either way), add `"overrides=['cleanup_intermediates=false']"`. Cleanup never deletes raw
data.

## Dataset access

MOVER is distributed from its own site at UC Irvine, not through PhysioNet. On the
[download page](https://mover.ics.uci.edu/download.html), fill in and sign the "UCI-OR Data UCI Agreement"
(name, email, phone number, date). Once the email address is verified, download credentials are sent by
email. Among other terms, the agreement's signers agree not to attempt to identify any individual, not to
redistribute the data, and, if they openly disseminate results, to contribute the code behind them to a
repository open to the research community. The UCI Machine Learning Repository lists MOVER under
[10.24432/C5VS5G](https://doi.org/10.24432/C5VS5G) and points to the MOVER site.

This ETL reads the EPIC EMR archive, `EPIC_EMR.tar.gz` (1,121,873,640 bytes). It was written for and
tested on the archive whose MD5 is `ad8756e62a8316a896580f6c6946ec2b`, as listed in the
`md5sum_EPIC_EMR.tar.gz.txt` file of the tested copy of the release:

```bash
md5sum EPIC_EMR.tar.gz   # ad8756e62a8316a896580f6c6946ec2b
tar -xzf EPIC_EMR.tar.gz # writes EPIC_EMR/EMR/
```

`EPIC_EMR/EMR` holds nine CSV tables. The ETL reads seven: `patient_information`, `patient_labs`,
`patient_medications`, `patient_lda`, `patient_procedure events` (the file name has a space),
`patient_visit` and `patient_post_op_complications`. It does not read `patient_history` and
`patient_coding` (see [Modelling choices and caveats](#modelling-choices-and-caveats)); the opt-in spec
`MOVER_with_billing` reads them too (see
[Billing codes and diagnosis history (opt-in)](#billing-codes-and-diagnosis-history-opt-in)). The tenth table of
the EPIC dataset, patient measurements (vitals, intake and output, pain levels and more), is not in this
archive. The ETL reads it from a second archive, `Epic_flowsheets_cleaned.tar.gz` (10,679,635,091 bytes; see
[Flowsheet measurements](#flowsheet-measurements)), tested on the archive whose MD5 is
`c4f86c9618d07636ba69f1c27f25025a`, as listed in `md5sum_Epic_flowsheets_cleaned.tar.gz.txt`, and whose
SHA-256 the spec pins (`0fb69399f81ce7e45ef244485fee3f596e1151c3a40541676543700db16d1e68`). Keep it packed:

```bash
md5sum Epic_flowsheets_cleaned.tar.gz # c4f86c9618d07636ba69f1c27f25025a
```

MOVER has no release numbers. The spec names this archive `EPIC_EMR-2024-01-20`, the date of the newest file
and of the folders in it, and `metadata/dataset.json` records `dataset_version`
`EPIC_EMR-2024-01-20:<package version>`. An archive with another MD5 is another release: compare a build of
it with the counts in this README, or with a [summary-statistics](#summary-statistics) baseline of this
one, before relying on it.

## How this ETL is defined

The ETL is one MESSY (MEDS-Extract Specification Syntax YAML) file,
[`src/MOVER_MEDS/event_configs.yaml`](src/MOVER_MEDS/event_configs.yaml), and two pre-stages,
[`src/MOVER_MEDS/pre_MEDS.py`](src/MOVER_MEDS/pre_MEDS.py) (side tables) and
[`src/MOVER_MEDS/flowsheets.py`](src/MOVER_MEDS/flowsheets.py) (the flowsheet shards). The spec declares:

- **`sources:`**: the release's name (`dataset_version`), and the `dataset` download source: the EPIC EMR
    archive and the flowsheet archive on MOVER's server, with HTTP Basic credentials from `MOVER_AUTH`.
- **`etl:`**: the dataset name and sharding (1,000 subjects per shard), what `metadata/dataset.json` says
    about the dataset, the pre-stages, and the suMEDS stages that run after the ETL.
- **`_defaults:`**: every table takes its `subject_id` from the `subjects` side table, joined on the
    table's MRN column.
- **One block per raw table**: how each row becomes one or more MEDS events, and how their codes are
    described.

`pyproject.toml` registers the spec with MEDS-Extract's `MEDS_extract.pipelines` entry-point group under the
name `MOVER`, which is what makes `spec=MOVER` work (and the two other specs,
[`event_configs_with_billing.yaml`](src/MOVER_MEDS/event_configs_with_billing.yaml) as `MOVER_with_billing`
and [`event_configs_EMR_only.yaml`](src/MOVER_MEDS/event_configs_EMR_only.yaml) as `MOVER_EMR_only`); the
suMEDS rules, [`src/MOVER_MEDS/sumeds_rules.yaml`](src/MOVER_MEDS/sumeds_rules.yaml), under the same name in
suMEDS's `sumeds.rules` group; and the pre-stages as the MEDS-Transforms stages `mover_side_tables` and
`mover_flowsheets` (and the opt-in post-stage of `MOVER_with_billing`,
[`last_event.py`](src/MOVER_MEDS/last_event.py), as `mover_time_at_last_event`).

MEDS-Extract reads one spec file per spec, with no include or inheritance, so each other spec is a copy of
`event_configs.yaml` with a few changes. [`scripts/write_opt_in_specs.py`](scripts/write_opt_in_specs.py)
writes both: `event_configs_with_billing.yaml` with the pre-stage option and post-stage the billing tables
need, followed by their blocks, which that file keeps below a marker line; and `event_configs_EMR_only.yaml`
without the flowsheet block (the end of `event_configs.yaml`, below its marker line), the `mover_flowsheets`
pre-stage and the flowsheet archive of the download. After changing `event_configs.yaml` or the billing
blocks, run `uv run python scripts/write_opt_in_specs.py`;
[`tests/test_opt_in_specs.py`](tests/test_opt_in_specs.py) fails while a spec is out of date.

The pre-stage exists because MESSY cannot reduce a table over its own rows. Four things need such a
reduction: the repair of the ids a spreadsheet rewrote in scientific notation (a spelling is matched against
the intact ids of every table; [`ids.py`](src/MOVER_MEDS/ids.py), see [Data notes](#data-notes)), the integer
`subject_id` of a patient (MOVER's patient id, `MRN`, is a string), the inputs of `MEDS_BIRTH` (the
patient's first admission and the age recorded on it), and one name per lab code and medication id (the
release writes the name on every row, with several spellings for some codes). Before it writes anything,
the stage also checks four facts the spec relies on, and stops the run if one does not hold: a patient id in
scientific notation stands for one patient; the rows of a hospital stay agree on its discharge, no stay ends
before it starts and a patient's stays do not overlap (at most 0.1 % of the stays may break one of these);
every surgery names one stay; and the two columns the spec compares with fixed texts, `DISCH_DISP` and
`Element_abbr`, and the patient and surgery ids the spec joins on in the EMR tables have no blanks around
their values. Its log lines count the ids in scientific notation and
how they were repaired, the stays, the surgeries, per table the rows kept by repairing their patient id and
the rows of patients outside the cohort, and per time column the values after the release date, which the
spec treats as missing (see [Modelling choices and caveats](#modelling-choices-and-caveats)).

After the canonical stages, the spec runs suMEDS's post-stages, in this order:

```yaml
etl:
  post_stages:
    - sumeds_link_unit_siblings:
        link_single_units: true
    - sumeds_normalize_units
    - sumeds_enrich: {rules: MOVER}
```

`metadata/dataset.json` gives the release's `license` (the MOVER data use agreement) and its page
(`description_uri`, https://mover.ics.uci.edu/), and lists `operation_id` under `raw_source_id_columns`.
MEDS-Extract lists `source_block`, the spec block an event comes from, under `other_extension_columns`.

## Events

`{COLUMN}` is that column's value stripped of surrounding whitespace, or `UNK` where it is missing or
blank, with two exceptions: `MEDICATION_ID` is used as recorded (`UNK` where it is missing), and a missing
or blank `diagnosis_code` gives no `DIAGNOSIS//ICD//…` event but a `DIAGNOSIS//NAME//…` one. Every time is
the release's, unless the table says otherwise; a time after the release date is missing, so it times no
event.

| Table and block                                     | Code                                                                                          | Time                                                                                                                                   | Value                                                                                                              | `operation_id` |
| --------------------------------------------------- | --------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------ | -------------- |
| `patient_information` `sex`                         | `SEX//{SEX}`                                                                                  | none (static)                                                                                                                          |                                                                                                                    |                |
| `patient_information` `birth`                       | `MEDS_BIRTH`                                                                                  | the first admission with an age, minus (that age + half a year)                                                                        |                                                                                                                    |                |
| `patient_information` `hospital_admission`          | `HOSPITAL_ADMISSION`                                                                          | `HOSP_ADMSN_TIME`, if the stay has a discharge time no earlier                                                                         |                                                                                                                    |                |
| `patient_information` `hospital_discharge`          | `HOSPITAL_DISCHARGE//{DISCH_DISP}`                                                            | `HOSP_DISCH_TIME`, if no earlier than the admission                                                                                    | `LOS`, the length of the stay in days                                                                              |                |
| `patient_information` `death`                       | `MEDS_DEATH`, if `DISCH_DISP` is `Expired` or `Coroner`                                       | as the discharge                                                                                                                       |                                                                                                                    |                |
| `patient_information` `icu_flag`                    | `ICU_ADMISSION_FLAG//{ICU_ADMIN_FLAG}`                                                        | as the discharge                                                                                                                       |                                                                                                                    |                |
| `patient_information` `or_in`, `or_out`             | `OR_IN`, `OR_OUT`                                                                             | `IN_OR_DTTM`, `OUT_OR_DTTM`                                                                                                            |                                                                                                                    | `LOG_ID`       |
| `patient_information` `primary_procedure`           | `PRIMARY_PROCEDURE//{PRIMARY_PROCEDURE_NM}`                                                   | the surgery's time: `IN_OR_DTTM`, else `AN_START_DATETIME`, else 23:59:59 of `SURGERY_DATE` or the stay's discharge if that is earlier | `text_value` `ANESTHESIA_START`, `SURGERY_DATE_END_OF_DAY` or `SURGERY_DATE_AT_DISCHARGE` where a fallback is used | `LOG_ID`       |
| `patient_information` `patient_class`               | `PATIENT_CLASS//{PATIENT_CLASS_NM}`                                                           | the surgery's time                                                                                                                     | as `primary_procedure`                                                                                             | `LOG_ID`       |
| `patient_information` `asa`                         | `ASA//{ASA_RATING_C}` (the class as a whole number)                                           | the surgery's time                                                                                                                     | as `primary_procedure`                                                                                             | `LOG_ID`       |
| `patient_information` `anesthesia_type`             | `ANESTHESIA_TYPE//{PRIMARY_ANES_TYPE_NM}`                                                     | `AN_START_DATETIME`, else `IN_OR_DTTM`, else as the surgery's time                                                                     | `text_value` `OR_ENTRY`, `SURGERY_DATE_END_OF_DAY` or `SURGERY_DATE_AT_DISCHARGE` where a fallback is used         | `LOG_ID`       |
| `patient_information` `anesthesia_start`, `_end`    | `ANESTHESIA//START`, `ANESTHESIA//END`                                                        | `AN_START_DATETIME`, `AN_STOP_DATETIME`                                                                                                |                                                                                                                    | `LOG_ID`       |
| `patient_information` `height`, `weight`            | `HEIGHT`, `WEIGHT`                                                                            | the surgery's time                                                                                                                     | centimetres (from feet and inches), kilograms (from ounces); `text_value` as `primary_procedure`                   | `LOG_ID`       |
| `patient_labs` `lab`                                | `LAB//{Lab Code}//{Measurement Units}`                                                        | `Collection Datetime` (the specimen collection)                                                                                        | `Observation Value` as a number; as recorded in `text_value` if it is not a number                                 |                |
| `patient_medications` `medication_administration`   | `MEDICATION_ADMINISTRATION//{MEDICATION_ID}//{MAR_ACTION_NM}//{MED_ROUTE_NM}//{DOSE_UNIT_NM}` | `MED_ACTION_TIME`                                                                                                                      | `ADMIN_SIG`, the dose                                                                                              |                |
| `patient_medications` `medication_start`            | `MEDICATION//START//{MEDICATION_ID}`                                                          | 23:59:59 of `START_DATE`, or of `ORDERING_DATE` if that is later                                                                       |                                                                                                                    |                |
| `patient_medications` `medication_end`              | `MEDICATION//END//{MEDICATION_ID}`                                                            | 23:59:59 of `END_DATE`; no event if it is before the start                                                                             |                                                                                                                    |                |
| `patient_lda` `placement`                           | `LDA//START//{Line_Group_Name}//{flo_meas_name}`                                              | `placement_instant`; at exactly 00:00, 23:59:59 of that day, or the removal if that has a time later that day                          | `text_value` `MOVED_TO_END_OF_DAY` if moved                                                                        |                |
| `patient_lda` `removal`                             | `LDA//END//{Line_Group_Name}//{flo_meas_name}`                                                | `removal_instant`; at exactly 00:00, 23:59:59 of that day                                                                              | `text_value` `MOVED_TO_END_OF_DAY` if moved                                                                        |                |
| `patient_procedure events` `procedure_event`        | `PROCEDURE_EVENT//{EVENT_DISPLAY_NAME}`                                                       | `EVENT_TIME`                                                                                                                           |                                                                                                                    |                |
| `patient_visit` `diagnosis_icd9`                    | `DIAGNOSIS//ICD//9CM//{diagnosis_code}` (rows with a code)                                    | the discharge of the surgery's stay                                                                                                    | `text_value`: `dx_name` as recorded                                                                                |                |
| `patient_visit` `diagnosis_name`                    | `DIAGNOSIS//NAME//{dx_name}` (rows without a code)                                            | the discharge of the surgery's stay                                                                                                    |                                                                                                                    |                |
| `patient_post_op_complications` `complication`      | `POSTOP_COMPLICATION//{Element_abbr}//{SMRTDTA_ELEM_VALUE}` (every element but `Other`)       | the discharge of the surgery's stay                                                                                                    |                                                                                                                    | `LOG_ID`       |
| `patient_post_op_complications` `complication_note` | `POSTOP_COMPLICATION//Other`                                                                  | the discharge of the surgery's stay                                                                                                    | `text_value`: the free-text note (`SMRTDTA_ELEM_VALUE`)                                                            | `LOG_ID`       |

The stay's events (admission, discharge, death, ICU flag) are emitted from every surgery row of the stay, and
MEDS-Extract merges identical events, so a stay with three surgeries has one admission. The two untimed
tables find the stay of a row's surgery through `LOG_ID` and the patient; a row whose surgery has no such
stay gets no time and no event. On the full release the build has 283,425,646 events of 39,683 subjects:
256,975,376 flowsheet measurements (see [Flowsheet measurements](#flowsheet-measurements)) and 26,450,270
events of the EMR tables, which `MOVER_EMR_only` builds alone. The largest EMR families are `LAB`
(10,421,598 events), `MEDICATION_ADMINISTRATION` (9,638,193) and `MEDICATION` (2,138,130 order starts and
2,180,055 order ends).

### Identifiers

- **`subject_id`** is the patient's rank (from 1) in the sorted list of the distinct `MRN`s of
    `patient_information`, with the `MRN`s a spreadsheet rewrote in scientific notation repaired (see
    [Data notes](#data-notes)). MOVER's `MRN`s are already hashed by the dataset's authors; the map from `MRN`,
    as each table writes it, to `subject_id` is the pre-stage's `subjects` table (with the repaired `MRN` in
    `repaired_MRN`), which a successful run deletes (see [Usage](#usage)).
- **`operation_id`** is the surgery, MOVER's `LOG_ID`, as text, repaired where a spreadsheet rewrote it in
    scientific notation; the one spelling that matches no intact id stays as written (fewer than 20 events,
    see [Data notes](#data-notes)). It is on the events of the surgery itself (`OR_IN`, `OR_OUT`,
    `PRIMARY_PROCEDURE`,
    `PATIENT_CLASS`, `ASA`, `ANESTHESIA_TYPE`, `ANESTHESIA//START`, `ANESTHESIA//END`, `HEIGHT`, `WEIGHT`) and
    on its complication records: 667,505 events on the full release. It links an event back to the raw tables. The
    release repeats the rows of labs, medications, lines, drains and airways, and procedure events under the
    surgeries (`LOG_ID`s) of a stay (29,079,344 lab rows give 10,421,598 lab events); these events carry no
    `operation_id`, so that MEDS-Extract merges the repeats. The visit diagnoses carry none either.
- **No `hadm_id`.** `hadm_id` is the name the MIMIC-IV ETL and the other MEDS ETLs give the hospital
    encounter's own identifier ([alignEHR#55](https://github.com/rvandewater/alignEHR/issues/55)). MOVER has
    none: `LOG_ID` identifies one surgery (MOVER's documentation calls it "a single patient encounter"), and a
    hospital stay can hold several surgeries. A stay here is a patient and an admission time, and an id
    made up from them would be an identifier the release does not have.
- **No ICU-stay id.** MOVER records an ICU admission only as a flag per surgery (`ICU_ADMIN_FLAG`, whether
    the patient was admitted to the ICU during the visit), with no ICU times and no ICU-stay identifier, so
    there are no ICU admission or discharge events.

## Code metadata

`metadata/codes.parquet` describes every code. On the full release it has 93,742 codes, 62,955 of which occur
in the data (`MOVER_EMR_only`: 91,948 and 61,280).

- **`description`**: every event block but the ICD-9-CM diagnoses has a `_self` template that restates the
    code in words and names the MOVER columns it comes from, for example
    `Hospital admission (MOVER patient_information.HOSP_ADMSN_TIME)`. Lab codes and medication ids take
    their name from the release (`Lab Name`, `MEDICATION_NM`): where a code has several, the pre-stage keeps
    the most frequent one, the first in sorted order on a tie, so that each code has one description (1,533
    lab codes and 3,960 medication ids on the full release). The ASA classes paraphrase the ASA Physical Status Classification
    System. The ICD-9-CM diagnoses have no description of their own: suMEDS writes their official title.
- **`unit`**: the unit of a code's `numeric_value`. Lab codes take it from `Measurement Units`, medication
    administrations from `DOSE_UNIT_NM`, both also the code's last part (an `UNK` code has none); `HEIGHT`
    is `cm`, `WEIGHT` `kg` and `HOSPITAL_DISCHARGE//…` `d`, the unit of `LOS`. suMEDS's
    `sumeds_normalize_units` writes `unit` in [UCUM](https://ucum.org/) and keeps the spelling as recorded in
    `unit_source_value`; a spelling it does not know is kept as it is.
- **`parent_codes`**: a lab code whose `Lab Code` has the shape of a LOINC code gets `LOINC//<Lab Code>`
    (all 1,533 lab codes of the full release have that shape). suMEDS's `sumeds_link_unit_siblings` gives a
    code that ends in its unit the code without it (`LAB//2160-0//mg/dL` gets `LAB//2160-0`), with a row of
    its own; with `link_single_units: true` this also holds for an item recorded in a single unit. The
    suMEDS enrichment adds the rest (next section).

## Enriching code metadata with suMEDS

External-ontology work lives in [suMEDS](https://github.com/rvandewater/suMEDS), not in this ETL. The
package ships the rules for it, [`src/MOVER_MEDS/sumeds_rules.yaml`](src/MOVER_MEDS/sumeds_rules.yaml),
registered in suMEDS's `sumeds.rules` entry-point group under the spec's name, `MOVER`, so `--rules MOVER`
works for any suMEDS command, and the spec's `sumeds_enrich` stage applies them. By default the ontology data
come from suMEDS's packs, fetched from GitHub on first use and cached; no Athena download is needed.

`metadata/dataset.json` says whether a build is enriched: `sumeds_enrichment.enriched` is `true` (with the
rules, pack source and coverage) or `false` (with the error and the `retry` command):

```bash
jq .sumeds_enrichment.enriched $MEDS_OUTPUT_DIR/metadata/dataset.json
```

Enrichment soft-fails: without internet access, say, the ETL still succeeds with `metadata/codes.parquet` as
MEDS-Extract wrote it. The warning, with the command that finishes the enrichment, is in
`$MEDS_OUTPUT_DIR/.logs/pipeline.log`, not on the console. Running `meds-extract-run` again does not retry
the stage; `suMEDS-enrich` does, with the rules and options of the failed run:

```bash
suMEDS-enrich $MEDS_OUTPUT_DIR
# Air-gapped: from a copy of the sumeds-ontologies packs directory
suMEDS-enrich $MEDS_OUTPUT_DIR --ontology-source /path/to/sumeds-ontologies/ontologies --offline
```

The stage takes the `suMEDS-enrich` options, spelled with underscores. Set them for one run with
`overrides=`, as `++stage_cfg.<option>` (the override reaches every stage of the pipeline, and only this one
declares the option, hence the `++`):

```bash
# The plain, unenriched ETL
meds-extract-run spec=MOVER do_download=false input_dir=$RAW_INPUT_DIR output_dir=$MEDS_OUTPUT_DIR skip_stages=[sumeds_enrich]
# Make a failed enrichment fail the run (exit code 1)
meds-extract-run spec=MOVER do_download=false input_dir=$RAW_INPUT_DIR output_dir=$MEDS_OUTPUT_DIR "overrides=['++stage_cfg.strict=true']"
```

On a cluster whose compute nodes have no internet access, fill a cache on shared storage once from a login
node, then run with `offline`, so nothing tries the network:

```bash
# The same cache on the login node and the compute nodes:
export XDG_CACHE_HOME=/shared/project/cache
# On the login node, download the pinned pack release:
suMEDS-enrich --prefetch --rules MOVER
# On a compute node:
meds-extract-run spec=MOVER do_download=false input_dir=$RAW_INPUT_DIR output_dir=$MEDS_OUTPUT_DIR "overrides=['++stage_cfg.offline=true']"
```

Enrichment never overwrites what the ETL wrote: descriptions and `parent_codes` stay, and new parents are
appended after them. For MOVER it adds:

- **ICD-9-CM titles and ancestors** (`mover-icd9cm-diagnoses`): a diagnosis code
    `DIAGNOSIS//ICD//9CM//<code>` whose code has the shape of an ICD-9-CM code as MOVER writes it (three
    digits, `V` and two digits, or `E` and three digits, then an optional dotted extension) is looked up in
    suMEDS's versioned ICD-9-CM data. A code it finds gets its official title as `description`, and the
    code and its ancestors as `ICD9CM//…` parents, named in `parent_names`. On the full release every
    ICD-9-CM diagnosis code but fewer than 20, of 3,449, gets a title.
- **Same-dataset parents** (`mover-diagnosis-parents-in-dataset`): a diagnosis code also gets the nearest
    ICD-9-CM ancestor that is itself a diagnosis code of the build, for example `DIAGNOSIS//ICD//9CM//428`
    for `DIAGNOSIS//ICD//9CM//428.0`.
- **LOINC names**: the `LOINC//…` parents the ETL writes for lab codes are looked up in suMEDS's LOINC pack,
    which names them in `parent_names`.

Medications (EPIC medication ids), procedures and events (names) have no vocabulary code in MOVER and are
not enriched. On the full release, the enrichment raised the codes with a description from 90,293 to 93,741
and those with parent codes from 35,599 to 39,047, of 93,742 (`MOVER_EMR_only`: from 88,499 to 91,947 and
from 35,480 to 38,928, of 91,948; `sumeds_enrichment.coverage` in `metadata/dataset.json`). The same rules
work with `suMEDS … --rules MOVER` to build a privacy-masked code
catalog of the output.

## Billing codes and diagnosis history (opt-in)

Two tables of the release have no time and name no stay or surgery: `patient_coding`, the billing codes of
the patient's hospital encounters, and `patient_history`, the diagnoses in the patient's record. A code in
them describes the patient's whole record and can describe something that happened after any given surgery
(ICD-10-CM `D62`, acute posthemorrhagic anemia; ICD-10-PCS `5A1955Z`, ventilation for more than 96 hours).
The default spec, `MOVER`, leaves them out. The opt-in spec `MOVER_with_billing` adds them:

```bash
meds-extract-run spec=MOVER_with_billing output_dir=$MEDS_OUTPUT_DIR # with MOVER_AUTH set, as in Usage
meds-extract-run spec=MOVER_with_billing do_download=false input_dir=/path/to/EPIC_EMR/EMR output_dir=$MEDS_OUTPUT_DIR
```

It takes the same options as `spec=MOVER`, reads the same release, builds every event and code of the
default spec unchanged, adds the events below, and names the dataset `MOVER_with_billing` in
`metadata/dataset.json`. Build it into its own output directory.

> [!WARNING]
> Every event of the two tables sits at the **subject's last event** of any other kind in the build (lab,
> medication, measurement, discharge, ...), never without a time, and no event of the subject follows it. A
> prediction made before then does not see them; one made at that time sees all of them, including the
> codes of the stays it may be predicting. Use them to define phenotypes, cohorts and labels, not as
> features at earlier times. A code is the patient's, not a stay's: of the patients with several stays,
> nothing says which stay a code belongs to.

| Table and block                            | Code                                                                                             | Time                     |
| ------------------------------------------ | ------------------------------------------------------------------------------------------------ | ------------------------ |
| `patient_coding` `billing_code`            | `BILLING//ICD10CM//{REF_BILL_CODE}`, `BILLING//ICD10PCS//…`, `BILLING//CPT_HCPCS//…` (see below) | the subject's last event |
| `patient_history` `diagnosis_history_icd9` | `DIAGNOSIS_HISTORY//ICD//9CM//{diagnosis_code}` (rows with a code)                               | the subject's last event |
| `patient_history` `diagnosis_history_name` | `DIAGNOSIS_HISTORY//NAME//{dx_name}` (rows without a code)                                       | the subject's last event |

- **The subject's last event.** The spec extracts the events of the two tables without a time, as
    placeholders. Its first post-stage, `mover_time_at_last_event`
    ([`last_event.py`](src/MOVER_MEDS/last_event.py)), runs on the finished cohort and gives each of them the
    time of the subject's latest event of any other kind but `MEDS_BIRTH` (an estimate), then sorts the shard
    again, these events last at their time. As it reads the built data, the time includes every table the
    spec converts, the flowsheet measurements and the outpatient labs and medications after a stay among
    them, and stays right if a later version adds tables. A subject with no other timed event keeps none of
    these events (the stage logs how many); rows of patients outside the cohort are left out, and the
    pre-stage logs them. Do not skip the post-stage (`skip_stages=[mover_time_at_last_event]`): the events
    would stay static, visible at every time. These events have their own prefixes, so they are never
    confused with the visit diagnoses (`DIAGNOSIS//…`), which sit at the discharge of their own stay.
- **Code sets.** `REF_BILL_CODE_SET_NAME` `ICD-10-CM` (final diagnoses and external causes of injury) gives
    `ICD10CM`, and `ICD-10-PCS` `ICD10PCS`. The four CPT sources (inpatient, charge, coding and combined CPT
    codes) name no code set; their codes are CPT-4 and HCPCS Level II codes and give `CPT_HCPCS`. Another
    code set would keep its own name. The source (`SOURCE_KEY`, `SOURCE_NAME`) is not part of the code.
- **Repeats.** 39 % of the rows of `patient_coding` repeat another row exactly, and a code can come from
    several sources; MEDS-Extract merges identical events, so a patient has one event per code.
- **Descriptions.** An ICD-10 code takes the most frequent `NAME` of its rows (the CMS description), never
    `#NAME?`, a spreadsheet error the release writes for some names. A CPT or HCPCS code is described by its
    number only: its `NAME` is a revenue centre, not the code's description, and CPT descriptions are licensed
    (American Medical Association), so none is written. A history code takes the most frequent `dx_name` of
    its rows. The ICD codes name their vocabulary code as a parent (`ICD10CM//…`, `ICD10PCS//…`, `ICD9CM//…`), as
    the lab codes name their LOINC code; suMEDS's enrichment names them and adds their ancestors.
- **History rows without a code.** A quarter of the rows of `patient_history` have no `diagnosis_code`.
    Their names are mostly diagnoses without an ICD-9-CM code in EPIC (`COVID-19` among them), so they are
    kept, as `DIAGNOSIS_HISTORY//NAME//{dx_name}`, as the visit diagnoses without a code are, rather than
    dropped. They are long-tailed: on the full release 14,648 of the 24,965 names belong to one subject
    each, and the 719 names of 20 or more subjects hold 43 % of these events. Filter rare codes before use.

On the full release, `MOVER_with_billing` adds 1,499,905 events of 39,619 subjects, with 59,235 codes, and
leaves every event, code and split of the default build as it is. Every added event sits at a time the
subject already has an event at, so the number of distinct (subject, time) pairs does not change; no event of
the subject follows them, and no subject loses them for want of another timed event. The subject's last event
is a flowsheet measurement for 359 subjects and a hospital discharge for 1,102; for most it is a lab result, a
medication record or another event of the last stay or of later outpatient care. 11,877 subjects get them
more than a day after their last discharge (a median of 5.4 days after it), where placing them at the last discharge
would have put them before that later care.

| Code family                      | Events  | Subjects | Codes  |
| -------------------------------- | ------- | -------- | ------ |
| `BILLING//ICD10CM//…`            | 545,492 | 37,384   | 14,656 |
| `BILLING//ICD10PCS//…`           | 136,793 | 24,543   | 10,025 |
| `BILLING//CPT_HCPCS//…`          | 443,719 | 21,741   | 3,673  |
| `DIAGNOSIS_HISTORY//ICD//9CM//…` | 276,007 | 36,159   | 5,914  |
| `DIAGNOSIS_HISTORY//NAME//…`     | 97,894  | 27,987   | 24,967 |

The 2,033,948 rows of `patient_coding` give 1,126,004 events: 39 % of the rows are exact repeats, and
139,626 rows of 5,021 patients outside the cohort are left out; 346 rows are kept by repairing an MRN a
spreadsheet wrote in scientific notation (see [Data notes](#data-notes)). Of the 970,741 rows of
`patient_history`, 59,693 rows of 4,872 patients outside the cohort are left out. suMEDS names the vocabulary
codes and adds their ancestors: all but 136 of the ICD-10-CM codes, all but 13 of the ICD-10-PCS codes and all
but 79 of the history's ICD-9-CM codes get ancestors (as measured on the #8 build, with the same codes).

## Flowsheet measurements

MOVER's flowsheets hold what the EMR tables lack: ward vital signs (SpO2, pulse, respiratory rate, blood
pressure, temperature, pain), the minute-by-minute anaesthesia-machine data (ETCO2, FiO2, PEEP, airway
pressures, tidal and minute volume, volatile agents, gas flows), arterial-line pressures, intake and output
and more. They come in their own archive, `Epic_flowsheets_cleaned.tar.gz` (10.7 GB; 152 GB unpacked), not
in `EPIC_EMR.tar.gz`. Since version 0.5 the default spec, `MOVER`, converts them: they make up about nine
tenths of its events. `MOVER_EMR_only` leaves them out (see [Usage](#usage)).

The spec's second pre-stage, `mover_flowsheets` ([`src/MOVER_MEDS/flowsheets.py`](src/MOVER_MEDS/flowsheets.py)),
reads the archive where it is, without unpacking it, or its unpacked `flowsheets_cleaned/` folder, which is
faster. It looks in its option `archive`, then in `$MOVER_FLOWSHEETS`, then in `input_dir` and the three
folders above it, and stops the run, naming the paths it expected and `MOVER_EMR_only`, when it finds
nothing, rather than build without the measurements. With the download, the spec's download source fetches
the archive from MOVER's server next to `EPIC_EMR.tar.gz` and keeps it packed, at the top of the download
folder (the run's `input_dir`), where the pre-stage finds it. The spec pins its SHA-256 (`0fb69399…6d1e68`;
MOVER's MD5 is `c4f86c9618d07636ba69f1c27f25025a`), so another archive fails the download. The archive stays
in `$MEDS_OUTPUT_DIR/.meds_extract_run/raw_input` (or `download_dest_dir=`) after the run; a later run that
finds it there downloads nothing, but hashes it again (about a minute).

**What the pre-stage does.** `Epic_flowsheets_cleaned` is MOVER's raw flowsheet export with 8 of its 27
columns: an unnamed index, then `LOG_ID, MRN, FLO_NAME, FLO_DISPLAY_NAME, RECORD_TYPE, RECORDED_TIME, MEAS_VALUE, UNITS`. It has 1,440,918,933 rows in 19 files. Nothing in it was cleaned, and most of it is
repetition: every row of a hospital stay is repeated under each surgery of the stay, and the files repeat
each other's rows. The pre-stage streams the archive once and writes one row per distinct measurement, as
parquet shards that the spec's `flowsheets` table reads (`mover_flowsheets/flowsheets/part-<n>.parquet`):

1. It reads every column as text, strips names and values (about a third of the `FLO_NAME` values are
    padded), and parses `RECORDED_TIME` (`%Y-%m-%d %H:%M:%S`). It does not read `RECORD_TYPE` (pre-, intra- or
    post-operative, relative to the surgery the row is repeated under).
2. It leaves out some items. An item is `FLO_NAME` (the template), `FLO_DISPLAY_NAME` and `UNITS`; of the
    1,004 items, 553 are kept. The ones left out are:
    - **outcomes**: the `Complication/Disposition` template (`OR COMPLICATIONS`, `Disposition`), which
        records what happened after the surgery;
    - **free text**: 37 items of `Observations`, comments and attestation comments;
    - **computed summaries**: `Custom Formula Data` Min/Max Systolic/Diastolic, which EPIC computes from the
        blood pressures that are converted anyway (238 million rows; the stage option
        `keep_formula_summaries: true` keeps them);
    - **rare items**: 408 items recorded for fewer than 100 surgeries (`min_surgeries`).
3. It splits a blood pressure written `systolic/diastolic` (`120/80`) into its two parts. Only items whose
    display name is a blood pressure are split (`BP`, `NIBP`, `Arterial Line BP (ART)`, `BP-ART A-line`), so a
    train-of-four count such as `4/4` is not. A negative part is a placeholder and is dropped (472,530 parts).
4. It deduplicates per patient, item, part, time and value. The repeats span the files, so the rows are
    first hash-partitioned by patient into 64 buckets on disk (`n_buckets`), and each bucket is
    deduplicated on its own. Memory is bounded by a bucket, not by the archive. Of the 1,286,563,387 rows of
    the kept items, 256,997,122 (20 %) are distinct.
5. It classifies the values. A number becomes the event's `numeric_value`. A text value recorded for at
    least 20 patients (`min_value_patients`) is a category and goes into the code, unless it is a date or a
    time of day (dates are shifted per patient). A rarer text is the event's `text_value` if it starts like a
    number, a comparison, a date or a time (`20 G`, `<5`, `03/14/21`, `08:30`). Any other rare text is free
    text and is dropped (21,746 values).

The stage logs aggregate counts only. It writes them to `flowsheets_summary.json`, with per-item counts and
the reason an item was left out in `flowsheet_items.parquet`, next to the shards. It reruns nothing when its
output already holds the shards of the same archive and options; with the option `cache_dir` (or
`$MOVER_FLOWSHEETS_CACHE`) the shards live outside the run's output directory, so that runs after the first
do not stream the archive again. They can also be built once on their own:
`python -m MOVER_MEDS.flowsheets Epic_flowsheets_cleaned.tar.gz $CACHE_DIR`. The thresholds are the stage's
options in the spec's `etl.pre_stages` entry; to change them, run a copy of the spec by its path.

| Table and block                     | Code                                                                            | Time            | Value                                                                           |
| ----------------------------------- | ------------------------------------------------------------------------------- | --------------- | ------------------------------------------------------------------------------- |
| `flowsheets` `measurement`          | `MEASUREMENT//{FLO_NAME}//{FLO_DISPLAY_NAME}//{UNITS}`                          | `RECORDED_TIME` | the number; a rare text that starts like a number, date or time in `text_value` |
| `flowsheets` `measurement_part`     | `MEASUREMENT//{FLO_NAME}//{FLO_DISPLAY_NAME}//{SYSTOLIC or DIASTOLIC}//{UNITS}` | `RECORDED_TIME` | the part of the blood pressure                                                  |
| `flowsheets` `measurement_category` | `MEASUREMENT//{FLO_NAME}//{FLO_DISPLAY_NAME}//{MEAS_VALUE}`                     | `RECORDED_TIME` |                                                                                 |

- **Units.** `{UNITS}` is the recorded unit, or `UNK`. An item that EPIC stores without a unit gets the
    unit it is known to be in as its code's `unit`, while the code keeps `UNK`, so that suMEDS can normalise
    it: temperature in °F, weight in ounces (the median is about 2,660), height in inches, pulse and heart
    rate in beats and respiratory rate in breaths per minute, the parts of a blood pressure in mmHg, and a
    unit the display name gives (`MAP (mmHg)`, `Exhaled TV (ml)`). No value is converted.
- **Values as recorded.** No implausible value is removed: a device heart rate of 0 and an FiO2 of 101
    stay. Units are spelled as recorded (`ml` and `mL`, `cmH20` and `cmH2O`); `sumeds_link_unit_siblings`
    links the spellings of one item through their common stem.
- **Templates.** The same measurement under two templates is two codes: SpO2 under `Vital Signs` (ward
    charting) and under `Devices Testing Template` (the anaesthesia machine, once a minute).
- **No `operation_id`.** The release repeats a stay's rows under each of its surgeries, so a row's `LOG_ID`
    says which surgeries the row was exported for, not which one it belongs to.
- **Inside and outside the stays.** 98.1 % of the events lie within a hospital stay of the patient, mostly
    the anaesthesia machine's minutes and the ward vitals. The other 1.9 % (4.9 million) lie before, between
    or after the stays: clinic visits before a surgery and visits after it. They are few, but they lengthen
    the records (see below). Rows of patients outside the cohort would have no `subject_id` and be left out;
    on the full release there are none.

On the full release, the flowsheets give 256,975,376 events of 38,746 of the 39,683 subjects, with 1,675
codes, next to the 26.5 million events of the EMR tables:

| Kind                                      | Events      |
| ----------------------------------------- | ----------- |
| numbers (`measurement`)                   | 229,865,572 |
| blood-pressure parts (`measurement_part`) | 17,376,357  |
| categories (`measurement_category`)       | 8,744,074   |
| texts (`measurement`, `text_value`)       | 989,373     |

The anaesthesia machine's `Devices Testing Template` holds 221 million of them (86 %), `Vital Signs` 20
million and `CCP Vital Signs` 4.7 million. 144 items have categories, 1,198 codes in all. The flowsheets
lengthen the subjects' records: against the EMR tables alone, the median time from a subject's first to last
event (`MEDS_BIRTH` left out) rises from 4.4 to 31.0 days (the quartiles from 1.6 and 33.4 to 10.0 and 77.5
days), the share of subjects followed for more than 30 days from 26 % to 51 %, and for more than a year from
8.4 % to 9.0 %.

**Run time, memory and disk.** On a laptop with 10 cores and 24 GB of memory, the pre-stage read the
archive in 8 to 10 minutes and finished in 9 to 11 (two runs), with a peak memory footprint of 9.5 GB. Its
buckets peak at about 2 GB on disk and are deleted at the end; the shards take 548 MB. The whole default
ETL, enrichment included, took about 13 minutes from shards already built (`cache_dir`), with at most 7.2 GB
of memory in any one process; the output's `data/` takes about 770 MB.

## What is not included

- **SIS (`sis_emr.tar.gz`):** a separate cohort whose ids are surgeries, not patients, with no link to EPIC,
    dates shifted independently, no outcomes, and a ventilator table truncated at Excel's row limit; a
    separate `MOVER_SIS` ETL is on hold in [#6](https://github.com/HowieRosier/MOVER_MEDS/pull/6).
- **Waveforms:** raw signals belong outside MEDS.
- **`EPIC_patient_measurments.tar.gz`:** not needed, as `Epic_flowsheets_cleaned.tar.gz` holds the same rows
    with the useful columns.
- **Columns left out on purpose:** `ORDER_STATUS_NM` (the order's final state, so it leaks), free text (the
    LDA description and site, `NOTE_TEXT`), redundant columns, and the lab `Abnormal Flag`, which can mostly
    be derived from the value.

## Modelling choices and caveats

- **Subjects are the patients of `patient_information`**, the table with one row per surgery that defines
    the cohort: 39,683 subjects on the full release. The table writes 39,685 distinct `MRN`s, the EPIC
    patient count of the dataset paper, but 2 patients under two spellings each, both in scientific notation
    (their intact `MRN` occurs in other tables only; see [Data notes](#data-notes)). Every subject has events,
    a sex and a birth, and is in one of
    the splits, which MEDS-Extract draws at random (31,746 train, 3,968 tuning, 3,969 held-out subjects). The
    seven tables name 44,121 distinct patients (with the ids in scientific notation repaired); the rows of the
    4,438 who are not in `patient_information` have no demographics and no hospital stay, and are left out:
    15,787 rows of `patient_visit`, and none of the other tables. The pre-stage logs these counts on every
    run.
- **Hospital stays.** MOVER has no stay identifier; a stay is a patient and an admission time
    (`HOSP_ADMSN_TIME`): 52,388 stays on the full release. `patient_information` repeats the stay on every
    surgery row. Fewer than 20 stays have rows that disagree on the discharge (time, disposition or length
    of stay), none ends before it starts and none overlaps an earlier stay of its patient. A stay whose rows
    disagree gets one discharge event per version; a stay without a discharge time gets no stay events (a
    stay needs both ends, so that it is never left open). The build has 52,386 `HOSPITAL_ADMISSION` and
    52,388 `HOSPITAL_DISCHARGE//…` events.
- **Surgeries.** A surgery is a `LOG_ID` of a patient: 64,357 surgeries in the 65,728 rows of
    `patient_information` (a surgery can have several rows). They carry 64,354 distinct `LOG_ID`s, the dataset
    paper's surgery count: fewer than 20 `LOG_ID`s appear with more than one patient, and each of those rows
    gives its own events. No surgery names more than one stay.
- **Surgeries without an operating-room time.** The events of a surgery itself (`PRIMARY_PROCEDURE//…`,
    `PATIENT_CLASS//…`, `ASA//…`, `HEIGHT`, `WEIGHT`) sit at its entry to the operating
    room, `IN_OR_DTTM`. 6,558 rows of `patient_information`, 6,402 surgeries (about a tenth), have none. Most
    of them look like real procedures outside the main operating-room log rather than cancellations: about
    95 % have medication records. Their events sit at the start of anesthesia, `AN_START_DATETIME`, where the
    row has one (1,228 surgeries), else at 23:59:59 of `SURGERY_DATE` (5,174 surgeries), a date that every
    row has (always at 00:00) and that falls on the day of `IN_OR_DTTM` in 99.7 % of the rows that have both;
    the end of the day, so that nothing is placed before it could be known. That time is capped at the
    discharge of the surgery's stay: 1,914 of these 5,174 surgeries' patients were discharged before the end
    of that day (same-day outpatient surgeries, a median of 7 hours before it), and their events sit at the
    discharge instead; the other 3,260 stay at the end of the day. The `text_value` of these events says which
    time they took: `ANESTHESIA_START`, `SURGERY_DATE_END_OF_DAY` or `SURGERY_DATE_AT_DISCHARGE`. So no event
    timed by a fallback lies after the discharge of its stay; only fewer than 20 surgeries, whose recorded
    entry to the operating room follows their discharge by less than a day, have events after it. `OR_IN` and
    `OR_OUT` mark only the operating-room times the release has, and `ANESTHESIA//START` and
    `ANESTHESIA//END` only its anesthesia times. `ANESTHESIA_TYPE//…` belongs to the anesthetic, so it sits at the
    start of anesthesia; a surgery without one has it at the entry to the operating room (`text_value`
    `OR_ENTRY`), else at the capped end of `SURGERY_DATE` like the other events. So 7,311 surgeries without
    an anesthesia start now have their anesthesia type (64,357 events, from 57,046).
- **Patient class.** `PATIENT_CLASS//…` is `PATIENT_CLASS_NM`, recorded per surgery and never missing:
    `Inpatient Admission` (27,841 rows), `Hospital Outpatient Surgery` (23,844) and `Hospital Inpatient Surgery`
    (14,043). It sits at the surgery's time, as it can change during a stay: 1,599 of the 52,388 stays have
    rows with more than one.
- **Births are derived from ages.** MOVER has no birth date: `BIRTH_DATE` holds the patient's age in whole
    years, capped at 90 by the dataset's authors. `MEDS_BIRTH` is the patient's first admission with an age,
    minus (that age + half a year), in 365.25-day years, the middle of the year of age, as eICU-MEDS and
    SICdb-MEDS derive it; the smallest age is taken where the rows of that admission differ. It is uncertain
    by half a year, and by more for patients at the cap. There is no separate age event: the age at any event
    follows from `MEDS_BIRTH`.
- **Deaths are in-hospital only.** `MEDS_DEATH` is a hospital discharge disposition of `Expired` or
    `Coroner`, placed at the hospital discharge, the only time MOVER gives for it. MOVER links no death
    registry, so a subject without `MEDS_DEATH` is not known to be alive. The full release has 431
    `MEDS_DEATH` events, each at its stay's discharge time; fewer than 20 subjects have one on two stays.
    The paper's 1.6 % mortality (1,023 deaths in its Table 4) equals the number of `patient_information`
    rows, not stays, with these dispositions. Two other records point to a death, and both were checked
    against the label: of the 46 stays with a postoperative complication record of `Death`, fewer than 20
    have another disposition (`Home Routine`, `Home Healthcare IP Admit Related`, `Skilled Nursing Facility`,
    dispositions of living patients); of the 41 stays with a surgery of ASA class 6 (a brain-dead organ
    donor), fewer than 20 have another disposition (`Hospice Facility`). No stay is in both groups with
    another disposition. `MEDS_DEATH` is read from the disposition only.
- **Dates without a time of day are placed at the end of their day** (23:59:59), the latest time they can
    stand for, so that nothing is placed before something it may have followed (OMOP-MEDS's rule for an
    event without a datetime). `ORDERING_DATE`, `START_DATE` and `END_DATE` of `patient_medications` are
    dates: every value is at 00:00:00. A line, drain or airway placed or removed at exactly 00:00 is taken
    to be a date too, and its event carries the `text_value` `MOVED_TO_END_OF_DAY`: 25,174 of 228,680
    placements and 7,423 of 220,151 removals on the full release. A placement of that kind sits at the
    removal instead, when the removal has a time later that day. A true 00:00 is moved as well; it cannot be
    told apart. On the full release no code family of 1,000 events or more has more than 5 % of its events
    at 00:00:00 (`MEDICATION_ADMINISTRATION` has the largest share, 0.93 %).
- **Records without a time are placed at the discharge of their stay**: the visit diagnoses, the
    postoperative complication records and the ICU flag describe a whole stay or surgery. They are known at
    the stay's end, not at the surgery. Rows whose surgery finds no stay with a discharge time are dropped:
    6,207 of 203,470 `patient_visit` rows and 18,558 of 203,945 complication rows (after the rows of
    patients outside the cohort). Nearly all of them belong to surgeries that are in no row of
    `patient_information`: 5,891 of the visit rows to 1,989 surgeries (a `LOG_ID` of a patient) that occur in
    none of the tables with a time either, and 18,471 of the complication rows, nearly all of them to the
    surgeries described in [Data notes](#data-notes). The others, 316 visit rows and 87
    complication rows, belong to fewer than 20 stays with an admission but no discharge time. The ICU flag
    is recorded per surgery; on the full release the surgeries of a stay agree on it (52,386
    `ICU_ADMISSION_FLAG//…` events, one per stay with an admission).
- **Labs are timed at the specimen collection** (`Collection Datetime`): MOVER gives no result time, so a
    result appears before it was known.
- **Categorical values are stripped.** A value that becomes part of a code loses the blanks around it, and
    is `UNK` where it is missing or blank. The release pads some values: `PRIMARY_ANES_TYPE_NM` in 4,957
    rows, `PRIMARY_PROCEDURE_NM` in 31 and `SMRTDTA_ELEM_VALUE` in 259. The two columns the spec compares with
    fixed texts, `DISCH_DISP` (the death) and `Element_abbr` (the free-text note), are compared as recorded;
    they have no padded values, and the pre-stage stops the run if a release has some. A diagnosis without a
    code (`diagnosis_code` missing or blank) is identified by its name.
- **Free text stays out of the codes.** The complication element `Other` is a free-text note: its text is the
    event's `text_value`, and the code is `POSTOP_COMPLICATION//Other`. The diagnosis name a visit records,
    which varies for one ICD-9-CM code, is the `text_value` of its diagnosis event.
- **Dates are shifted per patient.** The dataset's authors shifted every patient's dates by a random number
    of days, the same for all of that patient's records: intervals within a patient are kept, calendar dates
    across patients are not comparable (Samad et al. 2023, "Deidentification and HIPAA compliance"; the
    paper does not say by how many days).
- **Times after the release date are missing.** A time later than the release date (2024-01-20, the date of
    the archive) cannot have been observed, so the spec treats it as missing in every time column it reads:
    it times no event, and the rules that combine times treat it as any missing time (a stay needs both ends;
    an order starts at the later of its start and ordering dates). The pre-stage logs, per time column, how
    many values that is. On the full release they are the placeholder removal times of lines, drains and
    airways and a few planned ends of medication orders (see [Data notes](#data-notes)).
- **Not extracted.** `patient_history` (`mrn`, `diagnosis_code`, `dx_name`: all diagnoses in the patient's
    record, with no time and no surgery) and `patient_coding` (billing codes, with no time and no surgery),
    which only the opt-in spec `MOVER_with_billing` converts (see
    [Billing codes and diagnosis history (opt-in)](#billing-codes-and-diagnosis-history-opt-in)).
    In the tables that are read: `PATIENT_CLASS_GROUP` (a coarser grouping of `PATIENT_CLASS_NM`, which is
    read), `DISCH_DISP_C` and `ASA_RATING` (the numeric class of `DISCH_DISP` and the name of
    `ASA_RATING_C`, both of which are read); the encounter types (`ENC_TYPE_C`, `ENC_TYPE_NM`);
    `ORDER_CLASS_NM`, `DISPLAY_NAME`, `ORDER_STATUS_NM` and `RECORD_TYPE` of the medications;
    `Reference Range` and `Abnormal Flag` of the labs; the free-text
    columns of `patient_lda` (`description`, `properties_display`, `site`); `NOTE_TEXT` of the procedure
    events (free text, filled in 210 of 640,223 rows); and `Element_Name` and `CONTEXT_NAME` of the
    complications.

## Data notes

Properties of the release, measured on the full archive (MD5 above) and its build:

- **Ids in scientific notation.** Every `MRN` and `LOG_ID` is a 16-character lowercase hex string. Some
    look like numbers, all digits or digits, `e`, digits, and a spreadsheet rewrote those in scientific
    notation in some tables: `d.ddE+dd` or `d.dddddE+dd` (3 or 6 significant digits, sometimes without a
    trailing zero), both forms across the tables and within one. `patient_labs` and `patient_medications`
    write every id intact, `patient_visit` its patient ids. The seven tables the ETL reads hold 37 `MRN` and
    69 `LOG_ID` spellings in scientific notation. Each is the spreadsheet's spelling, `f"{float(v):.{k}E}"`,
    of an intact id `v` found elsewhere in the release. The pre-stage repairs a spelling to the intact id of
    the same kind that it matches, or, where several match, to the one the row's other id is linked to on an
    intact row: all 37 `MRN`s and 68 of the `LOG_ID`s, on 76 rows of `patient_information`, 498 of
    `patient_lda`, 619 of `patient_procedure events`, 53 of `patient_visit` and 249 of
    `patient_post_op_complications`. One `LOG_ID` spelling stands for the surgeries of two patients and is
    repaired per patient, as a surgery is found through its `LOG_ID` and its patient; one matches no intact
    id and stays as written. Every repaired (`LOG_ID`, `MRN`) pair occurs intact elsewhere in the release.
    Without the
    repair, 2 patients were split into 2 subjects each, 16,714 rows of 24 patients of the cohort were left
    out as rows of patients outside it (9,776 of `patient_labs`, 6,809 of `patient_medications`, 75 of
    `patient_visit`, 44 of `patient_post_op_complications`, fewer than 20 of `patient_lda`), 286 visit and
    complication rows found no stay, and 332 events had an `operation_id` in scientific notation. MOVER's
    crosswalk `EPIC_MRN_PAT_ID.csv` is damaged the same way, does not repair them and is not read.
- **Surgeries that `patient_information` does not have.** 3,419 `LOG_ID`s of 1,972 patients of the cohort
    occur in `patient_labs`, `patient_medications`, `patient_lda` or `patient_procedure events` (with the
    ids in scientific notation repaired) but in no row of `patient_information`. Their rows are 7.8 % of the
    lab rows, 9.1 % of the medication rows, 9.3 % of the line, drain and airway rows and 6.9 % of the
    procedure-event rows, and they are converted like the other rows of their patients. By its first
    record, such a surgery lies within a stay of the same patient in 554 cases, within a day of one in 595,
    and more than a day from every stay in 2,270; of the surgeries in `patient_information` that have rows
    in these tables, 98 % lie within a stay or within a day of one. Grouped per patient, the rows outside
    every stay form 2,393 episodes of 1,779 patients (rows more than two days apart start a new episode),
    1,743 of them with events of an anesthesia record, nearly all starting in 2018 or 2019 (in shifted
    dates). The release gives no admission, discharge or disposition for these episodes, so the build has
    no `HOSPITAL_ADMISSION`, `HOSPITAL_DISCHARGE//…` or `MEDS_DEATH` event for them and no events of the
    surgeries themselves (`PRIMARY_PROCEDURE//…`, `ASA//…` and the other surgery events), and their
    complication records are dropped (see [Modelling choices and caveats](#modelling-choices-and-caveats)).
- **Length of stay.** `LOS`, the `numeric_value` of `HOSPITAL_DISCHARGE//…`, is a whole number of days and
    lies within one day of the time from `HOSP_ADMSN_TIME` to `HOSP_DISCH_TIME` (both for 100.00 % of the
    discharge events, rounded): it equals the whole days elapsed for 84.52 % of them and the days rounded up
    for 15.53 % (a stay of an exact number of days counts in both).
- **Height and weight.** `HEIGHT` is written in feet and inches (`5' 7`, `5' 7.5`) and `WEIGHT` in ounces,
    EPIC's unit (MOVER's documentation: "grams (for SIS dataset) or ounces (for EPIC dataset)"). A height in
    another form, such as the placeholder `9' .999`, gives no value. After conversion, 100.00 % (rounded) of
    the 61,994 weights lie between 20 and 300 kg and 99.98 % of the 51,504 heights between 120 and 230 cm.
- **Removal times in 2057 and 2058 are a placeholder.** 3,839 values of `patient_lda.removal_instant` (2,211
    lines, drains and airways of 1,213 patients) have the two-digit year 57 or 58: they fall between November
    2057 and November 2058, while nearly all other times of the release lie in 2017 to 2023. They are no removal
    times but one fixed value shifted with each patient's dates: all of them are at 17:46 (the other removals
    spread over all 1,440 minutes of the day), every patient with two or more of them has them at one and the
    same time, and the patients' dates spread evenly over about a year, as a random shift per patient spreads
    one date. Nor are they mistyped years: the removal minus a whole number of years (36 to 44) lies within 30
    days after the placement for at most 3.1 % of them. Their lines were placed in 2017 to 2019, and their
    share is highest among devices that often stay in at discharge (dialysis fistulas and grafts, stents,
    gastrostomies, suprapubic catheters, ostomies). MOVER's documentation does not describe them. They lie
    after the release date, so they are missing: their lines keep their `LDA//START` event and have no
    `LDA//END` (1,991 events, 0.9 % of the removals).
- **Medication order ends years ahead.** Fewer than 20 values of `END_DATE` lie more than ten years after their
    order's start, on orders with the status `Sent`: planned ends of open orders, not stops that happened. They
    lie after the release date, so these orders have no `MEDICATION//END` event.
- **Starts before birth.** Fewer than 20 `START_DATE` values lie before their subject's `MEDS_BIRTH`. The order
    start is the later of `START_DATE` and `ORDERING_DATE`, and none of those lies before the birth.
- **Operating room times.** Fewer than 20 surgeries have an `OUT_OR_DTTM` before their `IN_OR_DTTM`; both
    events are kept as recorded.
- **Two-digit years.** `patient_information`, `patient_lda` and `patient_procedure events` write their times
    as `%m/%d/%y %H:%M`; `patient_labs` and `patient_medications` as `%Y-%m-%d %H:%M:%S`. All are parsed
    strictly: a value in another layout stops the run instead of dropping the row.

## Testing

The release cannot be used in CI, so [`tests/conftest.py`](tests/conftest.py) writes a tiny, fully synthetic
input with the release's file names, headers and quirks (two-digit years, a surgery's rows repeated, a
`LOG_ID` on two patients, dates without a time of day, heights in feet and inches, weights in ounces, padded
values, a patient missing from `patient_information`; `tests/test_ids.py` adds ids in scientific notation),
and a synthetic `Epic_flowsheets_cleaned.tar.gz` next to it:

- [`tests/e2e_synthetic_test.py`](tests/e2e_synthetic_test.py) runs `meds-extract-run spec=MOVER_EMR_only`
    over it, pre-stage included, without the enrichment stage, and checks the events, times, values,
    identifiers and code metadata of the EMR tables;
- [`tests/test_pre_MEDS.py`](tests/test_pre_MEDS.py) runs the pre-stage's doctests and checks its side
    tables and each check that stops a run;
- [`tests/test_ids.py`](tests/test_ids.py) checks the repair of ids in scientific notation (both forms, ids of
    all digits and of digits, `e`, digits, ambiguous spellings, a spelling that would stand for two
    patients), and runs the ETL over the synthetic input with a made-up patient whose ids are rewritten that
    way;
- [`tests/test_config.py`](tests/test_config.py) checks that the spec loads, that the pre-stage and its side
    tables are wired, that every event describes its codes, that no event time is a bare date column and that
    every time column is missing after the release date, the columns being those the pre-stage counts;
- [`tests/test_download.py`](tests/test_download.py) serves synthetic archives from a local stand-in for
    MOVER's download server, behind HTTP Basic credentials, and checks the download of the default spec (only
    the EMR tables are unpacked, the flowsheet archive stays packed where the pre-stage finds it, a second
    run fetches nothing, a wrong archive or wrong credentials fail) and of `MOVER_EMR_only` (the EMR archive
    only), and the ETL run from the download;
- [`tests/test_opt_in_specs.py`](tests/test_opt_in_specs.py) checks that `MOVER_with_billing` and
    `MOVER_EMR_only` are what `scripts/write_opt_in_specs.py` writes from the default spec, that exactly the
    three specs are registered, that `MOVER_EMR_only` is the default spec without the flowsheet block,
    pre-stage and archive, and that `MOVER_with_billing` is the default spec with the billing blocks, its
    pre-stage option and post-stage;
- [`tests/test_with_billing.py`](tests/test_with_billing.py) runs `MOVER_with_billing` and the default spec
    over the same input, and checks that the billing and history events sit at each subject's last event of
    any other kind, a later flowsheet measurement included, never without a time, with no event after them,
    that CPT and HCPCS codes get no description, and that every other event and code is the default build's;
- [`tests/test_last_event.py`](tests/test_last_event.py) runs the post-stage `mover_time_at_last_event` on
    synthetic shards: placement, a subject without another timed event, the order and schema of a rewritten
    shard, a second run, and the log line;
- [`tests/test_flowsheets.py`](tests/test_flowsheets.py) runs the flowsheet pre-stage's doctests and runs it
    over a synthetic archive with the layout and quirks of `Epic_flowsheets_cleaned.tar.gz` (a header with
    padded names, CRLF line ends, padded values, `n/n` blood pressures with negative placeholders, rows
    repeated under two surgeries of a stay and across files, outcome, free-text, computed and rare items, rare
    free text, a date, a time that does not parse), from the archive and from its unpacked folder, and checks
    the shards, the counts, the reuse of a finished build and that a read error names no value;
- [`tests/test_measurements.py`](tests/test_measurements.py) runs the default spec (with flowsheet thresholds
    for a handful of patients) and `MOVER_EMR_only` over the synthetic release and archive, and checks the
    measurement events, their units and descriptions, that every other event is the `MOVER_EMR_only` build's,
    and that the default spec stops with an error that names the expected paths and `MOVER_EMR_only` when
    it finds no flowsheet archive;
- [`tests/test_release_date.py`](tests/test_release_date.py) adds made-up rows with times after the release
    date, in every time column, to the synthetic input, and checks that they time no event, that the rest of
    their rows and every other event stay as they were, and that the pre-stage counts them;
- [`tests/test_unit_component.py`](tests/test_unit_component.py),
    [`tests/test_sumeds_rules.py`](tests/test_sumeds_rules.py) and
    [`tests/test_run_with_enrichment.py`](tests/test_run_with_enrichment.py) are suMEDS's shared contract
    tests (`sumeds.testing.contracts`, see suMEDS's
    [Testing an ETL](https://github.com/rvandewater/suMEDS/blob/main/docs/testing.md)). They check the codes
    that end in a unit, the rules, the post-stage order, and the enrichment against a tiny local ontology
    source, offline, including its soft failure, `suMEDS-enrich` retry and `strict`.

The [Synthetic ETL workflow](.github/workflows/synthetic-etl.yaml) also generates raw files from the spec
with [MESSY-synth](https://pypi.org/project/MESSY-synth/) and runs the ETL over them. MESSY-synth writes the
four side tables and the flowsheet table itself, so the workflow skips both pre-stages
(`skip_stages=[mover_side_tables,mover_flowsheets]`), as eICU-MEDS skips its own on generator data. All of these check the spec's mechanics, not its agreement with
the real release; never commit raw data or MEDS output derived from it.

```bash
uv sync --group dev
uv run pre-commit install
uv run pytest tests/ -v
uv run pre-commit run --all-files
```

## Summary statistics

[`scripts/summary_stats.sh`](scripts/summary_stats.sh) writes a
[meds_summary_stats](https://github.com/Medical-Event-Data-Standard/meds_summary_stats) fingerprint of the
MEDS dataset this ETL builds from the full release to `tests/regression/full_summary_stats.json`: subject,
event and measurement counts, digests of the code vocabulary, per-subject, value and time distributions,
code-metadata coverage, the splits and the schema. The tool names no code and reports no cell of fewer than
20 subjects and no minimum or maximum. Committed next to the ETL, its diff shows what an ETL change did to
the output.

**No baseline is committed yet.** A fingerprint of the full MOVER release still holds values from 1 to 19,
for example the lower quantiles of the number of patients per code (most codes are rare), and whether it
may be published under the MOVER data use agreement has not been decided. Until then the baseline stays
with the data. Make one, or check a build against it, where the data lives:

```bash
# Build the release with this checkout, then summarize it
scripts/summary_stats.sh full --input-dir $RAW_INPUT_DIR
# Or summarize a build of this checkout you already have
scripts/summary_stats.sh full --meds-dir $MEDS_OUTPUT_DIR
```

Both write the baseline, after printing how the statistics changed against the one they replace, if any,
and refuse a build whose enrichment failed (finish it with `suMEDS-enrich` first). Add `--compare` to check
a build without writing anything; it exits 1 when [`tests/regression/policy.yaml`](tests/regression/policy.yaml)
flags an error. The [Summary stats workflow](.github/workflows/summary-stats.yaml) warns when a pull request changes
`src/` without regenerating the baseline. A MEDS-Extract, suMEDS or polars upgrade can also move the output,
so check it with `--compare`.

## Releasing

The version is static in `pyproject.toml`, as in the other MEDS ETLs, and every build stamps it into
`metadata/dataset.json` (`dataset_version`). A release bumps it with `uv version --bump minor|patch|major`
(a change in the output is a minor bump before 1.0), commits it, and pushes a tag of exactly that version,
with no `v` prefix; the first release tags the version `pyproject.toml` holds. The
[Publish workflow](.github/workflows/python-build.yaml) refuses a tag that differs from `pyproject.toml`,
publishes the version to PyPI through a [PyPI trusted publisher](https://docs.pypi.org/trusted-publishers/)
(set it up once before the first release, see
[the template's instructions](https://github.com/Medical-Event-Data-Standard/ETL_MEDS_Template#pypi); before
the project exists on PyPI, as a pending publisher) and creates a signed GitHub release. Optionally archive
releases on
[Zenodo](https://docs.github.com/en/repositories/archiving-a-github-repository/referencing-and-citing-content)
for a citable DOI, and update `CITATION.cff`.

This repository was generated from the
[ETL_MEDS_Template](https://github.com/Medical-Event-Data-Standard/ETL_MEDS_Template) copier template; run
`uvx copier update` (with a clean git tree) to pull in template improvements.

## Breaking changes

Each release that changes the output (codes, columns, values) gets an entry here, newest first: what changed,
from which version, and how to migrate (an old → new code mapping or regex).

### 0.5.0

No release was published before 0.5.0, so this entry compares with builds of the repository at 0.4.0.

- **The default spec converts the flowsheet measurements.** `spec=MOVER` now also reads
    `Epic_flowsheets_cleaned.tar.gz` and adds 256,975,376 `MEASUREMENT//…` events (see
    [Flowsheet measurements](#flowsheet-measurements)): the build has about ten times the events, the
    subjects' follow-up lengthens (median first-to-last event from 4.4 to 31.0 days; 283.4 million events instead of 26.3 million), the download is about 11.8 GB
    instead of 1.1 GB, and the build takes longer and uses more memory (see [Usage](#usage)). Without the
    archive the run stops; `spec=MOVER_EMR_only` builds the 0.4 content (with the other changes below).
- **Medication administration codes name the route.** `MEDICATION_ADMINISTRATION//{MEDICATION_ID}//{MAR_ACTION_NM}//{DOSE_UNIT_NM}`
    is now `MEDICATION_ADMINISTRATION//{MEDICATION_ID}//{MAR_ACTION_NM}//{MED_ROUTE_NM}//{DOSE_UNIT_NM}`
    (`UNK` where the route is missing: 9,286 events on the full release, of 122 routes). The distinct
    administration codes grow from 26,138 to 34,637, as 1,099 of the 3,960 medications are given by more than
    one route. To map a new code to the old one, drop its fourth `//`-separated part (the parts are counted
    from `MEDICATION_ADMINISTRATION`); several new codes can map to one old code.
- **Surgeries without an operating-room time** now have their `PRIMARY_PROCEDURE//…`, `ASA//…`, `HEIGHT`
    and `WEIGHT` events, at the start of anesthesia or the end of
    `SURGERY_DATE`, capped at the stay's discharge, with a `text_value` that says so (`ANESTHESIA_START`,
    `SURGERY_DATE_END_OF_DAY`, `SURGERY_DATE_AT_DISCHARGE`). `PATIENT_CLASS//…` is a new code family, at the
    same time. `ANESTHESIA_TYPE//…` stays at the start of anesthesia; surgeries without one now have it too,
    at the entry to the operating room (`text_value` `OR_ENTRY`) or the capped end of `SURGERY_DATE`.
- **Ids a spreadsheet rewrote in scientific notation are repaired** (see [Data notes](#data-notes)): 2
    fewer subjects, rows recovered, and `subject_id`s, and with them the splits, renumbered.
- **New specs; opt-in billing codes and diagnosis history.** `MOVER_with_billing` adds `BILLING//…` and
    `DIAGNOSIS_HISTORY//…` events at each subject's last event; `MOVER_EMR_only` leaves the measurements out.
    `metadata/dataset.json` records the version as `EPIC_EMR-2024-01-20:0.5.0`.

## Citation

If you use this ETL, please cite the MOVER dataset paper, as the MOVER site asks of every user of the data:

```bibtex
@article{samadMOVER2023,
  author = {Samad, Muntaha and Angel, Mirana and Rinehart, Joseph and Kanomata, Yuzo and Baldi, Pierre and Cannesson, Maxime},
  title = {{Medical Informatics Operating Room Vitals and Events Repository (MOVER)}: a public-access operating room database},
  journal = {JAMIA Open},
  year = {2023},
  volume = {6},
  number = {4},
  pages = {ooad084},
  doi = {10.1093/jamiaopen/ooad084},
  url = {https://doi.org/10.1093/jamiaopen/ooad084}
}
```

See also [`CITATION.cff`](CITATION.cff), which cites this ETL and lists the paper under `references`.
