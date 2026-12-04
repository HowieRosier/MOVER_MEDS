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

This pipeline extracts the EPIC EMR dataset of [MOVER](https://mover.ics.uci.edu/), the Medical Informatics
Operating Room Vitals and Events Repository of the University of California, Irvine (UCI) Medical Center,
into the [MEDS format](https://medical-event-data-standard.github.io/). MOVER holds the records of adult
patients who had surgery at the UCI Medical Center. Its EPIC dataset, the part recorded in the EPIC EHR
system, which the center used from 2017 to 2022, holds 39,685 patients and 64,354 surgeries
([Samad et al. 2023](https://doi.org/10.1093/jamiaopen/ooad084)). MOVER's other EHR dataset (SIS) is
converted by a second spec into a separate MEDS dataset, `MOVER_SIS` (see
[MOVER_SIS: the SIS EMR](#mover_sis-the-sis-emr)); the EPIC patient measurements table and the waveforms are
not converted. The package was built from the
[ETL_MEDS_Template](https://github.com/Medical-Event-Data-Standard/ETL_MEDS_Template) and uses the
config-only layout of [MEDS-Extract](https://github.com/mmcdermott/MEDS_extract) with one small pre-stage,
and [suMEDS](https://github.com/rvandewater/suMEDS) enriches its code metadata.

## Usage

MOVER's download server needs the credentials MOVER sends once its data use agreement is signed (see
[Dataset access](#dataset-access)). With them, one command downloads the release and converts it:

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

If you already have the archive (or downloaded it with your own tools), unpack it and point the ETL at
its `EPIC_EMR/EMR` folder instead; no credentials are needed then:

```bash
tar -xzf EPIC_EMR.tar.gz # writes EPIC_EMR/EMR/
meds-extract-run spec=MOVER do_download=false input_dir=/path/to/EPIC_EMR/EMR output_dir=$MEDS_OUTPUT_DIR
```

When you run this, the program will:

1. Unless `do_download=false`: download `EPIC_EMR.tar.gz` (about 1.1 GB) from
    `https://mover-download.ics.uci.edu/` into `$MEDS_OUTPUT_DIR/.meds_extract_run/raw_input` (or
    `download_dest_dir=`), unpack its `EPIC_EMR/EMR` folder there and delete the archive. The spec pins the
    archive's SHA-256 (`1d86816c…44bf83`, the archive whose MD5 is given under
    [Dataset access](#dataset-access)), so another release fails the download instead of being converted
    unnoticed, and a later run that finds the unpacked tables downloads nothing.
    `MOVER_DOWNLOAD_URL` replaces the server's address, for a mirror.
2. Run the spec's pre-stage, `mover_side_tables` (this package's
    [`pre_MEDS.py`](src/MOVER_MEDS/pre_MEDS.py)). It checks the facts about the release that the spec relies
    on, and stops the run with an error if one does not hold (see
    [How this ETL is defined](#how-this-etl-is-defined)). Then it writes three small side tables the spec
    joins into `$MEDS_OUTPUT_DIR/mover_side_tables`: `subjects` (an integer `subject_id` for every patient of
    `patient_information`, with the inputs of `MEDS_BIRTH`), `lab_names` and `medication_names` (one name per
    lab code and per medication id). The raw folder is never modified.
3. Build the MEDS cohort from the seven tables the spec reads and write it to `$MEDS_OUTPUT_DIR` (`data/`
    and `metadata/`). All transformations and joins are declared in
    [`src/MOVER_MEDS/event_configs.yaml`](src/MOVER_MEDS/event_configs.yaml).
4. Link unit siblings (suMEDS's `sumeds_link_unit_siblings` stage), write every `unit` in UCUM
    (`sumeds_normalize_units`), then enrich `metadata/codes.parquet` in place with suMEDS (installed with
    this package), as the spec's last stage, `sumeds_enrich`: official titles and parents for the ICD-9-CM
    diagnoses, and names for the LOINC codes of the labs. If it cannot (no internet, say), the ETL still
    succeeds, unenriched, and `suMEDS-enrich $MEDS_OUTPUT_DIR` finishes it later (see
    [Enriching code metadata with suMEDS](#enriching-code-metadata-with-sumeds)).

For the plain ETL without the suMEDS enrichment, add `skip_stages=[sumeds_enrich]`.

To parallelize the stages, pass a runner file:

```bash
printf 'parallelize:\n  n_workers: 8\n  launcher: joblib\n' >runner.yaml
meds-extract-run spec=MOVER do_download=false input_dir=/path/to/EPIC_EMR/EMR output_dir=$MEDS_OUTPUT_DIR \
	stage_runner_fp=runner.yaml
```

Without a runner file, the ETL built the full release in about 3 minutes on a cluster node, with polars
limited to 8 threads; the job around it, checks and comparisons with earlier builds included, peaked at about
38 GiB of memory.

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
`patient_coding` (see [Modelling choices and caveats](#modelling-choices-and-caveats)). The tenth table of
the EPIC dataset, patient measurements (vitals, intake and output, pain levels and more), is not in this
archive and is not read.

MOVER has no release numbers. The spec names this archive `EPIC_EMR-2024-01-20`, the date of the newest file
and of the folders in it, and `metadata/dataset.json` records `dataset_version`
`EPIC_EMR-2024-01-20:<package version>`. An archive with another MD5 is another release: compare a build of
it with the counts in this README, or with a [summary-statistics](#summary-statistics) baseline of this
one, before relying on it.

## How this ETL is defined

The ETL is one MESSY (MEDS-Extract Specification Syntax YAML) file,
[`src/MOVER_MEDS/event_configs.yaml`](src/MOVER_MEDS/event_configs.yaml), and one small pre-stage,
[`src/MOVER_MEDS/pre_MEDS.py`](src/MOVER_MEDS/pre_MEDS.py). The spec declares:

- **`sources:`**: the release's name (`dataset_version`), and the `dataset` download source: the EPIC EMR
    archive on MOVER's server, with HTTP Basic credentials from `MOVER_AUTH`.
- **`etl:`**: the dataset name and sharding (1,000 subjects per shard), what `metadata/dataset.json` says
    about the dataset, the pre-stage, and the suMEDS stages that run after the ETL.
- **`_defaults:`**: every table takes its `subject_id` from the `subjects` side table, joined on the
    table's MRN column.
- **One block per raw table**: how each row becomes one or more MEDS events, and how their codes are
    described.

`pyproject.toml` registers the spec with MEDS-Extract's `MEDS_extract.pipelines` entry-point group under the
name `MOVER`, which is what makes `spec=MOVER` work; the suMEDS rules,
[`src/MOVER_MEDS/sumeds_rules.yaml`](src/MOVER_MEDS/sumeds_rules.yaml), under the same name in suMEDS's
`sumeds.rules` group; and the pre-stage as the MEDS-Transforms stage `mover_side_tables`.

The pre-stage exists because MESSY cannot reduce a table over its own rows. Three things need such a
reduction: the integer `subject_id` of a patient (MOVER's patient id, `MRN`, is a string), the inputs of
`MEDS_BIRTH` (the patient's first admission and the age recorded on it), and one name per lab code and
medication id (the release writes the name on every row, with several spellings for some codes). Before it
writes anything, the stage also checks three facts the spec relies on, and stops the run if one does not
hold: the rows of a hospital stay agree on its discharge, no stay ends before it starts and a patient's
stays do not overlap (at most 0.1 % of the stays may break one of these); every surgery names one stay;
and the two columns the spec compares with fixed texts, `DISCH_DISP` and `Element_abbr`, have no blanks
around their values. Its log lines count the stays, the surgeries, per table the rows of patients outside
the cohort, and per time column the values after the release date, which the spec treats as missing (see
[Modelling choices and caveats](#modelling-choices-and-caveats)).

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

| Table and block                                     | Code                                                                                    | Time                                                                                                          | Value                                                                              | `operation_id` |
| --------------------------------------------------- | --------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------- | -------------- |
| `patient_information` `sex`                         | `SEX//{SEX}`                                                                            | none (static)                                                                                                 |                                                                                    |                |
| `patient_information` `birth`                       | `MEDS_BIRTH`                                                                            | the first admission with an age, minus (that age + half a year)                                               |                                                                                    |                |
| `patient_information` `hospital_admission`          | `HOSPITAL_ADMISSION`                                                                    | `HOSP_ADMSN_TIME`, if the stay has a discharge time no earlier                                                |                                                                                    |                |
| `patient_information` `hospital_discharge`          | `HOSPITAL_DISCHARGE//{DISCH_DISP}`                                                      | `HOSP_DISCH_TIME`, if no earlier than the admission                                                           | `LOS`, the length of the stay in days                                              |                |
| `patient_information` `death`                       | `MEDS_DEATH`, if `DISCH_DISP` is `Expired` or `Coroner`                                 | as the discharge                                                                                              |                                                                                    |                |
| `patient_information` `icu_flag`                    | `ICU_ADMISSION_FLAG//{ICU_ADMIN_FLAG}`                                                  | as the discharge                                                                                              |                                                                                    |                |
| `patient_information` `or_in`, `or_out`             | `OR_IN`, `OR_OUT`                                                                       | `IN_OR_DTTM`, `OUT_OR_DTTM`                                                                                   |                                                                                    | `LOG_ID`       |
| `patient_information` `primary_procedure`           | `PRIMARY_PROCEDURE//{PRIMARY_PROCEDURE_NM}`                                             | `IN_OR_DTTM`                                                                                                  |                                                                                    | `LOG_ID`       |
| `patient_information` `asa`                         | `ASA//{ASA_RATING_C}` (the class as a whole number)                                     | `IN_OR_DTTM`                                                                                                  |                                                                                    | `LOG_ID`       |
| `patient_information` `anesthesia_type`             | `ANESTHESIA_TYPE//{PRIMARY_ANES_TYPE_NM}`                                               | `AN_START_DATETIME`                                                                                           |                                                                                    | `LOG_ID`       |
| `patient_information` `anesthesia_start`, `_end`    | `ANESTHESIA//START`, `ANESTHESIA//END`                                                  | `AN_START_DATETIME`, `AN_STOP_DATETIME`                                                                       |                                                                                    | `LOG_ID`       |
| `patient_information` `height`, `weight`            | `HEIGHT`, `WEIGHT`                                                                      | `IN_OR_DTTM`                                                                                                  | centimetres (from feet and inches), kilograms (from ounces)                        | `LOG_ID`       |
| `patient_labs` `lab`                                | `LAB//{Lab Code}//{Measurement Units}`                                                  | `Collection Datetime` (the specimen collection)                                                               | `Observation Value` as a number; as recorded in `text_value` if it is not a number |                |
| `patient_medications` `medication_administration`   | `MEDICATION_ADMINISTRATION//{MEDICATION_ID}//{MAR_ACTION_NM}//{DOSE_UNIT_NM}`           | `MED_ACTION_TIME`                                                                                             | `ADMIN_SIG`, the dose                                                              |                |
| `patient_medications` `medication_start`            | `MEDICATION//START//{MEDICATION_ID}`                                                    | 23:59:59 of `START_DATE`, or of `ORDERING_DATE` if that is later                                              |                                                                                    |                |
| `patient_medications` `medication_end`              | `MEDICATION//END//{MEDICATION_ID}`                                                      | 23:59:59 of `END_DATE`; no event if it is before the start                                                    |                                                                                    |                |
| `patient_lda` `placement`                           | `LDA//START//{Line_Group_Name}//{flo_meas_name}`                                        | `placement_instant`; at exactly 00:00, 23:59:59 of that day, or the removal if that has a time later that day | `text_value` `MOVED_TO_END_OF_DAY` if moved                                        |                |
| `patient_lda` `removal`                             | `LDA//END//{Line_Group_Name}//{flo_meas_name}`                                          | `removal_instant`; at exactly 00:00, 23:59:59 of that day                                                     | `text_value` `MOVED_TO_END_OF_DAY` if moved                                        |                |
| `patient_procedure events` `procedure_event`        | `PROCEDURE_EVENT//{EVENT_DISPLAY_NAME}`                                                 | `EVENT_TIME`                                                                                                  |                                                                                    |                |
| `patient_visit` `diagnosis_icd9`                    | `DIAGNOSIS//ICD//9CM//{diagnosis_code}` (rows with a code)                              | the discharge of the surgery's stay                                                                           | `text_value`: `dx_name` as recorded                                                |                |
| `patient_visit` `diagnosis_name`                    | `DIAGNOSIS//NAME//{dx_name}` (rows without a code)                                      | the discharge of the surgery's stay                                                                           |                                                                                    |                |
| `patient_post_op_complications` `complication`      | `POSTOP_COMPLICATION//{Element_abbr}//{SMRTDTA_ELEM_VALUE}` (every element but `Other`) | the discharge of the surgery's stay                                                                           |                                                                                    | `LOG_ID`       |
| `patient_post_op_complications` `complication_note` | `POSTOP_COMPLICATION//Other`                                                            | the discharge of the surgery's stay                                                                           | `text_value`: the free-text note (`SMRTDTA_ELEM_VALUE`)                            | `LOG_ID`       |

The stay's events (admission, discharge, death, ICU flag) are emitted from every surgery row of the stay, and
MEDS-Extract merges identical events, so a stay with three surgeries has one admission. The two untimed
tables find the stay of a row's surgery through `LOG_ID` and the patient; a row whose surgery has no such
stay gets no time and no event. On the full release the build has 26,341,948 events of 39,685 subjects. The
largest families are `LAB` (10,417,480 events), `MEDICATION_ADMINISTRATION` (9,632,170) and `MEDICATION`
(2,137,116 order starts and 2,179,007 order ends).

### Identifiers

- **`subject_id`** is the patient's rank (from 1) in the sorted list of the distinct `MRN`s of
    `patient_information`. MOVER's `MRN`s are already hashed by the dataset's authors; the map from `MRN` to
    `subject_id` is the pre-stage's `subjects` table, which a successful run deletes (see [Usage](#usage)).
- **`operation_id`** is the surgery, MOVER's `LOG_ID`, as text. It is on the events of the surgery itself
    (`OR_IN`, `OR_OUT`, `PRIMARY_PROCEDURE`, `ASA`, `ANESTHESIA_TYPE`, `ANESTHESIA//START`, `ANESTHESIA//END`,
    `HEIGHT`, `WEIGHT`) and on its complication records: 571,535 events on the full release. It links an
    event back to the raw tables. The release repeats the rows of labs, medications, lines, drains and
    airways, and procedure events under the surgeries (`LOG_ID`s) of a stay (29,079,344 lab rows give
    10,417,480 lab events); these events carry no `operation_id`, so that MEDS-Extract merges the repeats.
    The visit diagnoses carry none either.
- **No `hadm_id`.** `hadm_id` is the name the MIMIC-IV ETL and the other MEDS ETLs give the hospital
    encounter's own identifier ([alignEHR#55](https://github.com/rvandewater/alignEHR/issues/55)). MOVER has
    none: `LOG_ID` identifies one surgery (MOVER's documentation calls it "a single patient encounter"), and a
    hospital stay can hold several surgeries. A stay here is a patient and an admission time, and an id
    made up from them would be an identifier the release does not have.
- **No ICU-stay id.** MOVER records an ICU admission only as a flag per surgery (`ICU_ADMIN_FLAG`, whether
    the patient was admitted to the ICU during the visit), with no ICU times and no ICU-stay identifier, so
    there are no ICU admission or discharge events.

## Code metadata

`metadata/codes.parquet` describes every code. On the full release it has 75,554 codes, 52,706 of which occur
in the data.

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
    ICD-9-CM diagnosis code but fewer than 20, of 3,448, gets a title.
- **Same-dataset parents** (`mover-diagnosis-parents-in-dataset`): a diagnosis code also gets the nearest
    ICD-9-CM ancestor that is itself a diagnosis code of the build, for example `DIAGNOSIS//ICD//9CM//428`
    for `DIAGNOSIS//ICD//9CM//428.0`.
- **LOINC names**: the `LOINC//…` parents the ETL writes for lab codes are looked up in suMEDS's LOINC pack,
    which names them in `parent_names`.

Medications (EPIC medication ids), procedures and events (names) have no vocabulary code in MOVER and are
not enriched. On the full release, the enrichment raised the codes with a description from 72,106 to 75,553
and those with parent codes from 27,620 to 31,067, of 75,554 (`sumeds_enrichment.coverage` in
`metadata/dataset.json`). The same rules work with `suMEDS … --rules MOVER` to build a privacy-masked code
catalog of the output.

## Modelling choices and caveats

- **Subjects are the patients of `patient_information`**, the table with one row per surgery that defines
    the cohort: 39,685 subjects on the full release, the EPIC patient count of the dataset paper. Every
    subject has events, a sex and a birth, and is in one of the splits, which MEDS-Extract draws at random
    (31,748 train, 3,968 tuning, 3,969 held-out subjects). The seven tables name 44,158 distinct patients;
    the rows of the 4,473 who are not in `patient_information` have no demographics and no hospital stay,
    and are left out: 9,776 rows of 23 patients in `patient_labs`, 6,809 rows of 24 patients in
    `patient_medications`, fewer than 20 rows (of fewer than 20 patients) in `patient_lda`, 44 rows (of
    fewer than 20 patients) in `patient_post_op_complications`, none in `patient_procedure events`, and
    15,862 rows of 4,461 patients in `patient_visit`. The pre-stage logs these counts on every run.
- **Hospital stays.** MOVER has no stay identifier; a stay is a patient and an admission time
    (`HOSP_ADMSN_TIME`): 52,389 stays on the full release. `patient_information` repeats the stay on every
    surgery row. Fewer than 20 stays have rows that disagree on the discharge (time, disposition or length
    of stay), none ends before it starts and none overlaps an earlier stay of its patient. A stay whose rows
    disagree gets one discharge event per version; a stay without a discharge time gets no stay events (a
    stay needs both ends, so that it is never left open). The build has 52,387 `HOSPITAL_ADMISSION` and
    52,389 `HOSPITAL_DISCHARGE//…` events.
- **Surgeries.** A surgery is a `LOG_ID` of a patient: 64,358 surgeries in the 65,728 rows of
    `patient_information` (a surgery can have several rows). They carry 64,354 distinct `LOG_ID`s, the dataset
    paper's surgery count: fewer than 20 `LOG_ID`s appear with more than one patient, and each of those rows
    gives its own events. No surgery names more than one stay.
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
    to be a date too, and its event carries the `text_value` `MOVED_TO_END_OF_DAY`: 25,174 of 228,670
    placements and 7,423 of 220,142 removals on the full release. A placement of that kind sits at the
    removal instead, when the removal has a time later that day. A true 00:00 is moved as well; it cannot be
    told apart. On the full release no code family of 1,000 events or more has more than 5 % of its events
    at 00:00:00 (`MEDICATION_ADMINISTRATION` has the largest share, 0.93 %).
- **Records without a time are placed at the discharge of their stay**: the visit diagnoses, the
    postoperative complication records and the ICU flag describe a whole stay or surgery. They are known at
    the stay's end, not at the surgery. Rows whose surgery finds no stay with a discharge time are dropped:
    6,383 of 203,395 `patient_visit` rows and 18,664 of 203,901 complication rows (after the rows of
    patients outside the cohort). The ICU flag is recorded per surgery; on the full release the surgeries of
    a stay agree on it (52,387 `ICU_ADMISSION_FLAG//…` events, one per stay with an admission).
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
    record, with no time and no surgery) and `patient_coding` (billing codes, with no time and no surgery).
    In the tables that are read: the patient class (`PATIENT_CLASS_GROUP`, `PATIENT_CLASS_NM`; it can change
    during a stay: 1,599 of the 52,389 stays have rows with more than one `PATIENT_CLASS_NM`),
    `SURGERY_DATE` (a surgery is timed by `IN_OR_DTTM`), `DISCH_DISP_C` and `ASA_RATING` (the numeric class
    of `DISCH_DISP` and the name of `ASA_RATING_C`, both of which are read); the encounter types
    (`ENC_TYPE_C`, `ENC_TYPE_NM`); `ORDER_CLASS_NM`, `DISPLAY_NAME`, `ORDER_STATUS_NM`, `RECORD_TYPE`
    and `MED_ROUTE_NM` of the medications; `Reference Range` and `Abnormal Flag` of the labs; the free-text
    columns of `patient_lda` (`description`, `properties_display`, `site`); `NOTE_TEXT` of the procedure
    events (free text, filled in 210 of 640,223 rows); and `Element_Name` and `CONTEXT_NAME` of the
    complications.

## Data notes

Properties of the release, measured on the full archive (MD5 above) and its build:

- **Length of stay.** `LOS`, the `numeric_value` of `HOSPITAL_DISCHARGE//…`, is a whole number of days and
    lies within one day of the time from `HOSP_ADMSN_TIME` to `HOSP_DISCH_TIME` (both for 100.00 % of the
    discharge events, rounded): it equals the whole days elapsed for 84.52 % of them and the days rounded up
    for 15.54 % (a stay of an exact number of days counts in both).
- **Height and weight.** `HEIGHT` is written in feet and inches (`5' 7`, `5' 7.5`) and `WEIGHT` in ounces,
    EPIC's unit (MOVER's documentation: "grams (for SIS dataset) or ounces (for EPIC dataset)"). A height in
    another form, such as the placeholder `9' .999`, gives no value. After conversion, 100.00 % (rounded) of
    the 56,045 weights lie between 20 and 300 kg and 99.98 % of the 45,996 heights between 120 and 230 cm.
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

## MOVER_SIS: the SIS EMR

MOVER's second EHR dataset holds the surgeries of 2015 to 2017, recorded in the SIS system before the center
moved to EPIC (`sis_emr.tar.gz`, about 54 MB). It is another source system, with ids that link to nothing in
the EPIC dataset, and its subject means something else (a surgery, not a patient). So it is converted to a
MEDS dataset of its own, `MOVER_SIS`, by a second spec,
[`src/MOVER_MEDS/sis_event_configs.yaml`](src/MOVER_MEDS/sis_event_configs.yaml), with its own pre-stage,
[`src/MOVER_MEDS/sis_pre_MEDS.py`](src/MOVER_MEDS/sis_pre_MEDS.py) (`mover_sis_side_tables`). It is never
merged into `MOVER`: nothing in the two parts can be matched or de-duplicated across them.

> [!WARNING]
> **`patient_ventilator` is truncated.** The table stops at exactly 1,048,575 rows, the row limit of a
> spreadsheet: its last surgery is cut off, and it holds the rows of only 5,574 of the 19,114 surgeries
> (29 %), all from June 2016 to December 2017. Its `VENT//…` codes are converted, and each one's description
> says so, but a surgery without `VENT//…` events may well have been ventilated. Do not read the absence of
> ventilator data as the absence of ventilation, and do not compare ventilator-based features across years.

### Running it

Unpack the archive and point the ETL at its `EMR` folder, the nine CSV tables (`patient_information`,
`patient_medication`, `patient_labs`, `patient_input_output`, `patient_vitals`, `patient_observations`,
`patient_ventilator`, `patient_a_line`, `patient_procedure_events`):

```bash
meds-extract-run spec=MOVER_SIS do_download=false input_dir=/path/to/EMR output_dir=$MEDS_OUTPUT_DIR
```

The spec does not download the archive yet (`do_download=false` is required). Declaring the download as the
EPIC spec does (an `http` source with the `MOVER_AUTH` header, the archive's SHA-256 and its `archive_subdir`)
is a follow-up that needs the tested `sis_emr.tar.gz` itself. The spec names the release
`sis_emr-2023-02-23`, the date of its newest tables. On the full release the build takes about a minute and
under 2 GB of memory. After the ETL, suMEDS links the medication codes to the code without their unit and
writes every unit in UCUM (`sumeds_link_unit_siblings`, `sumeds_normalize_units`). There is no
`sumeds_enrich` stage: SIS names no vocabulary code (ICD, LOINC, ATC) to resolve.

### Events

`{COLUMN}` is that column's value stripped of surrounding whitespace, or `UNK` where it is missing or blank;
`{Drug_name}` also has runs of whitespace collapsed to one blank (`Propofol  drip` becomes `Propofol drip`).
`\N`, the release's missing-value marker, is null. Times are at minute resolution.

| Table and block                               | Code                                                                   | Time                                   | Value                                                                      | Events on the full release |
| --------------------------------------------- | ---------------------------------------------------------------------- | -------------------------------------- | -------------------------------------------------------------------------- | -------------------------- |
| `patient_information` `sex`                   | `SEX//{Gender}`                                                        | none (static)                          |                                                                            | 19,114                     |
| `patient_information` `birth`                 | `MEDS_BIRTH`                                                           | `OR_start` minus (`Age` + half a year) |                                                                            | 19,114                     |
| `patient_information` `or_in`, `or_out`       | `OR_IN`, `OR_OUT`                                                      | `OR_start`, `OR_end`                   |                                                                            | 19,114 each                |
| `patient_information` `surgery_start`, `_end` | `SURGERY//START`, `SURGERY//END`                                       | `Surgery_start`, `Surgery_end`         |                                                                            | 19,114 each                |
| `patient_information` `procedure`             | `PROCEDURE`                                                            | `OR_start`                             | `text_value`: `Procedure`, free text, whitespace and line breaks collapsed | 19,098                     |
| `patient_information` `height`, `weight`      | `HEIGHT`, `WEIGHT` (if above 0)                                        | `OR_start`                             | `Ht` in cm, `Wt` in kg                                                     | 18,988, 19,096             |
| `patient_medication` `medication`             | `MEDICATION//{Drug_name}//{Drug_units}`                                | `Start_time`                           | `Dose`; for an infusion, the amount given until `End_time`                 | 373,600                    |
| `patient_medication` `medication_end`         | `MEDICATION//END//{Drug_name}` (infusions)                             | `End_time`                             |                                                                            | 23,012                     |
| `patient_input_output` `io`                   | `IO//INPUT//{Type}`, `IO//OUTPUT//{Type}`                              | `IO_datetime`                          | the volume in mL, without its sign                                         | 51,077 and 49,890          |
| `patient_labs` (10 blocks)                    | `LAB//{column}`                                                        | `Obs_time`                             | the column's value                                                         | 73,114                     |
| `patient_vitals` (6 blocks)                   | `VITAL//{column}`                                                      | `Obs_time`                             | the column's value                                                         | 12,462,273                 |
| `patient_observations` (19 blocks)            | `OBSERVATION//{column}`                                                | `Obs_time` (both layouts)              | the column's value                                                         | 6,190,947                  |
| `patient_ventilator` (12 blocks)              | `VENT//{column}`; `VENT//Agent_Fi//{Agent}`, `VENT//Agent_Et//{Agent}` | `Obs_time`                             | the column's value                                                         | 11,288,021 (truncated)     |
| `patient_a_line` `a_line`                     | `A_LINE_PLACEMENT//{Location}//{Laterality}`                           | `PlacementTime`                        |                                                                            | 2,951                      |
| `patient_procedure_events` `procedure_event`  | `PROCEDURE_EVENT//{Event_name}`                                        | `Event_time`                           |                                                                            | 40,697                     |

The four wide tables give one event per filled cell, one block per column, and a missing cell gives no event.
Their codes are the column names as recorded, also where they spell O as 0 (`VITAL//SP02`, `VENT//ETC02`,
`VENT//FI02`, `VENT//FIN20`), so that a code names its source column. The volatile agent (`Agent`: `S`, `D`,
`I`, presumably sevoflurane, desflurane and isoflurane, or `N` where none is measured) is part of the codes of
its two concentrations, whose values mean different things per agent. The intake and output direction is the
sign of `Volume`; a volume of 0 (4,980 rows, mostly urine and blood loss) takes the direction of its type's
other volumes, which in the tested release always share one sign.

On the full release the build has 30,727,448 events of 19,114 subjects (15,291 train, 1,911 tuning, 1,912
held-out), 454 codes in the data and 632 in `metadata/codes.parquet` (the other 178 are the unit-free
medication codes suMEDS adds), every one with a description. Every event of a wide table matches a distinct
filled cell of the raw table. MEDS-Extract merges identical events: the exact duplicate rows of the release
(16,205 observation rows, 236 medication rows, 104 procedure events, 38 a-line placements, 26 intake and output
rows) give one event each, as do fewer than 20 medication rows that differ only in their `End_time`, and
infusions of one drug that end in the same minute give one `MEDICATION//END//…` (23,012 events for 23,440 rows
with an `End_time`).

### Identifiers and the repaired ids

- **A subject is a surgery**, the `PID` of `patient_information`, which has one row per `PID` (the pre-stage
    stops the run otherwise). SIS does not link the surgeries of one patient, so every subject has one
    surgery, and a patient operated twice is two subjects. `subject_id` is the rank of the surgery's id in
    sorted order, through the pre-stage's `subjects` side table, which a successful run deletes.
- **Ids in scientific notation are repaired.** A spreadsheet rewrote 16 ids of `patient_information` and
    `patient_medication` in scientific notation (`1.23E+15`, 3 significant digits), while the other tables
    carry the intact id; `patient_ventilator` writes fewer than 20 ids with 6 significant digits. As for the
    EPIC ids (issue #4), a rewritten id is mapped to the one intact id of the other tables that a spreadsheet
    spells that way (`f"{float(v):.{k}E}"`), is no surgery of its own and is claimed by no other spelling;
    all 16 are repaired, none is ambiguous, and every spelling of a surgery's id gets its `subject_id`. This
    keeps 3,304 vital, 2,670 observation, 1,608 ventilator, 86 intake and output, 30 procedure event and 24
    lab rows (and fewer than 20 a-line rows) that would otherwise be lost. After the repair every row of
    every table belongs to a surgery of `patient_information`.
- **No `operation_id`**: the subject is already the surgery.

### Units

MOVER's SIS documentation gives two units: `Ht` in cm and `Wt` in kilograms (confirmed on the
[documentation pages](https://mover.ics.uci.edu/documentation.html); the EPIC page's "grams (for SIS
dataset)" contradicts it, and the values are kilograms). Every other unit is **inferred from the values**, and
each code's description says so: `Na`, `K`, `HCO3`, `BE` in mmol/L, `Ca` (ionized; a median of 4.5) and
`Gluc` in mg/dL, `HgB` in g/dL, `PCO2` and `PO2` in mmHg, `Ph` in pH units; heart rates and `RR` per minute;
blood, pulmonary artery, central venous, left atrial and intracranial pressures, `ETC02` and `FIC02` in mmHg;
`SP02`, `SVV`, cerebral oximetry, `FI02`, `ET02`, `FIN20`, `ETN20` and the agent concentrations in %; `CO` in
L/min; `Temp` and `Temp2` in degrees Celsius; `TV` in mL; `PEEP` and `PIP` in cmH2O; volumes of intake and
output in mL. `TOF` is a count (0 to 4) without a unit. A medication's unit is its own `Drug_units` (each drug
name has one); the `Dose` of an infusion is the total amount given from `Start_time` to `End_time`, not a
rate (a propofol infusion of about 80 minutes has a median dose of about 500,000 mcg).

### Artefacts: kept, and documented

MOVER marks no value as invalid, no value of the release is a sentinel (no -999 and the like), and which values
are artefacts depends on the task, so the spec keeps every value as recorded:

- **Invasive pressures** (arterial, femoral, pulmonary artery, central venous, left atrial) have values at or
    below 0 and values near 250 to 330 from zeroing and flushing the line: for example 35,199 negative and
    11,178 zero `SBP_ART` values of 1,027,245. `ICPm` has values far above any intracranial pressure.
- **Zeros that are no measurement**: 13,439 `HRe` values of 0 (a lost ECG signal), 94,868 `ETC02` values of 0
    (no CO2 measured, before intubation or after extubation).
- **Base excess is never negative** in the release (1,813 values), so a base deficit is likely written without
    its sign.
- **A few impossible values**: `TOF` above 4, `FIN20` and `ETN20` above 100 %, `Ca` above 70 mg/dL, all
    rare.
- **Times outside the operating room.** 96 % to 99.4 % of the events of each table fall between `OR_IN` and
    `OR_OUT` (92 % of the a-line placements). Most of the others lie within an hour of it; fewer than 20
    surgeries have events more than 24 hours outside it, some of them months away. They are kept; the
    pre-stage logs the counts per table. 59 surgeries start before `OR_start` and 261 end after `OR_end`.
- **Ages are not capped**: 62 surgeries have an age of 100 or more, 436 an age below 18 and 94 an age of 0,
    so `MEDS_BIRTH` is as reliable as `Age`.

### Fluids and blood products are recorded twice

Crystalloids, colloids and blood products appear as an intake (`IO//INPUT//Plasmalyte`,
`IO//INPUT//PRBC`, …) and as a medication (`MEDICATION//Plasmalyte//mL`,
`MEDICATION//Packed red blood cells//units`, …), under different names and units (blood products are in
units as medications and in mL as intake). Both are kept under their own codes, as recorded; count one of
them, not both, when summing fluid volumes.

### Limitations and the tasks it suits

- **No outcomes**: no death, length of stay, ICU admission, complication, ASA class or diagnosis. Labels
    must come from the intra-operative record itself.
- **One surgery per subject**, with events spanning about 2.7 hours at the median: no history before the
    surgery and no follow-up after it.
- **Truncated ventilator data** (above), **inferred units** and **artefacts kept** (above).
- **Dates are shifted** by the dataset's authors; the time of day is kept.

It suits intra-operative tasks within one surgery: forecasting hypotension or hypoxaemia from the minute-level
vitals, vasopressor or transfusion need, abnormal blood gases, the remaining duration of the surgery. It does
not suit tasks that need outcomes or a patient's history, and it does not add patients to the EPIC dataset.

### Tests

[`tests/sis_synthetic.py`](tests/sis_synthetic.py) writes a tiny, fully synthetic release with the SIS
tables' names, headers and quirks. [`tests/e2e_sis_synthetic_test.py`](tests/e2e_sis_synthetic_test.py) runs
`meds-extract-run spec=MOVER_SIS` over it; [`tests/test_sis_pre_MEDS.py`](tests/test_sis_pre_MEDS.py) checks
the pre-stage, its id repair and each check that stops a run;
[`tests/test_sis_config.py`](tests/test_sis_config.py) checks that the spec parses exactly the times and
numbers the pre-stage validates, that every column of a wide table has its block, and that the free-text
procedure never enters a code; [`tests/test_sis_unit_component.py`](tests/test_sis_unit_component.py) runs
suMEDS's unit contract on the medication codes.

## Testing

The release cannot be used in CI, so [`tests/conftest.py`](tests/conftest.py) writes a tiny, fully synthetic
input with the release's file names, headers and quirks (two-digit years, a surgery's rows repeated, a
`LOG_ID` on two patients, dates without a time of day, heights in feet and inches, weights in ounces, padded
values, a patient missing from `patient_information`):

- [`tests/e2e_synthetic_test.py`](tests/e2e_synthetic_test.py) runs `meds-extract-run spec=MOVER` over it,
    pre-stage included, without the enrichment stage, and checks the events, times, values, identifiers and
    code metadata;
- [`tests/test_pre_MEDS.py`](tests/test_pre_MEDS.py) runs the pre-stage's doctests and checks its side
    tables and each check that stops a run;
- [`tests/test_config.py`](tests/test_config.py) checks that the spec loads, that the pre-stage and its side
    tables are wired, that every event describes its codes, that no event time is a bare date column and that
    every time column is missing after the release date, the columns being those the pre-stage counts;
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
three side tables itself, so the workflow skips the pre-stage (`skip_stages=[mover_side_tables]`), as
eICU-MEDS skips its own on generator data. All of these check the spec's mechanics, not its agreement with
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

None yet: this package has not been released. Its first release will be the version `pyproject.toml`
holds, 0.4.0.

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
