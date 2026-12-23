# CivicData Analytics — street-level crime pipeline (worked example)
This project uses the 36 student-provided monthly street-level CSVs from data.police.uk for City of London, Cleveland and North Wales, November 2025–October 2026 inclusive.

## Reproduce the analysis
1. Create a public GitHub repository under your own account only after reviewing the code and outputs. Upload the contents of this package, **not** confidential documents, raw records, private Silver data, student ID, credentials or passwords.
2. Install Python 3.12 and Java 17 or 21. Create a virtual environment and run `python -m pip install -r requirements.txt`.
3. Obtain the 36 monthly *street.csv files via https://data.police.uk/data/ (custom download: three forces, 2025-11 to 2026-10, street-level crime). Unzip the individual CSVs into a local raw/ folder. Compare their hashes with outputs/input_manifest.csv; revisions may differ from the student-provided snapshot.
4. Run `python police_pipeline.py --raw raw --out outputs --engine spark`. Use a new output directory if you wish to preserve the reference run. Spark runs locally with two worker threads; this is not a distributed benchmark. If your local Spark hostname fails, set SPARK_LOCAL_IP=127.0.0.1 and retry. Pandas fallback (`--engine pandas`) was independently tested for result parity; Spark is the primary workflow.
5. Check outputs/run_log.csv, validation_log.csv, cleaning_log.csv, input_manifest.csv, results.json and gold_summary.csv. Compare expected values: 169,054 raw records, 1,387 repeated ID rows collapsed, 2 rows for one conflicting ID excluded, 167,665 analytical records, 504 aggregate rows. The timing varies by system. No ASB rows were removed simply for missing identifiers. The published figures are based on the Gold summary, not outcome dispositions.

## Design choices
Raw files are immutable Bronze. Silver contains only month, reporting force, category and record kind; it is written to Parquet locally and verified by reading its count back. Gold is aggregated by month, force, category and record kind; the script writes CSV and Parquet and plots three charts. Smoke checks stop on an unexpected file set/header, malformed CSV, missing analytical key, mismatched month/force, invalid coordinate range or missing non-ASB ID. Repeated IDs with inconsistent analytical keys are withheld, not guessed; repeated IDs with consistent analytical keys collapse to one. ID-less ASB records are retained and cannot be guaranteed unique. Raw rows and Silver are ignored for public publishing; only summaries and aggregate QA are included.

## Reproducibility / disclosure
Reference run was executed on 23 December 2026 against the supplied files, using PySpark 4.0.1. Public repository and submission have not been created.
Source: data.police.uk (https://data.police.uk/about/); includes public sector information licensed under the Open Government Licence v3.0 (https://www.nationalarchives.gov.uk/doc/open-government-licence/version/3/). Data contains anonymised crime and anti-social behaviour reports; counts are not true incidence rates. Do not use for individual profiling or precise-location inference.

## Independent execution and verification

On 23 December 2026, I successfully executed the PySpark pipeline in Google Colab using 36 raw CSV files. I verified 169,054 raw records, 167,665 cleaned records and 504 aggregated records. All three visualisations were generated successfully. The generated evidence files are available in the repository's root directory.
