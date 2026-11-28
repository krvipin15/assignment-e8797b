# Lead Data Cleaning & Enrichment Pipeline

An automated ETL pipeline that transforms inconsistent pet-transport customer leads into a cleaned, standardized, and enriched dataset. The pipeline also identifies duplicate records and calculates expected revenue from valid individual leads.

## Problem Statement

The company receives potential customer information through marketing exports in the form of `leads_raw.csv`. However, the exported data contains inconsistent formatting, incomplete information, invalid records, and duplicate entries.

Sales cannot reliably use the data in its original form. The objective is to build an automated pipeline that cleans and validates the raw leads, enriches valid records using a local API service, and calculates an expected revenue estimate.

## Scope of Work

The project covers the complete ETL (Extract, Transform, Load) workflow:

- **Extraction:** Read customer records from the raw CSV file.
- **Transformation:** Normalize strings, standardize dates and phone numbers, convert distance units, validate records, and remove junk or outdated leads.
- **Enrichment:** Retrieve additional customer information using the provided API service.
- **Deduplication:** Identify and remove exact duplicate records while flagging potentially duplicated individuals for review.
- **Reporting:** Generate cleaned and removed CSV files and calculate the expected revenue.

## Dataset Overview

**Input:** `data/raw/leads_raw.csv`

| Column      | Description                                                   |
| ----------- | ------------------------------------------------------------- |
| `id`        | Unique lead identifier                                        |
| `name`      | Customer name; standardized to First Last                     |
| `email`     | Customer email; converted to lowercase                        |
| `phone`     | US phone number; standardized to E.164 format                 |
| `city`      | Customer city                                                 |
| `state`     | State name or abbreviation; standardized to a two-letter code |
| `pet`       | Free-text pet information                                     |
| `move_date` | Customer's planned moving date                                |
| `source`    | Lead acquisition source                                       |
| `miles`     | Travel distance                                               |

### Data Quality Requirements

- Names must follow the `First Last` format.
- Email addresses must be lowercase and usable.
- US phone numbers must follow E.164 format (e.g., `+14155552671`).
- State names must be represented by their two-letter abbreviations.
- Move dates must follow `YYYY-MM-DD`.
- Pet information must be standardized, with the number of animals extracted into `pet_count`.
- Distances originating from the `Web` source are assumed to be in kilometers and converted to miles.

## Business Rules & Logic

### 1. Lead Validation

A lead is considered valid only when it satisfies all three conditions:

1. It is not identified as junk data.
1. It contains a usable email address.
1. Its move date is on or after `2026-11-01`.

Records that fail these requirements are written to `removed.csv` with the corresponding removal reason.

### 2. Data Normalization

The pipeline applies the following transformations:

| Field     | Transformation                                            |
| --------- | --------------------------------------------------------- |
| Name      | Title case and comma-separated name handling              |
| Email     | Lowercase and correction of a known missing `@` pattern   |
| Phone     | Remove non-numeric characters and standardize to US E.164 |
| State     | Convert state names to two-letter abbreviations           |
| Pet       | Map known pet variations to standardized values           |
| Move date | Parse supported date formats into `YYYY-MM-DD`            |
| Source    | Standardize known source variations                       |
| Miles     | Convert Web distances from kilometers to miles            |

### 3. Deduplication

The pipeline removes exact duplicate records while retaining the first occurrence.

Potential duplicate individuals are also identified using matching name, city, and state values.

Records with matching identity information but different contact details are flagged with `possible_duplicate_review` rather than automatically merged. This avoids incorrectly combining different individuals who happen to share the same name and location.

### 4. API Enrichment

The provided local enrichment service (`server.py`) supplies additional information for each valid lead:

- `company_type`
- `risk_score`
- `last_seen`

The pipeline uses batch requests containing up to 20 email addresses and sends API version 2 headers.

Enrichment results are stored in `data/enrich_cache.json`. On subsequent executions, previously enriched email addresses are read from the cache instead of being requested again.

Transient HTTP 5xx errors are retried up to five times.

Additional enrichment flags include:

- `not_enriched`
- `enrich_unknown`
- `last_seen_in_future`

### 5. Revenue Calculation

Revenue is calculated only for leads whose enriched `company_type` is `individual`.

**Revenue formula:**

\[
\\text{Revenue} = \\text{miles} \\times $1.10 \\times \\text{pet_count}
\]

Records missing mileage or pet count are excluded from the revenue calculation and reported in the pipeline logs.

The final results are reported as:

```text
UNIQUE_VALID_LEADS: <number>
EXPECTED_REVENUE_USD: <amount>
```

These figures must also be placed at the beginning of `NOTES.md`.

## Output

### `data/processed/leads_clean.csv`

The cleaned and enriched dataset must contain exactly these 15 columns in the specified order:

```text
id, name, email, phone, city, state, pet, pet_count, move_date,
source, miles, company_type, risk_score, last_seen, flag
```

The `flag` column contains semicolon-separated indicators for records requiring attention. It remains empty for records without identified concerns.

### `data/processed/removed.csv`

An audit trail containing records removed during cleaning and deduplication.

| Column        | Description                                 |
| ------------- | ------------------------------------------- |
| `id`          | ID of the removed record                    |
| `name`        | Customer name                               |
| `email`       | Customer email                              |
| `reason`      | Why the record was removed                  |
| `survivor_id` | ID of the surviving record, when applicable |

### Other Generated Files

| File                     | Purpose                                                          |
| ------------------------ | ---------------------------------------------------------------- |
| `data/enrich_cache.json` | Stores API enrichment results to avoid repeat requests           |
| `logs/api_log.jsonl`     | Request history generated by the enrichment service              |
| `logs/pipeline.log`      | Pipeline execution logs                                          |
| `NOTES.md`               | Final metrics, assumptions, technical decisions, and limitations |

## Project Structure

```text
assignment-e8797b/
│
├── data/
│   ├── raw/
│   │   ├── .gitkeep
│   │   └── leads_raw.csv
│   │
│   ├── processed/
│   │   ├── .gitkeep
│   │   ├── leads_clean.csv
│   │   └── removed.csv
│   │
│   └── enrich_cache.json
│
├── docs/
│   └── NOTES.md
├── logs/
│   ├── .gitkeep
│   ├── api_log.jsonl
│   └── pipeline.log
│
├── notebooks/
│   └── understanding_data.ipynb
│
├── src/
│   ├── __init__.py
│   ├── pipeline.py
│   └── server.py
│
├── .gitignore
├── .pre-commit-config.yaml
├── .secrets.baseline
├── Justfile
├── pyproject.toml
├── README.md
├── typos.toml
└── uv.lock
```

## Getting Started

### Prerequisites

- Python 3
- [uv](https://docs.astral.sh/uv/) for dependency and environment management
- The project dependencies defined in `pyproject.toml`

### 1. Clone the Repository

```bash
git clone <repository-url>
cd assignment-e8797b
```

### 2. Install Dependencies

Install the project dependencies using the existing lockfile:

```bash
uv sync
```

This creates the project virtual environment and installs the dependencies declared in `pyproject.toml`.

### 3. Start the Enrichment API Server

Open the first terminal from the project root:

```bash
uv run python src/server.py
```

The local service starts at:

```text
http://127.0.0.1:8080/
```

You can inspect its documentation and available API credits by opening that address in a browser or running:

```bash
curl http://127.0.0.1:8080/
```

Keep this terminal running while executing the pipeline.

### 4. Execute the Data Cleaning Pipeline

Open a second terminal from the project root:

```bash
uv run python src/pipeline.py
```

The pipeline will:

1. Load the raw CSV.
1. Identify and remove junk records.
1. Normalize and validate customer information.
1. Remove records with unusable emails or invalid move dates.
1. Standardize phone numbers, states, pets, dates, and distances.
1. Identify exact and potential duplicates.
1. Enrich valid leads using the local API.
1. Save enrichment results in the cache.
1. Calculate expected revenue.
1. Generate the cleaned dataset, removal audit, and execution logs.

### 5. Verify the Generated Files

After successful execution, check the output files:

```bash
ls -lh data/processed/
ls -lh data/
ls -lh logs/
```

Inspect the cleaned dataset:

```bash
uv run python -c "import pandas as pd; print(pd.read_csv('data/processed/leads_clean.csv').head())"
```

Inspect the removal report:

```bash
uv run python -c "import pandas as pd; print(pd.read_csv('data/processed/removed.csv').head())"
```

Review the pipeline logs:

```bash
tail -n 30 logs/pipeline.log
```

### 6. Verify Idempotency

The pipeline caches successful enrichment results in `data/enrich_cache.json`.

Run the pipeline again:

```bash
uv run python src/pipeline.py
```

Previously enriched email addresses should be retrieved from the local cache instead of being requested again.

Compare the API request log before and after the second run to verify that no additional enrichment requests were made for cached addresses.

**Important:** Keep the enrichment server running between executions so that its API state remains consistent.

## Technical Stack

| Technology            | Purpose                               |
| --------------------- | ------------------------------------- |
| Python                | Core implementation                   |
| Pandas                | CSV processing and data manipulation  |
| NumPy                 | Missing-value handling                |
| Loguru                | Pipeline logging                      |
| JSON                  | Enrichment cache storage              |
| Python HTTP libraries | Communication with the local API      |
| uv                    | Dependency and environment management |
| Jupyter Notebook      | Initial dataset exploration           |

## Assumptions and Limitations

- Phone numbers are treated as US numbers.
- Web-source distances are assumed to be provided in kilometers.
- Only the date formats explicitly supported by the pipeline are parsed.
- Exact duplicate records are removed automatically.
- Potential duplicate individuals with differing contact details are flagged for review rather than automatically merged.
- Enrichment depends on the availability of the provided local API and its limited credit budget.
- Records with incomplete mileage or pet counts are excluded from the revenue calculation.

These assumptions and any additional data-quality decisions should be documented in `NOTES.md`.

## Deliverables

The final submission includes:

- `src/pipeline.py` — Data cleaning and enrichment implementation.
- `data/processed/leads_clean.csv` — Final cleaned and enriched dataset.
- `data/processed/removed.csv` — Removal and deduplication audit trail.
- `logs/api_log.jsonl` — Enrichment service request log.
- `NOTES.md` — Final metrics, technical decisions, assumptions, and limitations.
- Git commit history or an approximately three-minute screen recording demonstrating the development process.

## Data Privacy

The raw dataset, cleaned customer records, enrichment cache, and API logs may contain personal information.

These files should not be committed to a public repository. Keep the source code and documentation in GitHub while delivering the required data files privately to the evaluators.

______________________________________________________________________

**Project:** FairwAI Fellowship — Automation & Data Engineer Take-home Exercise
**Candidate ID:** E8797B
