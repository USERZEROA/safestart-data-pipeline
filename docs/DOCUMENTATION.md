# SafeStart data pipeline

> [!IMPORTANT]
> **License: all rights reserved.** Copyright (c) 2026 Haiwei Yu. Course staff may view, download and run this
> repository to evaluate it; any other copying, redistribution, modification or commercial use needs the author's
> written permission. See [LICENSE](../LICENSE).

[![CI][ci-badge]][ci]

[ci-badge]: https://github.com/USERZEROA/safestart-data-pipeline/actions/workflows/ci.yml/badge.svg
[ci]: https://github.com/USERZEROA/safestart-data-pipeline/actions/workflows/ci.yml

<a href="https://cdn.jsdelivr.net/gh/USERZEROA/safestart-data-pipeline@593119ce3a8eca94d80e6fb0e4bafb87f4ad3831/docs/SafeStart-data-pipeline-video.mp4"><img
src="images/video-thumbnail.png" alt="Video walkthrough, 9 min 22 s: click to watch" width="480"></a>

**Video walkthrough** (9 min 22 s): from a crew's pre-shift check in SafeStart through a real Prefect run, the
lake, the warehouse, the risk model, the Live page, the signed official-files feed reaching SafeStart and a mine's brief.
[Watch it in the browser](https://cdn.jsdelivr.net/gh/USERZEROA/safestart-data-pipeline@593119ce3a8eca94d80e6fb0e4bafb87f4ad3831/docs/SafeStart-data-pipeline-video.mp4),
or [download the file][download].

[download]: https://github.com/USERZEROA/safestart-data-pipeline/raw/main/docs/SafeStart-data-pipeline-video.mp4

**Project documentation** (PDF, 12 pages): the executive summary, the architecture, the key components and their
implementation. [Open the PDF](SafeStart-data-pipeline-documentation.pdf).

**Live deployment**: the dashboard at <https://35.254.13.119>, on Google Cloud and fed by the Kafka stream.

## Executive summary

**Problem.** Mine crews start every shift with a hazard assessment (a JSA). The public record that should inform it is
large, scattered and moving: 3.1 million MSHA violation records, 276,013 accidents, the federal regulations they cite,
and tens of thousands of guidance pages on the MSHA and OSHA websites, republished in new versions every week or so.
SafeStart, the JSA application this pipeline serves, needs that record clean, current and comparable, down to one
mine.

**What was built.** This repository is SafeStart's data pipeline. It collects the public U.S. mine and workplace safety
record, keeps every version it downloads (except the cloud server's own copies of withdrawn official files, deleted
after 30 days), models it into a warehouse, streams MSHA's enforcement events through Kafka as they appear, and turns
it into what a crew and an analyst need before a shift: which standards inspectors cite at a mine, what its recent
accidents were, how its record compares, and which mines are most likely to have a serious accident next quarter.

Everything but the crawls runs on one small host, a 4 GB e2-medium on Google Cloud: bulk downloads feed a
content-addressed raw archive, a typed Parquet lake (Polars), a DuckDB warehouse with marts and documented SQL
questions, a Kafka stream into PostgreSQL with an anomaly forecaster, an accident-risk model, a Streamlit dashboard and
flat exports for SafeStart, orchestrated by Prefect and packaged with Docker Compose; GitHub Actions tests every push.
The polite crawlers run for days on a workstation, which keeps their 43 GB of crawled files; the server receives only
their catalogs (in `state/`), through a private Cloud Storage bucket.

<table>
<thead>
<tr>
<th>Part</th>
<th>What it is (as of the 2026-11-23 build)</th>
</tr>
</thead>
<tbody>
<tr>
<td>Sources</td>
<td>MSHA and OSHA websites, MSHA's legacy host, eCFR titles 29 and 30, MSHA's 20 open enforcement datasets, and the
Federal Register API (live)</td>
</tr>
<tr>
<td>Raw archive</td>
<td>84,602 content-addressed files, 44.6 GB on the workstation, every version kept</td>
</tr>
<tr>
<td>Lake</td>
<td>20 datasets, every downloaded version as typed Parquet (40 versions), 18,057,074 current rows</td>
</tr>
<tr>
<td>Warehouse</td>
<td>DuckDB: 8 model tables (plus 4 build-check tables), 5 marts, 10 named SQL questions; 3.1 million violations, 1.2
million inspections, 276,013 accidents</td>
</tr>
<tr>
<td>Stream</td>
<td>Kafka (2 topics) into PostgreSQL: a replay of 374,400 events from 2024 on, plus live watchers</td>
</tr>
<tr>
<td>Model</td>
<td>Serious-accident risk per mine and quarter: test ROC AUC 0.909; its riskiest 5% are ten times the base rate</td>
</tr>
<tr>
<td>Delivery</td>
<td>Streamlit dashboard (5 pages), SafeStart exports, Prefect flows on a schedule, Google Cloud VM behind HTTPS</td>
</tr>
<tr>
<td>Live</td>
<td><strong><a href="https://35.254.13.119">https://35.254.13.119</a></strong>: the dashboard served from the Google
Cloud VM, fed by the live stream; Prefect Cloud runs its batch</td>
</tr>
<tr>
<td>Quality</td>
<td>590 tests (556 at the November 23 build); CI runs lint and the tests against PostgreSQL, then the stack on sample data</td>
</tr>
</tbody>
</table>

**Evidence.** [docs/evidence/](evidence/) copies the counts behind the figures above out of the records they come
from, without local paths or ids: a real Prefect Cloud batch run, the newest completeness reports of the crawls and
the bulk downloads, a count of the raw archive and the 20 lake manifests.

## Contents

**Documentation.** This document is the project documentation: the summary above, then the architecture, the key
components and their implementation. The repository keeps it as `docs/DOCUMENTATION.md`, prints it as
[the PDF](SafeStart-data-pipeline-documentation.pdf) and opens with a one-page overview in its
[README](../README.md). The other files in [docs/](./) are
reference appendices with the full detail of each part: [ARCHITECTURE](ARCHITECTURE.md), [ERD](ERD.md),
[QUERIES](QUERIES.md), [ML](ML.md), [SAFESTART_EXPORTS](SAFESTART_EXPORTS.md),
[OFFICIAL_FILES](OFFICIAL_FILES.md) and [DEPLOYMENT](DEPLOYMENT.md).

- **Overview:** [Course requirements](#course-requirements) · [Team](#team) · [Architecture](#architecture) ·
  [Quick start](#quick-start)
- **Key components and their implementation:** [Sources and ingestion](#sources-and-ingestion) ·
  [Storage](#storage) · [Querying](#querying) · [Transformation and analysis](#transformation-and-analysis) ·
  [Streaming](#streaming) · [Orchestration](#orchestration) ·
  [Official files and the feed](#official-files-and-the-feed) · [Dashboard](#dashboard) · [Deployment](#deployment) ·
  [Testing and CI](#testing-and-ci)
- **Reflection:** [Undercurrents of data engineering](#undercurrents-of-data-engineering) ·
  [How it feeds SafeStart](#how-it-feeds-safestart) · [Limits](#limits) · [Repository layout](#repository-layout)

## Course requirements

Where each criterion of the IDS 706 final project is met:

<table>
<thead>
<tr>
<th>Requirement (points)</th>
<th>Where it is met</th>
</tr>
</thead>
<tbody>
<tr>
<td><strong>Repository and collaboration</strong> (60)</td>
<td>One member, Haiwei Yu, in every role (<a href="#team">Team</a>); commits on most days since 2026-11-17: <a
href="https://github.com/USERZEROA/safestart-data-pipeline/commits/main">history</a></td>
</tr>
<tr>
<td><strong>Data ingestion</strong> (40)</td>
<td>Six real public sources, crawled, bulk-downloaded or asked live: <a href="#sources-and-ingestion">Sources and
ingestion</a></td>
</tr>
<tr>
<td><strong>Data storage</strong> (40)</td>
<td>Raw archive, Parquet lake, DuckDB warehouse and PostgreSQL stream store: <a href="#storage">Storage</a>, with the <a
href="ERD.md">ERD</a></td>
</tr>
<tr>
<td><strong>Data querying</strong> (40)</td>
<td>Ten SQL questions over the warehouse, each with its real answer: <a href="#querying">Querying</a></td>
</tr>
<tr>
<td><strong>Transformation and analysis</strong> (40)</td>
<td>Polars builds the lake and the analysis; an accident-risk model: <a
href="#transformation-and-analysis">Transformation and analysis</a></td>
</tr>
<tr>
<td><strong>Architecture and orchestration</strong> (50)</td>
<td>The <a href="#architecture">architecture</a> diagram; Prefect flows on a schedule: <a
href="#orchestration">Orchestration</a></td>
</tr>
<tr>
<td><strong>Containers, CI/CD and testing</strong> (60)</td>
<td>Docker Compose, a locked uv environment, CI over the whole stack: <a href="#testing-and-ci">Testing and CI</a></td>
</tr>
<tr>
<td><strong>Undercurrents of data engineering</strong> (60)</td>
<td>Eight principles, each with examples: <a href="#undercurrents-of-data-engineering">Undercurrents of data
engineering</a></td>
</tr>
<tr>
<td><strong>Additional components</strong> (60)</td>
<td>A Streamlit dashboard on a Google Cloud VM, and Prefect Cloud: <a href="#dashboard">Dashboard</a>, <a
href="#deployment">Deployment</a></td>
</tr>
<tr>
<td><strong>Video and documentation</strong> (50)</td>
<td>The walkthrough (9 min 22 s) and this document's <a href="#executive-summary">one-page executive summary</a></td>
</tr>
</tbody>
</table>

## Team

A single-member team: Haiwei Yu designs, builds, tests, deploys and documents every part (ingestion, storage and data
modeling, transformation, streaming, machine learning, orchestration, the dashboard, containers, CI and the cloud
deployment).

## Architecture

```mermaid
flowchart TB
    subgraph Sources
        WEB[MSHA, OSHA websites<br/>MSHA legacy host]
        BULK[MSHA open data: 20 datasets<br/>eCFR titles 29 and 30]
        FR[Federal Register API]
    end
    subgraph Workstation
        CRAWL[Polite crawlers<br/>resumable, days long]
    end
    subgraph Batch["Batch (Prefect: daily and weekly)"]
        ACQ[Bulk downloads] --> RAW[(Raw archive<br/>content-addressed)]
        RAW --> LAKE[(Parquet lake<br/>every version)]
        LAKE --> WH[(DuckDB warehouse<br/>tables + marts)]
        RAW -. eCFR XML .-> WH
        LAKE --> ML[Accident-risk model]
        WH --> EXP[SafeStart exports]
    end
    CRAWL --> RAW
    CRAWL -. crawl catalogs .-> WH
    subgraph Streaming
        REPLAY[Replay producer] --> K{{Kafka}}
        WATCH[Live watchers] --> K
        K --> STORE[Storage consumer] --> PG[(PostgreSQL)]
        K --> AN[Analytics consumer<br/>counts + EWMA forecasts] --> PG
    end
    subgraph Official["Official files (daily)"]
        DAILY[Daily update<br/>sitemap, hubs, re-check]
        DAILY --> INV[(Crawl inventories<br/>editions + changes)]
        INV --> FEED[(Signed feed<br/>exports/official)]
        FEED --> GW["HTTPS /feed/official/"]
    end
    WEB --> CRAWL
    BULK --> ACQ
    FR --> WATCH
    WEB --> WATCH
    WEB --> DAILY
    FR --> DAILY
    CRAWL -. inventory, backfilled once .-> INV
    LAKE --> REPLAY
    LAKE --> WATCH
    WH --> DASH[Streamlit dashboard]
    PG --> DASH
    FEED -. hourly check .-> WATCH
    FEED -. status .-> DASH
    GW --> SS[SafeStart importer<br/>Report mode]
```

The batch side keeps a faithful, versioned copy of the sources and rebuilds what depends on them; the streaming side
turns the same records into events with one contract (`stream/events.py`), so a replayed record and the same record
found live by a watcher are the same event; the official-files side asks the websites every day what changed in the
pages and documents the crawls hold, and publishes what it finds as a signed feed for SafeStart.
[docs/ARCHITECTURE.md](ARCHITECTURE.md) has the packages, the event contract, the settings and the stores.

## Quick start

Requirements: Python 3.12 or later with [uv](https://docs.astral.sh/uv/), and Docker for the stack.

```bash
# the environment, from uv.lock
uv sync --all-extras
# the tests (TEST_DATABASE_URL=postgresql://... adds the PostgreSQL ones)
uv run pytest
```

Run the whole system (Kafka, PostgreSQL, the consumers, the replay, the watchers and the dashboard) with Docker Compose:

```bash
# writes .env, builds, starts, waits
python scripts/start.py --data-root <folder with lake/ and warehouse/>
# events through Kafka into PostgreSQL
uv run --extra stream python scripts/smoke_test.py
```

The dashboard then runs on your own machine at `http://localhost:8501` (`DASHBOARD_HOST_PORT` in `.env` moves it;
the copy already running in the cloud is at <https://35.254.13.119>). `--with-orchestrator` also starts the
Prefect orchestrator, which runs the batch flows on their schedules and writes the data root.

Without the real data root (the stack reads about 4.5 GB of it: the bulk files, the crawl state, the lake and the
warehouse), try it on a small synthetic one, the root CI runs the whole stack on
([docs/DEPLOYMENT.md](DEPLOYMENT.md#without-the-data-the-sample-data-root)):

```bash
# about 300 KB: two versions of five datasets, eCFR, a catalog
uv run python -m safestart_pipeline.sample sample-data
# Linux only: the orchestrator writes as uid 10001
sudo chown -R 10001:10001 sample-data
python scripts/start.py --data-root sample-data --with-orchestrator
# warehouse and exports
docker compose exec orchestrator \
  python -m safestart_pipeline.flows run batch --no-download
```

Build the data yourself (each step is resumable and polite to the sources):

```bash
# a website (also osha, then arlweb); state in <data root>/state
uv run ssp inventory msha && uv run ssp crawl msha
# is the copy complete and current?
uv run ssp verify msha --live
# bulk downloads, lake, warehouse, SafeStart exports, then the model (Prefect flows)
uv run ssp pipeline --model
# one of the documented SQL questions
uv run ssp warehouse query top_cited_sections
```

The data root defaults to `./data`; `SAFESTART_DATA_ROOT` or `data_root` in `pipeline.local.toml` moves it.
[docs/DEPLOYMENT.md](DEPLOYMENT.md) covers the stack, its settings and the cloud deployment step by step.

## Sources and ingestion

<table>
<thead>
<tr>
<th>Source</th>
<th>How it is acquired, and its inventory</th>
</tr>
</thead>
<tbody>
<tr>
<td>MSHA website</td>
<td>crawl; sitemaps, then links</td>
</tr>
<tr>
<td>MSHA legacy host</td>
<td>crawl; the links the MSHA crawl recorded to it (the host has no home page, sitemap or directory listings)</td>
</tr>
<tr>
<td>OSHA website</td>
<td>crawl; sitemaps, then links</td>
</tr>
<tr>
<td>eCFR titles 29 and 30</td>
<td>bulk download of the govinfo XML (eCFR's own full-text API is closed to robots); fixed list</td>
</tr>
<tr>
<td>MSHA open enforcement datasets</td>
<td>bulk download, every version kept; the open-data page's links</td>
</tr>
<tr>
<td>Federal Register</td>
<td>its public API, MSHA and OSHA documents (live watcher); newest first</td>
</tr>
</tbody>
</table>

The crawls of `www.osha.gov`, `www.msha.gov` and MSHA's legacy host `arlweb.msha.gov` recorded 56,104, 32,507 and
13,859 URLs and downloaded 41,157, 32,205 and 12,394 of them: 85,756 URLs that lead to 84,481 distinct files (43.1 GB,
as the dashboard's Sources page counts them). The raw archive keeps a folder per site, so it holds 84,539 crawl files
(10.9, 5.9 and 26.5 GB): those files, a second copy of the 24 files that both MSHA hosts served, and 34 sitemaps and
earlier copies of changed pages; with the 63 bulk files (1.3 GB), 44.6 GB in all. Every request follows the host's
rules:

- `robots.txt` (RFC 9309), its `Allow`/`Disallow` patterns and its `Crawl-delay`: OSHA asks for 10 seconds between
  requests and excludes every URL with a query string; MSHA sets no delay, so the crawler waits 1 second. Redirect hops
  are paced and checked like any request.
- One request at a time per host, a product-token User-Agent, conditional requests on re-checks, and backing off on
  `429`/`503` and on repeated `403` responses. A refusal is never worked around.
- Every URL the crawler learns of, from a sitemap, a page link, a redirect or the project's own seed lists, ends
  in a recorded state: fetched (with its SHA-256), unchanged, redirect, not found, error after retries, rejected (a
  body that failed its type check, after retries), or skipped with a reason (robots, page asset, query string, size
  limit, alias of another URL, not needed by the project, or excluded because another source downloads it).
- Since 2026-11-24 every body is checked by its bytes before it is kept (`crawl/content.py`): a PDF needs `%PDF-` and an
  `%%EOF` near its end, an Office file a sound zip or OLE directory, and XML and HTML must parse. An HTML page where the
  address or the declared type says a file belongs is refused (OSHA serves such pages with status 200 at some PDF
  addresses), and a refused body is never kept. The crawls counted above came before the check: the content-hash
  backfill ([below](#official-files-and-the-feed)) finds 39 of their 41,157 OSHA copies failing, and marks such a copy
  rejected but leaves its file in the raw archive and the counts above.
- Each URL has one spelling (RFC 3986): lower-case host, no fragment or default port, escaped unreserved characters
  decoded and the remaining escapes in upper case; on OSHA, Drupal's `/index.php/<path>` is the page at `/<path>`.
- Copies are complete: documents, images, audio and video are kept; a file is skipped only above 2 GB or an hour of
  download, and `ssp fetch <site> <url> --max-mb <n>` downloads such a file on its own under the same rules.
- Since 2026-11-21 the OSHA crawl leaves out what the project does not use, recorded as skipped "not needed" so it can
  be queued again: pictures, sound, video and e-book copies of publications, copies in other languages, partnership,
  success-story and grant pages, advisory-committee records, OSHA's web copy of CFR text (the bulk eCFR is complete),
  paragraph-level interlinking pages, cancelled directives listed only in the archive, the month pages of the press
  archive and the yearly federal evaluations of State Plans. Interpretations, directives, Federal Register notices,
  publications, topic pages, news and data files are all downloaded.

`ssp verify <site>` reports whether a crawl is complete: every URL in a final state, every file on disk with its
recorded size (`--rehash` recomputes each SHA-256), where redirects and outside links lead, and with `--live` whether
today's sitemaps still match the inventory. `ssp verify bulk` checks every bulk file's hash and format, and with
`--live` compares the open-data page and each eCFR title section by section with the official eCFR structure. Each run
writes its report to `<data root>/reports/`.

## Storage

<table>
<thead>
<tr>
<th>Store</th>
<th>Holds, and why this store</th>
</tr>
</thead>
<tbody>
<tr>
<td>Raw archive</td>
<td>every downloaded file, named by its SHA-256: a file reached under many URLs of one site is stored once in that
site's folder, and a file's name proves its content</td>
</tr>
<tr>
<td>Crawl and bulk state (SQLite)</td>
<td>one row per URL or bulk file and version, with its outcome, and every edition and change of each crawled URL:
resumable runs, provenance, completeness checks, the daily update of the official files</td>
</tr>
<tr>
<td>Lake (Parquet)</td>
<td>every version of the 20 MSHA datasets, typed, one file per source version: columnar, compressed, versioned history
for Polars and DuckDB</td>
</tr>
<tr>
<td>Warehouse (DuckDB)</td>
<td>the analytical model, 8 tables and 5 marts: fast SQL scans of millions of rows without a server on a 4 GB host</td>
</tr>
<tr>
<td>Stream store (PostgreSQL)</td>
<td>events, exactly-once counts, forecasts and source checks (<a href="ERD.md#stream-store-postgresql">its ERD</a>):
concurrent writers (the consumers and the watchers) and transactional upserts</td>
</tr>
</tbody>
</table>

Under the data root the raw archive stores each file as `raw/<folder>/objects/ab/cd/<sha256>`, with a folder per
website and `raw/bulk/` for the bulk downloads, and `state/` holds a SQLite file per crawl, one for the bulk downloads
and the daily update's own record (`official.sqlite`); the stream store is the PostgreSQL schema `stream`.

**Lake.** `ssp lake` turns every downloaded version of each MSHA dataset into typed Parquet under
`<data root>/lake/msha_ogd/<dataset>/`, one file per source version named after the zip's SHA-256, so a rebuild of an
unchanged version does nothing, every row traces back to the exact file it came from, and consecutive versions can be
compared; the newest is the dataset's `current` one in its `manifest.json`.

- Reading: each file is pipe-delimited Windows-1252 text, decoded to UTF-8. MSHA wraps text in double quotes but never
  escapes a quote inside it (`"54" ROLL CR. #4"`) and one contractor name holds the separator, so a quote-honoring CSV
  reader runs records together (it kept 41,410 of the 92,129 mine records). Every record is one line: the lake splits
  each line itself, and a line that still does not give the header's fields fails the version instead of shifting
  values between columns. For every version, source lines = manifest rows = Parquet rows (checked for all 40).
- Types: every column is cast to the type MSHA's definition file declares; where the data contradicts it, an override
  with its reason is recorded in the manifest and in `_dictionary.parquet`, the data dictionary of every column.
- Cleaning: spaces and Excel's leading tabs are trimmed, MSHA's unknown-value markers become nulls, and a value that
  does not parse becomes a null counted per column in the manifest. A version is rebuilt when the lake format, the
  definition file or a type override changes.

**Warehouse.** `ssp warehouse build` loads the current lake versions, the eCFR text of titles 29 and 30 and the three
crawl catalogs into one DuckDB file, `<data root>/warehouse/safestart.duckdb`: the tables `mine`, `inspection`,
`violation`, `accident`, `production_quarter`, `cfr_section`, `document` and `dataset_version`, with primary keys, and
the marts as views. It builds into a new file and swaps it in, so readers never see a half-built warehouse, and it
records what it found in `build_check` (repeated keys, rows without a key, dangling references, citations of sections
no longer in Title 30) rather than hiding it.

The diagrams show the eight tables with their keys and the columns this document relies on, in three parts so each stays
legible: a mine's enforcement record and the regulations it cites, the accidents and quarterly hours a mine reports, and
the two tables that link to no other, `document` (the crawled corpus) and `dataset_version` (the lake versions the
warehouse was built from). The build checks every reference it does not declare; every column, the marts and the build's
checks are in [docs/ERD.md](ERD.md).

```mermaid
erDiagram
    mine ||--o{ inspection : "is inspected in"
    mine ||--o{ violation : "is cited in"
    inspection |o--o{ violation : "issues"
    cfr_section |o--o{ violation : "is the title 30 text of"
    mine {
        VARCHAR mine_id PK
        VARCHAR coal_metal
        VARCHAR district
    }
    inspection {
        VARCHAR event_no PK
        VARCHAR mine_id FK
        DATE begin_date
    }
    violation {
        VARCHAR violation_no PK
        VARCHAR event_no FK
        VARCHAR mine_id FK
        VARCHAR cfr_section FK
        DATE issue_date
        BOOLEAN sig_sub
        DOUBLE proposed_penalty
    }
    cfr_section {
        INTEGER title PK
        VARCHAR section PK
        VARCHAR heading
    }
```

```mermaid
erDiagram
    direction RL
    mine ||--o{ accident : ""
    mine ||--o{ production_quarter : ""
    mine {
        VARCHAR mine_id PK
    }
    accident {
        VARCHAR document_no PK
        VARCHAR mine_id FK
        DATE accident_date
        BOOLEAN serious
    }
    production_quarter {
        VARCHAR mine_id PK, FK
        INTEGER cal_yr PK
        INTEGER cal_qtr PK
        VARCHAR subunit_cd PK
        DOUBLE hours_worked
    }
```

```mermaid
erDiagram
    direction LR
    dataset_version {
        VARCHAR dataset PK
        VARCHAR version PK
        BIGINT rows
        BOOLEAN is_current
    }
    document {
        VARCHAR url PK
        VARCHAR site
        VARCHAR kind
        VARCHAR sha256
    }
```

**Shared definitions.** One module, [`definitions.py`](../src/safestart_pipeline/definitions.py), states the rules every
component counts by: a serious accident is degree of injury 01 to 05 by its code, an injury 01 to 06, a violation's
cited section is the section its citation names without the paragraph, and a record's commodity is its mine's. The
warehouse, the stream, the watchers, the model and the dashboard all use it, so a number means the same everywhere.

## Querying

Ten SQL files in `src/safestart_pipeline/warehouse/queries/` each answer one question and say why it matters, for
example: which standards inspectors cite most (75.400, combustible accumulations, 148,461 times), how the share of
significant-and-substantial (S&S) violations moved (coal 41.6% in 2000, 19.0% in 2026), the injury rate per 200,000
hours by year, which accidents killed miners in the last ten years, the penalty per S&S violation by district, and
which mines' violations rose the most. Each runs in under 0.2 seconds:

```bash
uv run ssp warehouse query                        # the questions
uv run ssp warehouse query riskiest_active_mines  # one answer, as a Markdown table
```

The five marts (`mart_top_cited_sections`, `mart_mine_scorecard`, `mart_ss_trend`, `mart_injury_rate`,
`mart_district_year`) feed the dashboard and the exports. [docs/QUERIES.md](QUERIES.md) has every question, its
SQL file and its real result.

## Transformation and analysis

The lake build is a Polars pipeline; the analysis and the model read it with Polars lazy scans.

- `ssp ml analyze` writes three tables from the lake: S&S share by year and commodity, the injury rate per 200,000
  hours, and the most cited sections.
- `ssp ml train` builds a mine-quarter panel (1,434,710 rows, 2001 to 2026) whose counts and amounts come only from
  the four quarters before each quarter (inspections, violations, S&S violations, penalties, distinct cited sections,
  accidents, serious accidents, hours worked, employees), plus the quarter's own year and season, known in advance, and
  the mine's attributes as MSHA lists them today (coal/metal flag, commodity, mine type, state, district), and whose
  target is a serious accident in the quarter itself. It splits by time (train to 2021, validate 2022, test 2023 and
  2024), compares a logistic-regression baseline with histogram gradient boosting, and scores the open quarter (2026Q4)
  for every mine that reported hours worked in at least one of the four quarters before it, 12,722 mines (a mine
  without hours in those quarters, new or reopened, gets no score).

On the test quarters the selected gradient boosting reaches ROC AUC 0.909 and PR AUC 0.478; of the 5% of mine-quarters
it ranks riskiest, 43% had a serious accident, ten times the 4.2% base rate. [docs/ML.md](ML.md) has the leakage
guards, the calibration, the feature importances and the limits. These figures are the training run's own output,
published as [docs/ml/metrics.json](ml/metrics.json) and
[docs/ml/permutation_importance.csv](ml/permutation_importance.csv): `ssp ml train` wrote them on 2026-11-23
from that day's MSHA files, and [docs/ML.md](ML.md#the-published-run-docsml) says how to reproduce them.

## Streaming

Two Kafka topics carry one validated event envelope (`stream/events.py`): `msha.enforcement` (inspections, violations,
107(a) imminent-danger orders and accidents, keyed by mine) and `safety.sources` (new dataset versions, website page
changes, Federal Register documents). The `event_id` is the source's own key, so every step is idempotent.

- The replay producer sends the enforcement history from the lake in source-time order on a source clock (5 seconds per
  source day by default: 374,400 events from 2024 to 2026 in about 90 minutes), month by month in flat memory.
- The live watchers compare each new dataset version with the one before (only new records become events), read MSHA's
  and OSHA's sitemaps against the crawl inventories for added, changed and dropped pages, and ask the Federal Register
  API for new MSHA and OSHA documents, each on its own schedule and under the same robots.txt rules as the crawls (and
  never while that site's crawl is writing). The replay and the version watcher share one record-to-event mapping
  (`stream/records.py`). An hourly check (`feed-official`) reads signed official-file manifests and publishes their
  new, changed, gone, restored and moved entries. A page discovered by both the feed and a sitemap is announced once.
- The storage consumer stores each event once in PostgreSQL; the analytics consumer keeps daily counts per kind and
  district exactly once (a ledger of counted events), and forecasts each day one step ahead with an exponentially
  weighted average of the same weekday over 26 weeks, flagging days more than three scales above or below it (the
  weighted standard deviation, at least a Poisson count's and at least 1). Offsets are committed only after the
  database commit, so a crash replays a batch instead of losing it.
- The forecasts' clock follows the replay: each replayed event carries the last day of its pass, live events found
  meanwhile are counted at once but forecast only when the replay has passed their days, and after the pass the live
  days move the clock, so the days the watcher finds are forecast and judged as soon as they are complete.

## Orchestration

Prefect runs the batch side as flows of retried, logged tasks (`src/safestart_pipeline/flows/`): every day at 14:00 UTC
the bulk downloads, the lake, the warehouse and the SafeStart exports; every Sunday at 15:00 UTC the model and the
analysis tables; every day at 16:30 UTC the daily update of the official files (below). A failed step lets the later
ones run on what is held wherever that is sound (a failed download keeps the copy already held), and the run is marked
failed at the end. `python -m safestart_pipeline.flows serve` serves the flows as Prefect Cloud deployments when
`PREFECT_API_URL` and `PREFECT_API_KEY` are set, and otherwise keeps the same schedule in its own process; `ssp
pipeline` runs the batch and the model once.

The crawls that build an inventory stay outside Prefect on purpose: they run for days on a workstation, resumable and
paced by each site's crawl delay, and feed the raw archive the flows read. Delivery is manual by design: CI tests every
push, and the cloud server takes a new `main` when it is stopped and started (docs/DEPLOYMENT.md).

## Official files and the feed

The official flow (`flows/official.py`, package `official/`) re-checks the crawled copies of the official pages and
documents without the workstation, and publishes what changed for SafeStart. It runs every day at 16:30 UTC, after the
batch and the Sunday model, and stops by 04:30 UTC, before SafeStart's daily import at 06:00; `ssp official run` starts
one by hand and `ssp official status` shows the latest. [docs/OFFICIAL_FILES.md](OFFICIAL_FILES.md) has its rules
and the feed's contract.

The recording shows manifests 6 through 8 with their signatures verified against the public key SafeStart pins and
their SHA-256 links, then SafeStart's own overview on a test instance with synthetic accounts: manifest 8 verified and
imported in Report mode, with the same publisher counts. Production SafeStart 1.2.0 recorded manifest 8 with the same
SHA-256 on December 1, 2026 at 16:26 UTC, its first read of the feed. Manifest 2, the first daily run, had recorded 3
new files and 12 changed files, and manifest 3 confirmed 3,904 pages unchanged. [Latest signed feed manifest](https://35.254.13.119/feed/official/latest.json).

- **What it asks.** A probe of `www.msha.gov`, the eCFR titles the batch found new and the Federal Register's final
  rules for titles 29 and 30 (as hints), the MSHA legacy host for at most two hours (it has no sitemap: every page that
  links a held file, so a file listed under a new name is found the day its page changes, then its held documents),
  then OSHA until the deadline: its sitemap, the 500 hub pages whose links reach 98.8% of the files the project's pages
  link to, new URLs, and a rolling re-check of the held copies, the one due longest first. Every request to OSHA and
  the legacy host keeps the crawler's rules (robots.txt, the `Crawl-delay`, conditional requests, the stop on a
  sustained block), under that site's own crawl lock, never the batch's.
- **What it checks.** Every body is checked by its bytes before it is kept (above). A page has changed when the
  SHA-256 of its main text has, so the values Drupal changes on every request never count; a file when its SHA-256
  has. A 404 or 410 retires a URL at once, and its original is deleted from the server 30 days later unless it comes
  back; a refusal, an error or no answer retires nothing.
- **What the feed holds.** After each run a manifest lists what was new, changed, gone, restored or moved, the URLs
  confirmed unchanged, the refused bodies, the eCFR and Federal Register hints and each source's status, a heartbeat
  on a quiet day. Each manifest is signed with Ed25519 and chained to the one before by sequence and SHA-256.
- **Where it is served.** The server writes the manifests to `exports/official/`, keeps them 45 days, and its HTTPS
  gateway serves them read-only at `https://<server>/feed/official/`, with `latest.json`, its signature and the
  public key; the signing key lives only in the server's `.env`. SafeStart's importer, released in SafeStart 1.2.0 on
  December 1, 2026, takes each manifest as a hint and downloads every file it acts on itself, from the official host.
- **Backfill first.** The first crawls recorded their copies without a content hash. `ssp official backfill-hashes
  <site>` examines them in the raw archive, which it only reads: of OSHA's 41,157 copies, 41,118 are usable, 30 are
  HTML pages at PDF addresses and 9 are truncated PDFs (about 46 minutes on the workstation with a cold disk cache,
  2026-11-24). The server holds none of the crawls' originals, so it skips a site whose inventory still holds copies
  without a hash ("not backfilled") until the backfilled inventory is placed there through the bucket
  (docs/DEPLOYMENT.md).

In three runs from the workstation against the real sites on 2026-11-24 (263 requests in 23 minutes), the daily update
found two real page edits, confirmed 63 OSHA hub pages unchanged (42 of them in new bytes with the same text) and
refused 3 broken Federal Register files; with a heartbeat after them, it published 4 manifests whose signatures, chain
and counts verified. Its limits:

- OSHA's 10-second `Crawl-delay` leaves the daily update about 4,000 requests in its 12-hour window, against the 27,263
  held copies the project needs, so the re-check is rolling: a change is found when its URL next comes round (files
  about weekly, pages about monthly), unless a hub page or the sitemap points to it sooner.
- `www.msha.gov` refuses the cloud server (it serves an HTML page in place of its sitemap, as the watcher found): every
  run records the refusal and never works around it, and that site's pages are not updated: the feed lists none of
  them, and the dashboard's Sources page says since when the refusals have run.
- A page that keeps navigation inside its main content changes when the navigation does: in the first of those runs,
  1 of the 66 OSHA hub pages it asked was listed as changed only because its section menu shrank.

## Dashboard

The Streamlit dashboard reads the warehouse, PostgreSQL and the official-file records on this host. Its dark theme
uses cyan for selection and keyboard focus.

- **Live** shows seven totals grouped by Kafka topic on one desktop row. On a phone the four enforcement totals form
  two pairs and the three source totals use two columns. Select All, Replay or Live for stored totals and 24-hour
  arrivals. Bars show the last 14 UTC source days across both modes. During the 16:30–04:30 UTC official-file window,
  the page shows recorded requests and changes, the feed sequence and age, and the last and estimated next watcher
  checks. Activity charts separate replay and live arrivals by hour, day or minute. The newest events retain their
  dates, and the heartbeat shows 48 hours of checks, runs and publishes alongside the next 12 hours of scheduled
  activity.
- **Enforcement**: daily counts by kind and district, observed against forecast, with the flagged anomalies;
- **Standards**: the most cited sections with their text, and the S&S trend;
- **Mine brief**: one mine's brief for a crew before a shift (search by name or MSHA ID): its 12-month record against
  the national injury rate, the standards cited most there with their text, and its recent accidents;
- **Sources** opens with the official run, its recent changes, feed history and publish warnings. The check table,
  dataset versions and downloaded corpus follow.

The video and the stills below show the sci-fi dashboard deployed on November 26 at 08:03 UTC: the mine brief at
desktop and phone widths.

<img src="images/dashboard-mine-brief.png" width="520"
alt="Mine brief of Marshall County Mine: its 12-month record and the standards cited most there, with their text">
<img src="images/dashboard-mine-brief-phone.png" width="240" alt="The same mine brief at phone width">

The Enforcement page: one district's violations each day over the past year against the one-step-ahead
forecast, which has learned the weekly rhythm of inspections (days it flags, when the window has any, are marked in
red):

<img src="images/dashboard-forecast.png" width="640"
alt="Observed violations per day in district C04 against the one-step-ahead forecast">

## Deployment

One image runs every pipeline service; `docker-compose.yml` adds Kafka (KRaft, small heap) and PostgreSQL, with memory
limits that fit a 4 GB e2-medium. Every pipeline service runs as an unprivileged user without Linux capabilities and
mounts the data root read-only, except the orchestrator, the one writer of the data root. On Google Cloud,
`deploy/gcp/create-vm.sh` creates the VM, a reserved address, a firewall that admits only HTTP and HTTPS, and a service
account that can only read the data bucket; at boot `deploy/gcp/startup.sh` adds swap, installs Docker, copies the data
it lacks from the bucket, places a crawl inventory uploaded to the bucket's `state-replace/` (once per upload) and
starts the stack with Caddy serving HTTPS: the dashboard, and the official-files feed at `/feed/official/` from a
read-only mount. [docs/DEPLOYMENT.md](DEPLOYMENT.md) has the steps and a cost estimate.

It runs that way now: an e2-medium in us-central1 serves the dashboard at <https://35.254.13.119> with a Let's Encrypt
certificate for the address, the replay and the live watchers feed its stream, and its orchestrator serves the daily
batch and the weekly model as Prefect Cloud deployments.

## Testing and CI

The 2026-11-24 suite collects 590 tests: each package against small fixtures (synthetic lake versions, crawl stores,
eCFR XML, HTTP mocks of the sources), the PostgreSQL consumers against a real database when `TEST_DATABASE_URL` is set,
the flows under a temporary Prefect API, the dashboard pages through Streamlit's AppTest on a warehouse the real build
made, and the deployment files themselves (memory budget, mounts, users, the cloud scripts against a stand-in gcloud).

The GitHub Actions workflow (`.github/workflows/ci.yml`) tests the parts, then the whole system:

- `test`: ruff, and the whole suite against a PostgreSQL service;
- `stack`: builds the image, writes the synthetic sample data root (`python -m safestart_pipeline.sample`), starts every
  service on it, runs the batch flow in the orchestrator (lake, warehouse, SafeStart exports), the replay and the
  version watcher, then checks the events by mode and kind, the daily counts and the version check in PostgreSQL, the
  warehouse's tables, the export files against their manifest, the dashboard's health, and sends contract events
  through Kafka into PostgreSQL with `scripts/smoke_test.py`.

## Undercurrents of data engineering

**Scalability.** Every heavy step streams instead of loading datasets whole: the lake transcodes line by line and
writes Parquet through Polars' streaming sink; the warehouse and the watchers query Parquet through DuckDB under an
explicit memory limit (1 GB for the build, 256 MB for the version watcher); the replay sorts one month at a time
(under 170 MB for 374,400 events). Kafka partitions enforcement events by mine across consumer groups that scale by
partition: storage is idempotent on `event_id`, and the analytics consumer stays exact even with a second instance,
since an advisory lock serializes its transactions (one instance is the configured default).

**Modularity.** Each stage is a package with one job and a narrow interface (`crawl`, `acquire`, `lake`, `warehouse`,
`stream`, `watch`, `ml`, `dashboard`, `flows`, `official`) and runs on its own (`ssp <command>` or `python -m
<package>`). Stages meet only at documented contracts: the lake's manifests, the warehouse's tables and views
(docs/ERD.md), the event envelope (`stream/events.py`), the export files (docs/SAFESTART_EXPORTS.md) and the official
files' feed (docs/OFFICIAL_FILES.md).

**Reusability.** One rule set (`definitions.py`) serves DuckDB SQL, Polars and Python; one record-to-event mapping
(`stream/records.py`) serves the replay and the live watcher; the robots.txt client (`crawl/robots.py`) serves the
crawlers, the bulk downloads, the completeness checks and the watchers; one Docker image runs every pipeline service.

**Observability.** Nothing is dropped silently: every URL ends in a recorded state with a reason, the lake's manifests
count the lines read each way, the decoding and every failed cast per column, the lake build logs each dataset's
outcome, the warehouse records its checks in `build_check`, every repeated key in `duplicate_row` and every row without
a key in `null_key_row`, a failed request in a live completeness check is reported without losing the rest of the
report, each live check writes a row to `stream.source_checks` (shown on the dashboard's Sources page), Prefect keeps
every flow and task run with its logs, and `scripts/smoke_test.py` proves the stream end to end.

**Data governance.** Every lake file is named after the SHA-256 of the source file it came from and its manifest names
that file, when it was first seen and its Last-Modified date; events carry their dataset and version; the warehouse
records its sources in `dataset_version` and `build_info`, and the exports' manifest carries the lake versions, the
eCFR editions and file hashes. Every version the pipeline downloads is kept, with one exception by design: the cloud
server deletes an edition its daily update downloaded once its URL has been retired (a 404 or 410) for 30 days, and
nothing copies the server's downloads elsewhere, so that edition is then gone; the workstation's raw archive and the
bucket keep what they hold, since the purge never touches them. `_dictionary.parquet` documents every column with MSHA's
own description, and each type override states its reason. The crawls follow each site's robots.txt and pacing, and what
is left out is recorded with a reason. Only public data is collected, and the cloud bucket is private.

**Reliability.** Writes are atomic (a temporary file renamed into place for every lake file, manifest, warehouse and
export); one writer lock on the data root keeps a second batch, model or lake run out, and another keeps one warehouse
writer at a time; crawls and downloads resume from their state, and a failed download keeps the verified copy in use;
flows retry their tasks, let later steps run on held data, and the local scheduler retries a run that fails to start; a
version that cannot be read correctly fails loudly rather than shifting values; the stream commits Kafka offsets after
the database commit and counts each event exactly once across replays and restarts; Compose restarts services and checks
their health; the cloud data copy never overwrites or deletes.

**Efficiency.** Re-checks are conditional requests (unchanged files cost a 304), an unchanged lake version is never
rebuilt (a full lake check takes under a second), the lake keeps 40 versions of 20 datasets in 0.84 GB of Parquet, Kafka
compresses with lz4, the model trains in under two minutes with two threads in the image, and the whole stack fits a 4
GB VM (about 600 MB at rest).

**Security.** Secrets come only from the environment: `scripts/start.py` writes a random database password into a
private `.env` that git ignores. The pipeline's own containers run as uid 10001 without Linux capabilities and with
`no-new-privileges`, and all but the orchestrator mount the data root read-only; Kafka and PostgreSQL run their official
images, reachable only on 127.0.0.1, and the Caddy gateway, the one service listening beyond the host, keeps only the
capability to bind ports 80 and 443. On
Google Cloud the firewall admits only HTTP and HTTPS, the bucket is private with public access prevented, and the VM's
service account may only read that bucket. The dashboard opens its stores read-only with statement timeouts and
escapes what it displays.

## How it feeds SafeStart

SafeStart is a separate application. It does not import the warehouse exports yet: the pipeline hands it two flat
Parquet files and a manifest (`ssp warehouse export`, [docs/SAFESTART_EXPORTS.md](SAFESTART_EXPORTS.md)):

- `mine_profiles.parquet` (92,129 mines): each mine's 12-month record and its most cited sections with their headings,
  so a crew's pre-shift assessment can open with the hazards inspectors find most at that mine;
- `cited_sections.parquet` (1,789 sections): every cited standard with its counts, its S&S share and its current text,
  so SafeStart's regulation library can put the most cited standards first and flag cited sections no longer in force;
- `manifest.json`: row counts, file hashes and the exact source versions, so an importer can check what it loads.

It also publishes the signed daily feed of the official files
([Official files and the feed](#official-files-and-the-feed), [docs/OFFICIAL_FILES.md](OFFICIAL_FILES.md)). Since
SafeStart 1.2.0 (December 1, 2026), SafeStart reads it every day: it verifies each manifest with the public key it pins,
learns which pages and documents are new, changed, gone or confirmed current, and takes no file from the pipeline. It
runs in Report mode, recording the changes it would make, until an administrator approves applying them.

## Limits

- MSHA publishes its datasets with a lag: the newest days of a version are incomplete, so the newest days' counts are
  low until the next version arrives.
- The model ranks mines by recorded history; it knows nothing a dataset does not record (conditions, staffing) and is a
  screening aid, not a prediction of any one accident.
- OSHA's sitemap gives no modification dates, so its sitemap check detects additions and drops. The hourly
  `feed-official` check can announce content changes after the daily run publishes a signed manifest. A quiet run
  can advance the feed sequence with zero page changes. Stored totals grow only when a distinct event arrives.
- From the cloud VM, MSHA's site answers the request for its sitemap (`https://www.msha.gov/sitemap.xml`) with an
  HTML page instead of the sitemap, while a workstation gets the XML, so the hosted watcher records
  `sitemaps-msha` as refused and finds no MSHA page changes there; a refusal is never worked around.
- govinfo's eCFR bulk files can trail eCFR: on 2026-11-23 title 29 was amended to 2026-11-09 while eCFR showed
  2026-11-10, so `ssp verify bulk --live` reports it as not complete until govinfo publishes a newer file.
- 238 OSHA URLs answered 403 (90 of them pages the project needs) and are recorded as such; a refusal is never
  worked around.
- The daily update of the official files re-checks OSHA only at its 10-second pace, cannot update `www.msha.gov`
  pages from the cloud server, and takes a navigation change inside a page's main content for a change of the page
  ([Official files and the feed](#official-files-and-the-feed)).
- MSHA writes some quotes inside text doubled (`4"" x 3""`); the lake keeps text as MSHA wrote it, so 14,278 accident
  narratives show doubled quotes.

## Repository layout

```
src/safestart_pipeline/   crawl, acquire, lake, warehouse, stream, watch, ml,
                          dashboard, flows, official, definitions, sample, cli
tests/                    pytest suite (fixtures only; never the real data root)
docs/                     ARCHITECTURE, ERD, QUERIES, ML, SAFESTART_EXPORTS,
                          OFFICIAL_FILES, DEPLOYMENT; ml/ (the published model
                          metrics), evidence/ (the records behind the summary
                          figures)
deploy/                   Caddyfile and the Google Cloud scripts
scripts/                  start.py (Compose launcher), smoke_test.py,
                          crawl start/stop for Windows
```
