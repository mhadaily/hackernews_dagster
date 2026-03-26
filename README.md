# Hacker News Pipeline — Dagster

A [Dagster](https://dagster.io/) data pipeline that ingests top stories from
[Hacker News](https://news.ycombinator.com/), transforms them into a structured
DataFrame, and produces a summary with metadata. Built as a companion project
for a Pluralsight course.

## Pipeline overview

The pipeline is organized into three assets that form a linear dependency chain:

```
hackernews_top_stories → top_stories_dataframe → top_stories_summary
```

| Asset                    | Module       | Description                                                                           |
| ------------------------ | ------------ | ------------------------------------------------------------------------------------- |
| `hackernews_top_stories` | `ingestion/` | Fetches the top 20 stories from a local JSON snapshot or the live HN API              |
| `top_stories_dataframe`  | `analytics/` | Selects key columns, converts timestamps, and sorts by score                          |
| `top_stories_summary`    | `analytics/` | Computes story count, top/avg scores, and returns a `MaterializeResult` with metadata |

Data fetching is handled by `HNResource`, a configurable Dagster resource that
can read from an offline snapshot (`data/stories.json`) or the live Hacker News
Firebase API.

## Project structure

```
src/hackernews_dagster/
├── definitions.py          # Entry point — loads defs folder
└── defs/
    ├── resources.py        # HNResource (snapshot / live API)
    ├── jobs.py             # Asset job definition
    ├── ingestion/
    │   └── assets.py       # hackernews_top_stories
    └── analytics/
        └── assets.py       # top_stories_dataframe, top_stories_summary
tests/
    └── test_assets.py      # Unit tests for all three assets
scripts/
    └── download-snapshot.py  # Refresh data/stories.json from live API
```

## Getting started

### Prerequisites

- Python 3.10+
- [uv](https://docs.astral.sh/uv/) (recommended) or pip

### Install dependencies

**With uv:**

```bash
uv sync
source .venv/bin/activate
```

**With pip:**

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -e ".[dev]"
```

### Run the Dagster UI

```bash
dg dev
```

Open [http://localhost:3000](http://localhost:3000) to view the asset graph and
trigger materializations.

### Run tests

```bash
pytest tests/test_assets.py -v
```

## Refreshing the snapshot

The bundled `data/stories.json` contains a point-in-time snapshot. To pull fresh
data from the live API:

```bash
python scripts/download-snapshot.py
```

## Switching to live data

By default, `HNResource` reads from the local snapshot. To fetch from the live
Hacker News API instead, configure the resource in
[defs/resources.py](src/hackernews_dagster/defs/resources.py):

```python
defs = dg.Definitions(resources={"hn": HNResource(use_live_fetch=True)})
```

- [Dagster University](https://courses.dagster.io/)
- [Dagster Slack Community](https://dagster.io/slack)
