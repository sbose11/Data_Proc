# hn_trends

A dbt project that turns raw Hacker News (HN) story and comment payloads into cleaned, typed **silver** tables and dashboard-ready **gold** marts, with data tests on both layers and **schema drift checks** that flag when the shape of the incoming JSON changes.

> Scope: this README only describes what exists inside the `hn_trends/` dbt project. Anything not built yet is marked **TODO**.

## Overview

- **Engine:** DuckDB. The dbt profile is named `duckdb_conn` (see [dbt_project.yml](dbt_project.yml)), and the SQL uses DuckDB functions (`json_extract`, `json_keys`, `unnest`, `list_contains`, `regexp_matches`, `median`, `isodow`, `percent_rank`).
- **Input:** one source table, `bronze.raw_data`, with columns used by the models: `dt`, `type` (`'story'` or `'comment'`) and `raw_payload` (JSON).
- **Silver output:** two incremental tables, `_stg_hn_stories` and `_stg_hn_comments`.
- **Gold output:** five marts: `mart_daily_summary`, `mart_domain_stats`, `mart_story_posting_stats`, `mart_top_stories` and `mart_topic_trends`.
- **Quality:**
  - Column-level tests on the silver models.
  - Four singular tests and two seeds that compare the keys in the raw JSON against an expected list (schema drift).
  - Column-level and model-level tests on every gold mart, declared in [models/gold/gold_properties.yml](models/gold/gold_properties.yml). Currently 76 tests across the five marts.
- **Packages:** `dbt-labs/dbt_utils >= 1.3.0` is declared in [packages.yml](packages.yml) and is used by the gold tests (`accepted_range`, `expression_is_true`, `unique_combination_of_columns`).

Not covered here:

- How `bronze.raw_data` is populated. It is loaded by `data_load/bronze_load.py`, described in the [project README](../README.md).
- The connection details in `profiles.yml`, beyond the database location (see [Running the project](#running-the-project)). **TODO:** document the profile setup without credentials.

## Architecture

```mermaid
flowchart LR
    A["Upstream load<br/>data_load/bronze_load.py"] --> B[("bronze.raw_data<br/>dt, type, raw_payload")]

    subgraph dbt["dbt project: hn_trends"]
        B --> S1["silver._stg_hn_stories<br/>(incremental)"]
        B --> S2["silver._stg_hn_comments<br/>(incremental, recursive)"]

        SEED1["seed: expected_story_keys"] --> D1
        SEED2["seed: expected_comment_keys"] --> D2
        B --> D1["drift tests: stories<br/>missing_story_cols<br/>unexpected_story_cols"]
        B --> D2["drift tests: comments<br/>missing_comment_cols<br/>unexpected_comment_cols"]

        S1 --> G1["gold.mart_daily_summary"]
        S2 --> G1
        S1 --> G2["gold.mart_domain_stats"]
        S2 --> G2
        S1 --> G3["gold.mart_story_posting_stats"]
        S1 --> G4["gold.mart_top_stories"]
        S2 --> G4
        S1 --> G5["gold.mart_topic_trends"]
        SEED3["seed: tech_keywords"] --> G5
    end
```

Data tests on the silver models are declared in [models/silver/_silver_properties.yml](models/silver/_silver_properties.yml), and on the gold marts in [models/gold/gold_properties.yml](models/gold/gold_properties.yml). The drift tests read the **bronze** table directly, not the silver tables.

## Folder structure

```
hn_trends/
├── dbt_project.yml          # project config: paths, materializations, seed config
├── packages.yml             # dbt_utils dependency
├── package-lock.yml         # locked package versions
├── profiles.yml             # connection profile (database path comes from DATA_DIR)
├── models/
│   ├── silver/
│   │   ├── _src_hn_trends.yml        # source: hn_trends_brnz -> bronze.raw_data
│   │   ├── _silver_properties.yml    # column docs and data tests for silver models
│   │   ├── _stg_hn_stories.sql       # silver stories model
│   │   └── _stg_hn_comments.sql      # silver comments model
│   └── gold/
│       ├── gold_properties.yml       # model/column docs and data tests for the marts
│       ├── mart_daily_summary.sql
│       ├── mart_domain_stats.sql
│       ├── mart_story_posting_stats.sql
│       ├── mart_top_stories.sql
│       └── mart_topic_trends.sql
├── seeds/
│   ├── expected_story_keys.csv       # expected JSON keys for stories
│   ├── expected_comment_keys.csv     # expected JSON keys for comments
│   └── tech_keywords.csv             # keyword -> category list for mart_topic_trends
├── tests/                            # singular tests (schema drift)
│   ├── missing_story_cols.sql
│   ├── unexpected_story_cols.sql
│   ├── missing_comment_cols.sql
│   └── unexpected_comment_cols.sql
└── .vscode/extensions.json
```

`dbt_project.yml` also declares `macros/` as a macro path, but the project has no macros (the folder is empty, so it is not tracked by git).

## Running the project

From this folder:

```bash
dbt deps                                  # first time only: installs dbt_utils
dbt seed                                  # expected-key tables and tech_keywords
dbt build --vars '{start_date: "YYYY-MM-DD", end_date: "YYYY-MM-DD"}'
```

- `dbt build` runs seeds, models and tests in dependency order. Silver reads only the `start_date` to `end_date` range on incremental runs, and the drift tests always filter on that range, so the two variables must be passed (they are not defined in `dbt_project.yml`). **TODO:** document the orchestration that supplies them.
- Gold marts do not use the variables. They are rebuilt as full tables from whatever is in silver.
- To run only the gold layer and its tests: `dbt build --select path:models/gold`.
- The database file is `hn_trends.duckdb` inside the folder given by the `DATA_DIR` environment variable. If `DATA_DIR` is not set, `profiles.yml` falls back to `../../../data`, which is the repository-root `data/` folder when dbt is run from this folder. This is the same file `bronze_load.py` writes to.
- Models are built into schemas `<profile schema>_silver` and `<profile schema>_gold`. With the current profile (`schema: hn_proj`) the schemas are `hn_proj_silver` and `hn_proj_gold`.

## Data layers

### Bronze (source only)

Declared in [models/silver/_src_hn_trends.yml](models/silver/_src_hn_trends.yml) as source `hn_trends_brnz`, schema `bronze`, table `raw_data`. The project does not build or test this table. No source freshness or source tests are defined. **TODO:** add them if wanted.

### Silver

Configured in `dbt_project.yml` as `materialized: table` in schema `silver`. Both models override this with `incremental` and the `delete+insert` strategy. Both expose the partition date as a column named `dt`, which is also their `unique_key`.

#### `_stg_hn_stories` ([SQL](models/silver/_stg_hn_stories.sql))

| | |
|---|---|
| Source rows | `raw_data` where `type = 'story'`; each row's JSON holds a `hits` array that is unnested |
| Incremental key | `dt` (replaces a whole day at a time) |
| Incremental filter | `dt between var('start_date') and var('end_date')`. The filter applies on incremental runs only. |
| Dedup | `qualify row_number() over (partition by story_id order by dt, story_created_at_ts) = 1` keeps one row per `story_id` |
| Columns | `dt`, `story_id`, `author`, `title`, `url`, `points`, `num_comments`, `story_created_at_ts`, `updated_at`, `tags`, `front_page`, `ask_hn`, `show_hn`, `children`, `date_loaded` |

`front_page`, `ask_hn` and `show_hn` are flags derived from the `_tags` list.

#### `_stg_hn_comments` ([SQL](models/silver/_stg_hn_comments.sql))

| | |
|---|---|
| Source rows | `raw_data` where `type = 'comment'`; `raw_payload` is treated as a JSON array of top-level items |
| Flattening | A recursive CTE (`comment_nodes`) walks each item's `children` and records the nesting level as `depth` (top-level comment = 1) |
| Incremental key | `dt` (replaces a whole day at a time) |
| Incremental filter | Same `start_date` / `end_date` filter as stories, on incremental runs only |
| Dedup | `qualify row_number() over (partition by comment_id order by dt, comment_created_at_ts) = 1` keeps one row per `comment_id` |
| Columns | `dt`, `story_id`, `comment_author`, `comment_id`, `comment_created_at_ts`, `comment_text`, `comment_url`, `comment_parent_id`, `comment_story_id`, `depth`, `date_loaded` |

#### Silver tests ([_silver_properties.yml](models/silver/_silver_properties.yml))

`_stg_hn_stories`:

| Column | Tests |
|---|---|
| `dt` | `not_null` |
| `story_id` | `not_null`, `unique` |
| `author` | `not_null` |
| `title` | `not_null` |
| `story_created_at_ts` | `not_null` |
| `points` | `not_null` with `warn_if: ">0"` and `error_if: ">100"` (a few nulls warn, many fail) |

`_stg_hn_comments`:

| Column | Tests |
|---|---|
| `dt` | `not_null` |
| `comment_id` | `not_null`, `unique` |
| `comment_author` | `not_null` |
| `comment_created_at_ts` | `not_null` |
| `comment_text` | `not_null` |
| `comment_story_id` | `not_null` |

No `relationships` tests (for example comment to story) and no `accepted_values` tests exist on the silver models. **TODO:** add them if wanted.

### Gold layer

Configured in `dbt_project.yml` as `materialized: table` in schema `gold`. The marts read only from the silver tables (and the `tech_keywords` seed).

Each mart's time window is measured back from the **latest `dt` in `_stg_hn_stories`**, not from today's date. A pipeline that has not run for a few days therefore still produces populated marts.

| Mart | Grain (one row per) | What it holds | Window |
|---|---|---|---|
| `mart_daily_summary` | `dt` | Stories posted, unique story authors, average points, total comments, unique commenters, average and maximum conversation depth, Ask HN and Show HN counts | latest `dt` minus 90 days, inclusive |
| `mart_domain_stats` | `story_domain` | For stories that have a URL: story count, unique authors, average points, total comments, average and maximum conversation depth, Show HN count, unique commenters | latest `dt` minus 90 days, inclusive |
| `mart_story_posting_stats` | weekday x UTC hour | Stories posted, median points and average points for each weekday and hour of day | the 30 days after (latest `dt` minus 30 days) |
| `mart_top_stories` | `dt` + `story_id` | The top stories of each day by a composite trend score, with points, comment counts, unique commenters and front-page flag | the 14 days after (latest `dt` minus 14 days) |
| `mart_topic_trends` | `dt` + `keyword` + `category` | Stories per day whose title matches a keyword from the `tech_keywords` seed, with average and total points and total comments | latest `dt` minus 7 days, inclusive |

Notes on specific marts:

- **`mart_daily_summary` and `mart_domain_stats`**: unique commenters are counted in their own CTE (per day, per domain) so that joining to comments does not multiply the story-level numbers. `story_domain` is the host of the story URL with the scheme and `www.` removed (`https://www.example.com/a` becomes `example.com`). Stories without a URL, such as Ask HN posts, are left out of `mart_domain_stats`. Conversation depth is `max(depth)` per story from the silver comments.
- **`mart_story_posting_stats`**: weekday number is the ISO weekday (1 = Monday), and hours are UTC.
- **`mart_top_stories`**: for each day, three inputs are log-scaled with `ln(1 + x)` and then converted to a percent rank within that day: story points, comment count and number of unique commenters. Front-page status is 1 or 0. The score is:

  `0.60 * points + 0.20 * unique commenters + 0.15 * comments + 0.05 * front page`

  The weights add up to 1, so the score is between 0 and 1. The three highest scores per day are kept using `dense_rank() <= 3`, so ties on the score can produce more than three rows for a day. Comments are joined to stories on `story_id` and `dt`.
- **`mart_topic_trends`**: a story matches a keyword when the title matches a regular expression built from the seed: `\bkeyword\b` when `match_type` is `word`, and `\bkeyword` (a word prefix) for anything else. Matching is case-insensitive. A story that matches several keywords is counted once under each of them.
- **Front-page flag**: `mart_top_stories` still uses it as an input. The daily and domain marts leave front-page counts out on purpose; see [Known issues and TODOs](#known-issues-and-todos).

#### Gold tests ([gold_properties.yml](models/gold/gold_properties.yml))

The file documents every mart and column and declares these test types:

| Kind | What is checked |
|---|---|
| Grain | `unique` on `mart_daily_summary.dt` and `mart_domain_stats.story_domain`. `unique_combination_of_columns` for the other three: weekday number + hour (posting stats), `dt` + `story_id` (top stories), and `dt` + `keyword` + `category` (topic trends). |
| Nulls | `not_null` on keys, counts and the trend score. Columns that can legitimately be empty (for example `unique_commenters` or conversation depth on a day with no loaded comments) are not forced to be non-null. |
| Ranges | Counts are at least 1 (or at least 0 where zero is valid), points and comments are at least 0, conversation depth is at least 1, hour of day is 0 to 23, weekday number is 1 to 7, and `composite_trend_score` is between 0 and 1. |
| Allowed values | Weekday names (Monday to Sunday) and `is_front_page` (true or false). |
| Cross-column | `unq_story_authors <= total_stories`, `total_ask_hn_cnts + total_show_hn_cnts <= total_stories`, and `total_show_hn_cnts <= total_stories` in the domain mart. |
| Relationships | `dt` (and `story_id` in the top stories mart) exist in `_stg_hn_stories`. `keyword` and `category` in the topic mart exist in the `tech_keywords` seed. |
| Warning only | `story_domain <> ''` is set to `warn`, because the domain regex returns an empty string for URLs that are not `http(s)://host`. |

Tests that depend on the volume of data, such as source freshness or reconciliation between marts, are not defined. **TODO:** add them if wanted.

### Seeds

| Seed | Columns | Used by |
|---|---|---|
| [expected_story_keys.csv](seeds/expected_story_keys.csv) | `key_name`, `is_required` | schema drift tests for stories |
| [expected_comment_keys.csv](seeds/expected_comment_keys.csv) | `key_name`, `is_required` | schema drift tests for comments |
| [tech_keywords.csv](seeds/tech_keywords.csv) | `keyword`, `category`, `match_type` (`word` or `prefix`) | `mart_topic_trends` |

All seeds load into the `silver` schema (`+schema: silver` in `dbt_project.yml`). To track a new topic, add a row to `tech_keywords.csv` (no spaces after the commas, and use exactly `word` or `prefix`), then run `dbt seed` and rebuild `mart_topic_trends`.

## Schema drift checks

The idea is to compare the JSON keys that actually appear in `bronze.raw_data` with a list of expected keys kept in seed files. All four tests are singular tests in `tests/`, and a singular test fails when it returns rows. They filter on `dt between var('start_date') and var('end_date')`.

### Expected-key seeds

| Seed | Columns | Notes |
|---|---|---|
| [expected_story_keys.csv](seeds/expected_story_keys.csv) | `key_name`, `is_required` | 10 keys; `url` and `children` are optional |
| [expected_comment_keys.csv](seeds/expected_comment_keys.csv) | `key_name`, `is_required` | 13 keys; the file also has trailing empty columns |

These two seeds are tagged `schema_drift` and have their column types set (`key_name` as `varchar(50)`, `is_required` as `bool`) in `dbt_project.yml`. Test queries compare against `lower(key_name)`, so the case used in the seed CSV does not matter.

### Tests

| Test | Looks at | Fires when | Severity |
|---|---|---|---|
| `missing_story_cols` | story `hits[*]` keys | a **required** key from `expected_story_keys` is absent from the payload | error (default). Tag: `schema_drift` |
| `unexpected_story_cols` | story `hits[*]` keys | a key in the payload is **not** in `expected_story_keys` | `warn`. Tag: `schema_drift` |
| `missing_comment_cols` | top-level comment item keys | a **required** key from `expected_comment_keys` is absent | error (default). Tag: `schema_drift` |
| `unexpected_comment_cols` | top-level comment item keys | a key in the payload is **not** in `expected_comment_keys` | `warn`. Tag: `schema drift` (with a space; see below) |

So a missing required field fails the run, and a new unrecognised field only warns.

Both comment checks inspect only the keys of the top-level items. They do not inspect nested `children`.

### Running them

```bash
# seeds first, so the expected-key tables exist
dbt seed
dbt test --select tag:schema_drift --vars '{start_date: "YYYY-MM-DD", end_date: "YYYY-MM-DD"}'
```

## Design decisions

These are read from the code. The reasons are inferred, except where the code has a comment.

- **Raw JSON stays in bronze, parsing happens in silver.** The models extract and cast fields from `raw_payload` with DuckDB JSON functions.
- **Incremental, day-grain `delete+insert`.** Each silver model uses `dt` as its `unique_key`, so rerunning a date range replaces those days and does not duplicate them. The date window comes from `start_date` and `end_date`.
- **One date column name (`dt`) across silver and gold**, so the marts can filter and join on the same column.
- **Story and comment dedup in SQL.** The `qualify` clauses keep one row per `story_id` and per `comment_id`. Commit history says the story dedup was added to handle duplicate `story_id`s.
- **Recursive CTE for comment threads.** Nested `children` are flattened into rows, with `depth` recording the nesting level. Commit history says SQL was rewritten to fix memory issues in the container.
- **Gold marts are full tables, windowed from the latest data.** Windows are measured from `max(dt)` in silver, not `current_date`, so a stale pipeline does not produce empty marts.
- **Front-page counts and rates are not reported in the daily or domain marts.** The `front_page` tag reflects a story's state when it was last pulled. If recent days are pulled again to settle points and comments, only the most recently pulled day shows a high front-page count, so the number is not comparable across days. The comment in `mart_daily_summary.sql` records this reasoning.
- **Commenters are counted separately from story metrics.** Joining stories to comments multiplies story rows, so unique commenters are computed in their own CTE and joined back on the day or domain.
- **Topic matching is driven by data.** Keywords and their match type live in a seed, so adding a topic is a CSV edit.
- **Drift detection through seeds, not hard-coded SQL.** The expected key lists are data, so adding or relaxing a key is a CSV edit.
- **Required vs optional keys.** `is_required` separates keys whose absence is an error from keys whose absence is tolerated.
- **Two-sided drift check.** Missing required keys fail, and unexpected keys only warn, so new upstream fields don't block a run.
- **Graduated null check on `points`.** A few nulls warn, and more than 100 error.
- **`static_analysis: baseline`** is set for models, with a comment in the config saying it is a relaxed alternative to `strict`.
- **dbt version is pinned for the container**, per commit history. The pin itself is not in this folder. **TODO:** document where it is set.

## Known issues and TODOs

Things in the code that look unintended or incomplete. They are listed as found and have not been fixed.

- **Hard-coded schema in a test.** `tests/missing_story_cols.sql` reads `hn_proj_silver.expected_story_keys` and does not use `ref('expected_story_keys')`. It depends on that schema name existing, unlike the other three tests.
- **Tag typo.** `tests/unexpected_comment_cols.sql` uses the tag `"schema drift"` (space), so `--select tag:schema_drift` will not pick it up.
- **Missing-key tests are not per day.** The `missing_*` tests left join the expected keys to the keys seen across the whole date window. The date column therefore comes back null for a missing key, and a key present on any one day counts as present.
- **Front-page flag in `mart_top_stories`.** The score still includes `front_page` (5% weight). Because the flag is a snapshot from the last pull, it favours stories from the most recently pulled day.
- **Topic matching is case-insensitive.** Short keywords such as `Go` can match ordinary words in titles ("go to market"). A per-keyword case setting would fix this.
- **Window edges differ by mart.** `mart_daily_summary`, `mart_domain_stats` and `mart_topic_trends` use `>=` so they include one more day than their name suggests (91, 91 and 8 dates). `mart_story_posting_stats` and `mart_top_stories` use `>` and include exactly 30 and 14 dates.
- **Windows only fill as history builds up.** The 90-, 30- and 14-day marts cover whatever is loaded, which at first is only a few days.
- **`mart_domain_stats.story_domain`** is an empty string for URLs that are not `http(s)://host`. A warning-level test reports it.
- **TODO:** source freshness, silver relationship tests, mart-to-mart reconciliation tests, orchestration docs, profile setup docs.
