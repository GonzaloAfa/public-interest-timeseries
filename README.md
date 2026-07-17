# Public Interest Time Series Collector

Small utility that collects normalized public **search-interest time series** for a
configurable list of public figures and stores them in a Postgres database, for
academic research on media-attention dynamics.

Each scheduled run processes a few items and exits, so coverage accumulates over
time while staying within source rate limits.

## Configuration

All configuration is via environment variables (nothing sensitive is committed):

| Variable | Purpose |
|---|---|
| `NEON_URL` | Postgres connection string (set as a repository secret) |
| `GEO` | region for interest (`GLOBAL` = worldwide) |
| `BATCHES_PER_RUN` | items processed per run (in groups of 5) |
| `SLEEP_SECONDS` | delay between groups |
| `WINDOW_START` / `WINDOW_END` | analysis window (defaults to last ~90 days) |
| `HTTPS_PROXY` | optional outbound proxy |

The list of entities lives in the database (`entities` table), not in this
repository. Apply `schema.sql` once and seed the table separately.

## Run

```bash
pip install -r requirements.txt
NEON_URL="postgres://..." python collect.py
```

Scheduled execution is defined in `.github/workflows/collect.yml`.
