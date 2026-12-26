# Toolforge Playbook

This playbook matches the current runtime manifest in `wd_notability/data/runtime_units.json` and the Toolforge build service / jobs framework.

## 1. Build the image

The web service and workers share one image named `wd-notability-candidate`.
Use that name for every build. Omitting `--image-name` publishes to a different
image, so restarting the service will keep serving the old code.

```bash
become wd-notability
toolforge build start --image-name wd-notability-candidate https://github.com/bovlb/wd-notability-public
```

Notes:

- The repo needs a `Procfile` at the root.
- This project already has `Procfile` set to run `/workspace/scripts/toolforge-entrypoint.sh`, which exports `LD_LIBRARY_PATH` and then launches the app with the buildpack venv Python binary.
- Toolforge's build service should install the Python dependencies from the checked-in `uv.lock`.
- If you want to test the image locally first, follow the current Toolforge build-service docs for a local image build workflow.
- The built Toolforge image is the Python environment on Toolforge, so there is no separate virtualenv activation step in the deploy commands.
- The buildpack image exposes the runtime environment under `/layers/heroku_python/venv/bin/python3`; the wrapper at `/workspace/scripts/toolforge-entrypoint.sh` sets `LD_LIBRARY_PATH=/layers/heroku_python/python/lib` so the shared library loader can find `libpython3.13.so.1.0`.
- Local `uv` usage stays local; Toolforge uses the image you built from the repo.

## 2. Set env vars

Use a local `.env` file as the source of truth for configuration, then push the
deploy-time values into Toolforge envvars.

If you want to load a `.env` file into your shell explicitly:

```bash
set -a
source .env
set +a
```

Required env vars:

- `REPLICADB_USER`, `REPLICADB_PASSWORD`, `REPLICADB_HOST`, `REPLICADB_PORT`,
  `REPLICADB_DATABASE`
- `TOOLSDB_HOST`, `TOOLSDB_PORT`, `TOOLSDB_DATABASE`, `TOOLSDB_USER`,
  `TOOLSDB_PASSWORD`
- `REDIS_HOST`, `REDIS_PORT`, `REDIS_DB`, `WD_NOTABILITY_REDIS_PREFIX`

Use Toolforge's shared Redis service at
`redis.svc.tools.eqiad1.wikimedia.cloud:6379`. Generate the application prefix
once, then install the same value for the webservice and every worker:

```bash
scripts/generate-redis-key-prefix.sh
toolforge envvars create WD_NOTABILITY_REDIS_PREFIX
```

Enter the generated value at the prompt. The prefix is a collision-avoidance
namespace on the shared service, not a safe place to store secret data. Apply
it to every Redis key and Pub/Sub channel.

Create the ToolsDB database once if it does not already exist:

```bash
sql tools
CREATE DATABASE s57749__wd_notability;
```

After that, create or update the Toolforge envvars for the same values and
restart the webservice/jobs so they pick up the changes.

## 3. Run the webserver

For an existing deployment, run `toolforge webservice restart` after the build
succeeds. For an initial start or job deployment, set the shared image in the
deployment shell after loading any environment overrides. The `main.py` deploy
and redeploy commands read this variable too.

```bash
export WD_NOTABILITY_TOOLFORGE_IMAGE=tools-harbor.wmcloud.org/tool-wd-notability/wd-notability-candidate:latest
toolforge webservice --buildservice-image "$WD_NOTABILITY_TOOLFORGE_IMAGE" --mount=none buildservice start
```

Useful follow-up commands:

```bash
toolforge webservice buildservice logs -f
toolforge webservice restart
```

Notes:

- Toolforge supplies the web `PORT` for the container, so the Toolforge command does not hardcode a port here.
- Toolforge jobs use the MariaDB-backed cache stores, so no local cache database files are created on Toolforge.
- Any cache-root paths in this repository are for local/dev runs only.
- We use `--mount=none` so the runtime depends on env vars instead of home-directory state.

## 4. Deploy jobs

`main.py` maps the runtime manifest to Toolforge jobs. The default `toolforge`
group excludes explicit schema migrations and historical backfills.

### Schema migrations

Schema changes are never run by web or worker startup. Apply the main-cache
migrations explicitly before deploying the new code:

```bash
python3 main.py redeploy --name migrate-main-cache --mount none
```

Run production migrations as Toolforge jobs. Local development and tests must
use a dedicated local MariaDB database and must never connect to the Toolforge
user database, including through an SSH tunnel. Remote replica access remains
read-only.

The initial migration creates `creation_metadata`, `recent_modification`,
`actors`, their indexes, migration bookkeeping, and `lookup_state` when it is
absent. The next migration allows `NULL` in `inlinks_cache.inlinks_count`, which
the new worker uses when a count is unavailable.

### Upgrading from the legacy recent-changes cache

For a deployment that still writes to `recent_changes_cache`, stop the
webservice, workers, and scheduled cache builders for the maintenance window. Save the
production image digest and the value of `recent_changes_worker_cursor` in
`lookup_state` for rollback. Check that the saved position is inside the
replica's recent-changes history.

Run the main-cache migrations above, then deploy the one-shot copy job:

```bash
python3 main.py redeploy --name copy-legacy-revision-markers --mount none
```

Wait for the job to finish successfully before starting the new recent-changes
worker. Each batch copies the non-null revision markers and saves its progress
in one transaction. A retry resumes from the last committed batch and preserves
any higher revision ID already present in `recent_modification`. If you restart
the old worker after a copy attempt, pass `--restart` to
`main.py copy-legacy-revision-markers` in the next Toolforge copy job to rescan
the source from the beginning.

Apply `migrate-lookup-cache` during the maintenance window and run
`build-osm-cache` once to populate `osm_usage_v2` before reopening. Start the new
recent-changes worker from the saved cursor and confirm it catches up. If
rolling back after the new worker has advanced the shared cursor, stop it and
restore the saved cursor before restarting the old worker.

### Bootstrap jobs

Use this when you want the initial cache-building pass as one-shot runs:

```bash
python3 main.py deploy --group bootstrap --once --mount none
```

### Continuous jobs

Use this for long-running workers:

```bash
python3 main.py deploy --group continuous --mount none
```

### Historical creation backfills

Revision and archive history scans are finite one-shot jobs. Deploy them only
by explicit name, preferably one at a time:

```bash
python3 main.py redeploy --name revision-creation --mount none
python3 main.py redeploy --name archive-creation --mount none
```

They resume from their database cursors and exit successfully when the source
scan is exhausted. They are not members of the `continuous` or default
`toolforge` deployment groups.

On first startup, either historical creation job atomically records the
replica's current recent-changes timestamp and row ID as the durable handoff
boundary. The continuous recent-changes worker starts there and subsequently
resumes its saved cursor without applying an age-based rewind-window clamp.

### Scheduled jobs

Use this for recurring cache builders:

```bash
python3 main.py deploy --group scheduled --mount none
```

### Full deploy

If you want to deploy the whole Toolforge footprint in one shot:

```bash
python3 main.py deploy --mount none
```

## 5. Stop jobs

When you need to remove jobs from Toolforge:

```bash
python3 main.py stop --group continuous
python3 main.py stop --group scheduled
python3 main.py stop --group bootstrap
```

## 6. Unit mapping

- `webserver` is the Toolforge web process.
- `continuous` contains the always-on workers.
- `scheduled` contains the recurring cache builders.
- `bootstrap` is the same cache-builder set, used for the initial pass.
- `schema-migration` contains explicit one-shot schema migration work.
- `historical-backfill` contains finite revision/archive repair jobs.

## 7. Recommended workflow

1. Build the image.
2. Load `.env` into your shell.
3. Apply required schema migrations explicitly.
4. Start or restart the webservice.
5. Deploy `bootstrap` jobs once with `--once --mount none`.
6. Deploy scheduled jobs for the ongoing cadence.
7. Deploy continuous workers for the background loops.
8. Deploy historical backfills separately when required.
