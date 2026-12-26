# wd_notability

Scaffold for a Wikidata notability evaluation service.

Planned stages:
1. Notebook-based detector experimentation
2. Simple on-demand API server
3. Cached backend workers and queueing
4. Gadget integration

## Quick start

```bash
uv sync
uv run uvicorn server.app:app --reload
```

For a local MariaDB cache store, start the container with:

```bash
scripts/run-local-mariadb.sh
```

Then populate the runtime env vars with:

```bash
TOOLSDB_HOST=localhost TOOLSDB_PORT=3306 eval "$(scripts/export-db-env.sh)"
```

For local Redis development and tests, start a disposable server bound only to
the loopback interface:

```bash
scripts/run-local-redis.sh
```

Set `REDIS_HOST=127.0.0.1` in `.env`. Generate a Redis namespace once and put
the same value in every local process that needs to exchange events:

```bash
scripts/generate-redis-key-prefix.sh
# Copy the output to WD_NOTABILITY_REDIS_PREFIX in .env.
```

Toolforge's hosted Redis is shared by all tools. Production should use
`redis.svc.tools.eqiad1.wikimedia.cloud:6379` and a separately generated
prefix shared by all wd-notability web and worker processes. Every Redis key
and Pub/Sub channel must start with that prefix. It avoids collisions; it must
not be treated as protection for secret data.

Redis Pub/Sub carries only cache-change hints. MariaDB remains authoritative:
each process coalesces changed QIDs, loads their current state once, and fans
that snapshot out to its interested sessions. Pub/Sub delivery is not durable,
so the web and inlinks observers also run slow reconciliation passes.

The web process does not run background workers by default. Run workers in a
separate shell when you want to process the queue:

```bash
python main.py worker --workers 3 --poll-seconds 1
```

## Example API

```bash
curl http://127.0.0.1:8000/api/evaluate/Q4657574
```

## Build Offline Caches

This project now expects a lookup cache database for namespace lookups,
API URLs, and property-instance sets.

Generate namespace cache and API URL list:

```bash
uv run python main.py build-namespace-cache
```

Local/dev output:

- the cache root used by your environment

Generate SPARQL property-instance cache:

```bash
uv run python main.py build-property-cache
```

Local/dev output:

- the cache root used by your environment

Runtime note:

- Namespace and property-instance lookups are loaded from
  the cache root used by your environment.

Toolforge and local MariaDB note:

- `REPLICADB_USER`, `REPLICADB_PASSWORD`, `REPLICADB_HOST`,
  `REPLICADB_PORT`, `REPLICADB_DATABASE`, `TOOLSDB_HOST`, `TOOLSDB_PORT`,
  `TOOLSDB_DATABASE`, `TOOLSDB_USER`, and `TOOLSDB_PASSWORD` are required at
  runtime.
- You can populate those from a local `.env` file or from `replica.my.cnf`
  with `scripts/export-db-env.sh`.
- Toolforge does not create local cache database files.
- See [docs/toolforge-playbook.md](docs/toolforge-playbook.md) for the build,
  webservice, and job-deployment workflow.

If you only want a quick dry run, add `--limit 20` to
`main.py build-namespace-cache`.

Environment template:

- Copy [`.env.example`](/Users/grm/Documents/GitHub/wd-notability/.env.example) to a local `.env` if you want a starter set of variables.
- The package loads `.env` automatically on import if a file exists in the current working directory or project root.
