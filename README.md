# Smart House Digital Twin — Edge/Cloud Database

A two-tier database for a smart-house digital twin, deployed with Docker on
**two VMs**:

* **Edge layer** (`creation-scripts/edge_schema.sql`, plain Postgres 16) — runs
  close to the sensors. Ingests raw data fast (even when the cloud is down),
  keeps a short rolling window of raw data, and queues everything for upload.
* **Cloud layer** (`creation-scripts/cloud_schema.sql`, Postgres 16 +
  TimescaleDB) — the system of record: long-term, compressed and downsampled
  sensor history plus the house/room/device registry.

Data flows **edge → cloud** in idempotent batches, and **old synced data is
automatically pruned from the edge** — exactly the flow sketched in the
comments of `creation-scripts/edge_schema.sql`.

## Architecture

```
EDGE VM (edge/docker-compose.yml)              CLOUD VM (cloud/docker-compose.yml)
┌──────────────────────────────────┐    HTTP  ┌──────────────────────────────────┐
│ edge-db       postgres:16-alpine  │          │ cloud-db   timescale/timescaledb │
│  ├ devices_cache (from cloud)     │          │  ├ houses/rooms/devices/…        │
│  ├ sensor_readings_buffer (outbox)│          │  ├ sensor_readings (hypertable,  │
│  ├ device_events_buffer (outbox)  │          │  │  compressed + downsampled)    │
│  ├ device_current_state_local     │          │  ├ device_events/current state   │
│  └ sync_log / edge_identity       │          │  └ sync_batches/checkpoints      │
│                                   │          │                                  │
│ simulator (optional demo profile) │          │                                  │
│   └ writes fake sensor readings ► │          │                                  │
│ sync-worker                       │          │                                  │
│   ├ pulls unsynced rows (outbox)  │          │                                  │
│   ├ POST /v1/sync ────────────────┼─────────►│ ingest-api  :8080                │
│   └ marks rows synced on 200 ack  │          │  ├ X-Edge-Id + X-Api-Key auth   │
│                                   │          │  ├ idempotent ON CONFLICT DO    │
│ edge-pruner                       │          │  │  NOTHING ingestion           │
│   └ DELETEs synced rows older     │          │  └ one transaction per batch    │
│      than the retention window    │          │                                  │
└──────────────────────────────────┘          └──────────────────────────────────┘
```

The edge is **disposable**: it can be wiped and rebuilt, because the cloud is
the durable system of record. Local automation keeps working even when the
cloud is unreachable — unsynced rows simply queue up in the outbox tables.

## Repository layout

```
creation-scripts/
  cloud_schema.sql      cloud DDL (hypertables, compression, aggregates, receipts)
  alerts_table.sql      idempotent alerts table migration for existing cloud databases
  cloud_seed.sql        demo house/rooms/sensor types/devices (idempotent)
  edge_schema.sql       edge DDL (outbox buffers, local state, sync log)
  migrations/            numbered SQL migrations for existing cloud databases
cloud/
  docker-compose.yml    cloud VM stack: cloud-db + ingest-api
  .env.example          copy to cloud/.env and edit
  ingest-api/           HTTP ingestion API (Python stdlib + psycopg2)
edge/
  docker-compose.yml    edge VM stack: edge-db + sync-worker + edge-pruner
  .env.example          copy to edge/.env and edit
  sync-worker/          sync worker, pruner, demo simulator (one image)
```

## How the edge → cloud sync works

1. **Ingest at the edge.** Sensors (or the demo `simulator`) append rows to
   `sensor_readings_buffer` / `device_events_buffer` with `synced = false`.
   `device_current_state_local` is maintained for local automation.
2. **Pull.** The `sync-worker` periodically pulls up to `BATCH_SIZE` unsynced
   rows (oldest first), opens a `sync_log` row (`in_progress`) and sends the
   batch as JSON to `POST /v1/sync` with `X-Edge-Id` / `X-Api-Key` headers.
3. **Ingest in the cloud.** `ingest-api` runs, in a single transaction:
   record the batch in `sync_batches`, insert readings/events with
   `ON CONFLICT DO NOTHING` (dedup index on
   `(device_id, event_time, COALESCE(dedup_key,''))`), upsert
   `device_current_state`, upsert `sync_checkpoints`, and update
   `edge_nodes.last_seen_at` / `last_sync_at`.
4. **Ack.** Only after the cloud returns HTTP 200 does the worker mark the
   rows `synced = true` and close the `sync_log` row as `success`.

Delivery is **at-least-once**; the dedup index makes re-delivery idempotent.
If an ack is lost mid-flight, the batch is re-sent and the cloud inserts
nothing new (you will see `readings_inserted: 0` in the logs). If the cloud is
unreachable, the worker backs off (5s → 60s) and unsynced rows keep queueing —
no data is lost.

The worker also pulls **cloud → edge** metadata: every
`CONFIG_REFRESH_SECONDS` it calls `GET /v1/config` and refreshes
`devices_cache` + `edge_identity`, so the edge knows which devices exist.

## Edge retention (removing old data)

The `edge-pruner` runs every `PRUNE_INTERVAL_SECONDS` and deletes rows that
are **both synced and older than the retention window**:

| Table                      | Default retention | Env var                       |
|----------------------------|-------------------|-------------------------------|
| `sensor_readings_buffer`   | 48 h (2880 min)   | `READINGS_RETENTION_MINUTES`  |
| `device_events_buffer`     | 7 d (10080 min)   | `EVENTS_RETENTION_MINUTES`    |
| `sync_log` (finished rows)  | 30 d              | `SYNC_LOG_RETENTION_DAYS`     |

**Unsynced rows are never deleted**, no matter how old — deleting them would
be data loss. Instead the pruner logs a warning when the unsynced backlog
exceeds `BACKLOG_ALERT_THRESHOLD` (a sign the edge has been offline).

## Deploy on two VMs

Both VMs need Docker Engine with the compose plugin. On Ubuntu:

```bash
curl -fsSL https://get.docker.com | sh     # installs engine + compose plugin
sudo usermod -aG docker $USER              # log out/in afterwards
```

Copy this repository to both VMs (`git clone …`, or `scp -r` it over).

Generate the two shared secrets **once**, you will need them on both VMs:

```bash
uuidgen                  # -> EDGE_NODE_ID   (PowerShell: [guid]::NewGuid())
openssl rand -hex 32     # -> EDGE_API_KEY
```

### 1. Cloud VM

```bash
cd database/cloud
cp .env.example .env
nano .env                # set POSTGRES_PASSWORD, EDGE_NODE_ID, EDGE_API_KEY
docker compose up -d --build
```

Open the API port in the VM firewall (Azure NSG, `ufw`, …): **TCP 8080** from
the edge VM's address. Port 5432 does NOT need to be reachable by the edge.

Verify:

```bash
docker compose ps                     # both services healthy / running
curl http://localhost:8080/healthz     # {"status": "ok", ...}
docker compose logs cloud-db | tail    # schema + seed applied on first boot
```

### 2. Edge VM

```bash
cd database/edge
cp .env.example .env
nano .env    # SAME EDGE_NODE_ID + EDGE_API_KEY as the cloud,
             # CLOUD_URL=http://<cloud-vm-ip>:8080
docker compose up -d --build
```

### 3. Watch it work (optional demo data)

```bash
docker compose --profile demo up -d     # also starts the fake-sensor simulator
docker compose logs -f sync-worker
```

Real devices would write into the edge DB (port 5433 on the VM) instead —
the sync pipeline does not care where the rows come from.

## Verifying it works

Edge side:

```bash
docker compose exec edge-db psql -U postgres -d edge -c "
  SELECT count(*) AS total,
         count(*) FILTER (WHERE synced)     AS synced,
         count(*) FILTER (WHERE NOT synced) AS pending
  FROM sensor_readings_buffer;"
docker compose exec edge-db psql -U postgres -d edge -c \
  "SELECT * FROM sync_log ORDER BY started_at DESC LIMIT 5;"
```

Cloud side:

```bash
docker compose exec cloud-db psql -U postgres -d cloud -c \
  "SELECT count(*) FROM sensor_readings;"
docker compose exec cloud-db psql -U postgres -d cloud -c \
  "SELECT * FROM sync_checkpoints;"
docker compose exec cloud-db psql -U postgres -d cloud -c \
  "SELECT * FROM device_current_state LIMIT 5;"
```

To *see* the pruner shrink the edge, temporarily set
`READINGS_RETENTION_MINUTES=1` in `edge/.env`, run
`docker compose up -d edge-pruner`, and after a minute the synced rows older
than one minute are gone from the edge — while remaining in the cloud.

Idempotency check — re-queue already-synced rows and let them upload again:

```bash
docker compose exec edge-db psql -U postgres -d edge -c \
  "UPDATE sensor_readings_buffer SET synced = false;"
# after the next sync: the cloud row count is UNCHANGED and the worker log
# shows "cloud inserted 0 + 0 new"
```

## Try it on one machine first

The edge DB is published on host port **5433** by default so both stacks can
run side by side. Just set in `edge/.env`:

```
CLOUD_URL=http://host.docker.internal:8080
```

then start the cloud stack, start the edge stack, and optionally add
`--profile demo` on the edge side. If something else already listens on port
5432 on your machine (e.g. a local Postgres), set `DB_PORT` to a free port in
`cloud/.env` first.

## Configuration reference

Everything lives in `cloud/.env` and `edge/.env` (see the `.env.example`
files for the full list). The important ones:

| Variable                     | Side  | Default     | Meaning                             |
|------------------------------|-------|-------------|-------------------------------------|
| `EDGE_NODE_ID`               | both  | –           | UUID of the edge node (must match!)  |
| `EDGE_API_KEY`               | both  | –           | shared secret (must match!)         |
| `CLOUD_URL`                  | edge  | –           | `http://<cloud-ip>:8080`            |
| `SYNC_INTERVAL_SECONDS`      | edge  | 10          | sync attempt interval when idle     |
| `BATCH_SIZE`                 | edge  | 1000        | max rows per batch                  |
| `CONFIG_REFRESH_SECONDS`     | edge  | 300         | device-registry refresh interval   |
| `READINGS_RETENTION_MINUTES` | edge  | 2880 (48 h) | retention for synced readings      |
| `EVENTS_RETENTION_MINUTES`   | edge  | 10080 (7 d) | retention for synced events         |
| `PRUNE_INTERVAL_SECONDS`     | edge  | 60          | how often the pruner runs           |
| `BACKLOG_ALERT_THRESHOLD`    | edge  | 10000       | warn when unsynced backlog exceeds |
| `API_PORT`                   | cloud | 8080        | published ingest-api port           |
| `HOUSE_NAME`                 | cloud | Demo House  | house the edge node attaches to     |

## Cloud database migrations

Fresh cloud databases create the `users` table from `cloud_schema.sql`.
For an existing cloud database, apply the numbered migrations from the
repository root (use the matching database name and role if you changed the
defaults):

```bash
docker compose -f cloud/docker-compose.yml exec -T cloud-db \
  psql -U postgres -d cloud < creation-scripts/migrations/001_create_users.sql
```

The users table stores a name, role, unique email address (case-insensitive),
and an application-generated `password_hash`; plaintext passwords must never
be stored. The backend hashes passwords on account creation and verifies
hashes during login.

To confirm the table exists after applying the migration (or starting a fresh
database), run:

```bash
docker compose -f cloud/docker-compose.yml exec -T cloud-db \
  psql -U postgres -d cloud -c "\d users"
```

After registering an account through the backend, confirm that only a hash is
stored:

```bash
docker compose -f cloud/docker-compose.yml exec -T cloud-db \
  psql -U postgres -d cloud -c \
  "SELECT email, left(password_hash, 7) AS hash_prefix FROM users WHERE lower(email) = lower('test@example.com');"
```

BCrypt hashes typically start with `$2a$12$`; the password itself should
never appear in this query result.

## Operations cheat-sheet

```bash
docker compose logs -f sync-worker      # edge: follow the sync activity
docker compose logs -f edge-pruner     # edge: follow retention deletions
docker compose restart sync-worker     # restart a single service
docker compose down                    # stop (data volumes are kept)
docker compose down -v                 # stop AND WIPE the database
```

The databases are published for inspection: `<cloud-ip>:5432` (cloud) and
`<edge-ip>:5433` (edge).

## Troubleshooting

* **worker logs `cloud unreachable`** — `CLOUD_URL` is wrong, the API port is
  not open in the cloud VM firewall, or the cloud stack is down. Test from the
  edge VM: `curl http://<cloud-ip>:8080/healthz`.
* **worker logs `POST /v1/sync -> 401`** — `EDGE_NODE_ID` / `EDGE_API_KEY` in
  `edge/.env` don't match `cloud/.env`.
* **worker logs `-> 422 unknown device_id`** — the edge produced a reading for
  a device that doesn't exist in the cloud registry. Add the device in the
  cloud (`devices` table) or fix the producer.
* **simulator exits with "devices_cache is still empty"** — the sync worker
  could not reach the cloud; `GET /v1/config` fills the cache.
* **schema changes don't show up** — the init scripts only run on an *empty*
  volume. Run `docker compose down -v` to start fresh (deletes all data!).
  To add alerts to an existing cloud database without deleting its volume,
  run `docker compose exec -T cloud-db sh -c 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB"' < ../creation-scripts/alerts_table.sql`
  from `database/cloud`.
* **VM clock skew** — retention and dedup rely on timestamps; make sure both
  VMs run NTP (`timedatectl` shows the status).

## Design guarantees & notes

* **No data loss on flaky networks**: edge rows are only deleted after the
  cloud has acknowledged them *and* they aged out of the retention window;
  re-uploads are no-ops thanks to the dedup unique indexes.
* **Ordering**: batches are sent oldest-first; the cloud current-state upsert
  guards against out-of-order batches with
  `WHERE EXCLUDED.last_event_time > device_current_state.last_event_time`.
* **Auth**: one API key per edge node, stored hashed (sha256) in
  `edge_nodes.api_key_hash`. `ingest-api` authenticates against that table,
  so additional edge nodes can be added by inserting an `edge_nodes` row and
  deploying another edge stack with those credentials.
* **Security caveats** (fine for a demo — harden for production): plain HTTP,
  superuser DB credentials in `.env`, and port 5432 published. Put a reverse
  proxy with TLS in front of `ingest-api`, restrict 5432 to your own address,
  and use dedicated low-privilege DB roles.
