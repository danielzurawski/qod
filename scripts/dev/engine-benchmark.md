# The distributed engine's benchmark on cloud machines (TPC-H SF1000)

How to run `scripts/dev/engine-benchmark.sh remote` against a fleet of eight node VMs serving an
existing TPC-H SF1000 DuckLake catalog. It holds no result: measured numbers go in the pull request
that reports a run. Every value in angle brackets is yours to fill in; none belongs in the
repository.

What a run gives, per query of TPC-H: the time distributed and the time on one node of the same
pool, whether the decision split it and why, its stages, tasks and bytes read, the decision's time
(`qod_split_decide_duration_ms`), the streams between nodes with their mean rate
(`qod_engine_stream_bytes_per_sec`) beside what one 4 MiB flow-control window allows over the
measured round trip, how many runs left their plan (`plan_drift`), and each table's data files.
What the planner predicted for each query on eight nodes (seconds on one node, distributed, and
their ratio) is pinned beside its decision in
`src/test/resources/engine/tpch-sf1000/<schema>/outcomes.txt`, on the lines marked `n8`.

## What you need

- The qod-deployment stack `terraform/aws/fleet`, with the changes of "Changes the stack needs"
  below applied.
- The SF1000 DuckLake catalog's `pg_dump` (custom format), at
  `s3://<data bucket>/catalog-dumps/bench_tpch1000.dump`, its tables in two schemas: `by_key`
  (`lineitem` and `orders` sorted by their key) and `by_date` (sorted by their date). The data
  stays where the catalog's `data_path` says; nothing here generates, copies or moves it.
- S3 keys that may only read the catalog's data path (list and get under it), in the stack's
  region, so that the S3 gateway endpoint serves the reads. Read-only keys make sure nothing the
  benchmark starts can change the data.
- A runner: a Linux VM in one of the stack's private subnets, with JDK 25, sbt, Node.js and npm,
  git, a Postgres 16 client, the AWS CLI and a checkout of this branch. The stack opens its
  ports to the whole VPC, so the runner reaches the managers and the nodes; being in their subnets,
  its round trip to a node stands for the round trip between nodes.

## Changes the stack needs

Until qod-deployment carries them, apply these to your checkout of it:

1. **The exchange port.** Nodes exchange data on their node port + 1 (21901 in the stack), and
   `intra_ports` in `aws/modules/fleet-security/main.tf` opens 21900 only: add `"21901"` to it, or
   every connection between nodes is dropped.
2. **Pulls from a private registry.** The VMs have no instance profile and `qod-image-pull` runs a
   bare `docker pull`: give the fleet VMs an instance profile that may pull from your ECR
   repository, and a registry login before the pull (the Amazon ECR credential helper, for one).
3. **An existing bucket.** The stack's own key reaches only the bucket the stack creates, and no
   variable names another one. Nothing to change for the benchmark: the database row carries its
   own read-only keys (step 4), which QoD hands to the nodes.

## Settings

In `terraform.tfvars`, besides what the stack's README asks for:

```hcl
worker_count        = 8
manager_count       = 2
instance_type       = "<an instance type with instance-store NVMe>"
qod_image           = "<registry>/<repository>"
qod_version         = "<X.Y.Z>"
maintenance_enabled = false
network_mode        = "private"
```

Each of the eight VMs runs one node; the two managers share VMs 0 and 1, as the stack places
them. The stack puts node spill on the instance-store NVMe when the type has it. With
`maintenance_enabled = false` the scheduler never runs; never set a maintenance policy on the
benchmark's database either: its orphan cleanup would delete data files the source catalog wrote
after the dump, and its compaction would rewrite the data. The restored catalog's `data_path` is
the source's (step 3), so no write of any kind may go through the benchmark's database: maintenance
off, no maintenance policy on the database and read-only keys on its row (step 4) keep it so.

## 1. Build and push the image

On a machine with Docker, from a checkout of this branch whose commit CI built qod-node for:

```bash
GH_REPO=<this repository> scripts/dev/fetch-qod-node-binaries.sh
docker buildx build --platform linux/<amd64 or arm64, the instance type's> \
  -t <registry>/<repository>:<X.Y.Z> --push .
```

`qod_version` takes an exact `X.Y.Z` only: pick one no release uses.

## 2. Deploy

`terraform apply`, then wait for every VM as the stack's README says. On manager 0,
`sudo docker exec qod-manager qod fleet servers` lists eight servers.

## 3. Restore the catalog

On the runner, copy the dump from the data bucket with a credential that may read it (the
database's read-only keys need not), then restore it into a new database on the stack's RDS, named
`<tenant>_<suffix>`: the tenant name holds letters and digits only and starts with a letter, the
suffix letters, digits and `_`. The RDS host is
`terraform output -raw pg_host`; its user and password are `QOD_PG_USER` and `QOD_PG_PASSWORD` in
`/etc/quack-on-demand.env` on a manager VM. Put them in a `~/.pgpass` of mode 0600 rather than on a
command line.

```bash
aws s3 cp s3://<data bucket>/catalog-dumps/bench_tpch1000.dump <dump file>
export PGHOST=<pg_host> PGPORT=<pg_port> PGUSER=<pg user>
createdb <tenant>_<suffix>
pg_restore --no-owner --no-acl --dbname=<tenant>_<suffix> <dump file>
psql -d <tenant>_<suffix> -Atc \
  "SELECT key, value FROM ducklake_metadata WHERE scope IS NULL AND key IN ('version', 'data_path')"
```

`createdb` fails when the database exists: never restore over one. The query gives the catalog's
DuckLake version and its `data_path`, which is the source catalog's: the restored row reads the
source's data files. A catalog older than the DuckLake that DuckDB 2.0.1
writes is migrated in place when QoD registers it (step 4: `AUTOMATIC_MIGRATION`, one way); that
changes the restored copy only, never the source. A catalog at that version attaches as it is.

## 4. Register the database

As a superuser, on manager 0 (`sudo docker exec -it qod-manager qod login --url
http://127.0.0.1:20900`, user `admin`):

```bash
qod tenant create <tenant> --display-name <tenant>
qod database create --tenant <tenant> --name <suffix> --kind ducklake \
  --data-path <data_path> \
  --object-store s3_access_key_id=<read-only key id> \
  --object-store s3_secret_access_key=<read-only secret> \
  --object-store s3_region=<region> \
  --default-schema by_key
```

`--data-path` must equal the catalog's `data_path` (step 3), or QoD refuses to serve the database
and says why. That path holds the source's data, so the keys on this row are the read-only ones of
the prerequisites, never keys that may write. The keys are on this command line: run it where no
one else reads the process list or the shell history. A superuser's create adopts the restored
database rather than refusing a name already in use.

## 5. The pool and the token

Still as the superuser:

```bash
qod pool create --tenant <tenant> --db <tenant>_<suffix> --pool bench --size 8 --dual 8 --split
qod user create --tenant <tenant> --username <bench admin> --kind admin
```

Eight nodes, as the decisions the benchmark checks were planned for eight: pass 1 refuses a pool
of another size. `pool create` waits for the nodes and can time out on the client while the eight
start: the pool is created all the same, so check `qod pool list` (`pending` 0, eight healthy nodes)
rather than creating it again. Then sign in as that
tenant admin (`qod login --url http://127.0.0.1:20900 --tenant <tenant> --username <bench admin>`)
and mint the token the benchmark uses for REST and Flight SQL: `qod auth pat create --name
engine-benchmark`. It is shown once.

## 6. Pass 1: learning off, decisions against the pins

On both managers, add `QOD_SPLIT_LEARN=false` to `/etc/quack-on-demand.env` and `sudo systemctl
restart quack-on-demand`: decisions then depend on the settings and the tables' sizes only, as
the pins in `src/test/resources/engine/tpch-sf1000/<schema>/outcomes.txt` were planned. Then on the
runner, against manager 0 alone (`/metrics` is per manager):

```bash
export QOD_BENCH_URL=http://<manager 0 private address>:20900
export QOD_BENCH_FLIGHT_VERIFY=false   # the stack's self-signed certificate
export QOD_BENCH_TENANT=<tenant> QOD_BENCH_DATABASE=<tenant>_<suffix> QOD_BENCH_POOL=bench
read -rs QOD_BENCH_TOKEN && export QOD_BENCH_TOKEN
QOD_BENCH_SCHEMA=by_key scripts/dev/engine-benchmark.sh remote
qod database update --tenant <tenant> --name <tenant>_<suffix> --default-schema by_date
QOD_BENCH_SCHEMA=by_date scripts/dev/engine-benchmark.sh remote
```

The `qod database update` runs where the tenant admin is signed in; it restarts no node. Each run
checks that the database's default schema is the one it names and that the pool's split is on,
times every query distributed (one warm-up, then three runs), then turns the pool's split off,
runs every query as many times on one node, and turns split back on whatever happens. A one-node
run is held to `QOD_BENCH_ONE_NODE_BOUND_SEC` (an hour by default) and killed past it; its query is
then "not compared", which is never a pass. A change that leaves one node's work as it was (the
engine's planner, its exchanges) can skip the one-node pass with `QOD_BENCH_ONE_NODE=false`, and
with `QOD_BENCH_ONE_NODE_BASELINE=<an earlier run's CSV>` take each query's one-node time from
that run, at the same scale and schema, for the summary and the CSV's `baseline_one_ms`. Nothing
is compared then, so every query is "not compared" and no answer is checked: time one node again
after a DuckDB or node bump, another instance type or a change to the data. After the 22 TPC-H
queries come the shapes of
`TpchLake.Shapes` (among them GROUP BYs on nearly unique keys), whose answers are compared and
whose decisions are reported, never judged; `QOD_BENCH_STATEMENTS` (comma-separated names) narrows
a run. The run fails when:

- a TPC-H query does not run on the engine: under the product's settings on eight nodes every
  query distributes in both schemas but q14 in `by_date`, the known exception, which must stay on
  one node as `one_node_cheaper` (its month lies in 12 date-sorted files, so one node reads little,
  and a cut by date leaves `part` to exchange whole);
- a compared answer differs from one node's;
- a run fails;
- a decision used a learned rate.

## 7. Pass 2: learning on

Remove the line from both managers' `/etc/quack-on-demand.env` and restart them. Then, per schema
as in pass 1 (set the default schema back to `by_key` first):

```bash
QOD_BENCH_EXPECT=report QOD_BENCH_PASS=learn-on QOD_BENCH_SCHEMA=<schema> \
  scripts/dev/engine-benchmark.sh remote
```

`report` judges no decision: what pass 1 taught can move them. Answers are still compared.

## What to keep

All runs append to one CSV (`QOD_BENCH_OUT`, else `target/engine-benchmark/<date>.csv`), one line
per measured run, with a log per run and `<CSV>-machine.txt` beside it. Keep the logs' summary
lines (per query: times, decision time, streams and their rate against the window's bound; then
`plan_drift` and the decisions' bases) and acceptance lines, the file counts, the instance type
and the stack's variables. Set each query's measured ratio beside the gain its `n8` line predicts.
Numbers go in the pull request, never in this file.

## Teardown

`terraform destroy` removes the VMs and RDS, the restored catalog with it; the data, read with
read-only keys, is untouched. Then revoke those keys and delete the image from the registry.
