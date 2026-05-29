# Kinesis + Datadog Database Monitoring (DBM) Demo

Extends [datadog-kinesis-dsm-demo](https://github.com/databased/datadog-kinesis-dsm-demo)
by adding a PostgreSQL consumer that writes Kinesis events to a database, then
demonstrates Datadog Database Monitoring (DBM) -- query performance, explain plan
capture, and live index remediation.

**Prerequisite:** Complete the DSM demo first.
All Kinesis stream setup and Datadog Agent installation are covered there.
This project reuses the running stream and Agent -- no AWS changes required.

## Architecture

```
Producer -> Kinesis Stream -> Consumer -> PostgreSQL (Docker)
               |                              |
          Datadog DSM                   Datadog DBM
       (topology, lag)          (query metrics, explain plans)
                    \                        /
                     APM Traces (zero extra config)
```

The same synthetic e-commerce events flow end-to-end: published to Kinesis,
consumed by the Python consumer, inserted into PostgreSQL. Datadog observes
both the streaming layer (DSM) and the database layer (DBM) simultaneously.

## What This Shows in Datadog

**Database Monitoring (Database Monitoring -> Query Metrics):**
- INSERT workload from the consumer: rows/second, latency, query fingerprint
- Bad actor query: an unindexed `SELECT` forced to do a full table scan (`Seq Scan`)
- Explain plan capture: view the `Seq Scan` node showing rows removed by filter
- Live remediation: `CREATE INDEX` applied without restarting anything
- After index: latency drops on the timeseries graph, explain plan changes to `Index Scan`
- Three-tier visibility: the same bad query visible in DBM + Container CPU + Host CPU

**Data Streams Monitoring (APM -> Data Streams):**
- Full pipeline topology still visible: producer -> stream -> consumer
- Consumer lag remains monitorable after adding the database layer

**APM Traces (APM -> Services -- zero additional setup):**
- Flame graph for each consumer iteration: time in Kinesis poll vs. database write
- Click from a `postgres.query` span directly to the DBM query record
- No instrumentation code added -- `ddtrace-run` patches psycopg2 and botocore

## Prerequisites: Complete the DSM Demo First

**[datadog-kinesis-dsm-demo](https://github.com/databased/datadog-kinesis-dsm-demo)
must be completed before starting this project.**

This project requires:
- A running Kinesis stream (`KINESIS_STREAM_NAME` and `KINESIS_STREAM_ARN` from
  the DSM demo)
- Datadog Agent installed and running as a system service
- AWS credentials configured (`~/.aws/credentials`)

All setup for those is in the DSM demo README. Return here once the DSM topology
map shows `producer -> stream -> consumer` in Datadog.

Additional prerequisites specific to this project:
- Docker Engine (not Docker Desktop) with Compose plugin installed
- Python 3.11+

## Cost and Time to First Signal

**AWS:** The Kinesis stream from the DSM demo is already running. No additional
AWS cost. Kinesis remains in the
[AWS Free Tier](https://aws.amazon.com/kinesis/data-streams/pricing/)
(first 1 million `PutRecord` calls/month free).

**Datadog:** Uses the same Datadog trial from the DSM demo (14-day free trial,
no credit card required).

**Time to first DBM query metric: approximately 5 minutes** after deploying the
Agent PostgreSQL config -- the stream and Agent are already running.

## Quick Start

```bash
# Start from the project root

# 1. Start PostgreSQL
make up

# 2. Python environment
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt

# 3. Environment variables
cp .env.example .env
# Edit .env -- three values MUST be copied from the DSM demo .env:
#   DD_API_KEY          -- your Datadog API key
#   KINESIS_STREAM_NAME -- stream name (e.g. datadog-dsm-demo)
#   KINESIS_STREAM_ARN  -- full ARN including your AWS account ID
#                          e.g. arn:aws:kinesis:us-east-1:123456789012:stream/datadog-dsm-demo
#                          ACCOUNT_ID in .env.example is a placeholder -- replace with real ID
# All three are identical to the values in the DSM demo .env

# 4. Datadog Agent -- PostgreSQL integration
make deploy-agent
```

`make deploy-agent` copies `datadog/postgres.d/conf.yaml` to the Agent config
directory as `datadog-postgres-dbm-demo.yaml` and restarts the Agent. It does
not overwrite any existing Agent configs.

Verify DBM is receiving data:

```bash
sudo datadog-agent status | grep -A 20 postgres
```

Look for `postgres` with status `[OK]` and a non-zero `Metrics count`.

## Run producer, consumer and seed-events in separate terminals

```bash
# Terminal 1 -- activate venv, then publish events to Kinesis
source .venv/bin/activate
make run-producer
```

```bash
# Terminal 2 -- activate venv, then consume from Kinesis and write to PostgreSQL
source .venv/bin/activate
make run-consumer_dbm
```

```bash
# Terminal 3 -- activate venv, then seed historical rows
source .venv/bin/activate
make seed-events   # seed 500 historical rows first for a higher-impact demo
```

> The Makefile targets set `DD_DATA_STREAMS_ENABLED=true`, `DD_TRACE_AGENT_URL=http://localhost:8126`,
> and `DD_SERVICE` in the shell environment before launching `ddtrace-run`. These variables must be
> present at interpreter startup and cannot be read from `.env` alone when using `ddtrace-run`.

## Demo: Bad Actor + Explain Plan + Live Fix

This is the centerpiece of the DBM demo.

### Step 1: Open Datadog tabs before starting the bad actor

Open three tabs before running `make bad-actor`. The CPU spike is most visible
in the first 60-90 seconds.

| Tab | Navigate to |
|---|---|
| 1 | Database Monitoring -> Query Metrics |
| 2 | Infrastructure -> Containers (filter: `dsm-demo-postgres`) |
| 3 | Infrastructure -> Host List -> your host |

### Step 2: Start the bad actor

```bash
source .venv/bin/activate
make bad-actor
```

Expected output:
```
Bad Actor starting -- fires heavy unindexed queries against events table
[1] Running bad actor query... (N rows)
[2] Running bad actor query... (N rows)
```

Leave running.

### Step 3: Find it in DBM

After 2-3 minutes:

1. Database Monitoring -> Query Metrics
2. Sort the **query table** (below the charts) by **Total Time** column header
3. Locate: `SELECT event_type, COUNT(*), SUM(amount)... FROM events WHERE consumed_at >= now() - interval...`
4. Click the query -> **View Explain Plan**

Expected explain plan:
```
Seq Scan on events
  Filter: (consumed_at >= (now() - '24:00:00'::interval))
  Rows Removed by Filter: ...
```

`Seq Scan` means PostgreSQL is reading every row in the table. As the events
table grows (roughly 1 row/second from the consumer), this query gets slower.

### Step 4: Apply the fix (no restart required)

Connect to the database and create the index:

```bash
make psql
```

In the psql shell:
```sql
CREATE INDEX idx_events_consumed_at ON events(consumed_at);
\q
```

### Step 5: Observe the improvement in Datadog

Return to Database Monitoring -> Query Metrics:

- The average latency drops on the timeseries graph
- Click **View Explain Plan** again: `Seq Scan` changes to `Index Scan`
- Infrastructure -> Containers: container CPU drops back to baseline
- Infrastructure -> Host: host CPU follows

The index was created while the bad actor, consumer, and producer were all
running. Nothing was restarted. Datadog confirmed the improvement in real time.

## Demo: APM Traces (Zero Additional Setup)

Navigate to **APM -> Services** -> `kinesis-dsm-consumer` -> **Traces**.

Open any trace. The flame graph shows time distribution across the consumer loop:

```
[consume]  ~260ms total
  [poll_kinesis_shard]  ~30ms
  [write_to_db]  ~180ms
```

Click the `write_to_db` span -- it links directly to the DBM query record for
that INSERT. The same database write is visible both as an APM span and as a
DBM query metric with its own explain plan.

Two observability products. One instrumented Python app. No extra code.

## Verification

```bash
# Events are inserting
make psql
# In psql:
SELECT COUNT(*) FROM events;

# pg_stat_statements is active
SELECT * FROM pg_extension WHERE extname = 'pg_stat_statements';

# Datadog sees PostgreSQL
sudo datadog-agent status | grep -A 20 postgres
```

## Make Targets

| Target | Action |
|---|---|
| `make up` | Start PostgreSQL container |
| `make down` | Stop container (preserves data volume) |
| `make reset` | Stop, remove volume, restart fresh |
| `make logs` | Tail PostgreSQL container logs |
| `make psql` | Open psql shell in the running container |
| `make run-producer` | Start Kinesis producer with DSM env vars and ddtrace-run |
| `make run-consumer_dbm` | Start PostgreSQL bridge consumer with DSM env vars and ddtrace-run |
| `make bad-actor` | Run looping bad-actor queries for DBM demo |
| `make seed-events` | Seed 500 historical rows for a higher-impact bad actor demo |
| `make deploy-agent` | Deploy Datadog Agent config and restart Agent |

## Related Project

This project is the second in a two-part series:

1. **[datadog-kinesis-dsm-demo](https://github.com/databased/datadog-kinesis-dsm-demo)** --
   Kinesis stream + Data Streams Monitoring. Start here.
2. **datadog-postgres-dbm-demo** (this project) -- PostgreSQL Database Monitoring
   on top of the same Kinesis stream.
