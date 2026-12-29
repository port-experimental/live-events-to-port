> [!WARNING]
> **Example code only.** This repository is not a Port product and is not supported by
> Port for production use. Review, test and adapt it before relying on it. Use at your
> own risk.

# live-events-to-port

Streams GitHub changes into [Port](https://www.port.io) through Confluent Cloud Kafka,
with **outbound connections only**. It is for organizations that can't accept Port's
inbound webhooks but want fresher data than a 15-minute incremental sync.

- A **poller** reads GitHub's REST API with conditional requests and writes Avro
  records to Kafka, keyed by the Port entity identifier.
- A **sink** consumes those topics and upserts entities through Port's REST API.
- Schema Registry holds the contracts. Terraform creates the topics, service accounts
  and least-privilege ACLs.

Why polling instead of the Events API or Confluent's GitHub connector:
[ADR 0001](docs/adr/0001-event-source.md).

## Architecture

```mermaid
flowchart LR
  subgraph net["Your network (outbound only)"]
    P["poller<br/>GitHub App token<br/>ETag + updated_at cursor"]
    S["sink<br/>token bucket, retries"]
  end
  GH["GitHub REST API"]
  subgraph cc["Confluent Cloud"]
    T["github.repository.v1<br/>github.pull_request.v1<br/>github.workflow_run.v1"]
    D["github.dlq.v1"]
    SR["Schema Registry (Avro)"]
  end
  PORT["Port API<br/>api.port.io / api.us.port.io"]
  P -- "GET, If-None-Match" --> GH
  P -- "produce (key = entity id)" --> T
  P -. "schema lookup" .-> SR
  S -- "consume, commit after upsert" --> T
  S -. "schema by id" .-> SR
  S -- "POST /v1/blueprints/{bp}/entities?upsert=true&merge=true" --> PORT
  S -- "poison / rejected entity" --> D
```

Every arrow starts inside your network. Nothing calls in.

| Path | What |
| --- | --- |
| `src/live_events_to_port/poller.py` | GitHub poller, checkpoints, Kafka producer |
| `src/live_events_to_port/sink.py` | Consumer, retries, DLQ, offset commits |
| `src/live_events_to_port/port.py` | Port client: cached token, upsert, error classification |
| `src/live_events_to_port/mapping.py` | GitHub JSON → Avro record → Port entity |
| `src/live_events_to_port/schemas/` | Avro schemas (also registered by Terraform) |
| `port/` | Blueprints and a script to create them |
| `terraform/confluent/` | Environment, cluster, topics, service accounts, ACLs, schemas |
| `stubs/`, `fixtures/` | Mock GitHub and mock Port for local runs |

## Quickstart (local, no credentials)

Needs Docker with Compose v2.

```sh
make e2e        # build, start everything, assert entities reached the mock Port, tear down
# or keep it running:
make up
curl -s localhost:8080/v1/blueprints/githubPullRequest/entities | python3 -m json.tool
make down
```

Compose starts Kafka (KRaft, single node), Schema Registry, a mock GitHub that serves
`fixtures/github` with ETags, a mock Port that answers every 5th upsert with `429`,
then the poller and the sink.

Unit and wire-level tests (no Docker):

```sh
python3.11 -m venv .venv && . .venv/bin/activate
pip install -e '.[dev]'
make lint test
```

## Deploy with Confluent Cloud

1. **Confluent** (needs a Cloud API key):

   ```sh
   cd terraform/confluent
   cp terraform.tfvars.example terraform.tfvars
   export TF_VAR_confluent_cloud_api_key=... TF_VAR_confluent_cloud_api_secret=...
   terraform init && terraform apply
   terraform output -raw sink_kafka_api_secret   # etc.
   ```

   This creates an environment with Stream Governance, a Basic or Standard cluster, the
   three source topics (compacted by default) plus `github.dlq.v1`, and three service
   accounts:

   | Account | Can do |
   | --- | --- |
   | manager | Terraform only: topics, ACLs, schema registration |
   | poller | WRITE, DESCRIBE on the source topics; read schemas |
   | sink | READ, DESCRIBE on the source topics; WRITE on the DLQ; READ on its group prefix; read schemas |

   Schemas are registered by Terraform with `BACKWARD` compatibility. The apps run with
   `AVRO_AUTO_REGISTER=false`, so a schema change goes through review.

2. **Port**: create the blueprints (once).

   ```sh
   PORT_CLIENT_ID=... PORT_CLIENT_SECRET=... python port/apply_blueprints.py
   ```

   The default identifiers (`githubRepository`, ...) collide with Port's GitHub
   integration, which uses different entity identifiers (for example, repo `name`
   rather than `owner/name`), so sharing them would create duplicate entities. Set
   `PORT_BLUEPRINT_REPOSITORY`, `PORT_BLUEPRINT_PULL_REQUEST` and
   `PORT_BLUEPRINT_WORKFLOW_RUN` for both `apply_blueprints.py` and the sink if you
   already run Port's GitHub integration.

3. **GitHub App**: create an org-owned App with read-only Metadata, Pull requests and
   Actions permissions, no webhook, and install it on the org.

4. **Run** the image (`docker build -t live-events-to-port .`) twice:
   `live_events_to_port.poller` (exactly one replica, persistent volume at `/data`) and
   `live_events_to_port.sink` (one or more replicas, up to the partition count).

### Configuration

All config is environment variables. See [`.env.example`](.env.example).

| Variable | Used by | Default | Notes |
| --- | --- | --- | --- |
| `KAFKA_BOOTSTRAP_SERVERS` | both | required | `terraform output kafka_bootstrap_servers` |
| `KAFKA_API_KEY` / `_SECRET` | both | empty | Set → SASL_SSL/PLAIN |
| `SCHEMA_REGISTRY_URL` | both | required | |
| `SCHEMA_REGISTRY_API_KEY` / `_SECRET` | both | empty | |
| `GITHUB_ORG` | poller | required | |
| `GITHUB_REPOS` | poller | all non-archived | Comma-separated `owner/name` |
| `GITHUB_APP_ID`, `GITHUB_APP_INSTALLATION_ID`, `GITHUB_APP_PRIVATE_KEY[_FILE]` | poller | | Preferred auth |
| `GITHUB_TOKEN` | poller | | Used only if no App is set |
| `GITHUB_API_URL` | poller | `https://api.github.com` | GHES: `https://host/api/v3` |
| `POLL_INTERVAL_SECONDS` | poller | 60 | `X-Poll-Interval` wins if larger |
| `BACKFILL_DAYS` | poller | 7 | First run only. PRs and workflow runs; repositories are always sent in full |
| `CHECKPOINT_FILE` | poller | `/data/checkpoints.json` | |
| `AVRO_AUTO_REGISTER` | poller | false | |
| `KAFKA_GROUP_ID` | sink | `live-events-to-port-sink` | Must match the Terraform ACL prefix |
| `PORT_BASE_URL` | sink | `https://api.port.io` | US: `https://api.us.port.io` |
| `PORT_CLIENT_ID` / `_SECRET` | sink | required | |
| `PORT_RATE_LIMIT_RPS` / `_BURST` | sink | 25 / 50 | Per sink replica |
| `RETRY_MAX_ATTEMPTS` / `_BASE_SECONDS` / `_MAX_SECONDS` | sink | 6 / 0.5 / 30 | |
| `PORT_BLUEPRINT_REPOSITORY` / `_PULL_REQUEST` / `_WORKFLOW_RUN` | sink | `github…` | |

## How delivery works

- **Keys**: the Kafka key is the Port identifier (`owner/repo`,
  `owner/repo/pull/42`, `owner/repo/actions/runs/123`, lowercased). All changes to
  one entity land in one partition, in order.
- **At least once**: the sink commits an offset only after Port accepted the upsert or
  the message was written to the DLQ. Upserts use `upsert=true&merge=true` with
  deterministic identifiers, so re-delivery is harmless.
- **Retries**: network errors, `408`, `429` and `5xx` are retried with exponential
  backoff and full jitter, waiting at least `Retry-After` (or `x-ratelimit-reset` on
  `429`), capped at 60 s. A `401` drops the cached token and retries. When attempts run
  out, the sink seeks back to the same offset and tries again. Port being down delays
  data. It doesn't lose it.
- **DLQ**: undecodable messages, records that don't map to a valid entity, and other
  `4xx` responses (such as `400` or `422`) go to `github.dlq.v1` with the original key and value and headers
  `x-error-type`, `x-error-message`, `x-source-topic`, `x-source-partition`,
  `x-source-offset`, `x-http-status`. If the DLQ write fails, the sink crashes rather
  than commit.
- **Fatal config errors**: if Port rejects the client credentials, or answers an upsert
  with `403` or `404` (missing permission or blueprint), the sink exits without committing
  instead of sending every message to the DLQ.
- **Token**: Port tokens come from `POST /v1/auth/access_token` and are cached until 5
  minutes before `expiresIn` runs out.
- **Shutdown**: `SIGTERM` stops polling. In-flight retries stop without committing,
  so the message is redelivered.

## Replay

Source topics are compacted by default: Kafka keeps the latest record per entity
indefinitely. To rebuild Port from Kafka, stop the sink and reset its group:

```sh
kafka-consumer-groups --bootstrap-server $BOOTSTRAP --command-config client.properties \
  --group live-events-to-port-sink --reset-offsets --to-earliest --all-topics --execute
```

Use `--to-datetime 2026-12-01T00:00:00.000` to replay from a point in time. With
`source_cleanup_policy = "delete"`, replay reaches back as far as `retention_ms`.

To re-read GitHub instead, stop the poller and delete its entry (or the whole file) in
`CHECKPOINT_FILE`. It re-sends every repository, and PRs and
workflow runs from the last `BACKFILL_DAYS`.

## Operations

- **DLQ**: alert on any new message. Inspect headers, fix the blueprint or mapping,
  then re-produce the original value to its `x-source-topic`. The value is untouched
  Avro, so a plain consume-and-produce works.
- **Port rate limits**: Port documents 10,000 single-entity upserts per 5 minutes
  (burst 200) per organization ([rate limits][port-rl]), about 33/s. The default 25/s
  per replica leaves headroom for one replica. Divide by the replica count if you run
  more, and remember other integrations share the org budget.
- **GitHub rate limits**: see the budget math in the ADR. Watch for `rate limit hit`
  warnings in poller logs.
- **Lag**: consumer lag on `live-events-to-port-sink` is the main health signal. It is
  visible in the Confluent Cloud UI and through the Metrics API.
- **Logs**: both services log to stdout. Data freshness is the poll interval plus sink
  lag.

## Limitations

- Freshness is about one poll interval (60 s by default), not webhook speed. See the
  ADR for why the Events API wasn't used (GitHub documents 30 s to 6 h latency).
- Deletes aren't propagated. Tombstones are skipped.
- Only the latest 100 workflow runs per repo are checked for updates.
- One poller replica per org. The checkpoint is a file on a persistent volume.
- Only three resources are mapped. Adding one takes a schema, two mapping functions, an
  endpoint and a topic.
- Not load tested. The defaults are starting points.

## License

Apache-2.0. See [LICENSE](LICENSE).

[port-rl]: https://docs.port.io/api-reference/rate-limits/
