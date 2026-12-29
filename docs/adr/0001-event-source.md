# ADR 0001: GitHub event source without inbound connections

- Status: accepted
- Date: 2026-12-29

## Context

Some organizations block inbound webhooks from the internet until there is an
authentication layer in front of them. They still want GitHub data in Port faster
than a 15-minute incremental sync. Every connection from inside the network must
be outbound: to GitHub, to Confluent Cloud, and to Port.

We need a source that:

- opens no inbound port and puts no third party between GitHub and the network,
- keeps Port within about a minute of GitHub for the resources we model
  (repositories, pull requests, workflow runs),
- survives restarts without losing or re-sending changes,
- stays inside GitHub's REST rate limits.

## Options

### (a1) Poll the GitHub Events API

`GET /orgs/{org}/events` or `/repos/{owner}/{repo}/events` with `If-None-Match`.

- A `304 Not Modified` doesn't count against the rate limit, and responses carry
  `X-Poll-Interval`, which clients must obey ([events docs][gh-events]).
- GitHub says the API "is not built to serve real-time use cases. Depending on the
  time of day, event latency can be anywhere from 30s to 6h" ([events docs][gh-events]).
- The timeline holds at most 300 events and only the last 30 days.
- Event payloads are partial, and Actions workflow runs aren't in it.

Cheap, but latency up to hours fails the goal.

### (a2) Poll REST resource endpoints with ETags and an `updated_at` cursor (chosen)

List endpoints that return current state, newest change first where GitHub allows:

| Resource | Endpoint | Paging |
| --- | --- | --- |
| Repositories | `GET /orgs/{org}/repos?sort=updated&direction=desc` | all pages |
| Pull requests | `GET /repos/{o}/{r}/pulls?state=all&sort=updated&direction=desc` | until an already-delivered item |
| Workflow runs | `GET /repos/{o}/{r}/actions/runs` | first page (sorted by creation) |

- Conditional requests: an authorized request that gets `304` does not count against
  the primary rate limit ([best practices][gh-best]). Most polls of quiet repos cost
  nothing.
- Latency is the poll interval (default 60 s, never shorter than `X-Poll-Interval` when
  GitHub sends it) plus produce time. This is our design target, not a measured number.
- We read current state, not an event stream, so a missed poll is caught up by the next.

### (b) Confluent's managed GitHub Source connector

Documented at [cc-github-source][cc-github]. Facts from those docs:

- Fully managed in Confluent Cloud. A self-managed version exists for Confluent Platform.
- It polls GitHub APIs. Settings include "Request Interval (ms)" and "Maximum Poll
  Interval (ms)". It stores an ETag and `since` per repository and resource as
  connector offsets.
- Resources: assignees, collaborators, issues, comments, commits (default branch only),
  pull_requests, releases, reviews, review_comments, stargazers. No repository
  metadata, no workflow runs.
- One task per connector, "because of a GitHub API limitation".
- Authenticates with a GitHub access token (`github.access.token`). Can write Avro.

It works as a drop-in replacement for the poller if PR-level data is enough: no code to
run, and the sink stays the same apart from a mapping for the connector's record shape.
The costs are a long-lived token instead of a GitHub App, no workflow runs or repository
metadata, and a schema owned by the connector rather than by us.

### (c) GitHub webhooks to an internal receiver

Lowest latency (seconds), but GitHub has to reach in. That's the inbound connection the
security policy blocks. Rejected.

### (d) GitHub App webhooks through a relay

A hosted relay or tunnel holds deliveries and the internal service pulls them. It is
still an internet-facing endpoint, and a third party sees every payload. Rejected for
now. Revisit (c) or (d) once an authentication layer for inbound traffic exists; they
are the lowest-latency options.

## Decision

Use (a2): one poller replica, authenticated as a **GitHub App installation**. Document
(b) as the managed alternative.

Why a GitHub App: installation tokens expire after one hour and are minted from the
App's private key ([installation tokens][gh-app-token]). Permissions are per
installation and read-only (Metadata, Pull requests, Actions). On GitHub Enterprise
Cloud an installation gets 15,000 requests/hour; elsewhere at least 5,000, scaling with
repos and users up to 12,500 ([rate limits][gh-rl]). A PAT is tied to a person and
shares that person's 5,000/hour budget. The poller accepts a PAT only for local tests.

### Checkpointing

Per endpoint the poller stores `{etag, since, seen}` in a JSON file, written with
temp file + fsync + rename:

1. Poll with `If-None-Match: etag`. A `304` means nothing changed.
2. On `200`, keep items with `updated_at > since`, or `== since` with an id not in
   `seen` (several items can share a timestamp). For workflow runs, `seen` also holds
   status and conclusion, so a change within the same second isn't missed.
3. Produce them, then `flush()`. If any record isn't acknowledged, stop. The cursor
   doesn't move, and the next poll re-sends. The sink's upserts are idempotent.
4. Only then save the new `etag`, `since` and `seen`.

A crash between steps 3 and 4 re-sends one batch. It never drops one.

### Rate limits

- Primary limit: on `403`/`429` with `x-ratelimit-remaining: 0`, sleep until
  `x-ratelimit-reset`.
- Secondary limit: honor `retry-after`.
- Budget: a full cycle is `1 + 2 × repos` requests. Only endpoints that changed cost
  quota. Worst case, 50 repos polled every 60 s with every endpoint changing each time:
  101 requests/minute, about 6,060/hour. That is over a 5,000/hour installation and
  under a 15,000/hour one. In practice most polls return `304`. Scope with
  `GITHUB_REPOS` or raise `POLL_INTERVAL_SECONDS` for large orgs.

## Consequences

- Freshness is roughly the poll interval, not seconds. That is still far better than
  15-minute batches, but not webhook speed.
- Deletes (repo deleted, run removed) aren't detected. Port's regular GitHub
  integration or a periodic reconcile job should handle them.
- Workflow runs: only the latest 100 runs per repo are checked for updates.
- Single replica: run one poller per org. Kubernetes or ECS restarts it. The checkpoint
  file needs a persistent volume. A compacted Kafka topic would remove that need, but it
  adds code we don't need yet.

[gh-events]: https://docs.github.com/en/rest/activity/events
[gh-best]: https://docs.github.com/en/rest/using-the-rest-api/best-practices-for-using-the-rest-api
[gh-rl]: https://docs.github.com/en/rest/using-the-rest-api/rate-limits-for-the-rest-api
[gh-app-token]: https://docs.github.com/en/apps/creating-github-apps/authenticating-with-a-github-app/generating-an-installation-access-token-for-a-github-app
[cc-github]: https://docs.confluent.io/cloud/current/connectors/cc-github-source.html
