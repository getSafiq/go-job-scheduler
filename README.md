# go-job-scheduler

[![CI](https://github.com/getSafiq/go-job-scheduler/actions/workflows/ci.yml/badge.svg)](https://github.com/getSafiq/go-job-scheduler/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)
[![Go Version](https://img.shields.io/badge/Go-1.24+-00ADD8?logo=go&logoColor=white)](https://go.dev/)

A cron-style distributed job scheduler in Go featuring **Redis leader-lock election**, automatic **failover**, **exponential backoff retries**, a **REST API**, and a built-in **HTML web status dashboard**.

## Why / Benefits

- **No duplicate cron executions**: Multiple replicas run side-by-side for high availability, while an atomic Redis lease (`SET NX PX` + Lua compare-and-renew) ensures only the elected leader dispatches jobs.
- **Resilient execution**: Built-in per-job timeouts and configurable exponential backoff retries handle transient downstream webhook failures gracefully.
- **Instant observability**: View active leadership status, upcoming cron schedules, and recent execution logs directly at `/` without installing any external frontend.
- **Expressive cron engine**: Pure-Go 5-field cron parser supporting steps (`*/5`), ranges (`1-5`), lists, and descriptors (`@every 30s`, `@hourly`, `@daily`, `@weekly`).

## Use Cases

1. **Microservice Periodic Tasks**: Trigger billing rollups, cache warmers, or webhook syncs across redundant container replicas without double-firing.
2. **Self-Hosted Cron Platform**: Replace fragile server crontabs with an API-driven scheduler featuring execution history and manual one-click triggers.
3. **Distributed Systems Blueprint**: Reference implementation of lease-based leader election, atomic Lua Redis locks, and graceful shutdown in Go.

## Who It's For

- Backend and DevOps engineers running scheduled workloads across Kubernetes or Docker clusters.
- Teams needing a lightweight, inspectable distributed cron service with a built-in status page.

## Features

- **5-Field Cron & Descriptor Parser**: Supports `*/n`, ranges, comma lists, `@every <duration>`, `@hourly`, `@daily`, `@weekly`.
- **Leader Election & Failover**: Pluggable `LeaderLock` with Redis distributed lease and in-memory local mode; graceful release on shutdown for fast handoff.
- **Retries & Backoff**: Per-job `max_retries`, `retry_backoff_ms`, and execution timeout.
- **REST API & Web Status Page**: Manage jobs, inspect run history, trigger jobs on demand, and monitor leadership at `GET /`.

## Architecture

```mermaid
flowchart TB
    User([REST Client / Browser]) --> S1[Scheduler Replica 1 - Leader]
    User --> S2[Scheduler Replica 2 - Standby]
    S1 <-->|SET NX PX / Lua Renew| Redis[(Redis Leader Lock)]
    S2 -.->|Acquire on TTL Expiry| Redis
    S1 -->|HTTP POST Webhook + Retries| Target[(Target Service)]
```

## Tech Stack

- **Language**: Go 1.24+ (standard library `net/http`, `html/template`, `log/slog`)
- **Leader Lock**: Redis 7 via `github.com/redis/go-redis/v9` (or in-memory for local runs)

## Quick Start

### Local (Single Node)

```bash
git clone https://github.com/getSafiq/go-job-scheduler.git
cd go-job-scheduler
go run ./cmd/scheduler
```

Open the web status dashboard at [http://localhost:8080/](http://localhost:8080/).

### Docker Compose (2 Replicas + Redis Leader Election)

```bash
docker compose up --build
```

Visit replica 1 at [http://localhost:8081/](http://localhost:8081/) and replica 2 at [http://localhost:8082/](http://localhost:8082/) to observe live leader/standby status. Stop the leader container and watch the standby automatically take over!

## API Usage Examples

```bash
# Register a new cron job
curl -s -X POST http://localhost:8080/api/v1/jobs \
  -H "Content-Type: application/json" \
  -d '{
    "name": "health-ping",
    "schedule": "@every 30s",
    "webhook_url": "https://httpbin.org/post",
    "payload": "{\"source\":\"scheduler\"}",
    "max_retries": 2,
    "retry_backoff_ms": 1000
  }'

# List jobs
curl -s http://localhost:8080/api/v1/jobs

# Trigger a job immediately
curl -s -X POST http://localhost:8080/api/v1/jobs/<job-id>/trigger

# Inspect leadership status
curl -s http://localhost:8080/api/v1/leader
```

### Job time zones

Set the optional `timezone` field on a job to an IANA name such as
`Asia/Dhaka` or `America/New_York`. For example, a job with
`"schedule": "0 9 * * 1-5", "timezone": "Asia/Dhaka"` runs at 09:00
in Dhaka on weekdays. Omitting `timezone` keeps the UTC default. Unknown
zones and the host-dependent name `Local` return HTTP 400.

Cron fields and calendar descriptors such as `@daily` use local wall time.
Skipped minutes during a clock change do not run. A repeated minute can
run twice. The API reports `next_run` in UTC, and `@every` intervals always
measure elapsed time.

## Configuration

| Environment Variable | Default | Description |
| --- | --- | --- |
| `SCHEDULER_ADDR` | `:8080` | HTTP listen address for REST API and web UI |
| `SCHEDULER_NODE_ID` | auto-generated | Unique replica identifier for leader election |
| `SCHEDULER_REDIS_ADDR` | `""` | Redis `host:port` for distributed leader lock (in-memory if empty) |
| `SCHEDULER_REDIS_PASSWORD` | `""` | Optional Redis password |

## Testing

```bash
go test -race -v -cover ./...
```

Covers cron expression parsing, lease acquisition/renewal/expiry, exponential retry behavior, multi-replica leader failover, REST API, and HTML dashboard rendering.

## Project Structure

```text
.
├── cmd/scheduler/main.go      # Entry point & graceful shutdown
├── internal/
│   ├── api/                   # REST API, HTML status page + e2e tests
│   ├── cron/                  # Pure-Go 5-field cron parser + unit tests
│   ├── lock/                  # Redis Lua & in-memory leader locks + tests
│   └── scheduler/             # Leader election, dispatch, retries + tests
├── Dockerfile
├── docker-compose.yml
└── Makefile
```

## Roadmap

- [ ] PostgreSQL/SQLite persistence for job definitions and run history across restarts
- [x] Timezone-aware cron schedules (`"timezone": "Asia/Dhaka"`)
- [ ] HMAC-SHA256 webhook signature header (`X-Scheduler-Signature`)
- [ ] Pause/resume job endpoints (`POST /api/v1/jobs/{id}/pause`)

## Contributing

Contributions are warmly welcomed! See [CONTRIBUTING.md](CONTRIBUTING.md) and explore open [`good first issue`](https://github.com/getSafiq/go-job-scheduler/labels/good%20first%20issue) items to get started.

## License

This project is licensed under the MIT License — see [LICENSE](LICENSE) for details.

## Author

**MD. Safiqul Islam Sumon**
- GitHub: [@getSafiq](https://github.com/getSafiq)
- LinkedIn: [linkedin.com/in/safiqul-islam-sumon](https://www.linkedin.com/in/safiqul-islam-sumon/)
