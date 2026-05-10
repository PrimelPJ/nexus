# Nexus — Distributed Task Queue

> A production-grade distributed task queue written in Go, inspired by AWS SQS + Lambda.

[![Go Version](https://img.shields.io/badge/Go-1.21+-00ADD8?style=flat&logo=go)](https://go.dev)
[![License](https://img.shields.io/badge/license-All%20Rights%20Reserved-red)](LICENSE)

## Architecture

```
┌──────────────────────────────────────────────────────────┐
│                       REST API (:8080)                    │
│    POST /jobs   GET /jobs   GET /stats   /metrics         │
└───────────────────────┬──────────────────────────────────┘
                        │
               ┌────────▼────────┐
               │  Queue Manager  │
               │  (in-memory     │
               │  priority heap) │
               └────────┬────────┘
          ┌─────────────┤─────────────┐
          ▼             ▼             ▼
     ┌─────────┐  ┌─────────┐  ┌─────────┐
     │Worker 1 │  │Worker 2 │  │Worker N │   (configurable pool)
     └────┬────┘  └────┬────┘  └────┬────┘
          └────────────┴────────────┘
                        │
               ┌────────▼────────┐
               │  SQLite (WAL)   │   ← persistent job store
               └─────────────────┘
```

### Key Design Decisions
- **Priority heap**: O(log n) enqueue/dequeue with 4 priority levels
- **WAL-mode SQLite**: safe concurrent reads, single-writer serialisation
- **Exponential backoff**: 2^attempt × 5s retry delay (capped per MaxAttempts)
- **Dead Letter Queue**: exhausted jobs moved to `dead` status for inspection
- **Graceful shutdown**: 30s drain window on SIGTERM

## Features

| Feature | Details |
|---|---|
| Priority scheduling | `low / normal / high / critical` |
| Retry with backoff | Configurable max attempts, exponential backoff |
| Dead Letter Queue | Inspect & re-enqueue failed jobs |
| Scheduled jobs | `run_at` field for deferred execution |
| REST API | Full CRUD + stats |
| Prometheus metrics | `/metrics` endpoint |
| Health check | `/healthz` |
| Persistence | SQLite WAL — survives restarts |

## Quick Start

```bash
# Run with Docker
docker-compose up

# Or build locally (requires CGO for SQLite)
make build && ./bin/nexus
```

## API Reference

### Enqueue a job
```bash
curl -X POST http://localhost:8080/api/v1/jobs \
  -H "Content-Type: application/json" \
  -d '{
    "queue": "email",
    "type": "send_welcome_email",
    "payload": {"user_id": "u_123", "to": "user@example.com"},
    "priority": 10,
    "max_attempts": 5,
    "timeout_seconds": 30
  }'
```

### Poll job status
```bash
curl http://localhost:8080/api/v1/jobs/{id}
```

### List queue contents
```bash
curl "http://localhost:8080/api/v1/jobs?queue=email&status=pending&limit=20"
```

### Retry dead jobs
```bash
curl -X POST http://localhost:8080/api/v1/queues/email/retry-dead
```

### System stats
```bash
curl http://localhost:8080/api/v1/stats
```

## Registering Handlers

```go
mgr.Register("send_welcome_email", func(ctx context.Context, job *models.Job) ([]byte, error) {
    var payload struct {
        UserID string `json:"user_id"`
        To     string `json:"to"`
    }
    if err := json.Unmarshal(job.Payload, &payload); err != nil {
        return nil, err
    }
    return nil, sendEmail(ctx, payload.To)
})
```

## Environment Variables

| Variable | Default | Description |
|---|---|---|
| `PORT` | `8080` | HTTP port |
| `NEXUS_DB` | `nexus.db` | SQLite database path |

## Running Tests

```bash
make test
```

## License

All Rights Reserved © Primel Jayawardana
