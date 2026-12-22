# app-log-repro

Minimal Go HTTP/worker canary logger for deterministic log-forwarding tests.

## Behavior

- Emits a single `BOOT_CANARY` line to `stdout` on startup with `seq=0`, `pod=<HOSTNAME>`, `role=<COMPONENT_ROLE>`, and `run=<RUN_ID>`.
- Optionally emits periodic `HEARTBEAT` lines when `HEARTBEAT_INTERVAL` is non-zero (e.g., `30s`, `180s`).
- `GET /healthz` and `GET /` return `200` with **zero stdout output**, keeping container log files silent when testing quiet periods or file-age boundaries.
- `GET /emit?tag=<label>` (or `POST /emit?tag=<label>`) emits one `MANUAL_CANARY` line on demand.

## Environment Variables

| Variable | Default | Description |
|---|---|---|
| `COMPONENT_ROLE` | `demo` | Logical component label embedded in every log line |
| `RUN_ID` | `default` | Test run identifier embedded in every log line |
| `HEARTBEAT_INTERVAL` | `0s` | Interval for periodic `HEARTBEAT` lines (`0s` disables) |
| `MODE` | `service` | `service` (HTTP logger), `worker` (no HTTP), or `receiver` (mock OpenSearch `/_bulk` counter) |
| `PORT` | `8080` | HTTP listen port in `service` or `receiver` mode |

## Receiver Mode (`MODE=receiver`)

Accepts Fluent Bit OpenSearch/Elasticsearch `POST /_bulk` NDJSON payloads, counts exact occurrences per `(do_app_name, do_component_name, log)`, and returns `200 {"took":1,"errors":false,"items":[]}`.

- `GET /ui` — live HTML viewer highlighting duplicate lines in amber/orange (`DUP #2`, `DUP #3`, ...) with component and pod filter pills (`?component=<name>&pod=<name-or-substr>&refresh=1`), counters, optional 3s auto-refresh, and a Reset button.
- `GET /logs` — plain-text chronological log feed of every received line in arrival order (marks duplicates with `[DUP #N]`; supports `?component=<name>&pod=<name-or-substr>&tail=<N>`). Also echoes every received record to `stdout` for live viewing in Runtime Logs.
- `GET /stats` — JSON summary with `total_bulk_requests`, `total_records`, `unique_lines`, `duplicate_lines_count`, and per-line counts/timestamps (supports `?component=<name>&pod=<name-or-substr>&only_dupes=true`).
- `GET /reset` (or `POST /reset`) — clears in-memory counters.

## App Specs

- `specs/app-receiver.yaml`: 1-component mock OpenSearch receiver (`log-dup-receiver`).
- `specs/app-target.yaml`: 3-component target app (`comp-active`, `comp-cron`, `comp-quiet`) intended to remain untouched during testing.
- `specs/app-churn.yaml`: Independent 1-component neighbor app (`neighbor-x`) for triggering config/pod churn without modifying `log-dup-target`.
