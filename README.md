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
| `MODE` | `service` | `service` (HTTP on `:PORT`) or `worker` (no HTTP listener) |
| `PORT` | `8080` | HTTP listen port in `service` mode |

## App Specs

- `specs/app-target.yaml`: 3-component target app (`comp-active`, `comp-cron`, `comp-quiet`) intended to remain untouched during testing.
- `specs/app-churn.yaml`: Independent 1-component neighbor app (`neighbor-x`) for triggering config/pod churn without modifying `log-dup-target`.
