# Operating local-proxy

[Русская версия](operations.ru.md) · [Portable quickstart](../README.md#portable-linux-quickstart) · [Compose quickstart](../README.md#quickstart-with-docker-compose)

## Configure providers

The [configuration example](../deploy/config.example.yaml) includes OpenRouter, RouterAI, Polza.ai, provod.ai, AllTokens, DSLab, DeepSeek, a local backend, and GigaChat. For Compose, keep the internal listener at `0.0.0.0:9099` to match the published container port. Keep only the providers you intend to use in `deploy/config.yaml`.

Each `providers` entry needs a unique `name` for the URL prefix and an `http://` or `https://` `base_url` with a host. A path in `base_url` is prepended to the path after the route name. For example, with `base_url: https://openrouter.ai/api/v1`, the OpenAI SDK's base URL becomes `http://127.0.0.1:9099/openrouter`. With `base_url: https://openrouter.ai`, it becomes `http://127.0.0.1:9099/openrouter/api/v1`.

- **Bearer key.** Set `key_env` to the name of an environment variable that holds the real provider key. For Compose, put the value in `deploy/.env`. Every `key_env` used in the configuration must have a value when the services start.
- **Local or unauthenticated upstream.** Set `auth: none` and omit `key_env`, `keys`, and `default_key`. Clients still authenticate to local-proxy. The proxy strips `Authorization`, `x-api-key`, and `Proxy-Authorization` before forwarding. Select a host the proxy can reach. Inside Compose, `127.0.0.1` refers to the proxy container. Route enrichment requires an upstream credential.
- **Multiple accounts at one provider.** Replace `key_env` with `keys`. Each entry has a stable `label`, `key_env`, and optional `projects` assignment. Other projects use `default_key`, which defaults to the label `default`. Keep the original account under `default` when migrating a single key. Keep old accounts under their original labels until their enrichment jobs finish. Use a fresh label when adding an account.
- **GigaChat.** Use `auth: gigachat`, `gigachat.scope`, and `ca_file` as shown in the example. For Compose, put the CA bundle in `deploy/certs/` and use its container path under `/etc/proxy/certs/`. The proxy exchanges the configured authorization key for a short-lived access token and refreshes it. When diagnosing an HTTP 502 (`upstream_token_unavailable`), check the CA bundle, authorization key, and scope.

After changing providers, keys, or budgets, run `docker compose up -d --force-recreate proxy enricher` from `deploy/` so both services read the same configuration. If upstream access requires an outbound HTTP proxy, set `HTTPS_PROXY` for HTTPS and `HTTP_PROXY` for HTTP in `deploy/.env`, with `NO_PROXY` for exceptions. Use a proxy address reachable from the containers.

For remote access, keep the loopback binding and use SSH port forwarding from a trusted device. For SELinux-specific forwarding issues, see the [SELinux guide](selinux-ssh-tunnel.md).

## Manage project keys

Issue a separate virtual key for each agent or application. Your provider credentials stay on the proxy host. This example issues two keys for the same project and limits both to OpenRouter. Revoke either key independently when its agent no longer needs it.

For Portable, run these commands next to `./proxy`.

```sh
./proxy portable --home ./lp-home keys issue --project demo --providers openrouter --note research-agent
./proxy portable --home ./lp-home keys issue --project demo --providers openrouter --note coding-agent
```

For Compose, run these examples from `deploy/` with `DB_URL` set to the `database_url` in `config.yaml`. `keys` and `export` accept `--database-url` or `DATABASE_URL`.

```sh
docker compose exec -T proxy /proxy keys issue --database-url "$DB_URL" \
  --project demo --providers openrouter --note research-agent --expires 720h
docker compose exec -T proxy /proxy keys list --database-url "$DB_URL" --project demo
```

`--providers` accepts a comma-separated list. Omitting it allows all configured providers. For `keys revoke` and `keys rotate`, pass the `KEYID` shown by `keys list` after the flags. Rotation issues a replacement and revokes the old key atomically. To switch clients before revoking their old key, issue a second key for the same project and provider list, update the clients, then revoke the old key. Full keys appear only at issuance and rotation. PostgreSQL stores the key ID and a hash of the secret.

## Set project budgets

This example caps project `demo` at 10 OpenRouter credits per calendar month. Both agent keys above count toward the same cap. Add `budgets` to `lp-home/config.yaml` for Portable or `deploy/config.yaml` for Compose. Limits use the provider’s configured `cost_currency`.

```yaml
budgets:
  - project: demo
    provider: openrouter
    limit: 10
    period: month
    mode: enforce
```

To apply the change, run `./proxy portable --home ./lp-home stop` and `./proxy portable --home ./lp-home start`, or run `docker compose up -d --force-recreate proxy enricher` from `deploy/`.

`period` can be `day` or `month` (calendar boundaries in UTC) or `total` (the default, with optional `since: YYYY-MM-DD`). `warn` forwards requests and logs a warning once per period when the cap is reached. The default `enforce` checks `POST` requests and returns HTTP 402 (`project_budget_exceeded`) when recorded spend reaches the limit. Until the first successful spend snapshot, an enforced budget returns HTTP 503 (`project_budget_unavailable`). Budget refusals do not enter `calls`.

Enforcement is approximate. Concurrent calls may exceed the cap, lookup-only cost is counted after enrichment and reconciliation, and calls without reported cost contribute zero. A `total` cap draws from retained history. Charges held in memory for calls written to fallback JSONL are lost on restart. Use one proxy process per database for consistent accounting.

## Read the telemetry

- Open the [portable HTML report](../README.md#3-open-the-html-report) or **local-proxy: модели и провайдеры** in Grafana for call counts, latency, failures, attribution, and data coverage. TTFT measures time to the first useful streaming output. Use total duration for non-streaming calls. Check sample counts and data coverage before interpreting differences across routers. Keep the backend filter set to **All** when analyzing router reliability so calls without backend attribution stay in the results.
- **Failures per 1,000** applies to parsed Chat Completions and Messages calls within the request metadata capture window. The calculation includes upstream credential errors and certain client aborts. The HTML report also shows an operational error-and-abort rate across all recorded surfaces. [Schema and metric definitions](schema.md) · [SQL queries](queries.sql)
- **Provider pinning** is a request to the upstream router to use a specific backend. Compliance depends on the evidence available for that call. The `enricher` worker handles OpenRouter generation lookups, Polza.ai history, and AllTokens route explanations in the background. Its results are stored alongside the response metadata. The dashboard distinguishes exact matches, provider-family matches, mismatches, failed requests, and calls where compliance cannot be verified.
- **Cost** comes from provider responses or supported lookups. Keep each unit separate. Check `budget_uncounted_calls` and the cost coverage in the report before relying on spend totals.

Export recent call metadata with `proxy export`, or generate a standalone HTML report. For Compose, run from `deploy/` with `DB_URL` set as above.

```sh
docker compose exec -T proxy /proxy export --database-url "$DB_URL" \
  --project demo --from 24h --format csv
docker compose exec -T proxy /proxy report --database-url "$DB_URL" \
  --since 7d > report.html
```

Reports and exports can contain internal project or model identifiers, request IDs, and operational metrics. Review them before sharing.

To look up older eligible calls, run a one-off backfill from `deploy/`. If you restored a missing provider key, you can requeue the corresponding authorization failures.

```sh
docker compose run --rm enricher enrich --config /etc/proxy/config.yaml \
  --once --backfill-since 30d
docker compose run --rm enricher enrich --config /etc/proxy/config.yaml \
  --requeue-terminal --router openrouter --error-class auth --since 24h
```

## Health and troubleshooting

| Symptom or endpoint | What to check |
| --- | --- |
| `/healthz` | Process liveness. It stays at HTTP 200 through a database outage. |
| `/readyz` | PostgreSQL reachability. If unavailable, check Postgres logs and that `database_url` matches the database credentials. |
| `/metrics` | `fallback_events_total` counts events written to fallback JSONL. `dropped_events_total` counts events lost. Budget metrics are also exposed here. |
| `unknown_provider` | Check the first segment of the proxy URL against `providers[].name`. Apply config changes by recreating the services. |
| Upstream HTTP 404 | Check the path that remains after the route name and the path in `base_url` for a missing or duplicated API prefix. |
| HTTP 401 or 403 from the proxy | Check the virtual key, its expiry or revocation status, and its provider allowlist. Check the upstream credentials if the upstream returned the error. |
| Missing token or cost data | Check the API surface, parsing coverage, and the fields this provider returns. Lookups are asynchronous. |

Use `docker compose logs --tail 100 proxy enricher postgres` from `deploy/`. If PostgreSQL is unavailable or the event queue fills up, the proxy can write events to `/data/events-fallback.jsonl`. The file is outside the PostgreSQL dataset and requires manual handling. Grafana, exports, and reports query PostgreSQL. Cached virtual keys may continue to work temporarily through a database outage, while resolving an uncached key requires the database.

## Back up Compose data

From `deploy/`, create a PostgreSQL logical backup while the stack is running. Keep backups private and outside version control.

```sh
mkdir -p backups
chmod 700 backups
(umask 077; docker compose exec -T postgres pg_dump -U proxy -d proxy -Fc \
  > backups/local-proxy.pgdump)
```

Restore with `pg_restore` into an empty PostgreSQL database before pointing the proxy to it. Keep a separate copy of the configuration and provider credentials. Back up `local-proxy-data` separately if you need the fallback JSONL log. `local-proxy-grafana` holds changes made in Grafana, and the repository contains the provisioned dashboards.

## Portable Linux

The [portable quickstart](../README.md#portable-linux-quickstart) covers building or copying the Linux binary, configuring `lp-home`, and making the first request. The commands below assume that home already exists.

```sh
./proxy portable --home ./lp-home status
./proxy portable --home ./lp-home logs
./proxy portable --home ./lp-home report --since 7d --out report.html
./proxy portable --home ./lp-home dump --out local-proxy.tar.gz
./proxy portable --home ./lp-home stop
```

Each home has its own calls and key database. A dump includes application data and virtual-key hashes. Keep configuration and credentials separately. Use `./proxy portable --home ./lp-home-new restore --in local-proxy.tar.gz` to restore to a fresh, stopped home. For a PostgreSQL major upgrade, dump from the old home before restoring to the new one. You can also use the [local Grafana viewer](../deploy/viewer/compose.yaml) with `proxy restore` against its empty database.

For a supervisor such as `systemd --user`, run `proxy portable --home /path/to/lp-home serve` in the foreground and manage its lifecycle through the supervisor. Plan rotation for the `log/proxy.log` file on long-running hosts.
