# ![local-proxy](docs/assets/local-proxy-header.png)

[Русская версия](README.ru.md)

**A self-hosted HTTP proxy for LLM APIs.** Use it to measure real traffic, give agents scoped access, and cap project spending.

## What you can do

1. **Measure real LLM calls.** Point your existing clients at the proxy. Use the HTML report or Grafana to see failures, latency, token usage, reported cost, and the backend the provider selected when known. [Read the telemetry](docs/operations.md#read-the-telemetry)
2. **Give each agent its own key.** Keep your real API keys on the proxy host. Issue as many virtual `lp_…` keys as your agents need, and restrict or revoke each one independently. The proxy removes the agent’s authorization headers and uses its own credentials with the provider. [Issue project keys](docs/operations.md#manage-project-keys)
3. **Limit what a project can spend.** Set a cap for a project at a provider, for example 10 OpenRouter credits per month. All the project’s keys share the cap. The proxy can block new `POST` requests once recorded spend reaches it. [Set a budget](docs/operations.md#set-project-budgets)

You can use all three together in either deployment option below.

## Choose how to run

- **[Portable Linux](#portable-linux-quickstart)**. Run a single binary with embedded PostgreSQL and generate a standalone HTML report. The host needs no Docker, root access, or separate PostgreSQL installation.
- **[Docker Compose](#quickstart-with-docker-compose)**. Start the proxy, PostgreSQL, Grafana, and the route-enrichment worker together.

Both quickstarts use `curl` and an OpenRouter API key that can call `openai/gpt-4o-mini`.

## Portable Linux quickstart

### 1. Get the Linux binary

Run on Linux amd64 or arm64 with glibc 2.25 or newer. You can copy a built binary to the host and run it from any writable directory as a regular user.

To build it yourself, run these commands from the repository root on a machine with Go 1.25 or newer, Bash, `curl`, `unzip`, and `sha256sum`.

```sh
scripts/build-portable.sh amd64
cp dist/proxy-portable-linux-amd64 ./proxy
```

For an ARM host, use `arm64` in both commands. If you build on a different machine, copy the resulting binary to the Linux host as `./proxy`. Run the remaining steps on that host.

### 2. Configure and start

```sh
mkdir -p lp-home
cat > lp-home/config.yaml <<'YAML'
listen: "127.0.0.1:9099"
providers:
  - name: openrouter
    base_url: "https://openrouter.ai"
    key_env: OPENROUTER_API_KEY
    cost_currency: credits
YAML
touch lp-home/.env
chmod 600 lp-home/.env
```

Add `OPENROUTER_API_KEY=<your OpenRouter key>` to `lp-home/.env`. Leave `DATABASE_URL` unset in the file and in your shell. `start` sets up and runs the embedded database in `lp-home` and prints the listen address when the proxy is ready.

```sh
./proxy portable --home ./lp-home start
./proxy portable --home ./lp-home keys issue --project demo --providers openrouter
```

Save the `lp_…` key and [send a test request](#send-a-test-request).

### 3. Open the HTML report

After the request, generate `report.html` and open it in a browser to see recorded calls, latency, failures, and reported cost.

```sh
./proxy portable --home ./lp-home report --since 1d --out report.html
```

When you're done, run `./proxy portable --home ./lp-home stop`. Your data stays in `lp-home`. [Portable operations and backups](docs/operations.md#portable-linux)

## Quickstart with Docker Compose

Run these commands from a fresh checkout on a machine with Docker and Compose. Compose builds the Go binary inside Docker.

### 1. Configure one provider

```sh
cd deploy
cp .env.example .env
chmod 600 .env
```

Set `OPENROUTER_API_KEY` in `.env` to your real OpenRouter key. The commands below use the example PostgreSQL and Grafana passwords for a local trial. If you change `POSTGRES_PASSWORD`, update `database_url` below and the `DB_URL` in step 3 to match. The proxy and Grafana ports are published on loopback.

```sh
cat > config.yaml <<'YAML'
listen: "0.0.0.0:9099"
database_url: "postgres://proxy:proxy@postgres:5432/proxy?sslmode=disable"
providers:
  - name: openrouter
    base_url: "https://openrouter.ai"
    key_env: OPENROUTER_API_KEY
    cost_currency: credits
YAML
```

### 2. Start the stack and check readiness

```sh
docker compose up -d --build
docker compose ps
curl -fsS --retry 10 --retry-delay 2 --retry-connrefused http://127.0.0.1:9099/readyz
```

The readiness check retries while the proxy and PostgreSQL come up. If it still fails, check `docker compose logs --tail 100 proxy postgres`.

### 3. Issue a project key

```sh
DB_URL='postgres://proxy:proxy@postgres:5432/proxy?sslmode=disable'
docker compose exec -T proxy /proxy keys issue --database-url "$DB_URL" \
  --project demo --providers openrouter
```

Save the `lp_…` key and [send a test request](#send-a-test-request).

### 4. Find your first call

Wait a few seconds after the request, then export the recorded call as JSON Lines. A successful call shows `provider: openrouter`, `http_status: 200`, and `outcome: ok`.

```sh
docker compose exec -T proxy /proxy export --database-url "$DB_URL" \
  --project demo --from 10m
```

You can also open Grafana at `http://127.0.0.1:9999`, sign in as `admin` with `GF_ADMIN_PASSWORD` from `.env`, and open **local-proxy: модели и провайдеры** (models and providers). The bundled dashboard labels are mostly in Russian. When you're done, run `docker compose down` from `deploy/` to stop the stack. Its named data volumes persist.

## Send a test request

Use the `lp_…` key printed by `keys issue` in either mode. The full key is shown once. Read it into your shell without putting it into shell history, then send a Chat Completions request.

```sh
printf 'Paste the project key: '
IFS= read -r LP_KEY
```

```sh
curl --fail-with-body --silent --show-error \
  http://127.0.0.1:9099/openrouter/api/v1/chat/completions \
  -H "Authorization: Bearer $LP_KEY" \
  -H 'Content-Type: application/json' \
  -d '{"model":"openai/gpt-4o-mini","messages":[{"role":"user","content":"Say hello in one sentence."}],"max_tokens":32}'
```

After the request, [open the portable HTML report](#3-open-the-html-report) or [find the recorded call in the Compose stack](#4-find-your-first-call).

## How it works

1. Your app sends its usual request to `http://127.0.0.1:9099/<provider>/<api-path>` with a virtual key (`lp_…`). The `<provider>` route selects the configured upstream.
2. The proxy checks the key and its provider permissions, supplies upstream credentials, and forwards the original request body through the provider's own API. Streaming responses flow back to the client as they arrive. The client and upstream retain their own routing, retry, and fallback behavior.
3. The proxy records selected metadata such as timings, outcomes, models, token counts, and reported cost. A separate worker can look up the actual backend for eligible OpenRouter, Polza.ai, and AllTokens calls. The requested backend, the response's attribution, and lookup evidence are recorded separately.

## Connect an existing app

Set the SDK's API key to the issued `lp_…` key. In the client's working base URL, replace the upstream `base_url` from your proxy config with `http://127.0.0.1:9099/<name>`. Keep the rest of the URL and the model ID your provider expects. The examples below assume the upstream `base_url` contains only the origin.

| Client or provider | Client base URL |
| --- | --- |
| OpenAI SDK calling OpenRouter | `http://127.0.0.1:9099/openrouter/api/v1` |
| Anthropic SDK calling OpenRouter | `http://127.0.0.1:9099/openrouter` (the SDK adds `/v1/messages`) |
| OpenAI-compatible client calling DeepSeek | `http://127.0.0.1:9099/deepseek/v1` |
| OpenAI-compatible client calling a configured Ollama route | `http://127.0.0.1:9099/ollama/v1` |

See the [example configuration](deploy/config.example.yaml) and [provider setup](docs/operations.md#configure-providers) to add routes. Endpoints such as Responses and Embeddings are forwarded, with basic status and timing telemetry. Detailed parsing focuses on Chat Completions and Messages.

## How it compares

| Project | When it fits |
| --- | --- |
| **local-proxy** | Keep the provider API your client already uses. Observe real traffic across explicitly configured routes, inspect requested versus observed backends, and query the telemetry in your own PostgreSQL. |
| **LiteLLM Proxy** | Put a common API in front of many model deployments with protocol translation, load balancing, retries, and fallbacks. It also provides virtual keys and budgets. [LiteLLM architecture](https://docs.litellm.ai/docs/proxy/architecture) |
| **Portkey AI Gateway** | Use a configurable gateway for conditional routing, weighted load balancing, retries, fallbacks, and guardrails. [Portkey Gateway](https://github.com/Portkey-AI/gateway) |
| **Helicone AI Gateway** | Use an OpenAI-compatible gateway with automatic fallbacks and an observability platform for sessions, cost tracking, and dashboards. [Helicone overview](https://docs.helicone.ai/gateway/overview) |
| **OpenRouter** | Use a hosted API that routes inference across model providers. You can also configure OpenRouter as an upstream of local-proxy and inspect its routing alongside other providers. [OpenRouter quickstart](https://openrouter.ai/docs/quickstart) · [Provider routing](https://openrouter.ai/docs/guides/routing/provider-selection) |

## Telemetry

- **Metadata storage.** PostgreSQL and exports contain selected call fields and can include provider request identifiers. Prompts, completions, full API keys, and raw provider error messages are excluded from telemetry. The configured upstream still receives the request content it needs to serve the call. [Data schema](docs/schema.md)
- **Read the metrics in context.** Provider comparisons describe the traffic your apps sent. Latency and failure differences can reflect workload mix, and token, cost, and backend attribution depend on the data each provider returns. [How to read the dashboards](docs/operations.md#read-the-telemetry)

## More documentation

- [Operations](docs/operations.md) · providers, project keys, budget caps, health checks, reporting, and backups
- [SQL examples](docs/queries.sql) and [Grafana dashboards](deploy/grafana/dashboards/)
