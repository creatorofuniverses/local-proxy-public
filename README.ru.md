# local-proxy

[English version](README.md)

**Прокси для LLM API, который разворачивается у вас и измеряет реальный трафик.** Храните ключи провайдеров на своей стороне, выдавайте проектам отзывные ключи и смотрите статистику вызовов в HTML-отчёте или Grafana.

local-proxy пригодится, если приложения уже умеют работать с API провайдеров. Он помогает понять, какие вызовы падают, сколько они длятся и стоят, какой бэкенд выбрал роутер. Например, можно сравнить OpenRouter и Polza.ai по трафику своих приложений или выяснить, на каком роутере и модели выросло число таймаутов.

## Как запустить

- **[Portable для Linux](#быстрый-старт-в-portable-режиме)**. Один бинарник со встроенным PostgreSQL и отдельным HTML-отчётом. На хосте не нужны Docker, root-доступ или отдельная установка PostgreSQL.
- **[Docker Compose](#быстрый-старт-с-docker-compose)**. Запускает прокси, PostgreSQL, Grafana и воркер обогащения маршрутов вместе.

Для обоих вариантов понадобятся `curl` и ключ OpenRouter с доступом к `openai/gpt-4o-mini`.

## Быстрый старт в portable-режиме

### 1. Подготовьте бинарник для Linux

Нужен Linux на amd64 или arm64 с glibc от 2.25. Готовый бинарник достаточно скопировать на хост и запустить из каталога, доступного на запись обычному пользователю.

Чтобы собрать бинарник из исходников, выполните команды из корня репозитория на машине с Go 1.25 или новее, Bash, `curl`, `unzip` и `sha256sum`.

```sh
scripts/build-portable.sh amd64
cp dist/proxy-portable-linux-amd64 ./proxy
```

Для ARM-хоста замените `amd64` на `arm64` в обеих командах. Если собираете на другой машине, перенесите готовый файл на Linux-хост под именем `./proxy`. Дальше выполняйте команды на этом хосте.

### 2. Настройте и запустите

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

Добавьте в `lp-home/.env` строку `OPENROUTER_API_KEY=<ваш ключ OpenRouter>`. Оставьте `DATABASE_URL` незаданным в файле и в окружении. Команда `start` подготовит и запустит встроенную базу в `lp-home` и напечатает адрес, когда прокси будет готов.

```sh
./proxy portable --home ./lp-home start
./proxy portable --home ./lp-home keys issue --project demo --providers openrouter
```

Сохраните ключ `lp_…` и [отправьте тестовый запрос](#тестовый-запрос).

### 3. Откройте HTML-отчёт

После запроса создайте `report.html` и откройте его в браузере. В отчёте видны вызовы, задержки, отказы и стоимость, которую сообщил провайдер.

```sh
./proxy portable --home ./lp-home report --since 1d --out report.html
```

Когда закончите, выполните `./proxy portable --home ./lp-home stop`. Данные сохранятся в `lp-home`. [Эксплуатация и резервное копирование](docs/operations.ru.md#portable-режим-для-linux)

## Быстрый старт с Docker Compose

Выполняйте команды в свежей копии репозитория на машине с Docker и Compose. Go-бинарник соберётся внутри Docker.

### 1. Настройте одного провайдера

```sh
cd deploy
cp .env.example .env
chmod 600 .env
```

Укажите настоящий ключ OpenRouter в `OPENROUTER_API_KEY` в `.env`. Команды ниже используют пароли PostgreSQL и Grafana из примера для локальной проверки. Если меняете `POSTGRES_PASSWORD`, обновите `database_url` ниже и `DB_URL` в шаге 3. Порты прокси и Grafana доступны через loopback.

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

### 2. Запустите стек и проверьте готовность

```sh
docker compose up -d --build
docker compose ps
curl -fsS --retry 10 --retry-delay 2 --retry-connrefused http://127.0.0.1:9099/readyz
```

Запрос к `/readyz` повторяется, пока запускаются прокси и PostgreSQL. Если проверка так и не прошла, посмотрите `docker compose logs --tail 100 proxy postgres`.

### 3. Выпустите ключ проекта

```sh
DB_URL='postgres://proxy:proxy@postgres:5432/proxy?sslmode=disable'
docker compose exec -T proxy /proxy keys issue --database-url "$DB_URL" \
  --project demo --providers openrouter
```

Сохраните ключ `lp_…` и [отправьте тестовый запрос](#тестовый-запрос).

### 4. Найдите первый вызов

Подождите несколько секунд после запроса и выгрузите запись о вызове в формате JSON Lines. У успешного вызова будут `provider: openrouter`, `http_status: 200` и `outcome: ok`.

```sh
docker compose exec -T proxy /proxy export --database-url "$DB_URL" \
  --project demo --from 10m
```

Откройте Grafana по адресу `http://127.0.0.1:9999`, войдите как `admin` с паролем `GF_ADMIN_PASSWORD` из `.env` и выберите **local-proxy: модели и провайдеры**. Когда закончите, выполните `docker compose down` из `deploy/`. Именованные тома с данными сохранятся.

## Тестовый запрос

В обоих режимах используйте ключ `lp_…` из вывода `keys issue`. Полный ключ показывается один раз. Введите его без записи в историю команд и отправьте запрос Chat Completions.

```sh
printf 'Вставьте ключ проекта: '
IFS= read -r LP_KEY
```

```sh
curl --fail-with-body --silent --show-error \
  http://127.0.0.1:9099/openrouter/api/v1/chat/completions \
  -H "Authorization: Bearer $LP_KEY" \
  -H 'Content-Type: application/json' \
  -d '{"model":"openai/gpt-4o-mini","messages":[{"role":"user","content":"Say hello in one sentence."}],"max_tokens":32}'
```

После запроса [откройте HTML-отчёт portable-версии](#3-откройте-html-отчёт) или [найдите запись о вызове в стеке Compose](#4-найдите-первый-вызов).

## Как это работает

1. Приложение отправляет обычный запрос на `http://127.0.0.1:9099/<provider>/<api-path>` с виртуальным ключом (`lp_…`). Сегмент `<provider>` выбирает настроенного провайдера.
2. Прокси проверяет ключ и доступ к провайдеру, подставляет учётные данные провайдера и пересылает исходное тело запроса в его API. Потоковый ответ поступает клиенту по мере получения. За выбор маршрута внутри сервиса, повторы и переключение при сбоях отвечают клиент и провайдер.
3. Прокси записывает метаданные вызова, включая тайминги, исход, модели, токены и стоимость, если провайдер её сообщил. Для подходящих вызовов OpenRouter, Polza.ai и AllTokens отдельный воркер может узнать фактический бэкенд. Запрошенный бэкенд, сведения из ответа и данные дополнительного запроса хранятся отдельно.

## Подключение существующего приложения

В настройках SDK укажите выпущенный ключ `lp_…`. Возьмите рабочий базовый URL клиента и замените часть, совпадающую с `base_url` в конфиге прокси, на `http://127.0.0.1:9099/<name>`. Оставьте остальной путь и идентификатор модели, которые ожидает провайдер. В примерах ниже `base_url` в конфиге содержит только схему и хост с портом, если он задан.

| Клиент или провайдер | Базовый URL клиента |
| --- | --- |
| OpenAI SDK → OpenRouter | `http://127.0.0.1:9099/openrouter/api/v1` |
| Anthropic SDK → OpenRouter | `http://127.0.0.1:9099/openrouter` (SDK добавляет `/v1/messages`) |
| OpenAI-совместимый клиент → DeepSeek | `http://127.0.0.1:9099/deepseek/v1` |
| OpenAI-совместимый клиент → настроенный маршрут Ollama | `http://127.0.0.1:9099/ollama/v1` |

Чтобы добавить маршруты, используйте [пример конфига](deploy/config.example.yaml) и [настройку провайдеров](docs/operations.ru.md#настройка-провайдеров). Responses API и Embeddings тоже проксируются, с записью статуса и таймингов. Подробный разбор тел запросов и ответов предусмотрен для Chat Completions и Messages.

## Сравнение с другими проектами

| Проект | Когда подходит |
| --- | --- |
| **local-proxy** | Сохранить привычный API провайдера, собирать статистику реальных вызовов по явно настроенным маршрутам, сопоставлять запрошенный и наблюдаемый бэкенд и анализировать данные в своём PostgreSQL. |
| **LiteLLM Proxy** | Подключить много моделей через общий API с преобразованием протоколов, балансировкой нагрузки, повторами и переключением при сбоях. Есть виртуальные ключи и бюджеты. [Архитектура LiteLLM](https://docs.litellm.ai/docs/proxy/architecture) |
| **Portkey AI Gateway** | Настроить маршрутизацию по условиям, взвешенную балансировку, повторы, резервные маршруты и проверки запросов. [Portkey Gateway](https://github.com/Portkey-AI/gateway) |
| **Helicone AI Gateway** | Использовать OpenAI-совместимый шлюз с автоматическим переключением при сбоях и платформой наблюдаемости с сессиями, учётом расходов и дашбордами. [Обзор Helicone](https://docs.helicone.ai/gateway/overview) |
| **OpenRouter** | Обращаться через облачный API к моделям разных поставщиков. OpenRouter можно подключить к local-proxy как провайдера и наблюдать его маршрутизацию вместе с другими сервисами. [Быстрый старт OpenRouter](https://openrouter.ai/docs/quickstart) · [Выбор провайдера](https://openrouter.ai/docs/guides/routing/provider-selection) |

## Телеметрия

- **Хранение метаданных.** В PostgreSQL и выгрузки попадают отдельные поля вызовов, в том числе идентификаторы запросов провайдера, если они доступны. Промпты, ответы модели, полные API-ключи и исходный текст ошибок провайдера в телеметрию не входят. Сам провайдер получает содержимое запроса для его обработки. [Схема данных](docs/schema.md)
- **Интерпретация метрик.** Сравнение провайдеров отражает трафик ваших приложений. На различия в задержках и числе отказов влияет состав нагрузки. Токены, стоимость и фактический бэкенд видны в той мере, в какой провайдер сообщает их. [Как читать дашборды](docs/operations.ru.md#как-читать-метрики)

## Документация

- [Руководство по эксплуатации](docs/operations.ru.md) · провайдеры, ключи проектов, бюджеты, проверка состояния, отчёты и резервные копии
- [Примеры SQL-запросов](docs/queries.sql) и [дашборды Grafana](deploy/grafana/dashboards/)
