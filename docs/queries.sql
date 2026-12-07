-- docs/queries.sql
--
-- Queries for analyzing reliability, latency, costs, and data coverage
-- directly in PostgreSQL.
--
-- Usage:
--   psql "$DATABASE_URL" -f docs/queries.sql
-- or copy individual blocks into any psql session / GUI client.
--
-- Reporting window: edit these two lines, everything below uses them.
\set period_from '2026-09-01'
\set period_to   '2026-09-10'

-- =====================================================================
-- 9.1 Закупочный вопрос: "сколько отказов на N запросов даёт роутер".
-- =====================================================================

-- Q1: Отказы на 1000 запросов по провайдерам за период.
-- В выборку входят вызовы chat и messages с разобранным ответом и без
-- усечения при разборе запроса. Для оценки покрытия см. Q9.
SELECT
    provider,
    count(*)                                                    AS total,
    count(*) FILTER (
        WHERE (
                  outcome IN ('upstream_error', 'timeout', 'stream_broken')
              AND coalesce(error_class, '') <> 'bad_request'
              )
           OR (outcome = 'client_abort' AND ttft_ms IS NULL)
    )                                                            AS failures,
    round(
        1000.0 * count(*) FILTER (
            WHERE (
                      outcome IN ('upstream_error', 'timeout', 'stream_broken')
                  AND coalesce(error_class, '') <> 'bad_request'
                  )
               OR (outcome = 'client_abort' AND ttft_ms IS NULL)
        ) / NULLIF(count(*), 0),
    1)                                                           AS failures_per_1000
FROM calls
WHERE ts >= :'period_from'::timestamptz
  AND ts <  :'period_to'::timestamptz
  AND surface IN ('chat', 'messages')
  AND NOT unparsed
  AND NOT peek_truncated
GROUP BY provider
ORDER BY failures_per_1000 DESC NULLS LAST;

-- Q2: Разбивка отказов по error_class — отличает отказ роутера от кривых
-- запросов вызывающей стороны (bad_request исключён из числителя Q1, но
-- здесь виден целиком, чтобы было видно, сколько трафика он вообще даёт).
SELECT
    provider,
    coalesce(nullif(error_class, ''), '(none)') AS error_class,
    count(*)                                     AS n
FROM calls
WHERE ts >= :'period_from'::timestamptz
  AND ts <  :'period_to'::timestamptz
GROUP BY provider, error_class
ORDER BY provider, n DESC;

-- Q3: Индикатор отказа реального ключа провайдера.
-- error_class='auth' или 'token_auth' внутри calls не может означать ошибку проекта:
-- виртуальные ключи проверяются до записи в calls, поэтому эта
-- строка значит, что не работает настоящий upstream-ключ (отозван, истёк,
-- исчерпан баланс). Должна быть видна отдельно, а не потеряна в общей
-- сводке отказов. При использовании пула отказ относится к одному
-- ключу пула: upstream_key_label называет его, NULL — ключ default.
-- token_auth — эндпоинт OAuth отклонил наш ключ авторизации (тот же сигнал).
SELECT
    provider,
    COALESCE(upstream_key_label, 'default') AS upstream_key_label,
    count(*)         AS auth_failures,
    max(ts)           AS last_seen,
    min(ts)           AS first_seen
FROM calls
WHERE ts >= :'period_from'::timestamptz
  AND ts <  :'period_to'::timestamptz
  AND error_class IN ('auth', 'token_auth')
GROUP BY provider, COALESCE(upstream_key_label, 'default')
ORDER BY auth_failures DESC;

-- Q4: p95 ttft_ms по провайдеру для всего наблюдаемого потока вызовов.
SELECT
    provider,
    percentile_disc(0.95) WITHIN GROUP (ORDER BY ttft_ms) AS ttft_p95_ms,
    count(ttft_ms)                                         AS samples
FROM calls
WHERE ts >= :'period_from'::timestamptz
  AND ts <  :'period_to'::timestamptz
GROUP BY provider
ORDER BY provider;

-- Q5: Расход за период по валютам. cost_currency задаётся в конфигурации
-- каждого провайдера.
SELECT
    provider,
    cost_currency,
    sum(cost_reported)                                  AS cost_total,
    count(*) FILTER (WHERE cost_reported IS NOT NULL)    AS priced_calls
FROM calls
WHERE ts >= :'period_from'::timestamptz
  AND ts <  :'period_to'::timestamptz
GROUP BY provider, cost_currency
ORDER BY provider, cost_currency;

-- Q6: Стоимость на успешный запрос (cost / успешные) — дешёвый, но часто
-- падающий роутер обходится дороже номинала. Числитель — ВЕСЬ учтённый
-- расход за окно, по всем outcome, а не только по 'ok': за упавший, но уже
-- оплаченный вызов (модель уже сгенерировала ответ, а стрим оборвался, или
-- пришёл 500 после того как провайдер потратил токены) всё равно платишь,
-- и эта трата должна быть размазана по успехам, которые она не купила —
-- иначе именно этого и не видно: дешёвый, но часто падающий роутер
-- выглядит дешевле, чем есть на самом деле.
--
-- Знаменатель — ТОЛЬКО успехи с известной стоимостью (cost_reported IS NOT
-- NULL), а не все успехи: успех, для которого роутер вообще не сообщил
-- cost (или парсинг ответа упёрся в лимит буфера — см. internal/proxy/
-- tap.go), ничего не говорит о стоимости самого себя, и его присутствие в
-- знаменателе тянет цифру к нулю тем сильнее, чем таких успехов больше —
-- один успех по 1.0 и девять без цены раньше давали 0.1 на успех, хотя
-- истинная стоимость этих девяти неизвестна. cost_coverage — доля успехов,
-- по которым вообще есть цена (priced/success); если она мала, cost_per_
-- success верен, но описывает лишь часть трафика. Если ни один успех не
-- имеет цены, cost_per_success — NULL (не 0 — 0 читалось бы как «бесплатно»).
SELECT
    provider,
    cost_currency,
    count(*) FILTER (WHERE outcome = 'ok')                              AS success_count,
    count(*) FILTER (WHERE outcome = 'ok'
                       AND cost_reported IS NOT NULL)                   AS priced_success_count,
    round(
        100.0 * count(*) FILTER (WHERE outcome = 'ok' AND cost_reported IS NOT NULL)
        / NULLIF(count(*) FILTER (WHERE outcome = 'ok'), 0),
    1)                                                                   AS cost_coverage_pct,
    sum(cost_reported)
        / NULLIF(count(*) FILTER (WHERE outcome = 'ok'
                                     AND cost_reported IS NOT NULL), 0)  AS cost_per_priced_success
FROM calls
WHERE ts >= :'period_from'::timestamptz
  AND ts <  :'period_to'::timestamptz
GROUP BY provider, cost_currency
ORDER BY provider, cost_currency;

-- Q7: Та же сводка (Q1), понедельно и помесячно — видна деградация во
-- времени, а не только моментальный снимок. Та же популяция, что и в Q1
-- (surface IN ('chat','messages'), parsed=true) — см. комментарий там.
SELECT
    provider,
    date_trunc('week', ts)                                      AS week,
    count(*)                                                    AS total,
    round(
        1000.0 * count(*) FILTER (
            WHERE (
                      outcome IN ('upstream_error', 'timeout', 'stream_broken')
                  AND coalesce(error_class, '') <> 'bad_request'
                  )
               OR (outcome = 'client_abort' AND ttft_ms IS NULL)
        ) / NULLIF(count(*), 0),
    1)                                                           AS failures_per_1000
FROM calls
WHERE ts >= :'period_from'::timestamptz
  AND ts <  :'period_to'::timestamptz
  AND surface IN ('chat', 'messages')
  AND NOT unparsed
  AND NOT peek_truncated
GROUP BY provider, week
ORDER BY provider, week;

SELECT
    provider,
    date_trunc('month', ts)                                     AS month,
    count(*)                                                    AS total,
    round(
        1000.0 * count(*) FILTER (
            WHERE (
                      outcome IN ('upstream_error', 'timeout', 'stream_broken')
                  AND coalesce(error_class, '') <> 'bad_request'
                  )
               OR (outcome = 'client_abort' AND ttft_ms IS NULL)
        ) / NULLIF(count(*), 0),
    1)                                                           AS failures_per_1000
FROM calls
WHERE ts >= :'period_from'::timestamptz
  AND ts <  :'period_to'::timestamptz
  AND surface IN ('chat', 'messages')
  AND NOT unparsed
  AND NOT peek_truncated
GROUP BY provider, month
ORDER BY provider, month;

-- Доля оборванных потоков (stream_broken) от всех вызовов.
SELECT
    provider,
    count(*) FILTER (WHERE outcome = 'stream_broken')                       AS stream_broken,
    count(*)                                                                AS total,
    round(100.0 * count(*) FILTER (WHERE outcome = 'stream_broken')
        / NULLIF(count(*), 0), 2)                                            AS stream_broken_pct
FROM calls
WHERE ts >= :'period_from'::timestamptz
  AND ts <  :'period_to'::timestamptz
GROUP BY provider
ORDER BY provider;

-- =====================================================================
-- 9.2 Диагностический вопрос: наблюдательная сводка по моделям.
-- НЕ контролируемое сравнение — провайдер выбирается вызывающей стороной,
-- поэтому у разных роутеров на одной модели разные промпты, конкурентность
-- и время суток; разница может быть вкладом этих факторов, а не роутера.
-- Годится как сигнал "сходить посмотреть", не как доказательство.
-- =====================================================================

-- Q8: Error rate и p95 TTFT рядом, по модели и провайдеру.
-- Популяция ограничена ТЕМ ЖЕ предикатом наблюдаемости, что и закупочный
-- Q1 (surface IN ('chat','messages'), NOT unparsed, NOT peek_truncated):
-- без него сюда попадали строки с unparsed=true (сжатый Content-Encoding
-- принудительно даёт outcome='ok' — см. internal/proxy/tap.go) и
-- peek_truncated=true (ненадёжные model/stream), так что роутер,
-- сжимающий свои ответы, показывал бы ноль отказов независимо от
-- реального поведения — это как раз переворачивает то сравнение, ради
-- которого существует эта панель. Сама сводка остаётся наблюдательной
-- (см. заголовок раздела), просто больше не загрязнена ненаблюдаемыми
-- строками.
SELECT
    model,
    provider,
    count(*)                                                    AS total,
    round(
        1000.0 * count(*) FILTER (
            WHERE (
                      outcome IN ('upstream_error', 'timeout', 'stream_broken')
                  AND coalesce(error_class, '') <> 'bad_request'
                  )
               OR (outcome = 'client_abort' AND ttft_ms IS NULL)
        ) / NULLIF(count(*), 0),
    1)                                                           AS failures_per_1000,
    percentile_disc(0.95) WITHIN GROUP (ORDER BY ttft_ms)        AS ttft_p95_ms
FROM calls
WHERE ts >= :'period_from'::timestamptz
  AND ts <  :'period_to'::timestamptz
  AND surface IN ('chat', 'messages')
  AND NOT unparsed
  AND NOT peek_truncated
  AND model <> ''
GROUP BY model, provider
ORDER BY model, provider;

-- =====================================================================
-- Репрезентативность метрики отказов (Q1/Q7). Три разных
-- способа, которыми строка выпадает из популяции failures_per_1000:
-- поверхность не разбирается вовсе (surface='other'), тело ответа не было
-- разобрано (unparsed — сжатый Content-Encoding), или model/stream не
-- определились в пределах окна разбора запроса (peek_truncated). Такие
-- строки остаются в calls и исключаются из расчёта метрики отказов.
-- =====================================================================

-- Q9: Доля неразобранных поверхностей.
SELECT
    surface,
    count(*)                                              AS total,
    round(100.0 * count(*) / sum(count(*)) OVER (), 2)    AS pct_of_all_traffic
FROM calls
WHERE ts >= :'period_from'::timestamptz
  AND ts <  :'period_to'::timestamptz
GROUP BY surface
ORDER BY total DESC;

-- Q9b: Доля unparsed и peek_truncated (в пределах surface IN ('chat',
-- 'messages') — на 'other' они не добавляют новой информации сверх Q9).
SELECT
    round(100.0 * count(*) FILTER (WHERE unparsed) / NULLIF(count(*), 0), 2)
        AS pct_unparsed,
    round(100.0 * count(*) FILTER (WHERE peek_truncated) / NULLIF(count(*), 0), 2)
        AS pct_peek_truncated
FROM calls
WHERE ts >= :'period_from'::timestamptz
  AND ts <  :'period_to'::timestamptz
  AND surface IN ('chat', 'messages');

-- =====================================================================
-- Раздел 8: телеметрия — at-most-once с наблюдаемой потерей.
-- proxy_health хранит периодические снимки dropped_events_total
-- (см. internal/store/migrations/002_proxy_health.sql) и
-- fallback_events_total (internal/store/migrations/003_fallback_counter.sql);
-- без этих цифр "отказов на 1000" выглядит достовернее, чем есть.
-- fallback_events_total — не то же самое, что dropped: событие,
-- дозаписанное в JSONL-фолбэк, не потеряно с точки зрения процесса
-- (append успешен), но этот файл никогда не вычитывается обратно в БД
-- (см. README, «Известные ограничения») — так что до ручной загрузки
-- файла строка так же отсутствует в calls, как и настоящая потеря.
-- =====================================================================

-- Q10: Динамика dropped_events_total и fallback_events_total за период
-- (последний снимок каждого часа, чтобы не тащить снимок на снимок).
SELECT
    date_trunc('hour', ts) AS hour,
    max(dropped_events_total) AS dropped_events_total,
    max(fallback_events_total) AS fallback_events_total
FROM proxy_health
WHERE ts >= :'period_from'::timestamptz
  AND ts <  :'period_to'::timestamptz
GROUP BY hour
ORDER BY hour;
