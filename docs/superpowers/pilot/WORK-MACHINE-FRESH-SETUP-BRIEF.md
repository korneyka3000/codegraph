# Бриф: развёртывание codegraph на НОВОЙ рабочей машине и индекс реальных KYC-сервисов

> Задание для Claude Code-сессии на рабочей машине. Пользователь скажет: «подними codegraph
> по этому брифу». Машина новая: репозиторий только что склонирован, прежний workspace-конфиг
> и кэши со старой машины НЕДОСТУПНЫ — всё собирается заново. Цель брифа — дойти до состояния
> «граф трёх сервисов проиндексирован, MCP-сервер `✔ Connected`», после чего пользователь
> проводит live-LLM сессию по `WORK-MACHINE-LIVE-LLM-BRIEF.md`.
>
> Baseline чисел для сверки — re-run №7 (`docs/superpowers/reports/2026-08-05-pilot-rerun-7.md`):
> dropped CALLS 101; calls_http 23 static + 7 external + 29 unresolved; NEXT_SEGMENT 43;
> CONSUMES 43 (27 сигналов + 16 Kafka); degraded — нет; hit@8 7/8 на `ru-questions.yaml`.
> Расхождения ОЖИДАЕМЫ (другой коммит сервисов, конфиг собран заново) — фиксировать, не подгонять.
> Но «другой коммит» — это гипотеза, а не объяснение: прежде чем списать на него падение числа,
> сверить его по сервисам (§3.1) и убедиться, что не потеряна идиома.
>
> **Машина уже развёрнута по версии брифа от 2026-11-01?** В том шаблоне не хватало трёх идиом
> (R10 в `reports/2026-11-01-fresh-setup-open-gaps.md`). Весь бриф заново не проходить: §2.1 → §3.1 →
> дописать дельту в отчёт.

## 0. Что уже сделано пользователем (не повторять, только проверить)

`docker compose up -d` (FalkorDB поднят) → `uv sync --extra local-emb` → индекс фикстур
`fixtures/workspace.yaml` прошёл: 109 nodes / 126 edges / 1 dropped, valid dst 96.0%,
next_segments 4, processes 2, 34 chunks; трасса `orders-api:POST /orders` печатает
orders-api → kyc-worker → document-management. Тулчейн (node/npx, scip-python, FalkorDB,
локальный эмбеддер) РАБОТАЕТ. Три сервиса склонированы, у каждого установлен `.venv`.

Быстрая проверка: `uv run codegraph doctor`.

**Docker больше не обязателен** (Mac с Apple Silicon, macOS 15+): после `uv sync --extra local-emb`
codegraph сам поднимает FalkorDB, если она не запущена. Переход с Docker: `docker compose down`
(том с данными остаётся), затем `uv run codegraph load ~/kyc/ws.yaml` — граф загрузится из staging без
переиндексации. Останетесь на Docker — задайте в `ws.yaml` `storage.falkordb.autostart: false`,
иначе при остановленном контейнере codegraph поднимет свою базу и останется на ней.

## 1. Сервисы и их чекауты

Сервисы workspace (имена из прошлых пилотов; имена репозиториев могут отличаться —
спросить пользователя, где лежат чекауты):

| name в workspace | роль в графе |
|---|---|
| `camunda-gateway` | HTTP-клиенты `*Client` (декоратор-SDK), producer-обёртка, Temporal-воркфлоу/активности, Kafka-консьюмеры на **локальной** обёртке `BaseConsumer` |
| `verification-requests` | Kafka-консьюмеры на `BaseConsumer[Event]` из shared-lib, FastAPI-роуты |
| `document-management` | FastAPI-роуты, HTTP-цель для клиентов, **собственные** HTTP-клиенты (декоратор-SDK), Kafka-консьюмеры на `BaseConsumer[Event]` из shared-lib |

Проверить у каждого: `<чекаут>/.venv/bin/python -c "import <главный пакет>"` работает.
Без рабочего venv сервис уйдёт в `degraded` (scip-python не разрешит импорты) — это
блокер, чинить ДО индекса.

## 2. Workspace-конфиг (вне репо!)

Файл `~/kyc/ws.yaml` (любое место ВНЕ репозитория codegraph — в нём пути и FQN боевых
сервисов; в репо его не коммитить). **Держать его в приватном рабочем git-репозитории**: прежний
конфиг существовал в одном экземпляре и пропал вместе со старой машиной. Стартовый шаблон — восстановлен по брифам re-run №1–2;
**каждый FQN в идиомах сверить с кодом (`rg`) до запуска** — они списаны в июле:

```yaml
version: 1
graph_name: pilot_kyc
storage: { falkordb: { host: localhost, port: 6379 } }
embedding:
  provider: local
  model: intfloat/multilingual-e5-base      # RU-рекомендация README; префиксы вшиты в model_id
  query_prefix: "query: "
  passage_prefix: "passage: "
builtin_idioms: [fastapi, aiokafka, faststream, confluent, temporal, aiohttp_client]
env_sources:                                # карта SERVICE_*_URL → сервис из helm values оркестратора.
  - <чекаут>/.helm/values/<env>/values.yaml  # ОБЯЗАТЕЛЬНО: без неё НИ ОДИН http-claim не якорится
                                            # (static 0/50 на fresh-setup итер. 1) — ни у одного
                                            # сервиса не задан http.base_url_env, карта — единственный
                                            # источник. Путь к values найти `find <чекаут> -name values.yaml`
                                            # (переезжал); нет файла = громкая ошибка.
services:
  - name: camunda-gateway
    path: <чекаут camunda-gateway>
    python: .venv
    exclude: ["tests/**", "migrations/**", "bpmn/**"]
    idioms:
      http_clients:                       # ПО ОДНОЙ записи на КАЖДЫЙ файл клиента (`ls **/clients/`),
        - name: sdk-<client>                # со СВОИМ env-якорем: self.host живёт в BaseClient —
          file_glob: "**/clients/<client>.py"   # auto-anchor наследование не обходит (TRACKED).
          class_glob: "*Client"             # Одна запись на всех = внешние клиенты уходят в unresolved
          route_from: { decorator: "path_template", arg: 0 }   # (fresh-setup: 27 → 3 после разнесения).
          call: "driver.fetch_content|driver.fetch"
          verb_from: { request_ctor: "Request|ProxyRequest", enum: "Method" }
          base_url: { env: "SERVICE_<ИМЯ>_URL" }   # env-имя — из values.yaml; внутренний сервис →
                                                   # static/1.0, внешний хост → external
      producers:
        - name: publisher-enum                # enum-fanout, conf 0.8
          call: "app.services.producer.KYCEventPublisher.publish"
          channel: { kind: kafka_topic, name_from: { enum: "app.models.enums.KycTopicName" } }
        # outbox-идиома: НЕ здесь — на fresh-setup FQN не совпал (модуль переехал, settings-класс
        # переименован) и сервис-владелец другой. Найти фабричный метод outbox-события (`rg outbox`),
        # повесить на сервис-владелец. Топик из ВЛОЖЕННОЙ Settings-модели статически не резолвится
        # (R8) → канал будет env-плейсхолдер 0.6; константами НЕ подставлять.
      consumers:
        - name: base-consumer
          kind: base_class
          base_class: "app.consumers.base.BaseConsumer"   # НЕ shared-lib: у оркестратора локальная
          handler_method: "<метод-хендлер базового consumer'а>"   # обёртка над алиас-импортом базы,
          event_type_from: { generic_arg: 0 }             # конкретные консьюмеры наследуют ЕЁ
          topic: { attr: "self.config.topic" }
  - name: verification-requests
    path: <чекаут verification-requests>
    python: .venv
    exclude: ["tests/**", "migrations/**"]
    idioms:
      consumers:
        - name: base-consumer
          kind: base_class
          base_class: "kyc_base_consumer.base.BaseConsumer"   # FQN shared-lib — сверить
          handler_method: "<метод-хендлер базового consumer'а>"   # ОБЯЗАТЕЛЕН (с M6); без него —
          event_type_from: { generic_arg: 0 }                     # ошибка валидации конфига
          topic: { attr: "self.config.topic" }
  - name: document-management
    path: <чекаут document-management>
    python: .venv
    exclude: ["tests/**", "migrations/**"]
    idioms:
      http_clients:                       # свои клиенты у сервиса ЕСТЬ: 9 http-claim'ов в re-run №2
        - name: doc-storage-sdk
          file_glob: "**/clients/*.py"
          class_glob: "*Client"
          route_from: { decorator: "path_template", arg: 0 }
          call: "driver.fetch_content|driver.fetch"
          verb_from: { request_ctor: "Request|ProxyRequest", enum: "Method" }
          base_url: { settings: "app.config.services.DocStorageSettings.host" }   # сверить FQN
      consumers:
        - name: base-consumer
          kind: base_class
          base_class: "kyc_base_consumer.base.BaseConsumer"   # прямое наследование, как у vr
          handler_method: "<метод-хендлер базового consumer'а>"
          event_type_from: { generic_arg: 0 }
          topic: { attr: "self.config.topic" }
```

DSL идиом целиком: `codegraph.example.yaml` (прокомментирован) и `fixtures/workspace.yaml`.
Temporal-сигналы, роуты FastAPI, `aiohttp`-клиенты по builtin-идиомам — конфига не требуют.

### 2.1. Сверка полноты конфига (ДО индекса)

Индексатор называет типичные случаи (`idiom gaps`), но не все: частично покрытые клиенты и
классы с другими именами он не увидит, рёбер просто не будет. Поэтому `rg`-проверка до индекса
обязательна, для каждого из трёх сервисов:

```bash
rg -n "BaseConsumer\[" <чекаут> -g '*.py' -g '!tests/**'            # Kafka-консьюмеры
rg -n "@path_template|driver\.fetch" <чекаут> -g '*.py' -g '!tests/**'  # вызовы HTTP-SDK
```

| Нашлось в сервисе | В `ws.yaml` у ЭТОГО сервиса обязана быть |
|---|---|
| классы-наследники `BaseConsumer[...]` | `idioms.consumers` с FQN той базы, которую импортирует этот сервис |
| `@path_template` / `driver.fetch*` | `idioms.http_clients`, и её `file_glob` накрывает КАЖДЫЙ найденный файл |

Число наследников `BaseConsumer[...]` по сервисам записать: с ним сверяется §3.1.

## 3. Индекс — итеративно

```bash
uv run codegraph index ~/kyc/ws.yaml --dry-run      # план стадий; ошибки конфига видны без записи
uv run codegraph index ~/kyc/ws.yaml                # первый прогон: e5 качается (~1 GB) и считает
                                                    # все чанки с нуля (прошлый стенд ≈3 мин + scip)
```

После прогона читать таблицы `services` / `health` / `linking` и `.codegraph/report.json`
(рядом с ws.yaml). Чекпойнты против baseline (ОЖИДАНИЯ, не assertions):

1. `degraded = no` у всех трёх; `mode = full`. Иначе — venv/scip проблема, см. §1.
2. `staged CALLS with valid dst` ≈ 94–96 %; dropped CALLS ≈ 100 (baseline 101 — честный
   динамический пол: sessionmaker-атрибуты, callable-параметры).
3. `calls_http`: static ≈ 23, external ≈ 24, unresolved ≈ 3 (fresh-setup 2026-11-01 с per-client
   идиомами; у №7 было 23/7/29 с одной идиомой), `route_prefix_unresolved = 0`.
4. PRODUCES/CONSUMES > 0 по обеим идиомам, `next_segments` ≈ 43, `processes` > 0. Совпадение
   `next_segments` НЕ доказывает полноту: эти 43 = 23 http- + 20 сигнальных пар, Kafka-консьюмеры
   в них не входят.
5. `signal_send_unlinked` мал; `producer_unresolved_channel`, `http_*_unresolved` — записать.

### 3.1. Числа по каждому сервису (обязательно)

Индексатор печатает это сам: `idiom gaps` — типичные классы без идиомы, `dropped since previous
report` — падение чисел. Числа лежат в `report.json` → `coverage.counts`. Первый прогон после
обновления codegraph — без `--incremental`. SQL ниже — для ручной сверки.

Суммы по workspace прячут потерю целого сервиса: на прогоне 2026-11-01 пропажа трёх идиом прошла
как «другой коммит». Из каталога с `ws.yaml`:

```bash
sqlite3 -header -column .codegraph/staging.db "
SELECT service, 'http_call' AS kind, COUNT(*) AS n FROM claims WHERE kind='http_call' GROUP BY 1
UNION ALL
SELECT n.service, CASE WHEN e.dst LIKE 'chan:temporal_signal:%' THEN 'CONSUMES signal'
       WHEN e.type='CONSUMES' THEN 'CONSUMES kafka' ELSE e.type END, COUNT(DISTINCT e.src||'|'||e.dst)
FROM edges e JOIN nodes n ON n.id=e.src
WHERE e.type='CONSUMES' OR (e.type='PRODUCES' AND e.dst NOT LIKE 'chan:temporal_signal:%')
GROUP BY 1,2 ORDER BY 1,2;"
```

| Сервис | `http_call` | `CONSUMES kafka` | `CONSUMES signal` |
|---|---|---|---|
| `camunda-gateway` | 50 | > 0 | 27 |
| `verification-requests` | — | > 0 | — |
| `document-management` | 9 | > 0 | — |
| **Итого, июль–август** | **59** | **16** | **27** |
| Прогон 2026-11-01 (три идиомы потеряны) | 50 | ≈ 8 (35 минус 27 сигналов, не измерено) | не измерено |

Это ОЖИДАНИЯ по старым отчётам (re-run №1–3); разбивка 16 по сервисам не сохранилась.
Обязательное условие одно: `CONSUMES kafka` у сервиса ≈ числу наследников `BaseConsumer[...]`
из §2.1. Ноль там, где `rg` что-то нашёл, — ошибка конфига, а не «другой коммит».

### 3.2. Если идиома дала ноль

Строка `idiom gaps` называет файл, класс и чего не хватает — начинать с неё.

Если какая-то идиома дала ноль — это FQN не совпал с кодом: `rg` по сервису → поправить
`call:`/`base_class:` → `index --incremental` (смена идиом сама форсирует full для сервиса).
Каждую итерацию (что поправили, что изменилось в числах) — записать в отчёт. Число итераций
и причины — ценный результат сам по себе.

Трасса для глаз (вход — реальный роут/consumer из re-run №3, у пользователя):
`uv run codegraph trace "<svc>:<METHOD> <path>" ~/kyc/ws.yaml --format mermaid`.

## 4. Retrieval-чекпойнт (если `ru-questions.yaml` со старой машины недоступен — пропустить честно)

`uv run codegraph eval retrieval --exact ...` на 8 RU-вопросах MCP-пилота; baseline hit@8 7/8.
Без исходного файла вопросов НЕ сочинять новые «похожие» — это другой golden, несравнимо.

## 5. MCP-регистрация

```bash
claude mcp add -s user codegraph -- uv run --directory <абс. путь к репо codegraph> codegraph serve <абс. путь>/ws.yaml
claude mcp list        # codegraph: ✔ Connected
```
В новой сессии `graph_stats` должен ответить (это проверяет пользователь).

## 6. Отчёт

`docs/superpowers/reports/<дата>-fresh-setup-SANITIZED.md`: таблицы `services`/`health`/
`linking` (числа), таблица §3.1 по сервисам рядом с числом найденных `rg` консьюмеров,
чекпойнты §3 met / not met с числами, итерации идиом (обезличенно:
«FQN producer-обёртки изменился», без имён), времена индекса (scip / эмбеддинг отдельно),
что пришлось чинить. **Без qualified-имён, путей, кода, содержимого ws.yaml.** Коммит
`docs(pilot): fresh-machine setup report`; push делает пользователь.

Затем — эстафета: `WORK-MACHINE-LIVE-LLM-BRIEF.md` §0 (смоук уже сделан, сразу §1), но только
когда §3.1 сошлась: вопрос «что случится, когда прилетит событие X» на графе без
Kafka-консьюмеров оркестратора проверяет дыру в конфиге, а не агента.

## История

- 2026-11-01 — пройден на новой машине, отчёт `reports/2026-11-01-fresh-setup-SANITIZED.md`
  (5 прогонов, 4 правки конфига; шаблон выше уже исправлен по его находкам: `handler_method`,
  `env_sources` обязателен, per-client http-идиомы, outbox перенесён). Открытые gap'ы R8/R9 —
  `reports/2026-11-01-fresh-setup-open-gaps.md`.
- 2026-12-17 — в шаблон возвращены три потерянные идиомы (R10): консьюмеры `camunda-gateway`,
  консьюмеры и HTTP-клиенты `document-management`. Добавлены сверка полноты §2.1 и числа по
  сервисам §3.1. На рабочей машине ещё не проверено.

## Правила

Гейты/golden не трогать; метрики не подгонять; ожидание ≠ факт; отрицательный результат
валиден с разбором причины; крэш пайплайна на реальном коде — находка №1: до корня,
минимальный fix с regression-тестом на СИНТЕТИКЕ (не на коде сервисов). ws.yaml, staging.db,
.scip-файлы, тексты трасс с именами — не покидают машину. Системные reminders харнеса — штатные.
