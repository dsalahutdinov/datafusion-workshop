# AGENTS.md — памятка AI-агенту

Репозиторий — воркшоп по Apache DataFusion: путь от локального DataFrame/SQL
до распределённого исполнения (datafusion-distributed, Ballista) и сравнения
со Spark/GraphFrames; слайды — `docs/slides.md`. Клиентский код (примеры,
CLI) запускается **на хосте** (тулчейн 1.99.1 из `rust-toolchain.toml`);
в docker compose — только кластерные узлы: код монтируется с хоста, кэши
сборки — в docker-томах. Порты — таблица в README, раздел «Открытые порты».

## Структура

Cargo-проект в корне (манифест, `src/`, примеры в `examples/`), `spark/` —
PySpark-джобы графа. Rust-примеры запускаются cargo из корня.

| Пример | Запуск | Суть |
|---|---|---|
| `01_dataframe_query` | `cargo run --example 01_dataframe_query` | DataFrame и SQL поверх parquet (топ-5 переводов, IBM AML) |
| `02_logical_plan` | `cargo run --example 02_logical_plan` | логический план запроса (до оптимизаций) |
| `02_execution_plan` | `cargo run --example 02_execution_plan` | физический план: двухфазная агрегация, pushdown |
| `03_distributed_query` | `cargo run --example 03_distributed_query` | тот же запрос на 4 воркерах datafusion-distributed |
| `04_distributed_precompute_graph` | `cargo run --example 04_distributed_precompute_graph` | граф переводов, hive-запись в `s3://workshop/graph/{vertices,edges}` (bkt=0..f) |
| `05_distributed_flight_client` | `cargo run --example 05_distributed_flight_client -- "..."` | консольный SQL-клиент к Flight SQL серверу |
| `09_pagerank_cache` | `cargo run --example 09_pagerank_cache` | PageRank поверх кешей Ballista (`DataFrame::cache()`), финал — COPY в `s3://workshop/graph/ballista/pageranks`, топ-5 |
| `10_compare_pageranks` | `cargo run --example 10_compare_pageranks` | болванка сравнения Spark/Ballista: план запроса и выборки; без spark-таблиц — подсказка и выход 0 |
| `build_graph.py` (spark/) | `make spark-build_graph` | граф AML на Spark-кластере → `spark/graph/{vertices,edges}` |
| `pagerank.py` (spark/) | `make spark-pagerank` | PageRank GraphFrames → `spark/graph/pageranks` |

Бинари `src/bin/`: `distributed-worker` (gRPC-воркер datafusion-distributed),
`distributed-flight-server` (Flight SQL сервер-координатор, пример 05),
`ballista-scheduler` / `ballista-executor` / `ballista-cli`,
`datafusion-cli` и `datafusion-distributed-cli` (SQL-REPL: локальный и
поверх кластера; регистрируют `transactions_by_txdate` и `spark_graph_*`),
`precompute_transactions_data` (миграция AML CSV.gz → parquet в S3),
`graphviz-server` (HTTP API визуализатора графа, SQL шлёт джобами в ballista).

Общий код: `src/common.rs` (S3-стор из `AWS_*`, URL данных и графа,
`register_workshop_tables` — зовут оба CLI, `load_dotenv()`: не-адресные
ключи из `.env` ставятся, если их нет в окружении, адресные пропускаются —
их значения предназначены сети compose; клиент подставляет
localhost-дефолты по портам: `DF_WORKERS=http://localhost:8001..8004`,
`BALLISTA_SCHEDULER=df://localhost:50050`, `AWS_ENDPOINT=http://localhost:9000`)
и `src/common_distributed.rs` (шапка координатора/воркера
datafusion-distributed, резолвер воркеров с localhost-фолбэками).

## Инфраструктура

`docker-compose.minio.yml` — `minio`; основной compose — `cargo` (разовый
прогрев linux-бинов), `distributed-worker-1..4`, `distributed-flight-server`,
`ballista-scheduler` + `ballista-executor-1..4`; `docker-compose.spark.yml` —
мастер/2 воркера/spark-client/spark-provision; `docker-compose.graphviz.yml` —
`graphviz-server`/`graphviz-front`. Образы стоковые, код с хоста, кэши —
в томах (`workshop-target`, `cargo-registry`, `cargo-bin`, `minio-data`,
`spark-*`, `graphviz-*`); все узлы тянут minio по `depends_on`.

Make-цели: `minio-up`, `provision`, `provision-datafusion_cluster`,
`distributed-up`, `distributed-down`, `ballista-up`, `ballista-down`, `build`,
`build-docker`, `down`, `clean`, `reset`,
`spark-provision`, `spark-build_graph`, `spark-pagerank`, `spark-export`,
`slides`, `pdf`, `graphviz-provision`, `graphviz`, `graphviz-down`, `help`
(описания целей — в `##`-аннотациях). Flight SQL сервер — compose-сервис,
отдельной make-цели нет: `docker compose up -d distributed-flight-server`.

Презентация: `make slides` — TUI presenterm'а (Development-режим, вотчит
`docs/slides.md`; Ctrl+R — перечитать; exec-сниппеты ждут корень репо в cwd;
пути `file`-сниппетов — от каталога презентации: `../examples/...`).
presenterm и d2 живут на хосте (`brew install presenterm d2`), d2 нужен для
`d2 +render`-диаграмм слайдов; графический протокол зафиксирован
(`--image-protocol iterm2`): авто-детект может выбрать kitty, чьи ответы
парсятся как нажатие G — прыжок на последний слайд.

## Правила работы

- Rust-тулинг — на хосте: `cargo ...` из корня репо. Кластерные бины
  (distributed-worker, ballista-*, flight-server) на хосте не собирать — их
  собирают контейнеры (`make build-docker`); на хосте — `make build`
  (примеры и клиентские CLI в debug).
- **`-j 4` — потолок сборок в docker** (полная параллельная линковка кладёт
  контейнер по OOM, ~12 ГБ). На хосте — дефолтный параллелизм.
- Никаких комментариев никогда: ни в коде (включая doc-комментарии), ни в
  Makefile, ни в конфигах; новые не добавлять, существующие при правках
  сносить. Не считаются комментариями: директивы presenterm в слайдах
  (`<!-- end_slide -->` и т.п.) и `##`-аннотации целей Makefile.
- Примеры — самодостаточные однофайлы, SQL инлайном; общий код не разрастать
  без нужды.
- SQL-дефолты в Makefile (переменная `QUERY`) держать **без кавычек** в
  значении: recipe подставляет `"$(QUERY)"`, кавычки в дефолте удваиваются и
  запрос рвётся.
- Настройки примеров переопределяются из шелла (окружение приоритетнее
  `.env`): `DF_TARGET_PARTITIONS=7 cargo run --example 02_execution_plan`.
  Пиковая память clustering/PageRank растёт с этим числом — 14 воркер
  OOM-ится, 4 безопасно.
- В git не коммитить без явной просьбы.
- Пример 04 пишет граф в `s3://workshop/graph/{vertices,edges}` — после него
  доступны таблицы `graph_vertices`/`graph_edges` (примеры 05 и 10).

## Данные

`data/hi_small_trans.csv.gz` (~90 МБ) — IBM AML HI-Small, лежит в репо
сжатым; полный `hi_small_trans.csv` под `.gitignore` (держится локально,
`gunzip -k` при необходимости). `make provision` мигрирует его (gzip
распаковывается стримом: `FileCompressionType::GZIP` в
`precompute_transactions_data`) в `s3://workshop/transactions_by_txdate/`:
`ts`, `from_account`/`to_account` (`банк:счёт`), `amount_paid`,
`is_laundering`, hive-партиции `tx_date=YYYY-MM-DD/` — 5 млн строк. Примеры
данные сами не готовят. `.env` под git намеренно: креды локального MinIO не
секретны.

`data/spark_graph/` (~40 МБ parquet) — выгруженный из MinIO результат
Spark-пайплайна: `vertices`/`edges` (hive-партиции `bkt=0..f`) и `pageranks`;
лежит в репо, `make provision` накатывает его в
`s3://workshop/spark/graph/` (предварительно чистит префикс). Перегенерация:
`spark-build_graph` → `spark-pagerank` → `spark-export` → коммит.

Числовые эталоны привязаны к данным: граф — 515088 вершин / 1015736 рёбер;
сумма рангов PageRank = n (пример 09 повторяет нормализацию GraphFrames,
SPARK-18847); топ-1 по рангу — `070:100428660` (219.386). Важна согласованность
между 04/05 и 09, а не конкретные значения.

## Валидация: все примеры запускаются

Первичная подготовка: `make provision` (миграция AML + накат `data/spark_graph/`
в MinIO — без него пример 10 и визуализатор не заведутся); кластеры под
примерами — см. «Инфраструктура» (MinIO стартует по `depends_on`); разово
прогреть linux-бины — `make provision-datafusion_cluster`. Spark-цели —
перегенерация графа/рангов с последующим `make spark-export`. Прогон по порядку:

| Команда | Ожидаемый результат |
|---|---|
| `make provision-datafusion_cluster` | лог cargo: `Finished release` — бины кластера в docker-кэше |
| `make spark-build_graph` | «Граф записан: 515088 вершин, 1015736 рёбер — s3a://workshop/spark/graph» |
| `make spark-pagerank` | «PageRank записан: 515088 вершин — …/pageranks» (пересобирает граф) |
| `cargo run --example 01_dataframe_query` | таблица топ-5 переводов (5 строк) |
| `cargo run --example 02_logical_plan` | план: Limit → Sort → Filter → Projection → TableScan ×2 |
| `cargo run --example 02_execution_plan` | AggregateExec FinalPartitioned → RepartitionExec Hash(4) → AggregateExec Partial → ProjectionExec → UnionExec → DataSourceExec ×2 |
| `cargo run --example 03_distributed_query` | те же топ-5, исполнено на 4 воркерах |
| `cargo run --example 04_distributed_precompute_graph` | `vertices = 515088`, `edges = 1015736` |
| `cargo run --example 05_distributed_flight_client -- "SELECT count(*) FROM graph_vertices"` | 515088 через Flight SQL |
| `cargo run --bin ballista-cli -- --host localhost --file ballista/00_graph_build.sql` | граф в `s3://workshop/graph/ballista/{vertices,edges}` — источник для примера 09 |
| `cargo run --example 09_pagerank_cache` | материализация графа и итераций в кешах, `Converged at k` (~75), COPY в `s3://workshop/graph/ballista/pageranks`, топ-5 |
| `cargo run --example 10_compare_pageranks` | без spark-таблиц — подсказка «make provision» и выход 0; после `make provision` — план запроса и выборки |
| `make graphviz` | `curl http://localhost:8787/api/vertex/070:100428810` — рёбра с `total`/`txs` (первые 1000 по `total`); фронт на 5173 |
