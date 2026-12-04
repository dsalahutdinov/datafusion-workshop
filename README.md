# DataFusion Workshop

Практический воркшоп по [Apache DataFusion](https://datafusion.apache.org/) —
query engine на Rust поверх Apache Arrow: путь от локального DataFrame/SQL
через распределённое исполнение (datafusion-distributed, Ballista) до
сравнения со Spark/GraphFrames. Презентация — `docs/slides.md` (`make slides`).

Версии: `datafusion 56.0.0` с crates.io, мажор выровнен с `ballista 56.0.0`
(планировщик отвергает клиентов другой мажорной версии).

## Быстрый старт

Клиентский код (примеры, CLI) запускается **на хосте** — cargo возьмёт
пиннутый тулчейн из `rust-toolchain.toml` (1.99.1; rustup скачает при первом
запуске). Кластерные узлы живут в docker compose: код монтируется с хоста,
кэши сборки — в docker-томах. Данные готовит только `make provision`
(миграция AML CSV → parquet + накат готового графа в MinIO, ~минута) —
примеры сами их не готовят.

```bash
make provision                # MinIO + бакет + миграция AML CSV.gz -> parquet + накат spark-графа (один раз)

cargo run --example 01_dataframe_query                    # DataFrame и SQL поверх parquet (топ-5 переводов)
cargo run --example 02_logical_plan                       # логический план (до оптимизаций)
cargo run --example 02_execution_plan                     # физический план (как запрос исполняется)
cargo run --release --example 03_distributed_query        # тот же запрос на 4 воркерах datafusion-distributed
cargo run --release --example 04_distributed_precompute_graph  # граф AML + hive-запись в S3
cargo run --release --example 05_distributed_flight_client -- "SELECT 1"  # клиент Flight SQL
cargo run --release --example 09_pagerank_cache           # PageRank на Ballista поверх DataFrame::cache()
cargo run --release --example 10_compare_pageranks        # болванка сравнения рангов Spark и Ballista
```

Распределённые примеры требуют кластеры (MinIO каждый тянет по `depends_on`):

```bash
make distributed-up                                  # 4 воркера datafusion-distributed (03, 04)
make ballista-up                                     # Ballista: планировщик + 4 исполнителя (09, 10)
docker compose up -d distributed-flight-server       # Flight SQL сервер (05)
make provision-datafusion_cluster                    # [один раз] прогрев linux-бинов кластера в docker-кэш
```

Данные Spark-пайплайна (`spark_graph_*` — пример 10, сравнение с Ballista,
визуализатор) накатывает `make provision` из `data/spark_graph/`; сам
пайплайн нужен, чтобы их перегенерировать:

```bash
make spark-provision     # [один раз] jars GraphFrames/hadoop-aws и graphframes-py (падает при неудачном скачивании)
make spark-build_graph   # граф AML: вершины и рёбра -> spark/graph
make spark-pagerank      # PageRank GraphFrames -> spark/graph/pageranks
make spark-export        # выгрузить spark/graph из MinIO в data/spark_graph (для коммита)
```

SQL REPL без написания кода (регистрируют `transactions_by_txdate`,
`spark_graph_*`; `-c "SQL"` — разовый запрос, `-f файл.sql` — файл):

```bash
cargo run --release --bin datafusion-cli                  # локальный REPL поверх parquet в S3
cargo run --release --bin datafusion-distributed-cli      # тот же REPL поверх кластера (make distributed-up)
cargo run --release --bin ballista-cli -- --host localhost  # REPL Ballista (make ballista-up)
```

Презентация: `make slides` — TUI [presenterm](https://github.com/mfontanini/presenterm)
поверх `docs/slides.md` (presenterm и d2 живут на хосте:
`brew install presenterm d2`; запуск из корня репо — exec-сниппеты ждут репо
в cwd; правки перечитываются автоматически, Ctrl+R — вручную; экспорт в PDF —
`make pdf`).

Настройки живут в `.env` и переопределяются из шелла
(окружение приоритетнее файла):

```bash
DF_TARGET_PARTITIONS=7 cargo run --example 02_execution_plan
```

## Примеры

| # | Пример | Что демонстрирует |
|---|--------|-------------------|
| 01 | `01_dataframe_query` | один запрос (топ-5 крупнейших переводов) через DataFrame API и через SQL поверх parquet |
| 02 | `02_logical_plan` | логический план до оптимизаций: `Distinct → Projection → Union → Projection → TableScan ×2` |
| 02 | `02_execution_plan` | физический план: DISTINCT как двухфазная агрегация (`AggregateExec Partial → RepartitionExec Hash → FinalPartitioned`), projection pushdown |
| 03 | `03_distributed_query` | топ-5 переводов на 4 воркерах datafusion-distributed: план режется на фрагменты и рассылается по gRPC |
| 04 | `04_distributed_precompute_graph` | граф AML распределённым GROUP BY: вершины и агрегированные рёбра, `COPY ... PARTITIONED BY (bkt)` — hive-партиции по md5 от ID (`s3://workshop/graph/`) |
| 05 | `05_distributed_flight_client` | консольный SQL-клиент к Arrow Flight SQL серверу-координатору (порт 31337) |
| 09 | `09_pagerank_cache` | PageRank на Ballista поверх `DataFrame::cache()`: итерации в кешах исполнителей, в S3 — только финальная нормализация рангов (`s3://workshop/graph/ballista/pageranks`) |
| 10 | `10_compare_pageranks` | болванка для сравнения рангов Spark и Ballista: план запроса, выборки по вершинам; без spark-таблиц — подсказка и аккуратный выход |

## Открытые порты

Всё, что docker-кластер публикует на хост (клиенты примеров ходят с хоста).
HTTP-адреса кликабельны; gRPC/Flight порты браузером не открываются.

| Порт | Сервис | Ссылка | Кто пользуется |
|---|---|---|---|
| 9000 | minio (S3 API) | [localhost:9000](http://localhost:9000) | примеры и CLI с хоста (`AWS_ENDPOINT`), s3a-джобы Spark |
| 9001 | minio (веб-консоль) | [localhost:9001](http://localhost:9001) | браузер, логин/пароль `minioadmin` |
| 31337 | distributed-flight-server | — Flight SQL gRPC | пример 05 с хоста, pyarrow, JDBC |
| 50050 | ballista-scheduler | [localhost:50050/api/executors](http://localhost:50050/api/executors), [/api/jobs](http://localhost:50050/api/jobs) | клиент (09, 10, ballista-cli) по gRPC + REST для людей |
| 50051–50054 | ballista-executor-1..4 | — Arrow Flight | клиент с хоста забирает результаты стадий; peer-исполнители смахивают шаффлы (рекламируют `host.docker.internal`) |
| 50061–50064 | ballista-executor-1..4 | — gRPC | планировщик раздаёт задачи исполнителям |
| 8001–8004 | distributed-worker-1..4 | — gRPC | координатор с хоста (примеры 03/04) шлёт фрагменты планов |
| 8080 | spark-master (веб-UI) | [localhost:8080](http://localhost:8080) | браузер |
| 8081 / 8082 | spark-worker-1/2 (веб-UI) | [localhost:8081](http://localhost:8081), [localhost:8082](http://localhost:8082) | браузер (внутри контейнера оба слушают 8081) |
| 8787 | graphviz-server (API) | [localhost:8787](http://localhost:8787) | фронт визуализатора, curl |
| 5173 | graphviz-front (vite) | [localhost:5173](http://localhost:5173) | браузер |

Порты executor'ов и воркеров опубликованы ради клиента на хосте: ballista-клиент
тянет финальную стадию напрямую с исполнителей (Arrow Flight), а координатор
datafusion-distributed рассылает фрагменты воркерам сам. Внутри сети compose
клиенты ходят по именам сервисов — публикация им не нужна.

## Инфраструктура

`docker-compose.minio.yml` — MinIO; `docker-compose.yml` — 4
distributed-воркера, Flight SQL сервер, ballista-scheduler + 4 исполнителя,
одноразовый контейнер `cargo` для прогрева кэша сборки; `docker-compose.spark.yml`
— Spark-кластер графа (мастер, 2 воркера, spark-client, provision);
`docker-compose.graphviz.yml` — визуализатор графа (`make graphviz`,
API `:8787` + vite-фронт `:5173`, граф читает из `spark/graph/`). Образы
стоковые (rust:1.99.1-bookworm, apache/spark:3.5.6), свой Dockerfile один —
только у spark-джоб; код монтируется с хоста, кэши — в томах
(`workshop-target`, `cargo-registry`, `cargo-bin`, `minio-data`, `spark-*`,
`graphviz-*`). Сборки в docker — с `-j 4` (больше — OOM контейнера).

Make-цели: `minio-up`, `provision`, `provision-datafusion_cluster`,
`distributed-up`, `ballista-up`, `build` (примеры и клиентские CLI в debug и
release), `build-docker`, `down`, `clean` (дополнительно удаляет том MinIO с
данными), `spark-provision`, `spark-build_graph`, `spark-pagerank`,
`spark-export`, `slides`, `pdf`, `graphviz-provision`, `graphviz`,
`graphviz-down`. Полный список с описаниями — `make help`.

Адреса клиенту не нужны: `src/common.rs` при старте читает `.env` через
`load_dotenv()` — не-адресные ключи ставит (если их нет в окружении),
адресные пропускает (их значения предназначены сети compose) и подставляет
localhost-дефолты по опубликованным портам: `DF_WORKERS=http://localhost:8001..8004`,
`BALLISTA_SCHEDULER=df://localhost:50050`, `AWS_ENDPOINT=http://localhost:9000`.

## Данные

`data/hi_small_trans.csv.gz` (~90 МБ, в репо) и `data/hi_small_patterns.txt` —
IBM AML (HI-Small): 5 млн переводов с разметкой отмывания. Миграция читает
сжатый файл напрямую (gzip распаковывается стримом на лету); при
необходимости — `gunzip -k data/hi_small_trans.csv.gz` (полный CSV в git не
входит, он под `.gitignore`). Источник:
[eexzzm/IBM-Transactions-for-Anti-Money-Laundering-HI-Small-Trans](https://huggingface.co/datasets/eexzzm/IBM-Transactions-for-Anti-Money-Laundering-HI-Small-Trans)
(оригинал — Kaggle:
[IBM Transactions for Anti Money Laundering (AML)](https://www.kaggle.com/datasets/ealtman2019/ibm-transactions-for-anti-money-laundering-aml)).

`make provision` готовит все данные разом. Миграция (бинарь
`precompute_transactions_data`, перезаписывает целиком) кладёт в бакет
`s3://workshop/transactions_by_txdate/` parquet с колонками `ts`,
`from_account`/`to_account` (`банк:счёт`), `amount_paid`, `is_laundering` и
hive-партициями `tx_date=YYYY-MM-DD/`; затем из `data/spark_graph/` (~40 МБ
parquet в репо — результат Spark-пайплайна: вершины и рёбра с hive-партициями
`bkt=0..f`, ранги GraphFrames) накатывается `spark/graph/{vertices,edges,pageranks}` —
без него не заведутся пример 10 и визуализатор. Результаты примеров
живут там же: `graph/{vertices,edges}` (пример 04, hive-партиции `bkt=0..f`),
`graph/ballista/pageranks` (пример 09); каждый запуск чистит свой префикс.
Локальных артефактов воркшоп не оставляет — всё в docker-томе MinIO,
`make clean` удаляет его целиком.
