---
title: "Пайпалайны обработки данных на Rust"
sub_title: "Datafusion: от локального DataFrame до распределённого кластера"
author: "Салахутдинов Дмитрий"
theme:
  name: terminal-dark
  override:
    default:
      colors:
        background: "000000"
        foreground: "839496"
    d2:
      theme: 200
    palette:
      classes:
        mark:
          foreground: "002b36"
          background: "b58900"
    intro_slide:
      title:
        font_size: 4
    footer:
      style: template
      right: "{current_slide} / {total_slides}"
options:
  auto_render_languages: [d2]
---

Салахутдинов Дмитрий
---

<!-- column_layout: [1, 2] -->

<!-- column: 0 -->
![Дмитрий Салахутдинов](me.jpg)

<!-- column: 1 -->
- тимлид Графовой Платформы (юнит Антифрода, RWB)
- Спикер конференций (Dump, RubyRussia, SaintP RubyConf...)
- [ментор](https://getmentor.dev/mentor/dmitriy-salahutdinov-4452)
- Автор телеграм-канала [Staff Engineer](https://t.me/staff_plus)
- Опыт: модернизация legacy систем, платформенная разработка, надёжность и производительность

<!-- reset_layout -->

github.com/dsalahutdinov · t.me/dsalahutdinov · dsalahutdinov@gmail.com

<!-- end_slide -->


План воркшопа
---

- Зачем для ML вычисления, в т.ч. распределенные
<!-- pause -->
- Графы и графовые признаки для ML: PageRank (PR)
<!-- pause -->
- Текущая реализация на Spark
<!-- pause -->
- Чем Rust может заинтересовать?
<!-- pause -->
- Собираем распределенный аналог на Rust
<!-- pause -->
  - datafusion - движок выполнения SQL-запросов (функционал и особенности)
<!-- pause -->
  - datafusion-distributed распределенные вычисления (как библиотека)
<!-- pause -->
  - datafusion-ballista - кластер для распределенных вычислений
<!-- pause -->
  - реализуем алгоритм PageRank
<!-- pause -->
- Где еще это будет полезно?
<!-- pause -->
- В чем новизна подхода? Какие перспективы?
<!-- pause -->
 - Итоги воркшопа

<!-- end_slide -->


Организационное
---
- Исходники на github (нужен интернет)
<!-- pause -->
- Распределенный стенд в docker/compose
<!-- pause -->
- Собирается черезе `make provision`
<!-- pause -->
- Нужен Rust, для компиляции клиентского кода
<!-- pause -->

```bash
git clone git@github.com:dsalahutdinov/datafusion-workshop.git
cd datafusion-workshop
make provision
```
<!-- end_slide -->


Зачем распределенные вычисления для ML?
---

```d2 +render
direction: right
raw: Cырые данные {
  shape: cylinder
}
agg: ML-фичи\n(агрегаты) {
}
train: Фичи для обучения\nML-моделей {
  shape: cylinder
}
infer: Фичи для инференса\n(эксплуатация) {
  shape: cylinder
}

raw -> agg: вычисления
agg -> train: исторические значения фич\n(point in time)
agg -> infer: актуальные\n(online features)
```

**Пример:**

- **сырые данные** — финансовые транзакции по аккаунтам пользователей
  (партиционирование по дате);
- **агрегат/фича** — количество исходящих платежей по каждому аккаунту
  за последние 180 дней.

<!-- end_slide -->


Данные о транзакциях (открытый датасет с HuggingFace)
---

```bash
cargo run --bin datafusion-cli -- -c "
    SELECT  tx_date, from_account, to_account
    FROM    transactions_by_txdate
    LIMIT   3"
```

<!-- end_slide -->

```
DataFusion CLI (datafusion-workshop)
+------------+------------------+------------------+
| tx_date    | from_account     | to_account       |
+------------+------------------+------------------+
| 2022-09-01 | 001:800BCFB40    | 022828:8017DAAD0 |
| 2022-09-01 | 001:800BCFB40    | 022828:8017DAAD0 |
| 2022-09-01 | 015723:8022EA720 | 015723:8022EA720 |
+------------+------------------+------------------+
3 row(s) fetched.
Elapsed 0.011 seconds.
```


<!-- end_slide -->


Структура данных: transactions_by_txdate на S3
---

```
s3://workshop/transactions_by_txdate/
├── tx_date=2022-09-01/
│   └── *.parquet
├── tx_date=2022-09-02/
│   └── *.parquet
└── …
```

- **партиции по дате** - `tx_date=ГГГГ-ММ-ДД/`, фильтр по дате
  читает только нужные партиции (partition pruning);
- внутри партиции - parquet-файлы с колонками:
  **ts** (момент транзакции), **from_account / to_account**
  (`банк:счёт`), **amount_paid**;
- **tx_date** - колонка-партиция, в самих файлах не хранится.

<!-- end_slide -->

Пример фичи: количество исходящих платежей за 180 дней
---

```bash
cargo run --bin datafusion-cli -- -c "
    SELECT   from_account, count(*) AS count \
    FROM     transactions_by_txdate \
    WHERE    ts >=TIMESTAMP '2022-09-18'
                - INTERVAL '180 DAYS' \
    GROUP BY from_account \
    ORDER BY count DESC LIMIT 3"
```

<!-- end_slide -->

```
DataFusion CLI (datafusion-workshop)
+---------------+--------+
| from_account  | count  |
+---------------+--------+
| 070:100428660 | 168672 |
| 070:1004286A8 | 103018 |
| 070:100428978 | 20497  |
+---------------+--------+

3 row(s) fetched.
Elapsed 0.167 seconds.
```

<!-- end_slide -->


Распределенное выполнение (на большом обьеме)
---

```d2 +render
direction: right
raw: Сырые данные {
  shape: cylinder
}
engine: Вычислительный движок {
  w1: часть 1
  w2: часть 2
  w3: часть N

  wa: агрегация
}

raw -> engine.w1: партиции
raw -> engine.w2: партиции
raw -> engine.w3: партиции
engine.w1 -> engine.wa: частичные\nрезультаты
engine.w2 -> engine.wa: частичные\nрезультаты
engine.w3 -> engine.wa: частичные\nрезультаты
```

<!-- end_slide -->


Данные как граф переводов
---

 - вершина - счёт "bank:account"
 - ребро - перевод (сумма — вес)

```d2 +render
direction: right

a: Account\n070:100428810 {
  shape: circle
}
b: Account\n0022575:8084E3D80 {
  shape: circle
}
c: Account\n0021884:80812B010 {
  shape: circle
}
d: Account\n0122332:808729D00 {
  shape: circle
}
e: Account\n0114590:805C9FAC0 {
  shape: circle
}
f: Account\n0013667:804FF0330 {
  shape: circle
}
g: Account\n0137218:80E1796A0 {
  shape: circle
}
h: Account\n0112064:804C1CD70 {
  shape: circle
}

a -> b: 129.72
a -> b: 171.74
b -> e: 900.10
c -> d: 5582.94
d -> e: 55.00
e -> c: 40.00
f -> a: 320.00
f -> c: 75.50
g -> d: 120.00
h -> a: 60.00
e -> h: 485.20
```

<!-- end_slide -->


PageRank - графовая фича для ML
---

**PageRank** - "авторитет" вершинны, высокий у хабов, через которые гонят деньги;

```d2 +render
direction: right
hub: 070:100428660\nPage Rank = 219.4 {
  shape: circle
}
hn1: 010:80044CF60 {
  shape: circle
}
hn2: 00220:8018EB530 {
  shape: circle
}
hn3: 012:8001A8EB0 {
  shape: circle
}
hub -> hn1: 21 transactions
hub -> hn2: 14 transactions
hub -> hn3: 3 transactions

t2: 0011402:8044A1EE0\nPage Rank = 2.1 {
  shape: circle
}
t3: 0310872:8044A1F30\nPage Rank = 0.5 {
  shape: circle
}
t2 -> hub
t3 -> hub
```

<!-- end_slide -->

PySpark: построение графа (вершины)
---

```python
vertices = spark.sql("""
    SELECT DISTINCT id, substr(md5(id), 1, 1) AS bkt
    FROM (
        SELECT from_account AS id FROM transactions
        UNION ALL
        SELECT to_account AS id FROM transactions
    )
""")
vertices.repartition("bkt").write.mode("overwrite").partitionBy("bkt").parquet(f"{GRAPH_ROOT}/vertices")
```

<!-- end_slide -->

PySpark: построение графа
---
```python
edges = spark.sql("""
    SELECT src, dst, total, txs, substr(md5(src), 1, 1) AS bkt
    FROM ( SELECT from_account AS src,
                  to_account AS dst,
                  sum(amount_paid) AS total,
                  count(*) AS txs
           FROM transactions
           GROUP BY src, dst
         )
""")
edges.repartition("bkt").write.mode("overwrite").partitionBy("bkt").parquet(f"{GRAPH_ROOT}/edges")

```
<!-- end_slide -->

PySpark: вычисление PageRank (через GraphFrames)
---

```python
vertices = spark.read.parquet(f"{GRAPH_ROOT}/vertices")
edges = spark.read.parquet(f"{GRAPH_ROOT}/edges")
directed = edges.select("src", "dst").filter("src <> dst").distinct()

g = GraphFrame(vertices, directed)
pagerank = g.pageRank(
    resetProbability=0.15, maxIter=50
).vertices

pagerank.write.mode("overwrite").parquet(f"{GRAPH_ROOT}/pageranks")
```

<!-- end_slide -->


Оригинальный алгоритм реализован на Spark (PySpark)
---

```bash
$ make spark-provision
$ make spark-build_graph
$ make spark-pagerank
```


```d2 +render
direction: right
tx: "S3:\n\ntransactions_by_txdate" {
  shape: cylinder
}
bg: "build_graph\n\nbkt = substr(md5(id), 1, 1)" {

}
graph: "S3: \n\nspark/graph/vertices\nspark/graph/edges\n\nbkt=0..f — 16 файлов" {
  shape: cylinder
}
pg: "pagerank\n\nspark/graph/pageranks" {
}

tx -> bg
bg -> graph
graph -> pg
```

<!-- end_slide -->


Как работает Spark
---

<!-- column_layout: [1, 1] -->

<!-- column: 0 -->

```d2 +render
direction: down
spark: "Spark — docker-кластер" {
  client: "client"
  phys: "физические узлы" {
    workers: "spark-workers ×2" {
      exec: "исполнение" {
        driver: "driver\n(per job)"
        e1: "executor-1"
        e2: "executor-2"
        driver -> e1: tasks
        driver -> e2: tasks
        e1 <-> e2: "shuffle"
      }
    }
  }
}
```

<!-- column: 1 -->

- Partitioning
- Lazy calculations
- Shuffle
- Memory and Disk

<!-- end_slide -->


Max/Min PageRank
---

![Визуализация графа AML](pagerank_visualization.png "width:100%")

<!-- end_slide -->


Min/Max PageRank
---
- Min: 0.49 — на вершину никто не ссылается (0010441:80B308090)
- Max: 219.4 — наиболее важна или центральна в графе по структуре
  входящих связей, хаб (070:100428660)

```bash
cargo run --bin datafusion-cli -- \
  -c "
    CREATE EXTERNAL TABLE pageranks
    STORED AS PARQUET
    LOCATION 's3://workshop/spark/graph/pageranks/';" \
    \
  -c "SELECT id, pagerank FROM pageranks ORDER BY pagerank ASC LIMIT 1" \
  -c "SELECT id, pagerank FROM pageranks ORDER BY pagerank DESC LIMIT 1"
```

<!-- end_slide -->


ETL на Rust
---

```d2 +render +width:100%
direction: right
tx: "Транзакций:\naccount -> account" {
  shape: cylinder
  style.font-size: 32
}
build: "построение графа\n(сделано)" {
  style.font-size: 32
}
graph: "Граф:\nвершины + рёбра" {
  shape: cylinder
  style.font-size: 32
}
pager: "вычисление PageRank\n(Rust: DataFusion)" {
  style.font-size: 32
  style.stroke: red
  style.font-color: red
}
out: "Pageranks:\naccount → pagerank" {
  shape: cylinder
  style.font-size: 32
}
tx -> build: рёбра графа
build -> graph
graph -> pager
pager -> out
```

- вход: транзакции
- промежуточная стадия - граф: вершины и рёбра
- выход: значения pagerank по всем вершинам

<!-- end_slide -->


Чем Rust может заинтересовать?
---

<!-- column_layout: [1, 1] -->

<!-- column: 0 -->

**Эффективно**

- нативный код: без рантайма и тюнинга JVM
- нет GC, предсказуемая память на
  длинных джобах
- borrow checker: гонки данных и use-after-free ловятся
  на этапе компиляции

<!-- column: 1 -->

**Есть экосистема**

- datafusion: SQL-движок на Rust
- datafusion-distributed: распределённое исполнение
  планов поверх datafusion
- экосистема: Arrow, Parquet, Flight
- набор стандартов

<!-- end_slide -->


Apache Arrow
---

<!-- column_layout: [1, 1] -->

<!-- column: 0 -->

<span class="mark">Открытый формат</span> колоночного представления табличных данных
в оперативной памяти (in-memory) + набор библиотек

<!-- column: 1 -->

```d2 +render
direction: right
batch: "RecordBatch — таблица в RAM" {
  account: "account (utf8)" {
    grid-rows: 3
    a1: "070:100428810"
    a2: "070:100428810"
    a3: "0021884:…"
  }
  amount: "amount (f64)" {
    grid-rows: 3
    v1: "129.72"
    v2: "171.74"
    v3: "5582.94"
  }
  account -> amount: "" {
    style.opacity: 0
  }
}
```

<!-- end_slide -->


Pandas vs Arrow
---

| Критерий | Pandas | <span class="mark">Apache Arrow</span> |
|---|---|---|
| Назначение | аналитика | <span class="mark">память и транспорт</span> |
| Языки | только Python | <span class="mark">C++, Rust, Java, Go, R, …</span> |
| Память | NumPy: строки и NaN | <span class="mark">SIMD-буферы, строки и null</span> |
| Обмен | сериализация + копия | <span class="mark">zero-copy между системами</span> |
| API | богатый, гибкий, привычный | <span class="mark">базовый</span> |
| Масштаб | один процесс, одна машина | <span class="mark">база для распределённых систем</span> |

<span class="mark">Arrow</span> - формат эффективного хранения и передачи данных

<!-- end_slide -->


Arrow IPC (Inter-Process Communication)
---

<span class="mark">Бинарный протокол и формат файлов</span>: мгновенная передача таблиц Apache Arrow между
процессами, программами и языками без сериализации и копирования
(zero-copy)

| Критерий | <span class="mark">Arrow IPC</span> | Apache Parquet |
|---|---|---|
| Цель | скорость, обмен процессами | хранение на диске |
| Сжатие | опционально LZ4/ZSTD | RLE, словари, bit-packing |
| CPU | нулевая: данные готовы | распаковка при чтении |
| Размер | ≈ как в RAM | в 3–10 раз компактнее |

<span class="mark">Arrow IPC</span> заточен на передачу данных
<!-- end_slide -->


Apache DataFusion
---

Расширяемый движок
  аналитических запросов на Rust (create), <span class="mark">конструктор для построения своих систем</span>:
 - колоночная память Apache Arrow
 - встраивается библиотекой в другие системы (не отдельная СУБД)

 
-  векторизованное выполнение: колоночные батчи, многопоточное и
  потоковое исполнение, минимальная сериализация
-  SQL и DataFrame API; биндинги: Python, Java, C, .NET
-  из коробки читает/пишет Parquet, CSV, JSON, Avro, IPC;
-  расширяемость: парсер, планировщик, оптимизатор, свои UDF, источники данных (table provider)

<!-- end_slide -->


Datafusion: DataFrame API
---
Цепочка вызовов — фильтр, сортировка, лимит:

```file +line_numbers
path: ../examples/01_dataframe_query.rs
language: rust
start_line: 25
end_line: 31
```

<!-- end_slide -->


Datafusion: SQL
---
Тот же запрос текстом:

```file +line_numbers
path: ../examples/01_dataframe_query.rs
language: rust
start_line: 38
end_line: 43
```

<!-- end_slide -->

Datafusion: интероперабельность
---

**Python**

```python
from datafusion import *

ctx = SessionContext()
df = ctx.read_parquet("tx.parquet")
df = df.filter(col("amount") > 10)
df.show()
```

<!-- end_slide -->


datafusion-cli: вершины графа
---
```bash
cargo run --bin datafusion-cli -- \
  -c "
      SELECT DISTINCT id, substr(md5(id), 1, 1) AS bkt
      FROM (
          SELECT from_account AS id FROM transactions_by_txdate
          UNION ALL
          SELECT to_account AS id FROM transactions_by_txdate
      )
  "
```

<!-- end_slide -->


datafusion-cli: ребра графа
---

```bash
cargo run --bin datafusion-cli -- \
  -c "
      SELECT src, dst, total, txs, substr(md5(src), 1, 1) AS bkt
      FROM ( SELECT from_account AS src,
                    to_account AS dst,
                    sum(amount_paid) AS total,
                    count(*) AS txs
             FROM transactions_by_txdate
             GROUP BY src, dst
           )
  "
```

<!-- end_slide -->


Parquet: колоночный формат данных
---

<!-- skip_slide -->

- колонки лежат рядом: читаем только нужные
  столбцы — в примере 01 три из четырёх
- row groups + min/max статистика по колонкам:
  predicate pushdown пропускает группы строк
  целиком, не читая их
- сжатие и кодирование: словари, RLE,
  snappy/zstd — похожие значения рядом
- родной для Arrow: типы совпадают 1:1,
  обмен RecordBatch без конвертаций
- стандарт де-факто: Spark,
  Iceberg/Delta поверх Parquet

```text
 по строкам:  [a,b,c][a,b,c][a,b,c]…   ← фильтр по b: читаем всё
 по колонкам:  a: a1 a2 a3 …
               b: b1 b2 b3 …   ← читаем только эту колонку
               c: c1 c2 c3 …
```

<!-- pause -->

```text
 s3://workshop/transactions_by_txdate/ — 5 078 345 строк, 18 parquet-файлов
 (источник: data/hi_small_trans.csv, 454 МБ)

 ts                Timestamp(µs)   from_account    Utf8
 to_account        Utf8            amount_paid     Float64
 is_laundering     Int64
 + партиция tx_date (Utf8) — значение из имени каталога
   hive-записи: transactions_by_txdate/tx_date=2022-09-01/…
```

<!-- end_slide -->


Что умеет DataFusion
---

<!-- skip_slide -->

<!-- column_layout: [1, 1] -->

<!-- column: 0 -->

**Загрузить данные**

- `read_parquet`, `read_csv`,
  `read_ndjson` — S3, файлы, память
- `register_parquet`: таблица для SQL
- свой источник: TableProvider

**Построить план**

- DataFrame API: `select`, `filter`,
  `sort`, `limit`, `join`, `aggregate`

<!-- column: 1 -->

**Распарсить SQL**

- `ctx.sql("SELECT …")`
- парсер sqlparser-rs,
  полный SQL-диалект

**Выполнить**

- `show()` / `collect()`:
  стримы RecordBatch
- `write_parquet` / `write_csv`
- `explain()` — показать план

<!-- reset_layout -->

**Два интерфейса к одному движку: DataFrame и SQL, всё лениво до collect**

<!-- end_slide -->


Как выполняется запрос
---

```d2 +render
direction: right
parse: "парсинг"
logical: "LogicalPlan\nоптимизация: predicate\npushdown, pruning"
physical: "ExecutionPlan\nфизические операторы,\nпартиции"
parse -> logical
logical -> physical
```

<!-- end_slide -->



Логический план (вершины)
---

```bash
cargo run --example 02_logical_plan

Distinct:
  Projection: id, substr(md5(id), Int64(1), Int64(1)) AS bkt
    Union
      Projection: transactions_by_txdate.from_account AS id
        TableScan: transactions_by_txdate
      Projection: transactions_by_txdate.to_account AS id
        TableScan: transactions_by_txdate
```
<!-- end_slide -->


Логический план
---

DataFrame собрал такое описание запроса — читается
снизу вверх, от данных к результату:

```d2 +render
direction: up
scan1: "TableScan:\ntransactions_by_txdate\n(from_account)"
scan2: "TableScan:\ntransactions_by_txdate\n(to_account)"
p1: "Projection:\nfrom_account AS id"
p2: "Projection:\nto_account AS id"
union: "Union"
proj: "Projection:\nid, substr(md5(id), 1, 1) AS bkt"
distinct: "Distinct"
scan1 -> p1 -> union
scan2 -> p2 -> union
union -> proj -> distinct
```

<!-- end_slide -->


Execution Plan (EXPLAIN)
---

```bash +exec +pty:standby:100:24
cargo run --bin datafusion-cli -- \
  -c "
      EXPLAIN SELECT DISTINCT id, substr(md5(id), 1, 1) AS bkt
      FROM (
          SELECT from_account AS id FROM transactions_by_txdate
          UNION ALL
          SELECT to_account AS id FROM transactions_by_txdate
      )
  "
```


<!-- end_slide -->

Execution Plan (сокращенно)
---
```bash
AggregateExec: mode=FinalPartitioned, gby=[id@0 as id, bkt@1 as bkt], aggr=[]
  RepartitionExec: partitioning=Hash([id@0, bkt@1], 4), input_partitions=8
    AggregateExec: mode=Partial, gby=[id@0 as id, bkt@1 as bkt], aggr=[]
      ProjectionExec: expr=[id@0 as id, substr(md5(id@0), 1, 1) as bkt]
        UnionExec
          DataSourceExec: скан parquet, projection=[from_account@1 as id], 4 группы файлов
          DataSourceExec: скан parquet, projection=[to_account@2 as id], 4 группы файлов
```

<!-- end_slide -->


Execution Plan: диаграмма
---

(квадрат — партиция = tokio-задача; совпадающие номера сквозь стадии —
экземпляры одного оператора; внутри партиции файлы читаются последовательно)

```d2 +render
direction: right
s1: "DataSourceExec\nfrom_account AS id" {
  grid-rows: 4
  p0: "0"
  p1: "1"
  p2: "2"
  p3: "3"
}
s2: "DataSourceExec\nto_account AS id" {
  grid-rows: 4
  p4: "4"
  p5: "5"
  p6: "6"
  p7: "7"
}
s1 -> s2: "" {
  style.opacity: 0
}
s1 -> proj: "0–3"
s2 -> proj: "4–7"
proj: "ProjectionExec" {
  grid-rows: 8
  c0: "0"
  c1: "1"
  c2: "2"
  c3: "3"
  c4: "4"
  c5: "5"
  c6: "6"
  c7: "7"
}
partial: "AggregateExec: Partial" {
  grid-rows: 8
  d0: "0"
  d1: "1"
  d2: "2"
  d3: "3"
  d4: "4"
  d5: "5"
  d6: "6"
  d7: "7"
}
repart: "RepartitionExec: Hash(4)" {
  grid-rows: 4
  h0: "0"
  h1: "1"
  h2: "2"
  h3: "3"
}
final: "AggregateExec:\nFinalPartitioned" {
  grid-rows: 4
  f0: "0"
  f1: "1"
  f2: "2"
  f3: "3"
}
proj -> partial
partial -> repart: "8 → 4"
repart -> final
```

<!-- end_slide -->

Особенности DataFusion
---

**Распределённое выполнение (даже на одной машине)**

**Сериализация планов в Proto**: ключ к распределенной системе


```d2 +render
direction: right
a: "coordinator" {
  plan: "физический план:\nдерево операторов\nв памяти"
  ser: "сериализация\nв Proto"
}
b: "worker 1" {
  deser: "десериализация\nиз Proto"
  exec: "исполнение на месте:\nстримы RecordBatch"
}
c: "worker 2" {
  deser: "десериализация\nиз Proto"
  exec: "исполнение на месте:\nстримы RecordBatch"
}
a.plan -> a.ser
a.ser -> b.deser: "сеть (gRPC)"
a.ser -> c.deser
b.deser -> b.exec
c.deser -> c.exec
```

<!-- end_slide -->


DataFusion Distributed
---

Тот же API запросов, исполнение — кластером: распределённый
планировщик делит физический план на стадии и рассылает
их воркерам.

```d2 +render
direction: right
coord: "координатор" {
  steps: "физический план -> распределённый\nраздача задачь\nсбор результата"
}
cluster: "Кластер (в docker)" {
  grid-columns: 1
  style: {
    stroke-dash: 4
  }
  w1: "distributed-worker-1\nскан parquet, фильтр,\nSortExec: TopK"
  w2: "distributed-worker-2\nскан parquet, фильтр,\nSortExec: TopK"
  w3: "distributed-worker-3\nскан parquet, фильтр,\nSortExec: TopK"
  w4: "distributed-worker-4\nскан parquet, фильтр,\nSortExec: TopK"
}
coord -> cluster: "стадии плана (в proto)"
cluster -> coord: "стрим Arrow-батчей"
```

Документация: https://datafusion-contrib.github.io/datafusion-distributed/

<!-- end_slide -->


Distributed Execution Plan (EXPLAIN)
---

```bash
cargo run --bin datafusion-distributed-cli --   -c "
    EXPLAIN SELECT DISTINCT id, substr(md5(id), 1, 1) AS bkt
    FROM (
        SELECT from_account AS id FROM transactions_by_txdate
        UNION ALL
        SELECT to_account AS id FROM transactions_by_txdate
    )
  "
```

<!-- end_slide -->


Distributed Execution Plan (сокращенно)
---

EXPLAIN в ванильном DataFusion байпасит распределённый планировщик:
печатает план до распределения. Наш CLI перехватывает EXPLAIN —
план уже распределён:

```text
DistributedExec
  CoalescePartitionsExec
    [Stage 2] => NetworkCoalesceExec: output_partitions=16, input_tasks=4
      AggregateExec: mode=FinalPartitioned, gby=[id@0 as id, bkt@1 as bkt], aggr=[]
        [Stage 1] => NetworkShuffleExec: output_partitions=4, input_tasks=4
          RepartitionExec: partitioning=Hash([id@0, bkt@1], 16), input_partitions=4
            AggregateExec: mode=Partial, gby=[id@0 as id, bkt@1 as bkt], aggr=[]
              ProjectionExec: expr=[id@0 as id, substr(md5(id@0), 1, 1) as bkt]
                DistributedUnionExec: t0:[c0(0/2)] t1:[c0(1/2)] t2:[c1(0/2)] t3:[c1(1/2)]
                  DistributedLeafExec: DataSourceExec: скан parquet, projection=[from_account@1 as id], 4 группы файлов
                  DistributedLeafExec: DataSourceExec: скан parquet, projection=[to_account@2 as id], 4 группы файлов
```

<!-- end_slide -->


Distributed Execution Plan: диаграмма
---

```d2 +render
direction: right
workers: "воркеры ×4 —\nисполняют обе стадии" {
  style: {
    stroke-dash: 4
  }
  stage1: "Stage 1" {
    grid-rows: 4
    ds: "DistributedLeafExec:\nскан ×2: from_account, to_account"
    proj: "ProjectionExec:\nid, bkt = substr(md5(id),1,1)"
    partial: "AggregateExec: Partial\ngby=[id, bkt]"
    rep: "RepartitionExec:\nHash([id, bkt], 16)"
  }
  stage2: "Stage 2" {
    grid-rows: 2
    shuffle: "NetworkShuffleExec:\nhash(id, bkt) → 4 партиции"
    final: "AggregateExec: FinalPartitioned\ngby=[id, bkt]"
  }
  stage1 -> stage2: "hash-партиции"
}
coord: "координатор —\nфинальная стадия" {
  grid-rows: 2
  coal: "NetworkCoalesceExec:\noutput_partitions=16, input_tasks=4"
  fold: "CoalescePartitionsExec:\n16 партиций → одна"
}
workers -> coord: "стрим Arrow-батчей"
```

<!-- end_slide -->


Логический план: без изменений
---

<!-- skip_slide -->

Тот же запрос, что и в примере 02, — и тот же план:

```text
Limit: skip=0, fetch=5
  Sort: amount_paid DESC NULLS FIRST
    Projection: tx_date, from_account, to_account, amount_paid
      Filter: amount_paid > Int64(1000000)
        TableScan: transactions
```

<!-- pause -->

- план идентичен примеру 02: различия (`NULLS FIRST`, `Int64`) —
  след SQL-записи запроса
- логический план не знает о кластере: ни воркеров, ни сети
- распределительные детали появятся только в физическом плане

<!-- end_slide -->


Что выполняется на координаторе
---

<!-- column_layout: [2, 1] -->
<!-- column: 0 -->
```d2 +render
direction: up
coord: "координатор —\nисполняет последнюю стадию" {
  coal: "NetworkCoalesceExec:\noutput_partitions=16, input_tasks=4"
  fold: "CoalescePartitionsExec:\n16 партиций → одна"
  res: "результат:\nстрим батчей → show()"
  coal -> fold -> res
}
w1: "воркер-1\nStage 1 + Stage 2"
w2: "воркер-2\nStage 1 + Stage 2"
w3: "воркер-3\nStage 1 + Stage 2"
w4: "воркер-4\nStage 1 + Stage 2"
w1 -> coord.coal: "gRPC"
w2 -> coord.coal
w3 -> coord.coal
w4 -> coord.coal
```
<!-- column: 1 -->
- планирование: делит физический план на стадии, кодирует их
  в Proto и рассылает воркерам по gRPC
- стримит воркерам задачи: какие партиции и файлы исполнять
  (work unit feed)
- последнюю стадию исполняет сам: её задачи воркерам
  не уходят — сбор стримов и финальные узлы плана локально
- данные не сканирует: S3-стор нужен лишь при планировании
  (исключение — финальная стадия, если в ней остались сканы)
<!-- reset_layout -->

<!-- end_slide -->


Как передаются данные
---

```d2 +render
direction: right
worker: "воркер" {
  grid-rows: 4
  rb: "RecordBatch\n(в памяти)"
  ipc: "Arrow IPC"
  fb: "flatbuffers-\nсообщения"
  fd: "FlightData\n(Arrow Flight)"
  rb -> ipc -> fb -> fd
}
coord: "координатор" {
  grid-rows: 4
  rb: "RecordBatch\n(в памяти)"
  ipc: "Arrow IPC"
  fb: "flatbuffers-\nсообщения"
  fd: "FlightData\n(Arrow Flight)"
  fd -> fb -> ipc -> rb
}
worker -> coord: "gRPC (HTTP/2)"
```

одно gRPC-сообщение, изнутри наружу:

`gRPC: [ FlightData: [ Arrow IPC: RecordBatch ] ]`

- **Apache Arrow** — колоночный формат в памяти: `RecordBatch`;
  **Arrow IPC** — его потоковая сериализация (flatbuffers)
- протокол — gRPC: `ExecuteTask` возвращает стрим `FlightData` —
  формат сообщений Apache Arrow Flight
- батчи летят по мере готовности: исполнение и передача идут
  конвейером; опционально сжатие ZSTD/LZ4
- планы и стадии едут отдельным каналом — в protobuf

<!-- end_slide -->


Пример 04: построение графа транзакций
---
<!-- skip_slide -->

Источник — транзакции (`s3://workshop/transactions_by_txdate/`, 5 078 345 строк):

```text
from               to                 amount_paid
070:100428810      0022575:8084E3D80  129.72
070:100428810      0022575:8084E3D80  171.74
0021884:80812B010  0122332:808729D00  5582.94
```

<!-- pause -->

- **вершина** — счёт `банк:счёт`: собираем все уникальные счета
- **ребро** — переводы одной пары: сумма, число переводов, счётчик
  фродовых и флаг `is_laundering` (максимум по транзакциям ребра)

```text
(0021884:80812B010) ── 4 перевода, 15680.78 ──▶ (0122332:808729D00)

(070:100428810) ── 14 переводов, 2110.22 ──▶ (0022575:8084E3D80)
      ↑ пара из таблицы выше: два перевода стали одним ребром

(0014381:805C2AFB0) ── 66.4 млрд, fraud_txs=1 ──▶ (0013029:805C2B8A0)
```

итог: 515 088 вершин, 1 015 736 рёбер (из них фродовых — 4 936)

<!-- end_slide -->


Distributed: собираем вершины графа (vertices)
---

```bash
cargo run --bin datafusion-distributed-cli -- \
  -c "COPY (
        SELECT account, substr(md5(account), 1, 1) AS bkt
        FROM (
          SELECT from_account AS account FROM transactions_by_txdate
          UNION ALL
          SELECT to_account AS account FROM transactions_by_txdate
        )
        GROUP BY account
      ) TO 's3://workshop/distributed/graph/vertices/' STORED AS PARQUET PARTITIONED BY (bkt)"
```
<!-- end_slide -->


Distributed: собираем вершины графа (EXPLAIN)
---
```bash
cargo run --bin datafusion-distributed-cli -- \
  -c "EXPLAIN COPY (
        SELECT account, substr(md5(account), 1, 1) AS bkt
        FROM (
          SELECT from_account AS account FROM transactions_by_txdate
          UNION ALL
          SELECT to_account AS account FROM transactions_by_txdate
        )
        GROUP BY account
      ) TO 's3://workshop/distributed/graph/vertices/' STORED AS PARQUET PARTITIONED BY (bkt)"
```
<!-- end_slide -->


Distributed: собираем вершины графа (план)
---

**DataSinkExec: ParquetSink** — запись parquet на координаторе

```text
DistributedExec
  DataSinkExec: sink=ParquetSink(file_groups=[])
    CoalescePartitionsExec
      [Stage 2] => NetworkCoalesceExec: output_partitions=16, input_tasks=4
        ProjectionExec: expr=[account@0 as account, substr(md5(account@0), 1, 1) as bkt]
          AggregateExec: mode=FinalPartitioned, gby=[account@0 as account], aggr=[]
            [Stage 1] => NetworkShuffleExec: output_partitions=4, input_tasks=4
              RepartitionExec: partitioning=Hash([account@0], 16), input_partitions=4
                AggregateExec: mode=Partial, gby=[account@0 as account], aggr=[]
                  DistributedUnionExec: t0:[c0(0/2)] t1:[c0(1/2)] t2:[c1(0/2)] t3:[c1(1/2)]
                    DistributedLeafExec: DataSourceExec: скан parquet, projection=[from_account@1 as account], 4 группы файлов
                    DistributedLeafExec: DataSourceExec: скан parquet, projection=[to_account@2 as account], 4 группы файлов
```

<!-- end_slide -->

Distributed: собираем вершины графа (vertices)
---

```bash
cargo run --bin datafusion-distributed-cli -- \
  -c "CREATE EXTERNAL TABLE distributed_graph_vertices
      STORED AS PARQUET
      LOCATION 's3://workshop/distributed/graph/vertices/'
      PARTITIONED BY (bkt)" \
  -c "SELECT count(*) AS accounts FROM distributed_graph_vertices"
```

<!-- end_slide -->

Distributed: собираем ребра графа (edges)
---
```bash
cargo run --bin datafusion-distributed-cli -- \
  -c "COPY (
        SELECT src, dst,
               sum(amount_paid) AS total,
               count(*) AS txs,
               substr(md5(src), 1, 1) AS bkt
        FROM (
          SELECT from_account AS src,
                 to_account AS dst,
                 amount_paid
          FROM transactions_by_txdate
        )
        GROUP BY src, dst
      ) TO 's3://workshop/distributed/graph/edges/' STORED AS PARQUET PARTITIONED BY (bkt)"
```
<!-- end_slide -->

Distributed: собираем ребра графа (edges)
---
```bash
cargo run --bin datafusion-distributed-cli -- \
  -c "CREATE EXTERNAL TABLE distributed_graph_edges
      STORED AS PARQUET
      LOCATION 's3://workshop/distributed/graph/edges/'
      PARTITIONED BY (bkt)" \
  -c "SELECT count(*) AS edges FROM distributed_graph_edges"
```
<!-- end_slide -->


Проблема: пишем с одной машины
---

```d2 +render
direction: right
w1: "воркер 1"
w2: "воркер 2"
w3: "воркер 3"
w4: "воркер 4"
coord: "координатор — узкое место:\nданные стекаются в него\nхоть и агрегированные"
s3: "S3: граф"
w1 -> coord: "весь поток"
w2 -> coord
w3 -> coord
w4 -> coord
coord -> s3
```

<!-- end_slide -->

<!-- skip_slide -->
Поиск вершины по бакету
---

Клиент считает бакет той же формулой, что и писатель:
`md5('070:100428810')` = `4c…` → первый символ `4` — и фильтрует
по партиционной колонке:

```bash +exec +pty:standby:100:8
DF_TARGET_PARTITIONS=1 cargo run --bin datafusion-cli -- -q \
  -c "EXPLAIN SELECT src, dst, total, txs FROM spark_graph_edges \
      WHERE bkt = '4' AND src = '070:100428810'" \
  | grep -o 'file_groups={[^}]*}'
```

<!-- pause -->

- pruning понимает только фильтр по самой колонке `bkt`;
  «по-честному» посчитать в WHERE — `WHERE substr(md5(src), 1, 1) = '4'`
  — уже выражение, не колонка: скан останется полным, все 16 файлов
- Spark то же самое: `df.filter("bkt = '4' AND src = '…'").explain()`
  покажет в FileScan `PartitionFilters: [bkt = '4']`, `PartitionCount: 1`
  — значения `0..f` смешивают буквы с цифрами, дискавери партиций
  оставляет тип строкой
- `EXPLAIN` печатает физический план: `file_groups={1 group: …bkt=4…}`
  (`DF_TARGET_PARTITIONS=1` — иначе план порежет файл на диапазоны),
  читается один файл из шестнадцати; предикат `src = '…'` уходит
  пушдауном по статистикам parquet
- формула одна у обеих копий графа — `spark/graph` и `workshop/graph`,
  демо на spark-копии (таблица `spark_graph_edges`)

<!-- end_slide -->


Когда паттерн оправдан
---

- хорошо — агрегат: `SELECT count(*) AS edges
  FROM distributed_graph_edges` — воркеры считают Partial → Final
  на стадиях, через NetworkCoalesceExec на координатор приходят
  единицы строк: килобайты по сети вместо 1 млн
- плохо — проекция: `SELECT src, dst, total, txs, bkt
  FROM distributed_graph_edges` — все строки 
  стекают на координатор целиком: распределённый скан есть,
  а собирает и отдаёт результат одна машина

<!-- end_slide -->


Apache Ballista (вдохновленная Spark)
---


```d2 +render
direction: right
client: "клиент: SQL / DataFrame"
cluster: "ballista cluster" {
  sched: "scheduler\njob → stage → task, DAG\nREST API"
  execs: "исполнители — Rust, без JVM" {
    grid-rows: 4
    e1: "executor 1"
    e2: "executor 2"
    e3: "executor 3"
    e4: "executor 4"
    e1 <-> e3: "шаффл стейджей —\nArrow Flight, все со всеми"
    e2 <-> e4
  }
  sched -> execs: "задачи стадий"
  execs -> sched: "heartbeat"
}
client -> cluster.sched: "логический план (gRPC)"
cluster.execs -> client: "результат стадий —\nArrow Flight (порты 50051..)"
```

Документация: https://datafusion.apache.org/ballista/

<!-- end_slide -->


Ballista: сохранение графа
---

```bash +exec +pty:standby:100:32
cargo run --bin ballista-cli -- \
    --host localhost \
    --file ballista/00_graph_build.sql
```


<!-- end_slide -->


Ballista: план записи вершин (EXPLAIN) логический план
---

```text
CopyTo: format=parquet output_url=s3://workshop/graph/ballista/vertices/ options: ()
  Projection: account, substr(md5(account), Int64(1), Int64(1)) AS bkt
    Aggregate: groupBy=[[account]], aggr=[[]]
      Union
        Projection: transactions_by_txdate.from_account AS account
          TableScan: transactions_by_txdate projection=[from_account]
        Projection: transactions_by_txdate.to_account AS account
          TableScan: transactions_by_txdate projection=[to_account]
```

<!-- end_slide -->


Ballista: физический план (ванильный)
---

```text
DataSinkExec: sink=ParquetSink(file_groups=[])
  CoalescePartitionsExec
    ProjectionExec: expr=[account@0 as account, substr(md5(account@0), 1, 1) as bkt]
      AggregateExec: mode=FinalPartitioned, gby=[account@0 as account], aggr=[]
        RepartitionExec: partitioning=Hash([account@0], 4), input_partitions=8
          AggregateExec: mode=Partial, gby=[account@0 as account], aggr=[]
            UnionExec
              ProjectionExec: expr=[from_account@0 as account]
                DataSourceExec: скан parquet, projection=[from_account], 4 группы файлов
              ProjectionExec: expr=[to_account@0 as account]
                DataSourceExec: скан parquet, projection=[to_account], 4 группы файлов
```

 - нарезается на стадии
<!-- end_slide -->


Ballista: стадия 1
---

```text
=========ResolvedStage[stage_id=1.0, partitions=8]=========
SortShuffleWriterExec: partitioning=Hash([account@0], 4)
  AggregateExec: mode=Partial, gby=[account@0 as account], aggr=[]
    UnionExec
      DataSourceExec: скан parquet, projection=[from_account@1 as account], 4 группы файлов
      DataSourceExec: скан parquet, projection=[to_account@2 as account], 4 группы файлов
```

- 8 входных партиций: два скана по 4 группы файлов
- Partial дедуплицирует внутри каждой партиции, затем
  `SortShuffleWriterExec` раскладывает выход в 4 хеш-бакета
  по `account` и пишет шаффл-файлы
- промежуточные данные
  материализуются, а не стримятся как в datafusion-distributed

<!-- end_slide -->


Ballista: стадия 2
---

```text
=========UnResolvedStage[stage_id=2.0, children=1]=========
ShuffleWriterExec: partitioning: Hash([account@0], 4)
  ProjectionExec: expr=[account@0 as account, substr(md5(account@0), 1, 1) as bkt]
    AggregateExec: mode=FinalPartitioned, gby=[account@0 as account], aggr=[]
      UnresolvedShuffleExec: stage=1, partitioning: Hash([account@0], 4)
```

- `UnResolvedStage` ждёт детей: планировщик запустит её, когда
  придут `partition_locations` стадии 1; `UnresolvedShuffleExec` -
  заглушка чтения шаффла предыдущей стадии
- 4 задачи, по одной на бакет: FinalPartitioned сливает
  партиалы, затем вычисляется `bkt`, выход снова пишется
  в шаффл (`ShuffleWriterExec`)

<!-- end_slide -->


Ballista: стадия 3
---

```text
=========UnResolvedStage[stage_id=3.0, children=1]=========
ShuffleWriterExec: partitioning: UnknownPartitioning(1)
  DataSinkExec: sink=ParquetSink(file_groups=[])
    CoalescePartitionsExec
      UnresolvedShuffleExec: stage=2, partitioning: Hash([account@0], 4)
```

- финальная стадия в одну партицию: `CoalescePartitionsExec`
  собирает 4 бакета стадии 2, `DataSinkExec`
 - пишет parquet, раскладывая строки по бакетам `bkt`

<!-- end_slide -->

Apache Ballista Architecture
---

![Ballista architecture](ballista_architecture.png "width:100%")

<!-- end_slide -->

Алгоритм PageRank
---

Итеративный расчёт важности вершин: каждая вершина делит свой ранг
поровну по исходящим рёбрам, новый ранг — сумма входящих долей плюс
телепорт-доля alpha:

```text
PR[i] = alpha + (1 - alpha) * Σ PR[j] / outDeg[j],  alpha = 0.15
```

```d2 +render
direction: right
a: "A\noutDeg = 2" {
  shape: circle
}
b: "B\noutDeg = 1" {
  shape: circle
}
i: "новый PR[i] =\nalpha + 0.85 ×\n(PR[A]/2 + PR[B])" {
  shape: circle
  style.fill: "#e8f5e9"
}
a -> b: "PR[A]/2"
a -> i: "PR[A]/2"
b -> i: "PR[B]"
```
https://memgraph.com/blog/pagerank-algorithm-for-graph-databases
<!-- end_slide -->



PageRank на SQL: рёбра
---

Шаг 1: дудбликация рёбер без петель:

```sql
COPY (
    SELECT DISTINCT src, dst
    FROM    graph_edges
    WHERE src <> dst
) TO 's3://workshop/graph/ballista/cache/cached_edges/' STORED AS PARQUET;
```

<!-- end_slide -->


PageRank на SQL: степени
---

Шаг 2: исходящие степени: ранг вершины делится поровну между
соседями:

```sql
COPY (
    SELECT      src, count(*) AS deg
    FROM        cached_edges
    GROUP BY    src
) TO 's3://workshop/graph/ballista/cache/cached_vertice_degrees/' STORED AS PARQUET;
```

<!-- end_slide -->


PageRank на SQL: нулевая итерация
---

Старт: ранг каждой вершины = 1.0:

```sql
COPY (
    SELECT  account AS id,
            1.0 AS rank
    FROM    graph_vertices
) TO 's3://workshop/graph/ballista/cache/pageranks_iteration_0/' STORED AS PARQUET;
```

<!-- end_slide -->


PageRank на SQL: одна итерация
---

Перенос ранга по рёбрам: сумма входящих долей + телепорт
(вершины без входящих получают чистый alpha):

```sql
COPY (WITH agg AS (
    SELECT     e.dst AS id,
               sum(r.rank / d.deg) AS in_sum
    FROM       cached_edges e
    JOIN       pageranks_iteration_0 r ON r.id = e.src
    JOIN       cached_vertice_degrees d ON d.src = e.src
    GROUP BY   e.dst
)
SELECT     v.account AS id,
           0.15 + 0.85 * coalesce(a.in_sum, 0.0) AS rank
FROM       graph_vertices v
LEFT JOIN  agg a ON a.id = v.account) TO 's3://workshop/graph/ballista/cache/pageranks_iteration_1/' STORED AS PARQUET;
```

<!-- end_slide -->


PageRank на SQL: критерий завершения
---

Шаг повторяется, пока max_diff не упадёт ниже 1e-4:

```sql
SELECT max(abs(cur.rank - prev.rank)) AS max_diff
FROM   pageranks_iteration_1 cur
JOIN   pageranks_iteration_0 prev ON prev.id = cur.id
```

<!-- end_slide -->


PageRank на SQL: финальная нормализация
---

Сумма рангов возвращается к n одним окном:

```sql
COPY (
    SELECT  id,
            rank * (count(*) OVER () / sum(rank) OVER ()) AS rank
    FROM    pageranks_iteration_50
) TO 's3://workshop/graph/ballista/pageranks/' STORED AS PARQUET
```

<!-- end_slide -->


<!-- skip_slide -->

Сходимость и нормализация
---

Параметры примера (`ALPHA`, `MAX_ITER`, `CONVERGENCE` в
`99_ballista_pagerank`):

- alpha = 0.15: 0.85 — доля ранга,
  текущая по рёбрам; у вершин без входящих до нормализации ранг
  ровно alpha
- MAX_ITER = 50 — лимит итераций (старт: PR = 1.0 у всех вершин);
  max_diff затухает ~×0.85 за
  итерацию, финал по рангам 50-й итерации
- CONVERGENCE = 1e-4: сходимость max_diff =
  max|rank_K − rank_(K−1)

<!-- end_slide -->


Пример 09: Вычисление PageRank
---

```bash +exec +pty:standby:100:32
cargo run --example 09_pagerank_cache
```
<!-- end_slide -->

Задание 1: pruning
---

EXPLAIN не читает данные, но pruning уже виден в плане — и даже
count(*) посчитан по статистике раздела, без открытия файлов:

```bash +exec +pty:standby:100:12
cargo run --bin datafusion-cli -- -q \
  -c "EXPLAIN SELECT count(*) FROM transactions_by_txdate \
      WHERE tx_date = '2022-09-05';"
```

<!-- pause -->

- в TableScan: `full_filters=[tx_date = ...]` — раздел выбран
  предикатом, в DataSourceExec остались только файлы
  `tx_date=2022-09-05/`
- `ProjectionExec: expr=[482650 as count(*)]` — константа:
  планировщик взял число строк из метаданных parquet

<!-- end_slide -->


Задание 2: projection и TopK
---

Узкая проекция и LIMIT поверх сортировки тоже видны в плане:

```bash +exec +pty:standby:100:20
cargo run --bin datafusion-cli -- -q \
  -c "EXPLAIN SELECT from_account, amount_paid FROM transactions_by_txdate \
      WHERE tx_date = '2022-09-05' LIMIT 3;" \
  -c "CREATE EXTERNAL TABLE ballista_pageranks STORED AS PARQUET \
      LOCATION 's3://workshop/graph/ballista/pageranks/'" \
  -c "EXPLAIN SELECT id, rank FROM ballista_pageranks \
      ORDER BY rank DESC LIMIT 5;"
```

<!-- pause -->

- TableScan: `projection=[from_account, amount_paid]` — из parquet
  читаются только две колонки, а не все
- `SortExec: TopK(fetch=5), expr=[rank@1 DESC]` — в памяти живут
  5 лучших строк, а не весь датасет

<!-- end_slide -->


Задача 03: Визуализируем сходимость
---

Пример 09 оставил в кеше все итерации. Снимем статистику
распределения по итерациям:

```bash +exec +pty:standby:100:24
cargo run --bin datafusion-cli -- -q \
  -c "CREATE EXTERNAL TABLE it0 STORED AS PARQUET \
      LOCATION 's3://workshop/graph/ballista/cache/pageranks_iteration_0/'" \
  -c "CREATE EXTERNAL TABLE it1 STORED AS PARQUET \
      LOCATION 's3://workshop/graph/ballista/cache/pageranks_iteration_1/'" \
  -c "CREATE EXTERNAL TABLE it2 STORED AS PARQUET \
      LOCATION 's3://workshop/graph/ballista/cache/pageranks_iteration_2/'" \
  -c "SELECT 0 AS iter,
             median(rank) AS median_rank,
             max(rank) AS max_rank,
             CAST(NULL AS DOUBLE) AS max_diff
      FROM it0
      UNION ALL
      SELECT 1, median(cur.rank), max(cur.rank),
             max(abs(cur.rank - prev.rank))
      FROM it1 cur JOIN it0 prev ON prev.id = cur.id
      UNION ALL
      SELECT 2, median(cur.rank), max(cur.rank),
             max(abs(cur.rank - prev.rank))
      FROM it2 cur JOIN it1 prev ON prev.id = cur.id
      ORDER BY iter;"
```

<!-- pause -->

- median(rank): после 1-й итерации садится на alpha-массу —
  вершины без входящих имеют ровно alpha и дальше не двигаются
- max_diff (как 05_graph_max_diff.sql): затухание ~×0.85 за итерацию —
  и так все 50 итераций, до CONVERGENCE = 1e-4

<!-- end_slide -->


<!-- skip_slide -->

DataFrame::cache() v56.0.0
---


```rust
let edges = ctx.sql(EDGES_SQL).await?.cache().await?;
edges.count().await?;
```

<!-- end_slide -->


<!-- skip_slide -->

Сравнение результатов
---

Ранги нашего пайплайна против GraphFrames — джойн по вершинам и счёт
несовпадений; spark_graph_pageranks datafusion-cli регистрирует сам:

```bash +exec +pty:standby:100:16
cargo run --bin datafusion-cli -- -q \
  -c "CREATE EXTERNAL TABLE ballista_pageranks STORED AS PARQUET \
      LOCATION 's3://workshop/graph/ballista/pageranks/'" \
      -c "SELECT count(*) AS mismatches
      FROM spark_graph_pageranks s
      FULL JOIN ballista_pageranks b ON s.id = b.id
      WHERE s.id IS NULL OR b.id IS NULL
         OR abs(s.pagerank - b.rank) > 0.001"
```

<!-- end_slide -->


Задача 4: сравнение результатов Spark & Ballista
---

Пример поднимает сессию, регистрирует `spark_graph_*` и `ballista_pageranks`, исполняет
фейковый запрос и печатает оба плана. Нужен `make provision`:

```rust
let query = "SELECT 1 != 1";
```

```bash +exec +pty:standby:100:20
cargo run --example 10_compare_pageranks
```

<!-- pause -->

Замените `SELECT 1 = 1` на сравнение: FULL JOIN `spark_graph_pageranks`
↔ `ballista_pageranks` по вершинам, несовпадения `|pagerank − rank|`
> 1e-3 и max diff; скелет печатает логический и физический планы
вашего запроса

<!-- end_slide -->



Spark vs Ballista
---
Spark -> Ballista

Ballista -> Spark

| Критерий | Ballista | Spark |
|---|---|---|
| Среда | Rust, нативный код без JVM | Scala/Java внутри JVM |
| Память | Arrow, без пауз GC | Tungsten, настройка heap/GC |
| Обмен | <span class="mark">Arrow Flight + gRPC, zero-copy</span> | свои протоколы, сериализация |
| Функции | распределённый SQL и ETL | SQL, стриминг, MLlib, GraphX |
| Зрелость | <span class="mark">активно развивается</span> | отраслевой стандарт |


<!-- end_slide -->

Apache DataFusion Comet
---

Spark ускоритель (plugin) нативным кодом datafusion.
https://habr.com/ru/companies/kryptonite/articles/902872

![Comet против Spark: TPC-DS @ 1 ТБ](comet_tpcds.png "width:100%")


<!-- end_slide -->

Взрыв разработки систем работы с данными
---

На DataFusion построен целый пласт новых движков обработки данных
на Rust — от стриминга до инкрементальной аналитики.

- **Feldera** — инкрементальные вычисления для произвольного SQL
- **Arroyo** — распределённый стриминг на Rust
- **Volga** — real-time движок для AI/ML


Репозитории: feldera/feldera · ArroyoSystems/arroyo ·
volga-project/volga

<!-- end_slide -->


Заключение
---

- прошли путь от локального DataFrame/SQL до кластера: планы (02),
  datafusion-distributed (03–05), Ballista (99)
- построили граф транзакций AML в S3 (04): вершины-счета и рёбра
  с флагом фрода, hive-партиции по bkt; тот же граф собран и на
  Spark + GraphFrames
- PageRank на кластере Ballista — целиком в кешах исполнителей
  (`DataFrame::cache()` в Ballista 56): итерации не покидают
  кластер, в S3 пишется только финальная нормализация
- сверились с GraphFrames джойном рангов: 0 несовпадений на всех
  515 088 вершинах (порог 1e-3)
- паттерн «тяжёлое — материализуем»: COPY руками исполнителей,
  CREATE EXTERNAL TABLE, кеш — пиннованные шаффлы; джобы и стадии —
  в REST планировщика
- всё воспроизводится локально: инфраструктура в docker compose
  (`make distributed-up ballista-up`), примеры — `cargo run` из корня
  репо; обещание начала выполнено — свой «Spark» на Rust + S3
  собран из готовых частей

<!-- end_slide -->


Обратная связь
---

![QR-код формы обратной связи](feedback_qr.png "width:40%")
